"""MCP SOP-library write tools (owner_create_sop / owner_update_sop / owner_delete_sop) and
the library delete / reset behaviour behind them.

Registration and gating run without a database. Round trips run on real Postgres when
TEST_POSTGRES_URL is set, inside one outer transaction that is rolled back.
"""
from __future__ import annotations

import json
import os
import uuid
from unittest.mock import MagicMock, patch

import pytest

from app.mcp import owner_proxy
from app.mcp import server as mcp_server
from app.mcp import sop_tools as st
from app.mcp.safety import SERVER_INSTRUCTIONS

PG_URL = os.environ.get("TEST_POSTGRES_URL")
needs_pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")

AUTH = {"role": "owner", "scope": "mcp"}


def _payload(result: dict):
    return json.loads(result["content"][0]["text"])


def _call(name, args, db, user_id, org_id=None, auth=AUTH):
    return _payload(
        mcp_server._run_tool(name, args, org_id or uuid.uuid4(), db, user_id=user_id, auth_ctx=auth)
    )


# ---------------------------------------------------------------- registration and gating
def test_tools_registered_as_audited_writes():
    by_name = {t["name"]: t for t in mcp_server.TOOLS}
    for name in st.SOP_TOOL_NAMES:
        ann = by_name[name]["annotations"]
        assert ann["readOnlyHint"] is False and ann["openWorldHint"] is False
        assert name in mcp_server._AUDITED_WRITE_TOOLS
        assert name in SERVER_INSTRUCTIONS
    assert by_name["owner_delete_sop"]["annotations"]["destructiveHint"] is True
    assert by_name["owner_update_sop"]["annotations"]["destructiveHint"] is False


def test_hidden_from_non_owners_and_owner_proxy():
    assert not (owner_proxy.proxy_tool_names() & st.SOP_TOOL_NAMES)
    db = MagicMock()
    with patch("app.api.deps.user_is_system_owner", return_value=False):
        names = {t["name"] for t in mcp_server._visible_tools(db, uuid.uuid4(), uuid.uuid4())}
    assert not (names & st.SOP_TOOL_NAMES)
    with patch("app.api.deps.user_is_system_owner", return_value=True):
        names = {t["name"] for t in mcp_server._visible_tools(db, uuid.uuid4(), uuid.uuid4())}
    assert st.SOP_TOOL_NAMES <= names


@pytest.mark.parametrize("tool", sorted(st.SOP_TOOL_NAMES))
def test_non_owner_is_refused_before_any_write(tool):
    db = MagicMock()
    with patch("app.api.deps.user_is_system_owner", return_value=False), patch(
        "app.services.resource_documents.upsert_doc"
    ) as upsert, patch("app.services.resource_documents.delete_doc") as delete:
        out = _call(tool, {"resource_id": "x", "title": "t", "content": "c", "expected_title": "t"},
                    db, uuid.uuid4())
    assert out["error"] == "forbidden"
    upsert.assert_not_called()
    delete.assert_not_called()


def test_missing_user_is_refused():
    out = _call("owner_create_sop", {"title": "t", "content": "c"}, MagicMock(), None)
    assert out["error"] == "forbidden"


def test_refused_inside_owner_proxy_context():
    out = _call("owner_delete_sop", {"resource_id": "x", "expected_title": "x"}, MagicMock(),
                uuid.uuid4(), auth={"role": "owner", "owner_proxy": True})
    assert out["error"] == "forbidden"


# ---------------------------------------------------------------- Postgres round trips
@pytest.fixture()
def db():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    try:
        yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


def _user(db, *, owner: bool):
    from app.api.deps import MAIN_ORG_ID
    from app.models.organization import Organization
    from app.models.user import User, UserRole

    if owner:
        org_id = MAIN_ORG_ID
        if db.get(Organization, org_id) is None:
            db.add(Organization(id=org_id, name="Sweep Internal"))
            db.flush()
    else:
        org = Organization(id=uuid.uuid4(), name=f"mcp-sop-{uuid.uuid4().hex[:6]}")
        db.add(org)
        db.flush()
        org_id = org.id
    user = User(id=uuid.uuid4(), org_id=org_id, email=f"{uuid.uuid4().hex[:8]}@example.test",
                role=UserRole.OWNER)
    db.add(user)
    db.commit()  # releases the test savepoint only; the outer transaction still rolls back
    return user


def _catalog(db):
    from app.services.resource_documents import GLOBAL_RESOURCE_ORG_ID, list_docs

    db.expire_all()
    return {d["resource_id"]: d for d in list_docs(db, GLOBAL_RESOURCE_ORG_ID)}


@needs_pg
def test_create_update_delete_custom_sop(db):
    from app.services.sop_categories import valid_category_slugs

    owner = _user(db, owner=True)
    cat = sorted(valid_category_slugs(db))[0]
    title = f"MCP SOP {uuid.uuid4().hex[:6]}"
    out = _call("owner_create_sop", {
        "title": title, "description": "short", "content": "# Body\n\nsteps​",
        "sop_category": cat, "links": ["https://youtu.be/abc", "https://youtu.be/abc", ""],
    }, db, owner.id)
    assert out["created"] is True, out
    rid = out["doc"]["resource_id"]
    doc = _catalog(db)[rid]
    assert doc["title"] == title and doc["sop_category"] == cat
    assert doc["video_urls"] == ["https://youtu.be/abc"]
    assert doc["is_custom"] is True

    out = _call("owner_update_sop", {"resource_id": rid, "description": "longer", "links": []}, db, owner.id)
    assert out["updated"] is True and out["changed"] == ["description", "links"]
    doc = _catalog(db)[rid]
    assert doc["description"] == "longer" and doc["video_urls"] == []
    assert doc["title"] == title  # untouched field kept

    out = _call("owner_delete_sop", {"resource_id": rid, "expected_title": "wrong"}, db, owner.id)
    assert out["error"] == "invalid_input" and rid in _catalog(db)

    out = _call("owner_delete_sop", {"resource_id": rid, "expected_title": title.upper()}, db, owner.id)
    assert out["deleted"] is True
    assert rid not in _catalog(db)
    out = _call("owner_update_sop", {"resource_id": rid, "title": "x"}, db, owner.id)
    assert out["error"] == "invalid_input"


@needs_pg
def test_delete_builtin_hides_it_but_keeps_llm_context(db):
    from app.services.resource_documents import (
        GLOBAL_RESOURCE_ORG_ID,
        get_doc,
        get_document_content,
        reset_doc,
    )

    owner = _user(db, owner=True)
    rid = "defining-your-icp"
    title = get_doc(db, GLOBAL_RESOURCE_ORG_ID, rid)["title"]
    out = _call("owner_delete_sop", {"resource_id": rid, "expected_title": title}, db, owner.id)
    assert out["deleted"] is True, out
    assert rid not in _catalog(db)
    assert get_doc(db, GLOBAL_RESOURCE_ORG_ID, rid) is None
    assert len(get_document_content(db, GLOBAL_RESOURCE_ORG_ID, rid)) > 100

    assert reset_doc(db, GLOBAL_RESOURCE_ORG_ID, rid) is True
    assert rid in _catalog(db)


@needs_pg
def test_update_builtin_and_input_errors(db):
    owner = _user(db, owner=True)
    rid = "market-research"
    out = _call("owner_update_sop", {"resource_id": rid, "content": "# New body"}, db, owner.id)
    assert out["updated"] is True, out
    doc = _catalog(db)[rid]
    assert doc["content"] == "# New body" and doc["is_builtin"] is True

    bad = [
        ("owner_update_sop", {"resource_id": rid}),
        ("owner_update_sop", {"resource_id": rid, "sop_category": "not-a-category"}),
        ("owner_update_sop", {"resource_id": rid, "links": ["javascript:alert(1)"]}),
        ("owner_create_sop", {"title": "", "content": "x"}),
        ("owner_create_sop", {"title": "x", "content": "y", "category": "Template"}),
        ("owner_create_sop", {"title": "x" * 300, "content": "y"}),
    ]
    for tool, args in bad:
        out = _call(tool, args, db, owner.id)
        assert out["error"] == "invalid_input", (tool, args, out)


@needs_pg
def test_member_of_client_org_cannot_write(db):
    user = _user(db, owner=False)
    out = _call("owner_create_sop", {"title": "x", "content": "y"}, db, user.id)
    assert out["error"] == "forbidden"


@needs_pg
def test_rest_delete_keeps_reset_meaning_unless_permanent(db):
    from types import SimpleNamespace

    from app.api.resources import remove_doc_document
    from app.services.resource_documents import GLOBAL_RESOURCE_ORG_ID, upsert_doc

    owner = _user(db, owner=True)
    caller = SimpleNamespace(id=owner.id, email=owner.email, org_id=owner.org_id,
                             selected_org_id=owner.org_id)
    rid = "market-research"
    upsert_doc(db, GLOBAL_RESOURCE_ORG_ID, rid, category="SOP", sop_category=None, title="Edited",
               description="", content="edited", powered_by=None, video_url=None, user_id=owner.id)
    with patch("app.api.resources.user_is_system_owner", return_value=True):
        assert remove_doc_document(rid, permanent=False, db=db, current_user=caller)["reset"] is True
        assert _catalog(db)[rid]["title"] != "Edited"
        assert remove_doc_document(rid, permanent=True, db=db, current_user=caller)["deleted"] is True
    assert rid not in _catalog(db)

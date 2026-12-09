"""Budgeted Intelligence context: typed fields first, then rollups/briefs, then excerpts, within
each task's budget, and only the owner's documents. Real Postgres, rolled back."""
import json
import os
import uuid
from unittest.mock import patch

import pytest

from app.services import intelligence_context as ic

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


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


def _owner(db, org=None):
    from app.models.organization import Organization
    from app.models.user import User

    if org is None:
        org = Organization(id=uuid.uuid4(), name=f"ctx-{uuid.uuid4().hex[:6]}")
        db.add(org)
        db.flush()
    u = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test")
    db.add(u)
    db.flush()
    return org, u


def _doc(db, org, user, section, brief, text_body=None, name=None):
    from app.models.intelligence_document import IntelligenceDocument, IntelligenceDocumentChunk

    d = IntelligenceDocument(
        id=uuid.uuid4(), org_id=org.id, user_id=user.id, section=section, filename=name or f"{section}.txt",
        size_bytes=1, content_sha256=uuid.uuid4().hex * 2, extracted_text=text_body or brief, brief=brief, status="ready",
    )
    db.add(d)
    db.flush()
    db.add(IntelligenceDocumentChunk(id=uuid.uuid4(), document_id=d.id, org_id=org.id, ordinal=0, content=text_body or brief))
    db.flush()
    return d


def test_no_documents_returns_profile_unchanged(db):
    org, user = _owner(db)
    profile = {"writing_tone": "Warm"}
    assert ic.attach_document_context(db, profile, org_id=org.id, user_id=user.id, task="content") == profile


def test_briefs_follow_task_section_order_and_skip_other_sections(db):
    org, user = _owner(db)
    _doc(db, org, user, "voice", "Short sentences, no jargon.")
    _doc(db, org, user, "offers", "Inner Circle, 12 weeks, $3k.")
    _doc(db, org, user, "brand", "Mission: free coaches from admin.")
    out = ic.attach_document_context(db, {"writing_tone": "Warm"}, org_id=org.id, user_id=user.id, task="recommendation_email")
    assert out["writing_tone"] == "Warm"
    assert [d["section"] for d in out["documents"]] == ["offers", "voice"]  # brand not read by this task


def test_rollup_replaces_briefs_for_its_section(db):
    from app.models.intelligence_document import IntelligenceSectionRollup

    org, user = _owner(db)
    _doc(db, org, user, "sales", "brief A")
    _doc(db, org, user, "sales", "brief B")
    db.add(IntelligenceSectionRollup(id=uuid.uuid4(), org_id=org.id, user_id=user.id, section="sales", source_hash="h", summary="Merged sales."))
    db.flush()
    out = ic.attach_document_context(db, None, org_id=org.id, user_id=user.id, task="call_analysis")
    assert out["documents"] == [{"section": "sales", "source": "all documents", "text": "Merged sales."}]


def test_total_stays_within_task_budget(db):
    org, user = _owner(db)
    for s in ("sales", "offers"):
        for _ in range(3):
            _doc(db, org, user, s, "fact " * 300, text_body="price objection " * 60)  # 1,500-char briefs
    profile = {"sales_tactics": "x" * 1000}
    out = ic.attach_document_context(db, profile, org_id=org.id, user_id=user.id, task="call_analysis", query="price objection")
    budget = ic.TASK_BUDGET_TOKENS["call_analysis"] * ic.CHARS_PER_TOKEN
    assert len(json.dumps(out)) <= budget + 50
    assert out["documents"][0]["section"] == "sales"
    assert out["sales_tactics"] == "x" * 1000  # typed fields are never trimmed for documents


def test_query_adds_matching_excerpts_when_room(db):
    org, user = _owner(db)
    _doc(db, org, user, "sales", "Sales brief.", text_body="When price comes up, return to the cost of staying stuck.")
    _doc(db, org, user, "offers", "Offer brief.", text_body="Inner Circle includes weekly calls.")
    out = ic.attach_document_context(db, {}, org_id=org.id, user_id=user.id, task="recommendation_email", query="price")
    assert [e["text"] for e in out["document_excerpts"]] == ["When price comes up, return to the cost of staying stuck."]


def test_other_users_documents_never_leak(db):
    org, owner = _owner(db)
    _, teammate = _owner(db, org)
    _doc(db, org, teammate, "offers", "Teammate private offer.", text_body="secret price list")
    out = ic.attach_document_context(db, {}, org_id=org.id, user_id=owner.id, task="recommendation_email", query="price")
    assert "documents" not in (out or {}) and "document_excerpts" not in (out or {})


def test_failure_returns_profile_and_keeps_caller_transaction(db):
    from app.models.organization import Organization

    org, user = _owner(db)
    profile = {"writing_tone": "Warm"}
    with patch.object(ic, "section_document_context", side_effect=RuntimeError("boom")):
        assert ic.attach_document_context(db, profile, org_id=org.id, user_id=user.id, task="content") == profile
    assert db.query(Organization).filter_by(id=org.id).first() is not None  # caller's pending rows survive


def test_unknown_task_or_missing_ids_is_a_no_op(db):
    assert ic.attach_document_context(db, {"a": 1}, org_id=None, user_id=None, task="content") == {"a": 1}
    assert ic.attach_document_context(db, {"a": 1}, org_id=uuid.uuid4(), user_id=uuid.uuid4(), task="nope") == {"a": 1}


def test_documents_keep_a_floor_when_typed_fields_fill_the_budget(db):
    org, user = _owner(db)
    _doc(db, org, user, section="voice", brief="Short punchy lines, no jargon.")
    huge_profile = {"writing_samples": [{"body": "x" * 20000}]}
    out = ic.attach_document_context(db, huge_profile, org_id=org.id, user_id=user.id, task="automation_email")
    assert out["documents"] and out["documents"][0]["text"].startswith("Short punchy")


def test_document_owner_found_when_no_typed_profile(db):
    org, user = _owner(db)
    assert ic.document_owner_for_org(db, org.id) is None
    _doc(db, org, user, section="sales", brief="Open with the gap question.")
    assert ic.document_owner_for_org(db, org.id) == user.id
    out = ic.attach_document_context(db, None, org_id=org.id, user_id=user.id, task="call_analysis")
    assert out == {"documents": [{"section": "sales", "source": "sales.txt", "text": "Open with the gap question."}]}

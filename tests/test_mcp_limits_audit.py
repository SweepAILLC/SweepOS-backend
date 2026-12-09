"""MCP rate limits (per connection, per org, write budget) and the write audit log.

Limits and audit plumbing run without a database (in-memory limiter, audit writer
patched). The audit row and the Intelligence "before" values run on real Postgres when
TEST_POSTGRES_URL is set (a DB migrated to head), inside one rolled-back transaction.
"""
from __future__ import annotations

import json
import os
import uuid
from unittest.mock import MagicMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.core.config import settings
from app.mcp import audit, limits
from app.mcp import server as mcp_server

PG_URL = os.environ.get("TEST_POSTGRES_URL")
needs_pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


@pytest.fixture(autouse=True)
def _memory_limiter(monkeypatch):
    # In-memory sliding windows; every test uses fresh org/user ids so buckets never collide.
    monkeypatch.setattr(settings, "REDIS_URL", None, raising=False)


def _ctx(role="admin"):
    return {"user_id": str(uuid.uuid4()), "org_id": str(uuid.uuid4()), "role": role, "scope": "mcp",
            "grant_id": str(uuid.uuid4())}


def _payload(result):
    return json.loads(result["content"][0]["text"])


# ---------------------------------------------------------------- limits
def test_write_budget_is_per_connection(monkeypatch):
    monkeypatch.setattr(settings, "MCP_WRITES_PER_MINUTE", 3)
    a, b = _ctx(), _ctx()
    org = uuid.uuid4()
    assert [limits.check_write(a, org, "t") for _ in range(3)] == [None, None, None]
    assert limits.check_write(a, org, "t") == limits.MINUTE
    # Another connection (other user) is unaffected.
    assert limits.check_write(b, org, "t") is None


def test_hourly_write_budget(monkeypatch):
    monkeypatch.setattr(settings, "MCP_WRITES_PER_MINUTE", 100)
    monkeypatch.setattr(settings, "MCP_WRITES_PER_HOUR", 2)
    a, org = _ctx(), uuid.uuid4()
    assert limits.check_write(a, org, "t") is None
    assert limits.check_write(a, org, "t") is None
    assert limits.check_write(a, org, "t") == limits.HOUR


def test_request_budget_per_connection_and_per_org(monkeypatch):
    monkeypatch.setattr(settings, "MCP_REQUESTS_PER_MINUTE", 2)
    monkeypatch.setattr(settings, "MCP_ORG_REQUESTS_PER_MINUTE", 3)
    org = uuid.uuid4()
    a, b = _ctx(), _ctx()
    assert limits.check_requests(a, org) is None
    assert limits.check_requests(a, org) is None
    assert limits.check_requests(a, org) == limits.MINUTE  # connection budget spent
    assert limits.check_requests(b, org) is None  # third message for the org
    assert limits.check_requests(b, org) == limits.MINUTE  # org budget spent
    assert limits.check_requests(_ctx(), uuid.uuid4()) is None  # other orgs unaffected


def test_zero_disables_a_limit(monkeypatch):
    monkeypatch.setattr(settings, "MCP_WRITES_PER_MINUTE", 0)
    monkeypatch.setattr(settings, "MCP_WRITES_PER_HOUR", 0)
    a, org = _ctx(), uuid.uuid4()
    assert all(limits.check_write(a, org, "t") is None for _ in range(50))


# ---------------------------------------------------------------- write dispatch + audit
def _call(name, args, ctx, org):
    return mcp_server._handle_jsonrpc(
        {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": args}},
        org, MagicMock(), user_id=uuid.UUID(ctx["user_id"]), auth_ctx=ctx,
        request_meta={"ip": "203.0.113.9", "user_agent": "Claude-User"},
    )["result"]


def test_every_write_tool_is_audited_and_no_read_tool_is():
    annotated = {t["name"]: t["annotations"]["readOnlyHint"] for t in mcp_server.TOOLS}
    assert mcp_server._AUDITED_WRITE_TOOLS == {n for n, ro in annotated.items() if not ro}


def test_write_is_audited_with_outcome_and_request_meta():
    ctx, org = _ctx(), uuid.uuid4()
    with patch.object(mcp_server, "_run_tool", return_value=mcp_server._text_result({"saved": True})) as run, \
            patch.object(audit, "record_write") as record:
        out = _call("update_offer_ladder", {"core_offer": None}, ctx, org)
    assert _payload(out) == {"saved": True}
    run.assert_called_once()
    kw = record.call_args.kwargs
    assert kw["tool"] == "update_offer_ladder" and kw["org_id"] == org
    assert kw["outcome"] == {"outcome": "ok"}
    assert kw["request_meta"] == {"ip": "203.0.113.9", "user_agent": "Claude-User"}


def test_refused_write_is_audited_as_error():
    ctx, org = _ctx(role="member"), uuid.uuid4()
    with patch.object(audit, "record_write") as record:
        out = _call("update_intelligence_profile", {"business_description": "x"}, ctx, org)
    assert _payload(out)["error"] == "forbidden"
    assert record.call_args.kwargs["outcome"]["outcome"] == "error"
    assert record.call_args.kwargs["outcome"]["error"] == "forbidden"


def test_write_over_budget_is_refused_audited_and_not_run(monkeypatch):
    monkeypatch.setattr(settings, "MCP_WRITES_PER_MINUTE", 1)
    ctx, org = _ctx(), uuid.uuid4()
    with patch.object(mcp_server, "_run_tool", return_value=mcp_server._text_result({"saved": True})) as run, \
            patch.object(audit, "record_write") as record:
        _call("update_offer_ladder", {"core_offer": None}, ctx, org)
        out = _call("update_offer_ladder", {"core_offer": None}, ctx, org)
    assert run.call_count == 1
    assert out["isError"] is True
    body = _payload(out)
    assert body["error"] == "rate_limited" and body["retry_after_seconds"] == 60
    assert record.call_args.kwargs["outcome"] == {"outcome": "rate_limited", "retry_after_seconds": 60}


def test_reads_skip_write_budget_and_audit(monkeypatch):
    monkeypatch.setattr(settings, "MCP_WRITES_PER_MINUTE", 1)
    ctx, org = _ctx(), uuid.uuid4()
    with patch.object(mcp_server, "_run_tool", return_value=mcp_server._text_result({"ok": 1})), \
            patch.object(audit, "record_write") as record:
        for _ in range(5):
            assert _payload(_call("get_intelligence_bank", {}, ctx, org)) == {"ok": 1}
    record.assert_not_called()


def test_audit_details_keep_intelligence_text_but_digest_other_long_strings():
    long = "x" * (audit.MAX_STRING_CHARS + 1)
    assert audit._section({"body": long}, keep_full=True) == {"body": long}
    digested = audit._section({"body": long}, keep_full=False)["body"]
    assert digested["_omitted"] is True and digested["chars"] == len(long) and len(digested["sha256"]) == 64
    huge = {"html": "y" * (audit.MAX_SECTION_CHARS + 10)}
    assert audit._section(huge, keep_full=True)["_omitted"] is True


def test_outcome_parsing():
    assert audit.outcome_of(mcp_server._text_result({"saved": True})) == {"outcome": "ok"}
    err = audit.outcome_of(mcp_server._text_result({"error": "invalid_input", "message": "bad"}))
    assert err == {"outcome": "error", "error": "invalid_input", "message": "bad"}
    assert audit.outcome_of({"content": [{"type": "text", "text": "boom"}], "isError": True})["outcome"] == "error"


def test_audit_failure_never_breaks_the_tool():
    ctx, org = _ctx(), uuid.uuid4()
    with patch.object(mcp_server, "_run_tool", return_value=mcp_server._text_result({"saved": True})), \
            patch("app.db.session.SessionLocal", side_effect=RuntimeError("db down")):
        out = _call("update_offer_ladder", {"core_offer": None}, ctx, org)
    assert _payload(out) == {"saved": True}


# ---------------------------------------------------------------- HTTP endpoint
def _client(ctx):
    app = FastAPI()
    app.include_router(mcp_server.router)
    patcher = patch.object(mcp_server, "verify_mcp_access_token", side_effect=lambda t: ctx if t == "good" else None)
    return app, patcher


def test_endpoint_returns_429_with_retry_after_per_connection(monkeypatch):
    monkeypatch.setattr(settings, "MCP_REQUESTS_PER_MINUTE", 2)
    ctx = _ctx()
    app, patcher = _client(ctx)
    body = {"jsonrpc": "2.0", "id": 7, "method": "initialize", "params": {}}
    with patcher:
        client = TestClient(app)
        hdr = {"Authorization": "Bearer good"}
        assert client.post("/mcp", json=body, headers=hdr).status_code == 200
        assert client.post("/mcp", json=body, headers=hdr).status_code == 200
        res = client.post("/mcp", json=body, headers=hdr)
    assert res.status_code == 429
    assert res.headers["Retry-After"] == "60"
    assert res.json()["id"] == 7 and res.json()["error"]["data"]["retry_after_seconds"] == 60


def test_endpoint_counts_batch_messages_and_caps_batch_size(monkeypatch):
    monkeypatch.setattr(settings, "MCP_REQUESTS_PER_MINUTE", 3)
    ctx = _ctx()
    app, patcher = _client(ctx)
    msg = {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}
    with patcher:
        client = TestClient(app)
        hdr = {"Authorization": "Bearer good"}
        too_big = client.post("/mcp", json=[msg] * (mcp_server.MAX_BATCH_MESSAGES + 1), headers=hdr)
        assert too_big.status_code == 400
        assert client.post("/mcp", json=[msg] * 3, headers=hdr).status_code == 200
        assert client.post("/mcp", json=msg, headers=hdr).status_code == 429


def test_bad_tokens_are_capped_per_ip(monkeypatch):
    monkeypatch.setattr(mcp_server, "BAD_TOKEN_PER_MINUTE", 2)
    monkeypatch.setattr(settings, "TRUST_PROXY_HEADERS", True, raising=False)
    app, patcher = _client(_ctx())
    ip = {"X-Forwarded-For": f"198.51.100.{uuid.uuid4().int % 250}"}
    with patcher:
        client = TestClient(app)
        hdr = {"Authorization": "Bearer forged", **ip}
        codes = [client.post("/mcp", json={}, headers=hdr).status_code for _ in range(3)]
    assert codes == [401, 401, 429]


def test_global_ip_throttle_skips_authenticated_mcp_only(monkeypatch):
    from app.middleware.global_rate_limit import GlobalRateLimitMiddleware

    monkeypatch.setattr(settings, "GLOBAL_API_RATE_LIMIT_PER_MINUTE", 1)
    monkeypatch.setattr(settings, "TRUST_PROXY_HEADERS", True, raising=False)
    app = FastAPI()
    app.add_middleware(GlobalRateLimitMiddleware)

    @app.post("/mcp")
    def _mcp():
        return {"ok": True}

    @app.get("/api/x")
    def _x():
        return {"ok": True}

    client = TestClient(app)
    ip = {"X-Forwarded-For": f"192.0.2.{uuid.uuid4().int % 250}"}
    bearer = {"Authorization": "Bearer t", **ip}
    assert [client.post("/mcp", headers=bearer).status_code for _ in range(3)] == [200, 200, 200]
    assert client.get("/api/x", headers=ip).status_code == 200
    assert client.get("/api/x", headers=ip).status_code == 429
    assert client.post("/mcp", headers=ip).status_code == 429  # no token: still per IP


# ---------------------------------------------------------------- Postgres
@pytest.fixture()
def db():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    try:
        with patch("app.services.content_angle_map.maybe_queue_initial_generation"):
            yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


@needs_pg
def test_intelligence_write_lands_in_audit_logs_with_replaced_values(db):
    from sqlalchemy import text

    from app.models.organization import Organization
    from app.models.user import User, UserRole

    org = Organization(id=uuid.uuid4(), name=f"mcp-audit-{uuid.uuid4().hex[:6]}")
    db.add(org)
    db.flush()
    user = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test", role=UserRole.OWNER,
                ai_profile={"writing_samples": [{"kind": "email", "title": "Old", "body": "old body"}]})
    db.add(user)
    db.commit()

    ctx = {"user_id": str(user.id), "org_id": str(org.id), "role": "owner", "grant_id": None}
    shared = MagicMock(wraps=db)
    shared.close = lambda: None  # the audit writer closes its session; keep the test's open
    with patch("app.db.session.SessionLocal", return_value=shared):
        out = mcp_server._handle_jsonrpc(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
                "name": "save_email_template",
                "arguments": {"kind": "email", "title": "New", "body": "new body", "index": 0, "expected_title": "Old"},
            }},
            org.id, db, user_id=user.id, auth_ctx=ctx, request_meta={"ip": "203.0.113.5", "user_agent": "ua"},
        )["result"]
    assert _payload(out)["action"] == "replaced"

    row = db.execute(text(
        "SELECT event_type::text, user_id, resource_id, ip_address, details FROM audit_logs "
        "WHERE org_id = :o"), {"o": org.id}).one()
    assert row[0] == "mcp_tool_write" and row[1] == user.id and row[2] == "save_email_template"
    assert row[3] == "203.0.113.5"
    details = json.loads(row[4])
    assert details["outcome"] == "ok" and details["role"] == "owner"
    assert details["arguments"]["title"] == "New"
    assert details["before"] == {"index": 0, "template": {"kind": "email", "title": "Old", "body": "old body"}}

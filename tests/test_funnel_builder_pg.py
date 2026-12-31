"""Funnel builder end to end on Postgres: ingest marking, resets, MCP tools, org isolation."""
from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.api import funnels as api
from app.mcp import server as mcp
from app.models.event import Event
from app.models.funnel import Funnel, FunnelStep
from app.models.funnel_scorecard_override import FunnelScorecardOverride
from app.models.organization import Organization
from app.schemas.funnel import EventIn, FunnelStepCreate, FunnelStepUpdate
from app.services import funnel_tracking_rules as rules

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")

CTX = {"scope": "clients:read funnels:write"}


@pytest.fixture()
def db():
    engine = create_engine(PG_URL)
    conn = engine.connect()
    tx = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    try:
        yield session
    finally:
        session.close()
        tx.rollback()
        conn.close()
        engine.dispose()


def _org(db, **kw):
    org = Organization(id=uuid.uuid4(), name="t", timezone="UTC", **kw)
    db.add(org)
    db.flush()
    return org


@pytest.fixture()
def org(db):
    return _org(db, mcp_funnel_build_enabled=True, mcp_scorecard_write_enabled=True)


def _funnel(db, org, steps=("q1", "q2"), **kw):
    f = Funnel(id=uuid.uuid4(), org_id=org.id, name="F", **kw)
    db.add(f)
    db.flush()
    for i, name in enumerate(steps, 1):
        db.add(FunnelStep(org_id=org.id, funnel_id=f.id, step_order=i, event_name=name, label=name.upper()))
    db.commit()
    return f


def _event(db, f, name, at, visitor="v", host=None, is_test=None, url=None):
    meta = {"page_url": url} if url else ({"page_host": host} if host else {})
    e = Event(
        id=uuid.uuid4(), org_id=f.org_id, funnel_id=f.id, type="funnel_event", event_name=name,
        visitor_id=visitor, event_metadata=meta, occurred_at=at, received_at=at, is_test=is_test,
    )
    db.add(e)
    db.commit()
    return e


def _user(org):
    return SimpleNamespace(id=None, org_id=org.id, selected_org_id=org.id)


def _call(db, org, tool, ctx=CTX, **args):
    return json.loads(mcp._run_tool(tool, args, org.id, db, user_id=None, auth_ctx=ctx)["content"][0]["text"])


def _analytics(db, org, f, **kw):
    kw = {"range_days": 30, "start": None, "end": None, **kw}
    return api.get_funnel_analytics(funnel_id=f.id, db=db, current_user=_user(org), **kw)


def _names(db, f):
    return [s.event_name for s in rules.load_steps(db, f)]


# ------------------------------------------------------------------ ingest
def _ingest(db, f, monkeypatch, origin=None, **meta):
    monkeypatch.setattr(api, "_enrich_and_process_event", lambda *a, **k: None)
    request = SimpleNamespace(headers={"origin": origin} if origin else {}, client=None)
    fn = getattr(api.ingest_event, "__wrapped__", api.ingest_event)
    out = fn(event_data=EventIn(funnel_id=f.id, event_name="q1", metadata=meta), request=request, db=db)
    event_id = out["event_id"] if isinstance(out, dict) else out.event_id
    return db.get(Event, event_id)


def test_ingest_marks_test_events(db, org, monkeypatch):
    f = _funnel(db, org, env="production")
    assert _ingest(db, f, monkeypatch, page_url="http://localhost:5173/").is_test is True
    assert _ingest(db, f, monkeypatch, origin="http://127.0.0.1:3000").is_test is True
    live = _ingest(db, f, monkeypatch, page_url="https://go.example.com/a", page_host="localhost")
    assert live.is_test is False and live.event_metadata["page_host"] == "go.example.com"
    assert _ingest(db, f, monkeypatch).is_test is False
    f.env = "staging"
    db.commit()
    assert _ingest(db, f, monkeypatch, page_url="https://go.example.com/a").is_test is True


# ------------------------------------------------------------------ analytics
def test_analytics_hide_test_events_and_count_from_step_change(db, org):
    f = _funnel(db, org)
    now = datetime.utcnow()
    _event(db, f, "q1", now - timedelta(days=5), "old")
    _event(db, f, "q1", now - timedelta(days=1), "new")
    _event(db, f, "q2", now - timedelta(days=1), "new")
    _event(db, f, "q1", now - timedelta(days=1), "dev", is_test=True)
    a = _analytics(db, org, f)
    assert (a.total_visitors, a.total_conversions, a.hidden_test_events, a.steps_note) == (2, 1, 1, None)

    f.steps_changed_at = now - timedelta(days=2)
    db.commit()
    a = _analytics(db, org, f)
    assert a.total_visitors == 1 and a.steps_note and not a.range_before_steps_change
    day = (now - timedelta(days=5)).date().isoformat()
    a = _analytics(db, org, f, start=day, end=day)
    assert a.total_visitors == 0 and a.range_before_steps_change


# ------------------------------------------------------------------ REST step edits
def test_rest_step_edits_reset_only_when_the_list_changes(db, org):
    f = _funnel(db, org)
    first = rules.load_steps(db, f)[0]
    edit = lambda **kw: api.update_funnel_step(f.id, first.id, FunnelStepUpdate(**kw), db=db, current_user=_user(org))
    edit(label="New label")
    assert f.steps_changed_at is None
    edit(event_name="q1b")
    changed = f.steps_changed_at
    assert changed is not None
    edit(event_name="q1b")
    assert f.steps_changed_at == changed


def test_first_step_of_a_new_funnel_is_not_a_reset(db, org):
    f = _funnel(db, org, steps=())
    api.create_funnel_step(f.id, FunnelStepCreate(step_order=1, event_name="q1"), db=db, current_user=_user(org))
    assert f.steps_changed_at is None


# ------------------------------------------------------------------ MCP tools
def test_writes_need_scope_and_their_own_switch(db, org):
    f = _funnel(db, org)
    args = {"funnel_id": str(f.id), "steps": [{"event_name": "x"}], "apply": True}
    assert _call(db, org, "replace_funnel_steps", ctx={"scope": "clients:read"}, **args)["error"] == "insufficient_scope"
    org.mcp_funnel_build_enabled = False  # scorecard writes stay on
    db.commit()
    for tool in ("replace_funnel_steps", "save_funnel", "mark_funnel_test_events"):
        assert _call(db, org, tool, **args)["error"] == "funnel_building_disabled"
    assert _names(db, f) == ["q1", "q2"]


def test_replace_steps_previews_then_applies_and_keeps_ids(db, org):
    f = _funnel(db, org)
    q2 = rules.load_steps(db, f)[1].id
    args = {"funnel_id": str(f.id), "steps": [{"event_name": "q2"}, {"event_name": "q3", "label": "Three"}]}
    preview = _call(db, org, "replace_funnel_steps", **args)
    assert preview["applied"] is False and preview["resets_step_analytics"] is True
    assert preview["added"] == ["q3"] and preview["removed"] == ["q1"]
    assert _names(db, f) == ["q1", "q2"] and f.steps_changed_at is None

    assert _call(db, org, "replace_funnel_steps", apply="true", **args)["error"] == "invalid_input"
    done = _call(db, org, "replace_funnel_steps", apply=True, **args)
    assert done["applied"] and f.steps_changed_at is not None
    steps = rules.load_steps(db, f)
    assert [(s.step_order, s.event_name, s.label) for s in steps] == [(1, "q2", "Q2"), (2, "q3", "Three")]
    assert steps[0].id == q2

    at = f.steps_changed_at
    again = _call(db, org, "replace_funnel_steps", apply=True, **args)
    assert again["resets_step_analytics"] is False and f.steps_changed_at == at


def test_reset_date_can_be_moved_back(db, org):
    f = _funnel(db, org)
    steps = [{"event_name": "q1"}, {"event_name": "q2"}]
    out = _call(db, org, "replace_funnel_steps", funnel_id=str(f.id), steps=steps, changed_at="2026-01-05", apply=True)
    assert out["resets_step_analytics"] and f.steps_changed_at == datetime(2026, 1, 5)
    out = _call(db, org, "replace_funnel_steps", funnel_id=str(f.id), steps=steps, changed_at="2999-01-01", apply=True)
    assert out["error"] == "invalid_input"


def test_mark_test_events_preview_apply_undo(db, org):
    f = _funnel(db, org)
    now = datetime.utcnow()
    _event(db, f, "q1", now, url="http://localhost:5173/quiz")
    _event(db, f, "q1", now, url="https://go.example.com/quiz")
    _event(db, f, "q2", now - timedelta(days=9))
    fid = str(f.id)
    assert _call(db, org, "mark_funnel_test_events", funnel_id=fid)["error"] == "invalid_input"
    p = _call(db, org, "mark_funnel_test_events", funnel_id=fid, host="localhost")
    assert p["matching_events"] == 1 and p["groups"][0]["host"] == "localhost" and p["updated"] == 0
    a = _call(db, org, "mark_funnel_test_events", funnel_id=fid, host="localhost", apply=True)
    assert (a["updated"], a["remaining"]) == (1, 0)
    assert _analytics(db, org, f).hidden_test_events == 1
    u = _call(db, org, "mark_funnel_test_events", funnel_id=fid, host="localhost", undo=True, apply=True)
    assert u["updated"] == 1 and _analytics(db, org, f).hidden_test_events == 0
    w = _call(db, org, "mark_funnel_test_events", funnel_id=fid, host="*.example.com")
    assert w["matching_events"] == 1
    day = (now - timedelta(days=9)).date().isoformat()
    assert _call(db, org, "mark_funnel_test_events", funnel_id=fid, start=day, end=day)["matching_events"] == 1


def test_save_funnel_create_and_update(db, org):
    out = _call(db, org, "save_funnel", name="Quiz", stage="staging", test_hosts=["*.vercel.app"])
    assert out["created"] and "warning" in out
    out = _call(db, org, "save_funnel", funnel_id=out["funnel_id"], stage="production")
    assert out["stage"] == "production" and out["test_hosts"] == ["*.vercel.app"] and "warning" not in out
    assert _call(db, org, "save_funnel")["error"] == "invalid_input"
    assert _call(db, org, "save_funnel", name="x", stage="live")["error"] == "invalid_input"
    assert _call(db, org, "save_funnel", funnel_id="nope", name="x")["error"] == "invalid_input"


def test_setup_and_snippets(db, org):
    f = _funnel(db, org)
    _event(db, f, "q1", datetime.utcnow(), url="http://localhost:5173/", is_test=True)
    _event(db, f, "q2", datetime.utcnow(), url="https://go.example.com/")
    s = _call(db, org, "get_funnel_setup", ctx={"scope": "clients:read"}, funnel_id=str(f.id))
    assert [x["event_name"] for x in s["steps"]] == ["q1", "q2"]
    assert s["steps"][0]["last_event_at"] is None and s["steps"][1]["last_event_at"]
    assert {h["host"]: h["test_events"] for h in s["hosts_seen"]} == {"localhost": 1, "go.example.com": 0}
    snip = _call(db, org, "get_funnel_tracking_snippet", funnel_id=str(f.id), kind="steps")
    assert snip["event_names"] == ["q1", "q2"]
    assert _call(db, org, "get_funnel_tracking_snippet", funnel_id=str(f.id), kind="x")["error"] == "invalid_input"


def test_other_orgs_funnel_is_not_reachable(db, org):
    other = _funnel(db, _org(db))
    fid = str(other.id)
    calls = [
        ("get_funnel_setup", {}),
        ("get_funnel_tracking_snippet", {"kind": "visitor"}),
        ("save_funnel", {"name": "stolen"}),
        ("replace_funnel_steps", {"steps": [{"event_name": "x"}], "apply": True}),
        ("mark_funnel_test_events", {"host": "localhost", "apply": True}),
    ]
    for tool, args in calls:
        assert "not found" in _call(db, org, tool, funnel_id=fid, **args)["error"].lower(), tool
    db.expire_all()
    assert other.name == "F" and _names(db, other) == ["q1", "q2"]


def test_scorecard_list_is_all_or_nothing(db, org):
    f = _funnel(db, org)
    fid = str(f.id)
    count = lambda: db.query(FunnelScorecardOverride).filter_by(org_id=org.id).count()
    good = [
        {"week_start": "2026-12-07", "metric_key": "visitors", "value": 10},
        {"week_start": "2026-12-07", "metric_key": "leads", "value": 3},
    ]
    for bad in (
        {"week_start": "2026-12-14", "metric_key": "ad_spend", "value": 1},
        {"week_start": "2026-12-14", "metric_key": "nope", "value": 1},
        {"week_start": "2026-12-14", "metric_key": "leads", "value": -1},
        {"week_start": "2026-12-14", "metric_key": "leads"},
        {"week_start": "2026-12-09", "metric_key": "leads", "value": 4},  # same week as an edit above
    ):
        out = _call(db, org, "set_funnel_scorecard_metric", funnel_id=fid, edits=good + [bad])
        assert out["error"] and out["edit"] == 3
        assert count() == 0
    out = _call(db, org, "set_funnel_scorecard_metric", funnel_id=fid, edits=good)
    assert out["saved"] == 2 and count() == 2
    out = _call(db, org, "set_funnel_scorecard_metric", funnel_id=fid, edits=[{**e, "value": None} for e in good])
    assert out["saved"] == 2 and count() == 0

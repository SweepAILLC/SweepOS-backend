"""Funnel builder end to end on Postgres: ingest marking, resets, MCP tools, org isolation."""
from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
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
    _event(db, f, "q1", datetime.utcnow())
    first = rules.load_steps(db, f)[0]
    edit = lambda **kw: api.update_funnel_step(f.id, first.id, FunnelStepUpdate(**kw), db=db, current_user=_user(org))
    edit(label="New label")
    assert f.steps_changed_at is None
    edit(event_name="q1b")
    changed = f.steps_changed_at
    assert changed is not None
    edit(event_name="q1b")
    assert f.steps_changed_at == changed


def test_building_a_new_funnel_step_by_step_is_not_a_reset(db, org):
    f = _funnel(db, org, steps=())
    add = lambda n: api.create_funnel_step(
        f.id, FunnelStepCreate(step_order=n, event_name=f"q{n}"), db=db, current_user=_user(org)
    )
    add(1)
    add(2)
    assert f.steps_changed_at is None
    _event(db, f, "q1", datetime.utcnow())
    add(3)
    assert f.steps_changed_at is not None


@pytest.mark.parametrize("edit", ["reorder", "delete"])
def test_rest_reorder_and_delete_reset(db, org, edit):
    f = _funnel(db, org)
    _event(db, f, "q1", datetime.utcnow())
    one, two = rules.load_steps(db, f)
    if edit == "reorder":
        orders = [{"step_id": str(one.id), "step_order": 2}, {"step_id": str(two.id), "step_order": 1}]
        api.reorder_funnel_steps(f.id, orders, db=db, current_user=_user(org))
        assert _names(db, f) == ["q2", "q1"]
    else:
        api.delete_funnel_step(f.id, one.id, db=db, current_user=_user(org))
        assert _names(db, f) == ["q2"]
    assert f.steps_changed_at is not None


# ------------------------------------------------------------------ REST settings and snippets
def test_tracking_snippet_endpoint_errors(db, org):
    f = _funnel(db, org)
    get = lambda who, kind: api.get_funnel_tracking_snippet(
        f.id, kind=kind, video_selector=None, event_prefix=None, db=db, current_user=_user(who)
    )
    assert "q1" in get(org, "steps")["snippet"]
    for who, kind, code in ((org, "nope", 400), (_org(db), "steps", 404)):
        with pytest.raises(HTTPException) as err:
            get(who, kind)
        assert err.value.status_code == code


def test_build_switch_needs_an_admin_and_a_real_true(db, org, monkeypatch):
    from app.api import integrations
    from app.services import org_user_context

    save = lambda value: integrations.set_mcp_funnel_build_enabled({"enabled": value}, db=db, current_user=_user(org))
    monkeypatch.setattr(org_user_context, "user_can_manage_org_integrations", lambda *a: False)
    with pytest.raises(HTTPException) as err:
        save(False)
    assert err.value.status_code == 403 and org.mcp_funnel_build_enabled is True
    monkeypatch.setattr(org_user_context, "user_can_manage_org_integrations", lambda *a: True)
    assert save("true") == {"enabled": False}
    assert save(True) == {"enabled": True}


def test_funnels_write_is_advertised_but_not_granted_by_default():
    from app.services.mcp_oauth_service import advertised_scopes, mcp_scopes

    assert "funnels:write" in advertised_scopes() and "funnels:write" not in mcp_scopes()


# ------------------------------------------------------------------ other funnel numbers
def test_scorecard_visitors_leave_out_test_events(db, org):
    from app.services.funnel_scorecard import weekly_metric_values

    f = _funnel(db, org)
    now = datetime.utcnow()
    _event(db, f, "q1", now, "real")
    _event(db, f, "q1", now, "dev", is_test=True)
    week = now.date() - timedelta(days=now.weekday())
    values, _ = weekly_metric_values(db, org.id, [week], None, f.id, {f.id}, include_ads=True)
    assert values["visitors"] == [1]


def test_simulator_conversion_counts_both_sides_from_the_step_change(db, org):
    from app.models.client import Client
    from app.services.funnel_simulator import _lp_conversion, _new_lead_universe

    f = _funnel(db, org)
    now = datetime.now(timezone.utc)
    start, end = now - timedelta(days=20), now + timedelta(minutes=5)
    for days, who in ((10, "old"), (1, "new")):
        at = now - timedelta(days=days)
        _event(db, f, "q1", at.replace(tzinfo=None), who)
        db.add(Client(
            id=uuid.uuid4(), org_id=org.id, first_name=who, created_at=at.replace(tzinfo=None),
            meta={"prospect": {"funnel_id": str(f.id), "captured_at": at.isoformat()}},
        ))
    _event(db, f, "q1", (now - timedelta(days=1)).replace(tzinfo=None), "dev", is_test=True)
    db.commit()
    leads = len(_new_lead_universe(db, org.id, [f.id], start, end))
    assert leads == 2
    before = _lp_conversion(db, org.id, [f], leads, start, end)
    assert (before["sample_n"], before["sample_d"]) == (2, 2)
    f.steps_changed_at = (now - timedelta(days=5)).replace(tzinfo=None)
    db.commit()
    after = _lp_conversion(db, org.id, [f], leads, start, end)
    assert (after["sample_n"], after["sample_d"]) == (1, 1)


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
    _event(db, f, "q1", datetime.utcnow())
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


def test_mark_rejects_dates_that_are_not_strings(db, org):
    f = _funnel(db, org)
    old = _event(db, f, "q1", datetime.utcnow() - timedelta(days=400))
    out = _call(db, org, "mark_funnel_test_events", funnel_id=str(f.id), start=20261201, end="2026-12-31", apply=True)
    assert out["error"] == "invalid_input" and old.is_test is None


def test_stage_is_read_the_same_way_everywhere(db, org):
    f = _funnel(db, org, env="Staging")
    assert rules.is_test_event(f, "go.example.com") is True
    assert _call(db, org, "get_funnel_setup", funnel_id=str(f.id))["counts_new_events"] is False
    assert "warning" in _call(db, org, "save_funnel", funnel_id=str(f.id), name="G")


# ------------------------------------------------------------------ test leads
@pytest.fixture()
def quiet(monkeypatch):
    """No Discord, email or inbox side effects; the notification row is still written."""
    from app.services import funnel_lead_notifications as notes

    monkeypatch.setattr(notes, "_record_inbox_lead", lambda *a, **k: None)
    from app.services import discord_notify

    for name in dir(discord_notify):
        if name.startswith(("notify", "send", "post")) and callable(getattr(discord_notify, name)):
            monkeypatch.setattr(discord_notify, name, lambda *a, **k: None)


def _submit(db, f, origin="https://go.example.com", **lead):
    from app.models.client import Client
    from app.schemas.funnel import FunnelLeadIn

    request = SimpleNamespace(headers={"origin": origin} if origin else {}, client=None)
    fn = getattr(api.create_lead_from_funnel, "__wrapped__", api.create_lead_from_funnel)
    out = fn(lead_data=FunnelLeadIn(funnel_id=f.id, **lead), request=request, db=db)
    return db.get(Client, out.client_id)


def _is_test(client):
    return ((client.meta or {}).get("prospect") or {}).get("test_lead") is True


def _call_booked(db, client, **kw):
    from app.models.client_checkin import ClientCheckIn

    now = datetime.now(timezone.utc)
    row = dict(
        id=uuid.uuid4(), org_id=client.org_id, client_id=client.id, is_sales_call=True, cancelled=False,
        completed=True, no_show=False, start_time=now, event_id=str(uuid.uuid4()), provider="calcom", attendee_email=client.email,
    )
    db.add(ClientCheckIn(**{**row, **kw}))
    db.commit()


def _facts(db, org, **kw):
    from app.services.kpi_integration_sync import collect_funnel_facts

    today = datetime.now(timezone.utc).date()
    return collect_funnel_facts(db, org.id, today - timedelta(days=3), today + timedelta(days=1), **kw)


def _universe(db, org, f):
    from app.services.funnel_simulator import _new_lead_universe

    now = datetime.now(timezone.utc)
    return {cid for cid, _at in _new_lead_universe(db, org.id, [f.id], now - timedelta(days=3), now + timedelta(minutes=5))}


@pytest.mark.parametrize(
    "stage,origin,test",
    [
        ("production", "http://localhost:3000", True),
        ("production", "https://pre.example.com", True),
        ("staging", "https://go.example.com", True),
        ("development", None, True),
        ("production", "https://go.example.com", False),
        ("production", None, False),
        (None, "https://go.example.com", False),
    ],
)
def test_submission_from_a_test_page_makes_a_marked_client(db, org, quiet, stage, origin, test):
    f = _funnel(db, org, env=stage, test_hosts=["pre.example.com"])
    client = _submit(db, f, origin=origin, email="ada@example.com")
    assert client.source_funnel_id == f.id and _is_test(client) is test


def test_test_leads_and_their_calls_stay_out_of_every_funnel_number(db, org, quiet):
    from app.services.funnel_scorecard import weekly_metric_values
    from app.services.kpi_integration_sync import paid_leads_by_day

    f = _funnel(db, org, env="production")
    real = _submit(db, f, email="real@example.com")
    test = _submit(db, f, origin="http://localhost:3000", email="test@example.com")
    for client in (real, test):
        _call_booked(db, client, sale_closed=True)

    for scope in ({}, {"channel": "paid"}, {"funnel_id": f.id}):
        facts = _facts(db, org, **scope)
        for got in (facts.opt_ins, facts.booked, facts.showed, facts.closed):
            assert set(got) == {real.id}
    now = datetime.now(timezone.utc)
    week = now.date() - timedelta(days=now.weekday())
    for fid in (f.id, None):
        values, _ = weekly_metric_values(db, org.id, [week], None, fid, {f.id}, include_ads=True)
        assert [values[k] for k in ("leads", "calls_on_calendar", "live_calls", "deals_closed")] == [[1]] * 4
    assert sum(paid_leads_by_day(db, org.id, now.date() - timedelta(days=1), now.date() + timedelta(days=1)).values()) == 1
    assert _universe(db, org, f) == {real.id}

    listed = api.list_funnel_leads(funnel_id=f.id, limit=200, db=db, current_user=_user(org)).leads
    assert {x.client_id: x.is_test for x in listed} == {real.id: False, test.id: True}
    from app.api.clients.grid import get_client_grid_details

    grid = get_client_grid_details(db=db, current_user=_user(org))
    assert {x.client_id: x.is_test for x in grid} == {real.id: False, test.id: True}


def test_simulator_ignores_test_leads_without_notifications(db, org, quiet):
    from app.models.funnel_lead_notification import FunnelLeadNotification

    f = _funnel(db, org)
    _submit(db, f, origin="http://localhost:3000", email="test@example.com")
    db.query(FunnelLeadNotification).filter(FunnelLeadNotification.org_id == org.id).delete()
    db.commit()
    assert _universe(db, org, f) == set()


def test_first_real_submission_counts_from_then(db, org, quiet):
    f = _funnel(db, org)
    client = _submit(db, f, origin="http://localhost:3000", email="ada@example.com")
    _submit(db, f, email="ada@example.com", partial=True)
    assert _is_test(client) and not _facts(db, org).opt_ins  # started, not submitted
    before = datetime.now(timezone.utc)
    assert _submit(db, f, email="ada@example.com").id == client.id
    assert not _is_test(client) and client.opted_in_at >= before
    assert "partial_pending" not in client.meta["prospect"]
    assert set(_facts(db, org).opt_ins) == {client.id} == _universe(db, org, f)
    # Testing again later doesn't hide the lead.
    opted = client.opted_in_at
    _submit(db, f, origin="http://localhost:3000", email="ada@example.com")
    assert not _is_test(client) and client.opted_in_at == opted


def test_test_submission_never_changes_a_real_client(db, org, quiet):
    from app.models.client import Client

    live, staging = _funnel(db, org), _funnel(db, org, env="staging")
    paid = _submit(db, live, email="paid@example.com", utm={"source": "meta"})
    captured = paid.meta["prospect"]["captured_at"]
    _submit(db, staging, email="paid@example.com", utm={"source": "me"}, opt_in_data={"goal": "x"})
    p = paid.meta["prospect"]
    assert not _is_test(paid) and paid.source_funnel_id == live.id
    assert (p["funnel_id"], p["captured_at"], p["utm"]["source"]) == (str(live.id), captured, "meta")
    assert p["opt_in_data"] == {"goal": "x"}

    # No channel yet, or an abandoned form: a test must not turn either into an opt-in.
    legacy = Client(id=uuid.uuid4(), org_id=org.id, email="old@example.com", source_channel=None)
    db.add(legacy)
    db.commit()
    db.query(Client).filter(Client.id == legacy.id).update({"source_channel": None})
    db.commit()
    _submit(db, staging, email="old@example.com")
    assert legacy.source_funnel_id is None and legacy.source_channel != "paid"
    left = _submit(db, live, email="left@example.com", partial=True)
    _submit(db, staging, email="left@example.com")
    assert left.meta["prospect"]["opt_in_pending"] is True and left.opted_in_at is None


def test_redelivered_test_submission_stays_a_test_after_going_live(db, org, quiet):
    from app.schemas.funnel import FunnelLeadIn
    from app.services.funnel_leads import upsert_funnel_lead

    f = _funnel(db, org, env="staging")
    lead = FunnelLeadIn(funnel_id=f.id, email="ada@example.com")
    client = upsert_funnel_lead(db, f, lead, external_id="sub-1", reattribute=True).client
    f.env = "production"
    db.commit()
    upsert_funnel_lead(db, f, lead, external_id="sub-1", reattribute=True)
    assert _is_test(client)
    upsert_funnel_lead(db, f, lead, external_id="sub-2", reattribute=True)
    assert not _is_test(client)


def test_merging_a_test_lead_keeps_the_real_card(db, org, quiet):
    from app.models.client import Client
    from app.services.client_merge_service import _merge_origin

    f = _funnel(db, org)

    def cards(n):
        test = _submit(db, f, origin="http://localhost:3000", email=f"t{n}@example.com")
        organic = Client(id=uuid.uuid4(), org_id=org.id, email=f"o{n}@example.com", source_channel="organic")
        db.add(organic)
        db.commit()
        return test, organic

    for n, keep_test in ((1, True), (2, False)):
        test, organic = cards(n)
        keep, other = (test, organic) if keep_test else (organic, test)
        _merge_origin(keep, [other])
        assert not _is_test(keep)
        assert (keep.source_channel, keep.source_funnel_id, keep.opted_in_at) == ("organic", None, None)

    test = _submit(db, f, origin="http://localhost:3000", email="a@example.com")
    paid = _submit(db, f, email="b@example.com")
    _merge_origin(test, [paid])
    assert not _is_test(test) and test.source_channel == "paid" and test.source_funnel_id == f.id
    one, two = (_submit(db, f, origin="http://localhost:3000", email=f"{x}@example.com") for x in "cd")
    _merge_origin(one, [two])
    assert _is_test(one)


def test_undo_brings_back_leads_from_a_live_funnel_left_in_staging(db, org, quiet):
    f = _funnel(db, org, env="staging")
    other = _funnel(db, org, env="staging")
    mine, theirs = _submit(db, f, email="a@example.com"), _submit(db, other, email="b@example.com")
    day = (datetime.utcnow() - timedelta(days=1)).date().isoformat()
    args = {"funnel_id": str(f.id), "start": day, "undo": True}
    assert _call(db, org, "mark_funnel_test_events", **args)["matching_test_leads"] == 1
    assert _is_test(mine)
    by_host = _call(db, org, "mark_funnel_test_events", **args, host="go.example.com", apply=True)
    assert "matching_test_leads" not in by_host and _is_test(mine)
    done = _call(db, org, "mark_funnel_test_events", **args, apply=True)
    assert (done["updated_test_leads"], done["remaining_test_leads"]) == (1, 0)
    db.refresh(mine)
    assert not _is_test(mine) and _is_test(theirs)
    assert set(_facts(db, org).opt_ins) == {mine.id}


def test_test_submission_leaves_no_attribution_on_a_real_client(db, org, quiet):
    from app.models.client import Client
    from app.models.funnel_lead_notification import FunnelLeadNotification

    live, staging = _funnel(db, org), _funnel(db, org, env="staging")
    no_utm = _submit(db, live, email="paid@example.com")
    _submit(db, staging, email="paid@example.com", utm={"source": "meta", "content": "ad-1"})
    assert not no_utm.meta["prospect"].get("utm") and no_utm.meta["prospect"]["funnel_id"] == str(live.id)

    organic = Client(id=uuid.uuid4(), org_id=org.id, email="organic@example.com", source_channel="organic")
    db.add(organic)
    db.commit()
    _submit(db, staging, email="organic@example.com", utm={"source": "meta"}, quiz_answers={"q": "a"})
    prospect = organic.meta["prospect"]
    assert prospect["quiz_answers"] == {"q": "a"}
    assert not {"funnel_id", "captured_at", "utm", "test_lead"} & set(prospect)

    # The funnel goes live and they submit for real the same day: a fresh capture that notifies.
    def notes():
        return db.query(FunnelLeadNotification).filter(FunnelLeadNotification.client_id == organic.id).count()

    before = notes()
    staging.env = "production"
    db.commit()
    _submit(db, staging, email="organic@example.com")
    assert notes() == before + 1 and organic.meta["prospect"]["funnel_id"] == str(staging.id)


def test_going_live_drops_the_utm_used_while_testing(db, org, quiet):
    f = _funnel(db, org)
    for real_utm, kept in ((None, None), ({"source": "meta"}, "meta")):
        email = f"{kept}@example.com"
        client = _submit(db, f, origin="http://localhost:3000", email=email, utm={"source": "me"})
        _submit(db, f, email=email, **({"utm": real_utm} if real_utm else {}))
        assert (client.meta["prospect"].get("utm") or {}).get("source") == kept


def test_removing_a_test_lead_does_not_make_it_count(db, org, quiet):
    f = _funnel(db, org)
    client = _submit(db, f, origin="http://localhost:3000", email="ada@example.com")
    _call_booked(db, client)
    api.delete_funnel_lead(f.id, client.id, db=db, current_user=_user(org))
    db.refresh(client)
    assert client.meta["prospect"] == {"test_lead": True}
    assert not _facts(db, org).opt_ins and not _universe(db, org, f)
    _submit(db, f, email="ada@example.com")  # a real submission still counts
    assert set(_facts(db, org).opt_ins) == {client.id}


def test_alerts_say_when_a_lead_is_a_test(db, org, quiet):
    from app.models.funnel_lead_notification import FunnelLeadNotification

    f = _funnel(db, org)
    _submit(db, f, origin="http://localhost:3000", first_name="Ada", email="ada@example.com")
    _submit(db, f, first_name="Bo", email="bo@example.com")
    names = {n.lead_name for n in db.query(FunnelLeadNotification).filter(FunnelLeadNotification.funnel_id == f.id)}
    assert names == {"[Test] Ada", "Bo"}


def test_test_submission_keeps_a_real_clients_contact_details(db, org, quiet):
    f = _funnel(db, org)
    client = _submit(db, f, email="ada@example.com", first_name="Ada", phone="+15550001111", notes="real")
    _submit(
        db, f, origin="http://localhost:3000", email="ada@example.com",
        first_name="Tester", phone="5555555555", instagram="tester", notes="test",
    )
    assert (client.first_name, client.phone, client.instagram, client.notes) == ("Ada", "+15550001111", None, "real")


def test_steps_of_one_test_on_a_real_client_notify_once(db, org, quiet):
    from app.models.client import Client
    from app.models.funnel_lead_notification import FunnelLeadNotification
    from app.schemas.funnel import FunnelLeadIn
    from app.services.funnel_leads import upsert_funnel_lead

    staging = _funnel(db, org, env="staging")
    client = Client(
        id=uuid.uuid4(), org_id=org.id, email="ada@example.com", phone="+15550001111", source_channel="organic",
    )
    db.add(client)
    db.commit()
    results = [
        upsert_funnel_lead(
            db, staging, FunnelLeadIn(funnel_id=staging.id, email="ada@example.com", quiz_answers={f"q{i}": "a"}),
            external_id="sub-1", reattribute=True,
        )
        for i in range(4)
    ]
    assert [r.duplicate for r in results] == [False, True, True, True]
    assert db.query(FunnelLeadNotification).filter(FunnelLeadNotification.client_id == client.id).count() == 1
    assert "notified_stage" not in client.meta["prospect"] and client.source_channel == "organic"


@pytest.mark.parametrize("keep_test", [True, False])
@pytest.mark.parametrize("channel", ["paid", "organic"])
def test_merging_in_a_test_lead_brings_only_its_answers(db, org, quiet, keep_test, channel):
    from app.models.client import Client
    from app.services.client_merge_service import merge_into

    f, live = _funnel(db, org), _funnel(db, org)
    test = _submit(
        db, f, origin="http://localhost:3000", email="t@example.com",
        utm={"source": "me", "content": "ad-1"}, visitor_id="tester", quiz_answers={"q": "a"},
    )
    if channel == "paid":
        real = _submit(db, live, email="r@example.com")
    else:
        real = Client(id=uuid.uuid4(), org_id=org.id, email="r@example.com", source_channel="organic")
        db.add(real)
        db.commit()
    keep, other = (test, real) if keep_test else (real, test)
    merge_into(db, org.id, keep, [other])
    db.commit()
    prospect = keep.meta["prospect"]
    assert prospect["quiz_answers"] == {"q": "a"}
    assert not {"utm", "visitor_id", "test_lead"} & {k for k, v in prospect.items() if v}
    assert prospect.get("funnel_id") == (str(live.id) if channel == "paid" else None)
    assert not _universe(db, org, f)
    assert _universe(db, org, live) == ({keep.id} if channel == "paid" else set())


def test_inbox_keeps_a_test_and_a_real_lead_apart(monkeypatch):
    from app.services import funnel_lead_notifications as notes, inbox_events

    rows = []
    monkeypatch.setattr(inbox_events, "record_event", lambda org_id, cat, kind, title, **kw: rows.append((kind, title, kw["dedupe_key"])))
    client = SimpleNamespace(id=uuid.uuid4(), first_name="Ada", last_name=None)
    for is_test in (True, False):
        notes._record_inbox_lead(uuid.uuid4(), client, None, None, stage="complete", is_new_client=True, is_test=is_test)
    (k1, t1, d1), (k2, t2, d2) = rows
    assert (k1, k2) == ("lead_test_complete", "lead_complete") and d1 != d2
    assert t1.endswith("[Test] Ada") and "Test" not in t2


def test_answers_leave_out_the_test_marker():
    assert api._flatten_answers({"test_lead": True, "quiz_answers": {"q": "a"}}) == {"q": "a"}

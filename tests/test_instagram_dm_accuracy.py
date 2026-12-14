"""Accuracy and reliability of the DM features: thread history, KPI starts, connection date,
bookings, Facebook-login refresh, and the rate guard on a real Redis."""
import json
import os
import uuid
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from app.models.client import Client
from app.models.client_checkin import ClientCheckIn
from app.models.instagram_conversation import InstagramConversation
from app.models.oauth_token import OAuthProvider, OAuthToken
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.services import instagram_dm_kpi_sync as K
from app.services import instagram_dm_reconcile as R
from app.services import instagram_dm_send as S
from app.services import instagram_login_client as ig_login
from app.services import meta_graph_client as meta
from app.services import meta_rate_guard as guard
from app.services.instagram_dm_ingest import ingest_messaging_event as ingest
from tests.test_instagram_dm_ingest import IG, _encryption_key, _msg, _org, db, pg  # noqa: F401

LEAD = "990000000000501"
LEAD_2 = "990000000000502"
IG_2 = "17841400000000002"
UTC = ZoneInfo("UTC")


def _ms(dt):
    return int(dt.timestamp() * 1000)


def _iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%S+0000")


def _conv(db, org, lead=LEAD):
    return (
        db.query(InstagramConversation)
        .filter(InstagramConversation.org_id == org.id, InstagramConversation.ig_thread_id == lead)
        .one()
    )


def _connected_at(db, org, when):
    db.query(OAuthToken).filter(OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).update(
        {"created_at": when.astimezone(timezone.utc).replace(tzinfo=None)}
    )
    db.commit()


# --- thread history ---------------------------------------------------------------------


@pg
def test_history_check_moves_an_old_thread_back_to_its_real_start(monkeypatch, db):
    org = _org(db)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    old = now - timedelta(days=90)
    # Webhook: someone from months ago writes again today.
    ingest(db, org.id, IG, _msg("w1", "long time!", sender=LEAD, ts=_ms(now)))
    db.commit()
    assert _conv(db, org).history_checked_at is None

    calls = []

    def fake_get(path, params):
        calls.append((path, params.get("user_id")))
        if params.get("user_id"):
            return {"data": [{"messages": {"data": [
                {"id": "w1", "created_time": _iso(now), "from": {"id": LEAD}, "message": "long time!"},
                {"id": "o1", "created_time": _iso(old), "from": {"id": IG}, "message": "hey"},
            ]}}]}
        return {"data": []}  # the recent-thread list is empty in this test

    monkeypatch.setattr(S, "_connection", lambda db, org_id: ("instagram_login", "tok", {}, IG))
    monkeypatch.setattr(ig_login, "_get", fake_get)
    assert R.reconcile_org(db, org.id)["stored"] == 1
    conv = _conv(db, org)
    assert R._aware(conv.first_message_at) == old and conv.history_checked_at is not None
    assert (f"{IG}/conversations", LEAD) in calls
    # Checked once: the next run does not ask again.
    calls.clear()
    R.reconcile_org(db, org.id)
    assert all(uid is None for _p, uid in calls)


@pg
def test_history_check_gives_up_on_a_refused_thread_but_retries_after_a_throttle(monkeypatch, db):
    org = _org(db)
    now = datetime.now(timezone.utc)
    ingest(db, org.id, IG, _msg("a1", "hi", sender=LEAD, ts=_ms(now)))
    ingest(db, org.id, IG, _msg("b1", "yo", sender=LEAD_2, ts=_ms(now - timedelta(minutes=1))))
    db.commit()
    monkeypatch.setattr(S, "_connection", lambda db, org_id: ("instagram_login", "tok", {}, IG))

    def refused(path, params):
        if params.get("user_id"):
            raise ig_login.InstagramLoginError("User consent is required", status_code=400)
        return {"data": []}

    monkeypatch.setattr(ig_login, "_get", refused)
    R.reconcile_org(db, org.id)
    assert _conv(db, org).history_checked_at is not None
    assert _conv(db, org, LEAD_2).history_checked_at is not None

    org2 = _org(db, ig_account=IG_2)
    ingest(db, org2.id, IG_2, _msg("c1", "hi", sender=LEAD, recipient=IG_2, ts=_ms(now)))
    db.commit()
    monkeypatch.setattr(S, "_connection", lambda db, org_id: ("instagram_login", "tok", {}, IG_2))

    def throttled(path, params):
        if params.get("user_id"):
            raise ig_login.InstagramLoginError("Instagram rate limit reached", status_code=429)
        return {"data": []}

    monkeypatch.setattr(ig_login, "_get", throttled)
    R.reconcile_org(db, org2.id)
    assert _conv(db, org2).history_checked_at is None


@pg
def test_facebook_login_refresh_lists_threads_through_the_page(monkeypatch, db):
    org = _org(db)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    paths = []

    def fake_get(path, params):
        paths.append(path)
        if path == "PAGE1/conversations" and not params.get("user_id"):
            return {"data": [{"id": "t1", "updated_time": _iso(now),
                              "participants": {"data": [{"id": IG}, {"id": LEAD, "username": "fb_lead"}]}}]}
        if path == "t1":
            return {"messages": {"data": [
                {"id": "f1", "created_time": _iso(now), "from": {"id": LEAD}, "message": "hi"}]}}
        return {"data": []}

    monkeypatch.setattr(
        S, "_connection", lambda db, org_id: ("facebook_login_for_business", "tok", {"page_id": "PAGE1"}, IG)
    )
    monkeypatch.setattr(meta, "_get", fake_get)
    assert R.reconcile_org(db, org.id)["stored"] == 1
    assert paths[0] == "PAGE1/conversations"
    assert _conv(db, org).participant_username == "fb_lead"

    # No page on the connection: a clear error, not a call to Meta.
    monkeypatch.setattr(S, "_connection", lambda db, org_id: ("facebook_login_for_business", "tok", {}, IG))
    paths.clear()
    with pytest.raises(R.ReconcileError):
        R.reconcile_org(db, org.id)
    assert paths == []


@pg
def test_a_throttled_thread_list_is_reported_as_429(monkeypatch, db):
    org = _org(db)
    monkeypatch.setattr(S, "_connection", lambda db, org_id: ("instagram_login", "tok", {}, IG))

    def throttled(path, params):
        raise ig_login.InstagramLoginError("Instagram rate limit reached", status_code=429)

    monkeypatch.setattr(ig_login, "_get", throttled)
    with pytest.raises(R.ReconcileError) as e:
        R.reconcile_org(db, org.id)
    assert e.value.status_code == 429


@pg
def test_refresh_of_every_org_keeps_going_past_a_broken_one(monkeypatch, db):
    good, broken = _org(db), _org(db, ig_account=IG_2)
    seen = []

    def reconcile(db_, org_id, **kw):
        seen.append(org_id)
        if org_id == broken.id:
            raise R.ReconcileError("token expired")
        return {"stored": 2}

    monkeypatch.setattr(R, "reconcile_org", reconcile)
    out = R.reconcile_all_orgs(db)
    assert {good.id, broken.id} <= set(seen)
    assert out["failed"] >= 1 and out["stored"] >= 2


# --- KPI accuracy -----------------------------------------------------------------------


def _ev(cid, direction, at):
    return SimpleNamespace(conversation_id=cid, direction=direction, sent_at=at)


def test_a_thread_with_unknown_history_counts_replies_but_not_a_start():
    d = datetime(2026, 12, 10, 15, tzinfo=timezone.utc)
    old_friend, new_lead = uuid.uuid4(), uuid.uuid4()
    events = [
        _ev(old_friend, "inbound", d), _ev(old_friend, "outbound", d + timedelta(minutes=1)),
        _ev(new_lead, "inbound", d), _ev(new_lead, "outbound", d + timedelta(minutes=2)),
    ]
    day = K.count_dm_days(events, {}, UTC, d.date(), d.date(), history_known={new_lead})[d.date()]
    assert day["new_conversations"] == 1 and day["outreach_sent"] == 0
    assert day["conversations_nurtured"] == 2


@pg
def test_days_before_instagram_was_connected_keep_their_manual_numbers(db):
    org = _org(db)
    today = datetime.now(timezone.utc).date()
    connected = datetime.combine(today - timedelta(days=2), datetime.min.time(), tzinfo=timezone.utc)
    _connected_at(db, org, connected)
    before = connected - timedelta(days=3) + timedelta(hours=12)
    ingest(db, org.id, IG, _msg("p1", "old msg", sender=LEAD, ts=_ms(before)))
    db.commit()
    db.query(InstagramConversation).filter(InstagramConversation.org_id == org.id).update(
        {"history_checked_at": datetime.now(timezone.utc)}
    )
    db.add(OrgKpiDailyEntry(org_id=org.id, entry_date=before.date(), new_conversations=5))
    db.commit()
    K.sync_instagram_dm_kpis_for_org(db, org.id, today=today, window_days=10)
    manual = db.query(OrgKpiDailyEntry).filter(
        OrgKpiDailyEntry.org_id == org.id, OrgKpiDailyEntry.entry_date == before.date()
    ).one()
    assert manual.dm_source is None and manual.new_conversations == 5


@pg
def test_an_org_without_instagram_connected_is_not_synced(db):
    org = _org(db, ig_account=None)
    assert K.sync_instagram_dm_kpis_for_org(db, org.id) == {"skipped": "not_connected"}


@pg
def test_bookings_count_sales_calls_booked_by_dm_leads_once_each(db):
    org = _org(db)
    _connected_at(db, org, datetime.now(timezone.utc) - timedelta(days=5))
    today = datetime.now(timezone.utc).date()
    booked = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=30)
    ingest(db, org.id, IG, _msg("k1", "let's talk", sender=LEAD, ts=_ms(booked - timedelta(hours=1))))
    db.commit()
    lead = Client(org_id=org.id, first_name="Lead")
    stranger = Client(org_id=org.id, first_name="Other")
    db.add_all([lead, stranger])
    db.flush()
    _conv(db, org).client_id = lead.id
    raw = json.dumps({"createdAt": booked.isoformat()})
    start = booked + timedelta(days=2)
    rows = [
        # The DM lead's sales call, a cancelled one and a non-sales call; plus another
        # client's sales call. (The DB keeps one row per calendar event per org.)
        dict(client_id=lead.id, event_id="ev1", is_sales_call=True),
        dict(client_id=lead.id, event_id="ev2", is_sales_call=True, cancelled=True),
        dict(client_id=lead.id, event_id="ev3", is_sales_call=False),
        dict(client_id=stranger.id, event_id="ev4", is_sales_call=True),
    ]
    for r in rows:
        db.add(ClientCheckIn(org_id=org.id, provider="calcom", start_time=start,
                             attendee_email="x@example.test", raw_event_data=raw, **r))
    db.commit()
    days = K.compute_org_days(db, org.id, today - timedelta(days=1), today, UTC)
    assert days[booked.date()]["inbound_bookings"] == 1


def test_connection_day_is_the_org_local_day():
    created = datetime(2026, 12, 2, 3, tzinfo=timezone.utc)

    class Q:
        def __getattr__(self, name):
            return (lambda *a, **k: created) if name == "scalar" else (lambda *a, **k: self)

    db = SimpleNamespace(query=lambda *a: Q())
    assert K.connected_on(db, uuid.uuid4(), ZoneInfo("America/New_York")) == date(2026, 12, 1)


# --- rate guard on a real Redis (dev stack) ---------------------------------------------

REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://localhost:6379/15")


@pytest.fixture
def real_redis(monkeypatch):
    try:
        import redis

        r = redis.Redis.from_url(REDIS_URL, socket_connect_timeout=0.5)
        r.ping()
    except Exception:
        pytest.skip("no Redis at TEST_REDIS_URL")
    for k in r.scan_iter("meta_rl:*"):
        r.delete(k)
    monkeypatch.setattr(guard, "_redis", lambda: r)
    yield r
    for k in r.scan_iter("meta_rl:*"):
        r.delete(k)


def test_guard_shares_a_pause_through_redis_between_processes(real_redis):
    key, other = guard.account_key("token-a"), guard.account_key("token-b")
    guard.record_response(key, {}, 80002)
    guard._reset_for_tests()  # what another process sees: same Redis, empty memory
    assert guard.blocked_for(key) > 0
    assert guard.blocked_for(other) == 0
    assert real_redis.ttl(f"meta_rl:cool:{key}") > 0


def test_guard_app_throttle_through_redis_pauses_everyone(real_redis):
    guard.record_response(guard.account_key("token-a"), {}, 4)
    guard._reset_for_tests()
    assert guard.blocked_for(guard.account_key("token-z")) > 0


def test_guard_paces_conversations_calls_through_redis(real_redis):
    key = guard.account_key("token-c")
    assert guard.pace_conversations(key)
    assert guard.pace_conversations(key)


def test_guard_falls_back_to_memory_when_redis_breaks(monkeypatch):
    class Broken:
        def __getattr__(self, name):
            def fail(*a, **k):
                raise ConnectionError("redis down")

            return fail

    monkeypatch.setattr(guard, "_redis", lambda: Broken())
    key = guard.account_key("token-d")
    guard.record_response(key, {}, 80002)
    assert guard.blocked_for(key) > 0


# --- security: every thread route is scoped to the caller's org ------------------------


@pg
def test_no_thread_route_reaches_another_orgs_conversation(monkeypatch, db):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.api import instagram_inbox as I
    from app.api.deps import get_current_user, get_db
    from app.models.instagram_dm_event import InstagramDmEvent

    victim, attacker = _org(db), _org(db, ig_account=IG_2)
    ingest(db, victim.id, IG, _msg("v1", "private", sender=LEAD, ts=_ms(datetime.now(timezone.utc)),
                                   attachments=[{"type": "audio", "payload": {"url": "https://lookaside.fbsbx.com/x"}}]))
    db.commit()
    conv = _conv(db, victim)
    event = db.query(InstagramDmEvent).filter(InstagramDmEvent.org_id == victim.id).one()
    sends = []
    monkeypatch.setattr(S, "send_text", lambda *a, **k: sends.append(a) or None, raising=False)

    app = FastAPI()
    app.include_router(I.router, prefix="/inbox")
    user = SimpleNamespace(org_id=attacker.id, selected_org_id=attacker.id, id=uuid.uuid4())
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    c = TestClient(app)
    t, m = conv.id, event.id
    calls = [
        ("get", f"/inbox/threads/{t}", None),
        ("post", f"/inbox/threads/{t}/messages/{m}/transcript", None),
        ("get", f"/inbox/threads/{t}/messages/{m}/media/0", None),
        ("post", f"/inbox/threads/{t}/messages", {"text": "hello"}),
        ("put", f"/inbox/threads/{t}/stage", {"stage": "engaged"}),
        ("put", f"/inbox/threads/{t}/tags", {"tags": ["x"]}),
        ("put", f"/inbox/threads/{t}/read", {"read": True}),
        ("put", f"/inbox/threads/{t}/lead", {"is_lead": False}),
    ]
    for method, url, body in calls:
        r = getattr(c, method)(url, json=body) if body is not None else getattr(c, method)(url)
        assert r.status_code == 404, (method, url, r.status_code)
    assert sends == []
    db.refresh(conv)
    assert conv.is_lead and conv.read_at is None and not conv.tags
    # Lists and stats of the attacker's org show nothing of the victim's.
    assert c.get("/inbox/threads").json()["total"] == 0
    assert c.get("/inbox/stats").json()["unread"] == 0

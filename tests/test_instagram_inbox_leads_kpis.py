"""Inbox read state, the Lead toggle, pitch tracking, and Instagram DM activity -> KPI rows."""
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import instagram_inbox as I
from app.api.deps import get_current_user, get_db
from app.models.client import Client, LifecycleState
from app.models.instagram_conversation import InstagramConversation
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.services import instagram_dm_kpi_sync as K
from app.services.instagram_dm_ingest import ingest_messaging_event as ingest
from app.services.kpi_org_totals import fold_org_daily_totals
from tests.test_instagram_dm_ingest import IG, _encryption_key, _msg, _org, db, pg  # noqa: F401

LEAD = "990000000000301"
LEAD_2 = "990000000000302"
UTC = ZoneInfo("UTC")


def _ms(minutes_ago: float) -> int:
    return int((time.time() - minutes_ago * 60) * 1000)


def _at_ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def _client(db, org_id):
    app = FastAPI()
    app.include_router(I.router, prefix="/inbox")
    user = SimpleNamespace(org_id=org_id, selected_org_id=org_id, id=None)
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


def _thread_id(c, preview):
    return next(t["id"] for t in c.get("/inbox/threads").json()["items"] if t["last_message_preview"] == preview)


# --- read state -------------------------------------------------------------------------


@pg
def test_a_new_lead_message_is_unread_until_opened_and_again_after_the_next_one(db):
    org = _org(db)
    ingest(db, org.id, IG, _msg("r1", "first", sender=LEAD, ts=_ms(60)))
    db.commit()
    c = _client(db, org.id)
    tid = _thread_id(c, "first")
    t = c.get("/inbox/threads").json()["items"][0]
    assert t["unread"] and t["awaiting_reply"]
    assert c.get("/inbox/threads", params={"filter": "unread"}).json()["total"] == 1
    assert c.get("/inbox/stats").json()["unread"] == 1

    r = c.put(f"/inbox/threads/{tid}/read", json={"read": True})
    assert r.status_code == 200 and not r.json()["unread"] and r.json()["awaiting_reply"]
    # Read but still needs a reply: out of Unread, still in Needs reply.
    assert c.get("/inbox/threads", params={"filter": "unread"}).json()["total"] == 0
    assert c.get("/inbox/threads", params={"filter": "awaiting_reply"}).json()["total"] == 1

    ingest(db, org.id, IG, _msg("r2", "second", sender=LEAD, ts=_ms(0)))
    db.commit()
    assert c.get("/inbox/threads").json()["items"][0]["unread"]

    assert not c.put(f"/inbox/threads/{tid}/read", json={"read": True}).json()["unread"]
    assert c.put(f"/inbox/threads/{tid}/read", json={"read": False}).json()["unread"]


@pg
def test_a_thread_the_business_answered_last_is_never_unread(db):
    org = _org(db)
    ingest(db, org.id, IG, _msg("a1", "hi", sender=LEAD, ts=_ms(60)))
    ingest(db, org.id, IG, _msg("a2", "hey!", sender=IG, recipient=LEAD, ts=_ms(50), is_echo=True))
    db.commit()
    t = _client(db, org.id).get("/inbox/threads").json()["items"][0]
    assert not t["unread"] and not t["awaiting_reply"]


@pg
def test_another_org_cannot_mark_read_or_toggle_lead(db):
    org, other = _org(db), _org(db, ig_account=None)
    ingest(db, org.id, IG, _msg("o1", "hi", sender=LEAD, ts=_ms(5)))
    db.commit()
    tid = _thread_id(_client(db, org.id), "hi")
    c = _client(db, other.id)
    assert c.put(f"/inbox/threads/{tid}/read", json={"read": True}).status_code == 404
    assert c.put(f"/inbox/threads/{tid}/lead", json={"is_lead": False}).status_code == 404


# --- lead toggle ------------------------------------------------------------------------


def _tag_onto_pipeline(db, c, tid, username="friend_one"):
    db.query(InstagramConversation).filter(InstagramConversation.id == uuid.UUID(tid)).update(
        {"participant_username": username}
    )
    db.commit()
    assert c.put(f"/inbox/threads/{tid}/stage", json={"stage": "engaged_lead"}).status_code == 200


@pg
def test_turning_lead_off_removes_the_pipeline_card_and_hides_the_thread_from_lead_views(db):
    org = _org(db)
    ingest(db, org.id, IG, _msg("f1", "yo it's your cousin", sender=LEAD, ts=_ms(30)))
    db.commit()
    c = _client(db, org.id)
    tid = _thread_id(c, "yo it's your cousin")
    _tag_onto_pipeline(db, c, tid)
    assert db.query(Client).filter(Client.org_id == org.id).count() == 1

    r = c.put(f"/inbox/threads/{tid}/lead", json={"is_lead": False})
    assert r.status_code == 200
    body = r.json()
    assert body["card_removed"] and body["card_kept_reason"] is None
    assert body["thread"]["is_lead"] is False and body["thread"]["client_id"] is None
    assert db.query(Client).filter(Client.org_id == org.id).count() == 0

    # Still in All (marked), gone from lead views and stats, found under Not leads.
    assert c.get("/inbox/threads").json()["total"] == 1
    assert c.get("/inbox/threads", params={"filter": "awaiting_reply"}).json()["total"] == 0
    assert c.get("/inbox/threads", params={"filter": "unread"}).json()["total"] == 0
    assert c.get("/inbox/threads", params={"filter": "not_leads"}).json()["total"] == 1
    stats = c.get("/inbox/stats").json()
    assert stats["threads"] == 0 and stats["awaiting_reply"] == 0 and stats["inbound_messages"] == 0
    # No stage while Lead is off.
    assert c.put(f"/inbox/threads/{tid}/stage", json={"stage": "booked"}).status_code == 422

    assert c.put(f"/inbox/threads/{tid}/lead", json={"is_lead": True}).json()["thread"]["is_lead"] is True
    assert c.put(f"/inbox/threads/{tid}/stage", json={"stage": "booked"}).status_code == 200


@pg
def test_turning_lead_off_keeps_a_card_that_is_a_client(db):
    org = _org(db)
    ingest(db, org.id, IG, _msg("k1", "hey coach", sender=LEAD, ts=_ms(30)))
    db.commit()
    c = _client(db, org.id)
    tid = _thread_id(c, "hey coach")
    _tag_onto_pipeline(db, c, tid, "paying_client")
    assert c.put(f"/inbox/threads/{tid}/stage", json={"stage": "closed"}).status_code == 200

    body = c.put(f"/inbox/threads/{tid}/lead", json={"is_lead": False}).json()
    assert not body["card_removed"] and body["card_kept_reason"] == "they are a client"
    assert body["thread"]["client_id"] is None
    client = db.query(Client).filter(Client.org_id == org.id).one()
    assert client.lifecycle_state == LifecycleState.ACTIVE


# --- pitch tracking ---------------------------------------------------------------------


@pg
def test_pitched_tag_and_booking_links_record_the_first_pitch(db):
    org = _org(db)
    ingest(db, org.id, IG, _msg("p1", "interested", sender=LEAD, ts=_ms(90)))
    ingest(db, org.id, IG, _msg("p2", "grab a time: https://calendly.com/coach/intro", sender=IG,
                                recipient=LEAD, ts=_ms(80), is_echo=True))
    ingest(db, org.id, IG, _msg("q1", "how does it work", sender=LEAD_2, ts=_ms(70)))
    db.commit()
    convs = {c.ig_thread_id: c for c in db.query(InstagramConversation).filter(InstagramConversation.org_id == org.id)}
    first_pitch = convs[LEAD].pitched_at
    assert first_pitch is not None and convs[LEAD_2].pitched_at is None

    c = _client(db, org.id)
    tid2 = str(convs[LEAD_2].id)
    assert c.put(f"/inbox/threads/{tid2}/tags", json={"tags": ["Pitched"]}).status_code == 200
    db.refresh(convs[LEAD_2])
    assert convs[LEAD_2].pitched_at is not None

    # A second link keeps the first pitch time.
    ingest(db, org.id, IG, _msg("p3", "here again https://cal.com/coach", sender=IG, recipient=LEAD,
                                ts=_ms(10), is_echo=True))
    db.commit()
    db.refresh(convs[LEAD])
    assert convs[LEAD].pitched_at == first_pitch


def test_booking_link_detection():
    from app.services.instagram_dm_pipeline import has_booking_link

    assert has_booking_link("book here https://calendly.com/x/30min")
    assert has_booking_link("https://api.leadconnectorhq.com/widget/booking/abc")
    assert not has_booking_link("check out my reel https://www.instagram.com/reel/abc")
    assert not has_booking_link(None)


# --- KPI counting -----------------------------------------------------------------------


def _ev(cid, direction, at):
    return SimpleNamespace(conversation_id=cid, direction=direction, sent_at=at)


def test_count_dm_days_maps_messages_to_kpi_fields():
    d1 = datetime(2026, 12, 1, 15, tzinfo=timezone.utc)
    d2 = d1 + timedelta(days=1)
    inbound_thread, outreach_thread, ghosted = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    events = [
        # Lead starts; business replies twice in a burst, then the lead answers next day.
        _ev(inbound_thread, "inbound", d1),
        _ev(inbound_thread, "outbound", d1 + timedelta(minutes=5)),
        _ev(inbound_thread, "outbound", d1 + timedelta(minutes=6)),
        _ev(inbound_thread, "inbound", d2),
        _ev(inbound_thread, "outbound", d2 + timedelta(minutes=1)),
        # Business reaches out; lead replies the next day.
        _ev(outreach_thread, "outbound", d1),
        _ev(outreach_thread, "inbound", d2 + timedelta(hours=1)),
        # Business reaches out the day before, no reply; follows up 23 h later (counts) and
        # 1 h after that (does not).
        _ev(ghosted, "outbound", d1 - timedelta(hours=20)),
        _ev(ghosted, "outbound", d1 + timedelta(hours=3)),
        _ev(ghosted, "outbound", d1 + timedelta(hours=4)),
    ]
    days = K.count_dm_days(
        events, {inbound_thread: d2, outreach_thread: None}, UTC, d1.date() - timedelta(days=1), d2.date()
    )
    day1, day2 = days[d1.date()], days[d2.date()]
    assert day1["new_conversations"] == 1 and day1["outreach_sent"] == 1
    assert days[(d1 - timedelta(hours=20)).date()]["outreach_sent"] == 1
    assert day1["conversations_nurtured"] == 1  # the burst is one thread
    assert day1["followups_sent"] == 1
    assert day1["respondents"] == 0 and day2["respondents"] == 1
    assert day2["conversations_nurtured"] == 1 and day2["calls_pitched"] == 1
    # Days outside the window are dropped.
    assert K.count_dm_days(events, {}, UTC, d2.date(), d2.date()).keys() == {d2.date()}


def test_count_dm_days_uses_the_org_local_day():
    late = datetime(2026, 12, 2, 3, tzinfo=timezone.utc)  # Dec 1, 10 pm in New York
    tz = ZoneInfo("America/New_York")
    days = K.count_dm_days([_ev(uuid.uuid4(), "inbound", late)], {}, tz, date(2026, 11, 30), date(2026, 12, 3))
    assert list(days) == [date(2026, 12, 1)]


@pg
def test_sync_writes_the_org_row_counts_only_leads_and_eods_add_on_top(db):
    org = _org(db)
    today = datetime.now(timezone.utc).date()
    noon = datetime.combine(today, datetime.min.time(), tzinfo=timezone.utc) + timedelta(hours=12)
    if noon > datetime.now(timezone.utc):
        noon = datetime.now(timezone.utc) - timedelta(minutes=1)
    ingest(db, org.id, IG, _msg("k1", "hi", sender=LEAD, ts=_at_ms(noon - timedelta(minutes=2))))
    ingest(db, org.id, IG, _msg("k2", "hey", sender=IG, recipient=LEAD, ts=_at_ms(noon - timedelta(minutes=1)), is_echo=True))
    ingest(db, org.id, IG, _msg("f1", "sup cuz", sender=LEAD_2, ts=_at_ms(noon - timedelta(minutes=2))))
    db.commit()
    db.query(InstagramConversation).filter(InstagramConversation.ig_thread_id == LEAD_2).update({"is_lead": False})
    # The refresh job has read this thread's history, so its first message is its start.
    db.query(InstagramConversation).filter(InstagramConversation.ig_thread_id == LEAD).update(
        {"history_checked_at": datetime.now(timezone.utc)}
    )
    # A manual day before any DM activity stays as entered.
    db.add(OrgKpiDailyEntry(org_id=org.id, entry_date=today - timedelta(days=3), outreach_sent=40))
    db.commit()

    out = K.sync_instagram_dm_kpis_for_org(db, org.id, today=today, window_days=7)
    assert out["written"] == 1
    row = db.query(OrgKpiDailyEntry).filter(
        OrgKpiDailyEntry.org_id == org.id, OrgKpiDailyEntry.entry_date == today, OrgKpiDailyEntry.rep_user_id.is_(None)
    ).one()
    assert row.dm_source == "instagram"
    assert row.new_conversations == 1 and row.conversations_nurtured == 1 and row.outreach_sent == 0
    manual = db.query(OrgKpiDailyEntry).filter(
        OrgKpiDailyEntry.org_id == org.id, OrgKpiDailyEntry.entry_date == today - timedelta(days=3)
    ).one()
    assert manual.dm_source is None and manual.outreach_sent == 40

    # A setter's EOD adds on top through the fold.
    from app.models.user import User

    setter = User(id=uuid.uuid4(), email=f"s-{uuid.uuid4().hex[:6]}@example.test", org_id=org.id)
    db.add(setter)
    db.flush()
    db.add(OrgKpiDailyEntry(org_id=org.id, entry_date=today, rep_user_id=setter.id, new_conversations=2))
    db.commit()
    rows = db.query(OrgKpiDailyEntry).filter(OrgKpiDailyEntry.org_id == org.id, OrgKpiDailyEntry.entry_date == today).all()
    assert fold_org_daily_totals(rows)[0].new_conversations == 3

    # The second run changes nothing; a thread switched off corrects the day.
    assert K.sync_instagram_dm_kpis_for_org(db, org.id, today=today, window_days=7)["written"] == 0
    db.query(InstagramConversation).filter(InstagramConversation.ig_thread_id == LEAD).update({"is_lead": False})
    db.commit()
    K.sync_instagram_dm_kpis_for_org(db, org.id, today=today, window_days=7)
    db.refresh(row)
    assert row.new_conversations == 0 and row.dm_source == "instagram"


@pg
def test_sync_leaves_closeloop_orgs_alone(db):
    from app.core.encryption import encrypt_token
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org(db)
    db.add(OAuthToken(org_id=org.id, provider=OAuthProvider.CLOSELOOP, access_token=encrypt_token("acme")))
    ingest(db, org.id, IG, _msg("c1", "hi", sender=LEAD, ts=_ms(10)))
    db.commit()
    assert K.sync_instagram_dm_kpis_for_org(db, org.id) == {"skipped": "closeloop"}
    assert db.query(OrgKpiDailyEntry).filter(OrgKpiDailyEntry.org_id == org.id).count() == 0

"""Automatic EOD report: when it is due, what it says, and that each org-day posts once."""
import uuid
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from app.models.client import Client
from app.models.client_checkin import ClientCheckIn
from app.models.discord_channel_mapping import DiscordChannelMapping
from app.models.instagram_conversation import InstagramConversation
from app.models.oauth_token import OAuthProvider, OAuthToken
from app.models.organization import Organization
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.models.team_kpi import TeamKpiNotification
from app.services import auto_eod as A
from app.services import discord_notify, instagram_dm_reconcile, team_kpis
from app.services.instagram_dm_ingest import ingest_messaging_event as ingest
from tests.test_instagram_dm_ingest import IG, _encryption_key, _msg, _org, db, pg  # noqa: F401

NY = ZoneInfo("America/New_York")
DAY = date(2026, 12, 15)
NIGHT = datetime(2026, 12, 15, 23, 59, 10, tzinfo=NY)


@pytest.mark.parametrize("clock,expected", [
    (datetime(2026, 12, 15, 23, 58, 59, tzinfo=NY), None),
    (datetime(2026, 12, 15, 23, 59, 0, tzinfo=NY), DAY),
    (datetime(2026, 12, 16, 0, 5, tzinfo=NY), DAY),
    (datetime(2026, 12, 16, 5, 59, tzinfo=NY), DAY),
    (datetime(2026, 12, 16, 6, 0, tzinfo=NY), None),
    (datetime(2026, 12, 16, 12, 0, tzinfo=NY), None),
])
def test_due_day(clock, expected):
    assert A.due_day(clock) == expected


def test_report_lists_every_count_and_flags_hand_logged_numbers():
    totals = SimpleNamespace(outreach_sent=5, respondents=2, team_eod_totals={"outreach_sent": 1})
    report = A.build_report(DAY, totals)
    assert report["title"] == "Daily EOD report: Tue, Dec 15"
    assert dict(report["fields"])["Outreach sent"] == "5"
    assert dict(report["fields"])["Follow-ups sent"] == "0"
    assert "logged by hand" in report["description"]


def test_report_for_a_quiet_day():
    assert A.build_report(DAY, None)["description"] == "No Instagram DM activity."


def test_setting_defaults_on_and_is_validated():
    assert team_kpis.DEFAULT_SETTINGS["auto_eod_enabled"] is True
    assert team_kpis.validate_settings_patch({"auto_eod_enabled": False}) == {"auto_eod_enabled": False}
    with pytest.raises(ValueError):
        team_kpis.validate_settings_patch({"auto_eod_enabled": "no"})


@pytest.fixture
def world(monkeypatch, db):
    """An org in New York, Instagram connected on Dec 10, Discord mapped; sends are captured."""
    org = _org(db)
    db.query(Organization).filter(Organization.id == org.id).update({"timezone": "America/New_York"})
    db.query(OAuthToken).filter(
        OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM
    ).update({"created_at": datetime(2026, 12, 10, 12, 0)})
    db.add(DiscordChannelMapping(org_id=org.id, event_type="eod_form", channel_id="1", channel_name="eod"))
    db.commit()
    db.refresh(org)
    w = SimpleNamespace(org=org, sent=[], result=(True, None))

    def fake_send(_db, org_id, event_type, **msg):
        if org_id == org.id:
            w.sent.append((event_type, msg))
        return w.result

    monkeypatch.setattr(discord_notify, "bot_configured", lambda: True)
    monkeypatch.setattr(discord_notify, "send_discord_event", fake_send)
    monkeypatch.setattr(instagram_dm_reconcile, "reconcile_org", lambda *_a, **_k: {"stored": 0, "unread": 0})
    monkeypatch.setattr(A, "_retry_at", {})
    return w


def _claims(db, org):
    return db.query(TeamKpiNotification).filter(
        TeamKpiNotification.org_id == org.id, TeamKpiNotification.kind == "auto_eod"
    ).count()


@pg
def test_counts_the_day_and_posts_once(db, world):
    at = int(datetime(2026, 12, 15, 23, 30, tzinfo=NY).timestamp() * 1000)
    ingest(db, world.org.id, IG, _msg("m1", "hi", sender="990000000000901", ts=at))
    db.query(InstagramConversation).filter(InstagramConversation.org_id == world.org.id).update(
        {"history_checked_at": datetime.now(timezone.utc)}
    )
    db.commit()
    A.send_due_reports(db, now=NIGHT)
    A.send_due_reports(db, now=NIGHT + timedelta(minutes=5))
    assert len(world.sent) == 1 and _claims(db, world.org) == 1
    event, msg = world.sent[0]
    assert event == "eod_form" and dict(msg["fields"])["New conversations"] == "1"
    assert "hi" not in str(msg["fields"])


@pg
def test_a_failed_refresh_still_sends(db, world, monkeypatch):
    def boom(*_a, **_k):
        raise RuntimeError("meta down")

    monkeypatch.setattr(instagram_dm_reconcile, "reconcile_org", boom)
    # The fixture's commit is a flush, so a real rollback would also drop the test org.
    monkeypatch.setattr(db, "rollback", lambda: None)
    assert A.send_for_org(db, world.org.id, DAY) == "sent"
    assert world.sent[0][1]["description"] == A.INCOMPLETE


@pg
def test_revoked_or_expired_access_is_reported_and_gives_the_form_fields_back(db, world, monkeypatch):
    from app.services.instagram_login_client import InstagramLoginError

    def revoked(*_a, **_k):
        try:
            raise InstagramLoginError("x", raw={"error": {"code": 190}}, status_code=400)
        except InstagramLoginError as e:
            raise instagram_dm_reconcile.ReconcileError("x", status_code=502) from e

    monkeypatch.setattr(instagram_dm_reconcile, "reconcile_org", revoked)
    monkeypatch.setattr(db, "rollback", lambda: None)
    assert A.send_for_org(db, world.org.id, DAY) == "sent"
    assert world.sent[0][1]["description"] == A.RECONNECT

    # Meta said the token is dead, whatever expiry was on record.
    assert A.auto_tracked_since(db, world.org.id) is None
    assert A.settings_status(db, world.org.id) == {
        "auto_eod_instagram_connected": False, "auto_eod_closeloop_connected": False, "auto_eod_channel_name": "eod",
    }
    # The next report does not call Meta with it again.
    assert A.send_for_org(db, world.org.id, DAY - timedelta(days=1)) == "sent"
    assert world.sent[1][1]["description"] == A.RECONNECT


@pg
def test_threads_meta_would_not_give_us_make_the_report_incomplete(db, world, monkeypatch):
    monkeypatch.setattr(instagram_dm_reconcile, "reconcile_org", lambda *_a, **_k: {"stored": 0, "unread": 2})
    assert A.send_for_org(db, world.org.id, DAY) == "sent"
    assert world.sent[0][1]["description"] == A.INCOMPLETE
    assert A.auto_tracked_since(db, world.org.id) == date(2026, 12, 10)


@pg
def test_booking_and_pitch_on_a_thread_with_no_message_that_day_are_kept(db, world):
    """The regular sync counts them; the 11:59pm refresh must not overwrite them with 0."""
    org_id = world.org.id
    at = int(datetime(2026, 12, 14, 12, 0, tzinfo=NY).timestamp() * 1000)
    ingest(db, org_id, IG, _msg("m9", "hey", sender="990000000000902", ts=at))
    lead = Client(org_id=org_id, first_name="Lead")
    db.add(lead)
    db.flush()
    db.query(InstagramConversation).filter(InstagramConversation.org_id == org_id).update(
        {"client_id": lead.id, "pitched_at": datetime(2026, 12, 15, 15, 0, tzinfo=NY)}
    )
    db.add(ClientCheckIn(
        org_id=org_id, provider="calcom", client_id=lead.id, event_id="b1", is_sales_call=True,
        start_time=datetime(2026, 12, 18, 18, 0), attendee_email="x@example.test",
        raw_event_data='{"createdAt": "2026-12-15T17:00:00Z"}',
    ))
    db.commit()
    assert A.send_for_org(db, org_id, DAY) == "sent"
    fields = dict(world.sent[0][1]["fields"])
    assert fields["Bookings from DMs"] == "1" and fields["Calls pitched"] == "1"
    row = db.query(OrgKpiDailyEntry).filter(
        OrgKpiDailyEntry.org_id == org_id, OrgKpiDailyEntry.entry_date == DAY
    ).one()
    assert row.inbound_bookings == 1 and row.calls_pitched == 1


@pg
def test_one_failing_org_does_not_stop_the_next(db, world, monkeypatch):
    second = _org(db, ig_account="17841400000000077")
    db.query(Organization).filter(Organization.id == second.id).update({"timezone": "America/New_York"})
    db.add(DiscordChannelMapping(org_id=second.id, event_type="eod_form", channel_id="2", channel_name="x"))
    db.commit()
    seen = []

    def send(_db, org_id, _day):
        if org_id not in (world.org.id, second.id):
            return "skipped"
        seen.append(org_id)
        if len(seen) == 1:
            raise RuntimeError("boom")
        return "sent"

    monkeypatch.setattr(A, "send_for_org", send)
    monkeypatch.setattr(db, "rollback", lambda: None)
    assert A.send_due_reports(db, now=NIGHT) == {"synced": 1, "failed": 1}
    assert set(seen) == {world.org.id, second.id}


@pytest.mark.parametrize("reason,again", [
    ("network error: timed out", True), ("HTTP 429", True), ("HTTP 502", True),
    ("HTTP 404", False), ("no channel", False), (None, False),
])
def test_which_failures_are_retried(reason, again):
    assert A._worth_retrying(reason) is again


@pg
def test_team_view_shows_uncounted_setter_dms_as_unknown_not_zero(db, world):
    from app.models.user import User

    rep = User(id=uuid.uuid4(), org_id=world.org.id, email=f"{uuid.uuid4().hex}@example.test",
               hashed_password="x")
    db.add(rep)
    db.commit()
    team_kpis.set_team_role(db, world.org.id, rep.id, "sales")

    def outreach(today):
        res = team_kpis.compute_team_overview(db, world.org.id, "month", today, today=today)
        cells = {c["key"]: c for m in res["members"] if m["user_id"] == rep.id for c in m["setter_metrics"]}
        # Calendar sync credits bookings per host, so a zero there is real and keeps its trend.
        assert (cells["booked"]["value"], cells["booked"]["previous"]) == (0.0, 0.0)
        return res["dm_counted_since"], cells["outreach_sent"]["value"], cells["outreach_sent"]["previous"]

    assert outreach(date(2026, 12, 9)) == (None, 0.0, 0.0)
    assert outreach(DAY) == (date(2026, 12, 10), None, None)
    db.add(OrgKpiDailyEntry(org_id=world.org.id, entry_date=DAY, rep_user_id=rep.id, outreach_sent=4))
    db.commit()
    assert outreach(DAY) == (date(2026, 12, 10), 4.0, None)


@pg
def test_counted_days_stay_unknown_per_setter_after_the_report_is_turned_off(db, world):
    from app.models.user import User

    rep = User(id=uuid.uuid4(), org_id=world.org.id, email=f"{uuid.uuid4().hex}@example.test",
               hashed_password="x")
    db.add(rep)
    db.add(OrgKpiDailyEntry(org_id=world.org.id, entry_date=DAY, dm_source="instagram", outreach_sent=9))
    db.commit()
    team_kpis.set_team_role(db, world.org.id, rep.id, "sales")
    team_kpis.update_team_settings(db, world.org.id, {"auto_eod_enabled": False})

    def outreach(day):
        res = team_kpis.compute_team_overview(db, world.org.id, "month", day, today=day)
        cell = next(c for c in res["members"][0]["setter_metrics"] if c["key"] == "outreach_sent")
        return res["dm_counted_since"], cell["value"], cell["previous"]

    assert outreach(date(2026, 12, 31)) == (DAY, None, None)
    # The month after: its own zeros are real, but there is nothing fair to compare them with.
    assert outreach(date(2027, 1, 31)) == (None, 0.0, None)

    # A team that logs by hand next to Instagram's count keeps its numbers, zeros and trends.
    db.add(OrgKpiDailyEntry(org_id=world.org.id, entry_date=DAY, rep_user_id=rep.id, outreach_sent=0))
    db.add(OrgKpiDailyEntry(org_id=world.org.id, entry_date=date(2026, 11, 15), rep_user_id=rep.id, outreach_sent=7))
    db.commit()
    assert outreach(date(2026, 12, 31)) == (None, 0.0, 7.0)


@pg
def test_logging_only_part_of_the_counted_days_stays_partial(db, world):
    """Counted Dec 1-20 with the fields hidden, then the report is off and the setter logs again."""
    from app.models.user import User

    org_id = world.org.id
    reps = [User(id=uuid.uuid4(), org_id=org_id, email=f"{uuid.uuid4().hex}@example.test", hashed_password="x")
            for _ in range(3)]
    db.add_all(reps)
    db.commit()
    for rep in reps:
        team_kpis.set_team_role(db, org_id, rep.id, "sales")
    notes_only, silent, by_hand = reps
    stamp = datetime(2026, 12, 31, tzinfo=timezone.utc)
    for n in range(1, 32):
        day = date(2026, 12, n)
        db.add(OrgKpiDailyEntry(org_id=org_id, entry_date=day, dm_source="instagram", outreach_sent=9))
        if n > 20 or n % 7 == 0:  # notes_only sends some EODs without DM numbers, silent sends none
            db.add(OrgKpiDailyEntry(org_id=org_id, entry_date=day, rep_user_id=notes_only.id, submitted_at=stamp,
                                    outreach_sent=3 if n > 20 else None))
        if n > 20:
            db.add(OrgKpiDailyEntry(org_id=org_id, entry_date=day, rep_user_id=silent.id, submitted_at=stamp,
                                    outreach_sent=3))
        if day.weekday() < 5:
            db.add(OrgKpiDailyEntry(org_id=org_id, entry_date=day, rep_user_id=by_hand.id, submitted_at=stamp,
                                    outreach_sent=2))
    db.commit()
    for enabled in (False, True):  # the counted days decide, not today's setting
        team_kpis.update_team_settings(db, org_id, {"auto_eod_enabled": enabled})
        members = [{"user_id": rep.id} for rep in reps]
        partial = team_kpis._dm_partial_members(db, org_id, members, date(2026, 12, 1), date(2026, 12, 31))
        assert partial == {notes_only.id, silent.id}

    team_kpis.update_team_settings(db, org_id, {"auto_eod_enabled": False})
    jan = team_kpis.compute_team_overview(db, org_id, "month", date(2027, 1, 31), today=date(2027, 1, 31))
    previous = {m["user_id"]: m["setter_metrics"][0]["previous"] for m in jan["members"]}
    assert previous == {notes_only.id: None, silent.id: None, by_hand.id: 46.0}


@pg
def test_new_threads_still_waiting_for_their_history_are_mentioned(db, world):
    at = int(datetime(2026, 12, 15, 23, 30, tzinfo=NY).timestamp() * 1000)
    ingest(db, world.org.id, IG, _msg("m1", "hi", sender="990000000000901", ts=at))
    db.commit()
    assert A.send_for_org(db, world.org.id, DAY) == "sent"
    assert world.sent[0][1]["description"].startswith(A.INCOMPLETE)


@pg
def test_no_booking_rate_from_replies_logged_on_only_some_days(db, world, monkeypatch):
    from types import SimpleNamespace

    from app.models.user import User

    rep = User(id=uuid.uuid4(), org_id=world.org.id, email=f"{uuid.uuid4().hex}@example.test",
               hashed_password="x")
    db.add(rep)
    db.commit()
    db.add(OrgKpiDailyEntry(org_id=world.org.id, entry_date=date(2026, 12, 3), rep_user_id=rep.id, respondents=5))
    db.commit()
    team_kpis.set_team_role(db, world.org.id, rep.id, "sales")
    now = SimpleNamespace(outreach_sent=0, respondents=5, reply_rate_pct=None, calls_booked_activity=8,
                          convo_to_booking_pct=160.0)
    monkeypatch.setattr(
        "app.services.kpi_rep_performance.build_rep_performance",
        lambda *_a, **_k: SimpleNamespace(reps=[SimpleNamespace(rep_user_id=rep.id, current=now, personal_best=now)]),
    )

    def cells():
        res = team_kpis.compute_team_overview(db, world.org.id, "month", DAY, today=DAY)
        return {c["key"]: c["value"] for c in res["members"][0]["setter_metrics"]}

    assert (cells()["respondents"], cells()["booked"], cells()["convo_to_book_rate"]) == (5, 8, None)
    # One number logged on a counted day does not make it a rate either.
    db.add(OrgKpiDailyEntry(org_id=world.org.id, entry_date=DAY, rep_user_id=rep.id, respondents=1))
    db.commit()
    assert cells()["convo_to_book_rate"] is None


@pg
def test_missing_permission_asks_to_reconnect_without_expiring_the_token(db, world, monkeypatch):
    from app.services.meta_graph_client import MetaGraphError

    def refused(*_a, **_k):
        raise instagram_dm_reconcile.ReconcileError("x") from MetaGraphError("x", raw={"error": {"code": 200}})

    monkeypatch.setattr(instagram_dm_reconcile, "reconcile_org", refused)
    monkeypatch.setattr(db, "rollback", lambda: None)
    assert A.send_for_org(db, world.org.id, DAY) == "sent"
    assert world.sent[0][1]["description"] == A.RECONNECT
    assert db.query(OAuthToken.expires_at).filter(OAuthToken.org_id == world.org.id).scalar() is None


@pg
def test_temporary_failure_gives_the_claim_back_then_retries(db, world):
    world.result = (False, "HTTP 503")
    A.send_due_reports(db, now=NIGHT)
    assert _claims(db, world.org) == 0 and world.org.id in A._retry_at
    A.send_due_reports(db, now=NIGHT)  # still waiting
    assert len(world.sent) == 1
    A._retry_at.clear()
    world.result = (True, None)
    A.send_due_reports(db, now=NIGHT)
    assert len(world.sent) == 2 and _claims(db, world.org) == 1


@pg
def test_lost_permission_is_not_retried(db, world):
    world.result = (False, "HTTP 403")
    assert A.send_for_org(db, world.org.id, DAY) == "failed"
    assert A.send_for_org(db, world.org.id, DAY) == "skipped"


@pg
def test_skips_when_off_disconnected_closeloop_or_before_connecting(db, world):
    org_id = world.org.id
    assert A.send_for_org(db, org_id, date(2026, 12, 9)) == "skipped"
    assert A.auto_tracked_since(db, org_id) == date(2026, 12, 10)

    team_kpis.update_team_settings(db, org_id, {"auto_eod_enabled": False})
    assert A.send_for_org(db, org_id, DAY) == "skipped" and A.auto_tracked_since(db, org_id) is None
    team_kpis.update_team_settings(db, org_id, {"auto_eod_enabled": True})

    closeloop = OAuthToken(org_id=org_id, provider=OAuthProvider.CLOSELOOP, access_token="x")
    db.add(closeloop)
    db.commit()
    assert A.send_for_org(db, org_id, DAY) == "skipped" and A.auto_tracked_since(db, org_id) is None
    db.delete(closeloop)
    db.query(OAuthToken).filter(
        OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM
    ).delete()
    db.commit()
    assert A.send_for_org(db, org_id, DAY) == "skipped"
    assert world.sent == []


@pg
def test_report_reads_only_its_own_org(db, world):
    other = Organization(id=uuid.uuid4(), name="Other org")
    db.add(other)
    db.flush()
    db.add(OrgKpiDailyEntry(org_id=other.id, entry_date=DAY, outreach_sent=999))
    db.commit()
    assert A.send_for_org(db, world.org.id, DAY) == "sent"
    assert "999" not in str(world.sent)


@pg
def test_form_metadata_hides_counted_fields(db, world):
    from app.api.kpi import get_public_kpi_reps
    from app.models.org_kpi_benchmark import OrgKpiBenchmark

    token = uuid.uuid4()
    db.add(OrgKpiBenchmark(org_id=world.org.id, entry_form_token=token))
    db.commit()
    res = get_public_kpi_reps(str(token), db)
    assert "outreach_sent" in res.auto_tracked_fields and "setter_context" not in res.auto_tracked_fields
    assert res.auto_tracked_since == date(2026, 12, 10)

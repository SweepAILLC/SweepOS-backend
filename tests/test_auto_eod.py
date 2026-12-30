"""Automatic EOD report: when it is due, what it says, and that each org-day posts once."""
import uuid
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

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
    monkeypatch.setattr(instagram_dm_reconcile, "reconcile_org", lambda *_a, **_k: {"stored": 0})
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

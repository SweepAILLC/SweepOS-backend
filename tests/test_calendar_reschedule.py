"""Cal.com reschedule: the existing check-in moves to the new uid instead of being duplicated.

Database-backed tests run when TEST_POSTGRES_URL points at a database migrated to head; each
runs inside one outer transaction that is rolled back.
"""
import os
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from app.api import calendar_webhooks as cw
from app.models.calendar_booking_sales import CalendarBookingSales
from app.models.client import Client
from app.models.client_checkin import ClientCheckIn
from app.services.calendar_reschedule import (
    adopt_rescheduled_checkin,
    calcom_predecessor_uid,
    is_calcom_reschedule_predecessor,
)

PG_URL = os.environ.get("TEST_POSTGRES_URL")
ORG = uuid.UUID("00000000-0000-0000-0000-0000000ca1e0")


# --- payload helpers (no database) ---------------------------------------------------


def test_predecessor_uid_from_webhook_and_booking_shapes():
    assert calcom_predecessor_uid({"uid": "new", "rescheduleUid": "old"}) == "old"
    assert calcom_predecessor_uid({"uid": "new", "fromReschedule": "old"}) == "old"
    assert calcom_predecessor_uid({"uid": "new", "rescheduledFromUid": "old"}) == "old"
    assert calcom_predecessor_uid({"uid": "new"}) is None
    assert calcom_predecessor_uid({"rescheduleUid": "  "}) is None
    assert calcom_predecessor_uid(None) is None


def test_reschedule_predecessor_detection():
    assert is_calcom_reschedule_predecessor({"rescheduled": True, "status": "cancelled"})
    assert is_calcom_reschedule_predecessor({"rescheduled": True, "cancelled": True})
    assert not is_calcom_reschedule_predecessor({"rescheduled": True, "status": "accepted"})
    assert not is_calcom_reschedule_predecessor({"status": "cancelled"})


# --- webhook wiring (mocked) ---------------------------------------------------------


def _process(body):
    client = MagicMock(id=uuid.uuid4())
    checkin = MagicMock(is_sales_call=False)
    with patch.object(cw, "ensure_client_for_booking_attendee", return_value=client), patch.object(
        cw, "_upsert_check_in", return_value=(checkin, False)
    ), patch.object(cw, "adopt_rescheduled_checkin") as adopt, patch.object(
        cw, "invalidate_terminal_monthly_trends_cache"
    ), patch.object(cw, "_run_pipeline_after_webhook"), patch(
        "app.services.kpi_integration_sync.sync_kpi_for_datetime"
    ):
        out = cw.process_calcom_webhook_payload(MagicMock(), ORG, body)
    return out, adopt


def _body(trigger, **extra):
    payload = {
        "uid": "new-uid",
        "startTime": "2026-12-30T15:00:00Z",
        "endTime": "2026-12-30T15:30:00Z",
        "attendees": [{"email": "lead@example.com", "name": "Lead"}],
    }
    payload.update(extra)
    return {"triggerEvent": trigger, "payload": payload}


def test_rescheduled_webhook_adopts_predecessor_before_upsert():
    out, adopt = _process(_body("BOOKING_RESCHEDULED", rescheduleUid="old-uid"))
    assert out["ok"] is True and out["is_new"] is False
    kwargs = adopt.call_args.kwargs
    assert kwargs["new_event_id"] == "new-uid" and kwargs["old_event_id"] == "old-uid"
    assert kwargs["provider"] == "calcom" and kwargs["org_id"] == ORG


def test_created_webhook_does_not_adopt():
    _, adopt = _process(_body("BOOKING_CREATED", rescheduleUid="old-uid"))
    adopt.assert_not_called()


# --- database-backed -----------------------------------------------------------------

pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


@pytest.fixture()
def db():
    engine = create_engine(PG_URL)
    connection = engine.connect()
    outer = connection.begin()
    connection.execute(
        text(
            "insert into organizations (id, name, timezone, mcp_scorecard_write_enabled,"
            " intelligence_setup_required, created_at, updated_at)"
            " values (:id, 'calendar-reschedule-test', 'UTC', false, false, now(), now())"
            " on conflict (id) do nothing"
        ),
        {"id": ORG},
    )
    session = Session(bind=connection, join_transaction_mode="create_savepoint")
    try:
        yield session
    finally:
        session.close()
        outer.rollback()
        connection.close()
        engine.dispose()


def _client(db):
    c = Client(org_id=ORG, email=f"lead-{uuid.uuid4().hex[:8]}@example.com", first_name="Lead")
    db.add(c)
    db.flush()
    return c


def _checkin(db, client, event_id, **kw):
    start = datetime.now(timezone.utc) + timedelta(days=2)
    row = ClientCheckIn(
        org_id=ORG,
        client_id=client.id,
        event_id=event_id,
        provider="calcom",
        title="Strategy call",
        start_time=start,
        end_time=start + timedelta(minutes=30),
        attendee_email=client.email,
        **kw,
    )
    db.add(row)
    db.flush()
    return row


def _rows(db, event_id):
    return db.query(ClientCheckIn).filter(ClientCheckIn.org_id == ORG, ClientCheckIn.event_id == event_id).all()


@pg
def test_adopt_moves_row_and_sales_flags_to_new_uid(db):
    client = _client(db)
    row = _checkin(db, client, "old-uid", is_sales_call=True)
    db.add(CalendarBookingSales(org_id=ORG, provider="calcom", event_id="old-uid", is_sales_call=True))
    db.flush()

    adopted = adopt_rescheduled_checkin(
        db, org_id=ORG, provider="calcom", new_event_id="new-uid", old_event_id="old-uid"
    )
    db.flush()

    assert adopted is not None and adopted.id == row.id
    assert _rows(db, "old-uid") == []
    assert [r.id for r in _rows(db, "new-uid")] == [row.id]
    sales = db.query(CalendarBookingSales).filter(CalendarBookingSales.org_id == ORG).all()
    assert [s.event_id for s in sales] == ["new-uid"] and sales[0].is_sales_call is True


@pg
def test_adopt_cancels_old_row_when_new_uid_already_synced(db):
    client = _client(db)
    old = _checkin(db, client, "old-uid")
    new = _checkin(db, client, "new-uid")

    assert adopt_rescheduled_checkin(
        db, org_id=ORG, provider="calcom", new_event_id="new-uid", old_event_id="old-uid"
    ) is None
    db.flush()
    assert old.cancelled is True and new.cancelled is False


@pg
def test_adopt_is_scoped_to_org(db):
    client = _client(db)
    _checkin(db, client, "old-uid")
    other_org = uuid.uuid4()
    assert adopt_rescheduled_checkin(
        db, org_id=other_org, provider="calcom", new_event_id="new-uid", old_event_id="old-uid"
    ) is None
    assert len(_rows(db, "old-uid")) == 1


@pg
def test_webhook_reschedule_updates_in_place_and_fires_no_new_booking_hooks(db):
    client = _client(db)
    row = _checkin(db, client, "old-uid")
    new_start = datetime(2027, 1, 5, 16, 0, tzinfo=timezone.utc)
    body = _body(
        "BOOKING_RESCHEDULED",
        uid="new-uid",
        rescheduleUid="old-uid",
        startTime=new_start.isoformat(),
        endTime=(new_start + timedelta(minutes=30)).isoformat(),
        attendees=[{"email": client.email, "name": "Lead"}],
    )
    with patch.object(cw, "on_booking_created_pre_sale") as automations, patch(
        "app.services.integration_side_effects.emit_new_booking_discord"
    ) as discord, patch.object(cw, "invalidate_terminal_monthly_trends_cache"), patch.object(
        cw, "_run_pipeline_after_webhook"
    ), patch("app.services.kpi_integration_sync.sync_kpi_for_datetime"):
        out = cw.process_calcom_webhook_payload(db, ORG, body)

    assert out["is_new"] is False
    automations.assert_not_called()
    discord.assert_not_called()
    rows = _rows(db, "new-uid")
    assert [r.id for r in rows] == [row.id]
    assert rows[0].start_time == new_start and rows[0].cancelled is False
    assert _rows(db, "old-uid") == []


# --- periodic sync with real Cal.com v2 field names ---------------------------------


def _v2_pair(old_uid, new_uid, email, start):
    """The two bookings Cal.com v2 lists after a reschedule: the cancelled original and the new one."""
    end = start + timedelta(minutes=30)
    attendees = [{"email": email, "name": "Lead"}]
    old = {
        "uid": old_uid, "title": "Strategy call", "status": "cancelled", "rescheduled": True,
        "rescheduledToUid": new_uid, "start": (start - timedelta(days=1)).isoformat(),
        "end": (end - timedelta(days=1)).isoformat(), "attendees": attendees,
    }
    new = {
        "uid": new_uid, "title": "Strategy call", "status": "accepted", "rescheduledFromUid": old_uid,
        "start": start.isoformat(), "end": end.isoformat(), "attendees": attendees,
    }
    return old, new


@pg
@pytest.mark.parametrize("old_first", [True, False])
def test_sync_carries_row_across_v2_reschedule_in_either_order(db, old_first):
    from unittest.mock import patch

    from app.models.calendar_booking_sales import CalendarBookingSales
    from app.services.checkin_sync import sync_calcom_bookings

    lead = _client(db)
    row = _checkin(db, lead, "uid-orig")
    db.add(CalendarBookingSales(org_id=ORG, provider="calcom", event_id="uid-orig", is_sales_call=True))
    db.flush()
    start = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(days=5)
    old, new = _v2_pair("uid-orig", "uid-moved", lead.email, start)
    listing = [old, new] if old_first else [new, old]

    new_bookings = []
    with patch("app.services.checkin_sync.get_calcom_access_token_optional", return_value="tok"), \
            patch("app.services.checkin_sync.fetch_all_calcom_bookings", return_value=listing):
        sync_calcom_bookings(db, ORG, uuid.uuid4(), new_bookings_out=new_bookings)

    rows = db.query(ClientCheckIn).filter(ClientCheckIn.org_id == ORG, ClientCheckIn.client_id == lead.id).all()
    assert [r.id for r in rows] == [row.id]
    assert rows[0].event_id == "uid-moved" and not rows[0].cancelled
    assert rows[0].start_time == start
    assert new_bookings == []  # no new-booking automations for a reschedule
    sales = db.query(CalendarBookingSales).filter_by(org_id=ORG, provider="calcom").all()
    assert [s.event_id for s in sales] == ["uid-moved"]


# --- pending reminders follow the booking ------------------------------------------


def _pending_job(db, lead, rule, uid, start, mode):
    from app.models.automation import AutomationEmailJob

    job = AutomationEmailJob(
        id=uuid.uuid4(), org_id=ORG, rule_id=rule.id, client_id=lead.id, playbook=rule.playbook,
        trigger_event="booking.created.pre_sale", idempotency_key=uuid.uuid4().hex,
        scheduled_at=(start - timedelta(hours=1)).replace(tzinfo=None), state="scheduled",
        payload_json={"provider": "calcom", "external_booking_id": uid, "schedule_mode": mode,
                      "start_time": start.isoformat()},
        attempts=0,
    )
    db.add(job)
    db.flush()
    return job


@pg
def test_adopt_retimes_before_meeting_reminders_to_the_new_start(db):
    from app.models.automation import AutomationRule
    from app.services.calendar_reschedule import adopt_rescheduled_checkin

    lead = _client(db)
    row = _checkin(db, lead, "uid-a")
    rule = AutomationRule(id=uuid.uuid4(), org_id=ORG, playbook="reminder_1h", enabled=True,
                          schedule_mode="before_meeting", delay_seconds=3600)
    db.add(rule)
    db.flush()
    old_start = row.start_time
    reminder = _pending_job(db, lead, rule, "uid-a", old_start, "before_meeting")
    follow_up = _pending_job(db, lead, rule, "uid-a", old_start, "after_trigger")
    other = _pending_job(db, lead, rule, "uid-unrelated", old_start, "before_meeting")
    follow_up_at, other_at = follow_up.scheduled_at, other.scheduled_at

    new_start = old_start + timedelta(days=2, hours=5)
    adopt_rescheduled_checkin(db, org_id=ORG, provider="calcom", new_event_id="uid-b",
                              old_event_id="uid-a", new_start=new_start)
    db.flush()
    for j in (reminder, follow_up, other):
        db.refresh(j)

    assert reminder.scheduled_at == (new_start - timedelta(hours=1)).replace(tzinfo=None)
    assert reminder.payload_json["external_booking_id"] == "uid-b"
    assert follow_up.scheduled_at == follow_up_at  # only before-meeting steps re-time
    assert follow_up.payload_json["external_booking_id"] == "uid-b"
    assert other.scheduled_at == other_at and other.payload_json["external_booking_id"] == "uid-unrelated"


@pg
def test_adopt_skips_reminders_when_the_new_start_has_passed(db):
    from app.models.automation import AutomationRule
    from app.services.calendar_reschedule import adopt_rescheduled_checkin

    lead = _client(db)
    row = _checkin(db, lead, "uid-p")
    rule = AutomationRule(id=uuid.uuid4(), org_id=ORG, playbook="reminder_1h", enabled=True,
                          schedule_mode="before_meeting", delay_seconds=3600)
    db.add(rule)
    db.flush()
    reminder = _pending_job(db, lead, rule, "uid-p", row.start_time, "before_meeting")
    adopt_rescheduled_checkin(db, org_id=ORG, provider="calcom", new_event_id="uid-q", old_event_id="uid-p",
                              new_start=datetime.now(timezone.utc) - timedelta(hours=2))
    db.flush()
    db.refresh(reminder)
    assert reminder.state == "skipped"

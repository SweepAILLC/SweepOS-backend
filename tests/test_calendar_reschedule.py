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

"""POST /integrations/calendar/events/move: drag a booking to a new time.

Manual check-ins move in our database; Cal.com bookings are rescheduled through Cal.com
(mocked here) and the row follows the booking's new uid. Database-backed; runs when
TEST_POSTGRES_URL points at a database migrated to head, inside a rolled-back transaction.
"""
import os
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

import httpx
import pytest

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")

T0 = datetime(2027, 2, 1, 15, 0, tzinfo=timezone.utc)
NEW = T0 + timedelta(days=1, hours=2)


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


def _org(db):
    from app.models.organization import Organization

    o = Organization(id=uuid.uuid4(), name=f"move-test-{uuid.uuid4().hex[:6]}", timezone="UTC")
    db.add(o)
    db.flush()
    return o


def _checkin(db, org, provider="calcom", minutes=45, cancelled=False):
    from app.models.client import Client
    from app.models.client_checkin import ClientCheckIn

    c = Client(org_id=org.id, email=f"lead-{uuid.uuid4().hex[:8]}@example.com", first_name="Lead", last_name="One")
    db.add(c)
    db.flush()
    row = ClientCheckIn(
        org_id=org.id,
        client_id=c.id,
        event_id=f"uid-{uuid.uuid4().hex[:8]}",
        provider=provider,
        title="Strategy call",
        start_time=T0,
        end_time=T0 + timedelta(minutes=minutes),
        attendee_email=c.email,
        cancelled=cancelled,
    )
    db.add(row)
    db.flush()
    return row


def _app(db, org):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.api import integrations as api
    from app.api.deps import get_current_user
    from app.db.session import get_db

    app = FastAPI()
    app.include_router(api.router, prefix="/integrations")
    user = SimpleNamespace(id=uuid.uuid4(), org_id=org.id, selected_org_id=org.id)
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


def _move(client, row_id, start=NEW):
    return client.post(
        "/integrations/calendar/events/move",
        json={"check_in_id": str(row_id), "start": start.isoformat()},
    )


def _calcom_ok(new_uid, start=NEW, minutes=45):
    end = start + timedelta(minutes=minutes)
    return httpx.Response(
        201,
        json={"status": "success", "data": {"uid": new_uid, "start": start.isoformat(), "end": end.isoformat()}},
        request=httpx.Request("POST", "https://api.cal.com/v2/bookings/x/reschedule"),
    )


def _token():
    return patch("app.services.calcom_auth.get_calcom_access_token", return_value="tok")


@pg
def test_manual_booking_moves_in_place_and_keeps_its_length(db):
    org = _org(db)
    row = _checkin(db, org, provider="manual", minutes=30)
    with patch("app.services.calendar_move.httpx.post") as post:
        resp = _move(_app(db, org), row.id)
    assert resp.status_code == 200, resp.text
    post.assert_not_called()
    db.refresh(row)
    assert row.start_time == NEW
    assert row.end_time == NEW + timedelta(minutes=30)
    assert resp.json()["event"]["id"] == str(row.id)


@pg
def test_calcom_booking_is_rescheduled_and_row_follows_new_uid(db):
    from app.models.calendar_booking_sales import CalendarBookingSales

    org = _org(db)
    row = _checkin(db, org)
    old_uid = row.event_id
    db.add(CalendarBookingSales(org_id=org.id, provider="calcom", event_id=old_uid, is_sales_call=True))
    db.flush()

    with _token(), patch("app.services.calendar_move.httpx.post", return_value=_calcom_ok("uid-new")) as post:
        resp = _move(_app(db, org), row.id)

    assert resp.status_code == 200, resp.text
    assert post.call_args.args[0] == f"https://api.cal.com/v2/bookings/{old_uid}/reschedule"
    assert post.call_args.kwargs["json"]["start"] == "2027-02-02T17:00:00.000Z"
    assert post.call_args.kwargs["headers"]["cal-api-version"] == "2026-02-25"

    db.refresh(row)
    assert row.event_id == "uid-new"
    assert row.start_time == NEW and row.end_time == NEW + timedelta(minutes=45)
    assert not row.cancelled
    sales = db.query(CalendarBookingSales).filter_by(org_id=org.id, provider="calcom").all()
    assert [s.event_id for s in sales] == ["uid-new"]


@pg
def test_calcom_refusal_changes_nothing_and_reports_the_reason(db):
    org = _org(db)
    row = _checkin(db, org)
    old_uid = row.event_id
    refused = httpx.Response(
        400,
        json={"status": "error", "error": {"message": "User either already has booking at this time or is not available"}},
        request=httpx.Request("POST", "https://api.cal.com/v2/bookings/x/reschedule"),
    )
    with _token(), patch("app.services.calendar_move.httpx.post", return_value=refused):
        resp = _move(_app(db, org), row.id)
    assert resp.status_code == 400
    assert "not available" in resp.json()["detail"]
    db.refresh(row)
    assert row.event_id == old_uid and row.start_time == T0


@pg
def test_calcom_unreachable_is_a_502(db):
    org = _org(db)
    row = _checkin(db, org)
    with _token(), patch("app.services.calendar_move.httpx.post", side_effect=httpx.ConnectTimeout("slow")):
        resp = _move(_app(db, org), row.id)
    assert resp.status_code == 502
    db.refresh(row)
    assert row.start_time == T0


@pg
def test_refuses_other_orgs_cancelled_and_read_only_providers(db):
    org, other = _org(db), _org(db)
    foreign = _checkin(db, other, provider="manual")
    cancelled = _checkin(db, org, provider="manual", cancelled=True)
    ghl = _checkin(db, org, provider="ghl")
    client = _app(db, org)
    with patch("app.services.calendar_move.httpx.post") as post:
        assert _move(client, foreign.id).status_code == 404
        assert _move(client, cancelled.id).status_code == 409
        assert _move(client, ghl.id).status_code == 400
        assert _move(client, "not-a-uuid").status_code == 400
        bad_start = client.post(
            "/integrations/calendar/events/move", json={"check_in_id": str(ghl.id), "start": "tuesday"}
        )
        assert bad_start.status_code == 400
    post.assert_not_called()
    db.refresh(foreign)
    assert foreign.start_time == T0


@pg
def test_webhook_after_move_updates_the_same_row(db):
    """The BOOKING_RESCHEDULED webhook Cal.com sends after our move must not add a second row."""
    from app.models.client_checkin import ClientCheckIn
    from app.services.calendar_reschedule import adopt_rescheduled_checkin

    org = _org(db)
    row = _checkin(db, org)
    old_uid = row.event_id
    with _token(), patch("app.services.calendar_move.httpx.post", return_value=_calcom_ok("uid-after")):
        assert _move(_app(db, org), row.id).status_code == 200

    # The webhook adopts from the predecessor uid first, which is already gone.
    assert (
        adopt_rescheduled_checkin(
            db, org_id=org.id, provider="calcom", new_event_id="uid-after", old_event_id=old_uid
        )
        is None
    )
    rows = db.query(ClientCheckIn).filter_by(org_id=org.id, provider="calcom").all()
    assert len(rows) == 1 and rows[0].event_id == "uid-after"


@pg
def test_past_calcom_booking_and_moves_into_the_past_are_refused(db):
    org = _org(db)
    past = _checkin(db, org)
    past.start_time = datetime.now(timezone.utc) - timedelta(days=2)
    past.end_time = past.start_time + timedelta(minutes=45)
    upcoming = _checkin(db, org)
    db.flush()
    client = _app(db, org)
    with _token(), patch("app.services.calendar_move.httpx.post") as post:
        assert _move(client, past.id).status_code == 409
        assert _move(client, upcoming.id, start=datetime.now(timezone.utc) - timedelta(hours=1)).status_code == 400
    post.assert_not_called()


@pg
def test_manual_booking_moved_into_the_future_is_no_longer_completed(db):
    org = _org(db)
    row = _checkin(db, org, provider="manual")
    row.completed = True
    db.flush()
    assert _move(_app(db, org), row.id).status_code == 200
    db.refresh(row)
    assert row.completed is False


@pg
def test_calcom_read_timeout_says_the_booking_may_have_moved(db):
    org = _org(db)
    row = _checkin(db, org)
    with _token(), patch("app.services.calendar_move.httpx.post", side_effect=httpx.ReadTimeout("slow")):
        resp = _move(_app(db, org), row.id)
    assert resp.status_code == 504
    assert "may have moved" in resp.json()["detail"]

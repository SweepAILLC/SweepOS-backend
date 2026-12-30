"""GET /integrations/calendar/events: every booking overlapping a range, for the Calendar tab.

Database-backed; runs when TEST_POSTGRES_URL points at a database migrated to head. Each test
runs inside one outer transaction that is rolled back.
"""
import os
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")

T0 = datetime(2027, 1, 4, tzinfo=timezone.utc)  # a Monday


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

    o = Organization(id=uuid.uuid4(), name=f"cal-test-{uuid.uuid4().hex[:6]}", timezone="UTC")
    db.add(o)
    db.flush()
    return o


def _client(db, org):
    from app.models.client import Client

    c = Client(org_id=org.id, email=f"lead-{uuid.uuid4().hex[:8]}@example.com", first_name="Lead", last_name="One")
    db.add(c)
    db.flush()
    return c


def _checkin(db, org, client, start, minutes=30, provider="calcom", end=True):
    from app.models.client_checkin import ClientCheckIn

    row = ClientCheckIn(
        org_id=org.id,
        client_id=client.id,
        event_id=f"ev-{uuid.uuid4().hex[:8]}",
        provider=provider,
        title="Strategy call",
        start_time=start,
        end_time=start + timedelta(minutes=minutes) if end else None,
        attendee_email=client.email,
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


def _get(client, start, end):
    return client.get(
        "/integrations/calendar/events", params={"start": start.isoformat(), "end": end.isoformat()}
    )


@pg
def test_returns_bookings_overlapping_the_range_in_start_order(db):
    org = _org(db)
    lead = _client(db, org)
    inside_late = _checkin(db, org, lead, T0 + timedelta(days=3, hours=15))
    inside_early = _checkin(db, org, lead, T0 + timedelta(days=1, hours=9), provider="manual")
    straddles = _checkin(db, org, lead, T0 - timedelta(minutes=15))  # 23:45 to 00:15
    _checkin(db, org, lead, T0 - timedelta(days=1))  # ends before the range
    _checkin(db, org, lead, T0 + timedelta(days=7))  # starts at the range end

    res = _get(_app(db, org), T0, T0 + timedelta(days=7))

    assert res.status_code == 200
    body = res.json()
    assert [e["id"] for e in body["events"]] == [str(straddles.id), str(inside_early.id), str(inside_late.id)]
    assert body["truncated"] is False
    first = body["events"][1]
    assert first["provider"] == "manual" and first["client_name"] == "Lead One"


@pg
def test_reads_only_the_callers_org(db):
    mine, theirs = _org(db), _org(db)
    _checkin(db, theirs, _client(db, theirs), T0 + timedelta(hours=10))

    res = _get(_app(db, mine), T0, T0 + timedelta(days=7))

    assert res.status_code == 200 and res.json()["events"] == []


@pg
def test_rejects_bad_and_oversized_ranges(db):
    client = _app(db, _org(db))
    assert _get(client, T0, T0).status_code == 400
    assert _get(client, T0, T0 - timedelta(days=1)).status_code == 400
    assert _get(client, T0, T0 + timedelta(days=63)).status_code == 400
    assert client.get("/integrations/calendar/events", params={"start": "nope", "end": "nope"}).status_code == 400
    assert _get(client, T0, T0 + timedelta(days=42)).status_code == 200

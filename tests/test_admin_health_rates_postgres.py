"""GET /admin/health show-up and close rates against a real Postgres (migrated to head).

Runs when TEST_POSTGRES_URL is set, e.g.
    TEST_POSTGRES_URL=$DATABASE_URL pytest tests/test_admin_health_rates_postgres.py
Everything runs in one outer transaction that is rolled back. The database may hold other
orgs' calls, so the test checks the endpoint against the shared engine on the same data
rather than fixed numbers.
"""
import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


@pytest.fixture()
def db():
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


def _org_with_calls(db, calls):
    from app.models.client import Client
    from app.models.client_checkin import ClientCheckIn
    from app.models.organization import Organization
    from app.models.user import User

    org = Organization(id=uuid.uuid4(), name=f"health-test-{uuid.uuid4().hex[:6]}")
    db.add(org)
    db.flush()
    user = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test")
    client = Client(id=uuid.uuid4(), org_id=org.id, first_name="T", last_name="C", email=f"{uuid.uuid4().hex[:8]}@example.test")
    db.add_all([user, client])
    db.flush()
    for start, completed, no_show in calls:
        db.add(
            ClientCheckIn(
                org_id=org.id, client_id=client.id, event_id=uuid.uuid4().hex, provider="calcom",
                start_time=start, attendee_email=client.email, is_sales_call=True,
                completed=completed, no_show=no_show, cancelled=False,
            )
        )
    db.commit()  # the endpoint may roll back after a failed query; keep these rows (still undone at the end)
    return org, user


def _client(db, user):
    from app.api import admin
    from app.api.deps import get_current_user, require_admin
    from app.db.session import get_db

    app = FastAPI()
    app.include_router(admin.router, prefix="/admin")
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    app.dependency_overrides[require_admin] = lambda: user
    return TestClient(app)


def test_health_rates_match_the_shared_engine(db):
    from app.api import admin
    from app.models.client_checkin import ClientCheckIn

    now = datetime.now(timezone.utc)
    org, user = _org_with_calls(db, [
        (now - timedelta(days=3), True, False),
        (now - timedelta(days=4), True, False),
        (now - timedelta(days=5), False, True),
    ])
    _org_with_calls(db, [(now - timedelta(days=6), True, False)])

    r = _client(db, user).get("/admin/health")
    assert r.status_code == 200, r.text
    body = r.json()

    # No query in the endpoint may fail: its handlers roll back and report zero, which would
    # also drop the calls added above.
    assert db.query(ClientCheckIn).filter(ClientCheckIn.org_id == org.id).count() == 3
    (expected,) = admin._platform_sales_call_rates(db, [(now - timedelta(days=30), now)], now)
    assert expected["sales_calls_booked"] >= 4
    assert body["show_up_rate_last_30d_pct"] == expected["show_up_rate_pct"]
    assert body["close_rate_last_30d_pct"] == expected["close_rate_pct"]

    periods = body["health_trend_periods"]
    assert periods, "monthly trend is empty"
    month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    (month,) = admin._platform_sales_call_rates(db, [(month_start, now)], now)
    assert periods[-1]["show_up_rate_pct"] == month["show_up_rate_pct"]
    assert periods[-1]["close_rate_pct"] == month["close_rate_pct"]


def test_only_posted_treasury_credits_count_as_cash(db):
    from datetime import datetime, timedelta

    from sqlalchemy import text

    from app.api import admin

    org, _ = _org_with_calls(db, [])
    now = datetime.utcnow()
    for status, cents in (("posted", 12500), ("open", 900), ("posted", -400)):
        db.execute(
            text("INSERT INTO stripe_treasury_transactions (id, org_id, stripe_transaction_id, amount, currency, "
                 "status, created, posted_at, created_at, updated_at) VALUES (:id, :org, :tx, :amt, 'usd', "
                 f"'{status}', :at, :at, :at, :at)"),
            {"id": uuid.uuid4(), "org": org.id, "tx": uuid.uuid4().hex, "amt": cents, "at": now - timedelta(days=2)},
        )
    start = now - timedelta(days=30)
    assert admin._org_cash_usd_window(db, org.id, start, start, now, True, now) == 125.0
    assert admin._org_cash_total_since_onboarding(db, org.id, start, True, now) == 125.0
    assert admin._org_cash_all_time(db, org.id, True, now) == 125.0

"""Sales Dashboard payment-based close rate (org and per closer) against a real Postgres.

Runs when TEST_POSTGRES_URL is set. Everything runs in one outer transaction that is
rolled back; the org is new, so its numbers are exact.
"""
import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest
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


def _seed(db, now):
    from app.models.client import Client
    from app.models.client_checkin import ClientCheckIn
    from app.models.manual_payment import ManualPayment
    from app.models.organization import Organization
    from app.models.user import User

    org = Organization(id=uuid.uuid4(), name=f"pay-close-{uuid.uuid4().hex[:6]}")
    db.add(org)
    db.flush()
    rep_a = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test")
    rep_b = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test")
    clients = [
        Client(id=uuid.uuid4(), org_id=org.id, first_name=f"C{i}", email=f"{uuid.uuid4().hex[:8]}@example.test")
        for i in range(5)
    ]
    db.add_all([rep_a, rep_b, *clients])
    db.flush()
    c1, c2, c3, c4, c5 = clients

    def call(client, host, days_ago, completed=True, no_show=False):
        db.add(ClientCheckIn(
            org_id=org.id, client_id=client.id, event_id=uuid.uuid4().hex, provider="calcom",
            start_time=now - timedelta(days=days_ago), attendee_email=client.email,
            is_sales_call=True, completed=completed, no_show=no_show, cancelled=False,
            host_user_id=host.id,
        ))

    def paid(client, days_ago):
        db.add(ManualPayment(
            id=uuid.uuid4(), org_id=org.id, client_id=client.id, amount_cents=100000,
            currency="usd", payment_date=now - timedelta(days=days_ago),
        ))

    call(c1, rep_a, 10)
    call(c2, rep_a, 8)
    call(c3, rep_b, 6)
    call(c3, rep_b, 6.5, completed=False, no_show=True)
    paid(c1, 9)   # rep A's close
    paid(c3, 5)   # rep B's close
    paid(c4, 3)   # paid with no call: org only
    paid(c5, 2)   # paid with no call: org only, pushes conversions past calls taken
    db.flush()
    return org, rep_a, rep_b


def test_payment_close_is_capped_and_split_by_closer(db):
    from app.services.sales_dashboard_service import payment_close_rates

    now = datetime.now(timezone.utc)
    org, rep_a, rep_b = _seed(db, now)

    out = payment_close_rates(db, org.id, now - timedelta(days=30), None)

    # 4 first payments but only 3 calls taken: capped at one close per call taken.
    assert out["org"] == {"closed": 3, "calls_taken": 3, "close_rate_pct": 100.0}
    assert out["by_rep"][str(rep_a.id)] == {"closed": 1, "calls_taken": 2, "close_rate_pct": 50.0}
    assert out["by_rep"][str(rep_b.id)] == {"closed": 1, "calls_taken": 1, "close_rate_pct": 100.0}


def test_payment_close_window_excludes_older_calls(db):
    from app.services.sales_dashboard_service import payment_close_rates

    now = datetime.now(timezone.utc)
    org, rep_a, _ = _seed(db, now)

    # Last 7 days: only rep B's taken call is in the window; c3, c4 and c5 paid in it.
    out = payment_close_rates(db, org.id, now - timedelta(days=7), now)
    assert out["org"] == {"closed": 1, "calls_taken": 1, "close_rate_pct": 100.0}
    assert str(rep_a.id) not in out["by_rep"]


def test_calls_without_a_host_count_for_the_org_only(db):
    from app.models.client import Client
    from app.models.client_checkin import ClientCheckIn
    from app.models.manual_payment import ManualPayment
    from app.models.organization import Organization
    from app.services.sales_dashboard_service import payment_close_rates

    now = datetime.now(timezone.utc)
    org = Organization(id=uuid.uuid4(), name=f"pay-close-{uuid.uuid4().hex[:6]}")
    db.add(org)
    db.flush()
    client = Client(id=uuid.uuid4(), org_id=org.id, first_name="N", email=f"{uuid.uuid4().hex[:8]}@example.test")
    db.add(client)
    db.flush()
    db.add(ClientCheckIn(
        org_id=org.id, client_id=client.id, event_id=uuid.uuid4().hex, provider="calendly",
        start_time=now - timedelta(days=4), attendee_email=client.email,
        is_sales_call=True, completed=True, no_show=False, cancelled=False,
    ))
    db.add(ManualPayment(
        id=uuid.uuid4(), org_id=org.id, client_id=client.id, amount_cents=50000,
        currency="usd", payment_date=now - timedelta(days=3),
    ))
    db.flush()

    out = payment_close_rates(db, org.id, now - timedelta(days=30), None)
    assert out["org"] == {"closed": 1, "calls_taken": 1, "close_rate_pct": 100.0}
    assert out["by_rep"] == {}

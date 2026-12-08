"""Client health: no 1:1 call booked for a long time makes the score poor."""
import os
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

from app.services import client_health_score as hs

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


def _f(days):
    return {"key": "days_since_coaching_call", "value": days, "raw": {}}


def test_score_is_capped_past_the_poor_and_failing_marks():
    great = [{"key": "show_rate", "value": 100.0, "raw": {}}, {"key": "days_since_last_contact", "value": 2, "raw": {}}]
    assert hs._score_from_factors(great + [_f(0)], 90.0, 10) > 80
    assert hs._score_from_factors(great + [_f(44)], 90.0, 10) > hs.NO_CALL_POOR_CAP
    assert hs._score_from_factors(great + [_f(45)], 90.0, 10) == hs.NO_CALL_POOR_CAP
    assert hs._score_from_factors(great + [_f(60)], 90.0, 10) == hs.NO_CALL_FAILING_CAP
    assert hs._grade_from_score(hs.NO_CALL_POOR_CAP) == "D" and hs._grade_from_score(hs.NO_CALL_FAILING_CAP) == "F"
    # Not tracked (None) changes nothing.
    assert hs._score_from_factors(great + [_f(None)], 90.0, 10) == hs._score_from_factors(great, 90.0, 10)


def test_ai_score_cannot_go_above_the_cap():
    from app.services import health_score_ai as ai

    with patch.object(ai, "llm_available", return_value=True), patch.object(
        ai, "chat_json", return_value={"score": 88, "grade": "A", "explanation": "x"}
    ):
        out = ai.compute_ai_health_score(
            factors=[_f(70)], brevo_summary=None, fathom_sentiment=None, prospect_context=None, similar_past_outcomes=None
        )
        assert (out["score"], out["grade"]) == (hs.NO_CALL_FAILING_CAP, "F")
        out = ai.compute_ai_health_score(
            factors=[_f(3)], brevo_summary=None, fathom_sentiment=None, prospect_context=None, similar_past_outcomes=None
        )
        assert (out["score"], out["grade"]) == (88.0, "A")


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

    o = Organization(id=uuid.uuid4(), name=f"hs-test-{uuid.uuid4().hex[:6]}", timezone="UTC")
    db.add(o)
    db.flush()
    return o


def _client(db, org, state="active", created_days_ago=200):
    from app.models.client import Client, LifecycleState

    c = Client(
        id=uuid.uuid4(),
        org_id=org.id,
        email=f"{uuid.uuid4().hex[:8]}@example.test",
        lifecycle_state=LifecycleState(state),
        created_at=datetime.utcnow() - timedelta(days=created_days_ago),
    )
    db.add(c)
    db.flush()
    return c


def _call(db, org, client, days_from_now, sales=False, cancelled=False):
    from app.models.client_checkin import ClientCheckIn

    db.add(
        ClientCheckIn(
            org_id=org.id,
            client_id=client.id,
            event_id=uuid.uuid4().hex,
            provider="calcom",
            start_time=datetime.now(timezone.utc) + timedelta(days=days_from_now),
            attendee_email=client.email,
            is_sales_call=sales,
            cancelled=cancelled,
            completed=days_from_now < 0,
        )
    )
    db.flush()


@pg
def test_factor_reads_the_calendar(db):
    org = _org(db)
    other = _client(db, org)
    c = _client(db, org)

    # Org has no 1:1 bookings at all: not scored (no calendar, no penalty).
    _call(db, org, c, -90, sales=True)
    assert hs._factor_days_since_coaching_call(db, c, org.id)["value"] is None

    _call(db, org, other, -3)  # the org now tracks 1:1 calls
    f = hs._factor_days_since_coaching_call(db, c, org.id)
    assert f["value"] == 200 and f["raw"]["last_call_at"] is None  # never booked: since added

    _call(db, org, c, -50)
    _call(db, org, c, -5, cancelled=True)  # cancelled bookings don't count
    assert hs._factor_days_since_coaching_call(db, c, org.id)["value"] == 50

    _call(db, org, c, 6)  # something booked ahead: fine
    f = hs._factor_days_since_coaching_call(db, c, org.id)
    assert f["value"] == 0 and f["raw"]["next_call_at"]

    lead = _client(db, org, state="engaged")
    assert hs._factor_days_since_coaching_call(db, lead, org.id)["value"] is None


@pg
def test_full_score_is_poor_after_two_months_without_a_call(db):
    org = _org(db)
    peer = _client(db, org)
    _call(db, org, peer, 2)
    c = _client(db, org)
    _call(db, org, c, -75)
    _, score, grade = hs.assemble_factors_and_logic_score(db, c, org.id, None)
    assert score <= hs.NO_CALL_FAILING_CAP and grade == "F"

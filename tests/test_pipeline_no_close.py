"""No Close column and the Booked bar's call time.

Booked runs until the booked sales call; after it the card waits in Booked until the outcome
is known: a no-show mark moves it to No Show, a "no close" from the Close Survey moves it to
No Close (which has no clock), a payment moves it to Active.

Postgres-backed tests run when TEST_POSTGRES_URL is set; everything is rolled back.
"""
import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest

PG_URL = os.environ.get("TEST_POSTGRES_URL")


@pytest.fixture()
def db():
    if not PG_URL:
        pytest.skip("TEST_POSTGRES_URL not set")
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=True)
    try:
        yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


def _org(db):
    from app.models.organization import Organization

    org = Organization(id=uuid.uuid4(), name=f"nc-{uuid.uuid4().hex[:6]}")
    db.add(org)
    db.flush()
    return org


def _client(db, org, lifecycle="booked"):
    from app.models.client import Client, LifecycleState

    c = Client(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test",
               lifecycle_state=LifecycleState(lifecycle))
    db.add(c)
    db.flush()
    return c


def _call(db, org, cl, start, *, created=None, sales=True, cancelled=False, no_show=False, closed=None):
    from app.models.client_checkin import ClientCheckIn

    ci = ClientCheckIn(
        id=uuid.uuid4(), org_id=org.id, client_id=cl.id, event_id=uuid.uuid4().hex, provider="calcom",
        start_time=start, end_time=start + timedelta(minutes=45), attendee_email=cl.email,
        is_sales_call=sales, cancelled=cancelled, no_show=no_show, sale_closed=closed,
        created_at=created or (start - timedelta(days=3)),
    )
    db.add(ci)
    db.flush()
    return ci


NOW = datetime(2026, 12, 22, 15, 0)


def _utc(dt):
    return dt.replace(tzinfo=timezone.utc)


def test_booked_call_is_the_next_upcoming_else_the_latest_unresolved_past(db):
    from app.services.client_automation import booked_calls_for_clients

    org = _org(db)
    upcoming = _client(db, org)
    soon, later = NOW + timedelta(days=1), NOW + timedelta(days=5)
    _call(db, org, upcoming, _utc(later))
    _call(db, org, upcoming, _utc(soon), created=_utc(NOW - timedelta(days=2)))
    _call(db, org, upcoming, _utc(NOW - timedelta(days=9)))  # an older past call doesn't win

    waiting = _client(db, org)
    _call(db, org, waiting, _utc(NOW - timedelta(days=4)))
    _call(db, org, waiting, _utc(NOW - timedelta(days=1)), created=_utc(NOW))  # logged after the call
    _call(db, org, waiting, _utc(NOW - timedelta(hours=2)), no_show=True)  # resolved: skipped
    _call(db, org, waiting, _utc(NOW - timedelta(hours=1)), closed=True)  # resolved: skipped
    _call(db, org, waiting, _utc(NOW - timedelta(hours=3)), cancelled=True)
    _call(db, org, waiting, _utc(NOW - timedelta(minutes=30)), sales=False)  # not a sales call

    nothing = _client(db, org)
    other_org = _org(db)
    _call(db, other_org, _client(db, other_org), _utc(soon))

    out = booked_calls_for_clients(db, org.id, [upcoming.id, waiting.id, nothing.id], now=NOW)
    assert out[upcoming.id] == {"call_at": soon, "booked_at": NOW - timedelta(days=2)}
    past = NOW - timedelta(days=1)
    assert out[waiting.id] == {"call_at": past, "booked_at": past}  # booked_at clamped to the call
    assert nothing.id not in out
    assert booked_calls_for_clients(db, org.id, [], now=NOW) == {}
    # Another org's ids return nothing for this org.
    assert booked_calls_for_clients(db, other_org.id, [upcoming.id], now=NOW) == {}


def test_call_over_with_no_outcome_stays_booked_then_no_show_mark_moves_it(db):
    from app.models.client import LifecycleState
    from app.services.client_automation import apply_automatic_lifecycle_for_client

    org = _org(db)
    cl = _client(db, org)
    call = _call(db, org, cl, datetime.now(timezone.utc) - timedelta(hours=3))

    assert apply_automatic_lifecycle_for_client(db, cl, force=True) is False
    assert cl.lifecycle_state == LifecycleState.BOOKED  # waits for the outcome

    call.no_show = True
    db.flush()
    assert apply_automatic_lifecycle_for_client(db, cl, force=True) is True
    assert cl.lifecycle_state == LifecycleState.NO_SHOW


def test_no_close_card_rebooks_and_is_never_decayed(db):
    from app.models.client import LifecycleState
    from app.services.client_automation import (
        apply_automatic_lifecycle_for_client,
        sweep_expired_follow_ups_all_orgs,
    )

    org = _org(db)
    cl = _client(db, org, "no_close")
    cl.meta = {"follow_up_due_at": "2000-01-01T00:00:00Z"}
    cl.last_activity_at = datetime(2000, 1, 1)
    db.flush()
    sweep_expired_follow_ups_all_orgs(db)
    assert apply_automatic_lifecycle_for_client(db, cl, force=True) is False
    assert cl.lifecycle_state == LifecycleState.NO_CLOSE

    _call(db, org, cl, datetime.now(timezone.utc) + timedelta(days=2))
    assert apply_automatic_lifecycle_for_client(db, cl) is True
    assert cl.lifecycle_state == LifecycleState.BOOKED


def test_board_list_carries_booked_call_for_booked_cards_only(db):
    from app.api.clients.crud import list_clients

    org = _org(db)
    booked = _client(db, org)
    start = datetime.now(timezone.utc) + timedelta(days=1)
    _call(db, org, booked, start)
    engaged = _client(db, org, "engaged")
    _call(db, org, engaged, start)

    class _User:
        org_id = org.id
        selected_org_id = org.id

    rows = {r.id: r for r in list_clients(lifecycle_state=None, limit=50, db=db, current_user=_User())}
    assert rows[booked.id].booked_call["call_at"] == start.replace(tzinfo=None)
    assert rows[engaged.id].booked_call is None


def test_close_survey_no_moves_booked_lead_to_no_close_and_marks_it(db):
    from app.models.client import LifecycleState
    from app.schemas.close_survey import CloseSurveySubmitRequest
    from app.services.close_survey_service import submit_close_survey

    org = _org(db)
    cl = _client(db, org, "booked")
    submit_close_survey(db, org, CloseSurveySubmitRequest(client_id=cl.id, closed=False))
    db.refresh(cl)
    assert cl.lifecycle_state == LifecycleState.NO_CLOSE
    assert isinstance((cl.meta or {}).get("no_close"), dict)


def _migration_155():
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "alembic" / "versions" / "155_pipeline_no_close.py"
    spec = importlib.util.spec_from_file_location("mig155", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_backfill_moves_only_leads_still_in_their_no_close_spell():
    still = _migration_155()._still_in_no_close_spell
    mark = {"at": "2026-12-01T10:00:00+00:00", "source": "close_survey"}
    # Old flow: moved to Engaged and restarted the window when it stamped the mark.
    assert still({"no_close": mark, "follow_up_anchor_at": "2026-12-01T10:00:01+00:00"})
    assert still({"no_close": mark})
    # Re-entered Engaged later (decayed and opted in again, no-show clock): stays Engaged.
    assert not still({"no_close": mark, "follow_up_anchor_at": "2026-12-12T09:00:00+00:00"})
    # An operator moved the card after the mark: their choice stands.
    assert not still({"no_close": mark, "lifecycle_manual_at": "2026-12-03T09:00:00"})
    assert still({"no_close": mark, "lifecycle_manual_at": "2026-11-20T09:00:00"})
    # No mark, or one without a readable time: left alone.
    assert not still({"no_close": {"at": "garbage"}})
    assert not still({"follow_up_anchor_at": "2026-12-01T10:00:00"})
    assert not still(None)


def test_no_close_during_the_call_slot_stays_no_close_until_a_new_booking(db):
    """The closer reports 'no close' while the slot is still open: the next lifecycle pass
    must not pull the card back to Booked on that same call; a new booking does."""
    from app.models.client import LifecycleState
    from app.schemas.close_survey import CloseSurveySubmitRequest
    from app.services.client_automation import apply_automatic_lifecycle_for_client
    from app.services.close_survey_service import submit_close_survey

    org = _org(db)
    cl = _client(db, org, "booked")
    now = datetime.now(timezone.utc)
    _call(db, org, cl, now - timedelta(minutes=20))  # 45-minute slot, still open
    submit_close_survey(db, org, CloseSurveySubmitRequest(client_id=cl.id, closed=False))
    db.refresh(cl)
    assert cl.lifecycle_state == LifecycleState.NO_CLOSE

    apply_automatic_lifecycle_for_client(db, cl, force=True)
    db.refresh(cl)
    assert cl.lifecycle_state == LifecycleState.NO_CLOSE

    _call(db, org, cl, now + timedelta(days=2), created=now)
    apply_automatic_lifecycle_for_client(db, cl, force=True)
    db.refresh(cl)
    assert cl.lifecycle_state == LifecycleState.BOOKED


def test_ai_no_close_during_the_call_slot_moves_to_no_close(db):
    """Call analysis lands while the analysed call's slot is still open (it ended early):
    the card goes to No Close, stays there, and a later booking still rebooks it."""
    from app.models.client import LifecycleState
    from app.services import no_close
    from app.services.client_automation import apply_automatic_lifecycle_for_client

    org = _org(db)
    cl = _client(db, org, "booked")
    now = datetime.now(timezone.utc)
    call = _call(db, org, cl, now - timedelta(minutes=35))  # 45-minute slot, still open
    insight = {"deal_context": {"call_type": "sales_call", "outcome": "not_closed"}}
    # The recording started a couple of minutes before the booked time.
    assert no_close.mark_from_call_insight(
        db, cl, insight, call_id=str(call.id), meeting_at=now - timedelta(minutes=37)
    )
    assert cl.lifecycle_state == LifecycleState.NO_CLOSE

    apply_automatic_lifecycle_for_client(db, cl, force=True)
    db.refresh(cl)
    assert cl.lifecycle_state == LifecycleState.NO_CLOSE

    _call(db, org, cl, now + timedelta(days=3), created=now)
    apply_automatic_lifecycle_for_client(db, cl, force=True)
    db.refresh(cl)
    assert cl.lifecycle_state == LifecycleState.BOOKED

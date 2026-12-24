"""AI-filled closer forms (app.services.sales_call_form) against a real Postgres.

Runs when TEST_POSTGRES_URL is set (migrated to head). One outer transaction, rolled back.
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


def _seed(db, *, with_host=True):
    from app.models.client import Client
    from app.models.client_checkin import ClientCheckIn
    from app.models.fathom_call_record import FathomCallRecord
    from app.models.organization import Organization
    from app.models.user import User

    now = datetime.now(timezone.utc)
    org = Organization(id=uuid.uuid4(), name=f"form-{uuid.uuid4().hex[:6]}")
    db.add(org)
    db.flush()
    closer = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test")
    client = Client(id=uuid.uuid4(), org_id=org.id, first_name="Dana", last_name="Price", email=f"{uuid.uuid4().hex[:8]}@example.test")
    db.add_all([closer, client])
    db.flush()
    when = now - timedelta(days=2)
    db.add(ClientCheckIn(
        org_id=org.id, client_id=client.id, event_id=uuid.uuid4().hex, provider="calcom",
        start_time=when + timedelta(minutes=3), attendee_email=client.email, is_sales_call=True,
        completed=True, no_show=False, cancelled=False, host_user_id=closer.id if with_host else None,
    ))
    rec = FathomCallRecord(
        id=uuid.uuid4(), org_id=org.id, client_id=client.id,
        fathom_recording_id=int(uuid.uuid4().int % 10**9), meeting_at=when, sentiment_status="complete",
    )
    db.add(rec)
    db.flush()
    return org, closer, client, rec, now


LOST_REPORT = {
    "analysis_kind": "sales",
    "call_context": {"salesperson": "Sam", "background": "Gym owner, 40 members, wants 100."},
    "discovery_audit": {"discovery_score": 70},
    "pitching_audit": {"pitch_score": 45},
    "objection_handling_audit": {
        "objection_score": 60,
        "objections": [
            {"objection_label": "think_about_it", "surface_quote": "Let me sleep on it", "handled_well": True,
             "summary": "Handled with a clear next step"},
            {"objection_label": "too_expensive", "surface_quote": "$6k is a lot right now", "handled_well": False,
             "summary": "Price pushback never tied back to the 60-member goal"},
        ],
    },
    "deal_outcome": {"cash_collected_on_call": False, "verbally_agreed_not_paid": False, "confidence": "high"},
    "weaknesses": [],
}

INSIGHT = {
    "deal_context": {
        "call_type": "sales_call",
        "outcome": "pending_decision",
        "situation": "Owns one gym, 40 members, deciding by Friday.",
        "objections": [],
        "why_not_closed": "Wife controls the budget and wasn't on the call.",
        "next_move": "Send the 60-member case study and book a call with both on Friday.",
    }
}


def test_ai_fills_the_form_from_the_report_then_the_insight(db):
    from app.services.sales_call_form import enrich_from_call_insight, fill_from_call_library_report

    org, closer, client, rec, _ = _seed(db)

    form = fill_from_call_library_report(db, org.id, rec.id, None, LOST_REPORT)
    assert form.outcome == "not_closed"
    assert form.source == "ai"
    assert form.closer_user_id == closer.id  # the calendar host of the matching call
    assert form.check_in_id is not None
    assert form.primary_objection == "too_expensive"  # the unhandled one, not the first listed
    assert form.objections[0]["handled_well"] is False
    assert form.stall_stage == "pitch"  # weakest scored stage
    assert form.stall_point == "Price pushback never tied back to the 60-member goal"
    assert form.situation == "Gym owner, 40 members, wants 100."

    form = enrich_from_call_insight(db, org.id, rec.id, INSIGHT)
    assert form.outcome == "pending_decision"  # a decision date was set on the call
    assert form.stall_point == "Wife controls the budget and wasn't on the call."
    assert form.situation == "Owns one gym, 40 members, deciding by Friday."
    assert form.next_move.startswith("Send the 60-member case study")
    assert form.primary_objection == "too_expensive"  # the report's objections stay


def test_cash_on_the_call_fills_a_closed_form_with_no_stall(db):
    from app.services.sales_call_form import fill_from_call_library_report

    org, _, _, rec, _ = _seed(db)
    report = dict(LOST_REPORT, deal_outcome={"cash_collected_on_call": True, "amount": 3000, "confidence": "high"})
    form = fill_from_call_library_report(db, org.id, rec.id, None, report)
    assert form.outcome == "closed"
    assert form.cash_collected_cents == 300000
    assert form.stall_stage is None and form.stall_point is None


def test_close_survey_confirms_and_the_ai_never_overrides_it(db):
    from app.services.sales_call_form import (
        confirm_from_close_survey,
        enrich_from_call_insight,
        fill_from_call_library_report,
    )

    org, _, client, rec, now = _seed(db)
    fill_from_call_library_report(db, org.id, rec.id, None, LOST_REPORT)

    form = confirm_from_close_survey(db, org.id, client.id, deal_outcome="yes", entry_day=now.date())
    assert form.source == "close_survey"
    assert form.outcome == "closed"
    assert form.stall_point is None

    # A re-analysis later keeps the closer's answer.
    form = fill_from_call_library_report(db, org.id, rec.id, None, LOST_REPORT)
    assert form.outcome == "closed"
    form = enrich_from_call_insight(db, org.id, rec.id, INSIGHT)
    assert form.outcome == "closed"
    assert form.stall_point is None


def test_survey_before_analysis_waits_for_the_call_and_leaves_older_forms_alone(db):
    from app.models.client_checkin import ClientCheckIn
    from app.models.fathom_call_record import FathomCallRecord
    from app.services.sales_call_form import confirm_from_close_survey, fill_from_call_library_report

    org, _, client, discovery, now = _seed(db)  # discovery call 2 days ago, analyzed
    old = fill_from_call_library_report(db, org.id, discovery.id, None, LOST_REPORT)
    old_stall = old.stall_point

    # Closing call an hour ago (an evening call in US time is already "tomorrow" in UTC).
    closing_at = now - timedelta(hours=1)
    db.add(ClientCheckIn(
        org_id=org.id, client_id=client.id, event_id=uuid.uuid4().hex, provider="calcom",
        start_time=closing_at, attendee_email=client.email, is_sales_call=True,
        completed=True, no_show=False, cancelled=False,
    ))
    db.flush()
    local_day = (now - timedelta(hours=8)).date()
    waiting = confirm_from_close_survey(db, org.id, client.id, deal_outcome="yes", entry_day=local_day)
    assert waiting.fathom_call_record_id is None and waiting.outcome == "closed"
    db.refresh(old)
    assert old.source == "ai" and old.outcome == "not_closed" and old.stall_point == old_stall

    # The recording is analyzed later; the report adopts the waiting form and keeps the closer's answer.
    rec = FathomCallRecord(
        id=uuid.uuid4(), org_id=org.id, client_id=client.id,
        fathom_recording_id=int(uuid.uuid4().int % 10**9), meeting_at=closing_at, sentiment_status="complete",
    )
    db.add(rec)
    db.flush()
    form = fill_from_call_library_report(db, org.id, rec.id, None, LOST_REPORT)
    assert form.id == waiting.id
    assert form.fathom_call_record_id == rec.id
    assert form.source == "close_survey" and form.outcome == "closed"
    assert form.primary_objection == "too_expensive"  # the AI still adds the context


def test_insight_first_then_report(db):
    from app.models.client_call_insight import ClientCallInsight
    from app.services.sales_call_form import enrich_from_call_insight, fill_from_call_library_report

    org, _, client, rec, _ = _seed(db)
    assert enrich_from_call_insight(db, org.id, rec.id, INSIGHT) is None  # no form until the report
    db.add(ClientCallInsight(
        id=uuid.uuid4(), org_id=org.id, client_id=client.id, fathom_call_record_id=rec.id,
        insight_json=INSIGHT, status="complete",
    ))
    db.flush()
    form = fill_from_call_library_report(db, org.id, rec.id, None, LOST_REPORT)
    assert form.outcome == "pending_decision"
    assert form.stall_point == "Wife controls the budget and wasn't on the call."
    assert form.next_move.startswith("Send the 60-member case study")


def test_report_twice_keeps_one_form(db):
    from app.models.sales_call_form import SalesCallForm
    from app.services.sales_call_form import fill_from_call_library_report

    org, _, _, rec, _ = _seed(db)
    a = fill_from_call_library_report(db, org.id, rec.id, None, LOST_REPORT)
    b = fill_from_call_library_report(db, org.id, rec.id, None, LOST_REPORT)
    assert a.id == b.id
    assert db.query(SalesCallForm).filter(SalesCallForm.org_id == org.id).count() == 1


def test_dashboard_closer_filter_never_shows_the_whole_org(db):
    from app.services.sales_dashboard_service import build_sales_dashboard
    from app.services.sales_call_form import fill_from_call_library_report

    org, _, _, rec, _ = _seed(db)
    fill_from_call_library_report(db, org.id, rec.id, None, LOST_REPORT)
    assert build_sales_dashboard(db, org.id, days=30)["closer_forms"]["total"] == 1
    assert build_sales_dashboard(db, org.id, days=30, salesperson="Nobody")["closer_forms"]["total"] == 0


def test_low_signal_and_non_sales_calls_leave_no_form(db):
    from app.services.sales_call_form import enrich_from_call_insight, fill_from_call_library_report

    org, _, _, rec, _ = _seed(db)
    assert fill_from_call_library_report(db, org.id, rec.id, None, dict(LOST_REPORT, low_signal=True)) is None
    coaching = {"deal_context": dict(INSIGHT["deal_context"], call_type="coaching")}
    assert enrich_from_call_insight(db, org.id, rec.id, coaching) is None


def test_forms_are_org_scoped(db):
    from app.services.sales_call_form import fill_from_call_library_report

    _, _, _, rec, _ = _seed(db)
    other_org, _, _, _, _ = _seed(db)
    assert fill_from_call_library_report(db, other_org.id, rec.id, None, LOST_REPORT) is None


def test_summary_rolls_up_outcomes_stages_and_recent_stalls(db):
    from app.services.sales_call_form import (
        closer_form_summary,
        enrich_from_call_insight,
        fill_from_call_library_report,
    )

    org, closer, _, rec, now = _seed(db)
    fill_from_call_library_report(db, org.id, rec.id, None, LOST_REPORT)
    enrich_from_call_insight(db, org.id, rec.id, INSIGHT)

    s = closer_form_summary(db, org.id, now - timedelta(days=30), now)
    assert s["total"] == 1 and s["ai_filled"] == 1 and s["confirmed"] == 0
    assert {o["outcome"]: o["count"] for o in s["outcomes"]}["pending_decision"] == 1
    assert s["stall_stages"] == [{"stage": "pitch", "label": "Pitch", "count": 1}]
    (stall,) = s["recent_stalls"]
    assert stall["client_name"] == "Dana P."
    assert stall["stall_point"] == "Wife controls the budget and wasn't on the call."
    assert stall["objection"] == "Too expensive"

    assert closer_form_summary(db, org.id, now - timedelta(days=30), now, closer_user_id=str(uuid.uuid4()))["total"] == 0
    assert closer_form_summary(db, org.id, now - timedelta(days=30), now, closer_user_id=str(closer.id))["total"] == 1


def test_backfill_fills_existing_reports_once(db):
    from app.models.call_library_report import CallLibraryReport
    from app.models.client_call_insight import ClientCallInsight
    from app.models.sales_call_form import SalesCallForm
    from app.services.sales_call_form import backfill_sales_call_forms

    org, _, client, rec, _ = _seed(db)
    db.add(CallLibraryReport(
        id=uuid.uuid4(), org_id=org.id, fathom_call_record_id=rec.id, status="complete",
        analysis_kind="sales", report_json=LOST_REPORT,
    ))
    db.add(ClientCallInsight(
        id=uuid.uuid4(), org_id=org.id, client_id=client.id, fathom_call_record_id=rec.id,
        insight_json=INSIGHT, status="complete",
    ))
    db.flush()
    # The backfill commits per call; inside the test's outer transaction that is a savepoint.
    assert backfill_sales_call_forms(db, org.id) == 1
    form = db.query(SalesCallForm).filter(SalesCallForm.org_id == org.id).one()
    assert form.stall_point == "Wife controls the budget and wasn't on the call."
    assert backfill_sales_call_forms(db, org.id) == 0


def test_backfill_reaches_older_calls_on_rerun(db):
    from app.models.call_library_report import CallLibraryReport
    from app.models.fathom_call_record import FathomCallRecord
    from app.services.sales_call_form import backfill_sales_call_forms

    org, _, client, _, now = _seed(db)
    for d in (3, 4, 5):
        rec = FathomCallRecord(
            id=uuid.uuid4(), org_id=org.id, client_id=client.id,
            fathom_recording_id=int(uuid.uuid4().int % 10**9), meeting_at=now - timedelta(days=d),
            sentiment_status="complete",
        )
        db.add(rec)
        db.flush()
        db.add(CallLibraryReport(
            id=uuid.uuid4(), org_id=org.id, fathom_call_record_id=rec.id, status="complete",
            analysis_kind="sales", report_json=LOST_REPORT,
        ))
    db.flush()
    assert [backfill_sales_call_forms(db, org.id, limit=1) for _ in range(4)] == [1, 1, 1, 0]


def test_waiting_survey_is_adopted_when_the_recording_has_no_client(db):
    from app.models.fathom_call_record import FathomCallRecord
    from app.models.sales_call_form import SalesCallForm
    from app.services.sales_call_form import confirm_from_close_survey, fill_from_call_library_report

    org, _, client, _, now = _seed(db)  # check-in 2 days ago (+3 min), recording linked
    waiting = confirm_from_close_survey(db, org.id, client.id, deal_outcome="yes", entry_day=now.date())
    # Unanalyzed? the seed's recording has no form yet, so the survey waits.
    assert waiting.fathom_call_record_id is None
    orphan = FathomCallRecord(
        id=uuid.uuid4(), org_id=org.id, client_id=None,
        fathom_recording_id=int(uuid.uuid4().int % 10**9), meeting_at=now - timedelta(days=2),
        sentiment_status="complete",
    )
    db.add(orphan)
    db.flush()
    form = fill_from_call_library_report(db, org.id, orphan.id, None, LOST_REPORT)
    assert form.id == waiting.id and form.client_id == client.id and form.outcome == "closed"
    assert db.query(SalesCallForm).filter(SalesCallForm.org_id == org.id).count() == 1


def test_survey_skips_cancelled_and_newer_calls(db):
    from app.models.client_checkin import ClientCheckIn
    from app.services.sales_call_form import confirm_from_close_survey

    org, _, client, _, now = _seed(db)  # real call 2 days ago
    cancelled = ClientCheckIn(
        org_id=org.id, client_id=client.id, event_id=uuid.uuid4().hex, provider="calcom",
        start_time=now - timedelta(hours=3), attendee_email=client.email, is_sales_call=True,
        completed=False, no_show=False, cancelled=True,
    )
    db.add(cancelled)
    db.flush()
    form = confirm_from_close_survey(db, org.id, client.id, deal_outcome="no", entry_day=now.date())
    assert form.check_in_id != cancelled.id

    later = ClientCheckIn(
        org_id=org.id, client_id=client.id, event_id=uuid.uuid4().hex, provider="calcom",
        start_time=now - timedelta(hours=2), attendee_email=client.email, is_sales_call=True,
        completed=True, no_show=False, cancelled=False,
    )
    db.add(later)
    db.flush()
    backdated = confirm_from_close_survey(
        db, org.id, client.id, deal_outcome="no", entry_day=(now - timedelta(days=2)).date()
    )
    assert backdated.check_in_id != later.id

"""Lead score (pure scoring + priority) and pipeline follow-up notifications."""
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from app.models.client import LifecycleState
from app.models.pipeline_notification import PipelineNotificationKind as K
from app.services.lead_score import (
    LeadSignals,
    _application_submitted,
    band_for,
    is_high_priority,
    score_lead,
)
from app.services.pipeline_notifications import display_name, record_transition

NOW = datetime(2026, 12, 6, 12, 0, 0)


def _score(**kw):
    return score_lead(LeadSignals(**kw), now=NOW)


def test_hot_lead_scores_high():
    score, band, factors = _score(
        application_submitted=True,
        paid_acquisition=True,
        sales_calls_booked=1,
        sales_calls_attended=1,
        insight_tags=["deal_follow_up", "conversion"],
        last_activity_at=NOW - timedelta(days=1),
    )
    # 20 + 5 + 15 + 15 + 10 + 15
    assert score == 80 and band == "high"
    assert {f["key"] for f in factors} >= {"funnel_depth", "booked", "attended", "call_signals", "recency"}


def test_fresh_funnel_opt_in_is_low_to_medium():
    score, band, _ = _score(via_tracked_funnel=True, last_activity_at=NOW - timedelta(days=1))
    assert score == 25 and band == "low"


def test_no_shows_and_staleness_subtract_and_clamp_at_zero():
    score, _, factors = _score(no_shows=3, last_activity_at=NOW - timedelta(days=45))
    assert score == 0
    no_show = next(f for f in factors if f["key"] == "no_shows")
    assert no_show["points"] == -20  # capped


def test_score_never_exceeds_100():
    score, _, _ = _score(
        application_submitted=True, paid_acquisition=True, sales_calls_booked=3,
        sales_calls_attended=2, insight_tags=["conversion", "deal_follow_up", "revive"],
        last_activity_at=NOW,
    )
    assert score <= 100


def test_bands():
    assert band_for(70) == "high" and band_for(69) == "medium" and band_for(40) == "medium" and band_for(39) == "low"


def test_pin_overrides_band():
    assert is_high_priority(SimpleNamespace(lead_priority_override="high", lead_score_band="low"))
    assert not is_high_priority(SimpleNamespace(lead_priority_override="low", lead_score_band="high"))
    assert is_high_priority(SimpleNamespace(lead_priority_override=None, lead_score_band="high"))


def test_application_detection_reads_prospect_answers():
    assert _application_submitted({"prospect": {"quiz_answers": {"goal": "scale"}}})
    assert not _application_submitted({"prospect": {"quiz_answers": {}}})
    assert not _application_submitted(None)


def _client(**kw):
    d = dict(id="c1", org_id="o1", first_name="Ana", last_name="Rivera",
             lead_score=None, lead_score_band=None, lead_priority_override=None,
             lifecycle_state=LifecycleState.COLD_LEAD)
    d.update(kw)
    return SimpleNamespace(**d)


def test_display_name_uses_last_initial():
    assert display_name(_client()) == "Ana R."
    assert display_name(_client(first_name=None, last_name=None)) == "A lead"
    assert display_name(_client(first_name="jonathan", last_name="cornejo")) == "Jonathan C."


def test_went_cold_writes_high_priority_for_pinned_lead():
    db = MagicMock()
    db.execute.return_value.rowcount = 1
    c = _client(lead_priority_override="high")
    with patch("app.services.lead_score.refresh_lead_score"):
        assert record_transition(db, c, K.WENT_COLD, from_state="engaged", to_state="cold_lead",
                                 window_ended_at=NOW - timedelta(hours=2), now=NOW) is True
    params = db.execute.call_args[0][0].compile().params
    assert params["priority"] == "high" and params["kind"] == K.WENT_COLD
    assert params["title"] == "Ana R. went cold"


def test_backlog_transition_moves_silently():
    db = MagicMock()
    assert record_transition(db, _client(), K.WENT_COLD, from_state="engaged", to_state="cold_lead",
                             window_ended_at=NOW - timedelta(days=5), now=NOW) is False
    db.execute.assert_not_called()


def test_offboarding_is_always_high_and_skips_scoring():
    db = MagicMock()
    db.execute.return_value.rowcount = 1
    with patch("app.services.lead_score.refresh_lead_score") as rescore:
        record_transition(db, _client(lifecycle_state=LifecycleState.OFFBOARDING), K.ENTERED_OFFBOARDING,
                          from_state="active", to_state="offboarding", now=NOW)
    rescore.assert_not_called()
    assert db.execute.call_args[0][0].compile().params["priority"] == "high"


def test_no_db_is_a_noop():
    assert record_transition(None, _client(), K.WENT_COLD, from_state="engaged", to_state="cold_lead") is False


def test_decay_records_notification_kind():
    from app.services.client_automation import update_expired_follow_ups

    c = SimpleNamespace(id="c1", org_id="o1", email="x@y.z", lifecycle_state="no_show",
                        last_activity_at=datetime.utcnow() - timedelta(days=8),
                        created_at=datetime.utcnow() - timedelta(days=30), updated_at=datetime.utcnow(), meta={})
    with patch("app.services.client_automation.client_has_recorded_payment", return_value=False), patch(
        "app.services.client_automation._has_upcoming_sales_call", return_value=False
    ), patch("app.services.pipeline_notifications.record_transition") as rec:
        assert update_expired_follow_ups(MagicMock(), c) is True
    assert rec.call_args[0][2] == K.NO_SHOW_REENGAGED

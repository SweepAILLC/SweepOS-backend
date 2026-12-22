"""Pipeline stages v2: engaged / no_show stages, legacy name mapping, booked-call rules."""
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from app.models.client import (
    LifecycleState,
    PRE_PAYMENT_LIFECYCLE_STATES,
    lifecyclestate_bind_value,
    parse_lifecycle_state_from_db,
)
from app.services.client_automation import (
    apply_funnel_lead_lifecycle,
    enter_lead_stage,
    resolve_lifecycle_state,
    revert_booked_without_sales_call,
    update_booked_to_no_show,
    update_expired_follow_ups,
)

A = "app.services.client_automation."


def _client(state, meta=None):
    return SimpleNamespace(
        id="c1",
        org_id="o1",
        email="lead@example.com",
        lifecycle_state=state,
        last_activity_at=datetime.utcnow() - timedelta(days=2),
        created_at=datetime.utcnow() - timedelta(days=30),
        updated_at=datetime.utcnow(),
        meta=meta or {},
    )


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("nurturing", LifecycleState.ENGAGED),
        ("QUALIFIED", LifecycleState.ENGAGED),
        ("warm_lead", LifecycleState.BOOKED),
        ("NO_SHOW", LifecycleState.NO_SHOW),
        ("engaged", LifecycleState.ENGAGED),
        (None, LifecycleState.ENGAGED),
        ("garbage", LifecycleState.ENGAGED),
    ],
)
def test_parse_maps_retired_names(raw, expected):
    assert parse_lifecycle_state_from_db(raw) == expected


def test_resolve_and_bind_accept_retired_names():
    assert resolve_lifecycle_state("qualified") == LifecycleState.ENGAGED
    assert lifecyclestate_bind_value("nurturing") == "ENGAGED"
    assert lifecyclestate_bind_value(LifecycleState.NO_SHOW) == "NO_SHOW"


def test_board_has_exactly_eight_stages():
    assert [s.value for s in LifecycleState] == [
        "cold_lead", "engaged", "booked", "no_show", "no_close", "active", "offboarding", "dead",
    ]
    assert LifecycleState.NO_SHOW in PRE_PAYMENT_LIFECYCLE_STATES
    assert LifecycleState.NO_CLOSE in PRE_PAYMENT_LIFECYCLE_STATES
    assert parse_lifecycle_state_from_db("NO_CLOSE") == LifecycleState.NO_CLOSE
    assert lifecyclestate_bind_value(LifecycleState.NO_CLOSE) == "NO_CLOSE"


def _booked_rules(fn, client, *, paid=False, upcoming=False, no_show=False, unclosed=False):
    with patch(A + "client_has_recorded_payment", return_value=paid), patch(
        A + "_has_upcoming_sales_call", return_value=upcoming
    ), patch(A + "_latest_past_sales_call_was_no_show", return_value=no_show), patch(
        A + "_has_unclosed_past_sales_call", return_value=unclosed
    ):
        return fn(MagicMock(), client)


def test_booked_no_show_moves_to_no_show_with_7_day_window():
    c = _client("booked")
    assert _booked_rules(update_booked_to_no_show, c, no_show=True) is True
    assert c.lifecycle_state == LifecycleState.NO_SHOW
    assert "follow_up_due_at" in c.meta


def test_booked_no_show_blocked_by_rebooked_call_or_payment():
    assert _booked_rules(update_booked_to_no_show, _client("booked"), no_show=True, upcoming=True) is False
    assert _booked_rules(update_booked_to_no_show, _client("booked"), no_show=True, paid=True) is False
    assert _booked_rules(update_booked_to_no_show, _client("engaged"), no_show=True) is False


def test_booked_call_over_without_outcome_stays_booked():
    # The call is past and unclosed but nobody has said how it went: the card waits in Booked.
    c = _client("booked")
    assert _booked_rules(revert_booked_without_sales_call, c, unclosed=True) is False
    assert _booked_rules(update_booked_to_no_show, c, unclosed=True) is False
    assert c.lifecycle_state == "booked"


def test_no_close_has_no_clock():
    c = _client("no_close", meta={"follow_up_due_at": "2000-01-01T00:00:00Z"})
    with patch(A + "client_has_recorded_payment", return_value=False), patch(
        A + "_has_upcoming_sales_call", return_value=False
    ):
        assert update_expired_follow_ups(MagicMock(), c) is False
    assert c.lifecycle_state == "no_close"
    enter_lead_stage(c, LifecycleState.NO_CLOSE)
    assert c.meta == {"follow_up_due_at": "2000-01-01T00:00:00Z"}  # no fresh 7-day window


def test_funnel_capture_reengages_cold_and_no_show():
    for state in ("cold_lead", "no_show"):
        c = _client(state)
        assert apply_funnel_lead_lifecycle(c) is True
        assert c.lifecycle_state == LifecycleState.ENGAGED
    assert apply_funnel_lead_lifecycle(_client("booked")) is False


def test_enter_lead_stage_only_restarts_clock_for_timed_stages():
    c = _client("booked")
    enter_lead_stage(c, LifecycleState.COLD_LEAD)
    assert "follow_up_due_at" not in c.meta
    enter_lead_stage(c, LifecycleState.ENGAGED)
    assert "follow_up_due_at" in c.meta

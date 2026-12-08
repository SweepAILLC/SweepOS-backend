"""Lead-stage 7-day clock: engaged → cold_lead, no_show → engaged (timer reset)."""
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from app.models.client import LifecycleState
from app.services.client_automation import (
    DEFAULT_FOLLOW_UP_DAYS,
    get_follow_up_due_at,
    is_follow_up_expired,
    sweep_expired_follow_ups_all_orgs,
    update_expired_follow_ups,
)


def _client(state, *, days_since_activity=8, meta=None):
    now = datetime.utcnow()
    return SimpleNamespace(
        id="client-1",
        org_id="org-1",
        email="lead@example.com",
        lifecycle_state=state,
        last_activity_at=now - timedelta(days=days_since_activity),
        created_at=now - timedelta(days=60),
        updated_at=now,
        meta=meta or {},
    )


def _run(client, *, paid=False, upcoming=False):
    with patch(
        "app.services.client_automation.client_has_recorded_payment", return_value=paid
    ), patch(
        "app.services.client_automation._has_upcoming_sales_call", return_value=upcoming
    ):
        return update_expired_follow_ups(None, client)


def test_window_is_one_week():
    assert DEFAULT_FOLLOW_UP_DAYS == 7


def test_engaged_after_7_days_moves_to_cold_lead():
    client = _client("engaged")
    assert _run(client) is True
    assert client.lifecycle_state == LifecycleState.COLD_LEAD


def test_engaged_under_7_days_stays():
    client = _client("engaged", days_since_activity=6)
    assert _run(client) is False
    assert client.lifecycle_state == "engaged"


def test_no_show_after_7_days_returns_to_engaged_with_fresh_window():
    client = _client("no_show")
    assert _run(client) is True
    assert client.lifecycle_state == LifecycleState.ENGAGED
    assert "follow_up_anchor_at" in client.meta
    due = get_follow_up_due_at(client)
    assert due is not None and due > datetime.utcnow() + timedelta(days=6)
    # Fresh window: a second run must not cascade straight to cold_lead.
    assert is_follow_up_expired(client) is False
    assert _run(client) is False
    assert client.lifecycle_state == LifecycleState.ENGAGED


def test_booked_is_not_decayed_by_the_clock():
    client = _client("booked", days_since_activity=30)
    assert _run(client) is False
    assert client.lifecycle_state == "booked"


def test_paid_or_upcoming_call_blocks_move():
    assert _run(_client("engaged"), paid=True) is False
    assert _run(_client("engaged"), upcoming=True) is False
    assert _run(_client("no_show"), upcoming=True) is False


def test_other_columns_untouched():
    for state in ("cold_lead", "active", "offboarding", "dead"):
        assert _run(_client(state)) is False


def test_sweep_skips_manually_protected_and_not_due_cards():
    due = _client("engaged")
    due_no_show = _client("no_show")
    not_due = _client("engaged", days_since_activity=3)
    locked = _client(
        "no_show",
        meta={"lifecycle_manual_at": datetime.utcnow().isoformat() + "Z"},
    )
    db = MagicMock()
    db.query.return_value.filter.return_value.all.return_value = [due, due_no_show, not_due, locked]
    with patch(
        "app.services.client_automation.client_has_recorded_payment", return_value=False
    ), patch(
        "app.services.client_automation._has_upcoming_sales_call", return_value=False
    ):
        assert sweep_expired_follow_ups_all_orgs(db) == 2
    assert due.lifecycle_state == LifecycleState.COLD_LEAD
    assert due_no_show.lifecycle_state == LifecycleState.ENGAGED
    assert not_due.lifecycle_state == "engaged"
    assert locked.lifecycle_state == "no_show"
    db.commit.assert_called_once()


def test_manual_lock_lasts_7_days():
    from app.services.client_automation import is_manual_lifecycle_protected

    six = _client("engaged", meta={"lifecycle_manual_at": (datetime.utcnow() - timedelta(days=6)).isoformat() + "Z"})
    eight = _client("engaged", meta={"lifecycle_manual_at": (datetime.utcnow() - timedelta(days=8)).isoformat() + "Z"})
    assert is_manual_lifecycle_protected(six) is True
    assert is_manual_lifecycle_protected(eight) is False

"""No close: a sales call that ends without a sale marks the card and moves the lead to No Close."""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

from app.models.client import LifecycleState
from app.services import no_close

NOW = datetime(2026, 12, 12, 18, 0, tzinfo=timezone.utc)


def _client(state=LifecycleState.BOOKED, meta=None):
    return SimpleNamespace(
        id=uuid.uuid4(), org_id=uuid.uuid4(), lifecycle_state=state, meta=meta, last_activity_at=None
    )


def _insight(call_type="sales_call", outcome="not_closed"):
    return {"deal_context": {"call_type": call_type, "outcome": outcome}}


def _run(client, insight, *, call_id="call-1", meeting_at=NOW, paid=False, upcoming=False):
    with patch("app.services.client_automation.client_has_recorded_payment", return_value=paid), patch(
        "app.services.client_automation._has_upcoming_sales_call", return_value=upcoming
    ), patch("app.services.client_automation.restart_follow_up_timer"):
        return no_close.mark_from_call_insight(None, client, insight, call_id=call_id, meeting_at=meeting_at)


def test_not_closed_sales_call_marks_and_moves_to_no_close():
    c = _client(LifecycleState.BOOKED)
    assert _run(c, _insight()) is True
    assert c.lifecycle_state == LifecycleState.NO_CLOSE
    assert c.meta["no_close"]["source"] == "call_insight" and c.meta["no_close"]["call_id"] == "call-1"
    assert not no_close.shows_no_close_tag(c)  # the column already says it
    c.lifecycle_state = LifecycleState.ENGAGED  # moved back by hand: the tag shows
    assert no_close.shows_no_close_tag(c)


def test_follow_up_sales_call_counts_too():
    c = _client(LifecycleState.NO_SHOW)
    assert _run(c, _insight(call_type="sales_follow_up")) is True
    assert c.lifecycle_state == LifecycleState.NO_CLOSE


def test_other_outcomes_and_call_types_do_nothing():
    for insight in (
        _insight(outcome="closed"),
        _insight(outcome="pending_decision"),
        _insight(call_type="coaching"),
        {"deal_context": None},
        None,
    ):
        c = _client(LifecycleState.BOOKED)
        assert _run(c, insight) is False
        assert c.lifecycle_state == LifecycleState.BOOKED and not c.meta


def test_closed_or_dead_clients_are_never_reopened():
    for state in (LifecycleState.ACTIVE, LifecycleState.OFFBOARDING, LifecycleState.DEAD):
        c = _client(state)
        assert _run(c, _insight()) is False
        assert c.lifecycle_state == state and not c.meta


def test_paid_lead_is_left_alone():
    c = _client(LifecycleState.BOOKED)
    assert _run(c, _insight(), paid=True) is False
    assert c.lifecycle_state == LifecycleState.BOOKED and not c.meta


def test_next_sales_call_booked_keeps_booked_but_tags():
    c = _client(LifecycleState.BOOKED)
    assert _run(c, _insight(), upcoming=True) is True
    assert c.lifecycle_state == LifecycleState.BOOKED
    assert no_close.shows_no_close_tag(c)


def test_same_call_or_older_call_does_not_mark_again():
    c = _client(LifecycleState.BOOKED)
    _run(c, _insight())
    c.lifecycle_state = LifecycleState.BOOKED  # rebooked by hand
    assert _run(c, _insight()) is False  # re-analysis of the same call
    assert _run(c, _insight(), call_id="old", meeting_at=NOW - timedelta(days=3)) is False
    assert c.lifecycle_state == LifecycleState.BOOKED
    assert _run(c, _insight(), call_id="new", meeting_at=NOW + timedelta(days=2)) is True
    assert c.lifecycle_state == LifecycleState.NO_CLOSE and c.meta["no_close"]["call_id"] == "new"


def test_engaged_lead_is_marked_but_not_moved_and_no_close_is_re_stamped():
    c = _client(LifecycleState.ENGAGED)
    assert _run(c, _insight()) is True
    assert c.lifecycle_state == LifecycleState.ENGAGED
    c = _client(LifecycleState.NO_CLOSE)
    assert _run(c, _insight(), call_id="later") is True
    assert c.lifecycle_state == LifecycleState.NO_CLOSE and c.meta["no_close"]["call_id"] == "later"


def test_tag_only_shows_while_still_a_lead_and_clears_on_close():
    c = _client(LifecycleState.ENGAGED)
    no_close.mark_from_close_survey(c, now=NOW)
    assert no_close.shows_no_close_tag(c) and c.meta["no_close"]["source"] == "close_survey"
    c.lifecycle_state = LifecycleState.ACTIVE
    assert not no_close.shows_no_close_tag(c)
    assert no_close.clear_no_close(c) is True and "no_close" not in c.meta
    assert no_close.clear_no_close(c) is False


def test_mark_keeps_other_meta():
    c = _client(LifecycleState.BOOKED, meta={"roi_state": {"x": 1}})
    _run(c, _insight())
    assert c.meta["roi_state"] == {"x": 1}

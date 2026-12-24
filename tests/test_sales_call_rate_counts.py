"""sales_call_rate_counts: the one show-up / close-rate formula every view uses
(Home, owner dashboard, Admin Health, calendar endpoints)."""
import uuid
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

from app.services.kpi_integration_sync import rate_pct, sales_call_rate_counts

T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)
T1 = datetime(2026, 12, 31, tzinfo=timezone.utc)


def _call(day, *, completed=True, no_show=False, cancelled=False, event_id=None, provider="calcom"):
    return SimpleNamespace(
        id=uuid.uuid4(),
        event_id=event_id,
        provider=provider,
        start_time=T0 + timedelta(days=day),
        completed=completed,
        no_show=no_show,
        cancelled=cancelled,
        is_sales_call=True,
    )


def test_show_up_is_taken_over_booked_and_close_is_closed_over_taken():
    calls = [_call(1), _call(2), _call(3, completed=False, no_show=True), _call(4, cancelled=True)]
    conv = {uuid.uuid4(): date(2026, 12, 5), uuid.uuid4(): date(2026, 11, 20)}  # second is outside
    c = sales_call_rate_counts(calls, conv, T0, T1)
    assert (c["sales_calls_booked"], c["sales_calls_taken"], c["closed_count"]) == (3, 2, 1)
    assert c["show_up_rate_pct"] == 66.7
    assert c["close_rate_pct"] == 50.0


def test_duplicate_rows_for_one_calendar_event_count_once():
    # The same booking synced twice (e.g. two sync runs) must not inflate either rate.
    calls = [_call(1, event_id="evt-1"), _call(1, event_id="evt-1"), _call(2, completed=False, no_show=True)]
    c = sales_call_rate_counts(calls, {}, T0, T1)
    assert (c["sales_calls_booked"], c["sales_calls_taken"]) == (2, 1)
    assert c["show_up_rate_pct"] == 50.0


def test_calls_after_now_are_not_booked_yet():
    now = T0 + timedelta(days=10)
    calls = [_call(1), _call(20, completed=False)]  # day 20 has not happened
    c = sales_call_rate_counts(calls, {}, T0, T1, now_utc=now)
    assert c["sales_calls_booked"] == 1 and c["show_up_rate_pct"] == 100.0


def test_no_calls_means_no_rate_not_zero():
    c = sales_call_rate_counts([], {uuid.uuid4(): date(2026, 12, 3)}, T0, T1)
    assert c["show_up_rate_pct"] is None and c["close_rate_pct"] is None
    # No call taken: the payment is a conversion but not a close on a call.
    assert c["conversions_count"] == 1 and c["closed_count"] == 0


def test_rate_pct_rounds_to_one_decimal():
    assert rate_pct(1, 6) == 16.7
    assert rate_pct(0, 0) is None


def test_platform_rate_sums_orgs_before_dividing(monkeypatch):
    """Admin Health: total taken / total booked across orgs, not an average of org rates."""
    from unittest.mock import MagicMock

    from app.api import admin
    import app.services.kpi_integration_sync as kis

    org_a, org_b = uuid.uuid4(), uuid.uuid4()

    def row(org, day, **kw):
        r = _call(day, **kw)
        r.org_id = org
        return r

    rows = [row(org_a, 1), row(org_a, 2), row(org_a, 3), row(org_a, 4),  # 4 booked, 4 taken
            row(org_b, 1, completed=False, no_show=True)]                 # 1 booked, 0 taken
    db = MagicMock()
    db.query.return_value.filter.return_value.all.return_value = rows
    conv = {org_a: {uuid.uuid4(): date(2026, 12, 2)}, org_b: {uuid.uuid4(): date(2026, 12, 2)}}
    monkeypatch.setattr(kis, "org_conversion_dates", lambda _db, oid: conv[oid])

    now = T1
    (c,) = admin._platform_sales_call_rates(db, [(T0, T1)], now)
    # org_b took no calls, so its close has nothing behind it and is left out of the
    # platform numerator (else imported payment history could push the rate past 100%).
    assert (c["sales_calls_booked"], c["sales_calls_taken"], c["closed_count"]) == (5, 4, 1)
    assert c["show_up_rate_pct"] == 80.0  # 4/5, not the mean of 100% and 0%
    assert c["close_rate_pct"] == 25.0


def test_platform_close_rate_cannot_exceed_100_from_closes_without_calls(monkeypatch):
    from app.api import admin
    import app.services.kpi_integration_sync as kis

    org_a, org_b = uuid.uuid4(), uuid.uuid4()

    def row(org, day, **kw):
        r = _call(day, **kw)
        r.org_id = org
        return r

    rows = [row(org_a, 1), row(org_b, 40)]  # org_b's only call is after this window
    db = MagicMock()
    db.query.return_value.filter.return_value.all.return_value = rows
    # org_b has 30 first payments in the window (synced Stripe history) but no calls in it.
    conv = {
        org_a: {uuid.uuid4(): date(2026, 12, 2)},
        org_b: {uuid.uuid4(): date(2026, 12, 3) for _ in range(30)},
    }
    monkeypatch.setattr(kis, "org_conversion_dates", lambda _db, oid: conv[oid])

    (c,) = admin._platform_sales_call_rates(db, [(T0, T1)], T1 + timedelta(days=60))
    assert (c["sales_calls_taken"], c["closed_count"]) == (1, 1)
    assert c["close_rate_pct"] == 100.0


def test_close_rate_is_capped_at_calls_taken():
    """More first payments than calls taken in the window never reads above 100%."""
    from types import SimpleNamespace
    from app.services.kpi_integration_sync import sales_call_rate_counts

    ws = datetime(2026, 3, 1, tzinfo=timezone.utc)
    we = datetime(2026, 4, 1, tzinfo=timezone.utc)
    call = SimpleNamespace(
        id=uuid.uuid4(), event_id="e1", provider="calcom", is_sales_call=True, cancelled=False,
        completed=True, no_show=False, start_time=datetime(2026, 3, 5, tzinfo=timezone.utc),
    )
    conv = {uuid.uuid4(): date(2026, 3, d) for d in range(2, 32)}  # 30 first payments
    c = sales_call_rate_counts([call], conv, ws, we)
    assert c["sales_calls_taken"] == 1
    assert c["conversions_count"] == 30
    assert c["closed_count"] == 1
    assert c["close_rate_pct"] == 100.0

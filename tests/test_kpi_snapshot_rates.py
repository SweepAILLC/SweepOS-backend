"""KPI snapshot rate cards are the window's ratio of totals, not a mean of daily rates."""
from datetime import date

from app.services.kpi_compute import build_kpi_snapshot
from app.services.kpi_org_totals import OrgDay


def _row(day, **kw):
    r = OrgDay("o", day)
    r.has_org_row = True
    for k, v in kw.items():
        setattr(r, k, v)
    return r


def _card(snap, key):
    return next(c for c in snap.cards if c.key == key)


def test_rate_cards_use_ratio_of_totals():
    rows = [
        # Busy day: 100 sent, 20 replies, 2 booked, 2 taken, 1 close.
        _row(date(2026, 9, 1), outreach_sent=100, respondents=20, calls_booked=2, calls_taken=2, closes=1),
        # Quiet day: 1 reply, 1 booked. A mean of daily rates would call this 100% booking.
        _row(date(2026, 9, 2), outreach_sent=0, respondents=1, calls_booked=1, calls_taken=0, closes=0),
    ]
    snap = build_kpi_snapshot(rows, range_start=date(2026, 9, 1), range_end=date(2026, 9, 2))

    booking = _card(snap, "convo_to_booking_pct")
    assert booking.value == 14.3  # 3 / 21, not (10 + 100) / 2 = 55
    assert booking.aggregation == "ratio"
    assert booking.breakdown is None  # breakdown stays the Total Leads parts list
    assert booking.parts == {"numerator": 3, "denominator": 21}

    reply = _card(snap, "outreach_reply_pct")
    assert reply.value == 21.0  # 21 replies / 100 sent
    assert reply.parts == {"numerator": 21, "denominator": 100}

    assert _card(snap, "show_up_pct").value == 66.7
    assert _card(snap, "closing_rate_pct").value == 50.0


def test_rate_card_empty_without_denominator():
    rows = [_row(date(2026, 9, 1), respondents=4, calls_booked=1)]  # no outreach logged
    snap = build_kpi_snapshot(rows, range_start=date(2026, 9, 1), range_end=date(2026, 9, 1))
    reply = _card(snap, "outreach_reply_pct")
    assert reply.value is None
    assert reply.parts is None
    assert reply.tier is None
    assert _card(snap, "convo_to_booking_pct").value == 25.0


def test_rate_cards_sum_rows_sharing_a_date():
    # Orgs with per-rep entries have several rows for one date; totals still add up.
    rows = [
        _row(date(2026, 9, 1), respondents=10, calls_booked=1),
        _row(date(2026, 9, 1), respondents=10, calls_booked=3),
    ]
    snap = build_kpi_snapshot(rows, range_start=date(2026, 9, 1), range_end=date(2026, 9, 1))
    assert _card(snap, "convo_to_booking_pct").value == 20.0


def test_close_and_show_up_cards_cap_at_100():
    # More closes than calls taken (payments with no call behind them) and more calls
    # taken than booked (a manual entry) never read above 100%.
    rows = [_row(date(2026, 9, 1), calls_booked=2, calls_taken=3, closes=30)]
    snap = build_kpi_snapshot(rows, range_start=date(2026, 9, 1), range_end=date(2026, 9, 1))
    close = _card(snap, "closing_rate_pct")
    assert close.value == 100.0
    assert close.parts == {"numerator": 3, "denominator": 3}
    assert _card(snap, "show_up_pct").value == 100.0


def test_snapshot_card_and_current_month_agree_when_closes_exceed_calls():
    from app.schemas.kpi import capped_pct

    rows = [_row(date(2026, 9, 1), calls_booked=3, calls_taken=3, closes=5)]
    snap = build_kpi_snapshot(rows, range_start=date(2026, 9, 1), range_end=date(2026, 9, 1))
    assert _card(snap, "closing_rate_pct").value == 100.0
    assert capped_pct(5, 3) == 100.0
    assert capped_pct(1, 3) == 33.33
    assert capped_pct(1, 0) is None
    assert snap.current_month is not None
    assert snap.current_month.closing_rate_pct == 100.0
    assert snap.current_month.show_up_pct == 100.0

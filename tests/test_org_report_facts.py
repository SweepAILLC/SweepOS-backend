"""Weekly org report facts: windows, horizon gates and accuracy of each section."""
import uuid
from datetime import date

from app.services import org_report_facts as F


def _card(key, value, kind="int", aggregation="sum", tier=None, label=None):
    return {"key": key, "label": label or key, "value": value, "kind": kind, "aggregation": aggregation, "tier": tier}


def _snap(days, cards, flags=None):
    return {"days_with_data": days, "cards": cards, "flags": flags or []}


def _fn(cur, base):
    calls = []

    def fn(db, org_id, *, start, end, include_flags, include_series):
        calls.append((start, end, include_flags))
        return cur if include_flags else base

    fn.calls = calls
    return fn


PERIOD = F.period_ending_yesterday(date(2026, 12, 10))
ORG = uuid.uuid4()


def test_period_ends_yesterday_and_baseline_is_prior_four_weeks():
    assert (PERIOD.start, PERIOD.end) == (date(2026, 12, 3), date(2026, 12, 9))
    assert (PERIOD.baseline_start, PERIOD.baseline_end) == (date(2026, 11, 5), date(2026, 12, 2))


def test_period_across_month_and_year_boundary():
    p = F.period_ending_yesterday(date(2027, 1, 2))
    assert (p.start, p.end) == (date(2026, 12, 26), date(2027, 1, 1))
    assert F.fmt_range(p.start, p.end) == "Dec 26 to Jan 1"


def test_kpi_section_queries_both_windows():
    fn = _fn(_snap(7, [_card("closes", 2)]), _snap(20, [_card("closes", 4)]))
    F.kpi_section(None, ORG, PERIOD, snapshot_fn=fn)
    assert fn.calls == [("2026-12-03", "2026-12-09", True), ("2026-11-05", "2026-12-02", False)]


def test_kpi_sum_cards_compare_per_week_with_pct_only_on_real_bases():
    cur = _snap(7, [_card("total_leads", 28, label="Total Leads"), _card("cash_collected", 1383, "currency", label="Cash")])
    base = _snap(28, [_card("total_leads", 18), _card("cash_collected", 300, "currency")])
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(cur, base))
    assert s.status == F.OK
    leads, cash = s.facts[0], s.facts[1]
    assert leads.data["baseline"] == 4.5 and "per week" in leads.text and "(+522%)" in leads.text
    # $75/week is below the $100 base: both numbers shown, no runaway percentage.
    assert cash.data["baseline"] == 75 and cash.data["delta_pct"] is None and "%" not in cash.text


def test_rates_use_window_totals_and_points():
    cur = _snap(7, [
        _card("calls_booked", 4), _card("calls_taken", 2), _card("closes", 1),
        _card("closing_rate_pct", 0.0, "pct", "avg", tier="weak", label="Close %"),
        _card("show_up_pct", 80.0, "pct", "avg", label="Show-up %"),
        _card("convo_to_booking_pct", 0.0, "pct", "avg", label="Convo→Book"),
    ])
    base = _snap(28, [
        _card("calls_booked", 8), _card("calls_taken", 8), _card("closes", 2),
        _card("closing_rate_pct", 10.0, "pct", "avg"), _card("show_up_pct", 90.0, "pct", "avg"),
        _card("convo_to_booking_pct", 13.3, "pct", "avg"),
    ])
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(cur, base))
    by = {f.data["key"]: f for f in s.facts}
    close = by["closing_rate_pct"]
    assert close.data["value"] == 50.0 and close.data["tier"] is None  # 1 close / 2 calls, not the 0% daily mean
    assert close.data["baseline"] == 25.0 and "(+25.0 pts)" in close.text
    assert by["show_up_pct"].data["value"] == 50.0
    convo = by["convo_to_booking_pct"]
    assert convo.data["daily_average"] and "average of daily rates" in convo.text and "(-13.3 pts)" in convo.text


def test_rate_with_no_calls_is_dropped_not_zero():
    cur = _snap(7, [_card("calls_booked", 0), _card("calls_taken", 0), _card("closes", 0),
                    _card("closing_rate_pct", 0.0, "pct", "avg"), _card("show_up_pct", 0.0, "pct", "avg")])
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(cur, _snap(0, [])))
    keys = {f.data["key"] for f in s.facts}
    assert "closing_rate_pct" not in keys and "show_up_pct" not in keys


def test_no_baseline_means_no_comparison_and_a_note():
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(_snap(6, [_card("closes", 2)]), _snap(3, [_card("closes", 1)])))
    assert s.status == F.OK
    assert "vs" not in s.facts[0].text and s.facts[0].data["baseline"] is None
    assert "No comparison yet" in s.horizon.note and s.extra["baseline_window"] is None


def test_few_days_is_partial_and_explains():
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(_snap(3, [_card("closes", 2)]), _snap(28, [])))
    assert s.status == F.PARTIAL
    assert "3 of 7 days" in s.horizon.note and s.horizon.days_with_data == 3


def test_no_entries_is_insufficient_with_reason():
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(_snap(0, [_card("closes", None)]), _snap(0, [])))
    assert s.status == F.INSUFFICIENT and "No KPI entries for Dec 3 to Dec 9" in s.reason


def test_snapshot_error_or_exception_degrades_to_insufficient():
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn({"error": "bad"}, {}))
    assert s.status == F.INSUFFICIENT

    def boom(*a, **k):
        raise RuntimeError("db down")

    class _Db:
        rolled = False

        def rollback(self):
            _Db.rolled = True

    s = F.kpi_section(_Db(), ORG, PERIOD, snapshot_fn=boom)
    assert s.status == F.INSUFFICIENT and _Db.rolled


def test_flags_sorted_by_severity_and_capped():
    flags = [{"severity": "info", "message": f"info {i}"} for i in range(4)]
    flags += [{"severity": "critical", "message": "crit", "window_start": "2026-12-01", "window_end": "2026-12-09"}]
    flags += [{"severity": "watch", "message": ""}]  # empty message dropped
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(_snap(7, [_card("closes", 1)], flags), _snap(0, [])))
    flag_facts = [f for f in s.facts if f.kind == "kpi_flag"]
    assert len(flag_facts) == F.KPI_MAX_FLAGS  # the empty flag is dropped before the cap, not counted in it
    assert flag_facts[0].data["severity"] == "critical" and "2026-12-01 to 2026-12-09" in flag_facts[0].text


def test_fact_ids_are_unique_and_prefixed():
    cards = [_card(f"k{i}", i + 1) for i in range(5)]
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(_snap(7, cards, [{"severity": "watch", "message": "m"}]), _snap(0, [])))
    assert [f.id for f in s.facts] == [f"K{i}" for i in range(1, 7)]

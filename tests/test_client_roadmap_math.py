"""Pure-maths tests for app/services/client_roadmap.py (no DB)."""
from datetime import date

from app.services import client_roadmap as rm


def test_add_months_clamps_month_end():
    assert rm.add_months(date(2026, 1, 31), 1) == date(2026, 2, 28)
    assert rm.add_months(date(2026, 11, 15), 3) == date(2027, 2, 15)


def test_roadmap_end_keeps_program_length():
    assert rm.roadmap_end(date(2026, 4, 14), 6) == date(2026, 10, 13)


def test_months_follow_the_calendar_with_lead_in_and_tail():
    start, end = date(2026, 4, 14), date(2026, 10, 13)
    buckets = rm.month_buckets(start, end)
    assert buckets[0] == (date(2026, 4, 14), date(2026, 4, 30))
    assert buckets[1] == (date(2026, 5, 1), date(2026, 5, 31))
    assert buckets[-1] == (date(2026, 10, 1), date(2026, 10, 13))
    assert len(buckets) == 7 == rm.months_covering(start, end)
    assert rm.month_bounds(start, 2, end) == (date(2026, 5, 1), date(2026, 5, 31))
    assert [rm.month_kind(start, end, i) for i in range(1, 8)] == (
        [rm.MONTH_LEAD_IN] + [rm.MONTH_FULL] * 5 + [rm.MONTH_TAIL]
    )
    assert rm.month_index_for(start, 7, date(2026, 4, 30), end) == 1
    assert rm.month_index_for(start, 7, date(2026, 5, 1), end) == 2
    assert rm.month_index_for(start, 7, date(2026, 10, 14), end) is None


def test_program_starting_on_the_first_has_only_full_months():
    start, end = date(2026, 3, 1), date(2026, 8, 31)
    assert rm.month_buckets(start, end) == [
        (date(2026, m, 1), rm.month_end(date(2026, m, 1))) for m in range(3, 9)
    ]
    assert {rm.month_kind(start, end, i) for i in range(1, 7)} == {rm.MONTH_FULL}
    assert all(rm.month_goal_share(start, end, i) == 1.0 for i in range(1, 7))


def test_tail_without_a_monday_folds_into_the_month_before():
    # Oct 1 2026 is a Thursday: Oct 1-3 holds no Monday.
    start, end = date(2026, 4, 14), date(2026, 10, 3)
    buckets = rm.month_buckets(start, end)
    assert buckets[-1] == (date(2026, 9, 1), date(2026, 10, 3))
    assert len(buckets) == 6
    # The month that took the days in is still a full month, not a tail.
    assert rm.month_kind(start, end, 6) == rm.MONTH_FULL


def test_partial_months_carry_their_share_of_the_goal():
    start, end = date(2026, 4, 14), date(2026, 10, 13)
    assert rm.month_goal_share(start, end, 1) == 17 / 30
    assert rm.month_goal_share(start, end, 2) == 1.0
    assert rm.month_goal_share(start, end, 7) == 13 / 31
    # One short program month carries the whole goal.
    assert rm.month_goal_share(date(2026, 4, 14), date(2026, 4, 30), 1) == 1.0


def test_build_weeks_are_mondays_and_cover_program():
    start, end = date(2026, 4, 14), date(2026, 10, 13)  # a Tuesday
    weeks = rm.build_weeks(start, 7, end)
    assert weeks[0]["week_start"] == date(2026, 4, 13)
    assert weeks[0]["month_index"] == 1
    assert all(w["week_start"].weekday() == 0 for w in weeks)
    assert weeks[-1]["week_start"] <= end <= weeks[-1]["week_end"]
    assert {w["month_index"] for w in weeks} == set(range(1, 8))
    for w in weeks:
        same = [x for x in weeks if x["month_index"] == w["month_index"]]
        assert w["weeks_in_month"] == len(same)
        first, last = rm.month_bounds(start, w["month_index"], end)
        assert first <= max(w["week_start"], start) <= last
    # A full month holds 4 or 5 Mondays.
    assert all(4 <= w["weeks_in_month"] <= 5 for w in weeks if 2 <= w["month_index"] <= 6)


def test_flat_month_goals_put_the_goal_on_every_month():
    assert rm.flat_month_goals(3_000_000, 6) == [3_000_000] * 6
    assert rm.flat_month_goals(0, 3) == [0, 0, 0]
    assert rm.flat_month_goals(-5, 2) == [0, 0]
    assert rm.flat_month_goals(100, 0) == [100]


def test_effective_rates_month_overrides_roadmap():
    r = rm.effective_rates({"closePct": 15, "showPct": 70, "bogus": 9}, {"closePct": 30, "showPct": 0})
    assert r == {"closePct": 30.0, "showPct": 70.0}


def test_effective_rates_maps_legacy_funnel_keys():
    r = rm.effective_rates({"bookCallPct": 20, "qualifiedBookingsPct": 80}, None)
    assert r == {"leadToBookPct": 20.0, "qualifiedPct": 80.0}
    # A generic key beats a legacy alias in the same source.
    assert rm.effective_rates({"convoToBookPct": 10, "leadToBookPct": 30}, None) == {"leadToBookPct": 30.0}


def test_weekly_targets_reverse_chain():
    # $10k month over 4 weeks = $2.5k/week; AOV $2.5k -> 1 close/week.
    t = rm.weekly_targets(
        month_goal_cents=1_000_000,
        weeks_in_month=4,
        aov_cents=250_000,
        rates={"closePct": 25, "qualifiedPct": 50, "showPct": 50, "leadToBookPct": 10},
    )
    assert t["revenue_cents"] == 250_000
    assert t["closes"] == 1.0
    assert t["qualified"] == 4.0
    assert t["calls_taken"] == 8.0
    assert t["calls_booked"] == 16.0
    assert t["leads"] == 160.0
    assert t["per_day_booked"] == round(16 / 7, 1)
    assert t["per_day_leads"] == round(160 / 7, 1)


def test_weekly_targets_qualified_defaults_to_all_calls_and_overrides_apply():
    t = rm.weekly_targets(
        month_goal_cents=1_000_000,
        weeks_in_month=4,
        aov_cents=250_000,
        rates={"closePct": 25, "showPct": 50, "leadToBookPct": 20},
        overrides={"calls_booked": 10, "nonsense": 5, "closes": -1},
    )
    assert t["qualified"] == 4.0 and t["calls_taken"] == 4.0
    assert t["leads"] == 40.0  # from the modelled 8 booked, not the override
    assert t["calls_booked"] == 10
    assert t["closes"] == 1.0  # negative override ignored
    assert "nonsense" not in t


def test_weekly_targets_missing_rates_degrade_to_none():
    t = rm.weekly_targets(month_goal_cents=1_000_000, weeks_in_month=4, aov_cents=0, rates={})
    assert t["revenue_cents"] == 250_000
    assert t["closes"] is None and t["calls_booked"] is None and t["leads"] is None and t["per_day_booked"] is None


def test_required_monthly_inputs():
    r = rm.required_monthly_inputs(
        target_cents=10_000_000,
        aov_cents=400_000,
        rates={"closePct": 25, "showPct": 100, "leadToBookPct": 50},
    )
    assert r["new_clients"] == 25.0
    assert r["qualified"] == 100.0
    assert r["calls_booked"] == 100.0
    assert r["leads"] == 200.0


def test_planned_to_date_prorates():
    start = date(2026, 1, 1)
    goals = [3_100_000, 2_800_000]
    assert rm.planned_to_date(start, goals, date(2025, 12, 31)) == 0
    assert round(rm.planned_to_date(start, goals, date(2026, 1, 31))) == 3_100_000
    assert round(rm.planned_to_date(start, goals, date(2026, 2, 14))) == 3_100_000 + 1_400_000


def _pace(cash, as_of, booked=(0, 0)):
    return rm.compute_pacing(
        start=date(2026, 1, 1),
        duration_months=6,
        month_goals=[3_100_000] * 6,
        target_cents=3_100_000,
        as_of=as_of,
        cash_by_day=cash,
        booked_actual_to_date=booked[0],
        booked_planned_to_date=booked[1],
    )


def test_pacing_bands_on_cash():
    as_of = date(2026, 1, 31)  # planned = $31k
    assert _pace({date(2026, 1, 20): 3_100_000}, as_of)["status"] == rm.PACE_ON_TRACK
    assert _pace({date(2026, 1, 20): 3_500_000}, as_of)["status"] == rm.PACE_AHEAD
    p = _pace({date(2026, 1, 20): 2_000_000}, as_of)
    assert p["status"] == rm.PACE_BEHIND
    assert p["basis"] == "cash_collected"
    assert p["gap_to_target_cents"] == 1_100_000


def test_pacing_early_uses_booked_calls():
    p = _pace({}, date(2026, 1, 5), booked=(4, 4))
    assert p["basis"] == "booked_calls"
    assert p["status"] == rm.PACE_ON_TRACK


def test_pacing_not_started_and_ignores_cash_before_start():
    assert _pace({}, date(2025, 12, 1))["status"] == rm.PACE_NOT_STARTED
    p = _pace({date(2025, 12, 31): 9_999_999}, date(2026, 1, 31))
    assert p["actual_to_date_cents"] == 0


def test_merge_cash_sources_falls_back_per_week():
    kpi = {date(2026, 1, 5): 100_000}  # week of Jan 5 has KPI cash
    proc = {date(2026, 1, 6): 500_000, date(2026, 1, 13): 200_000}
    merged = rm.merge_cash_sources(kpi, proc)
    assert merged == {date(2026, 1, 5): 100_000, date(2026, 1, 13): 200_000}


def test_template_shape_and_sop_links():
    from app.services.resource_documents import BUILTIN_DOCS
    from app.services.roadmap_templates import REVIEW_WEEK, SWEEP_SCALING_FLOW, TEMPLATES, template_month

    tpl = TEMPLATES[SWEEP_SCALING_FLOW]
    assert len(tpl["months"]) == 6
    builtin = {d["resource_id"] for d in BUILTIN_DOCS}
    for m in tpl["months"]:
        assert m["phase_name"] and m["focus"] and m["intangible_goals"]
        assert len(m["weeks"]) == 4
        for w in m["weeks"] + [REVIEW_WEEK]:
            assert w["focus"] and w["pro_tip"] and w["tasks"]
            for t in w["tasks"]:
                assert 0 <= t["due"] <= 6
                assert t["sop"] is None or t["sop"] in builtin
    # longer programs repeat the last month; shorter ones truncate
    assert template_month(tpl, 9) is tpl["months"][-1]
    assert template_month(tpl, 1) is tpl["months"][0]


def test_replan_keeps_past_months_and_sets_the_rest_to_the_goal():
    start = date(2026, 1, 1)
    end = rm.roadmap_end(start, 6)
    old = [100, 200, 300, 400, 500, 600]
    # Mid month 3: months 1-2 keep their goals, 3-6 take the new goal.
    out = rm.replan_month_goals(
        start=start, end=end, months=6, today=date(2026, 3, 10),
        current_goals=old, target_cents=2_000_000,
    )
    assert out == [100, 200, 2_000_000, 2_000_000, 2_000_000, 2_000_000]
    # Last day of month 2 still counts as month 2 (not over yet).
    out = rm.replan_month_goals(
        start=start, end=end, months=6, today=date(2026, 2, 28),
        current_goals=old, target_cents=7,
    )
    assert out == [100, 7, 7, 7, 7, 7]


def test_replan_raising_the_goal_each_month_records_the_growth():
    start = date(2026, 1, 1)
    end = rm.roadmap_end(start, 4)
    goals = [0, 0, 0, 0]
    for today, goal in ((date(2025, 12, 20), 1_000_000), (date(2026, 2, 3), 1_500_000), (date(2026, 3, 9), 2_000_000)):
        goals = rm.replan_month_goals(start=start, end=end, months=4, today=today, current_goals=goals, target_cents=goal)
    assert goals == [1_000_000, 1_500_000, 2_000_000, 2_000_000]


def test_replan_before_start_sets_everything_after_end_changes_nothing():
    start = date(2026, 1, 1)
    end = rm.roadmap_end(start, 3)
    before = rm.replan_month_goals(
        start=start, end=end, months=3, today=date(2025, 12, 1),
        current_goals=[0, 0, 0], target_cents=3_000_000,
    )
    assert before == [3_000_000] * 3
    after = rm.replan_month_goals(
        start=start, end=end, months=3, today=date(2026, 6, 1),
        current_goals=[1, 2, 3], target_cents=3_000_000,
    )
    assert after == [1, 2, 3]
    # A short (partial) last month that hasn't ended yet still takes the goal.
    short_end = date(2026, 3, 15)
    out = rm.replan_month_goals(
        start=start, end=short_end, months=3, today=date(2026, 3, 15),
        current_goals=[1, 2, 3], target_cents=9,
    )
    assert out == [1, 2, 9]


def test_content_targets_follow_new_clients():
    c = rm.content_targets(10, {"organicPct": 50, "postsPerClient": 6, "viewsPerClient": 4000, "storiesPerClient": 12})
    assert c == {"organic_clients": 5.0, "posts": 30.0, "stories": 60.0, "views": 20000}
    assert rm.content_targets(None, rm.STARTER_CONTENT_RATES)["posts"] is None
    # No rate for a kind of content: no expected number for it.
    assert rm.content_targets(10, rm.STARTER_CONTENT_RATES) == {
        "organic_clients": 10.0, "posts": None, "stories": None, "views": None
    }
    # Content keys pass through effective_rates and month overrides win.
    r = rm.effective_rates({"postsPerClient": 6, "closePct": 20}, {"postsPerClient": 9})
    assert r == {"postsPerClient": 9.0, "closePct": 20.0}


def test_content_rate_validation():
    from app.schemas.client_roadmap import _clean_rates

    assert _clean_rates({"viewsPerClient": 5000, "organicPct": 60}) == {"viewsPerClient": 5000.0, "organicPct": 60.0}
    import pytest

    with pytest.raises(ValueError):
        _clean_rates({"organicPct": 150})
    with pytest.raises(ValueError):
        _clean_rates({"postsPerClient": 0})


def test_template_links_real_sops_and_uses_every_one():
    from app.services import roadmap_templates as t
    from app.services.resource_documents import BUILTIN_DOCS

    sops = {d["resource_id"] for d in BUILTIN_DOCS if d.get("category") == "SOP"}
    tasks = [x for m in t._MONTHS for w in m["weeks"] for x in w["tasks"]] + t.REVIEW_WEEK["tasks"]
    linked = {x["sop"] for x in tasks if x["sop"]}
    assert linked <= sops, f"unknown SOP slugs: {linked - sops}"
    assert linked == sops, f"SOPs missing from the timeline: {sops - linked}"
    assert sum(1 for x in tasks if x["sop"]) / len(tasks) > 0.9


def test_scale_comes_before_sales_and_team():
    from app.services import roadmap_templates as t

    assert [m["phase_name"] for m in t._MONTHS] == ["Foundation", "Demand", "Conversion", "Scale", "Sales & Team", "Optimise"]

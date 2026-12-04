"""Client roadmap maths: monthly ramp, week bucketing, weekly targets, pacing.

Weekly targets reuse the funnel snapshot maths (``calculate_organic_dm``) so the
roadmap, the Funnel Simulator and the MCP snapshot tools agree on the numbers.
Everything here except the ``load_*`` functions is pure and unit-tested.
"""
from __future__ import annotations

import calendar
from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.mcp.growth_tools import calculate_organic_dm
from app.models.client_roadmap import FUNNEL_MODE_PAID

# Pacing bands: actual ÷ planned to date.
AHEAD_AT = 1.10
ON_TRACK_AT = 0.90
# Before this many days, revenue lags by nature; pace on booked calls instead.
LEADING_INDICATOR_DAYS = 14

PACE_AHEAD = "ahead"
PACE_ON_TRACK = "on_track"
PACE_BEHIND = "behind"
PACE_NOT_STARTED = "not_started"

# Rate keys stored in roadmap.rates / month.rate_overrides (percent values).
RATE_KEYS = (
    "closePct",
    "showPct",
    "qualifiedBookingsPct",
    "pitchToBookPct",
    "convoToBookPct",
    "bookCallPct",
)

# Target keys a coach may override per week.
TARGET_KEYS = (
    "revenue_cents",
    "closes",
    "calls_taken",
    "calls_booked",
    "qualified_opportunities",
    "conversations",
    "leads",
)

STRIPE_OK = ("succeeded",)
WHOP_OK = ("paid", "succeeded", "completed", "successful")


# ---------------------------------------------------------------------------
# Calendar helpers
# ---------------------------------------------------------------------------
def add_months(d: date, months: int) -> date:
    m = d.month - 1 + months
    y = d.year + m // 12
    m = m % 12 + 1
    return date(y, m, min(d.day, calendar.monthrange(y, m)[1]))


def monday_of(d: date) -> date:
    return d - timedelta(days=d.weekday())


def month_bounds(start: date, month_index: int) -> Tuple[date, date]:
    """Inclusive [first, last] day of roadmap month ``month_index`` (1-based)."""
    first = add_months(start, month_index - 1)
    last = add_months(start, month_index) - timedelta(days=1)
    return first, last


def roadmap_end(start: date, duration_months: int) -> date:
    return add_months(start, duration_months) - timedelta(days=1)


def month_index_for(start: date, duration_months: int, d: date) -> Optional[int]:
    if d < start:
        return None
    for i in range(1, duration_months + 1):
        first, last = month_bounds(start, i)
        if first <= d <= last:
            return i
    return None


def build_weeks(start: date, duration_months: int) -> List[Dict[str, Any]]:
    """Monday-start weeks covering the roadmap. A week belongs to the month its
    Monday falls in; the first week (Monday before ``start``) belongs to month 1."""
    end = roadmap_end(start, duration_months)
    weeks: List[Dict[str, Any]] = []
    cursor = monday_of(start)
    per_month: Dict[int, int] = defaultdict(int)
    while cursor <= end:
        anchor = max(cursor, start)
        idx = month_index_for(start, duration_months, anchor) or 1
        per_month[idx] += 1
        weeks.append(
            {
                "week_start": cursor,
                "week_end": cursor + timedelta(days=6),
                "month_index": idx,
                "week_in_month": per_month[idx],
            }
        )
        cursor += timedelta(days=7)
    for w in weeks:
        w["weeks_in_month"] = per_month[w["month_index"]]
    return weeks


# ---------------------------------------------------------------------------
# Goals and targets
# ---------------------------------------------------------------------------
def ramp_month_goals(baseline_cents: int, target_cents: int, months: int) -> List[int]:
    """Monthly revenue goals from baseline to target; the last month hits target.

    Geometric when there is a baseline (steady % growth, like the growth
    planner's ``growthPct``), linear from zero otherwise.
    """
    months = max(1, int(months))
    target = max(0, int(target_cents))
    base = max(0, int(baseline_cents))
    if target <= 0:
        return [0] * months
    if base <= 0 or base >= target:
        return [int(round(target * i / months)) for i in range(1, months + 1)]
    ratio = target / base
    return [int(round(base * ratio ** (i / months))) for i in range(1, months + 1)]


def effective_rates(roadmap_rates: Optional[dict], month_overrides: Optional[dict]) -> Dict[str, float]:
    out: Dict[str, float] = {}
    for src in (roadmap_rates or {}, month_overrides or {}):
        for k in RATE_KEYS:
            v = src.get(k)
            if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
                out[k] = float(v)
    return out


def _r1(x: Optional[float]) -> Optional[float]:
    return None if x is None else round(x, 1)


def weekly_targets(
    *,
    month_goal_cents: int,
    weeks_in_month: int,
    aov_cents: int,
    rates: Dict[str, float],
    funnel_mode: str,
    overrides: Optional[dict] = None,
) -> Dict[str, Optional[float]]:
    """Reverse-engineer one week's funnel from its share of the month goal."""
    weeks_in_month = max(1, int(weeks_in_month))
    revenue_cents = int(round(month_goal_cents / weeks_in_month))
    snap = calculate_organic_dm(
        {
            "daysInMonth": 7,
            "aov": aov_cents / 100 if aov_cents else None,
            "goalMode": "cash",
            "cashCollectedGoal": revenue_cents / 100,
            "closePct": rates.get("closePct"),
            "showPct": rates.get("showPct"),
            "qualifiedBookingsPct": rates.get("qualifiedBookingsPct", 100),
            "pitchToBookPct": rates.get("pitchToBookPct"),
            "convoToBookPct": rates.get("convoToBookPct"),
        }
    )
    booked = snap["callsBooked"]
    out: Dict[str, Optional[float]] = {
        "revenue_cents": revenue_cents,
        "closes": snap["closesNeeded"],
        "calls_taken": snap["callsTaken"],
        "calls_booked": booked,
        # "Qualified opportunities" = calls pitched (organic) or leads (paid).
        "qualified_opportunities": snap["callsPitched"],
        "conversations": snap["convos"],
        "leads": None,
    }
    if funnel_mode == FUNNEL_MODE_PAID:
        book = rates.get("bookCallPct")
        leads = booked / (book / 100) if booked is not None and book else None
        out["leads"] = _r1(leads)
        out["qualified_opportunities"] = out["leads"]
        out["conversations"] = None
    for k, v in (overrides or {}).items():
        if k in TARGET_KEYS and isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0:
            out[k] = v
    days = 7
    out["per_day_booked"] = _r1(out["calls_booked"] / days) if out["calls_booked"] is not None else None
    out["per_day_opportunities"] = (
        _r1(out["qualified_opportunities"] / days) if out["qualified_opportunities"] is not None else None
    )
    return out


def required_monthly_inputs(
    *, target_cents: int, aov_cents: int, rates: Dict[str, float], funnel_mode: str
) -> Dict[str, Optional[float]]:
    """Header strip: what the final month's goal needs per month."""
    w = weekly_targets(
        month_goal_cents=target_cents,
        weeks_in_month=1,
        aov_cents=aov_cents,
        rates=rates,
        funnel_mode=funnel_mode,
    )
    return {
        "new_clients": w["closes"],
        "qualified_opportunities": w["qualified_opportunities"],
        "calls_booked": w["calls_booked"],
    }


# ---------------------------------------------------------------------------
# Pacing
# ---------------------------------------------------------------------------
def planned_to_date(start: date, month_goals: Sequence[int], as_of: date) -> float:
    """Planned cents through ``as_of`` inclusive, each month prorated by day."""
    total = 0.0
    for i, goal in enumerate(month_goals, start=1):
        first, last = month_bounds(start, i)
        if as_of < first:
            break
        days = (last - first).days + 1
        covered = (min(as_of, last) - first).days + 1
        total += goal * covered / days
    return total


def _band(ratio: float) -> str:
    if ratio >= AHEAD_AT:
        return PACE_AHEAD
    if ratio >= ON_TRACK_AT:
        return PACE_ON_TRACK
    return PACE_BEHIND


def compute_pacing(
    *,
    start: date,
    duration_months: int,
    month_goals: Sequence[int],
    target_cents: int,
    as_of: date,
    cash_by_day: Dict[date, int],
    booked_actual_to_date: float,
    booked_planned_to_date: float,
) -> Dict[str, Any]:
    """Pace the roadmap against plan; see PRD "Pacing" for the rules."""
    end = roadmap_end(start, duration_months)
    if as_of < start:
        return {"status": PACE_NOT_STARTED, "basis": None, "ratio": None, "reason": "Roadmap has not started yet."}
    as_of = min(as_of, end)
    elapsed = (as_of - start).days + 1
    planned = planned_to_date(start, month_goals, as_of)
    actual = float(sum(v for d, v in cash_by_day.items() if start <= d <= as_of))
    trailing_from = as_of - timedelta(days=29)
    run_rate = float(sum(v for d, v in cash_by_day.items() if trailing_from <= d <= as_of))

    if elapsed < LEADING_INDICATOR_DAYS and booked_planned_to_date > 0:
        ratio = booked_actual_to_date / booked_planned_to_date
        basis = "booked_calls"
        reason = (
            f"First {LEADING_INDICATOR_DAYS} days: pacing on booked calls "
            f"({booked_actual_to_date:g} of {booked_planned_to_date:g} planned)."
        )
    elif planned > 0:
        ratio = actual / planned
        basis = "cash_collected"
        reason = f"${actual / 100:,.0f} collected vs ${planned / 100:,.0f} planned to date."
    else:
        return {
            "status": PACE_NOT_STARTED,
            "basis": None,
            "ratio": None,
            "reason": "No revenue goal set.",
            "actual_to_date_cents": int(actual),
            "planned_to_date_cents": 0,
            "run_rate_cents": int(run_rate),
            "gap_to_target_cents": int(max(0, target_cents - run_rate)),
        }
    return {
        "status": _band(ratio),
        "basis": basis,
        "ratio": round(ratio, 3),
        "reason": reason,
        "actual_to_date_cents": int(actual),
        "planned_to_date_cents": int(round(planned)),
        "run_rate_cents": int(run_rate),
        "gap_to_target_cents": int(max(0, target_cents - run_rate)),
    }


def merge_cash_sources(kpi_cash_by_day: Dict[date, int], processor_cash_by_day: Dict[date, int]) -> Dict[date, int]:
    """KPI cash wins; a Monday-week with no KPI cash at all falls back to Stripe/Whop."""
    kpi_weeks = {monday_of(d) for d, v in kpi_cash_by_day.items() if v}
    out = dict(kpi_cash_by_day)
    for d, v in processor_cash_by_day.items():
        if monday_of(d) not in kpi_weeks:
            out[d] = out.get(d, 0) + v
    return out


# ---------------------------------------------------------------------------
# Loaders (one grouped query each; always org-scoped)
# ---------------------------------------------------------------------------
def load_kpi_daily(db: Session, org_id, start: date, end: date) -> Dict[date, Dict[str, float]]:
    from app.models.org_kpi_daily_entry import OrgKpiDailyEntry as E

    rows = (
        db.query(
            E.entry_date,
            func.coalesce(func.sum(E.cash_collected), 0),
            func.coalesce(func.sum(E.calls_booked), 0),
            func.coalesce(func.sum(E.calls_taken), 0),
            func.coalesce(func.sum(E.closes), 0),
            func.coalesce(func.sum(E.calls_pitched), 0),
            func.coalesce(func.sum(E.new_conversations), 0),
        )
        .filter(E.org_id == org_id, E.entry_date >= start, E.entry_date <= end)
        .group_by(E.entry_date)
        .all()
    )
    return {
        r[0]: {
            "cash_cents": int(round(float(r[1]) * 100)),
            "calls_booked": float(r[2]),
            "calls_taken": float(r[3]),
            "closes": float(r[4]),
            "calls_pitched": float(r[5]),
            "conversations": float(r[6]),
        }
        for r in rows
    }


def load_processor_cash(db: Session, org_id, start: date, end: date) -> Dict[date, int]:
    from app.models.stripe_payment import StripePayment as S
    from app.models.whop_payment import WhopPayment as W

    lo = datetime.combine(start, datetime.min.time())
    hi = datetime.combine(end + timedelta(days=1), datetime.min.time())
    out: Dict[date, int] = defaultdict(int)
    for model, ok in ((S, STRIPE_OK), (W, WHOP_OK)):
        day = func.date(model.created_at)
        rows = (
            db.query(day, func.coalesce(func.sum(model.amount_cents), 0))
            .filter(
                model.org_id == org_id,
                model.status.in_(ok),
                model.created_at >= lo,
                model.created_at < hi,
            )
            .group_by(day)
            .all()
        )
        for d, cents in rows:
            out[d] += int(cents)
    return dict(out)


def sum_by_week(daily: Dict[date, Dict[str, float]], keys: Iterable[str]) -> Dict[date, Dict[str, float]]:
    out: Dict[date, Dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for d, vals in daily.items():
        wk = out[monday_of(d)]
        for k in keys:
            wk[k] += vals.get(k, 0)
    return {k: dict(v) for k, v in out.items()}

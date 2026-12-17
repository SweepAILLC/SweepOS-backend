"""Client roadmap maths: monthly goals, week bucketing, weekly targets, pacing.

Weekly targets reverse one funnel-agnostic chain from the cash goal:
leads -> (lead->book %) -> calls booked -> (book->show %) -> calls taken
-> (qualified %) -> qualified calls -> (close %) -> new clients x AOV = cash.
Everything here except the ``load_*`` functions is pure and unit-tested.
"""
from __future__ import annotations

import calendar
from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from sqlalchemy import case, func
from sqlalchemy.orm import Session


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
# One chain for every funnel (organic DM, paid VSL, referrals...).
RATE_KEYS = (
    "leadToBookPct",  # leads -> calls booked
    "showPct",  # calls booked -> calls taken
    "qualifiedPct",  # calls taken -> qualified calls
    "closePct",  # qualified calls -> new clients
)
# Content model keys, stored alongside the funnel rates (coach-set; otherwise the org's
# history or a starter estimate fills them at read time). organicPct is a percent;
# the other two are counts per organic client.
CONTENT_RATE_KEYS = (
    "organicPct",  # share of new clients that come from organic content
    "postsPerClient",  # posts per organic client
    "viewsPerClient",  # post + story views per organic client
    "storiesPerClient",  # story frames per organic client
)
PERCENT_RATE_KEYS = RATE_KEYS + ("organicPct",)
# Posts, views and stories per client come only from the coach or the org's own history:
# no generic estimate. Only the organic share has a default (every client organic) for
# an org with no clients yet.
STARTER_CONTENT_RATES = {"organicPct": 100.0}

# Keys from the earlier funnel-specific model, read as their generic equivalent.
LEGACY_RATE_ALIASES = {
    "bookCallPct": "leadToBookPct",
    "convoToBookPct": "leadToBookPct",
    "qualifiedBookingsPct": "qualifiedPct",
}

# Target keys a coach may override per week.
TARGET_KEYS = (
    "revenue_cents",
    "closes",
    "qualified",
    "calls_taken",
    "calls_booked",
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


def month_end(d: date) -> date:
    """Last day of ``d``'s calendar month."""
    return date(d.year, d.month, calendar.monthrange(d.year, d.month)[1])


def roadmap_end(start: date, duration_months: int) -> date:
    """Default program end: ``duration_months`` from the start day (a 6-month program
    from Mar 15 ends Sep 14). Program length only; months are calendar months."""
    return add_months(start, duration_months) - timedelta(days=1)


MAX_PROGRAM_MONTHS = 36

MONTH_LEAD_IN = "lead_in"
MONTH_FULL = "full"
MONTH_TAIL = "tail"


def month_buckets(start: date, end: date) -> List[Tuple[date, date]]:
    """The program's months: calendar months, clipped to [start, end].

    A program that starts mid-month opens with the days left in that month (a lead-in)
    and closes with the days of its last month (a tail); the months between run 1st to
    last day. A tail too short to hold a Monday has no week of its own, so it folds
    into the month before it.
    """
    out: List[Tuple[date, date]] = []
    first = start
    while first <= end and len(out) <= MAX_PROGRAM_MONTHS:
        last = min(month_end(first), end)
        out.append((first, last))
        first = last + timedelta(days=1)
    if not out:
        return [(start, start)]
    if len(out) > 1:
        f, l = out[-1]
        if monday_of(l) < f:
            out[-2] = (out[-2][0], l)
            out.pop()
    return out


def _program_end(start: date, duration_months: int, end: Optional[date]) -> date:
    if end is not None:
        return end
    # No end date: run through the last day of the program's final calendar month.
    return month_end(add_months(date(start.year, start.month, 1), max(1, int(duration_months)) - 1))


def month_bounds(start: date, month_index: int, end: Optional[date] = None) -> Tuple[date, date]:
    """Inclusive [first, last] day of roadmap month ``month_index`` (1-based).

    Months are calendar months; the first starts on ``start`` and the last stops at
    ``end`` (see ``month_buckets``). Without ``end`` the month runs to its month end.
    """
    if end is None:
        end = _program_end(start, month_index, None)
    buckets = month_buckets(start, end)
    if month_index <= len(buckets):
        return buckets[month_index - 1]
    # Past the program: the calendar month that would follow.
    anchor = add_months(date(start.year, start.month, 1), month_index - 1)
    return anchor, month_end(anchor)


def month_kind(start: date, end: date, month_index: int) -> str:
    """lead_in / tail for the partial months a mid-month program starts and ends on."""
    buckets = month_buckets(start, end)
    first, last = buckets[month_index - 1]
    if month_index == 1 and len(buckets) > 1 and first.day != 1:
        return MONTH_LEAD_IN
    # Ends before its own calendar month does. (A month that took in a folded tail runs
    # past its month end: still a full month.)
    if month_index == len(buckets) and len(buckets) > 1 and last < month_end(first):
        return MONTH_TAIL
    return MONTH_FULL


def month_goal_share(start: date, end: date, month_index: int) -> float:
    """Share of the monthly goal a month carries: its days over a calendar month's.

    Full months carry 1.0; a lead-in or tail carries its days' worth (a folded tail
    can push the month before it a little over 1.0). A one-month program carries 1.0.
    """
    buckets = month_buckets(start, end)
    if len(buckets) == 1:
        return 1.0
    first, last = buckets[month_index - 1]
    days = (last - first).days + 1
    cal = calendar.monthrange(first.year, first.month)[1]
    return days / cal


def months_covering(start: date, end: date) -> int:
    """Number of roadmap months from ``start`` through ``end``."""
    return len(month_buckets(start, end))


def month_index_for(start: date, duration_months: int, d: date, end: Optional[date] = None) -> Optional[int]:
    end = _program_end(start, duration_months, end)
    if d < start or d > end:
        return None
    for i, (first, last) in enumerate(month_buckets(start, end), start=1):
        if first <= d <= last:
            return i
    return None


def build_weeks(start: date, duration_months: int, end: Optional[date] = None) -> List[Dict[str, Any]]:
    """Monday-start weeks covering the roadmap. A week belongs to the month its
    Monday falls in; the first week (Monday before ``start``) belongs to month 1."""
    end = _program_end(start, duration_months, end)
    weeks: List[Dict[str, Any]] = []
    cursor = monday_of(start)
    per_month: Dict[int, int] = defaultdict(int)
    while cursor <= end:
        anchor = max(cursor, start)
        idx = month_index_for(start, duration_months, anchor, end) or 1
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
def flat_month_goals(target_cents: int, months: int) -> List[int]:
    """Every month gets the same goal: the roadmap's one monthly goal.

    The coach raises that goal as the client grows; past months keep the goal they
    had (see ``replan_month_goals``), so the history shows the growth.
    """
    return [max(0, int(target_cents))] * max(1, int(months))


def normalize_rate_key(k: str) -> Optional[str]:
    if k in RATE_KEYS or k in CONTENT_RATE_KEYS:
        return k
    return LEGACY_RATE_ALIASES.get(k)


def effective_rates(roadmap_rates: Optional[dict], month_overrides: Optional[dict]) -> Dict[str, float]:
    """Roadmap rates, then month overrides on top. Legacy keys map to generic ones;
    a generic key wins over a legacy alias in the same source."""
    out: Dict[str, float] = {}
    for src in (roadmap_rates or {}, month_overrides or {}):
        layer: Dict[str, float] = {}
        for k, v in src.items():
            key = normalize_rate_key(k)
            if key is None or not isinstance(v, (int, float)) or isinstance(v, bool) or v <= 0:
                continue
            if key in layer and k not in RATE_KEYS and k not in CONTENT_RATE_KEYS:
                continue
            layer[key] = float(v)
        out.update(layer)
    return out


def _r1(x: Optional[float]) -> Optional[float]:
    return None if x is None else round(x, 1)


def _div(x: Optional[float], pct: Optional[float]) -> Optional[float]:
    return x / (pct / 100) if x is not None and pct else None


def weekly_targets(
    *,
    month_goal_cents: int,
    weeks_in_month: int,
    aov_cents: int,
    rates: Dict[str, float],
    overrides: Optional[dict] = None,
) -> Dict[str, Optional[float]]:
    """Reverse-engineer one week's funnel from its share of the month goal.

    Qualified % defaults to 100 (every call taken counts) when unset; any other
    missing rate stops the chain there and leaves the earlier stages as None.
    """
    weeks_in_month = max(1, int(weeks_in_month))
    revenue_cents = int(round(month_goal_cents / weeks_in_month))
    closes = revenue_cents / aov_cents if aov_cents else None
    qualified = _div(closes, rates.get("closePct"))
    taken = _div(qualified, rates.get("qualifiedPct", 100))
    booked = _div(taken, rates.get("showPct"))
    leads = _div(booked, rates.get("leadToBookPct"))
    out: Dict[str, Optional[float]] = {
        "revenue_cents": revenue_cents,
        "closes": _r1(closes),
        "qualified": _r1(qualified),
        "calls_taken": _r1(taken),
        "calls_booked": _r1(booked),
        "leads": _r1(leads),
    }
    for k, v in (overrides or {}).items():
        if k in TARGET_KEYS and isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0:
            out[k] = v
    out["per_day_booked"] = _r1(out["calls_booked"] / 7) if out["calls_booked"] is not None else None
    out["per_day_leads"] = _r1(out["leads"] / 7) if out["leads"] is not None else None
    return out


def content_targets(closes: Optional[float], content_rates: Dict[str, float]) -> Dict[str, Optional[float]]:
    """Posts, stories and views needed for `closes` new clients: the organic share of
    them, times posts / stories / views per organic client. A straight-line estimate;
    a rate the org has none of gives None (nothing to show)."""
    if closes is None:
        return {"organic_clients": None, "posts": None, "stories": None, "views": None}
    organic = closes * content_rates.get("organicPct", 100.0) / 100.0
    ppc = content_rates.get("postsPerClient")
    spc = content_rates.get("storiesPerClient")
    vpc = content_rates.get("viewsPerClient")
    return {
        "organic_clients": _r1(organic),
        "posts": _r1(organic * ppc) if ppc else None,
        "stories": _r1(organic * spc) if spc else None,
        "views": int(round(organic * vpc)) if vpc else None,
    }


def required_monthly_inputs(*, target_cents: int, aov_cents: int, rates: Dict[str, float]) -> Dict[str, Optional[float]]:
    """Header strip: what the final month's goal needs per month."""
    w = weekly_targets(month_goal_cents=target_cents, weeks_in_month=1, aov_cents=aov_cents, rates=rates)
    return {
        "new_clients": w["closes"],
        "qualified": w["qualified"],
        "calls_booked": w["calls_booked"],
        "leads": w["leads"],
    }


# ---------------------------------------------------------------------------
# Pacing
# ---------------------------------------------------------------------------
def replan_month_goals(
    *,
    start: date,
    end: date,
    months: int,
    today: date,
    current_goals: Sequence[int],
    target_cents: int,
) -> List[int]:
    """Apply the monthly goal to this month and every later one.

    Months already over keep their goals, so pacing to date stays honest and the
    timeline shows how the goal grew. Before the start every month takes the goal;
    after the end nothing changes.
    """
    months = max(1, int(months))
    goals = [int(current_goals[i]) if i < len(current_goals) else 0 for i in range(months)]
    if today > end:
        return goals
    first = 1 if today < start else (month_index_for(start, months, today, end) or 1)
    goals[first - 1 :] = flat_month_goals(target_cents, months - first + 1)
    return goals


def planned_to_date(start: date, month_goals: Sequence[int], as_of: date, end: Optional[date] = None) -> float:
    """Planned cents through ``as_of`` inclusive, each month prorated by day."""
    total = 0.0
    for i, goal in enumerate(month_goals, start=1):
        first, last = month_bounds(start, i, end)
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
    end: Optional[date] = None,
) -> Dict[str, Any]:
    """Pace the roadmap against plan; see PRD "Pacing" for the rules."""
    end = _program_end(start, duration_months, end)
    if as_of < start:
        return {"status": PACE_NOT_STARTED, "basis": None, "ratio": None, "reason": "Roadmap has not started yet."}
    as_of = min(as_of, end)
    elapsed = (as_of - start).days + 1
    planned = planned_to_date(start, month_goals, as_of, end)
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
    """Org totals per day, folded like every other org-level KPI reader.

    Calendar sync writes org-wide calls/closes to the org row *and* per-host counts
    to each closer's row, so a plain SUM double-counts them. fold_org_daily_totals
    takes calendar counts and cash from the org row only and adds setters' EOD
    activity (offers, conversations, respondents, inbound leads) from every row.
    """
    from app.models.org_kpi_daily_entry import OrgKpiDailyEntry as E
    from app.services.kpi_org_totals import ACTIVITY_FIELDS

    # Same fold, done in SQL so a long program returns one narrow row per day rather
    # than every org and rep row with all their columns.
    def total(field: str):
        col = getattr(E, field)
        if field in ACTIVITY_FIELDS:
            return func.sum(col)
        return func.sum(case((E.rep_user_id.is_(None), col)))

    fields = (
        "cash_collected",
        "calls_booked",
        "calls_taken",
        "closes",
        "offers_made",
        "new_conversations",
        "respondents",
        "inbound_icp_leads",
    )
    rows = (
        db.query(E.entry_date, *[total(f) for f in fields])
        .filter(E.org_id == org_id, E.entry_date >= start, E.entry_date <= end)
        .group_by(E.entry_date)
        .all()
    )

    def n(v: Any) -> float:
        return float(v or 0)

    out: Dict[date, Dict[str, float]] = {}
    for day, cash, booked, taken, closes, offers, convos, respondents, inbound in rows:
        out[day] = {
            "cash_cents": int(round(n(cash) * 100)),
            "calls_booked": n(booked),
            "calls_taken": n(taken),
            "closes": n(closes),
            # Offers made on a call = a qualified call.
            "qualified": n(offers),
            # Same lead definition as the KPI snapshot: new convos + respondents + inbound ICP.
            "leads": n(convos) + n(respondents) + n(inbound),
        }
    return out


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

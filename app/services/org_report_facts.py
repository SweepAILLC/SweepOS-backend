"""Facts for the weekly org report: what the report may say, and over what window.

Each section turns existing service output into numbered facts (K1, L2, M3, A4, R5...).
The LLM only ever sees fact text, and must cite fact ids for everything it writes; the
renderer draws numbers, names, contact details and links from the facts' `data`, never
from LLM text. Each section carries a Horizon (window, days with data, sample size) and a
status that decides what the email and the LLM get:

  ok           rendered, and its facts go to the LLM
  partial      rendered with a note on the gap, but the LLM gets nothing from it
  insufficient a one-line reason in the email ("4 days of ads data; advice starts at 7")
  unavailable  hidden: not connected, not enabled for this org, or not this org's tier

Contact details never enter a fact's text: leads are L1, L2... with a first name and
signals; the email, phone and Instagram stay in the fact's data for the renderer.
"""
from __future__ import annotations

import logging
import uuid
from dataclasses import asdict, dataclass, field
from datetime import date, timedelta
from typing import Any, Callable, Dict, List, Optional

from sqlalchemy.orm import Session

LOG = logging.getLogger(__name__)

OK, PARTIAL, INSUFFICIENT, UNAVAILABLE = "ok", "partial", "insufficient", "unavailable"

PERIOD_DAYS = 7
BASELINE_WEEKS = 4
KPI_MIN_DAYS = 5  # of the 7 days in the period
KPI_BASELINE_MIN_DAYS = 7  # of the 28 baseline days, else no comparison
KPI_MAX_FLAGS = 5


@dataclass
class Horizon:
    start: Optional[str] = None  # ISO dates, org-local
    end: Optional[str] = None
    days_with_data: Optional[int] = None
    samples: Optional[int] = None
    note: Optional[str] = None  # shown under the section in the email


@dataclass
class Fact:
    id: str
    kind: str
    text: str  # one line for the prompt: no contact details, no URLs
    data: Dict[str, Any] = field(default_factory=dict)  # for the renderer


@dataclass
class Section:
    key: str
    status: str
    reason: Optional[str] = None
    horizon: Horizon = field(default_factory=Horizon)
    facts: List[Fact] = field(default_factory=list)
    extra: Dict[str, Any] = field(default_factory=dict)  # renderer-only (baseline window, etc.)

    def to_json(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class Period:
    start: date
    end: date  # yesterday, org-local: today is partial and never counted

    @property
    def baseline_start(self) -> date:
        return self.start - timedelta(days=PERIOD_DAYS * BASELINE_WEEKS)

    @property
    def baseline_end(self) -> date:
        return self.start - timedelta(days=1)


def period_ending_yesterday(org_today: date) -> Period:
    end = org_today - timedelta(days=1)
    return Period(start=end - timedelta(days=PERIOD_DAYS - 1), end=end)


def fmt_day(d: date) -> str:
    return f"{d.strftime('%b')} {d.day}"


def fmt_range(start: date, end: date) -> str:
    return f"{fmt_day(start)} to {fmt_day(end)}"


class Ids:
    """Per-section id counters: K1, K2... so ids are short and stable within one report."""

    def __init__(self, prefix: str):
        self.prefix, self.n = prefix, 0

    def next(self) -> str:
        self.n += 1
        return f"{self.prefix}{self.n}"


def _safe_rollback(db: Session) -> None:
    try:
        db.rollback()
    except Exception:
        pass


# ----- KPIs -------------------------------------------------------------------------------


def fmt_value(value: Optional[float], kind: str) -> str:
    if value is None:
        return "-"
    if kind == "pct":
        return f"{value:.1f}%"
    if kind == "currency":
        return f"${value:,.0f}"
    return f"{value:,.0f}" if float(value).is_integer() else f"{value:,.1f}"


def _baseline_comparable(card: Dict[str, Any], baseline: Optional[Dict[str, Any]]) -> Optional[float]:
    """Baseline per week: summed cards are divided by the baseline's weeks; rates compare as-is."""
    if not baseline or baseline.get("value") is None:
        return None
    v = float(baseline["value"])
    return v / BASELINE_WEEKS if card.get("aggregation") == "sum" else v


# A relative change on a tiny base reads as a trend when it is noise (+1,744% from $75):
# below these bases the email shows the two numbers and no percentage.
MIN_BASE_FOR_PCT = {"int": 3.0, "currency": 100.0}


def _delta_pct(now: Optional[float], base: Optional[float], kind: str = "int") -> Optional[float]:
    if now is None or base is None or base == 0 or kind == "pct":
        return None
    if abs(base) < MIN_BASE_FOR_PCT.get(kind, 3.0):
        return None
    return round((float(now) - base) / abs(base) * 100.0, 1)


def _delta_pts(now: Optional[float], base: Optional[float], kind: str) -> Optional[float]:
    """Rates (show-up %, close %) change in percentage points, not percent of percent."""
    if kind != "pct" or now is None or base is None:
        return None
    return round(float(now) - float(base), 1)


# Rates the Command Center averages day by day. A close logged the day after its call makes
# both days' rates wrong (1 close from 2 calls showed as "Close % 0.0%"), so where both
# totals are on the card list the report uses the window's own ratio instead.
_WINDOW_RATES = {"show_up_pct": ("calls_taken", "calls_booked"), "closing_rate_pct": ("closes", "calls_taken")}


def _window_rate_cards(cards: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    by_key = {c.get("key"): c for c in cards}
    out = []
    for c in cards:
        c = dict(c)
        pair = _WINDOW_RATES.get(c.get("key"))
        if pair:
            num, den = (by_key.get(k, {}).get("value") for k in pair)
            if num is not None and den:
                c.update(value=round(float(num) / float(den) * 100.0, 1), aggregation="ratio", tier=None)
            else:
                c["value"] = None  # no calls in the window: there is no rate to report
        elif c.get("kind") == "pct" and c.get("aggregation") == "avg":
            c["daily_average"] = True
        out.append(c)
    return out


def kpi_section(
    db: Session,
    org_id: uuid.UUID,
    period: Period,
    *,
    snapshot_fn: Optional[Callable[..., Dict[str, Any]]] = None,
) -> Section:
    if snapshot_fn is None:
        from app.services.kpi_mcp_bundle import get_kpi_snapshot_for_mcp as snapshot_fn  # type: ignore[no-redef]

    window = fmt_range(period.start, period.end)
    try:
        cur = snapshot_fn(db, org_id, start=period.start.isoformat(), end=period.end.isoformat(),
                          include_flags=True, include_series=False)
        base = snapshot_fn(db, org_id, start=period.baseline_start.isoformat(),
                           end=period.baseline_end.isoformat(), include_flags=False, include_series=False)
    except Exception:
        LOG.exception("org report: KPI snapshot failed for org %s", org_id)
        _safe_rollback(db)
        return Section("kpis", INSUFFICIENT, reason="KPIs could not be loaded this week.")
    if not isinstance(cur, dict) or cur.get("error"):
        return Section("kpis", INSUFFICIENT, reason="KPIs could not be loaded this week.")

    days = int(cur.get("days_with_data") or 0)
    base_days = int(base.get("days_with_data") or 0) if isinstance(base, dict) else 0
    compare = base_days >= KPI_BASELINE_MIN_DAYS
    base_cards = {c.get("key"): c for c in _window_rate_cards(base.get("cards") or [])} if compare else {}

    ids = Ids("K")
    facts: List[Fact] = []
    for card in _window_rate_cards(cur.get("cards") or []):
        value = card.get("value")
        if value is None:
            continue
        kind = card.get("kind") or "int"
        base_v = _baseline_comparable(card, base_cards.get(card.get("key"))) if compare else None
        delta = _delta_pct(value, base_v, kind)
        delta_pts = _delta_pts(value, base_v, kind)
        label = card.get("label") or card.get("key") or "KPI"
        avg_note = ", average of daily rates" if card.get("daily_average") else ""
        text = f"{label}: {fmt_value(value, kind)} ({window}{avg_note})"
        if base_v is not None:
            per = " per week" if card.get("aggregation") == "sum" else ""
            text += f" vs {fmt_value(base_v, kind)}{per} over the prior 4 weeks"
            if delta is not None:
                text += f" ({delta:+.0f}%)"
            elif delta_pts is not None and delta_pts != 0:
                text += f" ({delta_pts:+.1f} pts)"
        if card.get("tier"):
            text += f"; benchmark tier {card['tier']}"
        facts.append(Fact(ids.next(), "kpi", text, {
            "key": card.get("key"), "label": label, "value": value, "kind": kind,
            "aggregation": card.get("aggregation"), "tier": card.get("tier"),
            "baseline": base_v, "delta_pct": delta, "delta_pts": delta_pts,
            "daily_average": bool(card.get("daily_average")),
        }))

    sev_rank = {"critical": 0, "watch": 1, "info": 2}
    flags = [f for f in (cur.get("flags") or []) if isinstance(f, dict) and (f.get("message") or "").strip()]
    flags.sort(key=lambda f: sev_rank.get(f.get("severity"), 9))
    for flag in flags[:KPI_MAX_FLAGS]:
        msg = flag["message"].strip()
        span = ""
        if flag.get("window_start") and flag.get("window_end"):
            span = f" (window {flag['window_start']} to {flag['window_end']})"
        facts.append(Fact(ids.next(), "kpi_flag", f"KPI flag [{flag.get('severity', 'watch')}]: {msg}{span}", {
            "metric": flag.get("metric"), "severity": flag.get("severity"), "message": msg,
        }))

    horizon = Horizon(start=period.start.isoformat(), end=period.end.isoformat(), days_with_data=days)
    extra = {
        "window": window,
        "baseline_window": fmt_range(period.baseline_start, period.baseline_end) if compare else None,
        "baseline_days_with_data": base_days,
    }
    if not any(f.kind == "kpi" for f in facts):
        return Section("kpis", INSUFFICIENT, horizon=horizon, extra=extra, reason=(
            f"No KPI entries for {window}. Enter daily KPIs in the Command Center to see them here."
        ))
    if days < KPI_MIN_DAYS:
        horizon.note = (
            f"KPIs were entered on {days} of {PERIOD_DAYS} days ({window}), so these totals are partial "
            f"and the AI does not advise on them."
        )
        return Section("kpis", PARTIAL, horizon=horizon, facts=facts, extra=extra)
    if not compare:
        horizon.note = (
            f"No comparison yet: the prior 4 weeks have {base_days} days of KPI entries "
            f"(needs {KPI_BASELINE_MIN_DAYS})."
        )
    return Section("kpis", OK, horizon=horizon, facts=facts, extra=extra)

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


# The snapshot now sends rates as the window's own ratio (aggregation "ratio"), with a tier.
# Older payloads averaged daily rates: a close logged the day after its call made both days'
# rates wrong (1 close from 2 calls showed as "Close % 0.0%"), so for an "avg" rate card the
# report still recomputes the window's ratio from the totals on the card list.
_WINDOW_RATES = {"show_up_pct": ("calls_taken", "calls_booked"), "closing_rate_pct": ("closes", "calls_taken")}


def _window_rate_cards(cards: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    by_key = {c.get("key"): c for c in cards}
    out = []
    for c in cards:
        c = dict(c)
        pair = _WINDOW_RATES.get(c.get("key"))
        if pair and c.get("aggregation") != "ratio":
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


# ----- Leads ------------------------------------------------------------------------------

LEADS_MAX = 10
LEADS_SCORED_MAX = 6  # high-score leads gone quiet, on top of this week's follow-up events
LEADS_QUIET_DAYS = 3  # a high-score lead active in the last 3 days does not need a nudge

_KIND_EVENT = {
    "went_cold": "went cold",
    "no_show_reengaged": "missed a call and needs a rebook",
    "entered_offboarding": "is entering offboarding",
}
# A follow-up event is stale once the client has moved on (rebooked, closed, dead).
_KIND_STILL_DUE = {
    "went_cold": {"cold_lead", "engaged"},
    "no_show_reengaged": {"no_show", "engaged", "cold_lead"},
    "entered_offboarding": {"offboarding"},
}
_OPEN_LEAD_STATES = ("engaged", "no_show", "no_close")


def _state(value: Any) -> str:
    return str(getattr(value, "value", value) or "").lower()


def _days_ago(ts, now) -> Optional[int]:
    if ts is None:
        return None
    return max(0, (now - ts.replace(tzinfo=None)).days)


def leads_section(db: Session, org_id: uuid.UUID, period: Period, *, now=None) -> Section:
    """This week's follow-up events plus high-score leads gone quiet; contacts kept out of text."""
    from datetime import datetime

    from sqlalchemy import func, or_

    from app.models.client import Client
    from app.models.pipeline_notification import NotificationCategory, PipelineNotification
    from app.services.lead_contact import load_contacts

    now = now or datetime.utcnow()
    try:
        events = (
            db.query(PipelineNotification)
            .filter(
                PipelineNotification.org_id == org_id,
                PipelineNotification.category == NotificationCategory.PIPELINE,
                PipelineNotification.client_id.isnot(None),
                PipelineNotification.transition_date >= period.start,
                PipelineNotification.transition_date <= period.end,
            )
            .order_by(PipelineNotification.transition_date.desc())
            .limit(200)
            .all()
        )
        quiet_before = now - timedelta(days=LEADS_QUIET_DAYS)
        scored = (
            db.query(Client)
            .filter(
                Client.org_id == org_id,
                Client.lifecycle_state.in_(_OPEN_LEAD_STATES),
                (Client.last_activity_at.is_(None)) | (Client.last_activity_at < quiet_before),
                # A pin wins over the band, both ways (lead_score.is_high_priority).
                or_(
                    func.lower(Client.lead_priority_override) == "high",
                    (Client.lead_score_band == "high")
                    & (func.coalesce(func.lower(Client.lead_priority_override), "") != "low"),
                ),
            )
            .order_by(Client.lead_score.desc().nullslast())
            .limit(LEADS_SCORED_MAX * 2)
            .all()
        )
        ids = {e.client_id for e in events} | {c.id for c in scored}
        clients = {
            c.id: c for c in db.query(Client).filter(Client.org_id == org_id, Client.id.in_(ids)).all()
        } if ids else {}
        contacts = load_contacts(db, org_id, ids)
    except Exception:
        LOG.exception("org report: leads query failed for org %s", org_id)
        _safe_rollback(db)
        return Section("leads", INSUFFICIENT, reason="Leads could not be loaded this week.")

    def snoozed(e) -> bool:
        return e.snoozed_until is not None and e.snoozed_until > now

    # (sort key, client, event or None)
    picked: Dict[uuid.UUID, tuple] = {}
    for e in events:
        c = clients.get(e.client_id)
        if c is None or e.client_id in picked or snoozed(e):
            continue
        if _state(c.lifecycle_state) not in _KIND_STILL_DUE.get(e.kind, set()):
            continue  # moved on since: rebooked, closed or dead
        high = e.priority == "high"
        picked[c.id] = ((0 if high else 1, -(c.lead_score or 0)), c, e)
    n_scored = 0
    for c in scored:
        if c.id in picked or n_scored >= LEADS_SCORED_MAX:
            continue
        picked[c.id] = ((2, -(c.lead_score or 0)), c, None)
        n_scored += 1

    ordered = sorted(picked.values(), key=lambda t: t[0])[:LEADS_MAX]
    ids_gen = Ids("L")
    facts: List[Fact] = []
    for _, c, e in ordered:
        state = _state(c.lifecycle_state)
        bits = [state.replace("_", " ")]
        pin = (c.lead_priority_override or "").strip().lower()
        if pin in ("high", "low"):
            # The team's pin wins over the computed band, as on the pipeline board.
            bits.append(f"pinned {pin} priority by the team"
                        + (f" (lead score {c.lead_score})" if c.lead_score is not None else ""))
        elif c.lead_score is not None:
            bits.append(f"lead score {c.lead_score}" + (f" ({c.lead_score_band})" if c.lead_score_band else ""))
        quiet = _days_ago(c.last_activity_at, now)
        if quiet is not None:
            bits.append(f"last activity {quiet} day{'s' if quiet != 1 else ''} ago")
        if c.source_channel:
            bits.append(f"source {c.source_channel}")
        factors = [
            str(f.get("label")) for f in (c.lead_score_factors or [])
            if isinstance(f, dict) and f.get("label") and (f.get("points") or 0) > 0
            # Recency factors were true when scored, not now; the real last activity is above.
            and f.get("key") not in ("recency", "stale")
        ][:3]
        if factors:
            bits.append("signals: " + "; ".join(factors))
        fid = ids_gen.next()
        why = f"{_KIND_EVENT.get(e.kind, e.kind)} on {fmt_day(e.transition_date)}" if e else "high-score lead gone quiet"
        contact = contacts.get(c.id)
        facts.append(Fact(fid, "lead", f"{fid}: {why}; " + ", ".join(bits), {
            "client_id": str(c.id),
            "name": contact.name if contact else "Unnamed lead",
            "email": contact.email if contact else None,
            "phone": contact.phone if contact else None,
            "instagram": contact.instagram if contact else None,
            "event": e.kind if e else None,
            "state": state,
            "lead_score": c.lead_score,
            "why": why,
        }))

    horizon = Horizon(start=period.start.isoformat(), end=period.end.isoformat(), samples=len(facts))
    if not facts:
        return Section("leads", INSUFFICIENT, horizon=horizon,
                       reason="No leads need a follow-up this week: nothing went cold, no missed calls, "
                              "and no high-score lead has gone quiet.")
    more = len(picked) - len(facts)
    if more > 0:
        horizon.note = f"{more} more in the pipeline board."
    return Section("leads", OK, horizon=horizon, facts=facts)


# ----- Gates ------------------------------------------------------------------------------


class _OrgScope:
    """current_user stand-in for org-level tab checks: no user, so only org settings apply."""

    def __init__(self, org_id: uuid.UUID):
        self.id = None
        self.org_id = org_id
        self.selected_org_id = org_id
        self.role = None


def marketing_intel_enabled(db: Session, org_id: uuid.UUID) -> bool:
    from app.api.deps import check_tab_access

    try:
        return bool(check_tab_access("content_studio", _OrgScope(org_id), db))
    except Exception:
        LOG.warning("org report: tab check failed for org %s", org_id)
        _safe_rollback(db)
        return False


def has_matrix_access(db: Session, org_id: uuid.UUID) -> bool:
    from app.services.messaging_matrix_service import org_has_matrix_access

    try:
        return bool(org_has_matrix_access(db, org_id))
    except Exception:
        _safe_rollback(db)
        return False


def _clip(text: Any, n: int) -> str:
    s = " ".join(str(text or "").split())
    return s if len(s) <= n else s[: n - 1].rstrip() + "…"


# ----- Content ----------------------------------------------------------------------------

ANGLE_MIN_SAMPLES = 3  # posts + ads tagged with the angle before it can be called a winner
ANGLE_WIN_SCORE = 60.0  # percentile vs the org's own content; 50 is average
ANGLE_WEAK_SCORE = 40.0
ANGLE_WINNERS_MAX = 4
ANGLE_WEAK_MAX = 2
ORGANIC_DAYS = 28
ORGANIC_MIN_POSTS = 8
ORGANIC_TOP_MAX = 3
ORGANIC_UNDER_MAX = 2
MATRIX_STALE_DAYS = 21


def _angle_samples(a: Dict[str, Any]) -> int:
    return int(a.get("organic_samples") or 0) + int(a.get("paid_samples") or 0)


def _angle_fact(fid: str, a: Dict[str, Any], label: str) -> Fact:
    parts = [f"{label} angle \"{_clip(a.get('name'), 80)}\""]
    meta = [x for x in (a.get("awareness_stage"), a.get("persona"), a.get("hook_mechanic")) if x]
    if meta:
        parts.append("(" + ", ".join(_clip(x, 40) for x in meta) + ")")
    score = a.get("overall_score")
    parts.append(
        f": overall {score:.0f}/100 over {_angle_samples(a)} posts and ads "
        f"(organic {a.get('organic_samples') or 0}, paid {a.get('paid_samples') or 0})"
    )
    if a.get("promise"):
        parts.append(f"; promise: {_clip(a['promise'], 140)}")
    if a.get("description"):
        parts.append(f"; about: {_clip(a['description'], 160)}")
    return Fact(fid, "angle", " ".join(parts).replace(" :", ":"), {
        "angle_id": a.get("id"), "name": a.get("name"), "score": score,
        "samples": _angle_samples(a), "role": label.lower(),
    })


def _matrix_section(db: Session, org_id: uuid.UUID, now) -> Optional[Section]:
    """None when the org has no scored angles yet, so the caller can fall back to organic."""
    from app.services.messaging_matrix_service import list_matrix

    data = list_matrix(db, org_id, min_samples=1, limit=200)
    angles = [a for a in data.get("angles") or [] if a.get("overall_score") is not None]
    if not angles:
        return None
    proven = [a for a in angles if _angle_samples(a) >= ANGLE_MIN_SAMPLES]
    winners = [a for a in proven if a["overall_score"] >= ANGLE_WIN_SCORE][:ANGLE_WINNERS_MAX]
    weak = sorted((a for a in proven if a["overall_score"] <= ANGLE_WEAK_SCORE),
                  key=lambda a: a["overall_score"])[:ANGLE_WEAK_MAX]
    ids = Ids("M")
    facts = [_angle_fact(ids.next(), a, "Winning") for a in winners]
    facts += [_angle_fact(ids.next(), a, "Weak") for a in weak]
    scored = [a.get("scored_at") for a in angles if a.get("scored_at")]
    horizon = Horizon(samples=int(data.get("tagged_items") or 0))
    extra = {"source": "matrix", "link_path": "/?tab=content_studio&sub=content_engine&ce=matrix"}
    if scored:
        last = max(scored)[:10]
        horizon.end = last
        try:
            age = (now.date() - date.fromisoformat(last)).days
        except ValueError:
            age = 0
        note = f"Angle scores cover all {horizon.samples} tagged posts and ads, last refreshed {last}."
        if age > MATRIX_STALE_DAYS:
            note += f" That is {age} days ago; refresh the Messaging Matrix for current scores."
        horizon.note = note
    if not winners:
        return Section("content", INSUFFICIENT, horizon=horizon, extra=extra, reason=(
            f"No angle has won yet: a winner needs {ANGLE_MIN_SAMPLES} or more posts and ads and a score "
            f"of {ANGLE_WIN_SCORE:.0f}+. {len(proven)} of {len(angles)} angles have enough samples."
        ))
    return Section("content", OK, horizon=horizon, facts=facts, extra=extra)


def _post_fact(fid: str, p: Dict[str, Any], label: str, ranked: int) -> Fact:
    when = (p.get("posted_at") or "")[:10]
    bits = [f"{label} post (rank {p.get('rank')} of {ranked}, {p.get('format_bucket') or 'post'}, posted {when})"]
    hook = p.get("hook_text") or p.get("caption")
    if hook:
        bits.append(f"hook \"{_clip(hook, 140)}\"")
    nums = [f"{k} {p[k]:,}" for k in ("views", "saved", "shares", "comments") if isinstance(p.get(k), int)]
    if p.get("engagement_rate_pct") is not None:
        nums.append(f"engagement {float(p['engagement_rate_pct']):.1f}%")
    if nums:
        bits.append(", ".join(nums))
    if p.get("hook_pattern"):
        bits.append(f"hook pattern {p['hook_pattern']}")
    if (p.get("growth") or {}).get("drove_growth"):
        bits.append("drove follower growth")
    if p.get("metrics_settled") is False:
        bits.append("metrics still settling")
    return Fact(fid, "post", "; ".join(bits), {
        "post_id": p.get("id"), "permalink": p.get("permalink"), "rank": p.get("rank"), "role": label.lower(),
        "hook": _clip(hook, 140) if hook else None,
    })


def _organic_section(db: Session, org_id: uuid.UUID, now) -> Section:
    from app.services.content_growth import build_gallery

    start = now - timedelta(days=ORGANIC_DAYS)
    top = build_gallery(db, org_id, window=(start, now), sort="best", tier="top", limit=ORGANIC_TOP_MAX)
    ranked = int(top.get("ranked") or 0)
    horizon = Horizon(start=start.date().isoformat(), end=now.date().isoformat(), samples=ranked)
    extra = {"source": "organic", "link_path": "/?tab=content_studio&sub=organic"}
    if ranked < ORGANIC_MIN_POSTS:
        from sqlalchemy import func

        from app.models.instagram_media import InstagramMedia

        total, last = db.query(func.count(InstagramMedia.id), func.max(InstagramMedia.posted_at)).filter(
            InstagramMedia.org_id == org_id
        ).one()
        if not total:
            reason = "Connect Instagram in Marketing Intel to get a content plan from your own posts."
        else:
            reason = (
                f"{ranked} Instagram post{'s' if ranked != 1 else ''} in the last {ORGANIC_DAYS} days; "
                f"comparing posts needs {ORGANIC_MIN_POSTS}."
            )
            if ranked == 0 and last is not None:
                reason += f" Your last post was {fmt_day(last.date())}, {last.year}."
        return Section("content", INSUFFICIENT, horizon=horizon, extra=extra, reason=reason)
    under = build_gallery(db, org_id, window=(start, now), sort="worst", tier="under", limit=ORGANIC_UNDER_MAX)
    ids = Ids("P")
    facts = [_post_fact(ids.next(), p, "Top", ranked) for p in top.get("items") or []]
    facts += [_post_fact(ids.next(), p, "Underperforming", ranked) for p in under.get("items") or []]
    horizon.note = f"Ranked against your {ranked} posts from the last {ORGANIC_DAYS} days."
    if not any(f.data["role"] == "top" for f in facts):
        return Section("content", INSUFFICIENT, horizon=horizon, extra=extra,
                       reason="No post stood out from the rest in the last 28 days.")
    return Section("content", OK, horizon=horizon, facts=facts, extra=extra)


def content_section(db: Session, org_id: uuid.UUID, *, now=None) -> Section:
    """Consulting orgs: Messaging Matrix angles. Everyone else (or a matrix with no scores
    yet): the organic post ranking. Hidden when Marketing Intel is off for the org."""
    from datetime import datetime

    now = now or datetime.utcnow()
    try:
        if has_matrix_access(db, org_id):
            sec = _matrix_section(db, org_id, now)
            if sec is not None:
                return sec
        if not marketing_intel_enabled(db, org_id):
            return Section("content", UNAVAILABLE)
        return _organic_section(db, org_id, now)
    except Exception:
        LOG.exception("org report: content facts failed for org %s", org_id)
        _safe_rollback(db)
        return Section("content", INSUFFICIENT, reason="Content data could not be loaded this week.")


# ----- Ads --------------------------------------------------------------------------------

ADS_MIN_SPEND_DAYS = 5  # of the 7 period days; below this the week is too thin to act on
ADS_BASELINE_MIN_DAYS = 7
ADS_MAX_ALERTS = 6
ADS_ALERT_FRESH_DAYS = 2  # an alert must have been re-evaluated this recently
_ALERT_SEV = {"critical": 0, "warn": 1, "info": 2}


def _money(cents: Optional[float], currency: Optional[str]) -> str:
    if cents is None:
        return "-"
    amount = float(cents) / 100.0
    cur = (currency or "USD").upper()
    return f"${amount:,.0f}" if cur == "USD" else f"{amount:,.0f} {cur}"


def _ad_totals(db: Session, org_id: uuid.UUID, start: date, end: date) -> Dict[str, Any]:
    """Account totals from campaign-level rows (one level only, so nothing is counted twice)."""
    from sqlalchemy import func

    from app.models.meta_ad_insight_daily import MetaAdInsightDaily as I

    row = db.query(
        func.coalesce(func.sum(I.spend_cents), 0),
        func.coalesce(func.sum(I.results), 0),
        func.coalesce(func.sum(I.impressions), 0),
        func.coalesce(func.sum(I.clicks), 0),
        func.count(func.distinct(I.date)).filter(I.spend_cents > 0),
    ).filter(I.org_id == org_id, I.level == "campaign", I.date >= start, I.date <= end).one()
    spend, results, impressions, clicks, spend_days = (int(x or 0) for x in row)
    return {
        "spend_cents": spend, "results": results, "impressions": impressions, "clicks": clicks,
        "spend_days": spend_days,
        "cpr_cents": round(spend / results) if results else None,
        "cpm_cents": round(spend / impressions * 1000) if impressions else None,
        "ctr_pct": round(clicks / impressions * 100, 2) if impressions else None,
    }


def ads_section(db: Session, org_id: uuid.UUID, period: Period, *, now=None) -> Section:
    from datetime import datetime, timezone

    from sqlalchemy import func

    from app.models.meta_ad_account import MetaAdAccount
    from app.models.meta_ad_alert import MetaAdAlert
    from app.models.meta_ad_insight_daily import MetaAdInsightDaily as I

    now = now or datetime.utcnow()
    try:
        account = db.query(MetaAdAccount).filter(MetaAdAccount.org_id == org_id).first()
        if account is None or not marketing_intel_enabled(db, org_id):
            return Section("ads", UNAVAILABLE)
        cur = _ad_totals(db, org_id, period.start, period.end)
        base = _ad_totals(db, org_id, period.baseline_start, period.baseline_end)
        last_spend = db.query(func.max(I.date)).filter(
            I.org_id == org_id, I.level == "campaign", I.spend_cents > 0
        ).scalar()
    except Exception:
        LOG.exception("org report: ads facts failed for org %s", org_id)
        _safe_rollback(db)
        return Section("ads", INSUFFICIENT, reason="Ads data could not be loaded this week.")

    window = fmt_range(period.start, period.end)
    horizon = Horizon(start=period.start.isoformat(), end=period.end.isoformat(), days_with_data=cur["spend_days"])
    currency = account.currency
    if cur["spend_days"] < ADS_MIN_SPEND_DAYS:
        if cur["spend_days"] == 0:
            reason = f"No ad spend {window}"
            reason += f" (last spend {fmt_day(last_spend)})." if last_spend else "."
        else:
            reason = (f"Ads spent on {cur['spend_days']} of {PERIOD_DAYS} days ({window}); "
                      f"ads advice needs {ADS_MIN_SPEND_DAYS}.")
        synced = account.last_synced_at
        if synced is not None:
            age = (now.replace(tzinfo=timezone.utc) - synced).days if synced.tzinfo else (now - synced).days
            if age >= 2:
                reason += f" Ads last synced {age} days ago; check the Meta connection."
        return Section("ads", INSUFFICIENT, horizon=horizon, reason=reason)

    ids = Ids("A")
    facts: List[Fact] = []
    compare = base["spend_days"] >= ADS_BASELINE_MIN_DAYS
    text = (f"Ad spend {_money(cur['spend_cents'], currency)} ({window}, {cur['spend_days']} days with spend), "
            f"{cur['results']} results")
    if cur["cpr_cents"] is not None:
        text += f", cost per result {_money(cur['cpr_cents'], currency)}"
    if cur["ctr_pct"] is not None:
        text += f", CTR {cur['ctr_pct']:.2f}%"
    if cur["cpm_cents"] is not None:
        text += f", CPM {_money(cur['cpm_cents'], currency)}"
    if compare:
        text += (f"; prior 4 weeks per week: spend {_money(base['spend_cents'] / BASELINE_WEEKS, currency)}, "
                 f"{base['results'] / BASELINE_WEEKS:.1f} results")
        if base["cpr_cents"] is not None:
            text += f", cost per result {_money(base['cpr_cents'], currency)}"
    facts.append(Fact(ids.next(), "ad_totals", text, {"current": cur, "baseline": base if compare else None,
                                                       "currency": currency}))

    # Alerts only about entities that delivered this period and were re-checked recently;
    # an open alert on an ad that stopped spending weeks ago is history, not advice.
    try:
        spent = {
            (lvl, eid) for lvl, eid in db.query(I.level, I.entity_id).filter(
                I.org_id == org_id, I.date >= period.start, I.date <= period.end, I.spend_cents > 0
            ).distinct()
        }
        fresh_after = now - timedelta(days=ADS_ALERT_FRESH_DAYS)
        alerts = db.query(MetaAdAlert).filter(
            MetaAdAlert.org_id == org_id, MetaAdAlert.status.in_(("open", "acknowledged"))
        ).all()
    except Exception:
        LOG.exception("org report: ads alerts failed for org %s", org_id)
        _safe_rollback(db)
        alerts, spent, fresh_after = [], set(), now

    def fresh(a) -> bool:
        t = a.last_evaluated_at
        if t is None:
            return False
        return (t.replace(tzinfo=None) if t.tzinfo else t) >= fresh_after

    live = [a for a in alerts if (a.level, a.entity_id) in spent and fresh(a)]
    live.sort(key=lambda a: (0 if a.status == "open" else 1, _ALERT_SEV.get(a.severity, 9)))
    for a in live[:ADS_MAX_ALERTS]:
        snap = a.metrics_snapshot or {}
        name = _clip(snap.get("entity_name") or a.entity_id, 80)
        evidence = _clip(snap.get("evidence"), 160)
        t = f"Ads signal [{a.severity}] {a.alert_type.replace('_', ' ')} on {a.level} \"{name}\""
        if evidence:
            t += f": {evidence}"
        t += f". Recommended: {_clip(a.recommended_action, 280)}"
        facts.append(Fact(ids.next(), "ad_alert", t, {
            "alert_id": str(a.id), "alert_type": a.alert_type, "severity": a.severity, "level": a.level,
            "entity_name": name, "playbook": snap.get("playbook"),
        }))
    if not compare:
        horizon.note = (f"No comparison yet: the prior 4 weeks have {base['spend_days']} days of spend "
                        f"(needs {ADS_BASELINE_MIN_DAYS}).")
    stale_open = len(alerts) - len(live)
    if stale_open:
        extra_note = f"{stale_open} older ads alert{'s' if stale_open != 1 else ''} left out: the ad did not spend this week or the alert has not been re-checked in {ADS_ALERT_FRESH_DAYS} days."
        horizon.note = f"{horizon.note} {extra_note}" if horizon.note else extra_note
    return Section("ads", OK, horizon=horizon, facts=facts, extra={"link_path": "/?tab=content_studio&sub=ads"})


# ----- Roadmap and SOPs (consulting) ------------------------------------------------------

ROADMAP_TASKS_MAX = 5
ROADMAP_CARRIED_MAX = 3
_TARGET_LABELS = (
    ("revenue_cents", "cash collected"), ("closes", "closes"), ("calls_booked", "calls booked"),
    ("calls_taken", "calls taken"), ("leads", "leads"), ("posts", "posts"),
)


def _fmt_target(key: str, v: Optional[float]) -> str:
    if v is None:
        return "-"
    if key == "revenue_cents":
        return f"${float(v) / 100:,.0f}"
    return f"{float(v):,.0f}" if float(v).is_integer() else f"{float(v):,.1f}"


def roadmap_section(db: Session, org_id: uuid.UUID, *, org_today: date) -> Section:
    """Published roadmap only (what the org itself sees): pacing, last week's targets vs
    actuals, this week's open tasks plus last week's unfinished ones. A SOP becomes a fact
    only when one of those tasks has it attached and the org can open it."""
    from app.services.client_roadmap_view import build_view, doc_is_visible, get_roadmap

    if not has_matrix_access(db, org_id):  # same consulting rule as the roadmap tab
        return Section("roadmap", UNAVAILABLE)
    try:
        roadmap = get_roadmap(db, org_id, published_only=True)
        if roadmap is None:
            return Section("roadmap", UNAVAILABLE)
        view = build_view(db, roadmap, today=org_today)
        cur_week = view["week"]
        prev_start = cur_week["week_start"] - timedelta(days=7)
        prev = None
        if prev_start >= view["roadmap"]["start_date"]:
            prev = build_view(db, roadmap, week=prev_start, today=org_today)["week"]
            if prev["week_start"] != prev_start:
                prev = None
    except Exception:
        LOG.exception("org report: roadmap facts failed for org %s", org_id)
        _safe_rollback(db)
        return Section("roadmap", INSUFFICIENT, reason="The roadmap could not be loaded this week.")

    rm_info = view["roadmap"]
    start, end = rm_info["start_date"], rm_info["end_date"]
    extra = {"link_path": "/?tab=roadmap", "title": rm_info.get("title")}
    horizon = Horizon(start=start.isoformat(), end=end.isoformat())
    if org_today > end:
        return Section("roadmap", INSUFFICIENT, horizon=horizon, extra=extra,
                       reason=f"Your roadmap ended on {fmt_day(end)}, {end.year}. Ask your coach about the next phase.")

    ids = Ids("R")
    facts: List[Fact] = []
    pacing = view.get("pacing") or {}
    if org_today < start:
        facts.append(Fact(ids.next(), "pacing", f"Roadmap starts {fmt_day(start)}, {start.year}.", {"status": "not_started"}))
    elif pacing.get("status") and pacing.get("reason"):
        text = f"Roadmap pacing: {str(pacing['status']).replace('_', ' ')}. {pacing['reason']}"
        if pacing.get("run_rate_cents") is not None and rm_info.get("target_monthly_revenue_cents"):
            text += (f" Last 30 days {_fmt_target('revenue_cents', pacing['run_rate_cents'])} vs "
                     f"{_fmt_target('revenue_cents', rm_info['target_monthly_revenue_cents'])} monthly target.")
        facts.append(Fact(ids.next(), "pacing", text, {"status": pacing.get("status"), "ratio": pacing.get("ratio")}))

    if prev is not None:
        pairs = []
        for key, label in _TARGET_LABELS:
            t = (prev.get("targets") or {}).get(key)
            a = (prev.get("actuals") or {}).get(key)
            if t is not None and a is not None:
                pairs.append(f"{label} {_fmt_target(key, a)} of {_fmt_target(key, t)}")
        if pairs:
            span = fmt_range(prev["week_start"], prev["week_end"])
            facts.append(Fact(ids.next(), "week_targets", f"Last roadmap week ({span}) actual vs target: " + ", ".join(pairs),
                              {"week_start": prev["week_start"].isoformat()}))

    if cur_week.get("focus"):
        facts.append(Fact(ids.next(), "week_focus",
                          f"This week's roadmap focus ({fmt_range(cur_week['week_start'], cur_week['week_end'])}): "
                          f"{_clip(cur_week['focus'], 200)}", {}))

    open_now = [t for t in cur_week.get("tasks") or [] if not t.get("completed")][:ROADMAP_TASKS_MAX]
    carried = [t for t in (prev or {}).get("tasks") or [] if not t.get("completed")][:ROADMAP_CARRIED_MAX]
    sop_ids = Ids("S")
    sops: Dict[str, Fact] = {}
    for when, tasks in (("this week", open_now), ("unfinished from last week", carried)):
        for t in tasks:
            fid = ids.next()
            text = f"Roadmap task ({when}): {_clip(t.get('title'), 120)}"
            if t.get("description"):
                text += f" - {_clip(t['description'], 160)}"
            if t.get("due_date"):
                text += f" (due {fmt_day(t['due_date'])})"
            data = {"task_id": str(t.get("id")), "title": t.get("title"), "when": when, "sop": None}
            res = t.get("resource") or {}
            rid = res.get("resource_id") or t.get("resource_doc_id")
            if rid and doc_is_visible(db, org_id, rid):
                if rid not in sops:
                    sid = sop_ids.next()
                    sops[rid] = Fact(sid, "sop", f"SOP \"{_clip(res.get('title') or rid, 100)}\" (attached to {fid})",
                                     {"resource_id": rid, "title": res.get("title") or rid, "task_fact": fid})
                data["sop"] = sops[rid].id
                text += f"; SOP {sops[rid].id} attached"
            facts.append(Fact(fid, "task", text, data))
    facts.extend(sops.values())
    if not facts:
        return Section("roadmap", INSUFFICIENT, horizon=horizon, extra=extra,
                       reason="Nothing on the roadmap for this week yet.")
    return Section("roadmap", OK, horizon=horizon, facts=facts, extra=extra)

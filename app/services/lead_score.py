"""
Deterministic lead score (0-100) for pre-payment pipeline cards.

The base score uses no model: every point comes from a stored signal, so it
is free to compute, the same on every run, and explainable factor by factor.
With JEV_LEAD_SCORE_MODE=on, a Jev (TypeSafe) read of buying intent and open
objections is added as extra factors (see lead_score_jev.py). The
factor list mirrors client_health_score.py so the profile drawer can show
why a lead scored what it did.

Bands: high >= 70, medium 40-69, low < 40. An operator pin
(clients.lead_priority_override = 'high' | 'low') overrides the band
without changing the score.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

from sqlalchemy import and_, case, func
from sqlalchemy.orm import Session

from app.models.client import Client, PRE_PAYMENT_LIFECYCLE_STATES, lifecycle_state_in

HIGH_THRESHOLD = 70
MEDIUM_THRESHOLD = 40
# The worker rescoring pass skips leads scored more recently than this.
RESCORE_AFTER = timedelta(hours=6)

POSITIVE_INSIGHT_TAGS = ("conversion", "deal_follow_up", "revive")


@dataclass
class LeadSignals:
    """Everything the score reads, gathered in bulk per org."""

    via_tracked_funnel: bool = False
    application_submitted: bool = False
    paid_acquisition: bool = False
    sales_calls_booked: int = 0
    sales_calls_attended: int = 0
    no_shows: int = 0
    insight_tags: List[str] = field(default_factory=list)
    last_activity_at: Optional[datetime] = None
    created_at: Optional[datetime] = None


def _naive(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


def band_for(score: int) -> str:
    if score >= HIGH_THRESHOLD:
        return "high"
    if score >= MEDIUM_THRESHOLD:
        return "medium"
    return "low"


def score_lead(signals: LeadSignals, *, now: Optional[datetime] = None) -> Tuple[int, str, List[Dict[str, Any]]]:
    """Pure scoring: signals → (score 0-100, band, factors)."""
    now = _naive(now or datetime.utcnow())
    factors: List[Dict[str, Any]] = []

    def add(key: str, label: str, points: int, detail: str = "") -> None:
        if points:
            factors.append({"key": key, "label": label, "points": points, "detail": detail})

    if signals.application_submitted:
        add("funnel_depth", "Submitted an application", 20, "Funnel application or quiz answers on file")
    elif signals.via_tracked_funnel:
        add("funnel_depth", "Opted in through a funnel", 10, "Captured by a tracked funnel")

    if signals.paid_acquisition:
        add("paid", "Came from paid ads", 5)

    if signals.sales_calls_booked > 0:
        add("booked", "Booked a sales call", 15)
    if signals.sales_calls_attended > 0:
        add("attended", "Showed up to a sales call", 15)

    tags = [t for t in POSITIVE_INSIGHT_TAGS if t in (signals.insight_tags or [])]
    if tags:
        add("call_signals", "Buying signals on calls", min(15, 5 * len(tags)), ", ".join(tags))

    last = _naive(signals.last_activity_at) or _naive(signals.created_at)
    if last is not None:
        age = now - last
        if age <= timedelta(days=3):
            add("recency", "Active in the last 3 days", 15)
        elif age <= timedelta(days=7):
            add("recency", "Active in the last week", 10)
        elif age <= timedelta(days=14):
            add("recency", "Active in the last 2 weeks", 5)
        elif age > timedelta(days=30):
            add("stale", "No activity for 30+ days", -10)

    if signals.no_shows > 0:
        n = signals.no_shows
        add("no_shows", f"Missed {n} call{'s' if n != 1 else ''}", -min(20, 10 * n))

    score = max(0, min(100, sum(f["points"] for f in factors)))
    return score, band_for(score), factors


def is_high_priority(client: Client) -> bool:
    """Pin wins; otherwise the stored band decides."""
    override = (getattr(client, "lead_priority_override", None) or "").lower()
    if override == "high":
        return True
    if override == "low":
        return False
    return (getattr(client, "lead_score_band", None) or "") == "high"


def _application_submitted(meta: Any) -> bool:
    prospect = meta.get("prospect") if isinstance(meta, dict) else None
    if not isinstance(prospect, dict):
        return False
    for key, value in prospect.items():
        if (key.endswith("answers") or key == "opt_in_data") and isinstance(value, dict) and value:
            return True
    return False


def gather_signals(db: Session, org_id: uuid.UUID, clients: Iterable[Client]) -> Dict[uuid.UUID, LeadSignals]:
    """One query per signal table for the whole batch (no N+1)."""
    from app.models.client_call_insight import ClientInsightSummary
    from app.models.client_checkin import ClientCheckIn

    out: Dict[uuid.UUID, LeadSignals] = {}
    for c in clients:
        out[c.id] = LeadSignals(
            via_tracked_funnel=bool(getattr(c, "source_funnel_id", None)),
            application_submitted=_application_submitted(c.meta),
            paid_acquisition=(getattr(c, "source_channel", None) or "") == "paid",
            last_activity_at=c.last_activity_at,
            created_at=c.created_at,
        )
    if not out:
        return out
    ids = list(out.keys())
    now = datetime.now(timezone.utc)
    not_cancelled = ClientCheckIn.cancelled.is_(False)
    past = ClientCheckIn.start_time <= now
    sales = ClientCheckIn.is_sales_call.is_(True)
    rows = (
        db.query(
            ClientCheckIn.client_id,
            func.sum(case((and_(sales, not_cancelled), 1), else_=0)),
            func.sum(case((and_(sales, not_cancelled, past, ClientCheckIn.no_show.is_(False)), 1), else_=0)),
            func.sum(case((and_(not_cancelled, past, ClientCheckIn.no_show.is_(True)), 1), else_=0)),
        )
        .filter(ClientCheckIn.org_id == org_id, ClientCheckIn.client_id.in_(ids))
        .group_by(ClientCheckIn.client_id)
        .all()
    )
    for client_id, booked, attended, no_shows in rows:
        s = out.get(client_id)
        if s is not None:
            s.sales_calls_booked = int(booked or 0)
            s.sales_calls_attended = int(attended or 0)
            s.no_shows = int(no_shows or 0)

    for client_id, tags in (
        db.query(ClientInsightSummary.client_id, ClientInsightSummary.tags)
        .filter(ClientInsightSummary.org_id == org_id, ClientInsightSummary.client_id.in_(ids))
        .all()
    ):
        s = out.get(client_id)
        if s is not None and isinstance(tags, list):
            s.insight_tags = [str(t) for t in tags]
    return out


def _is_lead(client: Client) -> bool:
    state = client.lifecycle_state
    value = state.value if hasattr(state, "value") else str(state or "")
    return value in {s.value for s in PRE_PAYMENT_LIFECYCLE_STATES}


def _latest_insights(db: Session, org_id: uuid.UUID, ids: List[uuid.UUID]) -> Dict[uuid.UUID, Dict[str, Any]]:
    """Latest complete call-insight JSON per client, one DISTINCT ON query."""
    from app.models.client_call_insight import ClientCallInsight

    rows = (
        db.query(ClientCallInsight.client_id, ClientCallInsight.insight_json)
        .filter(
            ClientCallInsight.org_id == org_id,
            ClientCallInsight.client_id.in_(ids),
            ClientCallInsight.status == "complete",
        )
        .distinct(ClientCallInsight.client_id)
        .order_by(ClientCallInsight.client_id, ClientCallInsight.computed_at.desc())
        .all()
    )
    return {cid: data for cid, data in rows if isinstance(data, dict)}


def apply_scores(
    db: Session,
    org_id: uuid.UUID,
    clients: Iterable[Client],
    *,
    now: Optional[datetime] = None,
    allow_jev_call: bool = False,
) -> int:
    """
    Score the given clients of one org in place. Non-lead stages are skipped.
    With JEV_LEAD_SCORE_MODE=on, a Jev buying-intent read is added on top of the
    deterministic factors (lead_score_jev.py). Only the worker pass sets
    allow_jev_call; request paths reuse the cached Jev answer. Returns count scored.
    """
    from app.services import lead_score_jev

    leads = [c for c in clients if _is_lead(c)]
    if not leads:
        return 0
    now = _naive(now or datetime.utcnow())
    signals = gather_signals(db, org_id, leads)
    use_jev = lead_score_jev.mode() != "off"
    insights = _latest_insights(db, org_id, [c.id for c in leads]) if use_jev else {}
    for c in leads:
        score, band, factors = score_lead(signals[c.id], now=now)
        if use_jev:
            extra = lead_score_jev.jev_factors_for(
                db, c, insights.get(c.id), deterministic_score=score, allow_call=allow_jev_call,
                signals=signals[c.id],
            )
            if extra:
                factors = factors + extra
                score = max(0, min(100, sum(f["points"] for f in factors)))
                band = band_for(score)
        c.lead_score = score
        c.lead_score_band = band
        c.lead_score_factors = factors
        c.lead_score_at = now
    return len(leads)


def refresh_lead_score(db: Session, client: Client) -> None:
    """Rescore one client (on a transition or a write that changes its signals)."""
    apply_scores(db, client.org_id, [client])


def rescore_stale_leads_all_orgs(db: Session, *, now: Optional[datetime] = None, batch: int = 500) -> int:
    """Worker pass: rescore leads never scored or scored over RESCORE_AFTER ago, one bulk pass per org."""
    now = _naive(now or datetime.utcnow())
    cutoff = now - RESCORE_AFTER
    stale = (
        db.query(Client)
        .filter(
            lifecycle_state_in(*PRE_PAYMENT_LIFECYCLE_STATES),
            (Client.lead_score_at.is_(None)) | (Client.lead_score_at < cutoff),
        )
        .limit(batch)
        .all()
    )
    by_org: Dict[uuid.UUID, List[Client]] = {}
    for c in stale:
        by_org.setdefault(c.org_id, []).append(c)
    total = 0
    for org_id, rows in by_org.items():
        total += apply_scores(db, org_id, rows, now=now, allow_jev_call=True)
    if total:
        db.commit()
    return total

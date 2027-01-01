"""Funnels dashboard (PRD phase 8): one screen, two graphs, ten numbers, one table.

Everything is built on kpi_integration_sync.collect_funnel_facts — the same data
pass behind the Sales KPIs funnel strip — so the stage counts on both surfaces
can never disagree. This module only adds what the strip doesn't have: visitors,
weekly ad spend and the paid money row, weekly buckets, UTM-source rows, and a
tracking-status dot.
"""
from __future__ import annotations

import math
import re
import uuid
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

from sqlalchemy import cast, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Session

from app.models.client import Client
from app.models.event import Event
from app.models.event_error import EventError
from app.models.funnel import Funnel
from app.models.funnel_ad_spend import FunnelAdSpend
from app.services.funnel_scorecard import compute_scorecard, scorecard_weeks, weekly_metric_values
from app.services.funnel_tracking_rules import real_events
from app.services.kpi_integration_sync import (
    FunnelFacts,
    collect_funnel_facts,
    summarize_funnel_facts,
)

NO_UTM_SOURCE = "(no UTM)"
TRACKING_SILENT_AFTER = timedelta(hours=24)

# Which UTM field the "UTM sources" panel can be grouped by, and the label shown
# for a row where that field wasn't set on the lead.
UTM_GROUP_FIELDS = {
    "source": "(no UTM)",
    "medium": "(no medium)",
    "campaign": "(no campaign)",
    "content": "(no ad)",
}


def week_start_for(d: date) -> date:
    """Monday of d's ISO week — the one spend bucket key used everywhere."""
    return d - timedelta(days=d.weekday())


def upsert_ad_spend(
    db: Session,
    org_id: uuid.UUID,
    funnel_id: Optional[uuid.UUID],
    week_start: date,
    amount_cents: int,
    user_id: Optional[uuid.UUID],
    ads_deployed: Optional[int] = None,
    angles_deployed: Optional[int] = None,
    source: str = "human_ui",
) -> Optional[FunnelAdSpend]:
    """
    Set one (funnel, week) row: spend plus the sheet's "New Ads/Angles Deployed"
    counts. `week_start` is normalized to its Monday. A row with no spend and no
    counts is cleared (returns None) so "nothing logged" and "$0 logged" never
    diverge in the money row.
    """
    week = week_start_for(week_start)
    q = db.query(FunnelAdSpend).filter(
        FunnelAdSpend.org_id == org_id,
        FunnelAdSpend.week_start == week,
        FunnelAdSpend.funnel_id == funnel_id if funnel_id is not None else FunnelAdSpend.funnel_id.is_(None),
    )
    row = q.first()
    if amount_cents <= 0 and not ads_deployed and not angles_deployed:
        if row is not None:
            db.delete(row)
            db.commit()
        return None
    if row is None:
        row = FunnelAdSpend(org_id=org_id, funnel_id=funnel_id, week_start=week)
        db.add(row)
    row.amount_cents = max(amount_cents, 0)
    row.ads_deployed = ads_deployed
    row.angles_deployed = angles_deployed
    row.entered_by_user_id = user_id
    row.source = source
    row.updated_at = datetime.now(timezone.utc)
    db.commit()
    db.refresh(row)
    return row


def list_ad_spend(
    db: Session,
    org_id: uuid.UUID,
    window_start: date,
    window_end: date,
    funnel_id: Optional[uuid.UUID] = None,
) -> List[FunnelAdSpend]:
    """Spend rows whose week_start falls in the window. No funnel = every row, incl. unassigned."""
    q = db.query(FunnelAdSpend).filter(
        FunnelAdSpend.org_id == org_id,
        FunnelAdSpend.week_start >= window_start,
        FunnelAdSpend.week_start <= window_end,
    )
    if funnel_id is not None:
        q = q.filter(FunnelAdSpend.funnel_id == funnel_id)
    return q.order_by(FunnelAdSpend.week_start.asc()).all()


def total_paid_ad_spend(db: Session, org_id: uuid.UUID, window_start: date, window_end: date) -> float:
    """
    Ad spend across every paid funnel for the window, in USD: the same override-applied
    weekly values as the "All paid funnels" scorecard and its money row
    (compute_funnel_dashboard with channel "paid"), so a hand-edited or agent-set
    ad_spend cell counts here too. Weeks count when their Monday is in the window
    (scorecard_weeks), matching the Funnels page.
    """
    from app.models.funnel_scorecard_override import FunnelScorecardOverride

    # Spend only exists from the first logged spend row or ad_spend override on, so an
    # "All time" window (start 2000-01-01) doesn't compute decades of empty weeks.
    earliest = [
        d
        for d in (
            db.query(func.min(FunnelAdSpend.week_start)).filter(FunnelAdSpend.org_id == org_id).scalar(),
            db.query(func.min(FunnelScorecardOverride.week_start))
            .filter(FunnelScorecardOverride.org_id == org_id, FunnelScorecardOverride.metric_key == "ad_spend")
            .scalar(),
        )
        if d is not None
    ]
    if not earliest:
        return 0.0
    window_start = max(window_start, min(earliest))
    # Spend is never logged years ahead; a far-future end would only loop over empty weeks.
    window_end = min(window_end, date.today() + timedelta(days=366))
    if window_end < window_start:
        return 0.0
    weeks = scorecard_weeks(window_start, window_end)
    if not weeks:
        return 0.0
    org_funnel_ids = {fid for (fid,) in db.query(Funnel.id).filter(Funnel.org_id == org_id).all()}
    values, _ = weekly_metric_values(db, org_id, weeks, "paid", None, org_funnel_ids, include_ads=True)
    return round(sum(v or 0 for v in values["ad_spend"]), 2)


def _ratio(n: float, d: float, digits: int = 2) -> Optional[float]:
    """Zero denominators render as "—" on the UI, never 0 or infinity."""
    return round(n / d, digits) if d else None


def _ghl_activity_times(cfg: Any) -> List[datetime]:
    """Last webhook lead and last pulled lead recorded in a funnel's ghl_config."""
    if not isinstance(cfg, dict):
        return []
    raw = [
        (cfg.get("webhook") or {}).get("last_received_at") if isinstance(cfg.get("webhook"), dict) else None,
        (cfg.get("sync") or {}).get("last_lead_at") if isinstance(cfg.get("sync"), dict) else None,
    ]
    out: List[datetime] = []
    for value in raw:
        if not value:
            continue
        try:
            ts = datetime.fromisoformat(str(value))
        except ValueError:
            continue
        out.append(ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc))
    return out


def _tracking_status(db: Session, funnel_ids: Set[uuid.UUID], now: datetime) -> Dict[str, Any]:
    if not funnel_ids:
        return {"status": "no_funnels", "last_event_at": None, "errors_24h": 0}
    last = (
        db.query(func.max(func.coalesce(Event.received_at, Event.occurred_at)))
        .filter(Event.funnel_id.in_(list(funnel_ids)), real_events())
        .scalar()
    )
    if last is not None and last.tzinfo is None:
        last = last.replace(tzinfo=timezone.utc)
    # GHL-paired funnels are also live when leads arrive by webhook or pull, even
    # before (or without) the visitor snippet.
    for (cfg,) in db.query(Funnel.ghl_config).filter(Funnel.id.in_(list(funnel_ids)), Funnel.source == "ghl").all():
        for ts in _ghl_activity_times(cfg):
            if last is None or ts > last:
                last = ts
    # EventError has no org/funnel column; attribute by payload funnel_id, 24h only.
    wanted = {str(f) for f in funnel_ids}
    errors = 0
    for (payload,) in (
        db.query(EventError.payload)
        .filter(EventError.created_at >= (now - timedelta(days=1)).replace(tzinfo=None))
        .all()
    ):
        if isinstance(payload, dict) and str(payload.get("funnel_id") or "") in wanted:
            errors += 1
    if errors:
        status = "errors"
    elif last is not None and now - last <= TRACKING_SILENT_AFTER:
        status = "live"
    else:
        status = "silent"
    return {"status": status, "last_event_at": last, "errors_24h": errors}


def _utm_sources(
    db: Session, org_id: uuid.UUID, facts: FunnelFacts, group_by: str = "source"
) -> List[Dict[str, Any]]:
    """One row per UTM `group_by` field (source/medium/campaign/content) over the clients
    in this window's facts, ranked by cash then opt-ins."""
    group_by = group_by if group_by in UTM_GROUP_FIELDS else "source"
    no_value_label = UTM_GROUP_FIELDS[group_by]
    client_ids = set(facts.opt_ins) | set(facts.booked) | set(facts.closed)
    client_ids |= {cid for cid, _ts, _c in facts.cash if cid is not None}
    if not client_ids:
        return []
    source_by_client: Dict[uuid.UUID, str] = {}
    for cid, meta in db.query(Client.id, Client.meta).filter(
        Client.org_id == org_id, Client.id.in_(list(client_ids))
    ):
        prospect = meta.get("prospect") if isinstance(meta, dict) else None
        utm = prospect.get("utm") if isinstance(prospect, dict) else None
        src = str(utm.get(group_by) or "").strip() if isinstance(utm, dict) else ""
        source_by_client[cid] = src or no_value_label

    rows: Dict[str, Dict[str, Any]] = defaultdict(
        lambda: {"opt_ins": 0, "booked": 0, "closed": 0, "cash_cents": 0}
    )
    for cid in facts.opt_ins:
        rows[source_by_client.get(cid, no_value_label)]["opt_ins"] += 1
    for cid in facts.booked:
        rows[source_by_client.get(cid, no_value_label)]["booked"] += 1
    for cid in facts.closed:
        rows[source_by_client.get(cid, no_value_label)]["closed"] += 1
    for cid, _ts, cents in facts.cash:
        rows[source_by_client.get(cid, no_value_label) if cid else no_value_label]["cash_cents"] += cents

    out = [
        {
            "source": src,
            "opt_ins": r["opt_ins"],
            "booked": r["booked"],
            "closed": r["closed"],
            "cash_usd": round(r["cash_cents"] / 100.0, 2),
        }
        for src, r in rows.items()
    ]
    out.sort(key=lambda r: (r["source"] == no_value_label, -r["cash_usd"], -r["opt_ins"]))
    return out


# Anchored to a video_/vsl_ prefix so funnel steps such as `call_quiz_complete` or
# `hero_quiz_complete` are not mistaken for video snippets and dropped from step counts.
VIDEO_EVENT_SUFFIX_RE = re.compile(
    r"^(?:video|vsl)_(?:.*_)?(?:play|pause|watch_heartbeat|complete|25|50|75|90|100)$",
    re.IGNORECASE,
)


def is_video_tracking_event_name(event_name: Optional[str]) -> bool:
    """True for snippet events (video_play, vsl_50, …). Those are KPIs, not funnel steps."""
    if not event_name or not isinstance(event_name, str):
        return False
    return VIDEO_EVENT_SUFFIX_RE.search(event_name.strip()) is not None


def _positive_seconds(value: Any) -> Optional[float]:
    """A finite, positive number of seconds, else None (duration is null until the player loads it)."""
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        return None
    return seconds if math.isfinite(seconds) and seconds > 0 else None


def summarize_vsl_watch(rows, visitors: Optional[int] = None) -> Optional[Dict[str, Any]]:
    """Aggregate avg watch time + play rate from video-snippet event rows.

    rows: (session_id, visitor_id, event_name, event_metadata)

    video_seconds is the length of the video those sessions watched (their average
    length when the scope covers several videos), or None when no event reported it.
    """
    best: Dict[str, float] = {}
    lengths: Dict[str, float] = {}
    play_keys: set = set()
    for row in rows:
        # Unpack rather than type-check: a SQLAlchemy Row is a Sequence but not a tuple or list.
        session_id, visitor_id, event_name, meta = row
        key = session_id or visitor_id
        if not key or not isinstance(meta, dict):
            continue
        try:
            seconds = float(meta.get("watched_seconds") or 0)
        except (TypeError, ValueError):
            continue
        length = _positive_seconds(meta.get("duration"))
        if seconds > best.get(key, 0.0):
            best[key] = seconds
            # Keep the length of the video the longest watch belongs to.
            if length:
                lengths[key] = length
        elif length:
            lengths.setdefault(key, length)
        name = str(event_name or "")
        if name.lower().endswith("_play"):
            play_keys.add(key)
    if not best and not play_keys:
        return None
    sessions = len(best) if best else len(play_keys)
    plays = len(play_keys) if play_keys else sessions
    play_rate = None
    if visitors and visitors > 0:
        play_rate = round(min(plays / float(visitors), 1.0), 4)
    avg = round(sum(best.values()) / len(best), 1) if best else 0.0
    watched_lengths = [lengths[key] for key in best if key in lengths]
    video_seconds = round(sum(watched_lengths) / len(watched_lengths), 1) if watched_lengths else None
    return {
        "avg_seconds": avg,
        "video_seconds": video_seconds,
        "sessions": sessions,
        "plays": plays,
        "play_rate": play_rate,
    }


def _vsl_watch_time(
    db: Session,
    org_id: uuid.UUID,
    scope_funnel_ids: Set[uuid.UUID],
    window_start: date,
    window_end: date,
    visitors: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    """
    Avg VSL/video watch time and play rate for this window. Identifies video events
    by the `watched_seconds` metadata key (written by every event the video-tracking
    snippet sends) rather than by `event_name`, since the prefix is coach-configurable.
    Play rate is unique play sessions / landing visitors. Returns None when no
    funnel in scope has the video snippet installed, so the UI can hide the stat.
    """
    if not scope_funnel_ids:
        return None
    start = datetime.combine(window_start, time.min)
    end = datetime.combine(window_end, time.max)
    rows = (
        db.query(Event.session_id, Event.visitor_id, Event.event_name, Event.event_metadata)
        .filter(
            Event.org_id == org_id,
            Event.funnel_id.in_(list(scope_funnel_ids)),
            Event.occurred_at >= start,
            Event.occurred_at <= end,
            real_events(),
            cast(Event.event_metadata, JSONB).has_key("watched_seconds"),
        )
        .all()
    )
    return summarize_vsl_watch(rows, visitors)


def _weekly_from_scorecard(
    weeks: List[date], values: Dict[str, List[Optional[float]]]
) -> List[Dict[str, Any]]:
    """The two graphs' weekly buckets, built from the same override-applied values as the
    scorecard grid (ad_spend, cash_collected, leads, deals_closed) instead of a second,
    override-blind pass over raw facts — so a hand-edited scorecard cell shows up here too."""
    out = []
    for i, wk in enumerate(weeks):
        spend = values["ad_spend"][i] or 0.0
        cash = values["cash_collected"][i] or 0.0
        opt_ins = int(values["leads"][i] or 0)
        closed = int(values["deals_closed"][i] or 0)
        out.append(
            {
                "week_start": wk,
                "spend_usd": round(spend, 2),
                "cash_usd": round(cash, 2),
                "opt_ins": opt_ins,
                "closed": closed,
                "cac_usd": _ratio(spend, closed) if spend else None,
            }
        )
    return out


def compute_funnel_dashboard(
    db: Session,
    org_id: uuid.UUID,
    window_start: date,
    window_end: date,
    channel: Optional[str] = None,
    funnel_id: Optional[uuid.UUID] = None,
    *,
    now: Optional[datetime] = None,
    compare: Optional[Tuple[date, date]] = None,
    utm_group_by: str = "source",
    campaign_meta_id: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Whole Funnels dashboard in one call. `channel` None/"all" | "organic" | "paid";
    `funnel_id` narrows to one funnel (implicitly paid). The money row (spend,
    CPL, CAC, ROAS, profit) is paid-only: hidden for organic, and computed over
    the paid subset when channel is "all". `utm_group_by` picks which UTM field
    the "sources" rows are grouped by: "source" | "medium" | "campaign" | "content" (ad).
    """
    now = now or datetime.now(timezone.utc)

    org_funnel_ids = {fid for (fid,) in db.query(Funnel.id).filter(Funnel.org_id == org_id).all()}
    scope_funnel_ids = {funnel_id} & org_funnel_ids if funnel_id is not None else org_funnel_ids

    facts = collect_funnel_facts(db, org_id, window_start, window_end, channel, funnel_id)
    summary = summarize_funnel_facts(facts, channel)

    # "Where it leaks" and "Is spend paying back" read the same override-applied weekly
    # values as the scorecard grid, so a hand-edited cell shows up on both graphs instead
    # of only the table.
    show_ads = channel != "organic"
    sc_weeks = scorecard_weeks(window_start, window_end)
    sc_values, sc_replaced = weekly_metric_values(
        db, org_id, sc_weeks, channel, funnel_id, scope_funnel_ids, include_ads=show_ads
    )
    summary["opt_ins"] = int(sum(v or 0 for v in sc_values["leads"]))
    summary["booked"] = int(sum(v or 0 for v in sc_values["booked_calls"]))
    summary["showed"] = int(sum(v or 0 for v in sc_values["live_calls"]))
    summary["closed"] = int(sum(v or 0 for v in sc_values["deals_closed"]))

    money: Optional[Dict[str, Any]] = None
    # The chart pairs spend against cash — like the money row, ad_spend/cash_collected
    # there are always the paid subset, even on an "all channels" view where plain
    # cash_collected (a "close"-group metric) would otherwise include organic cash
    # and read as way more than the ad spend it's plotted against.
    weekly_values = sc_values
    if channel != "organic":
        # Same override-applied basis the scorecard's economics rows use: reuse sc_values
        # outright when this view is already paid-only (channel "paid" or one funnel
        # selected implies paid); otherwise re-run paid-only, mirroring compute_scorecard's
        # own econ_bases branch, so the money row can never disagree with the grid.
        if channel == "paid" or funnel_id is not None:
            money_values = sc_values
        else:
            money_values, _ = weekly_metric_values(
                db, org_id, sc_weeks, "paid", None, scope_funnel_ids, include_ads=True
            )
            weekly_values = dict(sc_values)
            weekly_values["ad_spend"] = money_values["ad_spend"]
            weekly_values["cash_collected"] = money_values["cash_collected"]
        spend = sum(v or 0 for v in money_values["ad_spend"])
        paid_cash = sum(v or 0 for v in money_values["cash_collected"])
        paid_opt_ins = sum(v or 0 for v in money_values["leads"])
        paid_closed = sum(v or 0 for v in money_values["deals_closed"])
        has_spend = spend > 0
        # No spend logged = no cost metrics at all; a $0 CPL/CAC would read as "free leads".
        money = {
            "has_spend": has_spend,
            "spend_usd": round(spend, 2),
            "paid_cash_usd": round(paid_cash, 2),
            "cpl_usd": _ratio(spend, paid_opt_ins) if has_spend else None,
            "cac_usd": _ratio(spend, paid_closed) if has_spend else None,
            "roas": _ratio(paid_cash, spend),
            "profit_usd": round(paid_cash - spend, 2) if has_spend else None,
        }

    visitors = None if channel == "organic" else int(sum(v or 0 for v in sc_values["visitors"]))
    return {
        "window_start": window_start,
        "window_end": window_end,
        "channel": channel or "all",
        "funnel_id": funnel_id,
        "tracking": _tracking_status(db, scope_funnel_ids, now),
        # Organic has no landing page, so visitors only exist for paid/funnel scope.
        "visitors": visitors,
        "vsl_watch": _vsl_watch_time(
            db, org_id, scope_funnel_ids, window_start, window_end, visitors
        ),
        "summary": summary,
        "money": money,
        "weekly": _weekly_from_scorecard(sc_weeks, weekly_values),
        "sources": _utm_sources(db, org_id, facts, group_by=utm_group_by),
        # Sheet-style scorecard: last full week vs the average week in range.
        "scorecard": compute_scorecard(
            db,
            org_id,
            window_start,
            window_end,
            channel,
            funnel_id,
            scope_funnel_ids,
            today=now.date(),
            compare=compare,
            campaign_meta_id=campaign_meta_id,
            # Same weeks, channel, funnel and ads flag as sc_values above: reuse it.
            current_values=(sc_values, sc_replaced) if campaign_meta_id is None else None,
        ),
    }

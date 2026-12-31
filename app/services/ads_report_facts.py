"""Facts behind the daily report: database numbers only, no AI and no rendering.

Where each number comes from:
- spend, CPM, CTR, results, registrations: Meta, from the stored daily insights
- booked calls, closes, cash per ad: leads tied to an ad by their UTM (ad_attribution)
- leads and scheduled calls per ad: SweepOS when most paid leads can be tied to an ad,
  otherwise Meta's own counts, for the whole report. The report says which one it used.
- month-to-date KPIs: the whole business, with the same helpers the dashboards use

A value that cannot be known is None and shown as "-", never as 0.
"""
from __future__ import annotations

import logging
import uuid
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Sequence

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.models.meta_ad import MetaAd
from app.models.meta_ad_account import MetaAdAccount
from app.models.meta_ad_insight_daily import MetaAdInsightDaily as I
from app.models.meta_ad_set import MetaAdSet
from app.models.meta_campaign import MetaCampaign
from app.models.organization import Organization

LOG = logging.getLogger(__name__)

LEVELS = ("campaign", "adset", "ad")
_META_SUMS = ("spend_cents", "impressions", "clicks", "results")
_EVENT_SUMS = ("link_clicks", "landing_page_views", "leads", "registrations", "schedules", "messaging_conversations")
# What an ad set can be optimized for that brings in leads or sales. Results of any other goal
# (follows, reach, video views) are not leads, so they never mix with these in a total or a ranking.
_LEAD_GOALS = {"OFFSITE_CONVERSIONS", "ONSITE_CONVERSIONS", "LEAD_GENERATION", "QUALITY_LEAD", "QUALITY_CALL",
               "CONVERSATIONS", "VALUE"}
_LEAD_OBJECTIVES = {"OUTCOME_LEADS", "OUTCOME_SALES", "LEAD_GENERATION", "CONVERSIONS", "MESSAGES"}
_FUNNEL_COUNTS = ("leads", "booked_calls", "live_calls", "deals_closed", "cash_cents", "upcoming_calls")

# (key, label, lower is better). The order is the order of the report's columns.
METRICS = (
    ("cpm", "CPM", True),
    ("ctr", "CTR", False),
    ("conversion", "Conv. rate", False),
    ("cpl", "CPL", True),
    ("cost_per_registration", "Cost / reg.", True),
    ("cost_per_result", "Cost / result", True),
    ("cost_per_schedule", "Cost / call", True),
    ("cpa", "CPA", True),
)

WINDOW_DAYS = 7
TABLE_ROWS = 8
SWEEP_COVERAGE_MIN = 0.5  # share of paid leads tied to an ad before SweepOS counts are used per ad
COMPARE_MIN_SPEND_CENTS = 2000
COMPARE_MIN_SHARE = 0.05
COMPARE_MIN_EVENTS = 3  # a cost built on one or two events is luck, so it is never called best or worst
COMPARE_MIN_GAP = 1.25
OFF_SPEND_MULTIPLE = 3.0  # same bar as the kill rule in ads_signal_engine
OFF_BASELINE_MIN_CALLS = 3
ALERT_FRESH_DAYS = 3
FOLLOW_UPS_MAX = 10
GAP_MIN_RESULTS = 10
GAP_SHARE = 0.25
_REJECTED = {"DISAPPROVED", "WITH_ISSUES"}


def _div(a: Optional[float], b: Optional[float]) -> Optional[float]:
    return a / b if a is not None and b else None


def money(cents: Optional[float], currency: Optional[str] = None) -> str:
    """'$1,240', '$8.50', '-' when unknown. Cents only show on small amounts that have them."""
    if cents is None:
        return "-"
    v = cents / 100
    text = f"{abs(v):,.0f}" if abs(v) >= 100 or abs(v - round(v)) < 0.005 else f"{abs(v):,.2f}"
    cur = (currency or "USD").upper()
    return ("-" if v < 0 else "") + (f"${text}" if cur == "USD" else f"{cur} {text}")


def _pct(a: Optional[float], b: Optional[float]) -> Optional[float]:
    v = _div(a, b)
    return None if v is None else round(v * 100, 1)


def _blank() -> Dict[str, int]:
    return {k: 0 for k in _FUNNEL_COUNTS}


def _roas(cash: int, spend: int) -> Optional[float]:
    return round(cash / spend, 2) if spend else None


# ----- Meta numbers -----------------------------------------------------------------------


def _insight_sums(db: Session, org_id: uuid.UUID, tree: "Structure", start: date, end: date) -> Dict[str, Dict[str, Dict[str, Any]]]:
    """{level: {entity_id: sums}}. An event count is None if any day in the window was synced
    before that count existed, so a partial total is never shown as the total."""
    rows = db.query(
        I.level, I.entity_id,
        *(func.sum(getattr(I, k)) for k in _META_SUMS + _EVENT_SUMS),
        func.count(I.id).filter(I.link_clicks.is_(None)),
    ).filter(I.org_id == org_id, I.date >= start, I.date <= end, I.level.in_(LEVELS)).group_by(I.level, I.entity_id)
    out: Dict[str, Dict[str, Dict[str, Any]]] = {lvl: {} for lvl in LEVELS}
    keys = _META_SUMS + _EVENT_SUMS
    for level, entity_id, *values, unknown_days in rows:
        if entity_id in tree.foreign[level]:
            continue
        d = {k: (None if v is None else int(v)) for k, v in zip(keys, values)}
        for k in _META_SUMS:
            d[k] = d[k] or 0
        # Kept even when the totals below are unknown: a count from some of the days is still a sign of life.
        d["any_event"] = any(d[k] for k in ("leads", "registrations", "schedules", "messaging_conversations"))
        if unknown_days:
            for k in _EVENT_SUMS:
                d[k] = None
        d["lead_goal"] = tree.lead_goal(level, entity_id)
        d["result_spend_cents"], d["result_clicks"] = d["spend_cents"], d["link_clicks"]
        out[level][entity_id] = d
    # Meta's campaign rows count the campaign's objective (engagements, purchases), not what its ad
    # sets were bought for (messages, leads), so a campaign's results are those of its ad sets.
    sets: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for adset_id, d in out["adset"].items():
        sets[tree.adset_campaign.get(adset_id)].append(d)
    for campaign_id, d in out["campaign"].items():
        if sets.get(campaign_id):
            d.update(_lead_results(sets[campaign_id]))
    return out


def _lead_results(rows: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    """Results where they mean leads or sales, with the spend and clicks that bought them."""
    leads = [r for r in rows if r["lead_goal"]]
    clicks = [r["result_clicks"] for r in leads]
    return {"lead_goal": bool(leads), "results": sum(r["results"] for r in leads),
            "result_spend_cents": sum(r["result_spend_cents"] for r in leads),
            "result_clicks": None if None in clicks else sum(clicks)}


def _add(rows: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    rows = list(rows)
    out: Dict[str, Any] = {k: sum(r[k] for r in rows) for k in _META_SUMS}
    for k in _EVENT_SUMS:
        out[k] = None if any(r[k] is None for r in rows) else sum(r[k] for r in rows)
    return {**out, **_lead_results(rows)}


def metrics_for(meta: Dict[str, Any], counts: Optional[Dict[str, int]], source: str) -> Dict[str, Any]:
    """The compared metrics for one row, plus the count behind each cost."""
    spend = meta["spend_cents"]
    c = counts or _blank()
    leads = c["leads"] if source == "sweep" else meta["leads"]
    calls = c["booked_calls"] if source == "sweep" else meta["schedules"]
    conversion = _pct(meta["results"], meta.get("result_clicks", meta["link_clicks"]))
    events = {
        "cpl": leads,
        "cost_per_registration": meta["registrations"],
        "cost_per_result": meta["results"],
        "cost_per_schedule": calls,
        "cpa": c["deals_closed"] if counts is not None else None,
    }
    values: Dict[str, Any] = {
        "cpm": _div(spend * 1000, meta["impressions"]),
        "ctr": round(meta["clicks"] / meta["impressions"] * 100, 2) if meta["impressions"] else None,
        # Over 100% means the result is not something that follows a click (engagement, views).
        "conversion": conversion if conversion is not None and conversion <= 100 else None,
    }
    for key, n in events.items():
        cost = meta.get("result_spend_cents", spend) if key == "cost_per_result" else spend
        values[key] = _div(cost, n) if cost else None
    return {"values": values, "events": events, "lead_goal": meta.get("lead_goal", True)}


def mark_best_worst(rows: List[Dict[str, Any]]) -> None:
    """Flags the best and worst row per metric, only among rows with enough spend and events."""
    total = sum(r["spend_cents"] for r in rows)
    floor = max(COMPARE_MIN_SPEND_CENTS, total * COMPARE_MIN_SHARE)
    for r in rows:
        r["marks"] = {}
    for key, _label, lower_better in METRICS:
        able = []
        for r in rows:
            n = r["events"].get(key)
            if r["values"].get(key) is None or r["spend_cents"] < floor:
                continue
            if key in ("conversion", "cost_per_result") and not r["lead_goal"]:
                continue
            if key in r["events"] and (n or 0) < COMPARE_MIN_EVENTS:
                continue
            able.append(r)
        if len(able) < 2:
            continue
        able.sort(key=lambda r: r["values"][key], reverse=not lower_better)
        best, worst = able[0], able[-1]
        hi, lo = max(best["values"][key], worst["values"][key]), min(best["values"][key], worst["values"][key])
        if hi > 0 and hi >= lo * COMPARE_MIN_GAP:
            best["marks"][key], worst["marks"][key] = "best", "worst"


# ----- Sales numbers per ad ---------------------------------------------------------------


class Structure:
    """Names, statuses and the ad -> ad set -> campaign tree for one org."""

    def __init__(self, db: Session, org_id: uuid.UUID, account_id: uuid.UUID):
        ads: List[MetaAd] = db.query(MetaAd).filter(MetaAd.org_id == org_id).all()
        adsets: List[MetaAdSet] = db.query(MetaAdSet).filter(MetaAdSet.org_id == org_id).all()
        campaigns: List[MetaCampaign] = db.query(MetaCampaign).filter(MetaCampaign.org_id == org_id).all()
        # Switching accounts leaves the old one's rows behind; they stay out of every number.
        old = {c.id for c in campaigns if c.ad_account_id != account_id}
        old_sets = {a.id for a in adsets if a.campaign_id in old}
        self.foreign: Dict[str, set] = {
            "campaign": {c.meta_campaign_id for c in campaigns if c.id in old},
            "adset": {a.meta_adset_id for a in adsets if a.id in old_sets},
            "ad": {a.meta_ad_id for a in ads if a.ad_set_id in old_sets},
        }
        campaigns = [c for c in campaigns if c.id not in old]
        adsets = [a for a in adsets if a.id not in old_sets]
        self.ads = [a for a in ads if a.ad_set_id not in old_sets]
        self.rows: Dict[str, Dict[str, Any]] = {
            "campaign": {c.meta_campaign_id: c for c in campaigns},
            "adset": {a.meta_adset_id: a for a in adsets},
            "ad": {a.meta_ad_id: a for a in self.ads},
        }
        campaign_ids = {c.id: c.meta_campaign_id for c in campaigns}
        adset_ids = {a.id: a.meta_adset_id for a in adsets}
        self.adset_campaign = {a.meta_adset_id: campaign_ids.get(a.campaign_id) for a in adsets}
        self.ad_adset = {a.meta_ad_id: adset_ids.get(a.ad_set_id) for a in self.ads}

    def name(self, level: str, entity_id: Optional[str]) -> str:
        row = self.rows[level].get(entity_id)
        fallback = {"campaign": "Campaign", "adset": "Ad set", "ad": "Ad"}[level]
        return " ".join((getattr(row, "name", None) or f"{fallback} {entity_id}").split())

    def campaign_of(self, level: str, entity_id: str) -> Optional[str]:
        if level == "campaign":
            return entity_id
        adset = entity_id if level == "adset" else self.ad_adset.get(entity_id)
        return self.adset_campaign.get(adset)

    def lead_goal(self, level: str, entity_id: str) -> bool:
        """Whether its results are leads or sales. Unknown goals count as yes."""
        campaign = self.campaign_of(level, entity_id)
        if level == "campaign":
            sets = [self.rows["adset"][a] for a, c in self.adset_campaign.items() if c == entity_id]
        else:
            row = self.rows["adset"].get(entity_id if level == "adset" else self.ad_adset.get(entity_id))
            sets = [row] if row is not None else []
        goals = {(s.optimization_goal or "").upper() for s in sets} - {""}
        if goals:
            return bool(goals & _LEAD_GOALS)
        objective = (getattr(self.rows["campaign"].get(campaign), "objective", None) or "").upper()
        return not objective or objective in _LEAD_OBJECTIVES

    def active(self, level: str, entity_id: str) -> bool:
        from app.services.ads_signal_engine import _delivering

        row = self.rows[level].get(entity_id)
        if row is None or (row.effective_status or "").upper() in _REJECTED:
            return False
        if not _delivering(row.effective_status):
            return False
        # A light sync refreshes ad sets but not ads, so a paused ad set has to speak for its ads.
        if level == "ad" and self.ad_adset.get(entity_id) and not self.active("adset", self.ad_adset[entity_id]):
            return False
        parent = self.campaign_of(level, entity_id)
        return level == "campaign" or parent is None or self.active("campaign", parent)

    def daily_budget(self, level: str, entity_id: str) -> Optional[int]:
        """What Meta may spend per day on it: its own budget, or for a campaign without one,
        its running ad sets' budgets. None when the budget sits higher up."""
        row = self.rows[level].get(entity_id)
        own = getattr(row, "daily_budget_cents", None)
        if own or level != "campaign":
            return int(own) if own else None
        budgets = [
            int(self.rows["adset"][a].daily_budget_cents or 0)
            for a, c in self.adset_campaign.items() if c == entity_id and self.active("adset", a)
        ]
        return sum(budgets) or None


def attribute(db: Session, org_id: uuid.UUID, tree: Structure, start: date, end: date) -> Dict[str, Any]:
    """Paid leads, calls, closes and cash in the window, per ad, ad set and campaign."""
    from app.models.client import Client
    from app.models.client_checkin import ClientCheckIn
    from app.services.ad_attribution import AdResolver
    from app.services.date_window import org_tz, window_from_dates
    from app.services.kpi_integration_sync import collect_funnel_facts

    tz = org_tz(db, org_id)
    facts = collect_funnel_facts(db, org_id, start, end, "paid", None, tz=tz)
    # Calls on the calendar after the window: not held yet, but the ad did book them.
    window_end = window_from_dates(end, end, tz)[1].replace(tzinfo=timezone.utc)
    upcoming = {cid for (cid,) in db.query(ClientCheckIn.client_id).join(Client, Client.id == ClientCheckIn.client_id).filter(
        ClientCheckIn.org_id == org_id, Client.org_id == org_id, Client.source_channel == "paid",
        ClientCheckIn.is_sales_call.is_(True), ClientCheckIn.cancelled.is_(False),
        ClientCheckIn.start_time >= window_end).distinct()} - set(facts.booked)
    ids = upcoming | set(facts.opt_ins) | set(facts.booked) | set(facts.showed) | set(facts.closed)
    ids |= {cid for cid, _ts, _c in facts.cash if cid}
    resolver = AdResolver(tree.ads)
    ad_of: Dict[uuid.UUID, str] = {}
    if ids:
        for cid, meta in db.query(Client.id, Client.meta).filter(Client.org_id == org_id, Client.id.in_(list(ids))):
            prospect = meta.get("prospect") if isinstance(meta, dict) else None
            ad_id = resolver.resolve(prospect.get("utm") if isinstance(prospect, dict) else None)
            if ad_id:
                ad_of[cid] = ad_id

    by: Dict[str, Dict[str, Dict[str, int]]] = {lvl: defaultdict(_blank) for lvl in LEVELS}
    total = _blank()
    tied = _blank()

    def add(cid: Optional[uuid.UUID], key: str, n: int = 1) -> None:
        total[key] += n
        ad_id = ad_of.get(cid) if cid else None
        if not ad_id:
            return
        tied[key] += n
        by["ad"][ad_id][key] += n
        adset = tree.ad_adset.get(ad_id)
        if adset:
            by["adset"][adset][key] += n
        campaign = tree.campaign_of("ad", ad_id)
        if campaign:
            by["campaign"][campaign][key] += n

    for cid in facts.opt_ins:
        add(cid, "leads")
    for cid in facts.booked:
        add(cid, "booked_calls")
    for cid in upcoming:
        add(cid, "upcoming_calls")
    for cid in facts.showed:
        add(cid, "live_calls")
    for cid in facts.closed:
        add(cid, "deals_closed")
    for cid, _ts, cents in facts.cash:
        add(cid, "cash_cents", cents or 0)
    return {"by": by, "total": total, "tied": tied, "ad_of": ad_of, "facts": facts}


# ----- sections ---------------------------------------------------------------------------


def _comparison(tree: Structure, sums: Dict[str, Dict[str, Dict[str, Any]]], attr: Dict[str, Any],
                source: str) -> List[Dict[str, Any]]:
    out = []
    # Deals are only credited to a row when leads can be tied to ads at all.
    has_ties = bool(attr["ad_of"])
    for level in LEVELS:
        rows = []
        for entity_id, meta in sums[level].items():
            if not meta["spend_cents"]:
                continue
            counts = attr["by"][level].get(entity_id, _blank()) if has_ties else None
            rows.append({"id": entity_id, "name": tree.name(level, entity_id),
                         "active": tree.active(level, entity_id), "spend_cents": meta["spend_cents"],
                         **metrics_for(meta, counts, source)})
        rows.sort(key=lambda r: -r["spend_cents"])
        mark_best_worst(rows)
        rest = rows[TABLE_ROWS:]
        out.append({"level": level, "rows": rows[:TABLE_ROWS], "more": len(rest),
                    "more_spend_cents": sum(r["spend_cents"] for r in rest)})
    return out


def _campaign_lines(tree: Structure, launch: Dict[str, Any], attr: Dict[str, Any],
                    yesterday: Dict[str, Any]) -> List[Dict[str, Any]]:
    lines = []
    for cid, meta in launch["campaign"].items():
        spend = meta["spend_cents"]
        if not spend:
            continue
        counts = attr["by"]["campaign"].get(cid, _blank())
        found = [(meta[k] or 0, label) for k, label in (
            ("messaging_conversations", "DMs"), ("registrations", "registrations"), ("leads", "leads"))]
        n, label = max(found, key=lambda x: x[0])
        cost_of = spend
        # More results than any one kind: it was bought for something else, or for several kinds at once.
        if not n or (meta["lead_goal"] and meta["results"] > n):
            n, label, cost_of = meta["results"], "results", meta["result_spend_cents"]
        if not meta["lead_goal"]:
            n, label = 0, "results"  # its results are follows or views, so a cost each would mislead
        lines.append({
            "id": cid, "name": tree.name("campaign", cid), "spend_cents": spend, "events": n, "event_label": label,
            "cost_cents": _div(cost_of, n), "lead_goal": meta["lead_goal"],
            "calls": counts["booked_calls"], "upcoming": counts["upcoming_calls"], "closes": counts["deals_closed"],
            "cash_cents": counts["cash_cents"],
            "roas": _roas(counts["cash_cents"], spend) if attr["ad_of"] else None,
            "delivering": tree.active("campaign", cid) and bool(yesterday["campaign"].get(cid, {}).get("spend_cents")),
        })
    lines.sort(key=lambda x: -x["spend_cents"])
    return lines


def _daily_cost(tree: Structure, level: str, entity_id: str, week: Dict[str, Any]) -> int:
    budget = tree.daily_budget(level, entity_id)
    return budget if budget else round(week[level].get(entity_id, {}).get("spend_cents", 0) / WINDOW_DAYS)


def turn_off(tree: Structure, launch: Dict[str, Any], week: Dict[str, Any], attr: Dict[str, Any],
             call_target: Optional[int], call_label: str, result_target: Optional[int],
             kill_alerts: Dict[str, str]) -> List[Dict[str, Any]]:
    """What to switch off, broadest level first; anything inside a flagged item is not repeated.
    "Leads but no calls" is only judged against a cost per call, never a cost per lead."""
    out: List[Dict[str, Any]] = []
    flagged: set = set()

    def covered(level: str, eid: str) -> bool:
        if tree.campaign_of(level, eid) in flagged:
            return True
        return level == "ad" and tree.ad_adset.get(eid) in flagged

    for level in LEVELS:
        for eid, meta in sorted(launch[level].items(), key=lambda x: -x[1]["spend_cents"]):
            spend = meta["spend_cents"]
            if not tree.active(level, eid) or not week[level].get(eid, {}).get("spend_cents") or covered(level, eid):
                continue
            c = attr["by"][level].get(eid, _blank())
            if c["deals_closed"] or c["cash_cents"] or c["booked_calls"] or c["upcoming_calls"]:
                continue
            if not meta["lead_goal"]:
                continue  # bought for follows or reach, so having no leads is not a failure
            why = None
            # Its leads are tracked, so "no calls" is a finding and not a tracking gap.
            if c["leads"] and call_target and spend >= OFF_SPEND_MULTIPLE * call_target:
                why = (f"{c['leads']} lead{'s' if c['leads'] != 1 else ''} and not one call, "
                       f"at {spend / call_target:.1f}x {call_label}")
            elif not c["leads"] and not meta["results"] and not meta["any_event"]:
                bar, label = (result_target, "the target cost per result") if result_target else (call_target, call_label)
                if bar and spend >= OFF_SPEND_MULTIPLE * bar:
                    why = f"no results tracked at all, at {spend / bar:.1f}x {label}"
            if why is None and level == "ad" and eid in kill_alerts:
                why = kill_alerts[eid]
            if why is None:
                continue
            flagged.add(eid)
            out.append({"level": level, "id": eid, "name": tree.name(level, eid), "spend_cents": spend,
                        "calls": c["booked_calls"], "cash_cents": c["cash_cents"], "why": why,
                        "per_day_cents": _daily_cost(tree, level, eid, week)})
    return out


def scale(tree: Structure, launch: Dict[str, Any], week: Dict[str, Any], attr: Dict[str, Any],
          min_roas: Optional[float], ready_alerts: Dict[str, str], off: Sequence[Dict[str, Any]],
          currency: Optional[str] = None) -> Dict[str, Any]:
    off_ids = {x["id"] for x in off}
    picks, running = [], []
    for eid, meta in launch["adset"].items():
        if (not tree.active("adset", eid) or not week["adset"].get(eid, {}).get("spend_cents")
                or eid in off_ids or tree.campaign_of("adset", eid) in off_ids):
            continue
        c = attr["by"]["adset"].get(eid, _blank())
        roas = _roas(c["cash_cents"], meta["spend_cents"]) or 0
        row = {"level": "adset", "id": eid, "name": tree.name("adset", eid), "spend_cents": meta["spend_cents"],
               "calls": c["booked_calls"], "closes": c["deals_closed"], "roas": roas, "results": meta["results"],
               "cost_per_result": _div(meta["spend_cents"], meta["results"]) if meta["lead_goal"] else None}
        running.append(row)
        learning = (tree.rows["adset"][eid].learning_stage or "").upper() == "LEARNING"
        if eid in ready_alerts:
            picks.append({**row, "why": ready_alerts[eid]})
        elif c["deals_closed"] >= 2 and min_roas and roas >= min_roas and not learning:
            picks.append({**row, "why": f"{c['deals_closed']} closes at {roas:.2f}x, above your {min_roas:.2f}x minimum"})
    picks.sort(key=lambda r: (-r["roas"], -r["calls"]))
    if picks:
        return {"picks": picks[:3], "note": None}
    if not running:
        return {"picks": [], "note": "None: no ad set is running."}
    first = min(running, key=lambda r: (-r["roas"], -r["calls"], r["cost_per_result"] or float("inf")))
    if first["roas"]:
        lead = f"at {first['roas']:.2f}x with {first['closes']} close{'s' if first['closes'] != 1 else ''}"
    elif first["calls"]:
        lead = f"with {first['calls']} call{'s' if first['calls'] != 1 else ''} booked and no close yet"
    elif first["cost_per_result"]:
        lead = f"at {money(first['cost_per_result'], currency)} per result and no calls tied to it yet"
    else:
        return {"picks": [], "note": "None yet: no running ad set has a result to build on."}
    return {"picks": [], "note": "None yet: no ad set has enough steady results or closes to add budget safely. "
                                 f"First in line: {first['name']}, {lead}."}


def _alerts(db: Session, org_id: uuid.UUID, now: datetime, currency: Optional[str]) -> Dict[str, Dict[str, str]]:
    from app.models.meta_ad_alert import MetaAdAlert

    out: Dict[str, Dict[str, str]] = {"no_result_kill": {}, "scale_ready": {}}
    for a in db.query(MetaAdAlert).filter(
        MetaAdAlert.org_id == org_id, MetaAdAlert.status.in_(("open", "acknowledged")),
        MetaAdAlert.alert_type.in_(tuple(out)),
        MetaAdAlert.last_evaluated_at >= now.replace(tzinfo=timezone.utc) - timedelta(days=ALERT_FRESH_DAYS),
    ):
        snap = a.metrics_snapshot or {}
        if a.alert_type == "scale_ready" and snap.get("results_7") and snap.get("cpr_cents"):
            text = (f"{snap['results_7']} results in 7 days at a steady {money(snap['cpr_cents'], currency)} each"
                    f"; raise its budget about {snap.get('step_pct') or 20}%")
        else:
            text = str(snap.get("evidence") or "flagged by the ad rules")
        out[a.alert_type][a.entity_id] = text
    return out


def _calls_on(db: Session, org: Organization, day: date, ad_of, tree: Optional[Structure]) -> Dict[str, Any]:
    """Every sales call on one org-local day, with who did not show and what backs that up."""
    from app.models.client import Client
    from app.models.client_checkin import ClientCheckIn
    from app.models.fathom_call_record import FathomCallRecord
    from app.services.date_window import org_tz, window_from_dates
    from app.services.lead_contact import load_contacts

    tz = org_tz(db, org.id)
    lo, hi = (d.replace(tzinfo=timezone.utc) for d in window_from_dates(day, day, tz))
    seen, calls = set(), []
    for c in db.query(ClientCheckIn).filter(
        ClientCheckIn.org_id == org.id, ClientCheckIn.is_sales_call.is_(True), ClientCheckIn.cancelled.is_(False),
        ClientCheckIn.start_time >= lo, ClientCheckIn.start_time < hi,
    ).order_by(ClientCheckIn.start_time):
        if (c.client_id, c.start_time) in seen:
            continue  # the same event synced from two calendars
        seen.add((c.client_id, c.start_time))
        calls.append(c)
    missed = [c for c in calls if c.no_show]
    ids = {c.client_id for c in missed}
    contacts = load_contacts(db, org.id, ids)
    channels = dict(db.query(Client.id, Client.source_channel).filter(
        Client.org_id == org.id, Client.id.in_({c.client_id for c in calls}))) if calls else {}
    recordings: Dict[uuid.UUID, List[datetime]] = defaultdict(list)
    uses_fathom = False
    if missed:
        uses_fathom = db.query(FathomCallRecord.id).filter(FathomCallRecord.org_id == org.id).first() is not None
        for cid, at in db.query(FathomCallRecord.client_id, FathomCallRecord.meeting_at).filter(
            FathomCallRecord.org_id == org.id, FathomCallRecord.client_id.in_(ids),
            FathomCallRecord.meeting_at >= lo - timedelta(hours=3), FathomCallRecord.meeting_at < hi + timedelta(hours=3),
        ):
            recordings[cid].append(at)
    no_shows = []
    for c in missed:
        note = None
        if uses_fathom:
            near = any(abs(at - c.start_time) <= timedelta(hours=2) for at in recordings.get(c.client_id, []))
            note = ("Fathom has a recording around this time, so check it" if near else "no Fathom recording")
        contact = contacts.get(c.client_id)
        ad_id = ad_of.get(c.client_id)
        no_shows.append({
            "client_id": str(c.client_id), "name": contact.name if contact else (c.attendee_name or "Unnamed lead"),
            "time": c.start_time.astimezone(tz).strftime("%I:%M %p").lstrip("0"), "note": note,
            "ad": tree.name("ad", ad_id) if ad_id else None,
        })
    showed = sum(1 for c in calls if c.completed and not c.no_show)
    return {"booked": len(calls), "showed": showed, "no_show": len(missed),
            "unmarked": len(calls) - showed - len(missed),
            "from_ads": sum(1 for c in calls if channels.get(c.client_id) == "paid"), "no_shows": no_shows}


def _closes(db: Session, org_id: uuid.UUID, attr: Dict[str, Any], tree: Structure, day: date) -> Dict[str, Any]:
    from app.models.client import Client
    from app.services.lead_contact import load_contacts

    facts = attr["facts"]
    cash: Dict[Any, int] = defaultdict(int)
    for cid, _ts, cents in facts.cash:
        cash[cid] += cents or 0
    ordered = sorted(facts.closed.items(), key=lambda x: x[1], reverse=True)
    shown = ordered[:10]
    contacts = load_contacts(db, org_id, [cid for cid, _ in shown])
    offers = dict(db.query(Client.id, Client.offer_enrollment).filter(
        Client.org_id == org_id, Client.id.in_([cid for cid, _ in shown]))) if shown else {}
    items = []
    for cid, on in shown:
        ad_id = attr["ad_of"].get(cid)
        offer = offers.get(cid)
        offer = offer.get("name_snapshot") if isinstance(offer, dict) else None
        items.append({"client_id": str(cid), "name": contacts[cid].name if cid in contacts else "Unnamed client",
                      "date": on.isoformat(), "new": on >= day, "cash_cents": cash.get(cid, 0),
                      "offer": str(offer)[:80] if offer else None, "ad": tree.name("ad", ad_id) if ad_id else None})
    return {"items": items, "total": len(ordered)}


def _lead_quality(db: Session, org_id: uuid.UUID, attr: Dict[str, Any], tree: Structure,
                  spend_cents: int) -> Dict[str, Any]:
    """Paid leads who opted in during the window, scored as on the pipeline board."""
    from app.models.client import Client
    from app.models.client_checkin import ClientCheckIn

    ids = list(attr["facts"].opt_ins)
    if not ids:
        return {"total": 0}
    booked = {cid for (cid,) in db.query(ClientCheckIn.client_id).filter(
        ClientCheckIn.org_id == org_id, ClientCheckIn.client_id.in_(ids),
        ClientCheckIn.is_sales_call.is_(True), ClientCheckIn.cancelled.is_(False)).distinct()}

    def blank() -> Dict[str, int]:
        return {"total": 0, "high": 0, "medium": 0, "low": 0, "unscored": 0, "booked": 0, "reachable": 0}

    total, groups = blank(), defaultdict(blank)
    for c in db.query(Client).filter(Client.org_id == org_id, Client.id.in_(ids)):
        pin = (c.lead_priority_override or "").strip().lower()
        band = pin if pin in ("high", "low") else (c.lead_score_band or "unscored")
        band = band if band in ("high", "medium", "low") else "unscored"
        ad_id = attr["ad_of"].get(c.id)
        for bucket in (total, groups[tree.campaign_of("ad", ad_id) if ad_id else None]):
            bucket["total"] += 1
            bucket[band] += 1
            bucket["booked"] += c.id in booked
            bucket["reachable"] += bool(c.phone or c.instagram)
    by_campaign = [
        {"name": tree.name("campaign", cid) if cid else "Ad not known", **g}
        for cid, g in sorted(groups.items(), key=lambda x: (x[0] is None, -x[1]["total"]))]
    return {**total, "booked_pct": _pct(total["booked"], total["total"]),
            "high_pct": _pct(total["high"], total["total"]),
            "cost_per_high_cents": _div(spend_cents, total["high"]) if spend_cents else None,
            "by_campaign": by_campaign[:6]}


def _follow_ups(db: Session, org_id: uuid.UUID, attr: Optional[Dict[str, Any]], tree: Optional[Structure],
                day: date, now: datetime, high_only: bool) -> Dict[str, Any]:
    """New ad leads with no call yet, then the pipeline's follow-ups and quiet high-score leads."""
    from app.models.client import Client
    from app.models.client_checkin import ClientCheckIn
    from app.services import org_report_facts as F
    from app.services.date_window import org_tz
    from app.services.lead_contact import load_contacts

    tz = org_tz(db, org_id)
    out: List[Dict[str, Any]] = []
    opted = attr["facts"].opt_ins if attr else {}
    if opted:
        with_call = db.query(ClientCheckIn.client_id).filter(
            ClientCheckIn.org_id == org_id, ClientCheckIn.is_sales_call.is_(True),
            ClientCheckIn.cancelled.is_(False), ClientCheckIn.client_id.in_(list(opted)))
        fresh = db.query(Client).filter(
            Client.org_id == org_id, Client.id.in_(list(opted)), Client.lifecycle_state == "engaged",
            Client.id.notin_(with_call),
            func.coalesce(func.lower(Client.lead_priority_override), "") != "low",
        ).all()
        fresh.sort(key=lambda c: (-(c.lead_score or 0), -opted[c.id].timestamp()))
        contacts = load_contacts(db, org_id, [c.id for c in fresh])
        for c in fresh:
            k = contacts[c.id]
            ad_id = attr["ad_of"].get(c.id)
            out.append({"client_id": str(c.id), "name": k.name, "email": k.email, "phone": k.phone,
                        "instagram": k.instagram, "score": c.lead_score, "ad": tree.name("ad", ad_id) if ad_id else None,
                        "why": f"opted in {F.fmt_day(opted[c.id].astimezone(tz).date())}, no call booked"})
    n_fresh = len(out)
    # Half the list each at most, so neither kind crowds out the other.
    # Up to today: a card that moved this morning, or last night by UTC, is due now.
    section = F.leads_section(db, org_id, F.Period(day - timedelta(days=WINDOW_DAYS - 1), day + timedelta(days=1)),
                              now=now, high_only=high_only)
    known = {x["client_id"] for x in out}
    others = [
        {"client_id": f.data["client_id"], "name": f.data["name"], "email": f.data.get("email"),
         "phone": f.data.get("phone"), "instagram": f.data.get("instagram"), "score": f.data.get("lead_score"),
         "ad": None, "why": f.data["why"]}
        for f in section.facts if f.data["client_id"] not in known]
    half = FOLLOW_UPS_MAX // 2
    keep_fresh = min(n_fresh, max(half, FOLLOW_UPS_MAX - len(others)))
    keep_others = FOLLOW_UPS_MAX - keep_fresh
    return {"items": out[:keep_fresh] + others[:keep_others],
            "more": max(0, n_fresh - keep_fresh) + max(0, len(others) - keep_others) + section.extra.get("more", 0)}


def month_to_date(db: Session, org: Organization, day: date, tree: Optional[Structure]) -> Dict[str, Any]:
    """Whole-business KPIs from the 1st through yesterday (the full month when today is the 1st)."""
    from app.api import finances as fin
    from app.models.event import Event
    from app.models.funnel import Funnel
    from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
    from app.services.date_window import org_tz, window_from_dates
    from app.services.kpi_integration_sync import compute_sales_call_rates_for_window, org_conversion_dates, rate_pct
    from app.services.kpi_org_totals import fold_org_daily_totals

    start = day.replace(day=1)
    tz = org_tz(db, org.id)
    lo, hi = window_from_dates(start, day, tz)
    last = hi - timedelta(microseconds=1)  # the finance helpers include their end
    with fin.payment_rows_memo(db):
        cash = fin._manual_cents_since(db, org.id, lo, last)
        if fin.check_stripe_connected(db, org.id):
            cash += fin._stripe_succeeded_cents_since(db, org.id, lo, last)
        if fin._whop_connected(db, org.id):
            cash += fin._whop_paid_cents_since(db, org.id, lo, last)
        new_cents, new_orders = fin._first_time_order_value_since(db, org.id, lo, last)
    spend = int(db.query(func.coalesce(func.sum(I.spend_cents), 0)).filter(
        I.org_id == org.id, I.level == "campaign", I.date >= start, I.date <= day,
        I.entity_id.notin_(tree.foreign["campaign"])).scalar() or 0) if tree else 0
    # The shared helper places closes by UTC day, which drops the 1st for an org west of UTC. Count them
    # by org day here, with its rule of at most one close per call taken.
    rates = compute_sales_call_rates_for_window(db, org.id, lo, hi, conversion_dates={})
    taken = rates["sales_calls_taken"]
    closed = min(sum(start <= d <= day for d in org_conversion_dates(db, org.id, tz).values()), taken)
    funnels = db.query(Funnel.id).filter(Funnel.org_id == org.id)
    visitors = int(db.query(func.count(func.distinct(Event.visitor_id))).filter(
        Event.org_id == org.id, Event.funnel_id.in_(funnels), Event.visitor_id.isnot(None),
        Event.occurred_at >= lo, Event.occurred_at < hi).scalar() or 0)
    convos = sum(int(d.new_conversations or 0) for d in fold_org_daily_totals(
        db.query(OrgKpiDailyEntry).filter(
            OrgKpiDailyEntry.org_id == org.id, OrgKpiDailyEntry.entry_date >= start,
            OrgKpiDailyEntry.entry_date <= day).all()))
    booked = rates["sales_calls_booked"]
    conversion = _pct(booked, visitors + convos)
    return {
        "start": start.isoformat(), "end": day.isoformat(), "cash_cents": cash, "spend_cents": spend,
        "roas": _roas(cash, spend), "aov_cents": _div(new_cents, new_orders), "new_orders": new_orders,
        "visitors": visitors, "conversations": convos, "booked": booked,
        "conversion_pct": conversion if conversion is not None and conversion <= 100 else None,
        "taken": taken, "closed": closed,
        "show_up_pct": rates["show_up_rate_pct"], "close_pct": rate_pct(closed, taken),
    }


# ----- the whole report -------------------------------------------------------------------


def account_for(db: Session, org_id: uuid.UUID) -> Optional[MetaAdAccount]:
    """The org's connected ad account. One per org; the connection names it if older rows remain."""
    from app.services.meta_ads_client import get_meta_ads_token

    token = get_meta_ads_token(db, org_id)
    if token is None or not token.account_id:
        return None
    rows = db.query(MetaAdAccount).filter(MetaAdAccount.org_id == org_id).all()
    want = str(token.account_id).removeprefix("act_")
    return next((r for r in rows if str(r.meta_ad_account_id).removeprefix("act_") == want), None)


def build_facts(db: Session, org: Organization, report_date: date, *, now: datetime,
                high_only: bool = False) -> Dict[str, Any]:
    """Everything the report shows, as plain JSON. `has_ads` says whether the ad parts are in it:
    they need a connected account that spent in the last 7 days."""
    account = account_for(db, org.id)
    day = report_date - timedelta(days=1)
    tree = Structure(db, org.id, account.id) if account else None
    ads, attr, attr_week = _ads_facts(db, org, account, tree, day, now) if account else (None, None, None)
    return {
        "report_date": report_date.isoformat(), "day": day.isoformat(),
        "currency": account.currency if account else None,
        "synced_at": at.isoformat() if account and (at := account.full_synced_at or account.last_synced_at) else None,
        "ads_connected": account is not None,
        "has_ads": ads is not None,
        **(ads or {}),
        "calls_yesterday": _calls_on(db, org, day, attr["ad_of"] if attr else {}, tree),
        "follow_ups": _follow_ups(db, org.id, attr_week, tree, day, now, high_only),
        "month": month_to_date(db, org, day, tree),
    }


def has_anything(f: Dict[str, Any]) -> bool:
    """False for an org with no recent ads, calls, leads to chase or activity this month."""
    month = f["month"]
    return bool(f["has_ads"] or f["calls_yesterday"]["booked"] or f["follow_ups"]["items"] or any(
        month[k] for k in ("cash_cents", "spend_cents", "visitors", "conversations", "booked", "taken", "closed")))


def _ads_facts(db: Session, org: Organization, account: MetaAdAccount, tree: Structure, day: date, now: datetime):
    """(the ad parts, sales since launch, sales this week), or Nones without spend in the last 7 days."""
    from app.services.ads_targets import effective_targets

    week_start = day - timedelta(days=WINDOW_DAYS - 1)
    week = _insight_sums(db, org.id, tree, week_start, day)
    if not sum(r["spend_cents"] for r in week["campaign"].values()):
        return None, None, None
    first = db.query(func.min(I.date)).filter(
        I.org_id == org.id, I.level == "campaign", I.spend_cents > 0,
        I.entity_id.notin_(tree.foreign["campaign"])).scalar()
    launch = _insight_sums(db, org.id, tree, first, day)
    prior = _insight_sums(db, org.id, tree, week_start - timedelta(days=WINDOW_DAYS), week_start - timedelta(days=1))
    yday = _insight_sums(db, org.id, tree, day, day)
    attr = attribute(db, org.id, tree, first, day)
    attr_week = attribute(db, org.id, tree, week_start, day)
    attr_prior = attribute(db, org.id, tree, week_start - timedelta(days=WINDOW_DAYS), week_start - timedelta(days=1))
    attr_day = attribute(db, org.id, tree, day, day)

    paid_leads = attr["total"]["leads"]
    source = "sweep" if paid_leads and attr["tied"]["leads"] / paid_leads >= SWEEP_COVERAGE_MIN else "meta"
    total = _add(launch["campaign"].values())
    spend, cash, calls = total["spend_cents"], attr["total"]["cash_cents"], attr["total"]["booked_calls"]

    targets = effective_targets(db, org.id, account)
    target = targets.get("target_cpr_cents")
    # The planner's and the business numbers' target is per booked call; a typed one is per result.
    per_call = target if targets.get("target_cpr_source") in ("planner", "business_numbers") else None
    per_result = None if per_call else target
    call_label = "the target cost per call"
    if not per_call:
        # No target set: judge against the campaigns that do get calls. Averaging in the ones
        # that do not would raise the bar with every dollar they waste.
        booking = {cid: c["booked_calls"] for cid, c in attr["by"]["campaign"].items() if c["booked_calls"]}
        if sum(booking.values()) >= OFF_BASELINE_MIN_CALLS:
            booking_spend = sum(launch["campaign"].get(cid, {}).get("spend_cents", 0) for cid in booking)
            per_call = round(booking_spend / sum(booking.values())) or None
            call_label = "what a call costs in the campaigns that book them"
    alerts = _alerts(db, org.id, now, account.currency)
    off = turn_off(tree, launch, week, attr, per_call, call_label, per_result, alerts["no_result_kill"])
    off_ids = {x["id"] for x in off}
    campaigns = _campaign_lines(tree, launch, attr, yday)

    account_row = {
        name: metrics_for(_add(s["campaign"].values()), a["total"], source) | {
            "spend_cents": sum(r["spend_cents"] for r in s["campaign"].values())}
        for name, s, a in (("yesterday", yday, attr_day), ("week", week, attr_week), ("prior", prior, attr_prior))}
    week_spend = account_row["week"]["spend_cents"]
    return {
        "since": first.isoformat(),
        "source": source,
        # Meta counts far more results than there are ad leads here: calls and cash are undercounted.
        "tracking_gap": {"leads": paid_leads, "results": total["results"]}
        if total["results"] >= GAP_MIN_RESULTS and paid_leads < total["results"] * GAP_SHARE else None,
        "scoreboard": {
            "cash_cents": cash, "spend_cents": spend, "roas": _roas(cash, spend),
            "tied_cash_cents": attr["tied"]["cash_cents"],
            "spend_yesterday_cents": account_row["yesterday"]["spend_cents"],
            "daily_budget_cents": sum(
                tree.daily_budget("campaign", cid) or 0 for cid in tree.rows["campaign"]
                if tree.active("campaign", cid) and any(
                    c == cid and tree.active("adset", a) for a, c in tree.adset_campaign.items())),
            "calls": calls, "upcoming": attr["total"]["upcoming_calls"],
            "showed": attr["total"]["live_calls"], "closed": attr["total"]["deals_closed"],
            "cost_per_call_cents": _div(spend, calls),
            "show_pct": _pct(attr["total"]["live_calls"], calls),
            # None when leads closed without a call: more closes than calls is not a rate.
            "close_pct": _pct(attr["total"]["deals_closed"], attr["total"]["live_calls"])
            if attr["total"]["deals_closed"] <= attr["total"]["live_calls"] else None,
        },
        "account": account_row,
        "levels": _comparison(tree, week, attr_week, source),
        "closes": _closes(db, org.id, attr, tree, day),
        "campaigns": campaigns,
        "scale": scale(tree, launch, week, attr, targets.get("min_roas"), alerts["scale_ready"], off, account.currency),
        "turn_off": off,
        "has_target": bool(per_call or per_result),
        "staying_on": [c for c in campaigns if c["delivering"] and c["id"] not in off_ids][:4],
        "rejected": sorted(tree.name("ad", a.meta_ad_id) for a in tree.ads
                           if (a.effective_status or "").upper() in _REJECTED
                           and tree.active("adset", tree.ad_adset.get(a.meta_ad_id))),
        "lead_quality": _lead_quality(db, org.id, attr_week, tree, week_spend),
    }, attr, attr_week

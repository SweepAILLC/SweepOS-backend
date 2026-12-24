"""Sales Dashboard: roll up completed sales-call audits into objections, hang-ups and weaknesses.

Reads the per-call `report_json` already produced by call_library_ai (no new LLM calls):
- objection_handling_audit.objections[]  -> most common objections on calls that did NOT close
                                            (objections on closed deals were overcome; only
                                            the ones on lost deals matter here)
- discovery/pitching/objection scores     -> which stage stalled the calls that didn't close
- objections[].steps_missed               -> SOP steps skipped most often
- weaknesses[]                            -> recurring closer weaknesses, bucketed by keyword

Aggregation is split from loading so it can be unit-tested without a database.
"""
from __future__ import annotations

import re
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

from sqlalchemy.orm import Session, joinedload

from app.models.call_library_report import CallLibraryReport
from app.models.fathom_call_record import FathomCallRecord
from app.services.fathom_call_labels import derive_call_library_title

OBJECTION_LABELS: Dict[str, str] = {
    "too_expensive": "Too expensive",
    "think_about_it": "Need to think about it",
    "bad_timing": "Bad timing",
    "wont_work": "Won't work for me",
    "need_partner": "Need to ask partner / family",
    "other": "Other",
}

STAGE_LABELS: Dict[str, str] = {
    "discovery": "Discovery",
    "pitch": "Pitch",
    "objections": "Objection handling",
}

# Ordered: first matching bucket wins. Needles match against "title detail" lowercased.
WEAKNESS_BUCKETS: List[Tuple[str, str, Tuple[str, ...]]] = [
    ("fear_handling", "Fear not handled first", ("fear",)),
    (
        "emotional_discovery",
        "Shallow emotional discovery",
        ("emotion", "intangible", "feeling", "deeper", "depth", "pain", "probing", "motivation"),
    ),
    ("rapport", "Limited rapport", ("rapport", "trust", "connection", "relationship")),
    (
        "decision_maker",
        "Third-party decision maker",
        ("partner", "spouse", "wife", "husband", "parent", "approval", "decision maker", "decision-maker"),
    ),
    ("money", "Money concerns left open", ("financ", "price", "money", "budget", "cost", "afford", "payment plan")),
    ("urgency", "No urgency built", ("urgency", "urgent", "timing", "timeline", "deadline")),
    (
        "closing",
        "Weak close / no commitment ask",
        ("close", "closing", "commit", "ask for", "next step", "payment", "cash", "deposit"),
    ),
    ("objections", "Objection handling gaps", ("objection", "pushback", "concern", "hesitat")),
    ("pitch", "Pitch / value framing", ("pitch", "value", "offer", "present", "feature", "benefit")),
    ("call_control", "Call control / structure", ("control", "structure", "agenda", "frame", "talk", "interrupt", "rushed")),
]

# The audit LLM often tags clear objections as "other"; recover the label from their text.
# Ordered: first match wins. Partner beats money ("ask my wife about the price" is a partner stall).
_OBJECTION_INFER: List[Tuple[str, Tuple[str, ...]]] = [
    ("need_partner", ("partner", "spouse", "wife", "husband", "parent", "family", "approval", "talk to my", "ask my")),
    (
        "too_expensive",
        ("price", "afford", "expensive", "cost", "money", "fund", "budget", "financ", "savings", "cash", "payment", "invest", "loan", "$"),
    ),
    ("bad_timing", ("timing", "not the right time", "busy", "later", "next month", "move", "schedule")),
    ("think_about_it", ("think about", "think it over", "sleep on", "not sure", "consider")),
    ("wont_work", ("won't work", "wont work", "skeptic", "doubt", "tried before", "past experience", "not for me")),
]


def infer_objection_label(raw_label: Any, *texts: Any) -> str:
    key = str(raw_label or "other").lower().strip()
    if key in OBJECTION_LABELS and key != "other":
        return key
    hay = " ".join(_norm_text(t) for t in texts).lower()
    for label, needles in _OBJECTION_INFER:
        if any(n in hay for n in needles):
            return label
    return "other"


_EXAMPLES_PER_GROUP = 4


def _norm_text(s: Any) -> str:
    return re.sub(r"\s+", " ", str(s or "")).strip()


def weakness_bucket(title: str, detail: str = "") -> Tuple[str, str]:
    """Bucket a free-text weakness. Title is checked first so it decides over the detail."""
    for hay in (title.lower(), f"{title} {detail}".lower()):
        for key, label, needles in WEAKNESS_BUCKETS:
            if any(n in hay for n in needles):
                return key, label
    t = _norm_text(title)
    return "other", (t[:80] if t else "Other")


def _score(block: Any, key: str) -> Optional[float]:
    if not isinstance(block, dict):
        return None
    v = block.get(key)
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None


def _avg(values: Iterable[Optional[float]]) -> Optional[float]:
    vals = [v for v in values if v is not None]
    return round(sum(vals) / len(vals), 1) if vals else None


def is_sales_report(report: Any, stored_kind: Optional[str]) -> bool:
    if not isinstance(report, dict):
        return False
    kind = (stored_kind or report.get("analysis_kind") or "").strip().lower()
    if kind == "glance":
        return False
    if kind != "sales" and not isinstance(report.get("objection_handling_audit"), dict):
        return False
    return not bool(report.get("low_signal"))


def salesperson_of(report: Dict[str, Any]) -> str:
    ctx = report.get("call_context")
    name = _norm_text(ctx.get("salesperson")) if isinstance(ctx, dict) else ""
    return name if name and name.lower() != "salesperson" else ""


def aggregate_sales_dashboard(calls: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Aggregate a list of sales calls.

    Each call: {id, title, meeting_at (iso str|None), deal_closed (bool), call_score, report (dict)}.
    """
    total = len(calls)
    closed = sum(1 for c in calls if c.get("deal_closed"))

    obj_groups: Dict[str, Dict[str, Any]] = {}
    stage_counts: Counter = Counter()
    missed_steps: Counter = Counter()
    missed_step_display: Dict[str, str] = {}
    weak_groups: Dict[str, Dict[str, Any]] = {}
    calls_with_unhandled = 0
    objections_raised = 0
    disc: List[Optional[float]] = []
    pitch: List[Optional[float]] = []
    objs: List[Optional[float]] = []
    overall: List[Optional[float]] = []

    for c in calls:
        report = c.get("report") or {}
        ref = {"call_id": c.get("id"), "call_title": c.get("title"), "meeting_at": c.get("meeting_at")}
        da = report.get("discovery_audit")
        pa = report.get("pitching_audit")
        oa = report.get("objection_handling_audit")
        d_s, p_s, o_s = _score(da, "discovery_score"), _score(pa, "pitch_score"), _score(oa, "objection_score")
        disc.append(d_s)
        pitch.append(p_s)
        objs.append(o_s)
        overall.append(c.get("call_score"))

        # Objections: only on calls that didn't close. An objection on a closed deal was overcome.
        objections = oa.get("objections") if isinstance(oa, dict) and not c.get("deal_closed") else None
        had_unhandled = False
        for o in objections if isinstance(objections, list) else []:
            if not isinstance(o, dict):
                continue
            key = infer_objection_label(
                o.get("objection_label"), o.get("surface_quote"), o.get("quote"), o.get("summary")
            )
            g = obj_groups.setdefault(
                key,
                {
                    "key": key,
                    "label": OBJECTION_LABELS[key],
                    "count": 0,
                    "calls": set(),
                    "classification": {"fear": 0, "logistics": 0, "mixed": 0},
                    "examples": [],
                },
            )
            g["count"] += 1
            g["calls"].add(c.get("id"))
            objections_raised += 1
            had_unhandled = True
            cls = str(o.get("classification") or "mixed").lower()
            g["classification"][cls if cls in g["classification"] else "mixed"] += 1
            quote = _norm_text(o.get("surface_quote") or o.get("quote"))
            summary = _norm_text(o.get("summary"))
            if (quote or summary) and len(g["examples"]) < _EXAMPLES_PER_GROUP:
                g["examples"].append(
                    {**ref, "quote": quote or None, "summary": summary}
                )
            for step in o.get("steps_missed") or []:
                s = _norm_text(step).rstrip(".")
                if not s:
                    continue
                k = s.lower()
                missed_steps[k] += 1
                missed_step_display.setdefault(k, s)
        if had_unhandled:
            calls_with_unhandled += 1

        # Where non-closed calls stalled: their weakest scored stage.
        if not c.get("deal_closed"):
            scored = [(s, k) for s, k in ((d_s, "discovery"), (p_s, "pitch"), (o_s, "objections")) if s is not None]
            if scored:
                stage_counts[min(scored)[1]] += 1

        # Weaknesses
        for w in report.get("weaknesses") or []:
            if not isinstance(w, dict):
                continue
            title, detail = _norm_text(w.get("title")), _norm_text(w.get("detail"))
            if not title and not detail:
                continue
            bkey, blabel = weakness_bucket(title, detail)
            gkey = bkey if bkey != "other" else f"other:{blabel.lower()}"
            g = weak_groups.setdefault(gkey, {"key": bkey, "label": blabel, "count": 0, "calls": set(), "examples": []})
            g["count"] += 1
            g["calls"].add(c.get("id"))
            if len(g["examples"]) < _EXAMPLES_PER_GROUP:
                g["examples"].append(
                    {
                        **ref,
                        "title": title,
                        "detail": detail,
                        "quote": _norm_text(w.get("quote")) or None,
                        "timestamp": w.get("timestamp"),
                    }
                )

    not_closed = total - closed
    objections_out = sorted(
        (
            {**{k: v for k, v in g.items() if k != "calls"}, "call_count": len(g["calls"])}
            for g in obj_groups.values()
        ),
        key=lambda g: (-g["count"], g["label"]),
    )
    weaknesses_out = sorted(
        (
            {**{k: v for k, v in g.items() if k != "calls"}, "call_count": len(g["calls"])}
            for g in weak_groups.values()
        ),
        key=lambda g: (-g["count"], g["label"]),
    )
    weakness_total = sum(g["count"] for g in weaknesses_out)

    return {
        "totals": {
            "sales_calls": total,
            "closed": closed,
            "not_closed": not_closed,
            "close_rate": round(closed / total, 3) if total else None,
            "avg_call_score": _avg(overall),
            # Objections raised on calls that didn't close.
            "objections_raised": objections_raised,
            "weaknesses_flagged": weakness_total,
            # "Total issues" = every weakness flagged + every objection on a lost deal.
            "total_issues": weakness_total + objections_raised,
        },
        "stage_scores": [
            {"stage": k, "label": STAGE_LABELS[k], "avg_score": _avg(v)}
            for k, v in (("discovery", disc), ("pitch", pitch), ("objections", objs))
        ],
        "hang_ups": {
            "not_closed_calls": not_closed,
            "calls_with_unhandled_objection": calls_with_unhandled,
            "by_stage": [
                {"stage": k, "label": STAGE_LABELS[k], "count": stage_counts.get(k, 0)}
                for k in ("discovery", "pitch", "objections")
            ],
            "missed_steps": [{"step": missed_step_display[k], "count": n} for k, n in missed_steps.most_common(8)],
        },
        "objections": objections_out,
        "weaknesses": weaknesses_out,
    }


UNASSIGNED_REP = "Unassigned"
_RECENT_CALLS_PER_REP = 5


def rep_scorecards(calls: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """One scorecard per closer, busiest first. Calls group by the closer's user id when the
    call is linked to one (calls[i]["closer_user_id"]), else by the audit's salesperson name
    (blank = Unassigned).

    Each scorecard is the same rollup as the dashboard, cut down to the numbers a manager
    compares across reps, plus the rep's most recent calls.
    """
    by_rep: Dict[Tuple[Optional[str], str], List[Dict[str, Any]]] = {}
    names: Dict[Tuple[Optional[str], str], Counter] = {}
    for c in calls:
        uid = c.get("closer_user_id") or None
        person = c.get("salesperson") or ""
        key = (uid, "") if uid else (None, (person or UNASSIGNED_REP).lower())
        by_rep.setdefault(key, []).append(c)
        names.setdefault(key, Counter())[person or UNASSIGNED_REP] += 1

    cards: List[Dict[str, Any]] = []
    for key, rep_calls in by_rep.items():
        name = names[key].most_common(1)[0][0]
        agg = aggregate_sales_dashboard(rep_calls)
        t = agg["totals"]
        stages = {s["stage"]: s["avg_score"] for s in agg["stage_scores"]}
        scored = [(v, k) for k, v in stages.items() if v is not None]
        hang = max(agg["hang_ups"]["by_stage"], key=lambda s: s["count"])
        top_weak = agg["weaknesses"][0] if agg["weaknesses"] else None
        top_obj = agg["objections"][0] if agg["objections"] else None
        recent = sorted(rep_calls, key=lambda c: c.get("meeting_at") or "", reverse=True)[:_RECENT_CALLS_PER_REP]
        cards.append(
            {
                "name": name,
                "rep_user_id": key[0],
                "unassigned": key[0] is None and name == UNASSIGNED_REP,
                "sales_calls": t["sales_calls"],
                "closed": t["closed"],
                "close_rate": t["close_rate"],
                "avg_call_score": t["avg_call_score"],
                "stage_scores": stages,
                "weakest_stage": STAGE_LABELS[min(scored)[1]] if scored else None,
                "top_hang_up": hang["label"] if hang["count"] else None,
                "objections_raised": t["objections_raised"],
                "total_issues": t["total_issues"],
                "issues_per_call": round(t["total_issues"] / t["sales_calls"], 1) if t["sales_calls"] else None,
                "top_weakness": {"label": top_weak["label"], "count": top_weak["count"]} if top_weak else None,
                "top_objection": {"label": top_obj["label"], "count": top_obj["count"]} if top_obj else None,
                "recent_calls": [
                    {
                        "call_id": c.get("id"),
                        "call_title": c.get("title"),
                        "meeting_at": c.get("meeting_at"),
                        "deal_closed": bool(c.get("deal_closed")),
                        "call_score": c.get("call_score"),
                    }
                    for c in recent
                ],
            }
        )
    cards.sort(key=lambda r: (r["unassigned"], -r["sales_calls"], r["name"].lower()))
    return cards


def _payment_close_entry(counts: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "closed": counts["closed_count"],
        "calls_taken": counts["sales_calls_taken"],
        "close_rate_pct": counts["close_rate_pct"],
    }


def payment_close_rates(
    db: Session,
    org_id: uuid.UUID,
    lo: Optional[datetime],
    hi: Optional[datetime],
) -> Dict[str, Any]:
    """Payment-based close rate for the window, for the org and per closer.

    Same formula as Home / Admin Health (kpi_integration_sync.sales_call_rate_counts):
    closes = clients whose first payment (or sale-closed / form close) falls in the window,
    over sales calls taken, capped at 100%.

    Per closer: calls taken are the sales calls they hosted (ClientCheckIn.host_user_id).
    A close counts for the host of that client's latest call taken in the window on or
    before the conversion day; a close with no such call counts for the org only.
    """
    from app.models.client_checkin import ClientCheckIn
    from app.services.kpi_integration_sync import org_conversion_dates, sales_call_rate_counts

    def _utc(dt: datetime) -> datetime:
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)

    now = datetime.now(timezone.utc)
    end = min(_utc(hi), now) if hi else now
    lo = _utc(lo) if lo else None
    q = db.query(ClientCheckIn).filter(
        ClientCheckIn.org_id == org_id,
        ClientCheckIn.is_sales_call.is_(True),
        ClientCheckIn.cancelled.is_(False),
        ClientCheckIn.start_time < end,
    )
    if lo:
        q = q.filter(ClientCheckIn.start_time >= lo)
    checkins = q.all()
    start = lo
    if start is None:
        firsts = [ci.start_time for ci in checkins if ci.start_time]
        start = _utc(min(firsts)) if firsts else end
    conv = org_conversion_dates(db, org_id)

    org_counts = sales_call_rate_counts(checkins, conv, start, end, now_utc=now)

    taken_by_client: Dict[uuid.UUID, List[Any]] = {}
    by_host: Dict[str, List[Any]] = {}
    for ci in checkins:
        if ci.host_user_id:
            by_host.setdefault(str(ci.host_user_id), []).append(ci)
        if ci.client_id and ci.completed and not ci.no_show and ci.start_time:
            taken_by_client.setdefault(ci.client_id, []).append(ci)

    rep_conv: Dict[str, Dict[uuid.UUID, Any]] = {}
    for cid, day in conv.items():
        day_end = datetime.combine(day, datetime.max.time(), tzinfo=timezone.utc)
        if not (start <= day_end and datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc) < end):
            continue
        prior = [ci for ci in taken_by_client.get(cid, []) if _utc(ci.start_time) <= day_end]
        if not prior:
            continue
        last = max(prior, key=lambda ci: _utc(ci.start_time))
        if last.host_user_id:
            rep_conv.setdefault(str(last.host_user_id), {})[cid] = day

    by_rep = {
        uid: _payment_close_entry(sales_call_rate_counts(rows, rep_conv.get(uid, {}), start, end, now_utc=now))
        for uid, rows in by_host.items()
    }
    return {"org": _payment_close_entry(org_counts), "by_rep": by_rep}


def build_sales_dashboard(
    db: Session,
    org_id: uuid.UUID,
    days: Optional[int] = 90,
    salesperson: Optional[str] = None,
    window: Optional[Tuple[datetime, datetime]] = None,
) -> Dict[str, Any]:
    """Load the org's completed sales-call audits in the window and aggregate them.

    `window` is a naive-UTC half-open [lo, hi) from the shared date-range filter
    (app.services.date_window.explicit_window); when given it overrides `days`.
    """
    rows = (
        db.query(CallLibraryReport)
        .options(joinedload(CallLibraryReport.fathom_call_record))
        .filter(CallLibraryReport.org_id == org_id, CallLibraryReport.report_json.isnot(None))
        .all()
    )
    if window is not None:
        lo = window[0].replace(tzinfo=timezone.utc)
        hi = window[1].replace(tzinfo=timezone.utc)
    else:
        lo = datetime.now(timezone.utc) - timedelta(days=days) if days else None
        hi = None

    all_calls: List[Dict[str, Any]] = []
    salespeople: Counter = Counter()
    want = _norm_text(salesperson).lower() if salesperson else ""
    for row in rows:
        report = row.report_json
        if not is_sales_report(report, getattr(row, "analysis_kind", None)):
            continue
        rec: Optional[FathomCallRecord] = row.fathom_call_record
        when = (rec.meeting_at if rec and rec.meeting_at else None) or row.created_at
        if when is not None and when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        if when and ((lo and when < lo) or (hi and when >= hi)):
            continue
        person = salesperson_of(report)
        if person:
            salespeople[person] += 1
        attendees = row.attendees_json if row.attendees_json is not None else (rec.attendees_json if rec else None)
        title = (getattr(row, "call_title_override", None) or "").strip() or derive_call_library_title(
            meeting_title=getattr(rec, "meeting_title", None) if rec else None,
            attendees_json=attendees if isinstance(attendees, list) else None,
            meeting_at=rec.meeting_at if rec else None,
            recording_id=int(rec.fathom_recording_id) if rec and rec.fathom_recording_id is not None else None,
        )
        all_calls.append(
            {
                "id": str(row.id),
                "salesperson": person,
                "closer_user_id": str(rec.closer_user_id) if rec and rec.closer_user_id else None,
                "title": title,
                "meeting_at": when.isoformat() if when else None,
                "deal_closed": bool(row.deal_closed),
                "call_score": row.call_score,
                "report": report,
            }
        )

    calls = [c for c in all_calls if c["salesperson"].lower() == want] if want else all_calls
    out = aggregate_sales_dashboard(calls)
    # Scorecards always cover every rep in the window, so the closer filter never hides the comparison.
    out["reps"] = rep_scorecards(all_calls)

    # Close rate shown on the dashboard is payment-based (same formula as Home and Admin
    # Health); the AI's read of each call stays in totals.closed / close_rate.
    pay = payment_close_rates(db, org_id, lo, hi)
    for card in out["reps"]:
        card["payment_close"] = pay["by_rep"].get(card["rep_user_id"]) if card["rep_user_id"] else None
    payment_close = pay["org"]
    match = None
    if want:
        match = next((c for c in out["reps"] if _norm_text(c["name"]).lower() == want), None)
        payment_close = match["payment_close"] if match else None
    out["payment_close"] = payment_close

    # The AI-filled closer forms: outcomes, where unclosed calls stalled, recent stall points.
    # With a closer filter they cover that closer's calls when the closer is a linked user.
    from app.services.sales_call_form import closer_form_summary

    if want and not (match and match["rep_user_id"]):
        # The filtered closer isn't a linked user: their forms can't be told apart, so show
        # none rather than the whole org's (same as payment_close).
        out["closer_forms"] = closer_form_summary(db, org_id, lo, hi, closer_user_id=None, empty=True)
    else:
        out["closer_forms"] = closer_form_summary(
            db, org_id, lo, hi, closer_user_id=match["rep_user_id"] if match else None
        )
    out["window_days"] = None if window is not None else days
    out["salesperson"] = salesperson or None
    out["salespeople"] = [name for name, _ in salespeople.most_common()]
    return out

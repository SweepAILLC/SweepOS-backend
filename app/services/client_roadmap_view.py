"""Assemble the roadmap page payload: months, weeks, the selected week, targets, actuals, pacing.

One call = a fixed handful of queries (roadmap, months, week rows, task counts, the
selected week's tasks, KPI daily sums, processor cash, docs catalog) — no per-week loop.
"""
from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlalchemy import case, func
from sqlalchemy.orm import Session

from app.models.client_roadmap import (
    ROADMAP_STATUS_PUBLISHED,
    ClientRoadmap,
    ClientRoadmapMonth,
    ClientRoadmapTask,
    ClientRoadmapWeek,
)
from app.models.organization import Organization
from app.services import client_roadmap as rm

_log = logging.getLogger(__name__)

TREND_WEEKS = 8


def org_today(db: Session, org_id) -> date:
    tz_name = db.query(Organization.timezone).filter(Organization.id == org_id).scalar() or "UTC"
    try:
        return datetime.now(ZoneInfo(tz_name)).date()
    except ZoneInfoNotFoundError:
        return datetime.utcnow().date()


def get_roadmap(db: Session, org_id, *, published_only: bool) -> Optional[ClientRoadmap]:
    q = db.query(ClientRoadmap).filter(ClientRoadmap.org_id == org_id)
    if published_only:
        return q.filter(ClientRoadmap.status == ROADMAP_STATUS_PUBLISHED).first()
    published_first = case((ClientRoadmap.status == ROADMAP_STATUS_PUBLISHED, 0), else_=1)
    return q.order_by(published_first, ClientRoadmap.updated_at.desc()).first()


def _as_date(v: Any) -> Optional[date]:
    if isinstance(v, datetime):
        return v.date()
    return v


def roadmap_span(db: Session, roadmap: ClientRoadmap) -> Tuple[date, date, int]:
    """(start, end, month count) of the program.

    The org's program dates (set on the client card) are the source of truth: the
    end can be any day, so pausing or extending a program is just moving the end
    date. Without one, the program runs through the end of its last calendar month.
    Months are calendar months (see ``rm.month_buckets``).
    """
    start = roadmap.start_date
    org_end = _as_date(
        db.query(Organization.program_end_date).filter(Organization.id == roadmap.org_id).scalar()
    )
    end = org_end if org_end and org_end >= start else rm.month_bounds(start, roadmap.duration_months)[1]
    return start, end, rm.months_covering(start, end)


def month_label(start: date, end: date, month_index: int) -> Dict[str, Any]:
    """How a month is named: full months are numbered from 1; the partial lead-in and
    tail a mid-month program starts and ends on are named by their dates."""
    kind = rm.month_kind(start, end, month_index)
    first, last = rm.month_bounds(start, month_index, end)
    if kind == rm.MONTH_FULL:
        has_lead = rm.month_kind(start, end, 1) == rm.MONTH_LEAD_IN
        number = month_index - 1 if has_lead else month_index
        return {"kind": kind, "number": number, "label": f"Month {number}"}
    span = f"{first:%b} {first.day}" if first == last else f"{first:%b} {first.day}\u2013{last.day}"
    return {"kind": kind, "number": None, "label": span}


def sync_months(db: Session, r: ClientRoadmap) -> None:
    """Make month rows match the program span: add missing (at the monthly goal), drop extras."""
    existing = {
        m.month_index: m
        for m in db.query(ClientRoadmapMonth)
        .filter(ClientRoadmapMonth.roadmap_id == r.id, ClientRoadmapMonth.org_id == r.org_id)
        .all()
    }
    goals = rm.flat_month_goals(r.target_monthly_revenue_cents or 0, r.duration_months)
    for i in range(1, r.duration_months + 1):
        if i not in existing:
            db.add(
                ClientRoadmapMonth(
                    roadmap_id=r.id,
                    org_id=r.org_id,
                    month_index=i,
                    phase_name="",
                    focus="",
                    revenue_goal_cents=goals[i - 1],
                    rate_overrides={},
                    intangible_goals=[],
                )
            )
    for i, m in existing.items():
        if i > r.duration_months:
            db.delete(m)


def measured_monthly_revenue_cents(db: Session, org_id, today: date) -> int:
    """Cash collected over the last 30 days (KPI cash, Stripe/Whop fallback)."""
    frm = today - timedelta(days=29)
    daily = rm.load_kpi_daily(db, org_id, frm, today)
    cash = rm.merge_cash_sources(
        {d: v["cash_cents"] for d, v in daily.items()}, rm.load_processor_cash(db, org_id, frm, today)
    )
    return int(sum(cash.values()))


def replan(db: Session, r: ClientRoadmap) -> None:
    """Set this month and every later one to the roadmap's monthly goal."""
    start, end, n = roadmap_span(db, r)
    rows = {
        m.month_index: m
        for m in db.query(ClientRoadmapMonth)
        .filter(ClientRoadmapMonth.roadmap_id == r.id, ClientRoadmapMonth.org_id == r.org_id)
        .all()
    }
    goals = rm.replan_month_goals(
        start=start,
        end=end,
        months=n,
        today=org_today(db, r.org_id),
        current_goals=[int(rows[i].revenue_goal_cents) if i in rows else 0 for i in range(1, n + 1)],
        target_cents=r.target_monthly_revenue_cents or 0,
    )
    for i, m in rows.items():
        if 1 <= i <= n:
            m.revenue_goal_cents = goals[i - 1]


def align_open_months(db: Session, r: ClientRoadmap, today: Optional[date] = None) -> bool:
    """Make the current and future months carry the roadmap's monthly goal.

    Goal edits already do this, but roadmaps planned under the old ramp (or edited
    by an older client) can still hold stale future goals. Run on read so every
    roadmap, published or not, follows the one monthly goal. Finished months keep
    their goals. Returns True when a row changed (the caller commits).
    """
    goal = int(r.target_monthly_revenue_cents or 0)
    if goal <= 0:
        return False
    today = today or org_today(db, r.org_id)
    start, end, n = roadmap_span(db, r)
    if today > end:
        return False
    changed = False
    for m in (
        db.query(ClientRoadmapMonth)
        .filter(ClientRoadmapMonth.roadmap_id == r.id, ClientRoadmapMonth.org_id == r.org_id)
        .all()
    ):
        if not 1 <= m.month_index <= n:
            continue
        _, last = rm.month_bounds(start, m.month_index, end)
        if last >= today and int(m.revenue_goal_cents or 0) != goal:
            m.revenue_goal_cents = goal
            changed = True
    return changed


def sync_roadmap_to_program(db: Session, org: Organization) -> Optional[ClientRoadmap]:
    """Re-fit the org's roadmap to its program dates after they change."""
    r = get_roadmap(db, org.id, published_only=False)
    if r is None:
        return None
    start = _as_date(getattr(org, "program_start_date", None))
    if start:
        r.start_date = start
    _, _, n = roadmap_span(db, r)
    r.duration_months = n
    r.updated_at = datetime.utcnow()
    db.flush()
    sync_months(db, r)
    db.flush()
    replan(db, r)
    return r


def _docs_by_id(db: Session, org_id) -> Dict[str, Dict[str, Any]]:
    try:
        from app.services.resource_documents import list_docs_for_org

        return {
            d["resource_id"]: {
                "resource_id": d["resource_id"],
                "title": d.get("title") or d["resource_id"],
                "category": d.get("category"),
                "sop_category": d.get("sop_category"),
            }
            for d in list_docs_for_org(db, org_id)
            if d.get("resource_id")
        }
    except Exception as e:  # docs catalog is best-effort decoration
        _log.warning("roadmap docs lookup failed: %s", e)
        return {}


def doc_is_visible(db: Session, org_id, resource_id: str) -> bool:
    from app.services.resource_documents import get_doc_for_org

    try:
        return get_doc_for_org(db, org_id, resource_id) is not None
    except Exception:
        return False


def _task_dict(t: ClientRoadmapTask, docs: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    return {
        "id": t.id,
        "week_start": t.week_start,
        "title": t.title,
        "description": t.description,
        "due_date": t.due_date,
        "resource": docs.get(t.resource_doc_id) if t.resource_doc_id else None,
        "resource_doc_id": t.resource_doc_id,
        "sort_order": t.sort_order,
        "source": t.source,
        "pending_approval": bool(t.pending_approval),
        "completed": t.completed_at is not None,
        "completed_at": t.completed_at,
    }


def _month_state(first: date, last: date, today: date) -> str:
    if today > last:
        return "completed"
    if today >= first:
        return "current"
    return "upcoming"


def build_view(
    db: Session,
    roadmap: ClientRoadmap,
    *,
    week: Optional[date] = None,
    today: Optional[date] = None,
    include_drafts: bool = False,
) -> Dict[str, Any]:
    org_id = roadmap.org_id
    today = today or org_today(db, org_id)
    start, end, n = roadmap_span(db, roadmap)

    months = (
        db.query(ClientRoadmapMonth)
        .filter(ClientRoadmapMonth.roadmap_id == roadmap.id, ClientRoadmapMonth.org_id == org_id)
        .order_by(ClientRoadmapMonth.month_index)
        .all()
    )
    by_index = {m.month_index: m for m in months}
    # A month without a row yet (program extended, not re-synced) runs at the monthly goal.
    goal = int(roadmap.target_monthly_revenue_cents or 0)
    monthly_goals = [int(by_index[i].revenue_goal_cents) if i in by_index else goal for i in range(1, n + 1)]
    # A partial lead-in or tail month carries its days' share of the monthly goal.
    month_goals = [int(round(g * rm.month_goal_share(start, end, i))) for i, g in enumerate(monthly_goals, start=1)]

    weeks = rm.build_weeks(start, n, end)
    week_rows = {
        w.week_start: w
        for w in db.query(ClientRoadmapWeek)
        .filter(ClientRoadmapWeek.roadmap_id == roadmap.id, ClientRoadmapWeek.org_id == org_id)
        .all()
    }
    counts = {
        r[0]: (int(r[1]), int(r[2]))
        for r in db.query(
            ClientRoadmapTask.week_start,
            func.count(ClientRoadmapTask.id),
            func.count(ClientRoadmapTask.completed_at),
        )
        .filter(
            ClientRoadmapTask.roadmap_id == roadmap.id,
            ClientRoadmapTask.org_id == org_id,
            # Drafts aren't tasks yet: they don't count toward progress.
            ClientRoadmapTask.pending_approval.is_(False),
        )
        .group_by(ClientRoadmapTask.week_start)
        .all()
    }

    # Targets for every week (pure maths, cheap). Always derived from the month goal,
    # so they follow it when the goal changes; old per-week overrides are ignored.
    for w in weeks:
        m = by_index.get(w["month_index"])
        w["targets"] = rm.weekly_targets(
            month_goal_cents=month_goals[w["month_index"] - 1],
            weeks_in_month=w["weeks_in_month"],
            aov_cents=roadmap.aov_cents or 0,
            rates=rm.effective_rates(roadmap.rates, m.rate_overrides if m else None),
        )

    # Content model: posts and views each week needs, from its new-client target.
    from app.services import content_attribution as ca

    # The content model is an add-on: if its data can't load, fall back to starter
    # estimates rather than failing the whole roadmap.
    # A savepoint, so a failure here can't roll back an edit made earlier in this request.
    try:
        with db.begin_nested():
            content_history = ca.content_rates_from_history(db, org_id, today)
    except Exception as e:
        _log.warning("roadmap content history failed org=%s: %s", org_id, e)
        content_history = {
            "window_days": ca.HISTORY_DAYS,
            "available": {"posts": False, "stories": False},
            "posts": 0,
            "views": 0,
            "stories": 0,
            "story_views": 0,
            "clients": 0,
            "organic_clients": 0,
        }
    for w in weeks:
        m = by_index.get(w["month_index"])
        month_rates = rm.effective_rates(roadmap.rates, m.rate_overrides if m else None)
        resolved = ca.resolve_content_rates(month_rates, content_history)
        c = rm.content_targets(w["targets"].get("closes"), resolved["rates"])
        w["targets"]["posts"] = c["posts"]
        w["targets"]["stories"] = c["stories"]
        w["targets"]["views"] = c["views"]

    # Actuals.
    actual_end = min(today, end)
    daily = rm.load_kpi_daily(db, org_id, start, actual_end) if actual_end >= start else {}
    # Paid funnel opt-ins count as leads too (matches the KPI snapshot).
    if actual_end >= start:
        from app.services.kpi_integration_sync import paid_leads_by_day

        for d, n_paid in paid_leads_by_day(db, org_id, start, actual_end).items():
            row = daily.setdefault(
                d, {"cash_cents": 0, "calls_booked": 0.0, "calls_taken": 0.0, "closes": 0.0, "qualified": 0.0, "leads": 0.0}
            )
            row["leads"] = row.get("leads", 0.0) + float(n_paid or 0)
    processor = rm.load_processor_cash(db, org_id, start, actual_end) if actual_end >= start else {}
    cash_by_day = rm.merge_cash_sources({d: v["cash_cents"] for d, v in daily.items()}, processor)
    weekly_kpi = rm.sum_by_week(
        daily, ("calls_booked", "calls_taken", "closes", "qualified", "leads")
    )
    # Instagram posts and stories published each week (org-local Monday weeks). Views are
    # post views, plus story views only when the views target counts them too: a target
    # built from post views alone measured against post + story views would look ahead.
    final_rates = rm.effective_rates(roadmap.rates, by_index[n].rate_overrides if n in by_index else None)
    final_content = ca.resolve_content_rates(final_rates, content_history)
    views_basis = ca.views_basis(final_content, content_history)
    weekly_content: Dict[date, Dict[str, Any]] = {}
    if actual_end >= start:
        try:
            with db.begin_nested():
                tz = ca.org_tz_for(db, org_id)
                weekly_content, _first = ca._weekly_posts(db, org_id, tz, rm.monday_of(start), actual_end)
                for wk_start, sw in ca._weekly_stories(db, org_id, tz, rm.monday_of(start), actual_end).items():
                    row = weekly_content.setdefault(wk_start, {"posts": 0, "views": 0})
                    row["stories"] = sw["stories"]
                    if views_basis == "posts_and_stories":
                        row["views"] = row.get("views", 0) + sw["story_views"]
        except Exception as e:
            _log.warning("roadmap weekly content failed org=%s: %s", org_id, e)
            weekly_content = {}
    weekly_cash: Dict[date, int] = {}
    for d, v in cash_by_day.items():
        weekly_cash[rm.monday_of(d)] = weekly_cash.get(rm.monday_of(d), 0) + v

    booked_actual = sum(v["calls_booked"] for d, v in daily.items() if d <= today)
    booked_planned = 0.0
    for w in weeks:
        planned = w["targets"].get("calls_booked") or 0
        if w["week_end"] <= today:
            booked_planned += planned
        elif w["week_start"] <= today:
            booked_planned += planned * ((today - w["week_start"]).days + 1) / 7

    pacing = rm.compute_pacing(
        start=start,
        duration_months=n,
        month_goals=month_goals,
        target_cents=roadmap.target_monthly_revenue_cents or 0,
        as_of=today,
        cash_by_day=cash_by_day,
        booked_actual_to_date=booked_actual,
        booked_planned_to_date=round(booked_planned, 1),
        end=end,
    )

    # Selected week: requested, else the one containing today, clamped to the program.
    current_start = rm.monday_of(min(max(today, start), end))
    selected_start = rm.monday_of(week) if week else current_start
    if not any(w["week_start"] == selected_start for w in weeks):
        selected_start = current_start
    sel = next(w for w in weeks if w["week_start"] == selected_start)
    sel_row = week_rows.get(selected_start)

    task_q = db.query(ClientRoadmapTask).filter(
        ClientRoadmapTask.roadmap_id == roadmap.id,
        ClientRoadmapTask.org_id == org_id,
        ClientRoadmapTask.week_start == selected_start,
    )
    if not include_drafts:
        task_q = task_q.filter(ClientRoadmapTask.pending_approval.is_(False))
    tasks = task_q.order_by(ClientRoadmapTask.sort_order, ClientRoadmapTask.created_at).all()
    # Coach view: how many drafts each week holds (call takeaways waiting for approval).
    drafts_by_week: Dict[date, int] = {}
    if include_drafts:
        drafts_by_week = {
            ws: int(n)
            for ws, n in db.query(ClientRoadmapTask.week_start, func.count(ClientRoadmapTask.id))
            .filter(
                ClientRoadmapTask.roadmap_id == roadmap.id,
                ClientRoadmapTask.org_id == org_id,
                ClientRoadmapTask.pending_approval.is_(True),
            )
            .group_by(ClientRoadmapTask.week_start)
        }
    # The doc catalog reads every doc's body; skip it when no task links one.
    docs = _docs_by_id(db, org_id) if any(t.resource_doc_id for t in tasks) else {}
    sel_kpi = weekly_kpi.get(selected_start, {})
    sel_actuals = {
        "revenue_cents": weekly_cash.get(selected_start, 0),
        "closes": sel_kpi.get("closes", 0),
        "calls_taken": sel_kpi.get("calls_taken", 0),
        "calls_booked": sel_kpi.get("calls_booked", 0),
        "qualified": sel_kpi.get("qualified", 0),
        "leads": sel_kpi.get("leads", 0),
        "posts": weekly_content.get(selected_start, {}).get("posts", 0),
        "stories": weekly_content.get(selected_start, {}).get("stories", 0),
        "views": weekly_content.get(selected_start, {}).get("views", 0),
    }

    # Month to date: the selected week's month, from its first week through the selected
    # week. The client sees progress build week by week and start over each month.
    month_weeks = [w for w in weeks if w["month_index"] == sel["month_index"]]
    mtd_weeks = [w for w in month_weeks if w["week_start"] <= selected_start]
    count_keys = ("closes", "calls_taken", "calls_booked", "qualified", "leads", "posts", "stories", "views")

    def _sum_targets(ws: List[Dict[str, Any]]) -> Dict[str, Optional[float]]:
        out: Dict[str, Optional[float]] = {}
        for key in ("revenue_cents",) + count_keys:
            vals = [w["targets"].get(key) for w in ws if w["targets"].get(key) is not None]
            out[key] = round(sum(vals), 2) if vals else None
        if out["revenue_cents"] is not None:
            out["revenue_cents"] = int(out["revenue_cents"])
        return out

    mtd_actuals: Dict[str, Any] = {"revenue_cents": sum(weekly_cash.get(w["week_start"], 0) for w in mtd_weeks)}
    for key in count_keys:
        src = weekly_content if key in ("posts", "stories", "views") else weekly_kpi
        mtd_actuals[key] = sum(src.get(w["week_start"], {}).get(key, 0) for w in mtd_weeks)
    month_to_date = {
        "weeks_in_month": len(month_weeks),
        "actuals": mtd_actuals,
        "targets_to_date": _sum_targets(mtd_weeks),
        "month_targets": _sum_targets(month_weeks),
    }

    month_payload: List[Dict[str, Any]] = []
    for i in range(1, n + 1):
        first, last = rm.month_bounds(start, i, end)
        m = by_index.get(i)
        # Cash collected in the month so far (None before it starts).
        collected = (
            sum(v for d, v in cash_by_day.items() if first <= d <= last) if first <= actual_end else None
        )
        month_payload.append(
            {
                "month_index": i,
                **month_label(start, end, i),
                "start": first,
                "end": last,
                "state": _month_state(first, last, today),
                "phase_name": m.phase_name if m else "",
                "focus": m.focus if m else "",
                # The month's goal as set (a monthly rate), and what this month needs:
                # a partial lead-in or tail month needs its days' share of it.
                "revenue_goal_cents": monthly_goals[i - 1],
                "period_goal_cents": month_goals[i - 1],
                "cash_collected_cents": collected,
                "rate_overrides": (m.rate_overrides if m else {}) or {},
                "intangible_goals": (m.intangible_goals if m else []) or [],
            }
        )

    week_payload = []
    for w in weeks:
        total, done = counts.get(w["week_start"], (0, 0))
        row = week_rows.get(w["week_start"])
        week_payload.append(
            {
                "week_start": w["week_start"],
                "week_end": w["week_end"],
                "month_index": w["month_index"],
                "week_in_month": w["week_in_month"],
                "tasks_total": total,
                "tasks_done": done,
                "drafts": drafts_by_week.get(w["week_start"], 0),
                "completed": bool(row and row.completed_at),
            }
        )

    trend_weeks = [w for w in weeks if w["week_start"] <= selected_start][-TREND_WEEKS:]
    trend = [
        {
            "week_start": w["week_start"],
            "revenue_cents": weekly_cash.get(w["week_start"], 0),
            "revenue_target_cents": w["targets"]["revenue_cents"],
            "calls_booked": weekly_kpi.get(w["week_start"], {}).get("calls_booked", 0),
            "calls_booked_target": w["targets"].get("calls_booked"),
        }
        for w in trend_weeks
    ]

    required = rm.required_monthly_inputs(
        target_cents=roadmap.target_monthly_revenue_cents or 0,
        aov_cents=roadmap.aov_cents or 0,
        rates=final_rates,
    )
    required.update(
        {k: v for k, v in rm.content_targets(required.get("new_clients"), final_content["rates"]).items() if k != "organic_clients"}
    )
    total, done = counts.get(selected_start, (0, 0))
    return {
        "roadmap": {
            "id": roadmap.id,
            "title": roadmap.title,
            "status": roadmap.status,
            "start_date": start,
            "end_date": end,
            "duration_months": n,
            "baseline_monthly_revenue_cents": roadmap.baseline_monthly_revenue_cents,
            "target_monthly_revenue_cents": roadmap.target_monthly_revenue_cents,
            "aov_cents": roadmap.aov_cents,
            "funnel_mode": roadmap.funnel_mode,
            "rates": roadmap.rates or {},
            "template_key": roadmap.template_key,
            "published_at": roadmap.published_at,
            "updated_at": roadmap.updated_at,
        },
        "today": today,
        "header": {
            "target_monthly_revenue_cents": roadmap.target_monthly_revenue_cents,
            "current_monthly_revenue_cents": pacing.get("run_rate_cents", 0),
            "required_inputs": required,
            # Where the posts/stories/views model's rates come from (coach or the org's
            # history), and which content the org has at all: rows without data are hidden.
            "content_model": {
                "rates": final_content["rates"],
                "sources": final_content["sources"],
                "history": content_history,
                "available": content_history.get("available") or {"posts": False, "stories": False},
                # What the Views target and actuals count: "posts" or "posts_and_stories".
                "views_basis": views_basis,
            },
        },
        "pacing": pacing,
        "months": month_payload,
        "weeks": week_payload,
        "current_week_start": current_start,
        "week": {
            "week_start": selected_start,
            "week_end": sel["week_end"],
            "month_index": sel["month_index"],
            "week_in_month": sel["week_in_month"],
            "focus": sel_row.focus if sel_row else "",
            "pro_tip": sel_row.pro_tip if sel_row else "",
            "coach_note": sel_row.coach_note if sel_row else "",
            "client_note": sel_row.client_note if sel_row else "",
            "target_overrides": {},
            "completed": bool(sel_row and sel_row.completed_at),
            "completed_at": sel_row.completed_at if sel_row else None,
            "targets": sel["targets"],
            "actuals": sel_actuals,
            "month_to_date": month_to_date,
            "progress": {"tasks_total": total, "tasks_done": done},
            "tasks": [_task_dict(t, docs) for t in tasks],
        },
        "kpi_trend": trend,
    }

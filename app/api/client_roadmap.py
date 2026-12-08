"""Client roadmap API.

- ``portal_router`` (mounted at /portal): the consulting client's own published roadmap.
  Clients tick tasks/goals, complete weeks, write week notes and manage tasks they created.
- ``admin_router`` (mounted at /admin): coaches build and edit any org's roadmap.

Every query filters on ``org_id``; the client's org comes from the session
(``selected_org_id``), the coach's target org from the path.
"""
from __future__ import annotations

import logging
import uuid
from datetime import date, datetime
from typing import Optional
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.orm import Session

from app.api.deps import get_current_user, require_admin
from app.api.portal import require_consulting_org_id
from app.db.session import get_db
from app.models.client_roadmap import (
    MAX_TASKS_PER_WEEK,
    ROADMAP_STATUS_DRAFT,
    ROADMAP_STATUS_PUBLISHED,
    TASK_SOURCE_CLIENT,
    TASK_SOURCE_COACH,
    ClientRoadmap,
    ClientRoadmapMonth,
    ClientRoadmapTask,
    ClientRoadmapWeek,
)
from app.models.organization import Organization
from app.models.user import User
from app.schemas.client_roadmap import (
    ApplyTemplateIn,
    ClientTaskCreateIn,
    ClientTaskUpdateIn,
    ClientWeekUpdateIn,
    CoachTaskCreateIn,
    CoachTaskUpdateIn,
    CoachWeekUpdateIn,
    GoalDoneIn,
    MonthUpdateIn,
    RoadmapSettingsIn,
)
from app.services import client_roadmap as rm
from app.services import roadmap_templates as tpl
from app.services.client_roadmap_view import (
    align_open_months,
    build_view,
    doc_is_visible,
    get_roadmap,
    measured_monthly_revenue_cents,
    org_today,
    replan,
    roadmap_span,
    sync_months,
)

_log = logging.getLogger(__name__)

portal_router = APIRouter()
admin_router = APIRouter()


# ---------------------------------------------------------------------------
# shared helpers
# ---------------------------------------------------------------------------
def _as_date(v):
    return v.date() if isinstance(v, datetime) else v


def _not_found(what: str = "Roadmap") -> HTTPException:
    return HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"{what} not found")


def _require_week(db: Session, roadmap: ClientRoadmap, week_start: date) -> date:
    start, end, n = roadmap_span(db, roadmap)
    valid = {w["week_start"] for w in rm.build_weeks(start, n, end)}
    if week_start not in valid:
        raise HTTPException(status_code=422, detail="week_start must be a Monday inside the roadmap")
    return week_start


def _week_row(db: Session, roadmap: ClientRoadmap, week_start: date) -> ClientRoadmapWeek:
    row = (
        db.query(ClientRoadmapWeek)
        .filter(
            ClientRoadmapWeek.roadmap_id == roadmap.id,
            ClientRoadmapWeek.org_id == roadmap.org_id,
            ClientRoadmapWeek.week_start == week_start,
        )
        .first()
    )
    if row is None:
        row = ClientRoadmapWeek(
            roadmap_id=roadmap.id,
            org_id=roadmap.org_id,
            week_start=week_start,
            focus="",
            pro_tip="",
            coach_note="",
            client_note="",
            target_overrides={},
        )
        db.add(row)
    return row


def _task(db: Session, roadmap: ClientRoadmap, task_id: UUID, *, drafts: bool = False) -> ClientRoadmapTask:
    """A task on this roadmap. Drafts awaiting the coach's approval only resolve for the coach."""
    q = db.query(ClientRoadmapTask).filter(
        ClientRoadmapTask.id == task_id,
        ClientRoadmapTask.roadmap_id == roadmap.id,
        ClientRoadmapTask.org_id == roadmap.org_id,
    )
    if not drafts:
        q = q.filter(ClientRoadmapTask.pending_approval.is_(False))
    t = q.first()
    if t is None:
        raise _not_found("Task")
    return t


def _month(db: Session, roadmap: ClientRoadmap, month_index: int) -> ClientRoadmapMonth:
    m = (
        db.query(ClientRoadmapMonth)
        .filter(
            ClientRoadmapMonth.roadmap_id == roadmap.id,
            ClientRoadmapMonth.org_id == roadmap.org_id,
            ClientRoadmapMonth.month_index == month_index,
        )
        .first()
    )
    if m is None:
        raise _not_found("Month")
    return m


def _check_task_cap(db: Session, roadmap: ClientRoadmap, week_start: date) -> None:
    n = (
        db.query(ClientRoadmapTask)
        .filter(
            ClientRoadmapTask.roadmap_id == roadmap.id,
            ClientRoadmapTask.org_id == roadmap.org_id,
            ClientRoadmapTask.week_start == week_start,
        )
        .count()
    )
    if n >= MAX_TASKS_PER_WEEK:
        raise HTTPException(status_code=422, detail=f"A week can hold at most {MAX_TASKS_PER_WEEK} tasks")


def _next_sort(db: Session, roadmap: ClientRoadmap, week_start: date) -> int:
    last = (
        db.query(ClientRoadmapTask.sort_order)
        .filter(
            ClientRoadmapTask.roadmap_id == roadmap.id,
            ClientRoadmapTask.org_id == roadmap.org_id,
            ClientRoadmapTask.week_start == week_start,
        )
        .order_by(ClientRoadmapTask.sort_order.desc())
        .first()
    )
    return (last[0] + 1) if last else 0


def _set_done(t: ClientRoadmapTask, done: bool, user: User) -> None:
    if done and t.completed_at is None:
        t.completed_at = datetime.utcnow()
        t.completed_by_user_id = user.id
    elif not done:
        t.completed_at = None
        t.completed_by_user_id = None


def _view(db: Session, roadmap: ClientRoadmap, week: Optional[date], *, coach: bool) -> dict:
    """The coach also sees draft tasks awaiting approval; the client never does."""
    return build_view(db, roadmap, week=week, include_drafts=coach)


def _aligned(db: Session, roadmap: ClientRoadmap) -> None:
    """Bring stale current/future month goals up to the monthly goal before reading."""
    if align_open_months(db, roadmap):
        db.commit()


# ---------------------------------------------------------------------------
# portal (client)
# ---------------------------------------------------------------------------
def _published(db: Session, org_id: UUID) -> ClientRoadmap:
    r = get_roadmap(db, org_id, published_only=True)
    if r is None:
        raise _not_found()
    return r


@portal_router.get("/roadmap")
def portal_get_roadmap(
    week: Optional[date] = Query(None),
    org_id: UUID = Depends(require_consulting_org_id),
    db: Session = Depends(get_db),
):
    r = get_roadmap(db, org_id, published_only=True)
    if r is None:
        return {"roadmap": None}
    _aligned(db, r)
    return _view(db, r, week, coach=False)


@portal_router.post("/roadmap/tasks", status_code=status.HTTP_201_CREATED)
def portal_create_task(
    body: ClientTaskCreateIn,
    org_id: UUID = Depends(require_consulting_org_id),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    r = _published(db, org_id)
    week_start = _require_week(db, r, body.week_start)
    _check_task_cap(db, r, week_start)
    t = ClientRoadmapTask(
        roadmap_id=r.id,
        org_id=org_id,
        week_start=week_start,
        title=body.title.strip(),
        description=body.description,
        due_date=body.due_date,
        sort_order=_next_sort(db, r, week_start),
        source=TASK_SOURCE_CLIENT,
        created_by_user_id=user.id,
    )
    db.add(t)
    db.commit()
    return {"id": t.id}


@portal_router.patch("/roadmap/tasks/{task_id}")
def portal_update_task(
    task_id: UUID,
    body: ClientTaskUpdateIn,
    org_id: UUID = Depends(require_consulting_org_id),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    r = _published(db, org_id)
    t = _task(db, r, task_id)
    fields = body.model_dump(exclude_unset=True)
    edits = {k: v for k, v in fields.items() if k != "completed"}
    if edits and t.source != TASK_SOURCE_CLIENT:
        raise HTTPException(status_code=403, detail="Only tasks you created can be edited")
    if "title" in edits:
        t.title = edits["title"].strip()
    if "description" in edits:
        t.description = edits["description"] or ""
    if "due_date" in edits:
        t.due_date = edits["due_date"]
    if "completed" in fields and fields["completed"] is not None:
        _set_done(t, fields["completed"], user)
    db.commit()
    return {"ok": True}


@portal_router.delete("/roadmap/tasks/{task_id}", status_code=status.HTTP_204_NO_CONTENT)
def portal_delete_task(
    task_id: UUID,
    org_id: UUID = Depends(require_consulting_org_id),
    db: Session = Depends(get_db),
):
    r = _published(db, org_id)
    t = _task(db, r, task_id)
    if t.source != TASK_SOURCE_CLIENT:
        raise HTTPException(status_code=403, detail="Only tasks you created can be deleted")
    db.delete(t)
    db.commit()


@portal_router.patch("/roadmap/weeks/{week_start}")
def portal_update_week(
    week_start: date,
    body: ClientWeekUpdateIn,
    org_id: UUID = Depends(require_consulting_org_id),
    db: Session = Depends(get_db),
):
    r = _published(db, org_id)
    row = _week_row(db, r, _require_week(db, r, week_start))
    fields = body.model_dump(exclude_unset=True)
    if "client_note" in fields:
        row.client_note = fields["client_note"] or ""
    if fields.get("completed") is not None:
        row.completed_at = datetime.utcnow() if fields["completed"] else None
    db.commit()
    return {"ok": True}


@portal_router.patch("/roadmap/months/{month_index}/goals/{goal_id}")
def portal_set_goal_done(
    month_index: int,
    goal_id: str,
    body: GoalDoneIn,
    org_id: UUID = Depends(require_consulting_org_id),
    db: Session = Depends(get_db),
):
    r = _published(db, org_id)
    m = _month(db, r, month_index)
    # Build fresh dicts: mutating the loaded JSON in place hides the change from SQLAlchemy.
    goals = [dict(g) for g in (m.intangible_goals or [])]
    hit = next((g for g in goals if g.get("id") == goal_id), None)
    if hit is None:
        raise _not_found("Goal")
    hit["done"] = body.done
    m.intangible_goals = goals
    db.commit()
    return {"ok": True}


# ---------------------------------------------------------------------------
# admin (coach)
# ---------------------------------------------------------------------------
def _org(db: Session, org_id: UUID) -> Organization:
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if org is None:
        raise _not_found("Organization")
    return org


def _coach_roadmap(db: Session, org_id: UUID) -> ClientRoadmap:
    _org(db, org_id)
    r = get_roadmap(db, org_id, published_only=False)
    if r is None:
        raise _not_found()
    return r


@admin_router.get("/roadmap-templates")
def admin_list_templates(_: User = Depends(require_admin)):
    return [{"key": k, "name": v["name"], "months": len(v["months"])} for k, v in tpl.TEMPLATES.items()]


@admin_router.get("/organizations/{org_id}/roadmap")
def admin_get_roadmap(
    org_id: UUID,
    week: Optional[date] = Query(None),
    db: Session = Depends(get_db),
    _: User = Depends(require_admin),
):
    _org(db, org_id)
    r = get_roadmap(db, org_id, published_only=False)
    if r is None:
        return {"roadmap": None}
    _aligned(db, r)
    return _view(db, r, week, coach=True)


@admin_router.put("/organizations/{org_id}/roadmap")
def admin_upsert_roadmap(
    org_id: UUID,
    body: RoadmapSettingsIn,
    db: Session = Depends(get_db),
    user: User = Depends(require_admin),
):
    org = _org(db, org_id)
    r = get_roadmap(db, org_id, published_only=False)
    fields = body.model_dump(exclude_unset=True)
    # Program dates live on the org; the roadmap follows them.
    # The baseline is only the starting point shown on the timeline; it doesn't set goals.
    replan_needed = r is None or any(
        k in fields for k in ("start_date", "end_date", "duration_months", "target_monthly_revenue_cents")
    )
    req_start = fields.pop("start_date", None)
    req_end = fields.pop("end_date", None)
    req_months = fields.pop("duration_months", None)
    org_start = _as_date(getattr(org, "program_start_date", None))
    org_end = _as_date(getattr(org, "program_end_date", None))
    start = req_start or (r.start_date if r else None) or org_start or org_today(db, org_id)
    if req_end is not None:
        end = req_end
    elif req_months is not None:
        end = rm.roadmap_end(start, req_months)
    elif org_end is not None and org_end >= start:
        end = org_end
    elif r is not None:
        end = rm.roadmap_end(start, r.duration_months)
    else:
        end = rm.roadmap_end(start, 6)
    if end < start:
        raise HTTPException(status_code=422, detail="End date must be on or after the start date")
    if end > rm.roadmap_end(start, rm.MAX_PROGRAM_MONTHS):
        raise HTTPException(status_code=422, detail=f"A program can run at most {rm.MAX_PROGRAM_MONTHS} months")
    org.program_start_date = start
    org.program_end_date = end

    created = r is None
    if created:
        r = ClientRoadmap(
            org_id=org_id,
            title="Client Roadmap",
            start_date=start,
            duration_months=rm.months_covering(start, end),
            # Plan from what they collect today unless the coach says otherwise.
            baseline_monthly_revenue_cents=measured_monthly_revenue_cents(db, org_id, org_today(db, org_id)),
            target_monthly_revenue_cents=0,
            aov_cents=0,
            funnel_mode="organic_dm",
            rates={},
            status=ROADMAP_STATUS_DRAFT,
            created_by_user_id=user.id,
        )
        db.add(r)
        db.flush()
    for k, v in fields.items():
        if v is not None:
            setattr(r, k, v)
    r.start_date = start
    r.duration_months = rm.months_covering(start, end)
    r.updated_at = datetime.utcnow()
    db.flush()
    if created:
        # Starting content (phases, weekly focus, tasks, SOP links); the coach edits it in place.
        # The template creates every month row, so sync_months isn't needed here.
        tpl.apply_template(db, r, tpl.SWEEP_SCALING_FLOW, user_id=user.id)
    else:
        sync_months(db, r)
    db.flush()
    if replan_needed:
        replan(db, r)
    # Sweep's pipeline shows the same program dates in the client's drawer.
    sp = db.begin_nested()
    try:
        from app.services.client_org_link import push_org_program_to_client

        push_org_program_to_client(db, org)
        sp.commit()
    except Exception as e:
        sp.rollback()
        _log.warning("program sync to pipeline client failed org=%s: %s", org_id, e)
    db.commit()
    return _view(db, r, None, coach=True)


@admin_router.post("/organizations/{org_id}/roadmap/apply-template")
def admin_apply_template(
    org_id: UUID,
    body: ApplyTemplateIn,
    db: Session = Depends(get_db),
    user: User = Depends(require_admin),
):
    r = _coach_roadmap(db, org_id)
    try:
        tpl.apply_template(db, r, body.template_key, user_id=user.id)
    except ValueError as e:
        raise HTTPException(status_code=422, detail=str(e))
    r.updated_at = datetime.utcnow()
    db.commit()
    return _view(db, r, None, coach=True)


@admin_router.post("/organizations/{org_id}/roadmap/ramp")
def admin_ramp_goals(
    org_id: UUID,
    db: Session = Depends(get_db),
    _: User = Depends(require_admin),
):
    """Set this month and every later one to the roadmap's monthly goal."""
    r = _coach_roadmap(db, org_id)
    sync_months(db, r)
    db.flush()
    replan(db, r)
    db.commit()
    return _view(db, r, None, coach=True)


@admin_router.post("/organizations/{org_id}/roadmap/publish")
def admin_publish(
    org_id: UUID,
    db: Session = Depends(get_db),
    _: User = Depends(require_admin),
):
    r = _coach_roadmap(db, org_id)
    r.status = ROADMAP_STATUS_PUBLISHED
    r.published_at = r.published_at or datetime.utcnow()
    db.commit()
    return {"ok": True, "status": r.status}


@admin_router.post("/organizations/{org_id}/roadmap/unpublish")
def admin_unpublish(
    org_id: UUID,
    db: Session = Depends(get_db),
    _: User = Depends(require_admin),
):
    r = _coach_roadmap(db, org_id)
    r.status = ROADMAP_STATUS_DRAFT
    db.commit()
    return {"ok": True, "status": r.status}


@admin_router.put("/organizations/{org_id}/roadmap/months/{month_index}")
def admin_update_month(
    org_id: UUID,
    month_index: int,
    body: MonthUpdateIn,
    db: Session = Depends(get_db),
    _: User = Depends(require_admin),
):
    r = _coach_roadmap(db, org_id)
    m = _month(db, r, month_index)
    fields = body.model_dump(exclude_unset=True)
    for k in ("phase_name", "focus", "revenue_goal_cents"):
        if fields.get(k) is not None:
            setattr(m, k, fields[k])
    if fields.get("rate_overrides") is not None:
        m.rate_overrides = fields["rate_overrides"]
    if fields.get("intangible_goals") is not None:
        m.intangible_goals = [
            {"id": g.get("id") or uuid.uuid4().hex[:12], "text": g["text"].strip(), "done": bool(g.get("done"))}
            for g in fields["intangible_goals"]
        ]
    db.commit()
    return {"ok": True}


@admin_router.put("/organizations/{org_id}/roadmap/weeks/{week_start}")
def admin_update_week(
    org_id: UUID,
    week_start: date,
    body: CoachWeekUpdateIn,
    db: Session = Depends(get_db),
    _: User = Depends(require_admin),
):
    r = _coach_roadmap(db, org_id)
    row = _week_row(db, r, _require_week(db, r, week_start))
    fields = body.model_dump(exclude_unset=True)
    for k in ("focus", "pro_tip", "coach_note"):
        if fields.get(k) is not None:
            setattr(row, k, fields[k])
    if fields.get("completed") is not None:
        row.completed_at = datetime.utcnow() if fields["completed"] else None
    db.commit()
    return {"ok": True}


def _validate_doc(db: Session, org_id: UUID, resource_doc_id: Optional[str]) -> None:
    if resource_doc_id and not doc_is_visible(db, org_id, resource_doc_id):
        raise HTTPException(status_code=422, detail="resource_doc_id is not a document this org can see")


@admin_router.post("/organizations/{org_id}/roadmap/tasks", status_code=status.HTTP_201_CREATED)
def admin_create_task(
    org_id: UUID,
    body: CoachTaskCreateIn,
    db: Session = Depends(get_db),
    user: User = Depends(require_admin),
):
    r = _coach_roadmap(db, org_id)
    week_start = _require_week(db, r, body.week_start)
    _validate_doc(db, org_id, body.resource_doc_id)
    _check_task_cap(db, r, week_start)
    t = ClientRoadmapTask(
        roadmap_id=r.id,
        org_id=org_id,
        week_start=week_start,
        title=body.title.strip(),
        description=body.description,
        due_date=body.due_date,
        resource_doc_id=body.resource_doc_id,
        sort_order=body.sort_order if body.sort_order is not None else _next_sort(db, r, week_start),
        source=TASK_SOURCE_COACH,
        created_by_user_id=user.id,
    )
    db.add(t)
    db.commit()
    return {"id": t.id}


@admin_router.patch("/organizations/{org_id}/roadmap/tasks/{task_id}")
def admin_update_task(
    org_id: UUID,
    task_id: UUID,
    body: CoachTaskUpdateIn,
    db: Session = Depends(get_db),
    user: User = Depends(require_admin),
):
    r = _coach_roadmap(db, org_id)
    t = _task(db, r, task_id, drafts=True)
    fields = body.model_dump(exclude_unset=True)
    if fields.get("approved") is True:
        t.pending_approval = False
    if "week_start" in fields and fields["week_start"] is not None:
        t.week_start = _require_week(db, r, fields["week_start"])
    if "resource_doc_id" in fields:
        _validate_doc(db, org_id, fields["resource_doc_id"])
        t.resource_doc_id = fields["resource_doc_id"] or None
    for k in ("title", "description", "sort_order"):
        if fields.get(k) is not None:
            setattr(t, k, fields[k].strip() if k == "title" else fields[k])
    if "due_date" in fields:
        t.due_date = fields["due_date"]
    if fields.get("completed") is not None:
        _set_done(t, fields["completed"], user)
    db.commit()
    return {"ok": True}


@admin_router.delete("/organizations/{org_id}/roadmap/tasks/{task_id}", status_code=status.HTTP_204_NO_CONTENT)
def admin_delete_task(
    org_id: UUID,
    task_id: UUID,
    db: Session = Depends(get_db),
    _: User = Depends(require_admin),
):
    r = _coach_roadmap(db, org_id)
    db.delete(_task(db, r, task_id, drafts=True))
    db.commit()


@admin_router.post("/organizations/{org_id}/roadmap/weeks/{week_start}/approve-drafts")
def admin_approve_week_drafts(
    org_id: UUID,
    week_start: date,
    db: Session = Depends(get_db),
    _: User = Depends(require_admin),
):
    """Approve every draft task in a week (e.g. all of a call's takeaways) at once."""
    r = _coach_roadmap(db, org_id)
    n = (
        db.query(ClientRoadmapTask)
        .filter(
            ClientRoadmapTask.roadmap_id == r.id,
            ClientRoadmapTask.org_id == org_id,
            ClientRoadmapTask.week_start == week_start,
            ClientRoadmapTask.pending_approval.is_(True),
        )
        .update({ClientRoadmapTask.pending_approval: False}, synchronize_session=False)
    )
    db.commit()
    return {"approved": n}

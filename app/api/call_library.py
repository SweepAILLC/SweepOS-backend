"""Call Library: AI reports for Fathom calls."""

from __future__ import annotations

import uuid

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, status
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.api.deps import check_tab_access, get_current_user, get_db
from app.models.user import User
from app.services import call_library_service as cls

router = APIRouter()


class PatchCallLibraryBody(BaseModel):
    call_title: str = Field(..., min_length=1, max_length=500)


def _require_call_library_tab(db: Session, current_user: User) -> None:
    if not check_tab_access("call_library", current_user, db):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Call Library is not enabled for your organization.",
        )


def _org_id(user: User) -> uuid.UUID:
    raw = getattr(user, "selected_org_id", None) or user.org_id
    return raw if isinstance(raw, uuid.UUID) else uuid.UUID(str(raw))


@router.get("")
def list_call_library(
    background_tasks: BackgroundTasks,
    limit: int = Query(25, ge=1, le=100),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    _require_call_library_tab(db, current_user)
    oid = _org_id(current_user)
    from app.services.call_library_queue import maybe_drain_stuck_pending_on_read

    maybe_drain_stuck_pending_on_read(db, oid, background_tasks)
    return cls.get_call_library_for_org(db, oid, limit=limit, offset=offset)


@router.get("/sales-dashboard")
def get_sales_dashboard(
    days: int = Query(90, ge=0, le=3650, description="Lookback window in days; 0 = all time. Ignored when `end` is set."),
    start: str | None = Query(None, description="Inclusive org-local YYYY-MM-DD (shared date-range filter)."),
    end: str | None = Query(None, description="Inclusive org-local YYYY-MM-DD; with or without `start`, overrides `days`."),
    salesperson: str | None = Query(None, max_length=200),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Objections, hang-up stages and closer weaknesses rolled up from completed sales-call audits."""
    _require_call_library_tab(db, current_user)
    from app.services.date_window import explicit_window
    from app.services.sales_dashboard_service import build_sales_dashboard

    # Same lazy column guards the list endpoint runs; old DBs may lack these columns.
    cls._ensure_call_title_override_column(db)
    cls._ensure_call_deal_columns(db)
    cls._ensure_fathom_meeting_title_column(db)
    cls._ensure_call_analysis_kind_column(db)
    org_id = _org_id(current_user)
    window = explicit_window(db, org_id, start, end)
    return build_sales_dashboard(
        db, org_id, days=days or None, salesperson=salesperson or None, window=window
    )


@router.patch("/{report_id}")
def patch_call_library_report(
    report_id: str,
    body: PatchCallLibraryBody,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    _require_call_library_tab(db, current_user)
    try:
        rid = uuid.UUID(report_id)
    except ValueError:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid report id")
    row = cls.update_call_library_title(db, _org_id(current_user), rid, body.call_title)
    if not row:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Report not found")
    return {"ok": True, "id": str(row.id)}


@router.delete("/{report_id}")
def delete_call_library_report(
    report_id: str,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Delete a single call report (removes the row; source Fathom record is kept)."""
    _require_call_library_tab(db, current_user)
    try:
        rid = uuid.UUID(report_id)
    except ValueError:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid report id")
    ok = cls.delete_call_library_report(db, _org_id(current_user), rid)
    if not ok:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Report not found")
    return {"ok": True, "id": report_id}


@router.post("/retry-llm-failed")
def retry_llm_failed_call_reports(
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Re-queue report generation for calls where the LLM previously failed (still showing as non-complete / analyzing)."""
    _require_call_library_tab(db, current_user)
    n = cls.requeue_llm_failed_reports(db, _org_id(current_user), background_tasks)
    return {"requeued": n}


@router.post("/retry-stuck-pending")
def retry_stuck_pending_call_reports(
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Re-queue library rows stuck in pending (job never ran or was starved during bulk upload)."""
    _require_call_library_tab(db, current_user)
    n = cls.requeue_stuck_pending_reports(db, _org_id(current_user), background_tasks)
    return {"requeued": n}

"""Closeloop (AI DM setter) integration — connect a dashboard URL, status, sync.

Mirrors the GHL paste-a-credential pattern (app.api.ghl): verify upstream before
saving, admin/owner for connect/disconnect, any member for status and Sync now.
While connected, the worker writes Closeloop's daily numbers onto the org's KPI
rows (app.services.closeloop_sync); see docs/integrations/CLOSELOOP.md.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.api.deps import get_current_user, get_db, require_admin_or_owner
from app.core.config import settings
from app.long_jobs import schedule_background_work
from app.models.user import User
from app.services import closeloop_client as cl
from app.services.closeloop_sync import run_closeloop_sync_background

logger = logging.getLogger(__name__)
router = APIRouter()

# Sync now within this long of the last completed sync is a no-op.
_SYNC_DEBOUNCE = timedelta(seconds=60)


class CloseloopConnectIn(BaseModel):
    dashboard_url: str = Field(..., min_length=1, max_length=512, description="Closeloop dashboard URL")


class CloseloopStatusResponse(BaseModel):
    connected: bool
    host: Optional[str] = None
    last_sync_at: Optional[str] = None
    # True when the last successful sync is older than 2x the sync interval.
    stale: bool = False
    message: Optional[str] = None
    lifetime_leads: Optional[int] = None


class CloseloopSyncResponse(BaseModel):
    started: bool
    message: Optional[str] = None


def _org_id(user: User) -> uuid.UUID:
    raw = getattr(user, "selected_org_id", None) or user.org_id
    return raw if isinstance(raw, uuid.UUID) else uuid.UUID(str(raw))


def _is_stale(last_sync_at: Optional[datetime]) -> bool:
    if last_sync_at is None:
        return False
    interval = int(getattr(settings, "CLOSELOOP_SYNC_INTERVAL_SEC", 3600) or 3600)
    return datetime.utcnow() - last_sync_at.replace(tzinfo=None) > timedelta(seconds=2 * interval)


def _utc_iso(value: Optional[datetime]) -> Optional[str]:
    """last_sync_at is stored as naive UTC; send it with its offset so browsers don't read it as local."""
    if value is None:
        return None
    return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).isoformat()


@router.post("/connect", response_model=CloseloopStatusResponse)
def connect_closeloop(
    body: CloseloopConnectIn,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    current_user: User = Depends(require_admin_or_owner),
):
    org_id = _org_id(current_user)
    try:
        subdomain = cl.parse_dashboard_subdomain(body.dashboard_url)
    except cl.CloseloopConfigError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)) from e

    # Verify before persisting — a dead dashboard must never save as "connected".
    try:
        lifetime = cl.fetch_stats(subdomain)
    except cl.CloseloopApiError as e:
        logger.info("closeloop verify failed org=%s host=%s: %s", org_id, cl.dashboard_host(subdomain), e)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Could not read stats from {cl.dashboard_host(subdomain)}. Check the dashboard URL.",
        ) from e

    row = cl.upsert_closeloop_connection(db, org_id, subdomain)
    # First sync backfills history into the KPI rows; runs off the request.
    schedule_background_work(run_closeloop_sync_background, background_tasks, org_id)
    return CloseloopStatusResponse(
        connected=True,
        host=row.account_id,
        lifetime_leads=lifetime.get("total_leads"),
        message="Connected. Importing Closeloop history into your KPIs; this takes a minute or two.",
    )


@router.get("/status", response_model=CloseloopStatusResponse)
def get_closeloop_status(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    row = cl.get_closeloop_token(db, _org_id(current_user))
    if row is None:
        return CloseloopStatusResponse(connected=False)
    return CloseloopStatusResponse(
        connected=True,
        host=row.account_id,
        last_sync_at=_utc_iso(row.last_sync_at),
        stale=_is_stale(row.last_sync_at),
    )


@router.post("/sync", response_model=CloseloopSyncResponse)
def sync_closeloop_now(
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    row = cl.get_closeloop_token(db, org_id)
    if row is None:
        return CloseloopSyncResponse(started=False, message="Closeloop is not connected for this organization.")
    if row.last_sync_at is not None and datetime.utcnow() - row.last_sync_at.replace(tzinfo=None) < _SYNC_DEBOUNCE:
        return CloseloopSyncResponse(started=False, message="Synced less than a minute ago.")
    schedule_background_work(run_closeloop_sync_background, background_tasks, org_id)
    return CloseloopSyncResponse(started=True, message="Closeloop sync started.")


@router.delete("/disconnect")
def disconnect_closeloop(
    db: Session = Depends(get_db),
    current_user: User = Depends(require_admin_or_owner),
):
    # KPI rows already written keep their Closeloop numbers (and dm_source).
    # New days go back to EOD logging only.
    deleted = cl.delete_closeloop_connection(db, _org_id(current_user))
    return {"ok": True, "deleted": deleted}

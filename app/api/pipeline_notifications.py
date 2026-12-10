"""
In-app bell for pipeline follow-up notifications + the digest's settings.

Every route resolves the active org from `selected_org_id` and filters by
it; an id from another org is a 404. Read state is org-wide (a shared team
inbox). Any org member can read and clear; only admins/owners change the
digest settings.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import List, Optional
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import func, or_
from sqlalchemy.orm import Session

from app.api.deps import get_current_user
from app.core.rate_limit import rate_limit
from app.db.session import get_db
from app.models.client import Client
from app.models.organization import Organization
from app.models.pipeline_notification import PipelineNotification
from app.models.user import User

router = APIRouter()

MAX_LIST = 50


def _org_id(user: User) -> UUID:
    return getattr(user, "selected_org_id", None) or user.org_id


def _visible(now: datetime):
    """Unread and not snoozed."""
    return (
        PipelineNotification.read_at.is_(None),
        or_(PipelineNotification.snoozed_until.is_(None), PipelineNotification.snoozed_until <= now),
    )


class PipelineNotificationOut(BaseModel):
    id: UUID
    client_id: Optional[UUID] = None
    kind: str
    category: str = "pipeline"
    link_url: Optional[str] = None
    priority: str
    lead_score: Optional[int] = None
    title: str
    body: Optional[str] = None
    from_state: Optional[str] = None
    to_state: Optional[str] = None
    client_stage: Optional[str] = None
    created_at: datetime
    read_at: Optional[datetime] = None
    snoozed_until: Optional[datetime] = None


class UnreadCount(BaseModel):
    unread: int
    high_priority: int


class SnoozeBody(BaseModel):
    hours: int = Field(24, ge=1, le=24 * 14)


class DigestSettings(BaseModel):
    enabled: bool
    high_priority_only: bool
    send_hour: int


class DigestSettingsPatch(BaseModel):
    enabled: Optional[bool] = None
    high_priority_only: Optional[bool] = None
    send_hour: Optional[int] = Field(None, ge=0, le=23)


def _stage(client_state) -> Optional[str]:
    if client_state is None:
        return None
    return client_state.value if hasattr(client_state, "value") else str(client_state)


@router.get("", response_model=List[PipelineNotificationOut])
def list_notifications(
    include_read: bool = Query(False),
    category: Optional[str] = Query(None, description="pipeline | ads | funnel | payment | onboarding | integration"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Newest first, high priority on top. Unread only unless include_read."""
    org_id = _org_id(current_user)
    now = datetime.utcnow()
    q = (
        db.query(PipelineNotification, Client.lifecycle_state)
        # Ads and onboarding rows have no client; a client row must be this org's.
        .outerjoin(Client, (Client.id == PipelineNotification.client_id) & (Client.org_id == org_id))
        .filter(PipelineNotification.org_id == org_id)
        .filter(or_(PipelineNotification.client_id.is_(None), Client.id.isnot(None)))
    )
    if category:
        q = q.filter(PipelineNotification.category == category)
    if not include_read:
        q = q.filter(*_visible(now))
    rows = (
        q.order_by(
            (PipelineNotification.priority == "high").desc(),
            PipelineNotification.created_at.desc(),
        )
        .limit(MAX_LIST)
        .all()
    )
    out = []
    for n, state in rows:
        item = PipelineNotificationOut.model_validate(n, from_attributes=True)
        item.client_stage = _stage(state)
        out.append(item)
    return out


@router.get("/unread-count", response_model=UnreadCount)
def unread_count(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    now = datetime.utcnow()
    total, high = (
        db.query(
            func.count(PipelineNotification.id),
            func.count(PipelineNotification.id).filter(PipelineNotification.priority == "high"),
        )
        .filter(PipelineNotification.org_id == org_id, *_visible(now))
        .one()
    )
    return UnreadCount(unread=int(total or 0), high_priority=int(high or 0))


def _get_owned(db: Session, org_id: UUID, notification_id: UUID) -> PipelineNotification:
    row = (
        db.query(PipelineNotification)
        .filter(PipelineNotification.id == notification_id, PipelineNotification.org_id == org_id)
        .first()
    )
    if row is None:
        raise HTTPException(status_code=404, detail="Notification not found")
    return row


@router.post("/read-all", response_model=UnreadCount)
def mark_all_read(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    now = datetime.utcnow()
    db.query(PipelineNotification).filter(
        PipelineNotification.org_id == org_id, PipelineNotification.read_at.is_(None)
    ).update({"read_at": now, "read_by_user_id": current_user.id}, synchronize_session=False)
    db.commit()
    return UnreadCount(unread=0, high_priority=0)


@router.post("/{notification_id}/read", response_model=PipelineNotificationOut)
def mark_read(
    notification_id: UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    row = _get_owned(db, _org_id(current_user), notification_id)
    if row.read_at is None:
        row.read_at = datetime.utcnow()
        row.read_by_user_id = current_user.id
        db.commit()
        db.refresh(row)
    return PipelineNotificationOut.model_validate(row, from_attributes=True)


@router.post("/{notification_id}/snooze", response_model=PipelineNotificationOut)
def snooze(
    notification_id: UUID,
    body: Optional[SnoozeBody] = None,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    row = _get_owned(db, _org_id(current_user), notification_id)
    hours = body.hours if body else 24
    row.snoozed_until = datetime.utcnow() + timedelta(hours=hours)
    db.commit()
    db.refresh(row)
    return PipelineNotificationOut.model_validate(row, from_attributes=True)


def _require_admin(db: Session, user: User, org_id: UUID) -> Organization:
    from app.api.organizations import _require_org_admin

    _require_org_admin(db, user, org_id)
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if org is None:
        raise HTTPException(status_code=404, detail="Organization not found")
    return org


@router.get("/settings", response_model=DigestSettings)
def get_digest_settings(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    from app.services.pipeline_digest import get_settings

    org = db.query(Organization).filter(Organization.id == _org_id(current_user)).first()
    return DigestSettings(**get_settings(org))


@router.patch("/settings", response_model=DigestSettings)
def update_digest_settings(
    body: DigestSettingsPatch,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    from app.services.pipeline_digest import merge_settings

    org = _require_admin(db, current_user, _org_id(current_user))
    try:
        cfg = merge_settings(org, body.model_dump(exclude_unset=True))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    db.commit()
    return DigestSettings(**cfg)


@router.post("/settings/test")
@rate_limit(max_requests=5, window_seconds=900)
def send_test(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    from app.services.pipeline_digest import send_test_digest

    org = _require_admin(db, current_user, _org_id(current_user))
    return send_test_digest(db, org)

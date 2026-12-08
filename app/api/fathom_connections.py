"""Per-closer Fathom account connections.

Mounted at /integrations/fathom. Any org member manages their OWN connection;
admins/owners can also list and remove every closer's connection in the org.
"""
from __future__ import annotations

import json
import logging
import uuid
from typing import List, Optional

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request, status
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.api.deps import get_current_user, get_db
from app.api.integrations import _verify_fathom_webhook_signature
from app.models.fathom_account_connection import FathomAccountConnection
from app.models.fathom_call_record import FathomCallRecord
from app.models.user import User
from app.services import fathom_connections as fc
from app.services.fathom_ingest import ingest_meeting_payload, queue_fathom_webhook_record_followups
from app.services.org_user_context import user_can_manage_org_integrations

logger = logging.getLogger(__name__)
router = APIRouter()

_MAX_BODY = 2 * 1024 * 1024


class FathomConnectionIn(BaseModel):
    api_key: str = Field(..., min_length=8, max_length=500)
    label: Optional[str] = Field(None, max_length=120)


class FathomConnectionOut(BaseModel):
    id: str
    user_id: str
    user_email: Optional[str] = None
    label: Optional[str] = None
    webhook_active: bool
    last_error: Optional[str] = None
    last_call_at: Optional[str] = None
    calls_ingested: int = 0
    is_mine: bool = False


def _org_id(user: User) -> uuid.UUID:
    return getattr(user, "selected_org_id", None) or user.org_id


def _serialize(db: Session, conn: FathomAccountConnection, me: User, email: Optional[str]) -> FathomConnectionOut:
    n = (
        db.query(FathomCallRecord)
        .filter(FathomCallRecord.org_id == conn.org_id, FathomCallRecord.connection_id == conn.id)
        .count()
    )
    return FathomConnectionOut(
        id=str(conn.id),
        user_id=str(conn.user_id),
        user_email=email,
        label=conn.label,
        webhook_active=bool(conn.webhook_id),
        last_error=conn.last_error,
        last_call_at=conn.last_call_at.isoformat() if conn.last_call_at else None,
        calls_ingested=n,
        is_mine=conn.user_id == me.id,
    )


@router.get("/connections", response_model=List[FathomConnectionOut])
def list_connections(db: Session = Depends(get_db), current_user: User = Depends(get_current_user)):
    org_id = _org_id(current_user)
    q = db.query(FathomAccountConnection).filter(FathomAccountConnection.org_id == org_id)
    if not user_can_manage_org_integrations(current_user, db):
        q = q.filter(FathomAccountConnection.user_id == current_user.id)
    rows = q.order_by(FathomAccountConnection.created_at.asc()).all()
    emails = {u.id: u.email for u in db.query(User).filter(User.id.in_({r.user_id for r in rows})).all()} if rows else {}
    return [_serialize(db, r, current_user, emails.get(r.user_id)) for r in rows]


@router.put("/connections/me", response_model=FathomConnectionOut)
def save_my_connection(
    body: FathomConnectionIn,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Save the caller's own Fathom key for this org and (re)register its webhook."""
    org_id = _org_id(current_user)
    try:
        conn = fc.upsert_connection(db, org_id, current_user.id, body.api_key, label=body.label)
    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    result = fc.register_connection_webhook(db, conn)
    if not result.get("success"):
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=result.get("error") or "Fathom webhook registration failed",
        )
    db.refresh(conn)
    return _serialize(db, conn, current_user, current_user.email)


@router.delete("/connections/{connection_id}")
def delete_connection(
    connection_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    conn = (
        db.query(FathomAccountConnection)
        .filter(FathomAccountConnection.id == connection_id, FathomAccountConnection.org_id == org_id)
        .first()
    )
    if not conn:
        raise HTTPException(status_code=404, detail="Connection not found")
    if conn.user_id != current_user.id and not user_can_manage_org_integrations(current_user, db):
        raise HTTPException(status_code=403, detail="You can only remove your own Fathom connection.")
    # Past calls stay in the Call Library; only the live feed stops. connection_id nulls via FK.
    db.delete(conn)
    db.commit()
    return {"ok": True}


@router.post("/webhook/{org_id}/{connection_id}")
async def receive_connection_webhook(
    org_id: uuid.UUID,
    connection_id: uuid.UUID,
    request: Request,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
):
    conn = (
        db.query(FathomAccountConnection)
        .filter(FathomAccountConnection.id == connection_id, FathomAccountConnection.org_id == org_id)
        .first()
    )
    if not conn:
        raise HTTPException(status_code=404, detail="Unknown connection")

    raw = await request.body()
    if len(raw) > _MAX_BODY:
        raise HTTPException(status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, detail="Payload too large")

    secret = fc.connection_webhook_secret(conn)
    if not secret:
        # Never accept unsigned payloads on a per-closer endpoint.
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Webhook secret not set")
    headers = {k.lower(): v for k, v in request.headers.items()}
    if not _verify_fathom_webhook_signature(secret, headers, raw):
        logger.warning("Fathom connection webhook signature mismatch conn=%s", connection_id)
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid webhook signature")

    try:
        payload = json.loads(raw)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON")
    meeting = None
    if isinstance(payload, dict):
        for k in ("meeting", "recording", "data", "item"):
            v = payload.get(k)
            if isinstance(v, dict) and ("recording_id" in v or "calendar_invitees" in v or "transcript" in v):
                meeting = v
                break
        meeting = meeting or payload
    if not isinstance(meeting, dict):
        raise HTTPException(status_code=400, detail="Missing meeting payload")

    try:
        status_str, _cid, row_id = ingest_meeting_payload(db, org_id, meeting, connection=conn)
    except Exception:
        logger.exception("Fathom connection ingest failed conn=%s", connection_id)
        db.rollback()
        return {"ok": False, "status": "ingest_error"}

    if status_str in ("ok", "ok_unlinked") and row_id:
        queue_fathom_webhook_record_followups(background_tasks, org_id, row_id)
    return {"ok": True, "status": status_str}

"""Per-closer Fathom account connections.

Each closer pastes their own Fathom API key for an org. We register one webhook
per (org, closer) pointing at that org, and only ingest a call when it matches one
of the org's team sales-call bookings. A closer working for several orgs therefore
only feeds each org the calls that belong to it.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.client_checkin import ClientCheckIn
from app.models.fathom_account_connection import FathomAccountConnection
from app.models.user import User
from app.services.fathom_client import (
    create_webhook,
    decrypt_fathom_api_key,
    encrypt_fathom_api_key,
    normalize_fathom_api_key,
)

logger = logging.getLogger(__name__)

# A Fathom recording must start within this window of the booked sales call.
MATCH_WINDOW = timedelta(hours=6)


def connection_webhook_destination(org_id: uuid.UUID, connection_id: uuid.UUID) -> Optional[str]:
    base = (getattr(settings, "BACKEND_PUBLIC_URL", None) or "").strip().rstrip("/")
    if not base:
        return None
    return f"{base}/integrations/fathom/webhook/{org_id}/{connection_id}"


def get_connection(db: Session, org_id: uuid.UUID, user_id: uuid.UUID) -> Optional[FathomAccountConnection]:
    return (
        db.query(FathomAccountConnection)
        .filter(FathomAccountConnection.org_id == org_id, FathomAccountConnection.user_id == user_id)
        .first()
    )


def connection_api_key(conn: FathomAccountConnection) -> Optional[str]:
    return normalize_fathom_api_key(decrypt_fathom_api_key(conn.api_key))


def connection_webhook_secret(conn: FathomAccountConnection) -> str:
    return (decrypt_fathom_api_key(conn.webhook_secret) or "").strip()


def upsert_connection(
    db: Session,
    org_id: uuid.UUID,
    user_id: uuid.UUID,
    raw_api_key: str,
    *,
    label: Optional[str] = None,
) -> FathomAccountConnection:
    key = normalize_fathom_api_key(raw_api_key)
    if not key:
        raise ValueError("Enter a valid Fathom API key.")
    conn = get_connection(db, org_id, user_id)
    if conn is None:
        conn = FathomAccountConnection(org_id=org_id, user_id=user_id, api_key=encrypt_fathom_api_key(key))
        db.add(conn)
    else:
        conn.api_key = encrypt_fathom_api_key(key)
        # New key means the old webhook belongs to a different Fathom account.
        conn.webhook_id = None
        conn.webhook_secret = None
        conn.webhook_url = None
    if label is not None:
        conn.label = label.strip()[:120] or None
    conn.last_error = None
    db.commit()
    db.refresh(conn)
    return conn


def register_connection_webhook(db: Session, conn: FathomAccountConnection) -> Dict[str, Any]:
    """Create the Fathom webhook for this connection. Records the outcome on the row."""
    destination = connection_webhook_destination(conn.org_id, conn.id)
    if not destination:
        conn.last_error = "BACKEND_PUBLIC_URL is not set; cannot create webhook destination."
        db.commit()
        return {"success": False, "webhook_active": False, "error": conn.last_error}
    if not destination.lower().startswith("https://"):
        # Local dev: key is saved, webhook needs a public HTTPS URL.
        return {"success": True, "webhook_active": False, "skipped": True, "reason": "non_public_destination"}
    key = connection_api_key(conn)
    if not key:
        conn.last_error = "Fathom API key missing."
        db.commit()
        return {"success": False, "webhook_active": False, "error": conn.last_error}
    try:
        wh = create_webhook(destination_url=destination, api_key=key)
    except Exception as exc:  # noqa: BLE001
        detail = str(exc)
        resp = getattr(exc, "response", None)
        if resp is not None:
            try:
                body = resp.json()
                if isinstance(body, dict) and body.get("detail"):
                    detail = str(body["detail"])
            except Exception:
                pass
        logger.exception("fathom connection webhook failed conn=%s", conn.id)
        conn.last_error = detail[:1000]
        db.commit()
        return {"success": False, "webhook_active": False, "error": detail}
    conn.webhook_id = str(wh.get("id") or "")[:200] or None
    secret = str(wh.get("secret") or "")[:500] or None
    conn.webhook_secret = encrypt_fathom_api_key(secret) if secret else None
    conn.webhook_url = str(wh.get("url") or destination)[:2000]
    conn.last_error = None
    db.commit()
    return {"success": True, "webhook_active": bool(conn.webhook_id), "webhook_id": conn.webhook_id}


def _parse_dt(raw: Any) -> Optional[datetime]:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def meeting_invitee_emails(meeting: Dict[str, Any], *, exclude: Optional[str] = None) -> List[str]:
    """Lowercased external-ish emails on the Fathom meeting (excludes the closer's own)."""
    skip = (exclude or "").strip().lower()
    out: List[str] = []
    for inv in meeting.get("calendar_invitees") or []:
        if isinstance(inv, dict) and inv.get("email"):
            out.append(str(inv["email"]))
    for block in meeting.get("transcript") or []:
        sp = block.get("speaker") if isinstance(block, dict) else None
        if isinstance(sp, dict) and sp.get("matched_calendar_invitee_email"):
            out.append(str(sp["matched_calendar_invitee_email"]))
    seen: List[str] = []
    for e in out:
        e = e.strip().lower()
        if e and e != skip and e not in seen:
            seen.append(e)
    return seen


def match_team_sales_booking(
    db: Session,
    org_id: uuid.UUID,
    meeting: Dict[str, Any],
    *,
    closer_email: Optional[str] = None,
) -> Optional[ClientCheckIn]:
    """The org's sales-call booking this Fathom meeting corresponds to, or None.

    Match = non-cancelled sales-call check-in in this org whose attendee is on the
    meeting and whose start is within MATCH_WINDOW of the recording.
    """
    emails = meeting_invitee_emails(meeting, exclude=closer_email)
    if not emails:
        return None
    start = (
        _parse_dt(meeting.get("scheduled_start_time"))
        or _parse_dt(meeting.get("recording_start_time"))
        or _parse_dt(meeting.get("created_at"))
    )
    if start is None:
        return None
    return (
        db.query(ClientCheckIn)
        .filter(
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.is_sales_call.is_(True),
            ClientCheckIn.cancelled.is_(False),
            func.lower(ClientCheckIn.attendee_email).in_(emails),
            ClientCheckIn.start_time >= start - MATCH_WINDOW,
            ClientCheckIn.start_time <= start + MATCH_WINDOW,
        )
        .order_by(func.abs(func.extract("epoch", ClientCheckIn.start_time - start)))
        .first()
    )


def connection_closer(db: Session, conn: FathomAccountConnection) -> Optional[User]:
    return db.query(User).filter(User.id == conn.user_id).first()

"""
Carry a check-in across a provider reschedule.

Cal.com gives a rescheduled booking a new uid and marks the original booking cancelled
(``rescheduled: true``). Without this, the webhook and the periodic sync both treat the new
uid as a brand-new booking: a second check-in row appears, new-booking automations and
Discord alerts fire again, and sales flags stay behind on the old uid.

``adopt_rescheduled_checkin`` moves the existing row (and its ``CalendarBookingSales`` flags)
to the new uid so the caller's normal upsert updates it in place.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime
from typing import Any, Dict, Optional

from sqlalchemy.orm import Session

from app.models.calendar_booking_sales import CalendarBookingSales
from app.models.client_checkin import ClientCheckIn

LOG = logging.getLogger(__name__)


def calcom_predecessor_uid(payload: Dict[str, Any]) -> Optional[str]:
    """The original booking uid a Cal.com booking was rescheduled from, if any.

    Webhook payloads carry ``rescheduleUid``; v2 booking objects carry ``rescheduledFromUid``
    (``fromReschedule`` in older payloads).
    """
    if not isinstance(payload, dict):
        return None
    for key in ("rescheduleUid", "rescheduledFromUid", "fromReschedule"):
        value = payload.get(key)
        if value:
            return str(value).strip() or None
    return None


def is_calcom_reschedule_predecessor(booking: Dict[str, Any]) -> bool:
    """True for the cancelled original left behind when a Cal.com booking is rescheduled."""
    if not isinstance(booking, dict) or not booking.get("rescheduled"):
        return False
    status = str(booking.get("status") or "").lower()
    return status in ("cancelled", "canceled") or bool(booking.get("cancelled"))


def adopt_rescheduled_checkin(
    db: Session,
    *,
    org_id: uuid.UUID,
    provider: str,
    new_event_id: str,
    old_event_id: Optional[str],
    new_start: Optional[datetime] = None,
) -> Optional[ClientCheckIn]:
    """Point the check-in for ``old_event_id`` at ``new_event_id``.

    Returns the adopted row, or None when there is nothing to adopt. When a row for the new
    uid already exists (the other path got there first), the old row is marked cancelled so
    it stops showing as a live booking and its sales flags are kept on the new row. Pending
    post-booking automation jobs follow the new uid and, given ``new_start``, are re-timed.
    Does not commit.
    """
    if not old_event_id or not new_event_id or old_event_id == new_event_id:
        return None

    base = db.query(ClientCheckIn).filter(
        ClientCheckIn.org_id == org_id,
        ClientCheckIn.provider == provider,
    )
    old_row = base.filter(ClientCheckIn.event_id == old_event_id).first()
    if old_row is None:
        return None

    new_row = base.filter(ClientCheckIn.event_id == new_event_id).first()
    if new_row is not None:
        old_row.cancelled = True
        if old_row.is_sales_call and not new_row.is_sales_call:
            new_row.is_sales_call = True
        if old_row.sale_closed is not None and new_row.sale_closed is None:
            new_row.sale_closed = old_row.sale_closed
        _move_sales_flags(db, org_id=org_id, provider=provider, old_event_id=old_event_id, new_event_id=new_event_id)
        _retarget_jobs(db, org_id, new_row.client_id or old_row.client_id, provider, old_event_id, new_event_id, new_start)
        return None

    old_row.event_id = new_event_id
    old_row.cancelled = False
    _move_sales_flags(db, org_id=org_id, provider=provider, old_event_id=old_event_id, new_event_id=new_event_id)
    _retarget_jobs(db, org_id, old_row.client_id, provider, old_event_id, new_event_id, new_start)
    LOG.info(
        "calendar reschedule: org=%s provider=%s check_in=%s moved to new uid",
        org_id, provider, old_row.id,
    )
    return old_row


def _retarget_jobs(db, org_id, client_id, provider, old_event_id, new_event_id, new_start) -> None:
    from app.services.automation_engine import retarget_booking_jobs

    retarget_booking_jobs(
        db,
        org_id=org_id,
        client_id=client_id,
        provider=provider,
        old_external_id=old_event_id,
        new_external_id=new_event_id,
        new_start=new_start,
    )


def _move_sales_flags(
    db: Session,
    *,
    org_id: uuid.UUID,
    provider: str,
    old_event_id: str,
    new_event_id: str,
) -> None:
    base = db.query(CalendarBookingSales).filter(
        CalendarBookingSales.org_id == org_id,
        CalendarBookingSales.provider == provider,
    )
    old_sales = base.filter(CalendarBookingSales.event_id == old_event_id).first()
    if old_sales is None:
        return
    if base.filter(CalendarBookingSales.event_id == new_event_id).first() is not None:
        return
    old_sales.event_id = new_event_id

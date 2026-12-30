"""
Move a booking to a new start time from the Calendar tab or the client drawer.

Manual check-ins are ours, so the row is updated directly. Cal.com bookings are rescheduled
through Cal.com (POST /v2/bookings/{uid}/reschedule), which keeps the booking length, emails
the attendees and gives the booking a new uid; the existing row and its sales flags are then
carried to that uid with ``adopt_rescheduled_checkin``, so the later webhook and sync update
it in place instead of adding a second booking. Other providers are read-only here.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Optional

import httpx
from sqlalchemy.orm import Session

from app.models.client_checkin import ClientCheckIn
from app.services.calendar_booking_time import ensure_utc, parse_utc_instant
from app.services.calendar_reschedule import adopt_rescheduled_checkin

LOG = logging.getLogger(__name__)

MOVABLE_PROVIDERS = ("manual", "calcom")
CALCOM_RESCHEDULE_API_VERSION = "2026-02-25"
CALCOM_TIMEOUT_SECONDS = 30.0


class CalendarMoveError(Exception):
    """A move the caller should report to the user, with the HTTP status to use."""

    def __init__(self, status_code: int, message: str):
        super().__init__(message)
        self.status_code = status_code
        self.message = message


def _calcom_error_message(resp: httpx.Response) -> str:
    try:
        body = resp.json()
    except ValueError:
        return (resp.text or "").strip()[:300] or f"Cal.com returned {resp.status_code}"
    if isinstance(body, dict):
        err = body.get("error")
        if isinstance(err, dict) and err.get("message"):
            return str(err["message"])[:300]
        if body.get("message"):
            return str(body["message"])[:300]
    return f"Cal.com returned {resp.status_code}"


def reschedule_calcom_booking(
    access_token: str,
    booking_uid: str,
    new_start: datetime,
    reason: Optional[str] = None,
) -> Dict[str, Any]:
    """Reschedule one Cal.com booking. Returns the new booking object (``data``), or {}."""
    payload: Dict[str, Any] = {"start": ensure_utc(new_start).strftime("%Y-%m-%dT%H:%M:%S.000Z")}
    if reason and reason.strip():
        payload["reschedulingReason"] = reason.strip()[:500]
    try:
        resp = httpx.post(
            f"https://api.cal.com/v2/bookings/{booking_uid}/reschedule",
            headers={
                "Authorization": f"Bearer {access_token}",
                "Content-Type": "application/json",
                "cal-api-version": CALCOM_RESCHEDULE_API_VERSION,
            },
            json=payload,
            timeout=CALCOM_TIMEOUT_SECONDS,
        )
    except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
        LOG.warning("Cal.com reschedule could not connect for %s: %s", booking_uid, exc)
        raise CalendarMoveError(502, "Couldn't reach Cal.com. Nothing was changed.") from exc
    except httpx.HTTPError as exc:
        # The request may have reached Cal.com, so the booking may have moved.
        LOG.warning("Cal.com reschedule got no answer for %s: %s", booking_uid, exc)
        raise CalendarMoveError(
            504,
            "Cal.com didn't answer in time. The booking may have moved: refresh before trying again.",
        ) from exc

    if resp.status_code not in (200, 201):
        message = _calcom_error_message(resp)
        LOG.info("Cal.com refused reschedule of %s (%s): %s", booking_uid, resp.status_code, message)
        status = resp.status_code if resp.status_code in (400, 404, 409, 422) else 502
        raise CalendarMoveError(status, f"Cal.com didn't accept the move: {message}")

    try:
        data = resp.json().get("data")
    except (ValueError, AttributeError):
        data = None
    if not isinstance(data, dict):
        # The booking moved, but the new uid is unreadable; the next sync reconciles it.
        LOG.warning("Cal.com reschedule of %s returned no booking object", booking_uid)
        return {}
    return data


def _set_times(row: ClientCheckIn, start: datetime, end: Optional[datetime]) -> None:
    row.start_time = start
    if end is not None:
        row.end_time = end


def move_calendar_booking(
    db: Session,
    *,
    org_id: uuid.UUID,
    check_in_id: uuid.UUID,
    new_start: datetime,
    access_token_getter: Callable[[], str],
    reason: Optional[str] = None,
) -> ClientCheckIn:
    """Move one booking to ``new_start``, keeping its length. Commits on success.

    ``access_token_getter`` returns the org's Cal.com token; it is only called for Cal.com rows.
    """
    row = (
        db.query(ClientCheckIn)
        .filter(ClientCheckIn.id == check_in_id, ClientCheckIn.org_id == org_id)
        .first()
    )
    if row is None:
        raise CalendarMoveError(404, "Booking not found.")
    if row.provider not in MOVABLE_PROVIDERS:
        raise CalendarMoveError(400, "Only manual and Cal.com bookings can be moved here.")
    if row.cancelled:
        raise CalendarMoveError(409, "Cancelled bookings can't be moved.")

    new_start = ensure_utc(new_start)
    old_start = ensure_utc(row.start_time) if row.start_time else None
    duration = (ensure_utc(row.end_time) - old_start) if (row.end_time and old_start) else None
    if old_start is not None and old_start == new_start:
        return row
    planned_end = new_start + duration if duration is not None else None
    now = datetime.now(timezone.utc)

    if row.provider == "manual":
        _set_times(row, new_start, planned_end)
        if (planned_end or new_start) > now:
            row.completed = False  # a call that hasn't happened yet can't have been held
        row.updated_at = datetime.now(new_start.tzinfo)
        db.commit()
        db.refresh(row)
        return row

    if (ensure_utc(row.end_time) if row.end_time else old_start or now) <= now:
        raise CalendarMoveError(409, "This Cal.com booking has already happened, so it can't be moved.")
    if new_start <= now:
        raise CalendarMoveError(400, "Cal.com bookings can't be moved into the past.")

    old_uid = (row.event_id or "").strip()
    if not old_uid:
        raise CalendarMoveError(400, "This booking has no Cal.com id, so it can't be moved.")

    booking = reschedule_calcom_booking(access_token_getter(), old_uid, new_start, reason)
    new_uid = str(booking.get("uid") or "").strip()
    row_id = row.id
    start_raw = booking.get("start") or booking.get("startTime")
    try:
        confirmed_start = parse_utc_instant(start_raw) if start_raw else new_start
    except (TypeError, ValueError):
        confirmed_start = new_start
    if new_uid and new_uid != old_uid:
        adopt_rescheduled_checkin(
            db,
            org_id=org_id,
            provider="calcom",
            new_event_id=new_uid,
            old_event_id=old_uid,
            new_start=confirmed_start,
        )
        db.flush()
        # The webhook may have adopted it first; either way one live row holds the new uid.
        row = (
            db.query(ClientCheckIn)
            .filter(
                ClientCheckIn.org_id == org_id,
                ClientCheckIn.provider == "calcom",
                ClientCheckIn.event_id == new_uid,
            )
            .first()
        ) or db.query(ClientCheckIn).filter(ClientCheckIn.id == row_id).first()

    try:
        start_raw = booking.get("start") or booking.get("startTime")
        end_raw = booking.get("end") or booking.get("endTime")
        start = parse_utc_instant(start_raw) if start_raw else new_start
        end = parse_utc_instant(end_raw) if end_raw else (start + duration if duration else None)
    except (TypeError, ValueError):
        start, end = new_start, planned_end
    _set_times(row, start, end)
    row.cancelled = False
    row.updated_at = datetime.now(new_start.tzinfo)
    db.commit()
    db.refresh(row)
    return row

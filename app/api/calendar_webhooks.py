"""Calendly + Cal.com booking webhooks → upsert ClientCheckIn → fire pre-sale automation.

Real-time complement to the pull-based ``checkin_sync`` job. Configure these in your
Calendly / Cal.com dashboards as:

- Calendly: ``{BACKEND_PUBLIC_URL}/webhooks/calendly/{org_id}`` — subscribe to
  ``invitee.created`` (and optionally ``invitee.canceled``). Set the Calendly signing
  secret via ``CALENDLY_WEBHOOK_SECRET`` and we will verify ``Calendly-Webhook-Signature``.
- Cal.com: ``{BACKEND_PUBLIC_URL}/webhooks/calcom/{org_id}`` — trigger ``BOOKING_CREATED``
  (and optionally ``BOOKING_CANCELLED``). Set the per-org webhook secret via
  ``CALCOM_WEBHOOK_SECRET`` and we will verify the ``X-Cal-Signature-256`` HMAC-SHA256.

Trust model mirrors :mod:`app.api.fathom_webhooks`: org_id in the URL plus an optional
shared HMAC secret. When the secret env var isn't set we accept the webhook (matching
Fathom's behavior) and log a warning, so local-dev / first-time setup still works while
production deployments can lock things down by setting the secret.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Tuple

from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlalchemy import and_
from sqlalchemy.orm import Session

from app.db.session import get_db
from app.models.client import Client
from app.models.client_checkin import ClientCheckIn
from app.services.automation_engine import on_booking_created_pre_sale
from app.services.calcom_bookings_client import extract_calcom_attendees
from app.services.checkin_sync import (
    ensure_client_for_booking_attendee,
    get_or_create_calendar_placeholder_client,
    get_sales_call_flags,
    normalize_email,
)
from app.services.calendar_booking_time import ensure_utc
from app.services.calendar_reschedule import adopt_rescheduled_checkin, calcom_predecessor_uid
from app.services.terminal_metrics_service import invalidate_terminal_monthly_trends_cache

LOG = logging.getLogger(__name__)
router = APIRouter()

_MAX_WEBHOOK_BODY_BYTES = 1 * 1024 * 1024


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _parse_org(org_id: str) -> uuid.UUID:
    try:
        return uuid.UUID(org_id)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid org_id") from exc


def verify_calcom_signature(secret: Optional[str], header_value: str, raw_body: bytes) -> bool:
    """Cal.com X-Cal-Signature-256 is HMAC-SHA256 hex of the raw body."""
    if not secret:
        return True
    expected = hmac.new(secret.encode(), raw_body, hashlib.sha256).hexdigest()
    candidates = [
        header_value.strip(),
        header_value.strip().split("=", 1)[-1].strip() if "=" in header_value else "",
    ]
    return any(hmac.compare_digest(c, expected) for c in candidates if c)


def verify_calendly_signature(secret: Optional[str], header_value: str, raw_body: bytes) -> bool:
    """Calendly-Webhook-Signature is ``t=<unix>,v1=<hex>`` over ``{t}.{body}``."""
    if not secret:
        return True
    parts: Dict[str, str] = {}
    for chunk in (header_value or "").split(","):
        if "=" in chunk:
            k, v = chunk.split("=", 1)
            parts[k.strip()] = v.strip()
    ts = parts.get("t")
    sig = parts.get("v1")
    if not ts or not sig:
        expected = hmac.new(secret.encode(), raw_body, hashlib.sha256).hexdigest()
        return hmac.compare_digest(header_value.strip(), expected) if header_value.strip() else False
    signed = f"{ts}.".encode("utf-8") + raw_body
    expected = hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest()
    return hmac.compare_digest(sig, expected)


def _verify_calendar_signature(
    db: Session,
    org_id: uuid.UUID,
    provider: str,
    header_value: str,
    raw_body: bytes,
) -> None:
    from app.services.calendar_webhook_onboard import resolve_calendar_webhook_secret

    secret = resolve_calendar_webhook_secret(db, org_id, provider)
    if not secret:
        LOG.warning("calendar webhook: no signing secret for org=%s provider=%s; accepting", org_id, provider)
        return
    ok = (
        verify_calcom_signature(secret, header_value, raw_body)
        if provider == "calcom"
        else verify_calendly_signature(secret, header_value, raw_body)
    )
    if not ok:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Invalid webhook signature")


def _parse_iso_datetime(value: Any) -> Optional[datetime]:
    if not isinstance(value, str) or not value:
        return None
    try:
        # Accept "...Z" suffix (Calendly + Cal.com both emit it).
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None


async def _read_body_async(request: Request) -> bytes:
    raw_body = await request.body()
    if len(raw_body) > _MAX_WEBHOOK_BODY_BYTES:
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail="Payload too large",
        )
    return raw_body


def _booking_completed(start_time: datetime, end_time: Optional[datetime], *, now: Optional[datetime] = None) -> bool:
    """Past when effective end (end_time or start_time) is before now."""
    now_utc = ensure_utc(now or datetime.now(timezone.utc))
    boundary = end_time if end_time is not None else start_time
    if boundary is None:
        return False
    return ensure_utc(boundary) < now_utc


def _resolve_host_user_id(db: Session, org_id: uuid.UUID, host_email: Optional[str]) -> Optional[uuid.UUID]:
    """Best-effort match of a booking's host/organizer email to an org User — never
    raises; a miss just means this checkin stays unattributed to a specific rep."""
    if not host_email:
        return None
    try:
        from app.models.user import User

        email = str(host_email).strip().lower()
        if not email:
            return None
        row = (
            db.query(User)
            .filter(User.org_id == org_id, User.email.ilike(email))
            .first()
        )
        return row.id if row else None
    except Exception:
        LOG.exception("calendar webhook: host_user_id resolution failed for %s", host_email)
        return None


def _upsert_check_in(
    db: Session,
    *,
    org_id: uuid.UUID,
    client_id: uuid.UUID,
    provider: str,
    event_id: str,
    event_uri: Optional[str],
    title: Optional[str],
    start_time: datetime,
    end_time: Optional[datetime],
    location: Optional[str],
    meeting_url: Optional[str],
    attendee_email: str,
    attendee_name: Optional[str],
    event_type_id: Optional[str],
    event_type_label: Optional[str],
    cancelled: bool,
    raw_payload: Dict[str, Any],
    host_email: Optional[str] = None,
    refresh_host: bool = False,
) -> Tuple[ClientCheckIn, bool]:
    """Insert or refresh a ClientCheckIn row. Returns (row, is_new).

    ``refresh_host`` lets a round-robin reassignment replace the stored host; otherwise the
    first host seen wins.
    """
    host_user_id = _resolve_host_user_id(db, org_id, host_email)
    is_sales_call, sale_closed = get_sales_call_flags(
        db, org_id, provider, event_id, event_type_id
    )
    completed = _booking_completed(start_time, end_time)
    existing = (
        db.query(ClientCheckIn)
        .filter(
            and_(
                ClientCheckIn.org_id == org_id,
                ClientCheckIn.event_id == event_id,
                ClientCheckIn.provider == provider,
            )
        )
        .first()
    )
    if existing:
        times_changed = existing.start_time != start_time or existing.end_time != end_time
        existing.title = title or existing.title
        existing.start_time = start_time
        existing.end_time = end_time
        existing.location = location or existing.location
        existing.meeting_url = meeting_url or existing.meeting_url
        if event_type_id and not existing.event_type_id:
            existing.event_type_id = event_type_id
        if event_type_label and not existing.event_type_label:
            existing.event_type_label = event_type_label
        if cancelled:
            existing.cancelled = True
        if times_changed or not completed:
            existing.completed = completed
        elif completed and not existing.completed:
            existing.completed = True
        if not getattr(existing, "is_sales_call", False) and is_sales_call:
            existing.is_sales_call = True
        if getattr(existing, "sale_closed", None) is None and sale_closed is not None:
            from app.services.sale_close_stamp import stamp_sale_closed

            stamp_sale_closed(existing, sale_closed)
        if host_email and (refresh_host or not existing.host_email):
            existing.host_email = host_email
        if host_user_id and (refresh_host or not existing.host_user_id):
            existing.host_user_id = host_user_id
        existing.updated_at = datetime.now(timezone.utc)
        existing.raw_event_data = json.dumps(raw_payload)
        return existing, False

    row = ClientCheckIn(
        org_id=org_id,
        client_id=client_id,
        event_id=event_id,
        event_uri=event_uri,
        provider=provider,
        title=title,
        start_time=start_time,
        end_time=end_time,
        location=location,
        meeting_url=meeting_url,
        attendee_email=attendee_email,
        attendee_name=attendee_name,
        event_type_id=event_type_id,
        event_type_label=event_type_label,
        completed=completed,
        cancelled=cancelled,
        no_show=False,
        is_sales_call=is_sales_call,
        sale_closed=sale_closed,
        sale_closed_at=datetime.now(timezone.utc) if sale_closed is True else None,
        raw_event_data=json.dumps(raw_payload),
        host_email=host_email,
        host_user_id=host_user_id,
    )
    db.add(row)
    return row, True


def _calendly_form_answers(invitee: Dict[str, Any]) -> Dict[str, Any]:
    """Flatten Calendly's invitee.questions_and_answers into {question: answer}."""
    qa = invitee.get("questions_and_answers")
    if not isinstance(qa, list):
        return {}
    out: Dict[str, Any] = {}
    for item in qa:
        if not isinstance(item, dict):
            continue
        question = str(item.get("question") or "").strip()
        answer = item.get("answer")
        if question and answer not in (None, ""):
            out[question] = answer
    return out


# Core identity fields already shown elsewhere in the embed (name/email) or not
# useful as a "form answer" (location/guests/title/notes) — skip these so the
# booking-form fields are the custom questions, not a restatement of the above.
_CALCOM_SKIP_RESPONSE_KEYS = {"name", "email", "location", "guests", "title", "notes"}


def _calcom_form_answers(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Flatten Cal.com's payload.responses (or bookingFieldsResponses) into {label: value}."""
    responses = payload.get("responses")
    if not isinstance(responses, dict):
        responses = payload.get("bookingFieldsResponses")
    if not isinstance(responses, dict):
        return {}
    out: Dict[str, Any] = {}
    for key, value in responses.items():
        if str(key).strip().lower() in _CALCOM_SKIP_RESPONSE_KEYS:
            continue
        if isinstance(value, dict):
            label = str(value.get("label") or key)
            answer = value.get("value")
        else:
            label = str(key)
            answer = value
        if answer not in (None, ""):
            out[label] = answer
    return out


def _run_pipeline_after_webhook(db: Session, org_id: uuid.UUID, client_id: uuid.UUID) -> None:
    try:
        from app.services.client_automation import process_pipeline_lifecycle_for_client

        client = db.query(Client).filter(Client.id == client_id, Client.org_id == org_id).first()
        if client and process_pipeline_lifecycle_for_client(db, client):
            db.commit()
    except Exception as exc:
        LOG.warning("calendar webhook: pipeline lifecycle failed: %s", exc)


# ---------------------------------------------------------------------------
# Calendly
# ---------------------------------------------------------------------------

def _extract_calendly_invitee(payload: Dict[str, Any]) -> Tuple[str, Dict[str, Any], Dict[str, Any]]:
    """Return (event_kind, invitee_dict, scheduled_event_dict) from a Calendly v2 payload.

    Calendly's webhook envelope is ``{"event": "<kind>", "payload": {...invitee...}}``
    where the invitee dict has a nested ``scheduled_event`` block. We accept both the
    raw envelope and the legacy "invitee at the top level" shape so we don't break if
    Calendly tweaks their payload again.
    """
    kind = str(payload.get("event") or payload.get("kind") or "").lower()
    invitee = payload.get("payload") if isinstance(payload.get("payload"), dict) else payload
    scheduled = invitee.get("scheduled_event") if isinstance(invitee, dict) else None
    if not isinstance(scheduled, dict):
        scheduled = {}
    return kind, invitee or {}, scheduled


@router.post("/calendly/{org_id}")
async def calendly_webhook(
    org_id: str,
    request: Request,
    db: Session = Depends(get_db),
):
    """Public Calendly webhook (set this URL on a v2 webhook subscription).

    Fires the pre-sale post-booking automation when a brand-new invitee is created
    AND the client has no recorded sale. ``invitee.canceled`` flips the corresponding
    check-in's cancelled flag so the timeline stays accurate.
    """
    org_uuid = _parse_org(org_id)
    raw_body = await _read_body_async(request)

    sig_header = (
        request.headers.get("calendly-webhook-signature")
        or request.headers.get("x-calendly-signature")
        or ""
    )
    _verify_calendar_signature(db, org_uuid, "calendly", sig_header, raw_body)

    try:
        body = json.loads(raw_body)
    except Exception as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid JSON") from exc
    if not isinstance(body, dict):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Expected JSON object")

    return _ingest_and_process_calendly(db, org_uuid, body)


def _ingest_and_process_calendly(db: Session, org_uuid: uuid.UUID, body: Dict[str, Any]) -> Dict[str, Any]:
    from app.services.inbound_webhook_inbox import (
        mark_inbound_done,
        mark_inbound_retry,
        record_inbound_event,
    )

    kind, invitee, scheduled = _extract_calendly_invitee(body)
    event_uri = str(scheduled.get("uri") or "")
    event_uuid = event_uri.rsplit("/", 1)[-1] if event_uri else (str(invitee.get("uri") or "").rsplit("/", 1)[-1])
    inbox_id = event_uuid or f"calendly-{kind or 'unknown'}"
    row, _ = record_inbound_event(
        db,
        org_id=org_uuid,
        provider="calendly",
        event_id=inbox_id,
        event_type=kind,
        payload=body,
    )
    if row.status == "done":
        return {"ok": True, "is_new": False, "fired_jobs": [], "deduped": True}
    try:
        result = process_calendly_webhook_payload(db, org_uuid, body)
        mark_inbound_done(db, row)
        return result
    except HTTPException:
        raise
    except Exception as exc:
        mark_inbound_retry(db, row, str(exc))
        raise


def process_calendly_webhook_payload(db: Session, org_uuid: uuid.UUID, body: Dict[str, Any]) -> Dict[str, Any]:
    """Process a verified Calendly payload. Used by the HTTP handler and inbox retries."""
    kind, invitee, scheduled = _extract_calendly_invitee(body)
    if kind not in ("invitee.created", "invitee.canceled"):
        # Acknowledge so Calendly doesn't keep retrying, but skip work.
        return {"ok": True, "skipped": True, "reason": f"unsupported_event:{kind or 'unknown'}"}

    invitee_email = str(invitee.get("email") or "").strip()
    title = scheduled.get("name") or invitee.get("name")
    use_placeholder = not invitee_email
    if use_placeholder:
        placeholder = get_or_create_calendar_placeholder_client(db, org_uuid)
        invitee_email = placeholder.email
        invitee_name = str(title or "Calendar event").strip() or None
    else:
        invitee_name = str(invitee.get("name") or "").strip() or None

    event_uri = str(scheduled.get("uri") or "")
    event_uuid = event_uri.rsplit("/", 1)[-1] if event_uri else (str(invitee.get("uri") or "").rsplit("/", 1)[-1])
    if not event_uuid:
        return {"ok": True, "skipped": True, "reason": "no_event_id"}

    start_time = _parse_iso_datetime(scheduled.get("start_time")) or datetime.now(timezone.utc)
    end_time = _parse_iso_datetime(scheduled.get("end_time"))
    location_raw = scheduled.get("location") or {}
    location = (
        location_raw.get("location") if isinstance(location_raw, dict) else (str(location_raw) if location_raw else None)
    )
    meeting_url = location_raw.get("join_url") if isinstance(location_raw, dict) else None

    event_type_uri = scheduled.get("event_type")
    if isinstance(event_type_uri, dict):
        event_type_uri = event_type_uri.get("uri") or ""
    event_type_uri = str(event_type_uri or "") or None
    event_type_label = (scheduled.get("name") or title or None)

    cancelled = kind == "invitee.canceled" or str(invitee.get("status") or "").lower() in ("canceled", "cancelled")

    # Team/round-robin event types carry the assigned host(s) in event_memberships.
    # Single-host event types typically omit it — host stays unattributed, which is fine.
    host_email: Optional[str] = None
    memberships = scheduled.get("event_memberships")
    if isinstance(memberships, list) and memberships:
        first = memberships[0]
        if isinstance(first, dict):
            host_email = first.get("user_email") or None

    try:
        if use_placeholder:
            client = get_or_create_calendar_placeholder_client(db, org_uuid)
        else:
            client = ensure_client_for_booking_attendee(db, org_uuid, invitee_email, invitee_name)
    except Exception as e:  # pragma: no cover - defensive
        LOG.exception("calendly webhook: failed to resolve client for %s: %s", invitee_email, e)
        client = None
    if not client:
        return {"ok": True, "skipped": True, "reason": "no_matching_client"}

    checkin, is_new = _upsert_check_in(
        db,
        org_id=org_uuid,
        client_id=client.id,
        provider="calendly",
        event_id=event_uuid,
        event_uri=event_uri or None,
        title=title,
        start_time=start_time,
        end_time=end_time,
        location=location,
        meeting_url=meeting_url,
        attendee_email=invitee_email,
        attendee_name=invitee_name,
        event_type_id=event_type_uri,
        event_type_label=event_type_label,
        cancelled=cancelled,
        raw_payload=body,
        host_email=host_email,
    )
    db.commit()
    invalidate_terminal_monthly_trends_cache(org_uuid)
    try:
        from app.services.kpi_integration_sync import sync_kpi_for_datetime

        sync_kpi_for_datetime(db, org_uuid, start_time, commit=True)
    except Exception:
        LOG.exception("calendly webhook: KPI live sync failed")
    _run_pipeline_after_webhook(db, org_uuid, client.id)

    if is_new and not cancelled:
        try:
            from app.services.integration_side_effects import emit_new_booking_discord

            emit_new_booking_discord(
                db,
                org_id=org_uuid,
                provider="calendly",
                event_id=event_uuid,
                client=client,
                attendee_name=invitee_name,
                attendee_email=invitee_email,
                event_type_label=event_type_label,
                start_time=start_time,
                form_answers=_calendly_form_answers(invitee),
                is_sales_call=bool(checkin.is_sales_call),
                event_type_id=event_type_uri,
            )
        except Exception as e:
            LOG.warning("discord_notify new_booking (calendly) skipped: %s", e)

    fired_jobs: list[str] = []
    if is_new and not cancelled and not use_placeholder:
        try:
            ids = on_booking_created_pre_sale(
                db,
                org_id=org_uuid,
                client_id=client.id,
                provider="calendly",
                external_booking_id=event_uuid,
                event_type_id=event_type_uri,
                event_type_label=event_type_label,
                attendee_email=invitee_email,
                start_time=start_time,
            )
            db.commit()
            fired_jobs = [str(x) for x in ids]
        except Exception as e:
            db.rollback()
            LOG.exception("calendly webhook: pre-sale automation failed: %s", e)

    LOG.info(
        "calendly webhook org=%s event=%s invitee=%s new=%s fired_jobs=%s",
        org_id, kind, normalize_email(invitee_email), is_new, len(fired_jobs),
    )
    return {"ok": True, "is_new": is_new, "fired_jobs": fired_jobs}


# ---------------------------------------------------------------------------
# Cal.com
# ---------------------------------------------------------------------------

@router.post("/calcom/{org_id}")
async def calcom_webhook(
    org_id: str,
    request: Request,
    db: Session = Depends(get_db),
):
    """Public Cal.com webhook (set this URL on a BOOKING_CREATED / BOOKING_CANCELLED hook).

    Fires the pre-sale post-booking automation on BOOKING_CREATED.
    """
    org_uuid = _parse_org(org_id)
    raw_body = await _read_body_async(request)

    sig_header = (
        request.headers.get("x-cal-signature-256")
        or request.headers.get("x-cal-signature")
        or ""
    )
    _verify_calendar_signature(db, org_uuid, "calcom", sig_header, raw_body)

    try:
        body = json.loads(raw_body)
    except Exception as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid JSON") from exc
    if not isinstance(body, dict):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Expected JSON object")

    return _ingest_and_process_calcom(db, org_uuid, body)


def _ingest_and_process_calcom(db: Session, org_uuid: uuid.UUID, body: Dict[str, Any]) -> Dict[str, Any]:
    from app.services.inbound_webhook_inbox import (
        mark_inbound_done,
        mark_inbound_retry,
        record_inbound_event,
    )

    payload = body.get("payload") if isinstance(body.get("payload"), dict) else body
    event_id = str(payload.get("uid") or payload.get("id") or "")
    trigger = str(body.get("triggerEvent") or body.get("type") or "").upper()
    inbox_id = event_id or f"calcom-{trigger or 'unknown'}"
    row, _ = record_inbound_event(
        db,
        org_id=org_uuid,
        provider="calcom",
        event_id=inbox_id,
        event_type=trigger,
        payload=body,
    )
    if row.status == "done":
        return {"ok": True, "is_new": False, "fired_jobs": [], "deduped": True}
    try:
        result = process_calcom_webhook_payload(db, org_uuid, body)
        mark_inbound_done(db, row)
        return result
    except HTTPException:
        raise
    except Exception as exc:
        mark_inbound_retry(db, row, str(exc))
        raise


def process_calcom_webhook_payload(db: Session, org_uuid: uuid.UUID, body: Dict[str, Any]) -> Dict[str, Any]:
    trigger = str(body.get("triggerEvent") or body.get("type") or "").upper()
    if trigger not in ("BOOKING_CREATED", "BOOKING_CANCELLED", "BOOKING_RESCHEDULED", "BOOKING_REASSIGNED"):
        return {"ok": True, "skipped": True, "reason": f"unsupported_event:{trigger or 'unknown'}"}

    payload = body.get("payload") if isinstance(body.get("payload"), dict) else body
    event_id = str(payload.get("uid") or payload.get("id") or "")
    if not event_id:
        return {"ok": True, "skipped": True, "reason": "no_event_id"}

    title = payload.get("title") or payload.get("eventTitle")
    start_time = _parse_iso_datetime(payload.get("startTime")) or datetime.now(timezone.utc)
    end_time = _parse_iso_datetime(payload.get("endTime"))
    location = payload.get("location")
    meeting_url = payload.get("meetingUrl")
    if not meeting_url:
        meta = payload.get("metadata")
        if isinstance(meta, dict):
            meeting_url = meta.get("videoCallUrl")

    attendees = extract_calcom_attendees(payload if isinstance(payload, dict) else {})
    primary = attendees[0] if attendees else None
    attendee_email = (primary or {}).get("email")
    use_placeholder = not attendee_email
    if use_placeholder:
        placeholder = get_or_create_calendar_placeholder_client(db, org_uuid)
        attendee_email = placeholder.email
        attendee_name = str(title or "Calendar event").strip() or None
    else:
        attendee_email = str(attendee_email).strip()
        attendee_name = (primary or {}).get("name")

    event_type_id = (
        str(payload.get("eventTypeId"))
        if payload.get("eventTypeId") is not None
        else (str((payload.get("eventType") or {}).get("id")) if (payload.get("eventType") or {}).get("id") is not None else None)
    )
    event_type_label = (payload.get("eventType") or {}).get("title") or title

    cancelled = trigger == "BOOKING_CANCELLED"

    # Team/round-robin bookings carry the assigned host in `organizer`. Single-host
    # setups typically still populate this with the one connected account.
    organizer = payload.get("organizer")
    host_email = organizer.get("email") if isinstance(organizer, dict) else None

    try:
        if use_placeholder:
            client = get_or_create_calendar_placeholder_client(db, org_uuid)
        else:
            client = ensure_client_for_booking_attendee(db, org_uuid, attendee_email, attendee_name)
    except Exception as e:  # pragma: no cover - defensive
        LOG.exception("calcom webhook: failed to resolve client for %s: %s", attendee_email, e)
        client = None
    if not client:
        return {"ok": True, "skipped": True, "reason": "no_matching_client"}

    if trigger == "BOOKING_RESCHEDULED":
        # A reschedule arrives under a new uid; move the existing row onto it so the upsert
        # below updates it instead of inserting a duplicate and re-firing new-booking hooks.
        adopt_rescheduled_checkin(
            db,
            org_id=org_uuid,
            provider="calcom",
            new_event_id=event_id,
            old_event_id=calcom_predecessor_uid(payload),
            new_start=start_time,
        )

    checkin, is_new = _upsert_check_in(
        db,
        org_id=org_uuid,
        client_id=client.id,
        provider="calcom",
        event_id=event_id,
        event_uri=None,
        title=title,
        start_time=start_time,
        end_time=end_time,
        location=location if isinstance(location, str) else None,
        meeting_url=meeting_url if isinstance(meeting_url, str) else None,
        attendee_email=attendee_email,
        attendee_name=attendee_name,
        event_type_id=event_type_id,
        event_type_label=event_type_label,
        cancelled=cancelled,
        raw_payload=body,
        host_email=host_email,
        refresh_host=trigger == "BOOKING_REASSIGNED",
    )
    db.commit()
    invalidate_terminal_monthly_trends_cache(org_uuid)
    try:
        from app.services.kpi_integration_sync import sync_kpi_for_datetime

        sync_kpi_for_datetime(db, org_uuid, start_time, commit=True)
    except Exception:
        LOG.exception("calendly webhook: KPI live sync failed")
    _run_pipeline_after_webhook(db, org_uuid, client.id)

    if is_new and not cancelled:
        try:
            from app.services.integration_side_effects import emit_new_booking_discord

            emit_new_booking_discord(
                db,
                org_id=org_uuid,
                provider="calcom",
                event_id=event_id,
                client=client,
                attendee_name=attendee_name,
                attendee_email=attendee_email,
                event_type_label=event_type_label,
                start_time=start_time,
                form_answers=_calcom_form_answers(payload),
                is_sales_call=bool(checkin.is_sales_call),
                event_type_id=event_type_id,
            )
        except Exception as e:
            LOG.warning("discord_notify new_booking (calcom) skipped: %s", e)

    fired_jobs: list[str] = []
    if is_new and not cancelled and not use_placeholder:
        try:
            ids = on_booking_created_pre_sale(
                db,
                org_id=org_uuid,
                client_id=client.id,
                provider="calcom",
                external_booking_id=event_id,
                event_type_id=event_type_id,
                event_type_label=event_type_label,
                attendee_email=attendee_email,
                start_time=start_time,
            )
            db.commit()
            fired_jobs = [str(x) for x in ids]
        except Exception as e:
            db.rollback()
            LOG.exception("calcom webhook: pre-sale automation failed: %s", e)

    LOG.info(
        "calcom webhook org=%s trigger=%s attendee=%s new=%s fired_jobs=%s",
        org_uuid, trigger, normalize_email(attendee_email), is_new, len(fired_jobs),
    )
    return {"ok": True, "is_new": is_new, "fired_jobs": fired_jobs}

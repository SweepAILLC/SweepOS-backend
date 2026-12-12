"""Meta webhook for Instagram DMs (object=instagram, field=messages).

Set this one URL in the Meta dashboard (App → Webhooks → Instagram):
  Callback URL: {BACKEND_PUBLIC_URL}/webhooks/instagram-dm
  Fields: messages, messaging_referral, standby
  Verify token: META_WEBHOOK_VERIFY_TOKEN (whatever you set in backend/.env)

Meta's delivery rules this follows: answer 200 within 5 seconds, or Meta retries and,
after an hour of failures, unsubscribes the account. Deliveries can repeat, arrive out
of order and batch many events. So each verified entry is written to the durable
webhook inbox (encrypted, idempotent), the request is answered at once, and the
messages are ingested after the response; the worker retries anything that fails.

One app-level callback, not per-org (unlike Fathom's per-org URL) — the org is
resolved per event from the IG-scoped business account id in entry['id'].
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import uuid
from typing import Any, Dict, List, Optional, Tuple

from fastapi import APIRouter, BackgroundTasks, HTTPException, Query, Request, Response, status
from fastapi.concurrency import run_in_threadpool
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.encryption import decrypt_token, encrypt_token
from app.db.session import SessionLocal
from app.models.oauth_token import OAuthProvider, OAuthToken
from app.services import meta_graph_client as meta
from app.services.instagram_dm_ingest import ingest_messaging_event

logger = logging.getLogger(__name__)
router = APIRouter()

# Meta batches up to 1,000 updates per delivery; a 413 would make it retry forever.
_MAX_WEBHOOK_BODY_BYTES = 8 * 1024 * 1024
PROVIDER = "instagram_dm"
# entry keys that carry message events: `messaging` when we are the primary app,
# `standby` when another app (SWEEP Setter / CloseLoop) holds the thread.
_EVENT_KEYS = ("messaging", "standby")


@router.get("/instagram-dm")
def verify_instagram_dm_webhook(
    hub_mode: Optional[str] = Query(None, alias="hub.mode"),
    hub_verify_token: Optional[str] = Query(None, alias="hub.verify_token"),
    hub_challenge: Optional[str] = Query(None, alias="hub.challenge"),
):
    """Meta's one-time GET handshake when you click "Verify and save" in the dashboard."""
    expected = (getattr(settings, "META_WEBHOOK_VERIFY_TOKEN", None) or "").strip()
    token_ok = bool(expected) and hmac.compare_digest((hub_verify_token or "").encode(), expected.encode())
    if hub_mode == "subscribe" and token_ok and hub_challenge:
        return Response(content=hub_challenge, media_type="text/plain")
    raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Webhook verification failed")


def _resolve_org(db: Session, ig_business_id: str) -> Optional[Tuple[uuid.UUID, str]]:
    """The org that connected this Instagram account, and the route it connected through
    ("instagram" for Instagram Login, else "facebook"). Ambiguous or unknown: None."""
    rows = (
        db.query(OAuthToken.org_id, OAuthToken.scope)
        .filter(
            OAuthToken.provider == OAuthProvider.INSTAGRAM_DM,
            OAuthToken.account_id == ig_business_id,
        )
        .limit(2)
        .all()
    )
    if len({r.org_id for r in rows}) != 1:
        if rows:
            logger.error("instagram_dm webhook: account connected to several orgs, event dropped")
        return None
    route = "instagram" if "login_type:instagram_login" in (rows[0].scope or "") else "facebook"
    return rows[0].org_id, route


def _resolve_org_id(db: Session, ig_business_id: str) -> Optional[uuid.UUID]:
    resolved = _resolve_org(db, ig_business_id)
    return resolved[0] if resolved else None


async def _read_capped(request: Request) -> bytes:
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > _MAX_WEBHOOK_BODY_BYTES:
        raise HTTPException(status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, detail="Payload too large")
    chunks: List[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > _MAX_WEBHOOK_BODY_BYTES:
            raise HTTPException(status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, detail="Payload too large")
        chunks.append(chunk)
    return b"".join(chunks)


def _entry_events(entry: Dict[str, Any]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for key in _EVENT_KEYS:
        items = entry.get(key)
        if isinstance(items, list):
            out.extend(e for e in items if isinstance(e, dict))
    return out


def _entry_event_id(ig_business_id: str, events: List[Dict[str, Any]]) -> str:
    """Same entry redelivered gives the same id, so a Meta retry is one inbox row."""
    digest = hashlib.sha256(json.dumps(events, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return f"{ig_business_id}:{digest[:48]}"


@router.post("/instagram-dm")
async def receive_instagram_dm_webhook(request: Request, background: BackgroundTasks):
    raw_body = await _read_capped(request)

    # Raw bytes as received: Meta signs its escaped-unicode payload, which is what arrives.
    signature = request.headers.get("x-hub-signature-256")
    source = meta.webhook_signature_source(raw_body, signature)
    if source is None:
        logger.warning("instagram_dm webhook signature mismatch")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid webhook signature")

    try:
        body = json.loads(raw_body)
    except Exception:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid JSON")

    if not isinstance(body, dict) or body.get("object") != "instagram":
        # Not ours: acknowledge so Meta does not keep retrying it.
        return {"ok": True, "skipped": True}

    entries = body.get("entry")
    if not isinstance(entries, list):
        return {"ok": True, "skipped": True, "reason": "no_entries"}

    row_ids, unresolved = await run_in_threadpool(_record_entries, entries, source)
    if unresolved:
        logger.warning("instagram_dm webhook: %d entries had no matching connected org", unresolved)
    if row_ids:
        background.add_task(run_in_threadpool, _process_rows, row_ids)
    return {"ok": True, "queued": len(row_ids), "unresolved_org": unresolved}


def _record_entries(entries: list, source: Optional[str] = None) -> Tuple[List[uuid.UUID], int]:
    """Write each entry to the durable inbox. Fails as a whole (500, Meta retries) if the DB is down.

    `source` is the route that signed the delivery. An entry from the other route than the
    one the org connected through is a duplicate copy of the same message and is skipped.
    """
    from app.services.inbound_webhook_inbox import record_inbound_event

    db = SessionLocal()
    row_ids: List[uuid.UUID] = []
    unresolved = 0
    org_cache: Dict[str, Optional[Tuple[uuid.UUID, str]]] = {}
    try:
        for entry in entries:
            if not isinstance(entry, dict) or not entry.get("id"):
                continue
            ig_business_id = str(entry["id"])
            events = _entry_events(entry)
            if not events:
                continue
            if ig_business_id not in org_cache:
                org_cache[ig_business_id] = _resolve_org(db, ig_business_id)
            resolved = org_cache[ig_business_id]
            org_id = resolved[0] if resolved else None
            if resolved and source in ("facebook", "instagram") and source != resolved[1]:
                continue  # the copy delivered through the route this org did not connect with
            if org_id is None:
                unresolved += 1
                # Account id only (a business id, not message content): shows which
                # account is delivering without a Sweep connection.
                logger.warning("instagram_dm webhook: no connected org for account %s", ig_business_id)
                continue
            payload = {
                "ig_business_id": ig_business_id,
                # Message text is PII: the inbox row holds it encrypted only.
                "enc": encrypt_token(json.dumps(events, separators=(",", ":"))),
            }
            row, is_new = record_inbound_event(
                db,
                org_id=org_id,
                provider=PROVIDER,
                event_id=_entry_event_id(ig_business_id, events),
                event_type="messaging",
                payload=payload,
            )
            if is_new or row.status != "done":
                row_ids.append(row.id)
    except HTTPException:
        raise
    except Exception:
        logger.exception("instagram_dm webhook: could not record delivery")
        db.rollback()
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Could not record delivery")
    finally:
        db.close()
    return row_ids, unresolved


def process_instagram_dm_inbox_payload(db: Session, org_id: uuid.UUID, payload: Dict[str, Any]) -> None:
    """Ingest one recorded entry. Used right after the response and by the worker's retry flush.

    Each message gets its own savepoint; if any fail, the row raises after the rest are
    saved, so the worker retries it (ingest is idempotent per message id).
    """
    ig_business_id = str(payload.get("ig_business_id") or "")
    enc = payload.get("enc")
    if not ig_business_id or not enc:
        return
    events = json.loads(decrypt_token(enc))
    # Oldest first, since Meta does not guarantee delivery order.
    events.sort(key=lambda e: e.get("timestamp") or 0)
    failed = 0
    for messaging_event in events:
        try:
            with db.begin_nested():
                ingest_messaging_event(db, org_id, ig_business_id, messaging_event)
        except Exception:
            failed += 1
            logger.exception("instagram_dm ingest failed org=%s", org_id)
    db.commit()
    # Name new threads ("Instagram user" otherwise). Best effort: never fails the delivery.
    try:
        from app.services.instagram_dm_profiles import enrich_missing_usernames

        enrich_missing_usernames(db, org_id)
    except Exception:
        db.rollback()
        logger.warning("instagram_dm profile enrichment failed org=%s", org_id)
    if failed:
        raise RuntimeError(f"{failed} of {len(events)} messages failed to ingest")


def _process_rows(row_ids: List[uuid.UUID]) -> None:
    from app.models.inbound_webhook_event import InboundWebhookEvent
    from app.services.inbound_webhook_inbox import process_recorded_event

    db = SessionLocal()
    try:
        for row_id in row_ids:
            row = (
                db.query(InboundWebhookEvent)
                .filter(InboundWebhookEvent.id == row_id, InboundWebhookEvent.provider == PROVIDER)
                .with_for_update(skip_locked=True)
                .first()
            )
            if row is None or row.status == "done":
                db.rollback()
                continue
            if process_recorded_event(db, row, process_instagram_dm_inbox_payload):
                # Processed: the encrypted copy is no longer needed.
                row.payload = {"purged": True}
                db.commit()
    except Exception:
        # The rows stay pending; the worker's inbox flush retries them.
        logger.exception("instagram_dm webhook: post-response processing failed")
        db.rollback()
    finally:
        db.close()

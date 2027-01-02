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


# --- Meta compliance callbacks (required for App Review / Live mode) -------------------
#
# Set in the Meta app, Instagram > API setup with Instagram login > Business login settings:
#   Deauthorize callback URL:    {BACKEND_PUBLIC_URL}/webhooks/instagram-dm/deauthorize
#   Data deletion request URL:   {BACKEND_PUBLIC_URL}/webhooks/instagram-dm/data-deletion
# Meta POSTs a form field `signed_request` = base64url(HMAC-SHA256 signature) "." base64url(JSON),
# signed with the app secret; the JSON carries the Instagram-scoped `user_id` of the account.

_DELETION_STATUS_PATH = "/webhooks/instagram-dm/data-deletion/status"


def _b64url_decode(data: str) -> bytes:
    import base64

    return base64.urlsafe_b64decode(data + "=" * (-len(data) % 4))


def parse_signed_request(signed_request: str) -> Optional[Dict[str, Any]]:
    """Payload of a valid Meta signed_request, else None. Either configured app secret may sign."""
    try:
        sig_b64, payload_b64 = signed_request.split(".", 1)
        sig = _b64url_decode(sig_b64)
        payload = json.loads(_b64url_decode(payload_b64))
    except Exception:
        return None
    if not isinstance(payload, dict) or str(payload.get("algorithm", "")).upper() != "HMAC-SHA256":
        return None
    secrets = [
        s
        for s in (
            (getattr(settings, "INSTAGRAM_APP_SECRET", None) or "").strip(),
            (getattr(settings, "META_APP_SECRET", None) or "").strip(),
        )
        if s
    ]
    matched = False
    for secret in secrets:
        expected = hmac.new(secret.encode(), payload_b64.encode(), hashlib.sha256).digest()
        matched = hmac.compare_digest(expected, sig) or matched
    return payload if matched else None


async def _signed_payload(request: Request) -> Dict[str, Any]:
    form = await request.form()
    payload = parse_signed_request(str(form.get("signed_request") or ""))
    if payload is None or not str(payload.get("user_id") or "").strip():
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid signed_request")
    return payload


def _tokens_for_account(db: Session, ig_user_id: str) -> List[OAuthToken]:
    return (
        db.query(OAuthToken)
        .filter(OAuthToken.provider == OAuthProvider.INSTAGRAM_DM, OAuthToken.account_id == ig_user_id)
        .all()
    )


_DISCONNECT_RESOURCE = "instagram_dm_account"


def account_ref(ig_user_id: str) -> str:
    """Hash of an Instagram account id, as kept in the audit log after a disconnect."""
    return hashlib.sha256(f"instagram_dm:{ig_user_id}".encode()).hexdigest()


def record_disconnect(db: Session, org_id: uuid.UUID, ig_user_id: str) -> None:
    """Remember which org this account was connected to, in the same transaction as the
    token delete. Meta usually sends the data deletion request after the deauthorize
    callback, when the connection is already gone; this is how deletion still finds the org.
    Raw SQL like app.core.audit (the native enum stores values, not names), but without
    its commit and swallowed errors: the record must not be lost."""
    from sqlalchemy import text

    db.execute(
        text(
            "INSERT INTO audit_logs (id, org_id, event_type, resource_type, resource_id, created_at) "
            "VALUES (:id, :org_id, CAST('oauth_disconnected' AS auditeventtype), :rt, :rid, NOW())"
        ),
        {"id": uuid.uuid4(), "org_id": org_id, "rt": _DISCONNECT_RESOURCE, "rid": account_ref(ig_user_id)},
    )
    # Stored output written from DM text (idea bundle, Recreate drafts) goes with the connection.
    from app.services.dm_sales_signal_service import forget_dm_derived_output

    forget_dm_derived_output(db, org_id)


def claim_unrecorded_threads(db: Session, org_id: uuid.UUID, ig_user_id: str, *, same_account: bool = False) -> int:
    """On connect: threads stored before the account was recorded on them (migration 153 left
    them NULL because the org was disconnected then) belong to this account only when this org
    disconnected this same account earlier, or it is re-authorising the account it was already
    connected to (threads stored by older code during a deploy). A different account never takes them, so their
    DMs are not analysed again. Then, if what was mined came from another account, it is
    purged. Runs in the caller's transaction; returns rows claimed."""
    from app.models.instagram_conversation import InstagramConversation
    from app.services.dm_sales_signal_service import purge_if_account_changed

    claimed = 0
    unrecorded = db.query(InstagramConversation).filter(
        InstagramConversation.org_id == org_id, InstagramConversation.ig_account_id.is_(None)
    )
    if org_id in _disconnected_org_ids(db, ig_user_id):
        claimed = unrecorded.update({"ig_account_id": ig_user_id}, synchronize_session=False)
    elif same_account:
        # Only threads stored while this connection was already live (older code during a
        # deploy): created after the connection was made and after the org's last disconnect.
        # Anything older may be an earlier account's history and stays unclaimed.
        cutoff = _same_connection_since(db, org_id)
        if cutoff is not None:
            claimed = unrecorded.filter(InstagramConversation.created_at > cutoff).update(
                {"ig_account_id": ig_user_id}, synchronize_session=False
            )
    # Anything mined from another account's threads goes, so it never reaches a prompt again.
    purge_if_account_changed(db, org_id, ig_user_id)
    return claimed


def _same_connection_since(db: Session, org_id: uuid.UUID):
    """When the org's current Instagram connection began: the later of the token's creation
    and the org's last recorded Instagram disconnect. None without a token."""
    token_created = (
        db.query(OAuthToken.created_at)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .scalar()
    )
    if token_created is None:
        return None
    last_disconnect = last_disconnect_at(db, org_id)
    return max(token_created, last_disconnect) if last_disconnect else token_created


def last_disconnect_at(db: Session, org_id: uuid.UUID):
    """When the org last disconnected Instagram DMs (record_disconnect), or None."""
    from sqlalchemy import text

    return db.execute(
        text(
            "SELECT max(created_at) FROM audit_logs WHERE org_id = :org "
            "AND event_type = CAST('oauth_disconnected' AS auditeventtype) AND resource_type = :rt"
        ),
        {"org": org_id, "rt": _DISCONNECT_RESOURCE},
    ).scalar()


def _disconnected_org_ids(db: Session, ig_user_id: str) -> set:
    from sqlalchemy import text

    rows = db.execute(
        text(
            "SELECT DISTINCT org_id FROM audit_logs WHERE event_type = CAST('oauth_disconnected' AS auditeventtype) "
            "AND resource_type = :rt AND resource_id = :rid"
        ),
        {"rt": _DISCONNECT_RESOURCE, "rid": account_ref(ig_user_id)},
    ).all()
    return {r[0] for r in rows}


def disconnect_account(db: Session, ig_user_id: str) -> int:
    """The account removed the app: drop its connection. Returns the number of orgs disconnected."""
    tokens = _tokens_for_account(db, ig_user_id)
    for token in tokens:
        record_disconnect(db, token.org_id, ig_user_id)
        db.delete(token)
    db.commit()
    return len(tokens)


def delete_account_data(db: Session, ig_user_id: str) -> int:
    """Delete everything Sweep stored from this Instagram account: messages, threads, queued
    webhook deliveries, organic posts and insights read through this connection, and the
    connection itself. Client records the coach created stay
    (they are the coach's own CRM data). Returns the number of orgs affected.

    Orgs the account was disconnected from earlier (deauthorize callback or the coach's
    Disconnect) are found through the audit log. Their organic cache is not purged here:
    it is the coach's own account history, kept by a separate connection."""
    from app.models.inbound_webhook_event import InboundWebhookEvent
    from app.models.instagram_conversation import InstagramConversation
    from app.models.instagram_dm_event import InstagramDmEvent

    tokens = _tokens_for_account(db, ig_user_id)
    org_ids = {t.org_id for t in tokens} | _disconnected_org_ids(db, ig_user_id)
    from app.services.instagram_organic_source import has_insights_grant
    from app.services.instagram_sync_service import purge_instagram_cache

    for org_id in {t.org_id for t in tokens if has_insights_grant(t.scope)}:
        # Organic posts and insights came from this account through the same connection.
        purge_instagram_cache(db, org_id)
    from app.services.dm_sales_signal_service import connected_account
    from app.services.dm_copilot_playbook import forget_built_playbook
    from app.services.dm_sales_signal_service import purge_org as purge_dm_signals

    for org_id in org_ids:
        current = connected_account(db, org_id)
        if (current and current != str(ig_user_id)) or _has_other_account_threads(db, org_id, str(ig_user_id)):
            # The org has since used another account (connected now or not): remove only what
            # came in on this one (or before accounts were recorded), never the other inbox.
            _delete_old_account_threads(db, org_id, str(ig_user_id))
            # Output written from DMs goes too: if it came from this account it must, and any
            # from the other account was already dropped when that one was switched away from.
            from app.services.dm_sales_signal_service import forget_dm_derived_output

            forget_dm_derived_output(db, org_id)
            forget_built_playbook(db, org_id)
            continue
        # Lock the threads first, the order a mining store takes locks in (thread, then its
        # signals and themes), so the two wait for each other instead of deadlocking.
        db.query(InstagramConversation.id).filter(InstagramConversation.org_id == org_id).order_by(
            InstagramConversation.id
        ).with_for_update().all()
        # Questions, objections and stall points mined from these DMs go with them.
        purge_dm_signals(db, org_id)
        db.query(InstagramDmEvent).filter(InstagramDmEvent.org_id == org_id).delete(synchronize_session=False)
        db.query(InstagramConversation).filter(InstagramConversation.org_id == org_id).delete(synchronize_session=False)
        # Again after the threads are gone: a mining store that held a thread's row lock has
        # committed by now, and any theme row it added is visible to this delete.
        purge_dm_signals(db, org_id)
        forget_built_playbook(db, org_id)
        db.query(InboundWebhookEvent).filter(
            InboundWebhookEvent.org_id == org_id, InboundWebhookEvent.provider == PROVIDER
        ).delete(synchronize_session=False)
    for token in tokens:
        db.delete(token)
    db.commit()
    return len(org_ids)


def _has_other_account_threads(db: Session, org_id: uuid.UUID, ig_user_id: str) -> bool:
    from app.models.instagram_conversation import InstagramConversation

    return (
        db.query(InstagramConversation.id)
        .filter(
            InstagramConversation.org_id == org_id,
            InstagramConversation.ig_account_id.isnot(None),
            InstagramConversation.ig_account_id != ig_user_id,
        )
        .first()
        is not None
    )


def _delete_old_account_threads(db: Session, org_id: uuid.UUID, ig_user_id: str) -> None:
    """Meta deletion for an account the org has since switched away from: its threads, their
    messages and signals (quotes taken back from the themes), and its queued deliveries."""
    from sqlalchemy import Text, cast, or_

    from app.models.inbound_webhook_event import InboundWebhookEvent
    from app.models.instagram_conversation import InstagramConversation
    from app.models.instagram_dm_event import InstagramDmEvent
    from app.services.dm_sales_signal_service import forget_thread

    old = (
        db.query(InstagramConversation)
        .filter(
            InstagramConversation.org_id == org_id,
            or_(InstagramConversation.ig_account_id == ig_user_id, InstagramConversation.ig_account_id.is_(None)),
        )
        .order_by(InstagramConversation.id)
        .with_for_update()
        .all()
    )
    for conv in old:
        forget_thread(db, conv)
    ids = [c.id for c in old]
    if ids:
        db.query(InstagramDmEvent).filter(
            InstagramDmEvent.org_id == org_id, InstagramDmEvent.conversation_id.in_(ids)
        ).delete(synchronize_session=False)
        db.query(InstagramConversation).filter(InstagramConversation.id.in_(ids)).delete(synchronize_session=False)
    db.query(InboundWebhookEvent).filter(
        InboundWebhookEvent.org_id == org_id,
        InboundWebhookEvent.provider == PROVIDER,
        cast(InboundWebhookEvent.payload, Text).contains(ig_user_id),
    ).delete(synchronize_session=False)


def _confirmation_code(ig_user_id: str, issued_at: int) -> str:
    """Opaque, verifiable code: no table needed to answer the status URL."""
    raw = f"{issued_at}"
    sig = hmac.new(settings.SECRET_KEY.encode(), f"igdel:{ig_user_id}:{raw}".encode(), hashlib.sha256).hexdigest()[:16]
    return f"{raw}-{sig}-{hashlib.sha256(ig_user_id.encode()).hexdigest()[:8]}"


@router.post("/instagram-dm/deauthorize")
async def instagram_deauthorize(request: Request):
    payload = await _signed_payload(request)
    n = await run_in_threadpool(_with_db, disconnect_account, str(payload["user_id"]))
    logger.info("instagram_dm deauthorize: %d connection(s) removed", n)
    return {"ok": True}


@router.post("/instagram-dm/data-deletion")
async def instagram_data_deletion(request: Request):
    import time

    payload = await _signed_payload(request)
    ig_user_id = str(payload["user_id"])
    n = await run_in_threadpool(_with_db, delete_account_data, ig_user_id)
    logger.info("instagram_dm data deletion: data removed for %d org(s)", n)
    code = _confirmation_code(ig_user_id, int(payload.get("issued_at") or time.time()))
    base = (getattr(settings, "BACKEND_PUBLIC_URL", None) or "").rstrip("/")
    return {"url": f"{base}{_DELETION_STATUS_PATH}?code={code}", "confirmation_code": code}


@router.get("/instagram-dm/data-deletion/status")
def instagram_data_deletion_status(code: str = Query(..., max_length=64)):
    """Meta shows this URL to the person who asked for deletion. Deletion runs before the callback
    answers, so a well-formed code means it is done."""
    parts = code.split("-")
    if len(parts) != 3 or not parts[0].isdigit():
        raise HTTPException(status_code=404, detail="Unknown confirmation code")
    return {
        "confirmation_code": code,
        "status": "completed",
        "detail": "Sweep has deleted the Instagram messages, conversations and connection it stored for this account.",
    }


def _with_db(fn, *args):
    db = SessionLocal()
    try:
        return fn(db, *args)
    finally:
        db.close()

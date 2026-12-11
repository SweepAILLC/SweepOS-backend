"""Meta webhook for Instagram DMs (object=instagram, field=messages).

Set this one URL in the Meta dashboard (App → Webhooks → Instagram):
  Callback URL: {BACKEND_PUBLIC_URL}/webhooks/instagram-dm   (fields: messages, messaging_referral)
  Verify token: META_WEBHOOK_VERIFY_TOKEN (whatever you set in backend/.env)

One app-level callback, not per-org (unlike Fathom's per-org URL) — the org is
resolved per event from the IG-scoped business account id in entry['id'].
"""
from __future__ import annotations

import json
import logging
import uuid
from typing import Optional

from fastapi import APIRouter, HTTPException, Query, Request, Response, status
from fastapi.concurrency import run_in_threadpool
from sqlalchemy.orm import Session

from app.core.config import settings
from app.db.session import SessionLocal
from app.models.oauth_token import OAuthProvider, OAuthToken
from app.services import meta_graph_client as meta
from app.services.instagram_dm_ingest import ingest_messaging_event

logger = logging.getLogger(__name__)
router = APIRouter()

_MAX_WEBHOOK_BODY_BYTES = 2 * 1024 * 1024


@router.get("/instagram-dm")
def verify_instagram_dm_webhook(
    hub_mode: Optional[str] = Query(None, alias="hub.mode"),
    hub_verify_token: Optional[str] = Query(None, alias="hub.verify_token"),
    hub_challenge: Optional[str] = Query(None, alias="hub.challenge"),
):
    """Meta's one-time GET handshake when you click "Verify and save" in the dashboard."""
    expected = (getattr(settings, "META_WEBHOOK_VERIFY_TOKEN", None) or "").strip()
    if hub_mode == "subscribe" and expected and hub_verify_token == expected and hub_challenge:
        return Response(content=hub_challenge, media_type="text/plain")
    raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Webhook verification failed")


def _resolve_org_id(db: Session, ig_business_id: str) -> Optional[uuid.UUID]:
    """The org that connected this Instagram account. Ambiguous or unknown: None (dropped)."""
    org_ids = {
        t.org_id
        for t in db.query(OAuthToken.org_id)
        .filter(
            OAuthToken.provider == OAuthProvider.INSTAGRAM_DM,
            OAuthToken.account_id == ig_business_id,
        )
        .limit(2)
        .all()
    }
    if len(org_ids) != 1:
        if org_ids:
            logger.error("instagram_dm webhook: account connected to several orgs, event dropped")
        return None
    return next(iter(org_ids))


@router.post("/instagram-dm")
async def receive_instagram_dm_webhook(request: Request):
    raw_body = await request.body()
    if len(raw_body) > _MAX_WEBHOOK_BODY_BYTES:
        raise HTTPException(status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, detail="Payload too large")

    signature = request.headers.get("x-hub-signature-256")
    if not meta.verify_webhook_signature(raw_body, signature):
        logger.warning("instagram_dm webhook signature mismatch")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid webhook signature")

    try:
        body = json.loads(raw_body)
    except Exception:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid JSON")

    if body.get("object") != "instagram":
        # Not ours (Meta uses this same app-level callback shape for other products).
        return {"ok": True, "skipped": True}

    entries = body.get("entry")
    if not isinstance(entries, list):
        return {"ok": True, "skipped": True, "reason": "no_entries"}

    # DB work runs in the thread pool so a slow database never blocks the event loop.
    processed, skipped_unresolved_org = await run_in_threadpool(_ingest_entries, entries)
    if skipped_unresolved_org:
        logger.warning(
            "instagram_dm webhook: %d entries had no matching connected org", skipped_unresolved_org
        )
    return {"ok": True, "processed": processed, "unresolved_org": skipped_unresolved_org}


def _ingest_entries(entries: list) -> tuple[int, int]:
    db = SessionLocal()
    processed = 0
    skipped_unresolved_org = 0
    try:
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            ig_business_id = entry.get("id")
            messaging = entry.get("messaging")
            if not ig_business_id or not isinstance(messaging, list):
                continue
            org_id = _resolve_org_id(db, str(ig_business_id))
            if org_id is None:
                skipped_unresolved_org += 1
                continue
            for messaging_event in messaging:
                if not isinstance(messaging_event, dict):
                    continue
                # One savepoint per item: a bad item never undoes the rest of the delivery.
                try:
                    with db.begin_nested():
                        result = ingest_messaging_event(db, org_id, str(ig_business_id), messaging_event)
                    if result is not None:
                        processed += 1
                except Exception:
                    logger.exception("instagram_dm webhook: ingest failed org=%s", org_id)
        db.commit()
    except Exception:
        # 500 makes Meta retry the delivery; ingest is idempotent, so a retry is safe.
        logger.exception("instagram_dm webhook: unhandled failure")
        db.rollback()
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Ingest failed")
    finally:
        db.close()
    return processed, skipped_unresolved_org

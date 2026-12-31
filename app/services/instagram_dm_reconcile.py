"""Refresh an org's Instagram DMs from Meta's Conversations API.

Webhooks deliver messages within seconds, but a delivery can be lost (an outage on either
side, a webhook that failed before it was stored). This pulls the account's most recently
active threads and stores any message we do not have, through the same ingest path the
webhook uses. Meta's message ids are the webhook's mids, so a message already stored is a
no-op (ON CONFLICT on raw_ig_message_id).

Cost per run: one Conversations list call plus one call per thread that changed since we
last saw it, capped at MAX_THREADS. Calls go through the per-connection rate guard
(app.services.meta_rate_guard: Conversations calls are paced, a throttle pauses the
connection). Runs: the worker every INSTAGRAM_DM_RECONCILE_INTERVAL_SEC for every connected
org, and the inbox's Refresh (and opening the inbox), at most once per
MANUAL_MIN_INTERVAL_SEC per org. Message text is never logged.
"""
from __future__ import annotations

import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy.orm import Session

from app.models.instagram_conversation import InstagramConversation
from app.models.oauth_token import OAuthProvider, OAuthToken

logger = logging.getLogger(__name__)

MAX_THREADS = 10
MESSAGES_PER_THREAD = 25
MANUAL_MIN_INTERVAL_SEC = 120
# Threads per run whose history (messages from before the webhook saw them) is read once.
HISTORY_PER_RUN = 5
# The worker job stops starting orgs after this long (its RQ timeout is 900 s).
ALL_ORGS_BUDGET_SEC = 600
# shares (posts and reels), story (replies and mentions), generic_template (link cards) and
# is_unsupported (kinds Meta won't hand out) are separate fields: without them those messages
# arrive empty.
_MESSAGE_FIELDS = (
    "id,created_time,from,to,message,is_unsupported,shares,story,"
    "attachments{image_data,video_data,file_url,mime_type,generic_template}"
)


class ReconcileError(Exception):
    def __init__(self, message: str, *, status_code: int = 502):
        super().__init__(message)
        self.status_code = status_code


def _parse_time(value: Any) -> Optional[datetime]:
    if not isinstance(value, str) or not value:
        return None
    try:
        # Meta sends 2026-12-14T06:25:59+0000.
        return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S%z")
    except ValueError:
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None


def _aware(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _graph_attachments(raw: Any) -> List[Dict[str, Any]]:
    """Conversations API attachments in the webhook's shape ({type, payload: {url}})."""
    out: List[Dict[str, Any]] = []
    for a in ((raw or {}).get("data") or []) if isinstance(raw, dict) else []:
        if not isinstance(a, dict):
            continue
        image = (a.get("image_data") or {}).get("url")
        video = (a.get("video_data") or {}).get("url")
        mime = str(a.get("mime_type") or "")
        if image:
            out.append({"type": "image", "payload": {"url": image}})
        elif video:
            out.append({"type": "video", "payload": {"url": video}})
        elif a.get("file_url"):
            kind = "audio" if mime.startswith("audio") else "video" if mime.startswith("video") else "file"
            out.append({"type": kind, "payload": {"url": a["file_url"]}})
        elif isinstance(a.get("generic_template"), dict):
            out.append({"type": "template", "payload": a["generic_template"]})
        else:
            out.append({"type": "file", "payload": {}})
    return out


def to_messaging_event(msg: Dict[str, Any], business_id: str, lead_id: str) -> Optional[Dict[str, Any]]:
    """One Conversations API message as the webhook's messaging item, or None if unusable."""
    mid = msg.get("id")
    sent = _parse_time(msg.get("created_time"))
    if not mid or sent is None:
        return None
    sender = str((msg.get("from") or {}).get("id") or "")
    outbound = sender == business_id
    message: Dict[str, Any] = {"mid": mid}
    if isinstance(msg.get("message"), str) and msg["message"]:
        message["text"] = msg["message"]
    attachments = _graph_attachments(msg.get("attachments"))
    for share in ((msg.get("shares") or {}).get("data") or []) if isinstance(msg.get("shares"), dict) else []:
        # A shared post or reel: an instagram.com page link, kept as a link.
        if isinstance(share, dict) and isinstance(share.get("link"), str):
            attachments.append({"type": "share", "payload": {"url": share["link"]}})
    story = msg.get("story") if isinstance(msg.get("story"), dict) else {}
    reply_to = story.get("reply_to") if isinstance(story.get("reply_to"), dict) else None
    mention = story.get("mention") if isinstance(story.get("mention"), dict) else None
    if reply_to:
        message["reply_to"] = {"story": {"url": reply_to.get("link"), "id": reply_to.get("id")}}
    if mention:
        attachments.append({"type": "story_mention", "payload": {"url": mention.get("link")}})
    if attachments:
        message["attachments"] = attachments
    if msg.get("is_unsupported"):
        message["is_unsupported"] = True
    if outbound:
        message["is_echo"] = True
    return {
        "sender": {"id": business_id if outbound else lead_id},
        "recipient": {"id": lead_id if outbound else business_id},
        "timestamp": int(sent.timestamp() * 1000),
        "message": message,
    }


def _owner_and_get(db: Session, org_id: uuid.UUID):
    """(owner id for /conversations, business account id, GET function, token)."""
    from app.services import instagram_dm_send as send

    try:
        login_type, token, scope, account_id = send._connection(db, org_id)
    except send.SendError as e:
        raise ReconcileError(str(e), status_code=e.status_code) from e
    if login_type == "instagram_login":
        from app.services import instagram_login_client as ig_login

        return account_id, account_id, lambda path, params: ig_login._get(path, params), token
    from app.services import meta_graph_client as meta

    page_id = scope.get("page_id")
    if not page_id:
        raise ReconcileError("Instagram DMs are connected without a Page.", status_code=409)
    return page_id, account_id, lambda path, params: meta._get(path, params), token


def _throttled(e: Exception) -> bool:
    return getattr(e, "status_code", None) == 429 or "rate limit" in str(e).lower()


def _refused(e: Exception) -> bool:
    """Meta will not show this one thread (deleted account, no consent), so asking again is no
    use. A dead token (102, 190) or a passing Meta fault (1, 2) says nothing about the thread."""
    raw = getattr(e, "raw", None)
    err = raw.get("error") if isinstance(raw, dict) else None
    code = err.get("code") if isinstance(err, dict) else None
    if code in (1, 2, 102, 190):
        return False
    # The Facebook client gives no HTTP status, only Meta's error code.
    status = getattr(e, "status_code", None)
    return 400 <= status < 500 if status else code is not None


def _why(e: Exception) -> str:
    if _throttled(e):
        return "Instagram is limiting requests for this account right now; try again in a few minutes."
    return "Could not reach Instagram to refresh conversations."


def reconcile_org(db: Session, org_id: uuid.UUID, *, max_threads: int = MAX_THREADS) -> Dict[str, int]:
    """Store messages Meta has that we do not, for the most recently active threads. Commits.

    `unread` counts threads (at least) that Meta would not give us this time, so a caller can
    tell a quiet account from an incomplete read.
    """
    owner, business_id, get, token = _owner_and_get(db, org_id)
    try:
        listing = get(
            f"{owner}/conversations",
            {"platform": "instagram", "fields": "id,updated_time,participants", "limit": max_threads, "access_token": token},
        )
    except Exception as e:
        status = 429 if _throttled(e) else 502
        raise ReconcileError(_why(e), status_code=status) from e

    checked = fetched = stored = unread = 0
    for conv in (listing.get("data") or [])[:max_threads]:
        people = ((conv or {}).get("participants") or {}).get("data") or []
        lead = next((p for p in people if str(p.get("id")) != business_id), None)
        if not lead or not conv.get("id"):
            continue
        lead_id = str(lead["id"])
        checked += 1
        ours = (
            db.query(InstagramConversation)
            .filter(InstagramConversation.org_id == org_id, InstagramConversation.ig_thread_id == lead_id)
            .first()
        )
        updated = _parse_time(conv.get("updated_time"))
        # A conversation deleted in Sweep has no last message, only the point it was deleted up to.
        seen = (ours.last_message_at or ours.deleted_through) if ours is not None else None
        if updated is not None and seen is not None and updated <= _aware(seen):
            continue  # nothing newer than what the webhook already gave us
        try:
            data = get(
                conv["id"],
                {"fields": f"messages.limit({MESSAGES_PER_THREAD}){{{_MESSAGE_FIELDS}}}", "access_token": token},
            )
        except Exception as e:
            if not _refused(e) or _throttled(e):
                unread += 1
            if _throttled(e):
                logger.info("instagram_dm reconcile throttled org=%s; stopping this run", org_id)
                break
            logger.warning("instagram_dm reconcile: thread fetch failed org=%s", org_id)
            continue
        fetched += 1
        msgs = ((data.get("messages") or {}).get("data")) or []
        stored += _store(db, org_id, business_id, lead_id, msgs)
        row = ours or _thread(db, org_id, lead_id)
        if row is not None:
            username = (lead.get("username") or "").strip()
            if username and not row.participant_username and row.last_message_at is not None:
                row.participant_username = username[:255]
            row.history_checked_at = datetime.now(timezone.utc)
        db.commit()
    history, history_unread = _check_history(db, org_id, owner, business_id, get, token)
    stored += history
    if stored:
        logger.info("instagram_dm reconcile org=%s stored=%d threads_fetched=%d", org_id, stored, fetched)
    return {"checked": checked, "fetched": fetched, "stored": stored, "unread": unread + history_unread}


def _thread(db: Session, org_id: uuid.UUID, lead_id: str) -> Optional[InstagramConversation]:
    return (
        db.query(InstagramConversation)
        .filter(InstagramConversation.org_id == org_id, InstagramConversation.ig_thread_id == lead_id)
        .first()
    )


def _store(db: Session, org_id: uuid.UUID, business_id: str, lead_id: str, msgs: List[Dict[str, Any]]) -> int:
    from app.services.instagram_dm_ingest import ingest_messaging_event

    stored = 0
    for msg in reversed(msgs):  # oldest first, so the thread's first message decides its source
        event = to_messaging_event(msg, business_id, lead_id)
        if event and ingest_messaging_event(db, org_id, business_id, event) is not None:
            stored += 1
    return stored


def _check_history(db: Session, org_id: uuid.UUID, owner: str, business_id: str, get, token: str) -> Tuple[int, int]:
    """Read the recent history of threads first seen through a webhook, once each.
    Returns (messages stored, threads to try again).

    Without it, a thread that started before the account connected looks new on the day the
    lead next writes. Reading it moves first_message_at back to the real start (as far as the
    last MESSAGES_PER_THREAD messages reach).
    """
    rows = (
        db.query(InstagramConversation)
        .filter(
            InstagramConversation.org_id == org_id,
            InstagramConversation.history_checked_at.is_(None),
            InstagramConversation.ig_participant_id.isnot(None),
        )
        .order_by(InstagramConversation.last_message_at.desc().nullslast())
        .limit(HISTORY_PER_RUN)
        .all()
    )
    stored = unread = 0
    for row in rows:
        try:
            data = get(
                f"{owner}/conversations",
                {
                    "platform": "instagram",
                    "user_id": row.ig_participant_id,
                    "fields": f"messages.limit({MESSAGES_PER_THREAD}){{{_MESSAGE_FIELDS}}}",
                    "access_token": token,
                },
            )
        except Exception as e:
            if _throttled(e):
                unread += 1
                break
            if _refused(e):
                row.history_checked_at = datetime.now(timezone.utc)
                db.commit()
            else:
                unread += 1
            continue
        threads = data.get("data") or []
        msgs = ((threads[0].get("messages") or {}).get("data") or []) if threads else []
        stored += _store(db, org_id, business_id, str(row.ig_participant_id), msgs)
        row.history_checked_at = datetime.now(timezone.utc)
        db.commit()
    return stored, unread


def reconcile_all_orgs(db: Session) -> Dict[str, int]:
    org_ids = [
        r.org_id
        for r in db.query(OAuthToken.org_id).filter(OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).distinct().all()
    ]
    started = time.monotonic()
    done = failed = stored = 0
    for org_id in org_ids:
        if time.monotonic() - started > ALL_ORGS_BUDGET_SEC:
            logger.warning("instagram_dm reconcile: time budget reached after %d of %d orgs", done + failed, len(org_ids))
            break
        try:
            stored += reconcile_org(db, org_id)["stored"]
            done += 1
        except Exception:
            db.rollback()
            failed += 1
            logger.warning("instagram_dm reconcile failed org=%s", org_id)
    return {"orgs": len(org_ids), "done": done, "failed": failed, "stored": stored}


def reconcile_all_orgs_job() -> Dict[str, int]:
    from app.db.session import SessionLocal

    db = SessionLocal()
    try:
        return reconcile_all_orgs(db)
    finally:
        db.close()

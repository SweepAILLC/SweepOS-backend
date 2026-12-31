"""Turn one Instagram Messaging webhook `messaging` item into DB rows.

Writes instagram_conversations / instagram_dm_events only. Safe to replay: both inserts are
ON CONFLICT DO NOTHING (thread on org + thread id, message on org + Meta message id), so a
webhook retry or a gap-fill read never double-counts and never rolls back other rows of the
same delivery.
"""
from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.encryption import encrypt_token
from app.models.instagram_conversation import InstagramConversation
from app.models.instagram_dm_event import InstagramDmEvent
from app.services.instagram_dm_pipeline import has_booking_link, mark_pitched

logger = logging.getLogger(__name__)

MAX_TEXT_CHARS = 4000  # Meta caps a DM at 1000 characters; anything longer is not a real DM.
_REFERRAL_KEYS = ("source", "type", "ref", "ad_id")


# Attachment types Meta sends that the inbox shows as their own kind.
ATTACHMENT_TYPES = {
    "image", "video", "audio", "file", "share", "story_mention", "ig_reel", "reel", "ig_post", "fallback", "like_heart",
    "template",
}


def https_link(value: Any) -> Optional[str]:
    return value[:2048] if isinstance(value, str) and value.startswith("https://") else None


def template_item(node: Dict[str, Any]) -> Dict[str, str]:
    """A link card (generic template): its title and first button link. Nothing is fetched from the link."""
    generic = node.get("generic") if isinstance(node.get("generic"), dict) else node
    elements = generic.get("elements") if isinstance(generic.get("elements"), list) else [generic]
    first = elements[0] if elements and isinstance(elements[0], dict) else {}
    item: Dict[str, str] = {"type": "template"}
    title = first.get("title")
    if isinstance(title, str) and title.strip():
        item["title"] = title.strip()[:200]
    for key in ("buttons", "cta"):
        for b in first.get(key) or []:
            link = https_link((b or {}).get("url")) if isinstance(b, dict) else None
            if link:
                item["link"] = link
                return item
    link = https_link((first.get("default_action") or {}).get("url")) if isinstance(first.get("default_action"), dict) else None
    if link:
        item["link"] = link
    return item
MAX_ATTACHMENTS = 10


def _attachments(message: Dict[str, Any]) -> List[Dict[str, str]]:
    """Type, CDN link and title of each attachment (and of the story a lead replied to)."""
    out: List[Dict[str, str]] = []
    raw = message.get("attachments")
    for a in raw if isinstance(raw, list) else []:
        if not isinstance(a, dict):
            continue
        payload = a.get("payload") if isinstance(a.get("payload"), dict) else {}
        kind = str(a.get("type") or "file")[:32]
        if kind == "template":
            out.append(template_item(payload))
            if len(out) >= MAX_ATTACHMENTS:
                break
            continue
        item: Dict[str, str] = {"type": kind if kind in ATTACHMENT_TYPES else "file"}
        url = payload.get("url")
        if isinstance(url, str) and url.startswith("https://"):
            item["url"] = url[:2048]
        title = payload.get("title") or a.get("title")
        if isinstance(title, str) and title.strip():
            item["title"] = title.strip()[:200]
        out.append(item)
        if len(out) >= MAX_ATTACHMENTS:
            break
    story = (message.get("reply_to") or {}).get("story")
    if isinstance(story, dict) and isinstance(story.get("url"), str) and story["url"].startswith("https://"):
        out.append({"type": "story", "url": story["url"][:2048]})
    return out


def _message_type(message: Dict[str, Any]) -> str:
    if message.get("is_unsupported"):
        # A kind Meta won't hand to apps (some reels, polls, stickers...): only Instagram shows it.
        return "unsupported"
    if (message.get("reply_to") or {}).get("story"):
        return "story_reply"
    if message.get("text"):
        return "text"
    kinds = [a["type"] for a in _attachments(message)]
    if kinds:
        return kinds[0] if kinds[0] != "file" or len(kinds) == 1 else "media"
    if message.get("attachments"):
        return "media"
    return "unknown"


def encrypt_attachments(items: List[Dict[str, str]]) -> Optional[str]:
    return encrypt_token(json.dumps(items)) if items else None


# Kinds stored when the history import read a message Meta's Graph API won't describe.
_BLANK_TYPES = ("unknown", "unsupported", "unavailable")


def _upgrade_blank(db: Session, org_id: uuid.UUID, mid: str, message: Dict[str, Any], text_encrypted: Optional[str]) -> None:
    """The history import got here first and stored the message empty (the Graph API returns
    voice notes as unsupported, with no file). The webhook carries the real content: keep it."""
    attachments = _attachments(message)
    if not attachments and not text_encrypted:
        return
    db.query(InstagramDmEvent).filter(
        InstagramDmEvent.org_id == org_id,
        InstagramDmEvent.raw_ig_message_id == mid,
        InstagramDmEvent.message_type.in_(_BLANK_TYPES),
        InstagramDmEvent.attachments_encrypted.is_(None),
        InstagramDmEvent.text_encrypted.is_(None),
    ).update(
        {
            "message_type": _message_type({**message, "is_unsupported": False}),
            "attachments_encrypted": encrypt_attachments(attachments),
            "text_encrypted": text_encrypted,
        },
        synchronize_session=False,
    )


def _clean_referral(raw: Any) -> Optional[Dict[str, Any]]:
    """Keep only the fields that say where a thread came from. No names or photos."""
    if not isinstance(raw, dict):
        return None
    out = {k: str(raw[k])[:255] for k in _REFERRAL_KEYS if raw.get(k) not in (None, "")}
    ctx = raw.get("ads_context_data")
    title = ctx.get("ad_title") if isinstance(ctx, dict) else None
    if title:
        out["ad_title"] = str(title)[:255]
    return out or None


def _source_type(referral: Optional[Dict[str, Any]], message: Optional[Dict[str, Any]]) -> str:
    if referral:
        if referral.get("ad_id") or (referral.get("source") or "").upper() == "ADS":
            return "ad"
        if referral.get("ref"):
            return "link"
    if message and (message.get("reply_to") or {}).get("story"):
        return "story"
    return "dm"


def _ts(messaging_event: Dict[str, Any]) -> datetime:
    ts_ms = messaging_event.get("timestamp")
    try:
        return datetime.fromtimestamp(int(ts_ms) / 1000, tz=timezone.utc)
    except (TypeError, ValueError, OverflowError, OSError):
        return datetime.now(timezone.utc)


def upsert_conversation(
    db: Session,
    org_id: uuid.UUID,
    *,
    participant_id: str,
    sent_at: datetime,
    inbound: bool,
    referral: Optional[Dict[str, Any]],
    source_type: str,
    ig_account_id: Optional[str] = None,
) -> Optional[InstagramConversation]:
    """Create the thread if new (first touch decides its source), else widen its time range.
    None when the message belongs to the part of the thread someone deleted in Sweep.
    `ig_account_id` is the connected account that received it; DM sales signals mine only the
    threads of the account connected now."""
    db.execute(
        pg_insert(InstagramConversation.__table__)
        .values(
            id=uuid.uuid4(),
            org_id=org_id,
            ig_thread_id=participant_id,
            ig_participant_id=participant_id,
            first_message_at=sent_at,
            last_message_at=sent_at,
            last_inbound_at=sent_at if inbound else None,
            source_type=source_type,
            ad_id=(referral or {}).get("ad_id"),
            referral_ref=(referral or {}).get("ref"),
            referral=referral,
            ig_account_id=ig_account_id,
        )
        .on_conflict_do_nothing(index_elements=["org_id", "ig_thread_id"])
    )
    convo = (
        db.query(InstagramConversation)
        .filter(InstagramConversation.org_id == org_id, InstagramConversation.ig_thread_id == participant_id)
        .with_for_update()
        .populate_existing()
        .one()
    )
    if convo.deleted_through is not None and sent_at <= convo.deleted_through:
        return None
    if convo.first_message_at is None or sent_at < convo.first_message_at:
        convo.first_message_at = sent_at
    if convo.last_message_at is None or sent_at > convo.last_message_at:
        convo.last_message_at = sent_at
    if inbound and (convo.last_inbound_at is None or sent_at > convo.last_inbound_at):
        convo.last_inbound_at = sent_at
    if ig_account_id and convo.ig_account_id is None:
        # A thread from before the account was recorded (or a delete tombstone) takes the
        # account its messages arrive on. Instagram ids are per account, so it never changes.
        convo.ig_account_id = ig_account_id
    # A thread first seen as a plain DM keeps a later ad or link referral: Meta sends the
    # referral with (or just before) the first message it caused.
    if referral and not convo.referral:
        convo.referral = referral
        convo.ad_id = referral.get("ad_id")
        convo.referral_ref = referral.get("ref")
        convo.source_type = source_type
    db.flush()
    return convo


def _wipe_deleted(
    db: Session,
    org_id: uuid.UUID,
    mid: str,
    *,
    participant_id: str,
    outbound: bool,
    sent_at: datetime,
    ig_account_id: Optional[str] = None,
) -> None:
    updated = db.query(InstagramDmEvent).filter(
        InstagramDmEvent.org_id == org_id, InstagramDmEvent.raw_ig_message_id == mid[:255]
    ).update(
        # The lead deleted it: drop the text, attachment links and any transcript.
        {"text_encrypted": None, "attachments_encrypted": None, "transcript_encrypted": None, "message_type": "deleted"},
        synchronize_session=False,
    )
    if updated:
        _forget_signals_for_message(db, org_id, mid)  # quotes mined from it go too
        return
    # Meta does not guarantee order: the delete can arrive before the message. Leave a
    # tombstone under the same message id so the late original is dropped on arrival.
    # A thread created here has no times yet, so the inbox hides it until a real message lands.
    db.execute(
        pg_insert(InstagramConversation.__table__)
        .values(
            id=uuid.uuid4(),
            org_id=org_id,
            ig_thread_id=participant_id,
            ig_participant_id=participant_id,
            ig_account_id=ig_account_id,
        )
        .on_conflict_do_nothing(index_elements=["org_id", "ig_thread_id"])
    )
    convo_id, deleted_through, last_message_at = db.execute(
        select(
            InstagramConversation.id, InstagramConversation.deleted_through, InstagramConversation.last_message_at
        ).where(
            InstagramConversation.org_id == org_id, InstagramConversation.ig_thread_id == participant_id
        )
    ).one()
    if deleted_through is not None and (last_message_at is None or sent_at <= deleted_through):
        return  # already gone with the conversation, and it cannot come back
    db.execute(
        pg_insert(InstagramDmEvent.__table__)
        .values(
            id=uuid.uuid4(),
            org_id=org_id,
            conversation_id=convo_id,
            direction="outbound" if outbound else "inbound",
            sent_by="business" if outbound else "lead",
            sent_at=sent_at,
            message_type="deleted",
            text_encrypted=None,
            raw_ig_message_id=mid[:255],
        )
        .on_conflict_do_nothing(index_elements=["org_id", "raw_ig_message_id"])
    )


def _apply_edit(db: Session, org_id: uuid.UUID, mid: str, text: Any) -> None:
    """A sender edited a message: keep only the latest text (an edit of a message we never saw is ignored)."""
    enc = encrypt_token(text[:MAX_TEXT_CHARS]) if isinstance(text, str) and text else None
    db.query(InstagramDmEvent).filter(
        InstagramDmEvent.org_id == org_id,
        InstagramDmEvent.raw_ig_message_id == mid[:255],
        InstagramDmEvent.message_type != "deleted",
    ).update({"text_encrypted": enc}, synchronize_session=False)
    _forget_signals_for_message(db, org_id, mid)  # re-mined from the edited text


def _forget_signals_for_message(db: Session, org_id: uuid.UUID, mid: str) -> None:
    """A message changed after it may have been mined: drop the thread's DM signals and their
    theme quotes. The thread has no signal row then, so the next pass mines what is left."""
    from app.services.dm_sales_signal_service import forget_thread

    conv = (
        db.query(InstagramConversation)
        .join(InstagramDmEvent, InstagramDmEvent.conversation_id == InstagramConversation.id)
        .filter(
            InstagramDmEvent.org_id == org_id,
            InstagramDmEvent.raw_ig_message_id == mid[:255],
            InstagramConversation.org_id == org_id,
        )
        .first()
    )
    if conv is not None:
        # Same row lock store() takes: a mining store either finishes first (and is forgotten
        # here) or runs after and sees the changed message in its fingerprint check.
        db.query(InstagramConversation.id).filter(
            InstagramConversation.id == conv.id, InstagramConversation.org_id == org_id
        ).with_for_update().first()
        forget_thread(db, conv)


def ingest_messaging_event(
    db: Session,
    org_id: uuid.UUID,
    ig_business_id: str,
    messaging_event: Dict[str, Any],
) -> Optional[InstagramDmEvent]:
    """`messaging_event` is one item of body['entry'][i]['messaging'].

    Returns the new event row, or None for a duplicate or for an item that is not a message
    (a standalone referral still records the thread's source).
    """
    sender_id = str((messaging_event.get("sender") or {}).get("id") or "")
    recipient_id = str((messaging_event.get("recipient") or {}).get("id") or "")
    if not sender_id or not recipient_id:
        return None
    outbound = sender_id == ig_business_id
    participant_id = recipient_id if outbound else sender_id
    if participant_id == ig_business_id:
        return None
    sent_at = _ts(messaging_event)

    edit = messaging_event.get("message_edit")
    if isinstance(edit, dict) and edit.get("mid"):
        _apply_edit(db, org_id, str(edit["mid"]), edit.get("text"))
        return None

    message = messaging_event.get("message")
    message = message if isinstance(message, dict) else None
    referral = _clean_referral((message or {}).get("referral") or messaging_event.get("referral"))

    if message is None:
        if referral and not outbound:
            upsert_conversation(
                db, org_id, participant_id=participant_id, sent_at=sent_at, inbound=False,
                referral=referral, source_type=_source_type(referral, None), ig_account_id=ig_business_id,
            )
        return None  # read receipts, reactions, postbacks: not a message
    mid = message.get("mid")
    if mid and message.get("is_deleted"):
        # The lead deleted it on Instagram: drop our copy of the text too.
        _wipe_deleted(
            db, org_id, str(mid), participant_id=participant_id, outbound=outbound, sent_at=sent_at,
            ig_account_id=ig_business_id,
        )
        return None
    if not mid:
        return None

    convo = upsert_conversation(
        db, org_id, participant_id=participant_id, sent_at=sent_at, inbound=not outbound,
        referral=referral, source_type=_source_type(referral, message), ig_account_id=ig_business_id,
    )
    if convo is None:
        return None
    text = message.get("text")
    text_encrypted = encrypt_token(text[:MAX_TEXT_CHARS]) if isinstance(text, str) and text else None

    event_id = uuid.uuid4()
    result = db.execute(
        pg_insert(InstagramDmEvent.__table__)
        .values(
            id=event_id,
            org_id=org_id,
            conversation_id=convo.id,
            direction="outbound" if outbound else "inbound",
            sent_by="business" if outbound else "lead",
            sent_at=sent_at,
            message_type=_message_type(message),
            text_encrypted=text_encrypted,
            attachments_encrypted=encrypt_attachments(_attachments(message)),
            raw_ig_message_id=str(mid)[:255],
        )
        .on_conflict_do_nothing(index_elements=["org_id", "raw_ig_message_id"])
        .returning(InstagramDmEvent.__table__.c.id)
    )
    if result.first() is None:
        _upgrade_blank(db, org_id, str(mid)[:255], message, text_encrypted)
        logger.info("instagram_dm ingest: duplicate message org=%s", org_id)
        return None
    if outbound and isinstance(text, str) and has_booking_link(text):
        mark_pitched(convo, sent_at)
        db.flush()
    return db.get(InstagramDmEvent, event_id)

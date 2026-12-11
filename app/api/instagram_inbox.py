"""Instagram Conversations inbox: read-only view of DMs ingested through the Sweep Meta app.

The inbox does not send. Replying and automation are the SWEEP Setter (white-labeled
CloseLoop) product; the stats endpoint gives the frontend what it needs to show what an
org is missing without it (unanswered threads, closing reply windows, reply speed).

Every query is scoped to the caller's selected org. Message text is decrypted here and
never logged.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import and_, func, select
from sqlalchemy.orm import Session

from app.api.deps import get_current_user, get_db
from app.core.encryption import decrypt_token
from app.models.instagram_conversation import InstagramConversation
from app.models.instagram_dm_event import InstagramDmEvent
from app.models.user import User

logger = logging.getLogger(__name__)
router = APIRouter()

# Meta lets a business answer automatically only within 24 hours of the lead's last message.
REPLY_WINDOW = timedelta(hours=24)
# A window with less than this left counts as "closing" in the inbox.
CLOSING_SOON = timedelta(hours=4)
PREVIEW_CHARS = 140
FILTERS = {"all", "awaiting_reply", "ads"}


def _org_id(user: User) -> uuid.UUID:
    raw = getattr(user, "selected_org_id", None) or user.org_id
    return raw if isinstance(raw, uuid.UUID) else uuid.UUID(str(raw))


def _aware(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _plain_text(enc: Optional[str]) -> Optional[str]:
    if not enc:
        return None
    try:
        return decrypt_token(enc)
    except Exception:
        # Key rotated or row corrupt: show the message as unreadable rather than failing the page.
        logger.warning("instagram inbox: could not decrypt a message")
        return None


class ThreadSummary(BaseModel):
    id: str
    participant_username: Optional[str] = None
    source_type: Optional[str] = None
    ad_id: Optional[str] = None
    referral_ref: Optional[str] = None
    last_message_at: Optional[datetime] = None
    last_inbound_at: Optional[datetime] = None
    last_direction: Optional[str] = None
    last_message_preview: Optional[str] = None
    message_count: int = 0
    awaiting_reply: bool = False
    window_open: bool = False
    window_closes_at: Optional[datetime] = None


class ThreadListResponse(BaseModel):
    items: List[ThreadSummary]
    total: int
    limit: int
    offset: int


class Message(BaseModel):
    id: str
    direction: str
    sent_by: Optional[str] = None
    sent_at: datetime
    message_type: Optional[str] = None
    text: Optional[str] = None


class ThreadDetailResponse(BaseModel):
    thread: ThreadSummary
    messages: List[Message]


class InboxStatsResponse(BaseModel):
    days: int
    threads: int
    inbound_messages: int
    awaiting_reply: int
    window_closing_soon: int
    missed_windows: int
    ad_threads: int
    ad_threads_awaiting_reply: int
    median_first_reply_minutes: Optional[float] = None


def _preview(event: Optional[InstagramDmEvent]) -> Optional[str]:
    if event is None:
        return None
    text = _plain_text(event.text_encrypted)
    return text[:PREVIEW_CHARS] if text else None


def _summary(conv: InstagramConversation, last_event: Optional[InstagramDmEvent], count: int, now: datetime) -> ThreadSummary:
    last_inbound = _aware(conv.last_inbound_at)
    closes = last_inbound + REPLY_WINDOW if last_inbound else None
    direction = last_event.direction if last_event else None
    return ThreadSummary(
        id=str(conv.id),
        participant_username=conv.participant_username,
        source_type=conv.source_type,
        ad_id=conv.ad_id,
        referral_ref=conv.referral_ref,
        last_message_at=_aware(conv.last_message_at),
        last_inbound_at=last_inbound,
        last_direction=direction,
        last_message_preview=_preview(last_event),
        message_count=count,
        awaiting_reply=direction == "inbound",
        window_open=bool(closes and closes > now),
        window_closes_at=closes,
    )


def _last_events_subquery(org_id: uuid.UUID):
    """Newest event per conversation plus the event count, in one pass (no N+1)."""
    ranked = (
        select(
            InstagramDmEvent.id.label("event_id"),
            InstagramDmEvent.conversation_id.label("conversation_id"),
            func.row_number()
            .over(partition_by=InstagramDmEvent.conversation_id, order_by=InstagramDmEvent.sent_at.desc())
            .label("rn"),
            func.count().over(partition_by=InstagramDmEvent.conversation_id).label("n"),
        )
        .where(InstagramDmEvent.org_id == org_id)
        .subquery()
    )
    return select(ranked.c.conversation_id, ranked.c.event_id, ranked.c.n).where(ranked.c.rn == 1).subquery()


@router.get("/threads", response_model=ThreadListResponse)
def list_threads(
    filter: str = Query("all"),
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    if filter not in FILTERS:
        raise HTTPException(status_code=422, detail=f"filter must be one of {sorted(FILTERS)}")
    org_id = _org_id(current_user)
    now = datetime.now(timezone.utc)
    last = _last_events_subquery(org_id)

    query = (
        db.query(InstagramConversation, InstagramDmEvent, last.c.n)
        .outerjoin(last, last.c.conversation_id == InstagramConversation.id)
        .outerjoin(InstagramDmEvent, InstagramDmEvent.id == last.c.event_id)
        .filter(InstagramConversation.org_id == org_id)
        # A thread holding only a tombstone (a delete that beat its message) has no times yet.
        .filter(InstagramConversation.last_message_at.isnot(None))
    )
    if filter == "awaiting_reply":
        query = query.filter(InstagramDmEvent.direction == "inbound")
    elif filter == "ads":
        query = query.filter(InstagramConversation.source_type == "ad")

    total = query.count()
    rows = (
        query.order_by(InstagramConversation.last_message_at.desc().nullslast(), InstagramConversation.id)
        .offset(offset)
        .limit(limit)
        .all()
    )
    items = [_summary(conv, ev, int(n or 0), now) for conv, ev, n in rows]
    return ThreadListResponse(items=items, total=total, limit=limit, offset=offset)


@router.get("/threads/{thread_id}", response_model=ThreadDetailResponse)
def get_thread(
    thread_id: uuid.UUID,
    limit: int = Query(200, ge=1, le=500),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    conv = (
        db.query(InstagramConversation)
        .filter(InstagramConversation.id == thread_id, InstagramConversation.org_id == org_id)
        .first()
    )
    if conv is None:
        raise HTTPException(status_code=404, detail="Conversation not found")
    # Newest `limit` messages, returned oldest first for reading.
    events = (
        db.query(InstagramDmEvent)
        .filter(InstagramDmEvent.conversation_id == conv.id, InstagramDmEvent.org_id == org_id)
        .order_by(InstagramDmEvent.sent_at.desc())
        .limit(limit)
        .all()
    )
    events.reverse()
    count = (
        db.query(func.count(InstagramDmEvent.id))
        .filter(InstagramDmEvent.conversation_id == conv.id, InstagramDmEvent.org_id == org_id)
        .scalar()
        or 0
    )
    now = datetime.now(timezone.utc)
    return ThreadDetailResponse(
        thread=_summary(conv, events[-1] if events else None, int(count), now),
        messages=[
            Message(
                id=str(e.id),
                direction=e.direction,
                sent_by=e.sent_by,
                sent_at=_aware(e.sent_at),
                message_type=e.message_type,
                text=_plain_text(e.text_encrypted),
            )
            for e in events
        ],
    )


@router.get("/stats", response_model=InboxStatsResponse)
def inbox_stats(
    days: int = Query(30, ge=1, le=365),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """What the inbox shows beside the SWEEP Setter call to action. Counts only, no text."""
    org_id = _org_id(current_user)
    now = datetime.now(timezone.utc)
    since = now - timedelta(days=days)
    last = _last_events_subquery(org_id)

    rows = (
        db.query(InstagramConversation.source_type, InstagramConversation.last_inbound_at, InstagramDmEvent.direction)
        .outerjoin(last, last.c.conversation_id == InstagramConversation.id)
        .outerjoin(InstagramDmEvent, InstagramDmEvent.id == last.c.event_id)
        .filter(InstagramConversation.org_id == org_id, InstagramConversation.last_message_at >= since)
        .all()
    )
    threads = len(rows)
    awaiting = closing = missed = ad_threads = ad_awaiting = 0
    for source_type, last_inbound_at, direction in rows:
        is_ad = source_type == "ad"
        ad_threads += is_ad
        if direction != "inbound":
            continue
        awaiting += 1
        ad_awaiting += is_ad
        closes = _aware(last_inbound_at) + REPLY_WINDOW if last_inbound_at else None
        if closes is None or closes <= now:
            missed += 1
        elif closes - now <= CLOSING_SOON:
            closing += 1

    inbound_messages = (
        db.query(func.count(InstagramDmEvent.id))
        .filter(
            InstagramDmEvent.org_id == org_id,
            InstagramDmEvent.direction == "inbound",
            InstagramDmEvent.sent_at >= since,
        )
        .scalar()
        or 0
    )

    # Speed to first reply: per thread, the first business message after the lead's first message.
    first_in = (
        select(InstagramDmEvent.conversation_id.label("cid"), func.min(InstagramDmEvent.sent_at).label("t_in"))
        .where(
            InstagramDmEvent.org_id == org_id,
            InstagramDmEvent.direction == "inbound",
            InstagramDmEvent.sent_at >= since,
        )
        .group_by(InstagramDmEvent.conversation_id)
        .subquery()
    )
    first_out = (
        select(first_in.c.cid, first_in.c.t_in, func.min(InstagramDmEvent.sent_at).label("t_out"))
        .select_from(first_in)
        .join(
            InstagramDmEvent,
            and_(
                InstagramDmEvent.conversation_id == first_in.c.cid,
                InstagramDmEvent.org_id == org_id,
                InstagramDmEvent.direction == "outbound",
                InstagramDmEvent.sent_at > first_in.c.t_in,
            ),
        )
        .group_by(first_in.c.cid, first_in.c.t_in)
        .subquery()
    )
    median_seconds = db.execute(
        select(
            func.percentile_cont(0.5).within_group(func.extract("epoch", first_out.c.t_out - first_out.c.t_in))
        )
    ).scalar()

    return InboxStatsResponse(
        days=days,
        threads=threads,
        inbound_messages=int(inbound_messages),
        awaiting_reply=awaiting,
        window_closing_soon=closing,
        missed_windows=missed,
        ad_threads=ad_threads,
        ad_threads_awaiting_reply=ad_awaiting,
        median_first_reply_minutes=round(float(median_seconds) / 60, 1) if median_seconds is not None else None,
    )

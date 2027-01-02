"""Instagram Conversations inbox: DMs ingested through the Sweep Meta app.

A person can reply by hand (instagram_dm_send enforces Meta's reply windows), search
threads, and tag them; stage tags place the lead in a pipeline column
(instagram_dm_pipeline). Automated replies are the SWEEP Setter (white-labeled CloseLoop),
which stops on a thread once a person replies by hand. The stats endpoint shows what an org
is missing without it (unanswered threads, closing reply windows, reply speed).

Every query is scoped to the caller's selected org. Message text is decrypted here and
never logged.
"""
from __future__ import annotations

import logging
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Response
from pydantic import BaseModel
from sqlalchemy import Text, and_, cast, func, or_, select, true
from sqlalchemy.dialects.postgresql import array
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session, aliased

from app.api.deps import get_current_user, get_db
from app.models.client_checkin import ClientCheckIn
from app.core.encryption import decrypt_token
from app.core.rate_limit import check_sliding_window
from app.models.client import Client
from app.models.instagram_conversation import InstagramConversation
from app.models.instagram_dm_event import InstagramDmEvent
from app.models.user import User
from app.services import instagram_dm_pipeline as pipeline
from app.services import instagram_dm_media as media
from app.services import instagram_dm_send
from app.services import instagram_dm_delete as deletion
from app.services import instagram_dm_assignment as assignment
from app.services import instagram_dm_link as linking
from app.services.client_merge_service import lost_to_another_change
from app.services.org_user_context import user_can_manage_org_integrations

logger = logging.getLogger(__name__)
router = APIRouter()

# Meta lets a business answer automatically only within 24 hours of the lead's last message.
REPLY_WINDOW = timedelta(hours=24)
# A window with less than this left counts as "closing" in the inbox.
CLOSING_SOON = timedelta(hours=4)
PREVIEW_CHARS = 140
FILTERS = {"all", "unread", "awaiting_reply", "ads", "not_leads"}
# Message-text search decrypts this many of the org's newest messages (text is encrypted at rest).
TEXT_SEARCH_SCAN = 2000
SENDS_PER_MINUTE = 30
MEDIA_PER_MINUTE = 120
TRANSCRIPTS_PER_MINUTE = 20
TRANSCRIPTS_PER_DAY = 300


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
    last_message_type: Optional[str] = None
    last_message_preview: Optional[str] = None
    message_count: int = 0
    awaiting_reply: bool = False
    window_open: bool = False
    window_closes_at: Optional[datetime] = None
    # What a manual reply can do now: "open" (24h), "human_agent" (up to 7 days), "closed".
    reply_window: str = "closed"
    stage: Optional[str] = None
    client_id: Optional[str] = None
    # Name on the linked pipeline card.
    client_name: Optional[str] = None
    tags: List[str] = []
    # The lead wrote last and nobody has opened the thread since.
    unread: bool = False
    # Off for friends and family: no pipeline card, left out of stats and automatic KPIs.
    is_lead: bool = True
    # Every awareness stage of the DM copilot checklist is met.
    pitch_ready: bool = False
    # The teammate who owns (sets) this thread; None = unassigned.
    assignee_user_id: Optional[str] = None


class ThreadListResponse(BaseModel):
    items: List[ThreadSummary]
    total: int
    limit: int
    offset: int


class Attachment(BaseModel):
    index: int
    type: str
    title: Optional[str] = None
    link: Optional[str] = None
    has_media: bool = False


class Message(BaseModel):
    id: str
    direction: str
    sent_by: Optional[str] = None
    sent_at: datetime
    message_type: Optional[str] = None
    text: Optional[str] = None
    attachments: List[Attachment] = []
    # Voice note transcript, once someone has asked for it.
    transcript: Optional[str] = None


class Attribution(BaseModel):
    # Setter credit on the pipeline card (owner at booking) and the closer of record.
    setter_user_id: Optional[str] = None
    closer_user_id: Optional[str] = None


class ThreadDetailResponse(BaseModel):
    thread: ThreadSummary
    messages: List[Message]
    # Older messages exist before the first one returned: ask again with before=<its id>.
    has_more: bool = False
    attribution: Optional[Attribution] = None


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
    # Lead threads in the window whose newest lead message nobody has opened.
    unread: int = 0


def _preview(event: Optional[InstagramDmEvent]) -> Optional[str]:
    if event is None:
        return None
    text = _plain_text(event.text_encrypted)
    return text[:PREVIEW_CHARS] if text else None


def _is_unread(direction: Optional[str], last_inbound: Optional[datetime], read_at: Optional[datetime]) -> bool:
    """Unread: the lead wrote last and nobody opened the thread after that message."""
    if direction != "inbound" or last_inbound is None:
        return False
    return read_at is None or read_at < last_inbound


def _summary(
    conv: InstagramConversation,
    last_event: Optional[InstagramDmEvent],
    count: int,
    now: datetime,
    card: Optional[Client] = None,
) -> ThreadSummary:
    last_inbound = _aware(conv.last_inbound_at)
    closes = last_inbound + REPLY_WINDOW if last_inbound else None
    direction = last_event.direction if last_event else None
    return ThreadSummary(
        unread=_is_unread(direction, last_inbound, _aware(conv.read_at)),
        is_lead=bool(conv.is_lead) if conv.is_lead is not None else True,
        id=str(conv.id),
        participant_username=conv.participant_username,
        source_type=conv.source_type,
        ad_id=conv.ad_id,
        referral_ref=conv.referral_ref,
        last_message_at=_aware(conv.last_message_at),
        last_inbound_at=last_inbound,
        last_direction=direction,
        last_message_type=last_event.message_type if last_event else None,
        last_message_preview=_preview(last_event),
        message_count=count,
        awaiting_reply=direction == "inbound",
        window_open=bool(closes and closes > now),
        window_closes_at=closes,
        reply_window=instagram_dm_send.window_state(last_inbound, now),
        stage=pipeline.stage_for_state(card.lifecycle_state) if card is not None else None,
        client_id=str(conv.client_id) if conv.client_id else None,
        client_name=(
            linking.display_name(card.first_name, card.last_name, card.email, card.instagram)
            if card is not None
            else None
        ),
        tags=list(conv.tags or []),
        assignee_user_id=str(conv.assigned_rep_user_id) if conv.assigned_rep_user_id else None,
    )


def _text_match_ids(db: Session, org_id: uuid.UUID, q: str) -> List[uuid.UUID]:
    """Threads whose recent messages contain q. Decrypts in memory; nothing is logged."""
    needle = q.lower()
    rows = (
        db.query(InstagramDmEvent.conversation_id, InstagramDmEvent.text_encrypted, InstagramDmEvent.transcript_encrypted)
        .filter(
            InstagramDmEvent.org_id == org_id,
            or_(InstagramDmEvent.text_encrypted.isnot(None), InstagramDmEvent.transcript_encrypted.isnot(None)),
        )
        .order_by(InstagramDmEvent.sent_at.desc())
        .limit(TEXT_SEARCH_SCAN)
        .all()
    )
    hits = set()
    for cid, enc, transcript_enc in rows:
        if cid in hits:
            continue
        for value in (enc, transcript_enc):
            text = _plain_text(value)
            if text and needle in text.lower():
                hits.add(cid)
                break
    return list(hits)


def _get_conv(db: Session, org_id: uuid.UUID, thread_id: uuid.UUID) -> InstagramConversation:
    conv = (
        db.query(InstagramConversation)
        .filter(InstagramConversation.id == thread_id, InstagramConversation.org_id == org_id)
        .first()
    )
    if conv is None or deletion.is_deleted(conv):
        raise HTTPException(status_code=404, detail="Conversation not found")
    return conv


def _get_event(db: Session, org_id: uuid.UUID, thread_id: uuid.UUID, message_id: uuid.UUID) -> InstagramDmEvent:
    conv = _get_conv(db, org_id, thread_id)
    event = (
        db.query(InstagramDmEvent)
        .filter(
            InstagramDmEvent.id == message_id,
            InstagramDmEvent.org_id == org_id,
            InstagramDmEvent.conversation_id == conv.id,
        )
        .first()
    )
    if event is None:
        raise HTTPException(status_code=404, detail="Message not found")
    return event


# What a thread shows of its pipeline card.
_CARD_COLUMNS = (Client.lifecycle_state, Client.first_name, Client.last_name, Client.email, Client.instagram)


def _card(db: Session, org_id: uuid.UUID, conv: InstagramConversation):
    if not conv.client_id:
        return None
    return db.query(*_CARD_COLUMNS).filter(Client.id == conv.client_id, Client.org_id == org_id).first()


def _threads_query(db: Session, org_id: uuid.UUID):
    """The org's threads, each with its newest event and its card."""
    last = _last_event_lateral()
    return (
        db.query(InstagramConversation, InstagramDmEvent, Client.id, *_CARD_COLUMNS)
        .select_from(InstagramConversation)
        .outerjoin(last, true())
        .outerjoin(InstagramDmEvent, InstagramDmEvent.id == last.c.event_id)
        .outerjoin(Client, and_(Client.id == InstagramConversation.client_id, Client.org_id == org_id))
        .filter(InstagramConversation.org_id == org_id)
        # A thread holding only a tombstone (a delete that beat its message) has no times yet.
        .filter(InstagramConversation.last_message_at.isnot(None))
    )


def _summaries(db: Session, org_id: uuid.UUID, rows) -> List[ThreadSummary]:
    """Summaries for one page of _threads_query rows (two grouped queries, however many rows)."""
    now = datetime.now(timezone.utc)
    ids = [row[0].id for row in rows]
    counts = _message_counts(db, org_id, ids)
    ready = _pitch_ready_ids(db, org_id, ids)
    items = []
    for row in rows:
        conv = row[0]
        item = _summary(conv, row[1], counts.get(conv.id, 0), now, row if row[2] is not None else None)
        # Not-a-lead and closed threads never show "Ready to pitch" (the copilot is off).
        item.pitch_ready = conv.id in ready and item.is_lead and item.stage != "closed"
        items.append(item)
    return items


def _last_event_lateral():
    """Each thread's newest event, looked up per thread through the (conversation_id, sent_at)
    index. A window over every event of the org would read and sort the whole message history
    on each inbox load; this stays fast however long the history grows."""
    ev = aliased(InstagramDmEvent)  # the outer query joins InstagramDmEvent too
    return (
        select(ev.id.label("event_id"))
        .where(ev.conversation_id == InstagramConversation.id)
        .order_by(ev.sent_at.desc())
        .limit(1)
        .correlate(InstagramConversation)
        .lateral("last_event")
    )


def _message_counts(db: Session, org_id: uuid.UUID, conversation_ids: List[uuid.UUID]) -> Dict[uuid.UUID, int]:
    """Message count for the threads on one page (one grouped query)."""
    if not conversation_ids:
        return {}
    rows = (
        db.query(InstagramDmEvent.conversation_id, func.count(InstagramDmEvent.id))
        .filter(InstagramDmEvent.org_id == org_id, InstagramDmEvent.conversation_id.in_(conversation_ids))
        .group_by(InstagramDmEvent.conversation_id)
        .all()
    )
    return {cid: int(n) for cid, n in rows}


def _pitch_ready_ids(db: Session, org_id: uuid.UUID, conversation_ids: List[uuid.UUID]) -> set:
    """Threads on one page whose copilot checklist is complete (one query)."""
    if not conversation_ids:
        return set()
    from app.models.dm_copilot import InstagramConversationInsight as Insight

    rows = (
        db.query(Insight.conversation_id)
        .filter(Insight.org_id == org_id, Insight.conversation_id.in_(conversation_ids), Insight.pitch_ready.is_(True))
        .all()
    )
    return {r[0] for r in rows}


MAX_TAG_FILTERS = 20


def _parse_assignee(assignee: Optional[str], user: User) -> Optional[uuid.UUID]:
    """'me' -> the caller, a UUID -> that teammate, 'unassigned' / None -> no id."""
    if not assignee or assignee == "unassigned":
        return None
    if assignee == "me":
        return user.id if isinstance(user.id, uuid.UUID) else uuid.UUID(str(user.id))
    try:
        return uuid.UUID(assignee)
    except ValueError:
        raise HTTPException(status_code=422, detail="assignee must be 'me', 'unassigned' or a user id")


@router.get("/threads", response_model=ThreadListResponse)
def list_threads(
    filter: str = Query("all"),
    # Only leads, or only people who are not; combines with every other filter.
    lead: Optional[bool] = Query(None),
    from_ads: bool = Query(False),
    q: Optional[str] = Query(None, max_length=100),
    # Repeat to filter by several stages (any of them) and several tags (any of them); with
    # both, a thread must be in one of the stages and have one of the tags.
    stage: List[str] = Query([]),
    tag: List[str] = Query([]),
    assignee: Optional[str] = Query(None, max_length=36),
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    if filter not in FILTERS:
        raise HTTPException(status_code=422, detail=f"filter must be one of {sorted(FILTERS)}")
    stages = list(dict.fromkeys(s for s in stage if s))
    if any(s not in pipeline.STAGE_TO_STATE for s in stages):
        raise HTTPException(status_code=422, detail=f"stage must be one of {sorted(pipeline.STAGE_TO_STATE)}")
    tags = [t.strip() for t in tag if t and t.strip()]
    if len(tags) > MAX_TAG_FILTERS or any(len(t) > pipeline.MAX_TAG_CHARS for t in tags):
        raise HTTPException(
            status_code=422,
            detail=f"Filter by at most {MAX_TAG_FILTERS} tags of {pipeline.MAX_TAG_CHARS} characters.",
        )
    assignee_id = _parse_assignee(assignee, current_user)
    org_id = _org_id(current_user)
    query = _threads_query(db, org_id)
    if filter == "not_leads":
        lead = False
    if lead is not None:
        query = query.filter(InstagramConversation.is_lead.is_(lead))
    elif filter != "all":
        # Unread, needs-reply and ads views are for leads unless asked otherwise.
        query = query.filter(InstagramConversation.is_lead.is_(True))
    if filter in ("awaiting_reply", "unread"):
        query = query.filter(InstagramDmEvent.direction == "inbound")
    if filter == "unread":
        query = query.filter(
            or_(
                InstagramConversation.read_at.is_(None),
                InstagramConversation.read_at < InstagramConversation.last_inbound_at,
            )
        )
    if filter == "ads" or from_ads:
        query = query.filter(InstagramConversation.source_type == "ad")
    if stages:
        states = {st for s in stages for st in pipeline.states_for_stage(s)}
        query = query.filter(Client.lifecycle_state.in_(states))
    if tags:
        query = query.filter(InstagramConversation.tags.has_any(array(tags)))
    if assignee == "unassigned":
        query = query.filter(InstagramConversation.assigned_rep_user_id.is_(None))
    elif assignee_id is not None:
        query = query.filter(InstagramConversation.assigned_rep_user_id == assignee_id)
    q = (q or "").strip()
    if q:
        like = "%" + q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        query = query.filter(
            or_(
                InstagramConversation.participant_username.ilike(like),
                cast(InstagramConversation.tags, Text).ilike(like),
                InstagramConversation.id.in_(_text_match_ids(db, org_id, q) or [uuid.uuid4()]),
            )
        )

    total = query.count()
    rows = (
        query.order_by(InstagramConversation.last_message_at.desc().nullslast(), InstagramConversation.id)
        .offset(offset)
        .limit(limit)
        .all()
    )
    return ThreadListResponse(items=_summaries(db, org_id, rows), total=total, limit=limit, offset=offset)


def _background_session() -> Session:
    from app.db.session import SessionLocal

    return SessionLocal()


def _backfill_in_background(org_id: uuid.UUID, event_ids: List[uuid.UUID]) -> None:
    """Fill in empty messages after the thread was returned, so opening it never waits on Meta.
    The next poll of the open thread shows what was filled in."""
    db = _background_session()
    try:
        events = (
            db.query(InstagramDmEvent)
            .filter(InstagramDmEvent.org_id == org_id, InstagramDmEvent.id.in_(event_ids))
            .all()
        )
        media.backfill_legacy(db, org_id, events)
    except Exception:
        logger.exception("instagram inbox: background backfill failed org=%s", org_id)
        db.rollback()
    finally:
        db.close()


@router.get("/threads/{thread_id}", response_model=ThreadDetailResponse)
def get_thread(
    thread_id: uuid.UUID,
    background_tasks: BackgroundTasks,
    limit: int = Query(50, ge=1, le=500),
    before: Optional[uuid.UUID] = Query(None, description="Return messages older than this message id"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    conv = _get_conv(db, org_id, thread_id)
    q = db.query(InstagramDmEvent).filter(
        InstagramDmEvent.conversation_id == conv.id, InstagramDmEvent.org_id == org_id
    )
    if before is not None:
        anchor = q.filter(InstagramDmEvent.id == before).first()
        if anchor is None:
            raise HTTPException(status_code=404, detail="Message not found")
        q = q.filter(
            or_(
                InstagramDmEvent.sent_at < anchor.sent_at,
                and_(InstagramDmEvent.sent_at == anchor.sent_at, InstagramDmEvent.id < anchor.id),
            )
        )
    # One page of the newest messages (before the cursor), returned oldest first for reading.
    events = q.order_by(InstagramDmEvent.sent_at.desc(), InstagramDmEvent.id.desc()).limit(limit + 1).all()
    has_more = len(events) > limit
    events = events[:limit]
    events.reverse()
    pending = [e.id for e in events if media.needs_backfill(e)]
    if pending:
        background_tasks.add_task(_backfill_in_background, org_id, pending)
    count = (
        db.query(func.count(InstagramDmEvent.id))
        .filter(InstagramDmEvent.conversation_id == conv.id, InstagramDmEvent.org_id == org_id)
        .scalar()
        or 0
    )
    latest = (
        db.query(InstagramDmEvent)
        .filter(InstagramDmEvent.conversation_id == conv.id, InstagramDmEvent.org_id == org_id)
        .order_by(InstagramDmEvent.sent_at.desc())
        .first()
        if before is not None
        else (events[-1] if events else None)
    )
    now = datetime.now(timezone.utc)
    return ThreadDetailResponse(
        thread=_summary(conv, latest, int(count), now, _card(db, org_id, conv)),
        messages=[_message(e) for e in events],
        has_more=has_more,
        attribution=_attribution(db, org_id, conv),
    )


@router.delete("/threads/{thread_id}", status_code=204)
def delete_thread(
    thread_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Delete the conversation from Sweep for everyone in the org. Admins and owners only.
    It stays on Instagram, and shows again here only if a new message arrives."""
    org_id = _org_id(current_user)
    conv = _get_conv(db, org_id, thread_id)
    if not user_can_manage_org_integrations(current_user, db):
        raise HTTPException(status_code=403, detail="Only an admin can delete conversations.")
    with _card_conflicts(db, org_id, thread_id):
        deleted = deletion.delete_conversation(db, org_id, conv.id, user_id=current_user.id)
    if not deleted:
        raise HTTPException(status_code=404, detail="Conversation not found")
    return Response(status_code=204)


def _attribution(db: Session, org_id: uuid.UUID, conv: InstagramConversation) -> Optional[Attribution]:
    """Setter and closer of the thread's pipeline card; None while it has no card."""
    if not conv.client_id:
        return None
    client = db.query(Client).filter(Client.id == conv.client_id, Client.org_id == org_id).first()
    if client is None:
        return None
    meta = client.meta if isinstance(client.meta, dict) else {}
    post_sales = meta.get("post_sales") if isinstance(meta.get("post_sales"), dict) else {}
    closer = post_sales.get("closer_user_id")
    if not closer:
        host = (
            db.query(ClientCheckIn.host_user_id)
            .filter(
                ClientCheckIn.org_id == org_id,
                ClientCheckIn.client_id == client.id,
                ClientCheckIn.is_sales_call.is_(True),
                ClientCheckIn.host_user_id.isnot(None),
            )
            .order_by(ClientCheckIn.start_time.desc())
            .first()
        )
        closer = host[0] if host else None
    return Attribution(
        setter_user_id=str(client.setter_user_id) if client.setter_user_id else None,
        closer_user_id=str(closer) if closer else None,
    )


class SendRequest(BaseModel):
    text: str


class StageRequest(BaseModel):
    stage: str


class TagsRequest(BaseModel):
    tags: List[str]


class TagsResponse(BaseModel):
    tags: List[str]


class ReadRequest(BaseModel):
    read: bool = True


class LeadRequest(BaseModel):
    is_lead: bool
    # False when the person was not told that a card would be deleted: a 409 then, not a deletion.
    allow_card_removal: bool = True


class LeadResponse(BaseModel):
    thread: ThreadSummary
    # Turning Lead off deleted the thread's pipeline card.
    card_removed: bool = False
    # The card was kept (only unlinked) because it holds real history; why, in plain words.
    card_kept_reason: Optional[str] = None


def _message(e: InstagramDmEvent) -> Message:
    return Message(
        id=str(e.id),
        direction=e.direction,
        sent_by=e.sent_by,
        sent_at=_aware(e.sent_at),
        message_type=e.message_type,
        text=_plain_text(e.text_encrypted),
        attachments=[Attachment(**a) for a in media.public_attachments(e)],
        transcript=media.read_transcript(e),
    )


class TranscriptResponse(BaseModel):
    transcript: str


@router.post("/threads/{thread_id}/messages/{message_id}/transcript", response_model=TranscriptResponse)
def transcribe_message(
    thread_id: uuid.UUID,
    message_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Transcribe a voice note with Whisper (once; later calls return the stored text)."""
    org_id = _org_id(current_user)
    event = _get_event(db, org_id, thread_id, message_id)
    existing = media.read_transcript(event)
    if existing is not None:
        return TranscriptResponse(transcript=existing)
    check_sliding_window(f"ig_dm_transcribe_{org_id}", TRANSCRIPTS_PER_MINUTE, 60, endpoint_name="instagram_dm_transcribe")
    check_sliding_window(
        f"ig_dm_transcribe_day_{org_id}", TRANSCRIPTS_PER_DAY, 86400, endpoint_name="instagram_dm_transcribe_day"
    )
    try:
        text = media.transcribe_voice_note(db, org_id, event)
    except media.MediaError as e:
        raise HTTPException(status_code=e.status_code, detail=str(e))
    return TranscriptResponse(transcript=text)


@router.get("/threads/{thread_id}/messages/{message_id}/media/{index}")
def get_media(
    thread_id: uuid.UUID,
    message_id: uuid.UUID,
    index: int,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Stream one attachment from Meta's CDN. Nothing is stored; links are refreshed when they expire."""
    org_id = _org_id(current_user)
    event = _get_event(db, org_id, thread_id, message_id)
    check_sliding_window(f"ig_dm_media_{org_id}", MEDIA_PER_MINUTE, 60, endpoint_name="instagram_dm_media")
    try:
        body, ctype = media.fetch_attachment(db, org_id, event, index)
    except media.MediaError as e:
        raise HTTPException(status_code=e.status_code, detail=str(e))
    # SVG can carry script: never served inline.
    inline = ctype.startswith(media.INLINE_PREFIXES) and "svg" not in ctype
    return Response(
        content=body,
        media_type=ctype if inline else "application/octet-stream",
        headers={
            "Cache-Control": "private, max-age=300",
            "X-Content-Type-Options": "nosniff",
            "Content-Disposition": "inline" if inline else 'attachment; filename="instagram-attachment"',
            "Content-Security-Policy": "default-src 'none'; sandbox",
        },
    )


@router.post("/threads/{thread_id}/messages", response_model=Message)
def send_message(
    thread_id: uuid.UUID,
    body: SendRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Send a reply typed by this user. Meta's 24-hour / 7-day windows are enforced."""
    org_id = _org_id(current_user)
    conv = _get_conv(db, org_id, thread_id)
    check_sliding_window(f"ig_dm_send_{org_id}", SENDS_PER_MINUTE, 60, endpoint_name="instagram_dm_send")
    try:
        event = instagram_dm_send.send_text(db, org_id, conv, body.text, user_id=current_user.id)
    except instagram_dm_send.SendError as e:
        # Nothing was stored. The message did go out if the conversation was deleted mid-send.
        raise HTTPException(status_code=e.status_code, detail=str(e))
    return _message(event)


@contextmanager
def _card_conflicts(db: Session, org_id: uuid.UUID, thread_id: uuid.UUID):
    """Turn a change that lost to another change on the same card into a 409."""
    try:
        yield
    except linking.LinkError as e:
        raise HTTPException(status_code=e.status_code, detail=e.detail)
    except DBAPIError as e:
        if not lost_to_another_change(e):
            raise
        db.rollback()
        logger.exception("instagram_dm card change: conflict org=%s thread=%s", org_id, thread_id)
        raise HTTPException(status_code=409, detail="Could not save this change. Nothing was changed. Try again.")


@router.put("/threads/{thread_id}/stage", response_model=ThreadSummary)
def set_thread_stage(
    thread_id: uuid.UUID,
    body: StageRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Tag the thread with a pipeline stage: moves (or creates) the lead's pipeline card."""
    org_id = _org_id(current_user)
    conv = _get_conv(db, org_id, thread_id)
    try:
        with _card_conflicts(db, org_id, thread_id):
            pipeline.set_stage(db, org_id, conv, body.stage)
    except ValueError as e:
        raise HTTPException(status_code=422, detail=str(e))
    db.refresh(conv)
    return _summary(conv, None, 0, datetime.now(timezone.utc), _card(db, org_id, conv))


class AssigneeRequest(BaseModel):
    user_id: Optional[uuid.UUID] = None


@router.put("/threads/{thread_id}/assignee", response_model=ThreadSummary)
def set_thread_assignee(
    thread_id: uuid.UUID,
    body: AssigneeRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Give the thread an owner (its setter), or clear it with null. Admins can assign anyone;
    members can claim an unassigned thread and release only their own."""
    org_id = _org_id(current_user)
    conv = _get_conv(db, org_id, thread_id)
    actor_id = current_user.id if isinstance(current_user.id, uuid.UUID) else uuid.UUID(str(current_user.id))
    try:
        with _card_conflicts(db, org_id, thread_id):
            assignment.assign(
                db,
                org_id,
                conv,
                body.user_id,
                actor_id=actor_id,
                is_admin=user_can_manage_org_integrations(current_user, db),
            )
    except assignment.AssignmentError as e:
        raise HTTPException(status_code=e.status_code, detail=e.detail)
    db.refresh(conv)
    return _thread_summary(db, org_id, conv)


@router.put("/threads/{thread_id}/tags", response_model=TagsResponse)
def set_thread_tags(
    thread_id: uuid.UUID,
    body: TagsRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    conv = _get_conv(db, org_id, thread_id)
    try:
        conv.tags = pipeline.clean_tags(body.tags) or None
    except ValueError as e:
        raise HTTPException(status_code=422, detail=str(e))
    if pipeline.tags_pitch(conv.tags or []):
        pipeline.mark_pitched(conv, datetime.now(timezone.utc))
    db.commit()
    return TagsResponse(tags=list(conv.tags or []))


@router.put("/threads/{thread_id}/read", response_model=ThreadSummary)
def set_thread_read(
    thread_id: uuid.UUID,
    body: ReadRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Mark the thread read (opening it does this) or unread again. Shared by the whole org."""
    org_id = _org_id(current_user)
    conv = _get_conv(db, org_id, thread_id)
    conv.read_at = datetime.now(timezone.utc) if body.read else None
    db.commit()
    return _thread_summary(db, org_id, conv)


@router.put("/threads/{thread_id}/lead", response_model=LeadResponse)
def set_thread_lead(
    thread_id: uuid.UUID,
    body: LeadRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Lead toggle. Off (friends and family) drops the thread from stats and automatic KPIs, and
    removes the pipeline card if it is only this chat's lead; any other card is only unlinked."""
    org_id = _org_id(current_user)
    conv = _get_conv(db, org_id, thread_id)
    with _card_conflicts(db, org_id, thread_id):
        change = pipeline.set_lead(db, org_id, conv, body.is_lead, body.allow_card_removal)
    db.refresh(conv)
    return LeadResponse(
        thread=_thread_summary(db, org_id, conv),
        card_removed=change.card_removed,
        card_kept_reason=change.card_kept_reason,
    )


class LeadOffPreview(BaseModel):
    # None when the thread is on no card, or when turning Lead off removes the card.
    card_kept_reason: Optional[str] = None
    card_removed: bool = False


@router.get("/threads/{thread_id}/lead-off", response_model=LeadOffPreview)
def preview_lead_off(
    thread_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """What turning Lead off would do to the thread's pipeline card, to ask before it happens."""
    org_id = _org_id(current_user)
    conv = _get_conv(db, org_id, thread_id)
    client = (
        db.query(Client).filter(Client.id == conv.client_id, Client.org_id == org_id).first()
        if conv.client_id
        else None
    )
    if client is None:
        return LeadOffPreview()
    reason = pipeline.card_kept_reason(db, org_id, client, conv)
    return LeadOffPreview(card_kept_reason=reason, card_removed=reason is None)


class LinkCandidate(BaseModel):
    id: str
    name: str
    email: Optional[str] = None
    instagram: Optional[str] = None
    lifecycle_state: str
    # Why it is suggested: the same "instagram" handle, or an "email" or "name" like the handle.
    match: Optional[str] = None


class LinkRequest(BaseModel):
    # The lead or client to put the conversation on; null takes it off its card.
    client_id: Optional[uuid.UUID] = None
    # The card the conversation is on now, to fold into client_id and delete. Refused with 409
    # when the conversation has since moved, so only the card the person confirmed is removed.
    merge_card_id: Optional[uuid.UUID] = None


class LinkResponse(BaseModel):
    thread: ThreadSummary
    cards_merged: bool = False


class ClientThreadsResponse(BaseModel):
    linked: List[ThreadSummary]
    # The card has more conversations than are listed.
    more_linked: bool = False
    # Conversations that look like this person, offered while none is linked.
    suggestions: List[ThreadSummary]
    # The org has Instagram conversations at all.
    has_conversations: bool


# A person rarely has more than one conversation; past this, the newest are listed.
MAX_CLIENT_THREADS = 20
MAX_THREAD_SUGGESTIONS = 5


@router.get("/threads/{thread_id}/link-candidates", response_model=List[LinkCandidate])
def link_candidates(
    thread_id: uuid.UUID,
    q: Optional[str] = Query(None, max_length=100),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Leads and clients to link this conversation to: likely matches, or a search with q."""
    org_id = _org_id(current_user)
    conv = _get_conv(db, org_id, thread_id)
    return [
        LinkCandidate(
            id=str(c.id),
            name=linking.display_name(c.first_name, c.last_name, c.email, c.instagram),
            email=c.email,
            instagram=c.instagram,
            lifecycle_state=getattr(c.lifecycle_state, "value", str(c.lifecycle_state)),
            match=match,
        )
        for c, match in linking.find_clients(db, org_id, conv, q or "")
    ]


@router.put("/threads/{thread_id}/client", response_model=LinkResponse)
def set_thread_client(
    thread_id: uuid.UUID,
    body: LinkRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Link the conversation to an existing lead or client, or unlink it with null."""
    org_id = _org_id(current_user)
    conv = _get_conv(db, org_id, thread_id)
    merged = False
    with _card_conflicts(db, org_id, thread_id):
        if body.client_id is None:
            linking.unlink(db, org_id, conv)
        else:
            merged = linking.link(db, org_id, conv, body.client_id, merge_card_id=body.merge_card_id)
    db.refresh(conv)
    return LinkResponse(thread=_thread_summary(db, org_id, conv), cards_merged=merged)


@router.get("/clients/{client_id}/threads", response_model=ClientThreadsResponse)
def client_threads(
    client_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """The conversations on one pipeline card, or ones that look like theirs when it has none."""
    org_id = _org_id(current_user)
    client = db.query(Client).filter(Client.id == client_id, Client.org_id == org_id).first()
    if client is None:
        raise HTTPException(status_code=404, detail="Client not found")
    newest = InstagramConversation.last_message_at.desc()
    rows = (
        _threads_query(db, org_id)
        .filter(InstagramConversation.client_id == client.id)
        .order_by(newest, InstagramConversation.id)
        .limit(MAX_CLIENT_THREADS + 1)
        .all()
    )
    if rows:
        return ClientThreadsResponse(
            linked=_summaries(db, org_id, rows[:MAX_CLIENT_THREADS]),
            more_linked=len(rows) > MAX_CLIENT_THREADS,
            suggestions=[],
            has_conversations=True,
        )
    alike = linking.threads_like_client(client)
    suggested = []
    if alike is not None:
        condition, rank = alike
        suggested = (
            _threads_query(db, org_id)
            .filter(condition)
            .order_by(rank, newest, InstagramConversation.id)
            .limit(MAX_THREAD_SUGGESTIONS)
            .all()
        )
    has_any = (
        bool(suggested)
        or db.query(InstagramConversation.id)
        .filter(InstagramConversation.org_id == org_id, InstagramConversation.last_message_at.isnot(None))
        .first()
        is not None
    )
    return ClientThreadsResponse(
        linked=[], suggestions=_summaries(db, org_id, suggested), has_conversations=has_any
    )


def _thread_summary(db: Session, org_id: uuid.UUID, conv: InstagramConversation) -> ThreadSummary:
    last = (
        db.query(InstagramDmEvent)
        .filter(InstagramDmEvent.conversation_id == conv.id, InstagramDmEvent.org_id == org_id)
        .order_by(InstagramDmEvent.sent_at.desc())
        .first()
    )
    count = (
        db.query(func.count(InstagramDmEvent.id))
        .filter(InstagramDmEvent.conversation_id == conv.id, InstagramDmEvent.org_id == org_id)
        .scalar()
        or 0
    )
    return _summary(conv, last, int(count), datetime.now(timezone.utc), _card(db, org_id, conv))


class RefreshResponse(BaseModel):
    # False when this org refreshed within the last couple of minutes (nothing was called).
    refreshed: bool
    stored: int = 0


@router.post("/refresh", response_model=RefreshResponse)
def refresh_from_instagram(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Pull recently active threads from Meta and store any message a webhook missed.

    At most once per couple of minutes per org; a call inside that window returns
    refreshed=false without calling Meta, so the inbox can ask every time it opens.
    """
    from app.services import instagram_dm_reconcile as reconcile

    org_id = _org_id(current_user)
    try:
        check_sliding_window(
            f"ig_dm_refresh_{org_id}", 1, reconcile.MANUAL_MIN_INTERVAL_SEC, endpoint_name="instagram_dm_refresh"
        )
    except HTTPException as e:
        if e.status_code == 429:
            return RefreshResponse(refreshed=False)
        raise
    try:
        out = reconcile.reconcile_org(db, org_id)
    except reconcile.ReconcileError as e:
        raise HTTPException(status_code=e.status_code, detail=str(e))
    return RefreshResponse(refreshed=True, stored=out["stored"])


@router.get("/tags", response_model=TagsResponse)
def list_tags(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Custom tags already used in this org, for the tag picker."""
    org_id = _org_id(current_user)
    tag = func.jsonb_array_elements_text(InstagramConversation.tags).label("tag")
    rows = (
        db.query(tag)
        .filter(InstagramConversation.org_id == org_id, InstagramConversation.tags.isnot(None))
        .distinct()
        .limit(200)
        .all()
    )
    return TagsResponse(tags=sorted({r.tag for r in rows}, key=str.lower))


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
    last = _last_event_lateral()

    rows = (
        db.query(
            InstagramConversation.source_type,
            InstagramConversation.last_inbound_at,
            InstagramConversation.read_at,
            InstagramDmEvent.direction,
        )
        .select_from(InstagramConversation)
        .outerjoin(last, true())
        .outerjoin(InstagramDmEvent, InstagramDmEvent.id == last.c.event_id)
        .filter(
            InstagramConversation.org_id == org_id,
            InstagramConversation.last_message_at >= since,
            InstagramConversation.is_lead.is_(True),
        )
        .all()
    )
    threads = len(rows)
    awaiting = closing = missed = ad_threads = ad_awaiting = unread = 0
    for source_type, last_inbound_at, read_at, direction in rows:
        is_ad = source_type == "ad"
        ad_threads += is_ad
        if direction != "inbound":
            continue
        awaiting += 1
        unread += _is_unread(direction, _aware(last_inbound_at), _aware(read_at))
        ad_awaiting += is_ad
        closes = _aware(last_inbound_at) + REPLY_WINDOW if last_inbound_at else None
        if closes is None or closes <= now:
            missed += 1
        elif closes - now <= CLOSING_SOON:
            closing += 1

    # Left out: people marked as not a lead, and conversations deleted in Sweep.
    not_leads = select(InstagramConversation.id).where(
        InstagramConversation.org_id == org_id,
        or_(InstagramConversation.is_lead.is_(False), InstagramConversation.last_message_at.is_(None)),
    )
    inbound_messages = (
        db.query(func.count(InstagramDmEvent.id))
        .filter(
            InstagramDmEvent.org_id == org_id,
            InstagramDmEvent.direction == "inbound",
            InstagramDmEvent.sent_at >= since,
            InstagramDmEvent.conversation_id.not_in(not_leads),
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
            InstagramDmEvent.conversation_id.not_in(not_leads),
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
        unread=unread,
    )

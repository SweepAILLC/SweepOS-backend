"""Delete one Instagram conversation from Sweep.

Its messages, copilot analysis and DM signals are removed for good. Instagram keeps its own
copy: nothing is deleted there, and the regular refresh keeps reading the account's recent
threads. So the conversation row stays as an empty marker that ingest checks: messages up to
`deleted_through` are never stored again, and a newer one brings the conversation back with
only what came after. A row without last_message_at is hidden from the inbox.

The pipeline card, the owner and the Lead switch stay, so a lead who writes again is still
on their card and a friend is still not a lead.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from sqlalchemy import null
from sqlalchemy.orm import Session

from app.models.dm_copilot import InstagramConversationInsight
from app.models.instagram_conversation import InstagramConversation
from app.models.instagram_dm_event import InstagramDmEvent

logger = logging.getLogger(__name__)

# A reply sent from Sweep is stored with our clock and Instagram dates it slightly later. When
# one is the newest message, the margin keeps Instagram's copy of it out. Any other newest
# message gets no margin: the lead may have just written something Sweep has not received.
CLOCK_MARGIN = timedelta(minutes=2)
# The refresh reads whole seconds, webhooks carry milliseconds: the same message can differ by this.
ROUNDING = timedelta(seconds=1)


def _aware(dt: datetime) -> datetime:
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def is_deleted(conv: InstagramConversation) -> bool:
    """Deleted, and nobody has written since."""
    return conv.deleted_through is not None and conv.last_message_at is None


def delete_conversation(
    db: Session,
    org_id: uuid.UUID,
    conversation_id: uuid.UUID,
    *,
    user_id: Optional[uuid.UUID],
    now: Optional[datetime] = None,
) -> bool:
    """False when there is no such conversation (any more). `user_id` is who deletes it, for the
    log. Commits."""
    from app.services.dm_sales_signal_service import forget_thread
    from app.services.instagram_dm_send import SENT_BY_SWEEP_USER

    # The lock ingest and signal mining take: a message or a mining result lands before this
    # and is removed here, or after it and is judged against deleted_through.
    conv = (
        db.query(InstagramConversation)
        .filter(InstagramConversation.id == conversation_id, InstagramConversation.org_id == org_id)
        .populate_existing()
        .with_for_update()
        .one_or_none()
    )
    if conv is None or is_deleted(conv):
        db.rollback()
        return False
    now = now or datetime.now(timezone.utc)
    last = _aware(conv.last_message_at) if conv.last_message_at else now
    newest = (
        db.query(InstagramDmEvent.sent_by)
        .filter(InstagramDmEvent.org_id == org_id, InstagramDmEvent.conversation_id == conv.id)
        .order_by(InstagramDmEvent.sent_at.desc())
        .first()
    )
    ours = newest is not None and newest.sent_by == SENT_BY_SWEEP_USER
    through = max(last, min(now, last + CLOCK_MARGIN)) if ours else last + ROUNDING

    forget_thread(db, conv)  # quotes and counts mined from it
    db.query(InstagramConversationInsight).filter(
        InstagramConversationInsight.org_id == org_id, InstagramConversationInsight.conversation_id == conv.id
    ).delete(synchronize_session=False)
    removed = (
        db.query(InstagramDmEvent)
        .filter(InstagramDmEvent.org_id == org_id, InstagramDmEvent.conversation_id == conv.id)
        .delete(synchronize_session=False)
    )

    conv.deleted_through = through
    conv.participant_username = None
    conv.profile_checked_at = None
    conv.first_message_at = conv.last_message_at = conv.last_inbound_at = None
    conv.source_type = conv.ad_id = conv.referral_ref = None
    conv.referral = null()  # SQL NULL; None would store the JSON value null
    conv.tags = null()
    conv.read_at = conv.pitched_at = None
    # Its history must not be read back from Instagram.
    conv.history_checked_at = now
    db.commit()
    logger.info(
        "instagram_dm deleted org=%s thread=%s user=%s messages=%d", org_id, conversation_id, user_id, removed
    )
    return True

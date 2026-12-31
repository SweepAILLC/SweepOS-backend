"""One row per Instagram DM thread (Instagram DMs are 1:1, so the thread is the other participant)."""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import Boolean, Column, DateTime, ForeignKey, Index, String, true
from sqlalchemy.dialects.postgresql import JSONB, UUID

from app.db.session import Base


class InstagramConversation(Base):
    __tablename__ = "instagram_conversations"
    # Same indexes as migration 141, so a schema built from the models (CI) matches production;
    # ingest upserts rely on the unique one (ON CONFLICT (org_id, ig_thread_id)).
    __table_args__ = (
        Index("uq_instagram_conversations_org_thread", "org_id", "ig_thread_id", unique=True),
        Index("ix_instagram_conversations_org_last_inbound", "org_id", "last_inbound_at"),
        Index("ix_instagram_conversations_org_last_message", "org_id", "last_message_at"),
        Index("ix_instagram_conversations_org_assignee", "org_id", "assigned_rep_user_id"),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(
        UUID(as_uuid=True),
        ForeignKey("organizations.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    ig_thread_id = Column(String(128), nullable=False)
    ig_participant_id = Column(String(128), nullable=True)
    # The connected Instagram business account the thread came in on (migration 153). DM sales
    # signals mine only the threads of the account connected now. NULL for threads of an org that
    # was disconnected when the column was added, until that same account is connected again.
    ig_account_id = Column(String(128), nullable=True)
    participant_username = Column(String(255), nullable=True)
    # Last profile lookup attempt; a failed lookup is not retried for a day.
    profile_checked_at = Column(DateTime(timezone=True), nullable=True)
    first_message_at = Column(DateTime(timezone=True), nullable=True)
    last_message_at = Column(DateTime(timezone=True), nullable=True)
    # Last message from the lead; Meta's 24-hour automated-reply window runs from here.
    last_inbound_at = Column(DateTime(timezone=True), nullable=True)
    # What opened the thread: "ad" (click-to-DM), "link" (ig.me ref), "story", or "dm".
    source_type = Column(String(16), nullable=True)
    ad_id = Column(String(64), nullable=True)
    referral_ref = Column(String(255), nullable=True)
    referral = Column(JSONB, nullable=True)
    assigned_rep_user_id = Column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    # Custom labels the team adds; the pipeline stage tag comes from the linked client's column.
    tags = Column(JSONB, nullable=True)
    # The pipeline card this thread was tagged onto.
    client_id = Column(UUID(as_uuid=True), ForeignKey("clients.id", ondelete="SET NULL"), nullable=True)
    # When someone in the org last opened the thread; unread while last_inbound_at is newer.
    read_at = Column(DateTime(timezone=True), nullable=True)
    # Off for friends and family: no pipeline card, left out of stats and automatic KPIs.
    is_lead = Column(Boolean, nullable=False, default=True, server_default=true())
    # First time the thread was pitched (Pitched tag or a booking link sent).
    pitched_at = Column(DateTime(timezone=True), nullable=True)
    # When the thread's recent history was read from Meta (webhooks only start at connect),
    # so its first stored message can be trusted as the thread's start.
    history_checked_at = Column(DateTime(timezone=True), nullable=True)
    # Someone deleted the conversation in Sweep: messages sent up to here are never stored again
    # (Instagram still has them). Until a newer one arrives, last_message_at is NULL.
    deleted_through = Column(DateTime(timezone=True), nullable=True)

    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)

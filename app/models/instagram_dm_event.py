"""Append-only per-message Instagram DM log.

Mirrors sales_activity_event.py's append-only shape (never updated after
insert) rather than org_kpi_daily_entries' upsert-in-place shape, so per-day
rollups are a straight SUM/COUNT GROUP BY and replayed webhook/poll deliveries
can't double-count (unique on org_id + raw_ig_message_id).
"""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import Column, DateTime, ForeignKey, Index, String, Text
from sqlalchemy.dialects.postgresql import UUID

from app.db.session import Base


class InstagramDmEvent(Base):
    __tablename__ = "instagram_dm_events"
    # Same indexes as migration 141 (CI builds the schema from the models). The unique one makes
    # each Instagram message id land once per org (ON CONFLICT (org_id, raw_ig_message_id)).
    __table_args__ = (
        Index("uq_instagram_dm_events_org_message", "org_id", "raw_ig_message_id", unique=True),
        Index("ix_instagram_dm_events_conversation_sent", "conversation_id", "sent_at"),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(
        UUID(as_uuid=True),
        ForeignKey("organizations.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    conversation_id = Column(
        UUID(as_uuid=True),
        ForeignKey("instagram_conversations.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    direction = Column(String(16), nullable=False)  # "inbound" | "outbound"
    # "lead" | "business"; the send path refines business into ai / human_sweep / human_app.
    sent_by = Column(String(16), nullable=True)
    sent_at = Column(DateTime(timezone=True), nullable=False)
    rep_user_id = Column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    message_type = Column(String(32), nullable=True)
    # Fernet-encrypted with ENCRYPTION_KEY (app.core.encryption). Never logged or returned raw.
    text_encrypted = Column(Text, nullable=True)
    # JSON list of {type, url?, title?}: Meta CDN links (they expire), Fernet-encrypted. Files are not copied.
    attachments_encrypted = Column(Text, nullable=True)
    # Voice note transcript (Whisper), Fernet-encrypted. Made only when someone asks for it.
    transcript_encrypted = Column(Text, nullable=True)
    raw_ig_message_id = Column(String(255), nullable=False)

    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)

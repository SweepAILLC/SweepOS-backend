"""DM sales signals: what each Instagram thread taught us, and where an org's threads stall.

The thread signal (one row per conversation) holds the lead's questions, objections and,
when the thread stalled, a short description of the last exchange. The text quotes the lead,
so it is Fernet-encrypted like message text. The keys it contributed (theme keys, stall
point key) sit in the clear so a re-mine or a deletion can take its counts back out without
decrypting anything. It never holds a summary, checklist or suggestions: those belong to
the DM copilot (instagram_conversation_insights).

The stall point (one row per stall point per org) is learned from that org's own threads,
never shared across orgs. Its counts are recomputed by query on every build, not added to.
"""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import Column, DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import JSONB, UUID

from app.db.session import Base


class InstagramConversationSignal(Base):
    __tablename__ = "instagram_conversation_signals"
    # Same indexes as migrations 151-152 (CI builds the schema from the models).
    __table_args__ = (
        Index("ix_instagram_conversation_signals_org_mined", "org_id", "mined_at"),
        Index("ix_instagram_conversation_signals_org_stall_point", "org_id", "stall_point_key"),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(
        UUID(as_uuid=True),
        ForeignKey("organizations.id", ondelete="CASCADE"),
        nullable=False,
    )
    conversation_id = Column(
        UUID(as_uuid=True),
        ForeignKey("instagram_conversations.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
    )
    # JSON {questions, objections, stall}, Fernet-encrypted: it quotes the lead.
    signals_encrypted = Column(Text, nullable=True)
    # Theme keys this thread added to, so a re-mine or delete can take them back (no PII).
    theme_keys = Column(JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb"))
    # The org stall point this thread stalled at, for counts without decrypting.
    stall_point_key = Column(String(32), nullable=True)
    # Stage the thread stalled in, read from the copilot checklist or the linked card.
    stalled_stage = Column(String(16), nullable=True)
    # When it stalled (our last message). Kept after the lead replies, so revivals can be counted.
    stalled_at = Column(DateTime(timezone=True), nullable=True)
    # Failed mining tries of last_event_id; reset on success. Retried until MAX_FAILURES.
    failure_count = Column(Integer, nullable=False, default=0, server_default="0")
    # Newest message the mining read; no call while nothing is newer.
    last_event_id = Column(UUID(as_uuid=True), nullable=True)
    mined_at = Column(DateTime(timezone=True), nullable=True)
    prompt_version = Column(String(16), nullable=True)
    model = Column(String(64), nullable=True)
    tokens_in = Column(Integer, nullable=True)
    tokens_out = Column(Integer, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class OrgDmStallPoint(Base):
    __tablename__ = "org_dm_stall_points"
    __table_args__ = (UniqueConstraint("org_id", "key", name="uq_org_dm_stall_points_org_key"),)

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(
        UUID(as_uuid=True),
        ForeignKey("organizations.id", ondelete="CASCADE"),
        nullable=False,
    )
    # Hash of the normalised label (same normaliser as sales themes).
    key = Column(String(32), nullable=False)
    # The org's own wording, e.g. "after we send the VSL link".
    label = Column(String(120), nullable=False)
    description = Column(Text, nullable=True)
    playbook_stage = Column(String(32), nullable=True)
    # Counted from this org's threads on each build, never guessed by the model.
    reached_count = Column(Integer, nullable=False, default=0, server_default=text("0"))
    stalled_count = Column(Integer, nullable=False, default=0, server_default=text("0"))
    median_reply_minutes = Column(Integer, nullable=True)
    revived_count = Column(Integer, nullable=False, default=0, server_default=text("0"))
    first_seen_at = Column(DateTime(timezone=True), nullable=True)
    last_seen_at = Column(DateTime(timezone=True), nullable=True)
    built_at = Column(DateTime(timezone=True), nullable=True)
    prompt_version = Column(String(16), nullable=True)
    model = Column(String(64), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)

"""DM copilot: the org's distilled setting playbook and each thread's AI analysis.

The playbook (one row per org) condenses the setting SOP, call themes, Intelligence and the
org's own sent DMs into a compact brief the per-thread call reads, so the heavy sources are
read once, not on every message. It never holds lead data.

The thread insight (one row per Instagram conversation) caches the last analysis: summary,
awareness checklist and reply suggestions, encrypted like message text. The stage booleans
and pitch_ready sit in the clear (no PII) so the thread list can show them.
"""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import Boolean, Column, DateTime, ForeignKey, Index, Integer, String, Text, false, text
from sqlalchemy.dialects.postgresql import JSONB, UUID

from app.db.session import Base


class DmCopilotPlaybook(Base):
    __tablename__ = "dm_copilot_playbooks"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(
        UUID(as_uuid=True),
        ForeignKey("organizations.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
    )
    # The distilled playbook: stage criteria, process, voice, objection plays.
    playbook = Column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    # Coach edits, applied over `playbook` and kept across rebuilds.
    overrides = Column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    # Hash of the inputs the playbook was built from; rebuild only when it changes.
    inputs_hash = Column(String(64), nullable=True)
    prompt_version = Column(String(16), nullable=True)
    model = Column(String(64), nullable=True)
    built_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class InstagramConversationInsight(Base):
    __tablename__ = "instagram_conversation_insights"
    # Same indexes as migration 145 (CI builds the schema from the models).
    __table_args__ = (Index("ix_instagram_conversation_insights_org_pitch", "org_id", "pitch_ready"),)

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
        unique=True,
    )
    # JSON {summary, stages, suggestions}, Fernet-encrypted: it quotes the lead.
    analysis_encrypted = Column(Text, nullable=True)
    # {"unaware": bool, "problem": bool, "solution": bool, "product": bool} (no PII).
    stage_flags = Column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    pitch_ready = Column(Boolean, nullable=False, default=False, server_default=false())
    # Rep ticks / unticks by item key, fed to the next analysis as fact.
    overrides = Column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    # Newest message the analysis read; no call while nothing is newer.
    last_event_id = Column(UUID(as_uuid=True), nullable=True)
    analyzed_at = Column(DateTime(timezone=True), nullable=True)
    prompt_version = Column(String(16), nullable=True)
    model = Column(String(64), nullable=True)
    tokens_in = Column(Integer, nullable=True)
    tokens_out = Column(Integer, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)

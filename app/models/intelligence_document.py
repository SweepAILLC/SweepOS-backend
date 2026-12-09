"""Documents a user drops into an Intelligence section for extra context, and their search chunks."""
from __future__ import annotations

import uuid

from sqlalchemy import Column, Computed, DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint, func
from sqlalchemy.dialects.postgresql import TSVECTOR, UUID

from app.db.session import Base

# Intelligence sections a document can belong to ("templates" is the Email Templates section).
INTELLIGENCE_DOC_SECTIONS = ("voice", "business", "offers", "templates", "sales", "brand")


class IntelligenceDocument(Base):
    """One uploaded file: its extracted text and, once digested, a short brief for prompts."""

    __tablename__ = "intelligence_documents"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(UUID(as_uuid=True), ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False)
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False)
    section = Column(String(16), nullable=False)
    filename = Column(String(255), nullable=False)
    mime_type = Column(String(100), nullable=True)
    size_bytes = Column(Integer, nullable=False, default=0)
    content_sha256 = Column(String(64), nullable=False)
    extracted_text = Column(Text, nullable=False, default="")
    # ~300-token digest written by the background digest job; null until then.
    brief = Column(Text, nullable=True)
    # processing (brief pending) | ready | failed
    status = Column(String(16), nullable=False, default="processing", server_default="processing")
    error = Column(String(500), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())

    __table_args__ = (Index("ix_intelligence_documents_owner_section", "org_id", "user_id", "section"),)


class IntelligenceDocumentChunk(Base):
    """~800-character slice of a document's text, full-text indexed for fetch-on-demand."""

    __tablename__ = "intelligence_document_chunks"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    document_id = Column(
        UUID(as_uuid=True), ForeignKey("intelligence_documents.id", ondelete="CASCADE"), nullable=False, index=True
    )
    org_id = Column(UUID(as_uuid=True), nullable=False, index=True)
    ordinal = Column(Integer, nullable=False)
    content = Column(Text, nullable=False)
    tsv = Column(TSVECTOR, Computed("to_tsvector('english', content)", persisted=True))

    __table_args__ = (Index("ix_intelligence_document_chunks_tsv", "tsv", postgresql_using="gin"),)


class IntelligenceSectionRollup(Base):
    """One compressed summary of all of a section's document briefs, used once they outgrow the
    prompt budget. Rebuilt only when `source_hash` (the briefs it was made from) changes."""

    __tablename__ = "intelligence_section_rollups"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(UUID(as_uuid=True), ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False)
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False)
    section = Column(String(16), nullable=False)
    source_hash = Column(String(64), nullable=False)
    summary = Column(Text, nullable=False)
    created_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())

    __table_args__ = (
        UniqueConstraint("org_id", "user_id", "section", name="uq_intelligence_section_rollup_owner_section"),
    )

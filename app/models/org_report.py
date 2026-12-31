import uuid
from datetime import datetime

from sqlalchemy import Boolean, Column, Date, DateTime, ForeignKey, Integer, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB, UUID

from app.db.session import Base


class OrgReportStatus:
    PENDING = "pending"  # claimed, being generated
    GENERATED = "generated"  # built, not yet sent
    SENT = "sent"
    SKIPPED = "skipped"  # no recipients / email not configured
    FAILED = "failed"  # gave up after retries


class OrgReport(Base):
    """Past weekly reports. Nothing writes here since they became part of the daily report."""

    __tablename__ = "org_reports"
    __table_args__ = (UniqueConstraint("org_id", "period_start", name="uq_org_reports_org_period"),)

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(UUID(as_uuid=True), ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False)
    period_start = Column(Date, nullable=False)
    period_end = Column(Date, nullable=False)
    status = Column(String(16), nullable=False, default=OrgReportStatus.PENDING)
    facts = Column(JSONB, nullable=True)
    output = Column(JSONB, nullable=True)
    ai_used = Column(Boolean, nullable=False, default=False)
    prompt_version = Column(String(16), nullable=True)
    model = Column(String(64), nullable=True)
    subject = Column(String(255), nullable=True)
    html = Column(Text, nullable=True)
    email_attempts = Column(Integer, nullable=False, default=0)
    email_next_attempt_at = Column(DateTime, nullable=True)
    sent_at = Column(DateTime, nullable=True)
    error = Column(Text, nullable=True)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    updated_at = Column(DateTime, nullable=False, default=datetime.utcnow, onupdate=datetime.utcnow)

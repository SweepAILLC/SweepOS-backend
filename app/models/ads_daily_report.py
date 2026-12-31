"""One daily ads report per org per day (see services/ads_report.py)."""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import Column, Date, DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import JSONB, UUID

from app.db.session import Base


class AdsReportStatus:
    PENDING = "pending"  # claimed, or that channel has not been sent yet
    GENERATED = "generated"  # built; at least one channel still to send
    SENT = "sent"
    SKIPPED = "skipped"
    FAILED = "failed"


class AdsDailyReport(Base):
    __tablename__ = "ads_daily_reports"
    __table_args__ = (
        UniqueConstraint("org_id", "report_date", name="uq_ads_daily_reports_org_date"),
        Index("ix_ads_daily_reports_open", "next_attempt_at",
              postgresql_where=text("status IN ('pending', 'generated')")),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(UUID(as_uuid=True), ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False)
    report_date = Column(Date, nullable=False)  # org-local day it is sent; it covers the day before
    status = Column(String(16), nullable=False, default=AdsReportStatus.PENDING, server_default="pending")
    facts = Column(JSONB, nullable=True)
    subject = Column(String(255), nullable=True)
    html = Column(Text, nullable=True)
    discord_messages = Column(JSONB, nullable=True)  # list of messages, each a list of embeds
    # Email and Discord are tracked apart, so a retry of one never repeats the other.
    email_status = Column(String(16), nullable=False, default=AdsReportStatus.PENDING, server_default="pending")
    discord_status = Column(String(16), nullable=False, default=AdsReportStatus.PENDING, server_default="pending")
    discord_sent_count = Column(Integer, nullable=False, default=0, server_default="0")
    # Bumped by whichever job starts the run, so a job queued twice only runs once.
    run_no = Column(Integer, nullable=False, default=0, server_default="0")
    next_attempt_at = Column(DateTime, nullable=True)
    sent_at = Column(DateTime, nullable=True)
    error = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False, server_default=text("now()"))
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False,
                        server_default=text("now()"))

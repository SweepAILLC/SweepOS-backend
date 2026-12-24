"""The closer form for one sales call: outcome, objections, stall point and context.

Filled by the AI from the call's analysis (Call Library report first, then the call
insight's deal context), so closers never have to type it. A Close Survey submitted for
the same call confirms it: source becomes "close_survey" and the closer's outcome wins
over the AI's read from then on.

The close rate itself stays payment-based (kpi_integration_sync); this form never counts
as a close on its own. It feeds the Sales Dashboard (stall points, objections, outcomes)
and anything that reads the dashboard (MCP get_sales_dashboard).
"""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import Column, DateTime, ForeignKey, Index, Integer, String
from sqlalchemy.dialects.postgresql import JSON, UUID

from app.db.session import Base


class SalesCallForm(Base):
    __tablename__ = "sales_call_forms"
    __table_args__ = (Index("ix_sales_call_forms_org_call_at", "org_id", "call_at"),)

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(UUID(as_uuid=True), ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False)
    client_id = Column(UUID(as_uuid=True), ForeignKey("clients.id", ondelete="SET NULL"), nullable=True, index=True)
    fathom_call_record_id = Column(
        UUID(as_uuid=True),
        ForeignKey("fathom_call_records.id", ondelete="CASCADE"),
        # Null only while a Close Survey's form waits for its call's recording to be analyzed.
        nullable=True,
        unique=True,
    )
    check_in_id = Column(UUID(as_uuid=True), ForeignKey("client_check_ins.id", ondelete="SET NULL"), nullable=True)
    call_library_report_id = Column(
        UUID(as_uuid=True), ForeignKey("call_library_reports.id", ondelete="SET NULL"), nullable=True
    )
    closer_user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    call_at = Column(DateTime(timezone=True), nullable=True)

    # closed | verbal_yes | pending_decision | not_closed | no_show
    outcome = Column(String(24), nullable=False)
    primary_objection = Column(String(48), nullable=True)
    # [{label, quote, handled_well, summary}], most important first, at most 5.
    objections = Column(JSON, nullable=True)
    # discovery | pitch | objections: the stage a call that didn't close stalled in.
    stall_stage = Column(String(24), nullable=True)
    # One sentence: the real reason the deal didn't close on this call.
    stall_point = Column(String(400), nullable=True)
    situation = Column(String(600), nullable=True)
    next_move = Column(String(400), nullable=True)
    cash_collected_cents = Column(Integer, nullable=True)
    confidence = Column(String(8), nullable=True)
    # ai | close_survey
    source = Column(String(16), nullable=False, default="ai", server_default="ai")

    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)

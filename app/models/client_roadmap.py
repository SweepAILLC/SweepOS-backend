"""Consulting client roadmap: a multi-month plan from a revenue goal down to weekly tasks.

A roadmap belongs to one consulting org. Months carry revenue + intangible goals;
weekly targets are computed from the month goal (see app/services/client_roadmap.py)
and only overrides are stored. Weeks and tasks are keyed by their Monday (``week_start``).
"""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy import false as sa_false
from sqlalchemy.dialects.postgresql import JSONB, UUID

from app.db.session import Base

ROADMAP_STATUS_DRAFT = "draft"
ROADMAP_STATUS_PUBLISHED = "published"
ROADMAP_STATUSES = (ROADMAP_STATUS_DRAFT, ROADMAP_STATUS_PUBLISHED)

FUNNEL_MODE_ORGANIC = "organic_dm"
FUNNEL_MODE_PAID = "paid_vsl"
FUNNEL_MODES = (FUNNEL_MODE_ORGANIC, FUNNEL_MODE_PAID)

TASK_SOURCE_COACH = "coach"
TASK_SOURCE_CLIENT = "client"
# Drafted from a Fathom call's takeaways; starts pending_approval until the coach approves.
TASK_SOURCE_CALL = "call"

MAX_TASKS_PER_WEEK = 30


def _org_fk() -> Column:
    return Column(
        UUID(as_uuid=True),
        ForeignKey("organizations.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )


def _roadmap_fk() -> Column:
    return Column(
        UUID(as_uuid=True),
        ForeignKey("client_roadmaps.id", ondelete="CASCADE"),
        nullable=False,
    )


class ClientRoadmap(Base):
    __tablename__ = "client_roadmaps"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = _org_fk()
    title = Column(String(160), nullable=False, default="Client Roadmap")
    start_date = Column(Date, nullable=False)
    duration_months = Column(Integer, nullable=False, default=6)
    baseline_monthly_revenue_cents = Column(BigInteger, nullable=False, default=0)
    target_monthly_revenue_cents = Column(BigInteger, nullable=False, default=0)
    aov_cents = Column(BigInteger, nullable=False, default=0)
    funnel_mode = Column(String(16), nullable=False, default=FUNNEL_MODE_ORGANIC)
    # Funnel rates in percent: show_rate, close_rate, qualified_rate, pitch_rate, convo_rate, ...
    rates = Column(JSONB, nullable=False, default=dict)
    template_key = Column(String(64), nullable=True)
    status = Column(String(16), nullable=False, default=ROADMAP_STATUS_DRAFT)
    created_by_user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    published_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class ClientRoadmapMonth(Base):
    __tablename__ = "client_roadmap_months"
    __table_args__ = (UniqueConstraint("roadmap_id", "month_index", name="uq_client_roadmap_months_index"),)

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    roadmap_id = _roadmap_fk()
    org_id = _org_fk()
    month_index = Column(Integer, nullable=False)  # 1-based
    phase_name = Column(String(120), nullable=False, default="")
    focus = Column(Text, nullable=False, default="")
    revenue_goal_cents = Column(BigInteger, nullable=False, default=0)
    rate_overrides = Column(JSONB, nullable=False, default=dict)
    # [{"id": str, "text": str, "done": bool}]
    intangible_goals = Column(JSONB, nullable=False, default=list)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class ClientRoadmapWeek(Base):
    """Per-week content + overrides. Rows exist only for weeks someone edited."""

    __tablename__ = "client_roadmap_weeks"
    __table_args__ = (UniqueConstraint("roadmap_id", "week_start", name="uq_client_roadmap_weeks_start"),)

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    roadmap_id = _roadmap_fk()
    org_id = _org_fk()
    week_start = Column(Date, nullable=False)  # Monday
    focus = Column(Text, nullable=False, default="")
    pro_tip = Column(Text, nullable=False, default="")
    coach_note = Column(Text, nullable=False, default="")
    client_note = Column(Text, nullable=False, default="")
    target_overrides = Column(JSONB, nullable=False, default=dict)
    completed_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


class ClientRoadmapTask(Base):
    __tablename__ = "client_roadmap_tasks"
    __table_args__ = (Index("ix_client_roadmap_tasks_roadmap_week", "roadmap_id", "week_start"),)

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    roadmap_id = _roadmap_fk()
    org_id = _org_fk()
    week_start = Column(Date, nullable=False)
    title = Column(String(200), nullable=False)
    description = Column(Text, nullable=False, default="")
    due_date = Column(Date, nullable=True)
    resource_doc_id = Column(String(128), nullable=True)  # resource_documents.resource_id
    sort_order = Column(Integer, nullable=False, default=0)
    source = Column(String(16), nullable=False, default=TASK_SOURCE_COACH)
    # Drafts (e.g. from call takeaways) the coach hasn't approved: hidden from the client.
    pending_approval = Column(Boolean, nullable=False, default=False, server_default=sa_false())
    # Where an auto-created task came from ("call:<insight id>:<n>"); unique per roadmap.
    origin_ref = Column(String(96), nullable=True)
    created_by_user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    completed_at = Column(DateTime, nullable=True)
    completed_by_user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)

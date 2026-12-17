"""Audit log of admin fixes to who closed or set a deal (Rep Management "Fix credit")."""
from __future__ import annotations

import uuid

from sqlalchemy import Boolean, CheckConstraint, Column, Date, DateTime, ForeignKey, Index, String, func
from sqlalchemy.dialects.postgresql import UUID

from app.db.session import Base


class SalesCreditChange(Base):
    """One row per role changed on one close. `*_ai` marks the AI setter (no user)."""

    __tablename__ = "sales_credit_changes"
    __table_args__ = (
        CheckConstraint("role in ('closer', 'setter')", name="ck_sales_credit_changes_role"),
        Index("ix_sales_credit_changes_org_client", "org_id", "client_id"),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(UUID(as_uuid=True), ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False)
    client_id = Column(UUID(as_uuid=True), ForeignKey("clients.id", ondelete="CASCADE"), nullable=False)
    close_day = Column(Date, nullable=False)
    role = Column(String(16), nullable=False)
    from_user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    from_ai = Column(Boolean, nullable=False, default=False, server_default="false")
    to_user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    to_ai = Column(Boolean, nullable=False, default=False, server_default="false")
    note = Column(String(500), nullable=True)
    changed_by_user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

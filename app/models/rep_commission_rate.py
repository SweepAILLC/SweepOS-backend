"""Per-rep commission rates for the Sales Dashboard's Cash attributed section."""
from __future__ import annotations

import uuid
from datetime import date, datetime, timezone

from sqlalchemy import CheckConstraint, Column, Date, DateTime, ForeignKey, Numeric, UniqueConstraint
from sqlalchemy.dialects.postgresql import UUID

from app.db.session import Base

# effective_from for a rep's first rate: it applies to every past payment.
ALL_HISTORY = date(1970, 1, 1)


def _now() -> datetime:
    return datetime.now(timezone.utc)


class RepCommissionRate(Base):
    """
    One row per (org, rep, effective_from). Rows are history: a rate change adds a row
    from its effective day, so payouts for earlier periods keep the rate that applied then.
    Same-day edits update that day's row (unique constraint + upsert).
    """

    __tablename__ = "rep_commission_rates"
    __table_args__ = (
        CheckConstraint("setter_pct >= 0 AND setter_pct <= 100", name="ck_rep_commission_setter_pct"),
        CheckConstraint("closer_pct >= 0 AND closer_pct <= 100", name="ck_rep_commission_closer_pct"),
        UniqueConstraint("org_id", "user_id", "effective_from", name="uq_rep_commission_rates_org_user_from"),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(UUID(as_uuid=True), ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False)
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False)
    setter_pct = Column(Numeric(5, 2), nullable=False, default=0)
    closer_pct = Column(Numeric(5, 2), nullable=False, default=0)
    effective_from = Column(Date, nullable=False, default=ALL_HISTORY)
    created_by_user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=_now)
    updated_at = Column(DateTime(timezone=True), nullable=False, default=_now, onupdate=_now)

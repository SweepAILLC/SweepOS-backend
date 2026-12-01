"""SWEEP Setter: one white-labelled Closeloop client per org, bought via Stripe."""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import Column, DateTime, ForeignKey, Integer, String, Text
from sqlalchemy.dialects.postgresql import UUID

from app.db.session import Base


class SweepSetterStatus:
    PROVISIONING = "provisioning"  # paid; partner client being created (~15 min)
    LIVE = "live"
    FAILED = "failed"
    PAUSED = "paused"  # trial ended unpaid / payment failed
    CANCELLED = "cancelled"  # subscription ended; partner client deleted


class SweepSetterAccount(Base):
    __tablename__ = "sweep_setter_accounts"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(
        UUID(as_uuid=True),
        ForeignKey("organizations.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
        index=True,
    )
    status = Column(String(16), nullable=False, default=SweepSetterStatus.PROVISIONING)
    # Partner API client id and address slug (<slug>.sweepai.site).
    partner_client_id = Column(Integer, nullable=True)
    slug = Column(String(63), nullable=False)
    customer_email = Column(String(320), nullable=True)
    stripe_checkout_session_id = Column(String(255), nullable=True, unique=True)
    stripe_customer_id = Column(String(255), nullable=True)
    stripe_subscription_id = Column(String(255), nullable=True, index=True)
    last_error = Column(Text, nullable=True)
    last_checked_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)

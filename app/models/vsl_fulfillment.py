"""Native automated fulfillment VSL delivery tracking.

One row per touch (initial or T-14 nudge) for an org+path+contract cycle.
Click tokens power ``/r/vsl/{token}`` redirects and ops Discord pings.
"""
from __future__ import annotations

import enum
import uuid
from datetime import datetime

from sqlalchemy import Column, DateTime, ForeignKey, Index, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import UUID

from app.db.session import Base


class VslFulfillmentPath(str, enum.Enum):
    CONSULTING_TO_DFY = "consulting_to_dfy"
    DFY_TO_RETAINER = "dfy_to_retainer"


class VslTouchKind(str, enum.Enum):
    INITIAL = "initial"
    T14_NUDGE = "t14_nudge"


class VslTriggerReason(str, enum.Enum):
    WIN_LOGGED = "win_logged"
    PACING_BIG_MONTH = "pacing_big_month"
    OFFBOARDING_T30 = "offboarding_t30"
    OFFBOARDING_T14 = "offboarding_t14"
    OFFBOARDING_LIFECYCLE = "offboarding_lifecycle"
    MILESTONE_ROI_CASH = "milestone_roi_cash"
    MILESTONE_ROI_WIN = "milestone_roi_win"


class VslFulfillmentDelivery(Base):
    __tablename__ = "vsl_fulfillment_deliveries"
    __table_args__ = (
        UniqueConstraint("idempotency_key", name="uq_vsl_fulfillment_idempotency"),
        UniqueConstraint("click_token", name="uq_vsl_fulfillment_click_token"),
        Index("ix_vsl_fulfillment_org_path_created", "org_id", "path", "created_at"),
        Index("ix_vsl_fulfillment_client_path", "client_id", "path"),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    # Consulting / DFY org that receives the in-app notice (client's Sweep portal org).
    org_id = Column(
        UUID(as_uuid=True),
        ForeignKey("organizations.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    # Pipeline client in the main Sweep org (paying-active gate lives here).
    client_id = Column(
        UUID(as_uuid=True),
        ForeignKey("clients.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    path = Column(String(32), nullable=False)
    trigger_reason = Column(String(64), nullable=False)
    touch_kind = Column(String(16), nullable=False)
    # Stable per contract cycle (usually program_end_date ISO, else program_start, else "open").
    cycle_key = Column(String(64), nullable=False)
    idempotency_key = Column(String(64), nullable=False)
    click_token = Column(String(64), nullable=False)
    target_vsl_url = Column(Text, nullable=False)
    offer_tier = Column(String(32), nullable=True)
    notice_id = Column(
        UUID(as_uuid=True),
        ForeignKey("owner_org_notices.id", ondelete="SET NULL"),
        nullable=True,
    )
    email_to = Column(String(320), nullable=True)
    discord_sent_at = Column(DateTime, nullable=True)
    email_sent_at = Column(DateTime, nullable=True)
    clicked_at = Column(DateTime, nullable=True)
    booked_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False, index=True)
    cooldown_until = Column(DateTime, nullable=False)

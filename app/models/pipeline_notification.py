"""Follow-up notifications raised by automated pipeline stage moves."""
import uuid
from datetime import datetime

from sqlalchemy import Column, Date, DateTime, ForeignKey, Index, Integer, SmallInteger, String, Text, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import UUID

from app.db.session import Base


class PipelineNotificationKind:
    WENT_COLD = "went_cold"
    NO_SHOW_REENGAGED = "no_show_reengaged"
    ENTERED_OFFBOARDING = "entered_offboarding"

    ALL = (WENT_COLD, NO_SHOW_REENGAGED, ENTERED_OFFBOARDING)


class NotificationCategory:
    """What raised the row. Only pipeline rows go in the daily digest email."""

    PIPELINE = "pipeline"
    ADS = "ads"
    FUNNEL = "funnel"
    PAYMENT = "payment"
    ONBOARDING = "onboarding"
    INTEGRATION = "integration"  # a connection the org has to reconnect
    SECURITY = "security"  # platform changes and refused attempts, for system owners

    ALL = (PIPELINE, ADS, FUNNEL, PAYMENT, ONBOARDING, INTEGRATION, SECURITY)


class PipelineNotification(Base):
    """
    The internal notification inbox. Pipeline rows: one per automated stage
    move that needs a human (also emailed in the daily digest). Other
    categories (ads, funnel, payment, onboarding) are written with
    emailed_at set, so they show in the bell only. Read state is org-wide.
    """

    __tablename__ = "pipeline_notifications"
    __table_args__ = (
        UniqueConstraint("client_id", "kind", "transition_date", name="uq_pipeline_notifications_client_kind_day"),
        Index(
            "uq_pipeline_notifications_org_dedupe",
            "org_id",
            "dedupe_key",
            unique=True,
            postgresql_where=text("dedupe_key IS NOT NULL"),
        ),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(UUID(as_uuid=True), ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    client_id = Column(UUID(as_uuid=True), ForeignKey("clients.id", ondelete="CASCADE"), nullable=True)
    kind = Column(String(32), nullable=False)
    category = Column(String(16), nullable=False, default="pipeline", server_default="pipeline")
    link_url = Column(String(512), nullable=True)
    dedupe_key = Column(String(255), nullable=True)
    priority = Column(String(8), nullable=False, default="normal")  # "high" | "normal"
    lead_score = Column(SmallInteger, nullable=True)
    title = Column(String(255), nullable=False)
    body = Column(Text, nullable=True)
    from_state = Column(String(32), nullable=True)
    to_state = Column(String(32), nullable=True)
    transition_date = Column(Date, nullable=False)
    read_at = Column(DateTime, nullable=True)
    read_by_user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    snoozed_until = Column(DateTime, nullable=True)
    emailed_at = Column(DateTime, nullable=True)
    email_attempts = Column(Integer, nullable=False, default=0)
    email_next_attempt_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)

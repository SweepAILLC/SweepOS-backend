from sqlalchemy import Column, String, DateTime, ForeignKey, Integer
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import relationship
import uuid
from datetime import datetime
from app.db.session import Base


class Funnel(Base):
    __tablename__ = "funnels"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(UUID(as_uuid=True), ForeignKey("organizations.id"), nullable=False, index=True)
    client_id = Column(UUID(as_uuid=True), ForeignKey("clients.id"), nullable=True, index=True)
    name = Column(String, nullable=False)
    slug = Column(String, nullable=True, unique=True)  # Optional unique slug for URL matching
    domain = Column(String, nullable=True)  # Domain for URL-based funnel detection
    env = Column(String, nullable=True)  # Environment: production, staging, etc.
    # Step analytics count from here (naive UTC); NULL = steps never changed. Test hosts are
    # extra page hosts whose events are test traffic. See app.services.funnel_tracking_rules.
    steps_changed_at = Column(DateTime, nullable=True)
    test_hosts = Column(JSONB, nullable=True)
    # "sweep" (NULL on legacy rows) = Sweep-tracked page; "ghl" = paired to a GoHighLevel funnel.
    source = Column(String(16), nullable=True, default="sweep")
    # GHL pairing + sync state: ghl_funnel_id, name, domain, page paths, extra form ids, sync cursor.
    ghl_config = Column(JSONB, nullable=True)
    # Custom webhook: sha256 of the secret URL token (lookup key) + config
    # (encrypted token, display prefix, field_map). See app.services.funnel_webhooks.
    webhook_token_hash = Column(String(64), nullable=True)
    webhook_config = Column(JSONB, nullable=True)
    # When set, weekly ad spend auto-populates from meta_ad_insights_daily
    # (campaign-level) instead of manual entry — see meta_ads_sync_service.
    meta_campaign_id = Column(String(64), nullable=True)
    meta_campaign_name = Column(String(255), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)

    @property
    def webhook_enabled(self) -> bool:
        return bool(self.webhook_token_hash)


class FunnelStep(Base):
    __tablename__ = "funnel_steps"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(UUID(as_uuid=True), ForeignKey("organizations.id"), nullable=False, index=True)
    funnel_id = Column(UUID(as_uuid=True), ForeignKey("funnels.id", ondelete="CASCADE"), nullable=False, index=True)
    step_order = Column(Integer, nullable=False)  # Order of step in funnel (1, 2, 3, ...)
    event_name = Column(String, nullable=False)  # Event name that triggers this step
    label = Column(String, nullable=True)  # Human-readable label for the step
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


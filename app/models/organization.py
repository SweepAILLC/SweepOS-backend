from sqlalchemy import Boolean, Column, Date, String, DateTime, Integer, Text
from sqlalchemy.dialects.postgresql import JSONB, UUID
import uuid
from datetime import datetime
from app.db.session import Base


class Organization(Base):
    __tablename__ = "organizations"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    name = Column(String, nullable=False)
    max_user_seats = Column(Integer, nullable=True)  # null = unlimited; positive = cap
    # Per-organization Fathom API key (Call Library / Intelligence). Admins/owners only.
    fathom_api_key = Column(Text, nullable=True)
    # Per-org Fathom webhook config (created via API using fathom_api_key).
    fathom_webhook_id = Column(Text, nullable=True)
    fathom_webhook_secret = Column(Text, nullable=True)
    fathom_webhook_url = Column(Text, nullable=True)
    # Offer ladder for org portal access: "consulting" | "dfy" | "retainer" | null
    # (see app/core/consulting.py). Legacy pro/core_consulting still accepted.
    consulting_tier = Column(String, nullable=True)
    # External booking link (Cal.com / Calendly) shown in the org portal
    booking_url = Column(Text, nullable=True)
    # Consulting / coaching program window (owner-set; shown on pipeline)
    program_start_date = Column(Date, nullable=True)
    program_end_date = Column(Date, nullable=True)
    # Public post-sales close survey link token (no login)
    close_form_token = Column(UUID(as_uuid=True), unique=True, nullable=True, index=True)
    # Public post-sale onboarding survey link token (no login) — one global
    # link per org, shown in the Resources tab, not minted per client.
    onboarding_survey_token = Column(UUID(as_uuid=True), unique=True, nullable=True, index=True)
    # Extensible notification prefs, e.g. {"funnel_leads": {...}}
    notification_settings = Column(JSONB, nullable=True)
    # Customizable multiple-choice options for the onboarding survey's Q5
    # (problem_to_solve) and Q10 (conversion_trigger), e.g.
    # {"problem_to_solve": ["Lead gen", "Sales process", ...], "conversion_trigger": [...]}
    onboarding_survey_options = Column(JSONB, nullable=True)
    # IANA tz name (e.g. "America/New_York") used to localize notification timestamps
    # (currently: Discord new_booking "When" field). Defaults to UTC when unset.
    timezone = Column(String(64), nullable=False, default="UTC", server_default="UTC")
    # Off by default; a human must opt the org in before any MCP agent can write
    # scorecard numbers (ad spend / scorecard override tools).
    mcp_scorecard_write_enabled = Column(Boolean, nullable=False, default=False, server_default="false")
    # New-org Intelligence setup modal. Existing rows got false from the migration's server
    # default; orgs created from now on get True here, so only new orgs see the modal.
    intelligence_setup_required = Column(Boolean, nullable=False, default=True, server_default="false")
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)


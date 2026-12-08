"""One Fathom account (API key + webhook) connected by one closer for one org."""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import Column, DateTime, ForeignKey, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import UUID

from app.db.session import Base


class FathomAccountConnection(Base):
    """
    A closer's own Fathom account, connected to one org.

    The same closer (and the same Fathom key) can have one row per org they work
    for; each row has its own webhook pointing at that org, so a call only lands
    in an org when it matches that org's team call events (see fathom_connections).
    The key and webhook secret are Fernet-encrypted before storage.
    """

    __tablename__ = "fathom_account_connections"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(
        UUID(as_uuid=True), ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True
    )
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    label = Column(String(120), nullable=True)
    api_key = Column(Text, nullable=False)  # encrypted
    webhook_id = Column(String(200), nullable=True)
    webhook_secret = Column(Text, nullable=True)  # encrypted
    webhook_url = Column(Text, nullable=True)
    last_error = Column(Text, nullable=True)
    last_call_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)

    __table_args__ = (UniqueConstraint("org_id", "user_id", name="uq_fathom_conn_org_user"),)

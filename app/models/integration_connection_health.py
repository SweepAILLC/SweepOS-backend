"""Per-org health of each integration connection.

One row per (org, provider, capability) that has ever failed with an error only
the org can fix: an expired or revoked key, or a key missing a permission.
Background jobs read it to stop retrying a broken connection every few minutes;
the app reads it to tell the org what to reconnect.

capability:
  "credentials" - the key itself is rejected; every job for that provider stops.
  "webhooks"    - the key works but can't register webhooks; polling continues.

Rows are cleared when the org saves new credentials (see the listeners at the
bottom), or marked ok again when a later attempt succeeds.
"""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import Column, DateTime, ForeignKey, String, Text, UniqueConstraint, event, inspect, text
from sqlalchemy.dialects.postgresql import UUID

from app.db.session import Base

STATUS_OK = "ok"
STATUS_NEEDS_RECONNECT = "needs_reconnect"

CAPABILITY_CREDENTIALS = "credentials"
CAPABILITY_WEBHOOKS = "webhooks"


class IntegrationConnectionHealth(Base):
    __tablename__ = "integration_connection_health"
    __table_args__ = (
        UniqueConstraint("org_id", "provider", "capability", name="uq_integration_health_org_provider_cap"),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(
        UUID(as_uuid=True), ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True
    )
    provider = Column(String(32), nullable=False)  # stripe, whop, calcom, calendly, composio, fathom
    capability = Column(String(16), nullable=False, default=CAPABILITY_CREDENTIALS)
    status = Column(String(24), nullable=False, default=STATUS_OK)
    last_error = Column(Text, nullable=True)
    broken_since = Column(DateTime, nullable=True)
    last_checked_at = Column(DateTime, nullable=True)
    last_ok_at = Column(DateTime, nullable=True)
    updated_at = Column(DateTime, nullable=False, default=datetime.utcnow)


def provider_key(provider) -> str:
    """Normalize an OAuthProvider (or string) to the provider name stored here."""
    raw = provider.value if hasattr(provider, "value") else str(provider)
    return raw.strip().lower()


_CLEAR_SQL = text(
    "DELETE FROM integration_connection_health WHERE org_id = :org_id AND provider = :provider"
)


def _clear_on_new_credentials(connection, org_id, provider: str) -> None:
    # Runs inside the flush that saves the new credentials, so it commits or
    # rolls back with them.
    if org_id is None:
        return
    connection.execute(_CLEAR_SQL, {"org_id": org_id, "provider": provider})
    if provider == "instagram":
        # Instagram syncs through the org's Composio key; a 403 there can come from
        # either side, so reconnecting Instagram also clears a Composio mark.
        connection.execute(_CLEAR_SQL, {"org_id": org_id, "provider": "composio"})


def _register_listeners() -> None:
    from app.models.oauth_token import OAuthToken
    from app.models.organization import Organization

    @event.listens_for(OAuthToken, "after_insert")
    def _token_inserted(mapper, connection, target):  # noqa: ARG001
        _clear_on_new_credentials(connection, target.org_id, provider_key(target.provider))

    @event.listens_for(OAuthToken, "after_update")
    def _token_updated(mapper, connection, target):  # noqa: ARG001
        state = inspect(target)
        changed = any(
            state.attrs[name].history.has_changes() for name in ("access_token", "refresh_token", "scope")
        )
        if changed:
            _clear_on_new_credentials(connection, target.org_id, provider_key(target.provider))

    @event.listens_for(Organization, "after_update")
    def _org_updated(mapper, connection, target):  # noqa: ARG001
        if inspect(target).attrs["fathom_api_key"].history.has_changes():
            _clear_on_new_credentials(connection, target.id, "fathom")


_register_listeners()

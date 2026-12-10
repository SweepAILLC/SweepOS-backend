"""
Track integration connections that only the org can fix, and stop hammering them.

Background jobs call, per org:

    if not integration_health.should_attempt(org_id, "stripe"):
        continue                      # broken and re-tested within the last day
    ... try the sync ...
    integration_health.record_success(org_id, "stripe")          # on success
    integration_health.record_failure(org_id, "stripe", err)     # on failure

record_failure only acts on errors the org has to fix (rejected or expired keys,
missing permissions). Timeouts, 5xx and our own bugs are left to the normal retry
loop. The first time a connection breaks it logs one warning and puts one
notification in the org's inbox; after that it stays quiet and re-tests once a
day. Saving new credentials clears the row (listeners in the model module).

Every function opens its own session and never raises, so health bookkeeping
can't break or roll back the caller's sync.
"""
from __future__ import annotations

import logging
import re
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.models.integration_connection_health import (
    CAPABILITY_CREDENTIALS,
    CAPABILITY_WEBHOOKS,
    STATUS_NEEDS_RECONNECT,
    STATUS_OK,
    IntegrationConnectionHealth,
    provider_key,
)

LOG = logging.getLogger(__name__)

# How long a broken connection is left alone before one more attempt.
RECHECK_AFTER = timedelta(hours=24)

SETTINGS_LINK = "/?tab=settings&section=integrations"

_PROVIDERS: Dict[str, Dict[str, str]] = {
    "stripe": {"label": "Stripe", "data": "payments and revenue"},
    "whop": {"label": "Whop", "data": "Whop payments"},
    "calcom": {"label": "Cal.com", "data": "bookings and check-ins"},
    "calendly": {"label": "Calendly", "data": "bookings and check-ins", "webhook_scope": "webhooks:write"},
    "composio": {"label": "Instagram (Composio)", "data": "Instagram posts and stats"},
    "fathom": {"label": "Fathom", "data": "call recordings and insights"},
}

_CREDENTIAL_ERRORS = re.compile(
    r"expired api key|invalid api key|api key (is )?(invalid|expired|revoked)|invalid_grant"
    r"|\b401\b|unauthori[sz]ed|token (has )?(expired|been revoked)|invalid[_ ]token|authentication ?error",
    re.IGNORECASE,
)
_PERMISSION_ERRORS = re.compile(
    r"\b403\b|forbidden|insufficient[_ ]scope|required_scopes|does not have the permissions|permission denied",
    re.IGNORECASE,
)
_SECRET_PATTERNS = (
    (re.compile(r"\b(sk|rk|pk)_(live|test)_[A-Za-z0-9*]+"), r"\1_\2_***"),
    (re.compile(r"(?i)bearer\s+\S+"), "Bearer ***"),
)


def _status_code(error: Any) -> Optional[int]:
    for attr in ("status_code", "http_status"):
        val = getattr(error, attr, None)
        if isinstance(val, int):
            return val
    resp = getattr(error, "response", None)
    val = getattr(resp, "status_code", None)
    return val if isinstance(val, int) else None


def classify_failure(error: Any, attempted: str = CAPABILITY_CREDENTIALS) -> Optional[str]:
    """
    Which capability an error breaks, or None if the org can't fix it.

    A rejected or expired key breaks "credentials". A permission error breaks
    whatever was being attempted: a webhook registration failing on scope means
    only webhooks are broken, while a sync failing on permission means the key
    can't do its main job.
    """
    if error is None:
        return None
    status = _status_code(error)
    message = str(error)
    if status == 401 or _CREDENTIAL_ERRORS.search(message):
        return CAPABILITY_CREDENTIALS
    if status == 403 or _PERMISSION_ERRORS.search(message):
        return CAPABILITY_WEBHOOKS if attempted == CAPABILITY_WEBHOOKS else CAPABILITY_CREDENTIALS
    return None


def _clean_error(error: Any) -> str:
    text = str(error) or error.__class__.__name__
    for pattern, repl in _SECRET_PATTERNS:
        text = pattern.sub(repl, text)
    return text[:500]


def _session():
    from app.db.session import SessionLocal

    return SessionLocal()


def should_attempt(org_id: uuid.UUID, provider: Any, capability: str = CAPABILITY_CREDENTIALS) -> bool:
    """
    False while the connection is marked broken and was re-tested within RECHECK_AFTER.
    A webhook attempt is also skipped when the credentials themselves are broken.
    When a broken connection is due its daily re-test, stamps it and returns True.
    """
    prov = provider_key(provider)
    caps = {CAPABILITY_CREDENTIALS, capability}
    db = _session()
    try:
        rows = (
            db.query(IntegrationConnectionHealth)
            .filter(
                IntegrationConnectionHealth.org_id == org_id,
                IntegrationConnectionHealth.provider == prov,
                IntegrationConnectionHealth.capability.in_(caps),
                IntegrationConnectionHealth.status == STATUS_NEEDS_RECONNECT,
            )
            .all()
        )
        if not rows:
            return True
        now = datetime.utcnow()
        if any(r.last_checked_at and now - r.last_checked_at < RECHECK_AFTER for r in rows):
            return False
        for r in rows:
            r.last_checked_at = now
        db.commit()
        LOG.info("integration_health: daily re-test org=%s provider=%s", org_id, prov)
        return True
    except Exception:
        LOG.warning("integration_health: should_attempt failed org=%s provider=%s", org_id, prov, exc_info=True)
        db.rollback()
        return True  # never block a sync because bookkeeping failed
    finally:
        db.close()


def record_failure(
    org_id: uuid.UUID, provider: Any, error: Any, *, attempted: str = CAPABILITY_CREDENTIALS
) -> bool:
    """
    Mark the connection broken if the error is one the org has to fix.
    Returns True when it was such an error (the caller can then log quietly).
    """
    capability = classify_failure(error, attempted)
    if capability is None:
        return False
    prov = provider_key(provider)
    message = _clean_error(error)
    now = datetime.utcnow()
    db = _session()
    newly_broken = False
    broken_since = now
    try:
        row = (
            db.query(IntegrationConnectionHealth)
            .filter(
                IntegrationConnectionHealth.org_id == org_id,
                IntegrationConnectionHealth.provider == prov,
                IntegrationConnectionHealth.capability == capability,
            )
            .with_for_update()
            .first()
        )
        if row is None:
            written = db.execute(
                pg_insert(IntegrationConnectionHealth.__table__)
                .values(
                    id=uuid.uuid4(),
                    org_id=org_id,
                    provider=prov,
                    capability=capability,
                    status=STATUS_NEEDS_RECONNECT,
                    last_error=message,
                    broken_since=now,
                    last_checked_at=now,
                    updated_at=now,
                )
                .on_conflict_do_nothing(constraint="uq_integration_health_org_provider_cap")
            ).rowcount
            newly_broken = bool(written)
        else:
            if row.status != STATUS_NEEDS_RECONNECT:
                newly_broken = True
                row.status = STATUS_NEEDS_RECONNECT
                row.broken_since = now
            broken_since = row.broken_since or now
            row.last_error = message
            row.last_checked_at = now
            row.updated_at = now
        db.commit()
    except Exception:
        LOG.warning("integration_health: record_failure failed org=%s provider=%s", org_id, prov, exc_info=True)
        db.rollback()
        return True
    finally:
        db.close()

    if newly_broken:
        LOG.warning(
            "integration_health: %s %s needs reconnect org=%s (pausing background retries; re-test daily): %s",
            prov,
            capability,
            org_id,
            message,
        )
        _notify_org(org_id, prov, capability, broken_since)
    return True


def record_success(org_id: uuid.UUID, provider: Any, capability: str = CAPABILITY_CREDENTIALS) -> None:
    """Clear a broken mark after a successful attempt (no-op when already healthy)."""
    prov = provider_key(provider)
    now = datetime.utcnow()
    db = _session()
    try:
        recovered = (
            db.query(IntegrationConnectionHealth)
            .filter(
                IntegrationConnectionHealth.org_id == org_id,
                IntegrationConnectionHealth.provider == prov,
                IntegrationConnectionHealth.capability == capability,
                IntegrationConnectionHealth.status != STATUS_OK,
            )
            .update(
                {
                    IntegrationConnectionHealth.status: STATUS_OK,
                    IntegrationConnectionHealth.broken_since: None,
                    IntegrationConnectionHealth.last_error: None,
                    IntegrationConnectionHealth.last_ok_at: now,
                    IntegrationConnectionHealth.updated_at: now,
                },
                synchronize_session=False,
            )
        )
        db.commit()
        if recovered:
            LOG.info("integration_health: %s %s recovered org=%s", prov, capability, org_id)
    except Exception:
        LOG.warning("integration_health: record_success failed org=%s provider=%s", org_id, prov, exc_info=True)
        db.rollback()
    finally:
        db.close()


def describe(provider: str, capability: str) -> Dict[str, str]:
    """Title and fix text shown to the org."""
    meta = _PROVIDERS.get(provider, {"label": provider.title(), "data": "data"})
    label = meta["label"]
    if capability == CAPABILITY_WEBHOOKS:
        scope = meta.get("webhook_scope")
        need = f" with the {scope} permission" if scope else " that can create webhooks"
        return {
            "label": label,
            "title": f"{label} can't send live updates",
            "fix": (
                f"{label} is connected, but its key can't register webhooks, so {meta['data']} "
                f"arrive every few minutes instead of instantly. Reconnect {label} with a key{need}."
            ),
        }
    return {
        "label": label,
        "title": f"{label} needs to be reconnected",
        "fix": (
            f"{label} rejected the saved connection (expired, revoked or missing permissions), so "
            f"{meta['data']} have stopped updating. Reconnect {label} in Settings → Integrations."
        ),
    }


def _notify_org(org_id: uuid.UUID, provider: str, capability: str, broken_since: datetime) -> None:
    from app.models.pipeline_notification import NotificationCategory
    from app.services.inbox_events import record_event

    text = describe(provider, capability)
    record_event(
        org_id,
        NotificationCategory.INTEGRATION,
        f"integration_{capability}"[:32],
        text["title"],
        body=text["fix"],
        priority="high" if capability == CAPABILITY_CREDENTIALS else "normal",
        link_url=SETTINGS_LINK,
        # One notification per break: a later break after a fix notifies again.
        dedupe_key=f"integration:{provider}:{capability}:{broken_since:%Y%m%dT%H%M%S}",
    )


def _row_out(r: IntegrationConnectionHealth) -> Dict[str, Any]:
    text = describe(r.provider, r.capability)
    return {
        "org_id": str(r.org_id),
        "provider": r.provider,
        "capability": r.capability,
        "label": text["label"],
        "title": text["title"],
        "fix": text["fix"],
        "last_error": r.last_error,
        "broken_since": r.broken_since.isoformat() if r.broken_since else None,
        "last_checked_at": r.last_checked_at.isoformat() if r.last_checked_at else None,
    }


def broken_for_org(db, org_id: uuid.UUID) -> List[Dict[str, Any]]:
    rows = (
        db.query(IntegrationConnectionHealth)
        .filter(
            IntegrationConnectionHealth.org_id == org_id,
            IntegrationConnectionHealth.status == STATUS_NEEDS_RECONNECT,
        )
        .order_by(IntegrationConnectionHealth.broken_since)
        .all()
    )
    return [_row_out(r) for r in rows]


def broken_across_orgs(db) -> List[Dict[str, Any]]:
    from app.models.organization import Organization

    rows = (
        db.query(IntegrationConnectionHealth, Organization.name)
        .join(Organization, Organization.id == IntegrationConnectionHealth.org_id)
        .filter(IntegrationConnectionHealth.status == STATUS_NEEDS_RECONNECT)
        .order_by(IntegrationConnectionHealth.broken_since)
        .all()
    )
    out = []
    for r, org_name in rows:
        item = _row_out(r)
        item["org_name"] = org_name
        out.append(item)
    return out

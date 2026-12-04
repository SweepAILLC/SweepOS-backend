"""Closeloop (AI DM setter) public stats client + per-org connection storage.

Closeloop exposes one unauthenticated endpoint per client dashboard:
`GET https://<sub>.closeloopdm.com/api/public/stats?from=YYYY-MM-DD&to=YYYY-MM-DD`
returning cumulative lead-cohort counts (leads created in the window, and where
they are now). There is no API key: the dashboard subdomain is the only credential.

SSRF: the org pastes a URL, but we never fetch it. We keep only the validated
subdomain label and rebuild the URL ourselves on a fixed host, with redirects off.

Storage mirrors GHL (app.services.ghl_client): one `oauth_tokens` row per org,
provider CLOSELOOP, encrypted subdomain in `access_token`, display host in
`account_id`. See docs/integrations/CLOSELOOP.md.
"""
from __future__ import annotations

import logging
import re
import uuid
from datetime import date
from typing import Any, Dict, Optional
from urllib.parse import urlsplit

import httpx
from sqlalchemy.orm import Session

from app.core.encryption import decrypt_token, encrypt_token
from app.models.oauth_token import OAuthProvider, OAuthToken

LOG = logging.getLogger(__name__)

CLOSELOOP_DOMAIN = "closeloopdm.com"
CLOSELOOP_STATS_PATH = "/api/public/stats"
_REQUEST_TIMEOUT = httpx.Timeout(10.0, connect=5.0)
_MAX_RESPONSE_BYTES = 64 * 1024
# One DNS label: 1-63 chars, letters/digits/hyphen, no leading/trailing hyphen.
_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")

COUNT_KEYS = ("total_leads", "ai_active", "handed_off", "invited", "booked", "showed_up", "conversations")


class CloseloopConfigError(Exception):
    """The pasted dashboard URL is not a valid Closeloop dashboard."""


class CloseloopApiError(Exception):
    def __init__(self, message: str, *, status_code: Optional[int] = None):
        super().__init__(message)
        self.status_code = status_code


def parse_dashboard_subdomain(raw: str) -> str:
    """Reduce any paste to the dashboard subdomain label, or raise CloseloopConfigError.

    Accepts `knight`, `knight.closeloopdm.com`, `https://knight.closeloopdm.com/...`.
    Rejects other hosts (incl. look-alikes such as closeloopdm.com.evil.io), userinfo,
    ports, nested subdomains and non-http(s) schemes.
    """
    text = (raw or "").strip().lower()
    if not text:
        raise CloseloopConfigError("Closeloop dashboard URL is required")
    if any(ch.isspace() for ch in text):
        raise CloseloopConfigError("Closeloop dashboard URL must not contain spaces")

    if "://" not in text:
        if _LABEL_RE.match(text):
            return text
        text = "https://" + text
    try:
        parts = urlsplit(text)
        port = parts.port
    except ValueError as e:
        raise CloseloopConfigError("Not a valid URL") from e
    if parts.scheme not in ("http", "https"):
        raise CloseloopConfigError("Closeloop dashboard URL must start with https://")
    if parts.username is not None or parts.password is not None or "@" in parts.netloc:
        raise CloseloopConfigError("Closeloop dashboard URL must not contain credentials")
    if port is not None:
        raise CloseloopConfigError("Closeloop dashboard URL must not include a port")

    host = (parts.hostname or "").rstrip(".")
    suffix = "." + CLOSELOOP_DOMAIN
    if not host.endswith(suffix):
        raise CloseloopConfigError(f"Closeloop dashboard URL must be a {CLOSELOOP_DOMAIN} address")
    label = host[: -len(suffix)]
    if not _LABEL_RE.match(label):
        raise CloseloopConfigError(f"Closeloop dashboard URL must look like https://<name>.{CLOSELOOP_DOMAIN}")
    return label


def dashboard_host(subdomain: str) -> str:
    return f"{subdomain}.{CLOSELOOP_DOMAIN}"


def stats_url(subdomain: str) -> str:
    if not _LABEL_RE.match(subdomain or ""):
        raise CloseloopConfigError("Invalid Closeloop subdomain")
    return f"https://{dashboard_host(subdomain)}{CLOSELOOP_STATS_PATH}"


def _as_count(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise CloseloopApiError("Closeloop returned an unexpected stats shape")
    return max(0, int(value))


def parse_stats_payload(data: Any) -> Dict[str, Any]:
    """Validate the stats JSON; return the counts + lead_quality. Raises CloseloopApiError."""
    if not isinstance(data, dict):
        raise CloseloopApiError("Closeloop returned an unexpected stats shape")
    if "error" in data and not all(k in data for k in COUNT_KEYS):
        raise CloseloopApiError(f"Closeloop rejected the request: {str(data.get('error'))[:200]}")
    missing = [k for k in COUNT_KEYS if k not in data]
    if missing:
        raise CloseloopApiError("Closeloop stats response is missing " + ", ".join(missing))
    out: Dict[str, Any] = {k: _as_count(data[k]) for k in COUNT_KEYS}
    quality = data.get("lead_quality")
    out["lead_quality"] = float(quality) if isinstance(quality, (int, float)) and not isinstance(quality, bool) else None
    return out


def fetch_stats(
    subdomain: str,
    *,
    start: Optional[date] = None,
    end: Optional[date] = None,
    client: Optional[httpx.Client] = None,
) -> Dict[str, Any]:
    """GET the stats for an inclusive day window (both None = all time)."""
    params: Dict[str, str] = {}
    if start is not None:
        params["from"] = start.isoformat()
    if end is not None:
        params["to"] = end.isoformat()
    url = stats_url(subdomain)
    try:
        if client is None:
            with httpx.Client(timeout=_REQUEST_TIMEOUT, follow_redirects=False) as c:
                resp = c.get(url, params=params, headers={"Accept": "application/json"})
        else:
            resp = client.get(url, params=params, headers={"Accept": "application/json"})
    except httpx.HTTPError as e:
        raise CloseloopApiError(f"Could not reach Closeloop: {type(e).__name__}") from e

    if resp.status_code != 200:
        raise CloseloopApiError(f"Closeloop returned HTTP {resp.status_code}", status_code=resp.status_code)
    if len(resp.content) > _MAX_RESPONSE_BYTES:
        raise CloseloopApiError("Closeloop response too large")
    try:
        data = resp.json()
    except ValueError as e:
        raise CloseloopApiError("Closeloop returned non-JSON") from e
    return parse_stats_payload(data)


def fetch_day(subdomain: str, day: date, *, client: Optional[httpx.Client] = None) -> Dict[str, Any]:
    return fetch_stats(subdomain, start=day, end=day, client=client)


# ---------------------------------------------------------------------------
# Connection storage (oauth_tokens, provider CLOSELOOP)
# ---------------------------------------------------------------------------


def get_closeloop_token(db: Session, org_id: uuid.UUID) -> Optional[OAuthToken]:
    return (
        db.query(OAuthToken)
        .filter(OAuthToken.provider == OAuthProvider.CLOSELOOP, OAuthToken.org_id == org_id)
        .first()
    )


def token_subdomain(row: OAuthToken) -> str:
    return decrypt_token(row.access_token)


def upsert_closeloop_connection(db: Session, org_id: uuid.UUID, subdomain: str) -> OAuthToken:
    """Store (or replace) the org's dashboard subdomain. Caller verifies it first."""
    if not _LABEL_RE.match(subdomain or ""):
        raise CloseloopConfigError("Invalid Closeloop subdomain")
    enc = encrypt_token(subdomain)
    row = get_closeloop_token(db, org_id)
    if row is None:
        row = OAuthToken(
            org_id=org_id,
            provider=OAuthProvider.CLOSELOOP,
            account_id=dashboard_host(subdomain),
            access_token=enc,
        )
        db.add(row)
    else:
        if row.account_id != dashboard_host(subdomain):
            # A different dashboard: its history must be re-pulled from scratch.
            row.last_sync_at = None
        row.access_token = enc
        row.account_id = dashboard_host(subdomain)
    db.commit()
    db.refresh(row)
    return row


# A token whose decrypted value starts with this is a SWEEP Setter (partner API)
# client: `partner:<client_id>`. Otherwise the value is a public-dashboard subdomain.
PARTNER_SOURCE_PREFIX = "partner:"


def partner_client_id_from_source(source: str) -> Optional[int]:
    if not source.startswith(PARTNER_SOURCE_PREFIX):
        return None
    try:
        return int(source[len(PARTNER_SOURCE_PREFIX):])
    except ValueError:
        return None


def upsert_partner_connection(db: Session, org_id: uuid.UUID, client_id: int, host: str) -> OAuthToken:
    """Point the org's Closeloop KPI sync at its SWEEP Setter partner client.

    Replaces any public-dashboard connection (one Closeloop source per org).
    """
    source = f"{PARTNER_SOURCE_PREFIX}{int(client_id)}"
    row = get_closeloop_token(db, org_id)
    if row is None:
        row = OAuthToken(
            org_id=org_id,
            provider=OAuthProvider.CLOSELOOP,
            account_id=host,
            access_token=encrypt_token(source),
        )
        db.add(row)
    else:
        if decrypt_token(row.access_token) != source:
            row.last_sync_at = None
        row.access_token = encrypt_token(source)
        row.account_id = host
    db.commit()
    db.refresh(row)
    return row


def delete_closeloop_connection(db: Session, org_id: uuid.UUID) -> bool:
    row = get_closeloop_token(db, org_id)
    if row is None:
        return False
    db.delete(row)
    db.commit()
    return True

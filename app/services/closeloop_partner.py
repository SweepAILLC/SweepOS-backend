"""Closeloop partner API (white-label) client — powers SWEEP Setter.

Base URL `https://partners.closeloopdm.com/api/v1`, `Authorization: Bearer <key>`,
JSON in and out. The key is a platform secret (settings.CLOSELOOP_PARTNER_API_KEY),
never per org and never sent to the browser. Errors come back as {"error": "..."}
with 400/401/404/409/429. See docs/integrations/SWEEP_SETTER.md.
"""
from __future__ import annotations

import logging
from datetime import date
from typing import Any, Dict, Optional

import httpx

from app.core.config import settings
from app.services.closeloop_client import COUNT_KEYS, CloseloopApiError

LOG = logging.getLogger(__name__)

_TIMEOUT = httpx.Timeout(15.0, connect=5.0)
_MAX_RESPONSE_BYTES = 256 * 1024
# Stage counts the dashboard shows. Closeloop's public stats lack `closed`; the partner
# stats may carry it. Missing keys read as 0.
PARTNER_COUNT_KEYS = COUNT_KEYS + ("closed",)


class PartnerNotConfiguredError(Exception):
    """CLOSELOOP_PARTNER_API_KEY is not set."""


def is_configured() -> bool:
    return bool((settings.CLOSELOOP_PARTNER_API_KEY or "").strip())


def _base_url() -> str:
    return (settings.CLOSELOOP_PARTNER_BASE_URL or "https://partners.closeloopdm.com/api/v1").rstrip("/")


def _request(
    method: str,
    path: str,
    *,
    json: Optional[Dict[str, Any]] = None,
    params: Optional[Dict[str, str]] = None,
    client: Optional[httpx.Client] = None,
) -> Dict[str, Any]:
    key = (settings.CLOSELOOP_PARTNER_API_KEY or "").strip()
    if not key:
        raise PartnerNotConfiguredError("CLOSELOOP_PARTNER_API_KEY is not set")
    headers = {"Authorization": f"Bearer {key}", "Accept": "application/json"}
    url = f"{_base_url()}{path}"
    try:
        if client is None:
            with httpx.Client(timeout=_TIMEOUT, follow_redirects=False) as c:
                resp = c.request(method, url, json=json, params=params, headers=headers)
        else:
            resp = client.request(method, url, json=json, params=params, headers=headers)
    except httpx.HTTPError as e:
        raise CloseloopApiError(f"Could not reach Closeloop partner API: {type(e).__name__}") from e

    if len(resp.content) > _MAX_RESPONSE_BYTES:
        raise CloseloopApiError("Closeloop partner response too large")
    data: Any = None
    if resp.content:
        try:
            data = resp.json()
        except ValueError:
            data = None
    if resp.status_code >= 400:
        msg = data.get("error") if isinstance(data, dict) else None
        raise CloseloopApiError(
            f"Closeloop partner API {resp.status_code}: {str(msg or 'request failed')[:200]}",
            status_code=resp.status_code,
        )
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise CloseloopApiError("Closeloop partner API returned an unexpected shape")
    return data


def _client_obj(data: Dict[str, Any]) -> Dict[str, Any]:
    return data["client"] if isinstance(data.get("client"), dict) else data


def create_client(
    *, slug: str, bot_name: str, customer_email: Optional[str], customer_name: Optional[str]
) -> Dict[str, Any]:
    """POST /clients. Idempotent per slug (same slug returns the same client). Returns the client."""
    body: Dict[str, Any] = {"slug": slug, "bot_name": bot_name}
    if customer_email:
        body["customer_email"] = customer_email
    if customer_name:
        body["customer_name"] = customer_name
    return _client_obj(_request("POST", "/clients", json=body))


def get_client(client_id: int) -> Dict[str, Any]:
    return _client_obj(_request("GET", f"/clients/{int(client_id)}"))


def pause_client(client_id: int) -> Dict[str, Any]:
    return _request("POST", f"/clients/{int(client_id)}/pause")


def resume_client(client_id: int) -> Dict[str, Any]:
    return _request("POST", f"/clients/{int(client_id)}/resume")


def delete_client(client_id: int) -> Dict[str, Any]:
    return _request("DELETE", f"/clients/{int(client_id)}")


def _link_from(data: Dict[str, Any], *keys: str) -> Optional[str]:
    for k in ("url", "link", *keys):
        if isinstance(data.get(k), str) and data[k].startswith("https://"):
            return data[k]
    return None


def setup_link(client_id: int) -> Optional[str]:
    """POST /clients/<id>/setup-link: a new 7-day first sign-in link for the customer."""
    return _link_from(_request("POST", f"/clients/{int(client_id)}/setup-link"), "setup_link", "setup_url")


def login_link(client_id: int) -> Optional[str]:
    """POST /clients/<id>/login-link: a 2-minute link straight into the client's dashboard."""
    return _link_from(_request("POST", f"/clients/{int(client_id)}/login-link"), "login_link", "login_url")


def _counts_dict(data: Dict[str, Any]) -> Dict[str, Any]:
    for k in ("stats", "data"):
        if isinstance(data.get(k), dict):
            return data[k]
    return data


def parse_partner_stats(data: Dict[str, Any]) -> Dict[str, Any]:
    src = _counts_dict(data)
    if "total_leads" not in src:
        raise CloseloopApiError("Closeloop partner stats response is missing total_leads")
    out: Dict[str, Any] = {}
    for k in PARTNER_COUNT_KEYS:
        v = src.get(k)
        out[k] = max(0, int(v)) if isinstance(v, (int, float)) and not isinstance(v, bool) else 0
    q = src.get("lead_quality")
    out["lead_quality"] = float(q) if isinstance(q, (int, float)) and not isinstance(q, bool) else None
    usage = src.get("ai_usage") if isinstance(src.get("ai_usage"), dict) else data.get("ai_usage")
    out["ai_usage"] = parse_ai_usage(usage)
    return out


AI_USAGE_COUNT_KEYS = ("calls", "input_tokens", "output_tokens", "cache_write_tokens", "cache_read_tokens")


def _num(v: Any) -> Optional[float]:
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def parse_ai_usage(raw: Any) -> Optional[Dict[str, Any]]:
    """`ai_usage` block: call/token counts + estimated_cost_usd. None when absent."""
    if not isinstance(raw, dict):
        return None
    out: Dict[str, Any] = {k: max(0, int(_num(raw.get(k)) or 0)) for k in AI_USAGE_COUNT_KEYS}
    cost = _num(raw.get("estimated_cost_usd"))
    out["estimated_cost_usd"] = round(max(0.0, cost), 4) if cost is not None else None
    return out


def get_stats(client_id: int, *, start: Optional[date] = None, end: Optional[date] = None) -> Dict[str, Any]:
    """GET /clients/<id>/stats for an inclusive window (both None = all time)."""
    params: Dict[str, str] = {}
    if start is not None:
        params["from"] = start.isoformat()
    if end is not None:
        params["to"] = end.isoformat()
    return parse_partner_stats(_request("GET", f"/clients/{int(client_id)}/stats", params=params))

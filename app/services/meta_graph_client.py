"""Direct Meta Graph API client for Instagram DM messaging.

Separate from composio_client.py / instagram_sync_service.py, which talk to
Instagram through Composio's managed app for content/insights only. This talks
directly to Meta using Sweep's own app (Facebook Login for Business) because
DM read/send requires `instagram_manage_messages`, an Advanced Access
permission that Composio's managed grant does not cover.

See docs/features/INSTAGRAM_DM_TRACKING_PRD.md for the full design and
docs/integrations/INSTAGRAM_DM_SETUP.md for the setup walkthrough.
"""
from __future__ import annotations

import hashlib
import hmac
import logging
from typing import Any, Dict, List, Optional
from urllib.parse import urlencode

import httpx

from app.core.config import settings

logger = logging.getLogger(__name__)

_GRAPH_BASE = "https://graph.facebook.com"


class MetaGraphError(Exception):
    def __init__(self, message: str, *, raw: Any = None):
        super().__init__(message)
        self.raw = raw


def _graph_version() -> str:
    return (getattr(settings, "META_GRAPH_API_VERSION", None) or "v26.0").strip()


def _require_app_credentials() -> tuple[str, str]:
    app_id = (getattr(settings, "META_APP_ID", None) or "").strip()
    app_secret = (getattr(settings, "META_APP_SECRET", None) or "").strip()
    if not app_id or not app_secret:
        raise MetaGraphError(
            "META_APP_ID / META_APP_SECRET are not set — add them to backend/.env "
            "from your Meta app's dashboard (Settings → Basic)."
        )
    return app_id, app_secret


def build_oauth_dialog_url(*, redirect_uri: str, state: str) -> str:
    """Facebook Login for Business dialog URL. `state` carries the org_id.

    Requests a broad permission set up front (not just DM messaging) so this
    one connection can also cover future content-publishing/insights/comments
    features — the intent being this eventually replaces the Composio-managed
    Instagram connection in instagram.py, not just the DM tracking use case.
    Meta's dialog silently drops any scope not added to the app's own
    Permissions and features page, so this is safe to request as a superset.
    """
    app_id, _ = _require_app_credentials()
    scopes = [
        "instagram_basic",
        "instagram_manage_messages",
        "pages_show_list",
        "pages_messaging",
        "pages_manage_metadata",
        "pages_read_engagement",
        "business_management",
        "ads_management",
        "catalog_management",
        "instagram_content_publishing",
        "instagram_manage_comments",
        "instagram_manage_insights",
        "instagram_manage_events",
        "instagram_manage_upcoming_events",
        "instagram_shopping_tag_products",
        "instagram_branded_content_brand",
        "instagram_branded_content_creator",
        "instagram_branded_content_ads_brand",
    ]
    params = {
        "client_id": app_id,
        "redirect_uri": redirect_uri,
        "state": state,
        "scope": ",".join(scopes),
        "response_type": "code",
    }
    return f"https://www.facebook.com/{_graph_version()}/dialog/oauth?{urlencode(params)}"


def _get(path: str, params: Dict[str, Any]) -> Dict[str, Any]:
    url = f"{_GRAPH_BASE}/{_graph_version()}/{path.lstrip('/')}"
    try:
        resp = httpx.get(url, params=params, timeout=20.0)
    except httpx.HTTPError as e:
        raise MetaGraphError(f"Meta Graph API request failed: {e}") from e
    data = resp.json() if resp.content else {}
    if resp.status_code >= 400:
        err = data.get("error") if isinstance(data, dict) else None
        msg = (err or {}).get("message") if isinstance(err, dict) else str(data)
        raise MetaGraphError(f"Meta Graph API error: {msg}", raw=data)
    return data


def _post(path: str, params: Dict[str, Any]) -> Dict[str, Any]:
    url = f"{_GRAPH_BASE}/{_graph_version()}/{path.lstrip('/')}"
    try:
        resp = httpx.post(url, params=params, timeout=20.0)
    except httpx.HTTPError as e:
        raise MetaGraphError(f"Meta Graph API request failed: {e}") from e
    data = resp.json() if resp.content else {}
    if resp.status_code >= 400:
        err = data.get("error") if isinstance(data, dict) else None
        msg = (err or {}).get("message") if isinstance(err, dict) else str(data)
        raise MetaGraphError(f"Meta Graph API error: {msg}", raw=data)
    return data


def exchange_code_for_user_token(*, code: str, redirect_uri: str) -> str:
    """Step 1: short-lived user access token from the OAuth `code`."""
    app_id, app_secret = _require_app_credentials()
    data = _get(
        "oauth/access_token",
        {
            "client_id": app_id,
            "client_secret": app_secret,
            "redirect_uri": redirect_uri,
            "code": code,
        },
    )
    token = data.get("access_token")
    if not token:
        raise MetaGraphError("No access_token in Meta's code-exchange response", raw=data)
    return token


def exchange_long_lived_user_token(short_token: str) -> str:
    """Step 2: short-lived (≈1-2h) user token → long-lived (≈60 day) user token."""
    app_id, app_secret = _require_app_credentials()
    data = _get(
        "oauth/access_token",
        {
            "grant_type": "fb_exchange_token",
            "client_id": app_id,
            "client_secret": app_secret,
            "fb_exchange_token": short_token,
        },
    )
    token = data.get("access_token")
    if not token:
        raise MetaGraphError("No access_token in Meta's token-exchange response", raw=data)
    return token


def list_pages_with_tokens(user_token: str) -> List[Dict[str, Any]]:
    """Pages the authorizing user manages, each with its own (non-expiring-ish,
    inherits the long-lived user token's life) page access token."""
    data = _get("me/accounts", {"access_token": user_token})
    pages = data.get("data")
    return pages if isinstance(pages, list) else []


def get_instagram_business_account(page_id: str, page_token: str) -> Optional[Dict[str, Any]]:
    """IG professional-account id + username linked to a Facebook Page, or None if unlinked."""
    data = _get(
        page_id,
        {"fields": "instagram_business_account{id,username}", "access_token": page_token},
    )
    iba = data.get("instagram_business_account")
    return iba if isinstance(iba, dict) else None


def subscribe_page_to_messaging(page_id: str, page_token: str) -> Dict[str, Any]:
    """Subscribe the app to this Page's `messages` webhook field.

    Required once per Page before Meta will deliver any DM webhook events to
    the app's callback URL (configured separately in the Meta dashboard).
    """
    subscribed_fields = ",".join(
        [
            "messages",
            "messaging_postbacks",
            "messaging_optins",
            "messaging_referral",
            "messaging_seen",
            "message_reactions",
            "messaging_handover",
        ]
    )
    return _post(
        f"{page_id}/subscribed_apps",
        {"subscribed_fields": subscribed_fields, "access_token": page_token},
    )


def verify_webhook_signature(raw_body: bytes, signature_header: Optional[str]) -> bool:
    """Verify Meta's `X-Hub-Signature-256: sha256=<hmac>` header against the raw body."""
    app_secret = (getattr(settings, "META_APP_SECRET", None) or "").strip()
    if not app_secret:
        # Production never accepts an unsigned delivery; local dev may run without the secret.
        if (getattr(settings, "ENVIRONMENT", "") or "").lower() == "production":
            logger.error("META_APP_SECRET unset in production: rejecting webhook")
            return False
        logger.warning("META_APP_SECRET unset: skipping webhook signature verification (dev only)")
        return True
    if not signature_header or not signature_header.startswith("sha256="):
        return False
    expected = hmac.new(app_secret.encode(), raw_body, hashlib.sha256).hexdigest()
    provided = signature_header.split("=", 1)[1].strip()
    return hmac.compare_digest(expected, provided)

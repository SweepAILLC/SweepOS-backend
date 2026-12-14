"""Instagram API with Instagram Login — direct graph.instagram.com client.

https://developers.facebook.com/documentation/instagram-platform/instagram-api-with-instagram-login

This is a different login/permission model than meta_graph_client.py (Facebook
Login for Business, Page-scoped, graph.facebook.com). Instagram API with
Instagram Login authenticates the Instagram professional account directly —
no linked Facebook Page required — and calls graph.instagram.com using
permissions named instagram_business_basic / instagram_business_manage_messages
(NOT instagram_manage_messages / pages_messaging, which belong to the other
flow). This is the path actually configured on Sweep's Meta app today: DM
messaging added as a use case, a test user added, and a token generated
directly from the app dashboard's "Instagram API setup with Instagram Login"
screen rather than through an OAuth redirect.

Webhook signature verification (X-Hub-Signature-256) is shared with the other
flow — see meta_graph_client.verify_webhook_signature — because it only
depends on the app secret, not the login method.

Rate limiting / compliance:
- Self-throttled in app.api.instagram_dm (check_sliding_window) before any
  call reaches here, independent of whatever Meta's actual platform rate
  limit is at a given moment — avoids tripping Meta's abuse detection while
  the app is in Development mode under review.
- Meta's X-App-Usage / X-Business-Use-Case-Usage response headers are parsed
  and logged; if either reports >80% utilization we log a warning so it's
  visible before Meta itself starts throttling.
- 429 / application-request-limit error codes get one bounded retry honoring
  Retry-After, mirroring the existing pattern in discord_notify.py.
- Tokens are only ever read from the encrypted oauth_tokens column at the
  call site — this module takes a token as a parameter and never persists,
  logs, or echoes it.

See docs/features/INSTAGRAM_DM_TRACKING_PRD.md and
docs/integrations/INSTAGRAM_DM_SETUP.md.
"""
from __future__ import annotations

import json
import logging
import time
from typing import Any, Dict, List, Optional
from urllib.parse import urlencode

import httpx

from app.services.meta_graph_client import INBOX_WEBHOOK_FIELDS

from app.core.config import settings

logger = logging.getLogger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)

_GRAPH_BASE = "https://graph.instagram.com"
_OAUTH_AUTHORIZE_BASE = "https://www.instagram.com/oauth/authorize"
_OAUTH_TOKEN_URL = "https://api.instagram.com/oauth/access_token"
OAUTH_SCOPES = "instagram_business_basic,instagram_business_manage_messages,instagram_business_manage_insights"


class InstagramLoginError(Exception):
    def __init__(self, message: str, *, raw: Any = None, status_code: Optional[int] = None):
        super().__init__(message)
        self.raw = raw
        self.status_code = status_code


def _graph_version() -> str:
    return (getattr(settings, "META_GRAPH_API_VERSION", None) or "v26.0").strip()


def _require_app_id() -> str:
    # Instagram Login has its own App ID, distinct from META_APP_ID (Facebook Login
    # for Business) — Meta's migration guide: don't mix them. Falls back to
    # META_APP_ID for orgs that haven't split the two yet.
    app_id = (
        (getattr(settings, "INSTAGRAM_APP_ID", None) or getattr(settings, "META_APP_ID", None) or "").strip()
    )
    if not app_id:
        raise InstagramLoginError(
            "INSTAGRAM_APP_ID (or META_APP_ID) is not set — required to build the Instagram Login OAuth dialog."
        )
    return app_id


def _require_app_secret() -> str:
    app_secret = (
        (getattr(settings, "INSTAGRAM_APP_SECRET", None) or getattr(settings, "META_APP_SECRET", None) or "").strip()
    )
    if not app_secret:
        raise InstagramLoginError(
            "INSTAGRAM_APP_SECRET (or META_APP_SECRET) is not set — required to exchange/refresh Instagram Login tokens."
        )
    return app_secret


def _max_retries() -> int:
    return max(0, int(getattr(settings, "INSTAGRAM_DM_GRAPH_MAX_RETRIES", 2) or 0))


def _log_usage_headers(resp: httpx.Response) -> None:
    for header in ("x-app-usage", "x-business-use-case-usage"):
        raw = resp.headers.get(header)
        if not raw:
            continue
        try:
            parsed = json.loads(raw)
        except Exception:
            continue
        # x-app-usage: {"call_count": N, "total_time": N, "total_cputime": N} (percent of cap)
        # x-business-use-case-usage: {"<id>": [{"call_count": N, ...}]}
        values = parsed.values() if isinstance(parsed, dict) else []
        flat: List[Dict[str, Any]] = []
        for v in values:
            if isinstance(v, dict):
                flat.append(v)
            elif isinstance(v, list):
                flat.extend(x for x in v if isinstance(x, dict))
        if isinstance(parsed, dict) and "call_count" in parsed:
            flat.append(parsed)
        for entry in flat:
            pct = max(entry.get("call_count", 0), entry.get("total_time", 0), entry.get("total_cputime", 0))
            if pct >= 80:
                logger.warning("instagram_login_client: %s at %s%% of Meta's rate cap", header, pct)


def _request(method: str, url: str, *, params: Dict[str, Any]) -> Dict[str, Any]:
    from app.services.meta_graph_client import BUC_THROTTLE_CODES, THROTTLE_CODES, _json

    params = dict(params)
    headers: Dict[str, str] = {}
    # Token-exchange endpoints take the token being exchanged as a parameter.
    is_exchange = url.rstrip("/").endswith(("/access_token", "/refresh_access_token"))
    token = None if is_exchange else params.pop("access_token", None)
    if token:
        # Header, not query string: tokens never appear in URLs or access logs.
        headers["Authorization"] = f"Bearer {token}"
    from app.services import meta_rate_guard as guard

    key = guard.account_key(token)
    wait = guard.blocked_for(key)
    if wait > 0:
        # Meta: keep calling while throttled and the block grows. Fail fast instead.
        raise InstagramLoginError(
            f"Instagram rate limit reached for this account; try again in about {int(wait // 60) + 1} min.",
            status_code=429,
        )
    if "/conversations" in url and not guard.pace_conversations(key):
        raise InstagramLoginError("Instagram rate limit reached for this account; try again shortly.", status_code=429)
    attempt = 0
    while True:
        try:
            if method in ("GET", "DELETE"):
                resp = httpx.request(method, url, params=params, headers=headers, timeout=20.0)
            else:
                resp = httpx.request(method, url, data=params, headers=headers, timeout=20.0)
        except httpx.HTTPError as e:
            raise InstagramLoginError(f"Instagram Graph API request failed: {type(e).__name__}") from e

        _log_usage_headers(resp)
        data = _json(resp)
        code = (data.get("error") or {}).get("code") if isinstance(data.get("error"), dict) else None
        guard.record_response(key, resp.headers, code)
        if code in BUC_THROTTLE_CODES or code in guard.ACCOUNT_THROTTLE_CODES or code in guard.APP_THROTTLE_CODES:
            raise InstagramLoginError(
                "Instagram rate limit reached for this account; try again later.",
                raw=data,
                status_code=resp.status_code,
            )

        if resp.status_code == 429 or code in THROTTLE_CODES:
            if attempt >= _max_retries():
                err = (data.get("error") or {}) if isinstance(data, dict) else {}
                raise InstagramLoginError(
                    f"Instagram Graph API rate limited: {err.get('message') or resp.status_code}",
                    raw=data,
                    status_code=resp.status_code,
                )
            retry_after = 1.0
            try:
                retry_after = float(resp.headers.get("retry-after", 1.0))
            except (TypeError, ValueError):
                pass
            logger.warning("instagram_login_client: rate limited, retrying in %.1fs", retry_after)
            time.sleep(min(max(retry_after, 0.5), 10.0))
            attempt += 1
            continue

        if resp.status_code >= 400:
            err = data.get("error") if isinstance(data, dict) else None
            msg = (err or {}).get("message") if isinstance(err, dict) else str(data)
            raise InstagramLoginError(
                f"Instagram Graph API error: {msg}", raw=data, status_code=resp.status_code
            )
        return data


def _get(path: str, params: Dict[str, Any]) -> Dict[str, Any]:
    url = f"{_GRAPH_BASE}/{path.lstrip('/')}"
    return _request("GET", url, params=params)


def get_profile(access_token: str) -> Dict[str, Any]:
    """GET /me — resolves the IG-scoped user id + username for this token."""
    return _get("me", {"fields": "user_id,username,account_type", "access_token": access_token})


def build_authorize_url(redirect_uri: str, state: str) -> str:
    """Build the www.instagram.com/oauth/authorize dialog URL (Instagram Login OAuth).

    Distinct from Facebook Login for Business's dialog in meta_graph_client.py —
    this one authenticates the Instagram professional account directly, no Page
    required, and the redirect lands the user back with a `code` param.
    """
    app_id = _require_app_id()
    params = {
        "client_id": app_id,
        "redirect_uri": redirect_uri,
        "response_type": "code",
        "scope": OAUTH_SCOPES,
        "state": state,
    }
    return f"{_OAUTH_AUTHORIZE_BASE}?{urlencode(params)}"


def exchange_code_for_token(code: str, redirect_uri: str) -> Dict[str, Any]:
    """POST api.instagram.com/oauth/access_token — authorization code → short-lived token.

    Note this is api.instagram.com, not graph.instagram.com — Meta's Instagram
    Login code-exchange step uses a different host than every other call in
    this module. Returns {access_token, user_id, permissions} on success.
    """
    app_id = _require_app_id()
    app_secret = _require_app_secret()
    try:
        resp = httpx.post(
            _OAUTH_TOKEN_URL,
            data={
                "client_id": app_id,
                "client_secret": app_secret,
                "grant_type": "authorization_code",
                "redirect_uri": redirect_uri,
                "code": code,
            },
            timeout=20.0,
        )
    except httpx.HTTPError as e:
        raise InstagramLoginError(f"Instagram OAuth code exchange failed: {e}") from e

    data = resp.json() if resp.content else {}
    if resp.status_code >= 400:
        err = data.get("error_message") or data.get("error_type") or str(data)
        raise InstagramLoginError(f"Instagram OAuth code exchange error: {err}", raw=data, status_code=resp.status_code)
    return data


def exchange_long_lived_token(short_token: str) -> Dict[str, Any]:
    """Short-lived (~1h) Instagram Login token → long-lived (~60 day) token.

    Tokens generated directly from the app dashboard's "Generate token" button
    are already long-lived, so this is best-effort — callers should fall back
    to using the original token if this fails.
    """
    app_secret = _require_app_secret()
    return _get(
        "access_token",
        {
            "grant_type": "ig_exchange_token",
            "client_secret": app_secret,
            "access_token": short_token,
        },
    )


def refresh_long_lived_token(long_token: str) -> Dict[str, Any]:
    """Refresh a long-lived token before it expires (must be ≥24h old, Meta-side rule)."""
    return _get("refresh_access_token", {"grant_type": "ig_refresh_token", "access_token": long_token})


def subscribe_to_webhooks(ig_user_id: str, access_token: str) -> Dict[str, Any]:
    """POST /{ig-user-id}/subscribed_apps?subscribed_fields=messages.

    Instagram Login has no Page to subscribe through (unlike Facebook Login
    for Business's per-Page subscribed_apps call in meta_graph_client.py) —
    the IG-scoped account itself must be subscribed, once, using its own
    token, or Meta will never deliver DM webhook events for it.
    """
    subscribed_fields = ",".join(INBOX_WEBHOOK_FIELDS)
    url = f"{_GRAPH_BASE}/{ig_user_id}/subscribed_apps"
    return _request(
        "POST", url, params={"subscribed_fields": subscribed_fields, "access_token": access_token}
    )


def unsubscribe_from_webhooks(ig_user_id: str, access_token: str) -> Dict[str, Any]:
    """DELETE /{ig-user-id}/subscribed_apps: stop this account's webhooks reaching the app."""
    return _request("DELETE", f"{_GRAPH_BASE}/{ig_user_id}/subscribed_apps", params={"access_token": access_token})


def list_conversations(
    ig_user_id: str, access_token: str, *, after: Optional[str] = None, limit: int = 25
) -> Dict[str, Any]:
    """GET /{ig-user-id}/conversations?platform=instagram — paginated thread list."""
    params: Dict[str, Any] = {
        "platform": "instagram",
        "fields": "id,updated_time,participants",
        "limit": limit,
        "access_token": access_token,
    }
    if after:
        params["after"] = after
    return _get(f"{ig_user_id}/conversations", params)


def get_conversation_messages(
    conversation_id: str, access_token: str, *, limit: int = 25
) -> Dict[str, Any]:
    """GET /{conversation-id}?fields=messages{...} — one thread's messages."""
    return _get(
        conversation_id,
        {
            "fields": f"messages.limit({limit}){{id,created_time,from,to,message}}",
            "access_token": access_token,
        },
    )

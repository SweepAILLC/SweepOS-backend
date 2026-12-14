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
import time
from typing import Any, Dict, List, Optional
from urllib.parse import urlencode

import httpx

from app.core.config import settings

logger = logging.getLogger(__name__)
# httpx logs every request URL at INFO; keep it quiet so nothing Graph-related lands in logs.
logging.getLogger("httpx").setLevel(logging.WARNING)

_GRAPH_BASE = "https://graph.facebook.com"


class MetaGraphError(Exception):
    def __init__(self, message: str, *, raw: Any = None):
        super().__init__(message)
        self.raw = raw


class MetaRateLimitError(MetaGraphError):
    """Meta throttled the call. `retry_after_seconds` is Meta's estimate when it gave one."""

    def __init__(self, message: str, *, raw: Any = None, retry_after_seconds: Optional[float] = None):
        super().__init__(message, raw=raw)
        self.retry_after_seconds = retry_after_seconds


# Short app/user throttles: worth one quick retry.
THROTTLE_CODES = {4, 17, 32, 613}
# Business Use Case limits (Instagram 80002, Messenger 80006, Page 80001, ...): access
# comes back in minutes, so stop and report instead of retrying.
BUC_THROTTLE_CODES = {80000, 80001, 80002, 80003, 80004, 80005, 80006, 80008, 80009, 80014}
_MAX_RETRY_SLEEP_SEC = 5.0

# Webhook fields the inbox reads. `standby` carries the messages when another app
# (the org's SWEEP Setter / CloseLoop) is the primary responder under Meta's
# Handover Protocol; without it those orgs would see an empty inbox.
INBOX_WEBHOOK_FIELDS = ("messages", "messaging_referral", "standby")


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
    """Facebook Login for Business dialog. With META_IG_LOGIN_CONFIG_ID set (required by
    this app type), the configuration decides the permissions; scopes are the fallback."""
    app_id, _ = _require_app_credentials()
    config_id = (getattr(settings, "META_IG_LOGIN_CONFIG_ID", None) or "").strip()
    if config_id:
        params = {
            "client_id": app_id,
            "redirect_uri": redirect_uri,
            "state": state,
            "config_id": config_id,
            "response_type": "code",
            "override_default_response_type": "true",
        }
        return f"https://www.facebook.com/{_graph_version()}/dialog/oauth?{urlencode(params)}"
    return _scoped_dialog_url(app_id=app_id, redirect_uri=redirect_uri, state=state)


def _scoped_dialog_url(*, app_id: str, redirect_uri: str, state: str) -> str:
    """Facebook Login for Business dialog URL. `state` carries the org_id.

    Scopes cover DM reading, content/insights (replacing Composio) and the Page
    subscription; nothing for sending, ads or commerce.
    """
    # Only what the inbox and content sync use. App Review rejects permissions the
    # app does not visibly use, and fewer grants mean less exposure if a token leaks.
    scopes = [
        "instagram_basic",
        "instagram_manage_messages",
        "instagram_manage_insights",
        "pages_show_list",
        "pages_manage_metadata",
        "pages_read_engagement",
        "business_management",
    ]
    params = {
        "client_id": app_id,
        "redirect_uri": redirect_uri,
        "state": state,
        "scope": ",".join(scopes),
        "response_type": "code",
    }
    return f"https://www.facebook.com/{_graph_version()}/dialog/oauth?{urlencode(params)}"


def appsecret_proof(access_token: str) -> Optional[str]:
    """HMAC of the token with the app secret, so a leaked token alone cannot call Graph for us."""
    secret = (getattr(settings, "META_APP_SECRET", None) or "").strip()
    if not secret or not access_token:
        return None
    return hmac.new(secret.encode(), access_token.encode(), hashlib.sha256).hexdigest()


def _json(resp: httpx.Response) -> Dict[str, Any]:
    if not resp.content:
        return {}
    try:
        data = resp.json()
    except ValueError:
        # Meta occasionally answers with an HTML error page (5xx at the edge).
        return {"error": {"message": f"non-JSON response (HTTP {resp.status_code})"}}
    return data if isinstance(data, dict) else {"data": data}


def _regain_seconds(resp: httpx.Response) -> Optional[float]:
    """Minutes-to-regain from X-Business-Use-Case-Usage, as seconds."""
    raw = resp.headers.get("x-business-use-case-usage")
    if not raw:
        return None
    try:
        import json

        parsed = json.loads(raw)
        mins = [
            float(item.get("estimated_time_to_regain_access") or 0)
            for items in (parsed.values() if isinstance(parsed, dict) else [])
            for item in (items if isinstance(items, list) else [])
            if isinstance(item, dict)
        ]
    except Exception:
        return None
    return max(mins) * 60 if mins else None


def _request(method: str, path: str, params: Dict[str, Any], *, retries: int = 1) -> Dict[str, Any]:
    url = f"{_GRAPH_BASE}/{_graph_version()}/{path.lstrip('/')}"
    params = dict(params)
    headers: Dict[str, str] = {}
    token = params.pop("access_token", None)
    if token:
        # Token in the header, not the URL, so it never shows in proxy or access logs.
        headers["Authorization"] = f"Bearer {token}"
        proof = appsecret_proof(token)
        if proof:
            params["appsecret_proof"] = proof
    from app.services import meta_rate_guard as guard

    key = guard.account_key(token)
    wait = guard.blocked_for(key)
    if wait > 0:
        # Meta: keep calling while throttled and the block grows. Fail fast instead.
        raise MetaRateLimitError("Meta rate limit reached for this account; try again later.", retry_after_seconds=wait)
    if "/conversations" in path and not guard.pace_conversations(key):
        raise MetaRateLimitError("Meta rate limit reached for this account; try again shortly.", retry_after_seconds=1.0)
    attempt = 0
    while True:
        try:
            if method == "GET":
                resp = httpx.get(url, params=params, headers=headers, timeout=20.0)
            elif method == "DELETE":
                resp = httpx.delete(url, params=params, headers=headers, timeout=20.0)
            else:
                # Form body for writes: secrets and codes stay out of the URL.
                resp = httpx.post(url, data=params, headers=headers, timeout=20.0)
        except httpx.HTTPError as e:
            raise MetaGraphError(f"Meta Graph API request failed: {type(e).__name__}") from e
        data = _json(resp)
        err = data.get("error") if isinstance(data.get("error"), dict) else None
        code = err.get("code") if err else None
        guard.record_response(key, resp.headers, code)
        if code in BUC_THROTTLE_CODES or code in guard.ACCOUNT_THROTTLE_CODES or code in guard.APP_THROTTLE_CODES:
            raise MetaRateLimitError(
                "Meta rate limit reached for this account; try again later.",
                raw=data,
                retry_after_seconds=_regain_seconds(resp),
            )
        if resp.status_code == 429 or code in THROTTLE_CODES:
            if attempt >= retries:
                raise MetaRateLimitError("Meta rate limit reached; try again later.", raw=data)
            attempt += 1
            time.sleep(min(_MAX_RETRY_SLEEP_SEC, 1.0 * attempt))
            continue
        if resp.status_code >= 400 or err:
            msg = (err or {}).get("message") or f"HTTP {resp.status_code}"
            raise MetaGraphError(f"Meta Graph API error: {msg}", raw=data)
        return data


def _get(path: str, params: Dict[str, Any]) -> Dict[str, Any]:
    return _request("GET", path, params)


def _post(path: str, params: Dict[str, Any]) -> Dict[str, Any]:
    return _request("POST", path, params)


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
    subscribed_fields = ",".join(INBOX_WEBHOOK_FIELDS)
    return _post(
        f"{page_id}/subscribed_apps",
        {"subscribed_fields": subscribed_fields, "access_token": page_token},
    )


def unsubscribe_page(page_id: str, page_token: str) -> Dict[str, Any]:
    """Stop this Page's webhooks reaching the app (used on disconnect)."""
    return _request("DELETE", f"{page_id}/subscribed_apps", {"access_token": page_token})


def page_subscription_fields(page_id: str, page_token: str) -> List[str]:
    """Fields this app is subscribed to on the Page; empty if Meta dropped the subscription."""
    data = _get(f"{page_id}/subscribed_apps", {"access_token": page_token})
    app_id = (getattr(settings, "META_APP_ID", None) or "").strip()
    for app in data.get("data") or []:
        if isinstance(app, dict) and str(app.get("id")) == app_id:
            return [f for f in (app.get("subscribed_fields") or []) if isinstance(f, str)]
    return []


def webhook_signature_source(raw_body: bytes, signature_header: Optional[str]) -> Optional[str]:
    """Which route signed this delivery: "facebook" (Meta app secret), "instagram"
    (Instagram app secret), "any" (both secrets are the same), or None (invalid).

    An account subscribed through both Facebook Login and Instagram Login gets every
    message twice, with differently encoded message ids; the route tells them apart.
    """
    meta_secret = (getattr(settings, "META_APP_SECRET", None) or "").strip()
    ig_secret = (getattr(settings, "INSTAGRAM_APP_SECRET", None) or "").strip()
    if not verify_webhook_signature(raw_body, signature_header):
        return None
    if not meta_secret or not ig_secret or meta_secret == ig_secret:
        # One secret signs both routes (Instagram Login falls back to the Meta secret).
        return "any"
    provided = signature_header.split("=", 1)[1].strip()  # verified above
    if meta_secret and hmac.compare_digest(
        hmac.new(meta_secret.encode(), raw_body, hashlib.sha256).hexdigest(), provided
    ):
        return "facebook"
    return "instagram"


def verify_webhook_signature(raw_body: bytes, signature_header: Optional[str]) -> bool:
    """Verify Meta's `X-Hub-Signature-256: sha256=<hmac>` header against the raw body.

    Deliveries for accounts connected through Facebook Login for Business are signed
    with the Meta app secret; those for Instagram Login connections are signed with
    the Instagram app secret. Either configured secret is accepted.
    """
    secrets = [
        s
        for s in (
            (getattr(settings, "META_APP_SECRET", None) or "").strip(),
            (getattr(settings, "INSTAGRAM_APP_SECRET", None) or "").strip(),
        )
        if s
    ]
    if not secrets:
        # Fail closed everywhere: ENVIRONMENT defaults to "development", so an
        # environment check could silently accept unsigned deliveries in production.
        logger.error("META_APP_SECRET / INSTAGRAM_APP_SECRET unset: rejecting Instagram webhook delivery")
        return False
    if not signature_header or not signature_header.startswith("sha256="):
        return False
    provided = signature_header.split("=", 1)[1].strip()
    matched = False
    for secret in secrets:
        expected = hmac.new(secret.encode(), raw_body, hashlib.sha256).hexdigest()
        # No early exit: the comparison takes the same time whichever secret matches.
        matched = hmac.compare_digest(expected, provided) or matched
    return matched

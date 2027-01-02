"""Instagram DM tracking — connect flow (Sweep's own Meta app).

Separate from instagram.py (Composio-managed content/insights connection).
See docs/features/INSTAGRAM_DM_TRACKING_PRD.md.

Two Meta login paths are supported against the same oauth_tokens row
(provider=INSTAGRAM_DM, account_id=the IG-scoped user/business id):
- /connect, /callback: Facebook Login for Business (meta_graph_client.py),
  Page-scoped, for a future per-org OAuth rollout.
- /bootstrap-from-env, /graph/*: Instagram API with Instagram Login
  (instagram_login_client.py) — the path actually in use today, seeded from a
  token generated directly in the Meta app dashboard for a test user.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, status
from fastapi.responses import RedirectResponse
from pydantic import BaseModel
from sqlalchemy.orm import Session

from app.api.deps import get_current_user, get_db, require_admin_or_owner
from app.core.config import settings
from app.core.encryption import decrypt_token, encrypt_token
from app.core.rate_limit import check_sliding_window
from app.models.oauth_token import OAuthProvider, OAuthToken
from app.models.user import User
from app.services import instagram_login_client as ig_login
from app.services import meta_graph_client as meta
from app.services.meta_ads_client import MetaAdsConfigError
from app.services.meta_ads_client import sign_state as sign_oauth_state
from app.services.meta_ads_client import verify_state as _verify_oauth_state

logger = logging.getLogger(__name__)
router = APIRouter()


class ConnectResponse(BaseModel):
    redirect_url: str


class StatusResponse(BaseModel):
    connected: bool
    configured: bool
    login_type: Optional[str] = None  # "facebook_login_for_business" | "instagram_login"
    page_id: Optional[str] = None
    ig_business_id: Optional[str] = None
    ig_username: Optional[str] = None
    token_expires_at: Optional[datetime] = None
    # False when subscribing the Page to webhooks failed at connect, or Meta later dropped
    # it (after an hour of failed deliveries); POST /resubscribe fixes it.
    webhook_subscribed: Optional[bool] = None
    # True when the Instagram app id/secret are set, so "Connect with Instagram" can work.
    instagram_login_available: bool = False
    message: Optional[str] = None


class BootstrapResponse(BaseModel):
    connected: bool
    ig_business_id: Optional[str] = None
    ig_username: Optional[str] = None
    message: Optional[str] = None


class ConversationsResponse(BaseModel):
    conversations: list
    paging: Optional[dict] = None


class MessagesResponse(BaseModel):
    messages: list


def _org_id(user: User) -> uuid.UUID:
    raw = getattr(user, "selected_org_id", None) or user.org_id
    return raw if isinstance(raw, uuid.UUID) else uuid.UUID(str(raw))


def _callback_url() -> str:
    base = (settings.BACKEND_PUBLIC_URL or "http://localhost:8000").rstrip("/")
    return f"{base}/instagram-dm/callback"


def _instagram_login_callback_url() -> str:
    base = (settings.BACKEND_PUBLIC_URL or "http://localhost:8000").rstrip("/")
    return f"{base}/instagram-dm/callback-instagram-login"


def _frontend_integrations_url(*, connected: bool = False, error: Optional[str] = None) -> str:
    front = (settings.FRONTEND_URL or "http://localhost:3003").rstrip("/")
    qs = "tab=integrations&instagram_dm="
    qs += "connected" if connected else "error"
    if error:
        qs += f"&reason={error[:120]}"
    return f"{front}/?{qs}"


def _configured() -> bool:
    return bool((settings.META_APP_ID or "").strip() and (settings.META_APP_SECRET or "").strip())


def _instagram_login_configured() -> bool:
    """Instagram Login needs the Instagram app id/secret from the Instagram API use case;
    the Meta app id is a different app and its dialog would reject the login."""
    return bool((settings.INSTAGRAM_APP_ID or "").strip() and (settings.INSTAGRAM_APP_SECRET or "").strip())


def _ig_access_token_bootstrap_configured() -> bool:
    return bool((settings.INSTAGRAM_ACCESS_TOKEN or "").strip())


def _parse_scope(scope: Optional[str]) -> dict:
    out: dict = {}
    for part in (scope or "").split("|"):
        if ":" in part:
            key, _, value = part.partition(":")
            out[key] = value or None
    return out


def _record_account_switch(db: Session, org_id: uuid.UUID, old: Optional[str], new: str) -> bool:
    """Reconnecting with a different account replaces the token in place: record the old
    account's disconnect too, so a later Meta data-deletion request for it still finds this
    org (and DM-derived output goes with the old connection). True when it is the same
    account re-authorised."""
    if old and str(old) != str(new):
        from app.api.instagram_dm_webhooks import record_disconnect

        record_disconnect(db, org_id, str(old))
    return bool(old) and str(old) == str(new)  # the same account, re-authorised


def _get_dm_token(db: Session, org_id: uuid.UUID) -> Optional[OAuthToken]:
    return (
        db.query(OAuthToken)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .first()
    )


def _org_from_state(state: Optional[str]) -> Optional[uuid.UUID]:
    """OAuth state is HMAC-signed with SECRET_KEY, so a caller can't name another org."""
    if not state:
        return None
    try:
        return _verify_oauth_state(state)
    except (MetaAdsConfigError, ValueError):
        logger.warning("instagram_dm callback: invalid OAuth state")
        return None


def _owned_by_other_org(db: Session, org_id: uuid.UUID, ig_account_id: str) -> bool:
    """Webhooks are routed by Instagram account id, so one account belongs to one org only."""
    return (
        db.query(OAuthToken.id)
        .filter(
            OAuthToken.provider == OAuthProvider.INSTAGRAM_DM,
            OAuthToken.account_id == str(ig_account_id),
            OAuthToken.org_id != org_id,
        )
        .first()
        is not None
    )


def _scope_string(*, page_id: str, username: Optional[str], subscribed: bool) -> str:
    return (
        f"login_type:facebook_login_for_business|page_id:{page_id}|username:{username or ''}"
        f"|subscribed:{'1' if subscribed else '0'}"
    )


def _subscribe(page_id: str, page_token: str) -> bool:
    try:
        meta.subscribe_page_to_messaging(page_id, page_token)
        return True
    except meta.MetaGraphError:
        # The connection is still stored; /status shows it and /resubscribe retries.
        logger.warning("instagram_dm: subscribing page to webhooks failed")
        return False


def _ig_login_scope_string(*, username: Optional[str], subscribed: bool, insights: bool = False) -> str:
    # `insights:1` marks a grant of instagram_business_manage_insights: organic intel then
    # reads from this connection instead of Composio (see instagram_organic_source).
    out = f"username:{username or ''}|login_type:instagram_login|subscribed:{'1' if subscribed else '0'}"
    return out + ("|insights:1" if insights else "")


def _granted_insights(token_response: Dict[str, Any]) -> bool:
    """Whether the code exchange's `permissions` include the insights scope."""
    perms = token_response.get("permissions") if isinstance(token_response, dict) else None
    if isinstance(perms, str):
        perms = [p.strip() for p in perms.split(",")]
    return isinstance(perms, list) and "instagram_business_manage_insights" in perms


def _subscribe_ig_login(ig_user_id: str, token: str) -> bool:
    try:
        ig_login.subscribe_to_webhooks(ig_user_id, token)
        return True
    except ig_login.InstagramLoginError as e:
        # The connection is still stored; /status shows it and /resubscribe retries.
        logger.warning("instagram_login: subscribing account to webhooks failed: %s", e)
        return False


def _rate_limit_graph_call(org_id: uuid.UUID) -> None:
    """Self-imposed ceiling before any outbound graph.instagram.com call for this org."""
    max_per_min = max(0, int(settings.INSTAGRAM_DM_GRAPH_RATE_LIMIT_PER_MINUTE or 0))
    check_sliding_window(
        f"ig_dm_graph_{org_id}",
        max_per_min,
        60,
        endpoint_name="instagram_dm_graph_call",
    )


@router.get("/connect", response_model=ConnectResponse)
def connect_instagram_dm(
    current_user: User = Depends(require_admin_or_owner),
):
    if not _configured():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="META_APP_ID / META_APP_SECRET are not configured on the server.",
        )
    org_id = _org_id(current_user)
    url = meta.build_oauth_dialog_url(redirect_uri=_callback_url(), state=sign_oauth_state(org_id))
    return ConnectResponse(redirect_url=url)


@router.get("/callback")
def instagram_dm_callback(
    db: Session = Depends(get_db),
    code: Optional[str] = Query(None),
    state: Optional[str] = Query(None),
    error: Optional[str] = Query(None),
    error_description: Optional[str] = Query(None),
):
    """Facebook redirects here after the Login for Business dialog."""
    if error:
        logger.warning("instagram_dm callback error: %s — %s", error, error_description)
        return RedirectResponse(
            url=_frontend_integrations_url(connected=False, error=error),
            status_code=303,
        )

    org_id = _org_from_state(state)
    if org_id is None or not code:
        return RedirectResponse(
            url=_frontend_integrations_url(connected=False, error="missing_state_or_code"),
            status_code=303,
        )

    try:
        short_token = meta.exchange_code_for_user_token(code=code, redirect_uri=_callback_url())
        long_token = meta.exchange_long_lived_user_token(short_token)
        pages = meta.list_pages_with_tokens(long_token)
    except meta.MetaGraphError as e:
        logger.warning("instagram_dm callback token/pages exchange failed org=%s: %s", org_id, e)
        return RedirectResponse(
            url=_frontend_integrations_url(connected=False, error="token_exchange_failed"),
            status_code=303,
        )

    if not pages:
        logger.warning("instagram_dm callback org=%s: login granted no Pages", org_id)
        return RedirectResponse(
            url=_frontend_integrations_url(connected=False, error="no_pages"),
            status_code=303,
        )

    # Use the first Page with a linked Instagram professional account.
    chosen = None
    ig_account = None
    for page in pages:
        page_id = page.get("id")
        page_token = page.get("access_token")
        if not page_id or not page_token:
            continue
        try:
            ig = meta.get_instagram_business_account(page_id, page_token)
        except meta.MetaGraphError:
            logger.exception("instagram_dm callback: IG lookup failed page=%s", page_id)
            continue
        if ig and ig.get("id"):
            chosen = page
            ig_account = ig
            break

    if not chosen or not ig_account:
        logger.warning(
            "instagram_dm callback org=%s: none of %d granted Pages has a linked Instagram account",
            org_id,
            len(pages),
        )
        return RedirectResponse(
            url=_frontend_integrations_url(connected=False, error="no_linked_instagram_account"),
            status_code=303,
        )

    page_id = chosen["id"]
    page_token = chosen["access_token"]
    ig_business_id = ig_account["id"]
    ig_username = ig_account.get("username")

    if _owned_by_other_org(db, org_id, ig_business_id):
        logger.warning("instagram_dm callback org=%s: account %s belongs to another org", org_id, ig_business_id)
        return RedirectResponse(
            url=_frontend_integrations_url(connected=False, error="account_connected_to_another_org"),
            status_code=303,
        )

    subscribed = _subscribe(page_id, page_token)

    existing = (
        db.query(OAuthToken)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .first()
    )
    scope = _scope_string(page_id=page_id, username=ig_username, subscribed=subscribed)
    same_account = False
    if existing:
        same_account = _record_account_switch(db, org_id, existing.account_id, ig_business_id)
        existing.account_id = ig_business_id
        existing.access_token = encrypt_token(page_token)
        existing.scope = scope
        # Page tokens carry no expiry; clear one left by a token Meta stopped accepting.
        existing.expires_at = None
    else:
        existing = OAuthToken(
            org_id=org_id,
            provider=OAuthProvider.INSTAGRAM_DM,
            account_id=ig_business_id,
            access_token=encrypt_token(page_token),
            scope=scope,
        )
        db.add(existing)
    from app.api.instagram_dm_webhooks import claim_unrecorded_threads

    claim_unrecorded_threads(db, org_id, ig_business_id, same_account=same_account)
    db.commit()

    return RedirectResponse(url=_frontend_integrations_url(connected=True), status_code=303)


@router.get("/connect-instagram-login", response_model=ConnectResponse)
def connect_instagram_login(
    current_user: User = Depends(require_admin_or_owner),
):
    """Instagram API with Instagram Login OAuth dialog — no linked Page required.

    This is the login path actually in use (see module docstring); /connect
    above is Facebook Login for Business, kept for a future rollout.
    """
    if not _instagram_login_configured():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="INSTAGRAM_APP_ID / INSTAGRAM_APP_SECRET are not configured on the server.",
        )
    org_id = _org_id(current_user)
    url = ig_login.build_authorize_url(redirect_uri=_instagram_login_callback_url(), state=sign_oauth_state(org_id))
    return ConnectResponse(redirect_url=url)


@router.get("/callback-instagram-login")
def instagram_login_callback(
    db: Session = Depends(get_db),
    code: Optional[str] = Query(None),
    state: Optional[str] = Query(None),
    error: Optional[str] = Query(None),
    error_description: Optional[str] = Query(None),
):
    """Instagram redirects here after the Instagram Login dialog is approved."""
    if error:
        logger.warning("instagram_login callback error: %s — %s", error, error_description)
        return RedirectResponse(
            url=_frontend_integrations_url(connected=False, error=error),
            status_code=303,
        )

    org_id = _org_from_state(state)
    if org_id is None or not code:
        return RedirectResponse(
            url=_frontend_integrations_url(connected=False, error="missing_state_or_code"),
            status_code=303,
        )

    try:
        short_lived = ig_login.exchange_code_for_token(code=code, redirect_uri=_instagram_login_callback_url())
        short_token = short_lived.get("access_token")
        if not short_token:
            raise ig_login.InstagramLoginError("No access_token in code-exchange response", raw=short_lived)

        token_to_store = short_token
        expires_at: Optional[datetime] = None
        try:
            exchanged = ig_login.exchange_long_lived_token(short_token)
            if exchanged.get("access_token"):
                token_to_store = exchanged["access_token"]
            if exchanged.get("expires_in"):
                expires_at = datetime.utcnow() + timedelta(seconds=int(exchanged["expires_in"]))
        except ig_login.InstagramLoginError as e:
            logger.info("instagram_login callback: long-lived exchange failed org=%s: %s", org_id, e)

        profile = ig_login.get_profile(token_to_store)
    except ig_login.InstagramLoginError as e:
        logger.warning("instagram_login callback failed org=%s: %s", org_id, e)
        return RedirectResponse(
            url=_frontend_integrations_url(connected=False, error="token_exchange_failed"),
            status_code=303,
        )

    ig_user_id = profile.get("user_id") or profile.get("id")
    username = profile.get("username")
    if not ig_user_id:
        return RedirectResponse(
            url=_frontend_integrations_url(connected=False, error="no_ig_user_id"),
            status_code=303,
        )

    if _owned_by_other_org(db, org_id, str(ig_user_id)):
        return RedirectResponse(
            url=_frontend_integrations_url(connected=False, error="account_connected_to_another_org"),
            status_code=303,
        )

    subscribed = _subscribe_ig_login(str(ig_user_id), token_to_store)

    existing = _get_dm_token(db, org_id)
    scope = _ig_login_scope_string(
        username=username, subscribed=subscribed, insights=_granted_insights(short_lived)
    )
    same_account = False
    if existing:
        same_account = _record_account_switch(db, org_id, existing.account_id, str(ig_user_id))
        existing.account_id = str(ig_user_id)
        existing.access_token = encrypt_token(token_to_store)
        existing.scope = scope
        existing.expires_at = expires_at
    else:
        existing = OAuthToken(
            org_id=org_id,
            provider=OAuthProvider.INSTAGRAM_DM,
            account_id=str(ig_user_id),
            access_token=encrypt_token(token_to_store),
            scope=scope,
            expires_at=expires_at,
        )
        db.add(existing)
    from app.api.instagram_dm_webhooks import claim_unrecorded_threads

    claim_unrecorded_threads(db, org_id, str(ig_user_id), same_account=same_account)
    db.commit()

    return RedirectResponse(url=_frontend_integrations_url(connected=True), status_code=303)


@router.get("/status", response_model=StatusResponse)
def instagram_dm_status(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    ig_login_ok = _instagram_login_configured()
    configured = _configured() or ig_login_ok or _ig_access_token_bootstrap_configured()
    token = _get_dm_token(db, org_id)
    if not token:
        return StatusResponse(
            connected=False,
            configured=configured,
            instagram_login_available=ig_login_ok,
            message=None if configured else "No Meta credentials configured on the server.",
        )
    scope = _parse_scope(token.scope)
    login_type = scope.get("login_type") or ("facebook_login_for_business" if scope.get("page_id") else None)
    return StatusResponse(
        connected=True,
        configured=configured,
        instagram_login_available=ig_login_ok,
        login_type=login_type,
        page_id=scope.get("page_id"),
        ig_business_id=token.account_id,
        ig_username=scope.get("username"),
        token_expires_at=token.expires_at,
        webhook_subscribed=(scope.get("subscribed") == "1") if "subscribed" in scope else None,
    )


@router.post("/resubscribe", response_model=StatusResponse)
def resubscribe_instagram_dm(
    db: Session = Depends(get_db),
    current_user: User = Depends(require_admin_or_owner),
):
    """Subscribe the connected Page to webhooks again (Meta drops it after an hour of failed deliveries)."""
    org_id = _org_id(current_user)
    token = _get_dm_token(db, org_id)
    scope = _parse_scope(token.scope if token else None)
    if token and scope.get("login_type") == "instagram_login" and token.account_id:
        _rate_limit_graph_call(org_id)
        subscribed = _subscribe_ig_login(token.account_id, decrypt_token(token.access_token))
        token.scope = _ig_login_scope_string(
            username=scope.get("username"), subscribed=subscribed, insights=scope.get("insights") == "1"
        )
    elif token and scope.get("page_id"):
        _rate_limit_graph_call(org_id)
        subscribed = _subscribe(scope["page_id"], decrypt_token(token.access_token))
        token.scope = _scope_string(page_id=scope["page_id"], username=scope.get("username"), subscribed=subscribed)
    else:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="No connected Instagram account")
    db.commit()
    if not subscribed:
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Meta refused the webhook subscription")
    return instagram_dm_status(db=db, current_user=current_user)


@router.post("/bootstrap-from-env", response_model=BootstrapResponse)
def bootstrap_instagram_dm_from_env(
    db: Session = Depends(get_db),
    current_user: User = Depends(require_admin_or_owner),
):
    """One-time import of a manually-generated Instagram Login token.

    For the current test-user setup: a token generated from the Meta app
    dashboard ("Instagram API setup with Instagram Login" → Generate token)
    is pasted into backend/.env as INSTAGRAM_ACCESS_TOKEN. This reads it
    exactly once, resolves the IG account, encrypts the token, and stores it
    in oauth_tokens — after this call, the raw env token is never read again
    (every other endpoint reads the encrypted DB row).
    """
    raw_token = (settings.INSTAGRAM_ACCESS_TOKEN or "").strip()
    if not raw_token:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="INSTAGRAM_ACCESS_TOKEN is not set in backend/.env.",
        )
    org_id = _org_id(current_user)

    try:
        profile = ig_login.get_profile(raw_token)
    except ig_login.InstagramLoginError as e:
        logger.warning("instagram_dm bootstrap: profile lookup failed org=%s: %s", org_id, e)
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Could not validate token with Meta.")

    ig_user_id = profile.get("user_id") or profile.get("id")
    username = profile.get("username")
    if not ig_user_id:
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Meta did not return an IG user id.")

    token_to_store = raw_token
    expires_at: Optional[datetime] = None
    try:
        exchanged = ig_login.exchange_long_lived_token(raw_token)
        if exchanged.get("access_token"):
            token_to_store = exchanged["access_token"]
        if exchanged.get("expires_in"):
            expires_at = datetime.utcnow() + timedelta(seconds=int(exchanged["expires_in"]))
    except ig_login.InstagramLoginError as e:
        # Dashboard-generated tokens are typically already long-lived — fine to
        # keep the original token if the exchange itself isn't accepted.
        logger.info("instagram_dm bootstrap: long-lived exchange skipped org=%s: %s", org_id, e)

    if _owned_by_other_org(db, org_id, str(ig_user_id)):
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="This Instagram account is connected to another organization.")

    try:
        ig_login.subscribe_to_webhooks(str(ig_user_id), token_to_store)
    except ig_login.InstagramLoginError:
        logger.exception("instagram_dm bootstrap: webhook subscribe failed org=%s ig_user_id=%s", org_id, ig_user_id)
        # Continue — the connection is still useful to store; DMs just won't
        # arrive via webhook until this is retried (re-run bootstrap to retry).

    existing = _get_dm_token(db, org_id)
    scope = f"username:{username or ''}|login_type:instagram_login"
    same_account = False
    if existing:
        same_account = _record_account_switch(db, org_id, existing.account_id, str(ig_user_id))
        existing.account_id = str(ig_user_id)
        existing.access_token = encrypt_token(token_to_store)
        existing.scope = scope
        existing.expires_at = expires_at
    else:
        existing = OAuthToken(
            org_id=org_id,
            provider=OAuthProvider.INSTAGRAM_DM,
            account_id=str(ig_user_id),
            access_token=encrypt_token(token_to_store),
            scope=scope,
            expires_at=expires_at,
        )
        db.add(existing)
    from app.api.instagram_dm_webhooks import claim_unrecorded_threads

    claim_unrecorded_threads(db, org_id, str(ig_user_id), same_account=same_account)
    db.commit()

    return BootstrapResponse(connected=True, ig_business_id=str(ig_user_id), ig_username=username)


@router.post("/refresh-token", response_model=BootstrapResponse)
def refresh_instagram_dm_token(
    db: Session = Depends(get_db),
    current_user: User = Depends(require_admin_or_owner),
):
    """Refresh the stored long-lived Instagram Login token before it expires.

    Meta requires the token be at least 24h old and not yet expired; call this
    periodically (e.g. weekly) well before the ~60-day expiry.
    """
    org_id = _org_id(current_user)
    token = _get_dm_token(db, org_id)
    if not token:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Instagram DM is not connected.")

    scope = _parse_scope(token.scope)
    if scope.get("login_type") != "instagram_login":
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Token refresh only applies to the Instagram Login flow (this org used Facebook Login for Business).",
        )

    from app.services.instagram_dm_token_refresh import TokenRefreshError, refresh_token_row

    try:
        refresh_token_row(db, token)
    except TokenRefreshError as e:
        logger.warning("instagram_dm refresh failed org=%s: %s", org_id, e)
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Token refresh failed.")

    return BootstrapResponse(connected=True, ig_business_id=token.account_id, ig_username=scope.get("username"))


@router.get("/graph/conversations", response_model=ConversationsResponse)
def list_graph_conversations(
    after: Optional[str] = Query(None),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Live pull from graph.instagram.com — not the local shadow-mode tables.

    Useful for verifying the connection / spot-checking; routine ingestion is
    webhook-driven (see instagram_dm_webhooks.py + instagram_dm_ingest.py).
    """
    org_id = _org_id(current_user)
    token = _get_dm_token(db, org_id)
    if not token:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Instagram DM is not connected.")
    _rate_limit_graph_call(org_id)
    access_token = decrypt_token(token.access_token)
    try:
        data = ig_login.list_conversations(token.account_id, access_token, after=after)
    except ig_login.InstagramLoginError as e:
        logger.warning("instagram_dm graph/conversations failed org=%s: %s", org_id, e)
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Could not fetch conversations from Meta.")
    return ConversationsResponse(
        conversations=data.get("data") or [],
        paging=data.get("paging"),
    )


@router.get("/graph/conversations/{conversation_id}/messages", response_model=MessagesResponse)
def get_graph_conversation_messages(
    conversation_id: str,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    if not conversation_id or any(c in conversation_id for c in "/?#& \t\n"):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid conversation id.")
    org_id = _org_id(current_user)
    token = _get_dm_token(db, org_id)
    if not token:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Instagram DM is not connected.")
    _rate_limit_graph_call(org_id)
    access_token = decrypt_token(token.access_token)
    try:
        data = ig_login.get_conversation_messages(conversation_id, access_token)
    except ig_login.InstagramLoginError as e:
        logger.warning("instagram_dm graph/messages failed org=%s conversation=%s: %s", org_id, conversation_id, e)
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Could not fetch messages from Meta.")
    messages = (data.get("messages") or {}).get("data") or []
    return MessagesResponse(messages=messages)


@router.get("/stall-points")
def get_dm_stall_points(
    limit: int = Query(20, ge=1, le=50),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Where the org's DM conversations go quiet, learned from its own threads. Each thread
    counts once, at its most recent stall point. While Instagram is disconnected only real
    patterns are listed, without the description (it may paraphrase one thread)."""
    from app.services.dm_sales_signal_service import still_connected
    from app.services.dm_stall_points import list_points_payload

    org_id = _org_id(current_user)
    connected = still_connected(db, org_id)
    points = list_points_payload(db, org_id, limit=limit, patterns_only=not connected)
    if not connected:
        points = [{**p, "description": None} for p in points]
    return {"stall_points": points}


@router.delete("/disconnect")
def disconnect_instagram_dm(
    db: Session = Depends(get_db),
    current_user: User = Depends(require_admin_or_owner),
):
    org_id = _org_id(current_user)
    token = (
        db.query(OAuthToken)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .first()
    )
    if token:
        parsed = _parse_scope(token.scope)
        page_id = parsed.get("page_id")
        if parsed.get("login_type") == "instagram_login" and token.account_id:
            try:
                ig_login.unsubscribe_from_webhooks(token.account_id, decrypt_token(token.access_token))
            except Exception:
                logger.warning("instagram_dm disconnect: could not unsubscribe account")
        elif page_id:
            # Best effort: stop Meta sending this Page's DMs to us at all.
            try:
                meta.unsubscribe_page(page_id, decrypt_token(token.access_token))
            except Exception:
                logger.warning("instagram_dm disconnect: could not unsubscribe page")
        if token.account_id:
            from app.api.instagram_dm_webhooks import record_disconnect

            # A data deletion request for this account must still find this org later.
            record_disconnect(db, org_id, str(token.account_id))
        else:
            from app.services.dm_sales_signal_service import forget_dm_derived_output

            forget_dm_derived_output(db, org_id)
        db.delete(token)
        db.commit()
    return {"ok": True, "connected": False}

"""Where organic Instagram data (profile, media, insights) comes from for an org.

An org that connected Instagram with Instagram Login (the same connection the DM inbox
uses) and granted `instagram_business_manage_insights` is read straight from
graph.instagram.com. Every other org keeps using its Composio connection until it
reconnects. Callers use `execute()` with the Composio tool slugs the sync already
speaks; the Instagram Login path returns the same Meta-shaped JSON, so the parsing in
`instagram_sync_service` is shared.
"""

from __future__ import annotations

import logging
import re
import uuid
from dataclasses import dataclass
from typing import Any, Dict, Optional

from sqlalchemy.orm import Session

from app.core.encryption import decrypt_token
from app.models.oauth_token import OAuthProvider, OAuthToken
from app.services import composio_client as cc
from app.services import instagram_login_client as igl
from app.services.composio_client import ComposioAuthError, ComposioToolError

logger = logging.getLogger(__name__)

INSIGHTS_SCOPE_MARKER = "insights:1"

MEDIA_FIELDS = (
    "id,caption,media_type,media_product_type,media_url,thumbnail_url,permalink,"
    "timestamp,like_count,comments_count"
)
STORY_FIELDS = "id,media_type,media_product_type,media_url,thumbnail_url,permalink,timestamp"


class InstagramRateLimited(ComposioToolError):
    """Meta throttled this account: stop calling for the rest of the sync."""


class InstagramLoginUnusable(ComposioAuthError):
    """The Instagram Login connection exists but its token cannot be used."""


@dataclass
class LoginSource:
    token: OAuthToken
    access_token: str


def scope_map(scope: Optional[str]) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for part in (scope or "").split("|"):
        if ":" in part:
            k, v = part.split(":", 1)
            out[k.strip()] = v.strip()
    return out


def has_insights_grant(scope: Optional[str]) -> bool:
    m = scope_map(scope)
    return m.get("login_type") == "instagram_login" and m.get("insights") == "1"


def login_token(db: Session, org_id: uuid.UUID) -> Optional[OAuthToken]:
    """The org's Instagram Login connection, if it granted insights."""
    tok = (
        db.query(OAuthToken)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .first()
    )
    if tok is None or not tok.access_token or not has_insights_grant(tok.scope):
        return None
    return tok


def login_source(db: Session, org_id: uuid.UUID) -> Optional[LoginSource]:
    tok = login_token(db, org_id)
    if tok is None:
        return None
    try:
        return LoginSource(token=tok, access_token=decrypt_token(tok.access_token))
    except Exception:
        logger.warning("instagram organic: could not decrypt Instagram Login token org=%s", org_id)
        return None


def source_name(db: Session, org_id: uuid.UUID) -> Optional[str]:
    """'instagram_login', 'composio', or None when neither is connected."""
    if login_token(db, org_id) is not None:
        return "instagram_login"
    if cc.get_instagram_token(db, org_id) is not None:
        return "composio"
    return None


def _csv(v: Any) -> str:
    if isinstance(v, (list, tuple)):
        return ",".join(str(x) for x in v)
    return str(v)


def _login_execute(src: LoginSource, slug: str, args: Dict[str, Any]) -> Any:
    tok = src.access_token
    if slug == "INSTAGRAM_GET_USER_INFO":
        data = igl._get(
            "me",
            {"fields": "user_id,username,followers_count,media_count", "access_token": tok},
        )
        # `user_id` is the professional-account id webhooks and the DM connection use;
        # `id` on this host is app-scoped. Report the former so callers never store the latter.
        return {
            "id": str(data.get("user_id") or src.token.account_id or ""),
            "username": data.get("username"),
            "followers_count": data.get("followers_count"),
            "media_count": data.get("media_count"),
        }
    if slug == "INSTAGRAM_GET_IG_USER_MEDIA":
        params: Dict[str, Any] = {
            "fields": MEDIA_FIELDS,
            "limit": int(args.get("limit") or 50),
            "access_token": tok,
        }
        if args.get("after"):
            params["after"] = args["after"]
        return igl._get("me/media", params)
    if slug == "INSTAGRAM_GET_IG_USER_STORIES":
        # Only stories still live (posted in the last 24 hours) are listed.
        return igl._get("me/stories", {"fields": STORY_FIELDS, "access_token": tok})
    if slug == "INSTAGRAM_GET_IG_MEDIA_INSIGHTS":
        media_id = str(args.get("ig_media_id") or "").strip()
        if not media_id.isdigit():
            raise ComposioToolError("Invalid media id", slug=slug)
        if args.get("breakdown"):
            # A breakdown applies to one metric (story navigation); no unsupported-metric retry.
            return igl._get(
                f"{media_id}/insights",
                {"metric": _csv(args.get("metric")), "breakdown": str(args["breakdown"]), "access_token": tok},
            )
        return _media_insights(media_id, args.get("metric") or [], tok)
    if slug == "INSTAGRAM_GET_USER_INSIGHTS":
        params = {k: args[k] for k in ("period", "since", "until", "metric_type") if args.get(k) is not None}
        params["metric"] = _csv(args.get("metric") or "")
        params["access_token"] = tok
        return igl._get("me/insights", params)
    raise ComposioToolError(f"Unsupported Instagram Login call: {slug}", slug=slug)


# Metrics graph.instagram.com refused (e.g. "reposts"). Learned once per process, then
# left out of every request, so a refused metric costs one extra call, not one per post.
_UNSUPPORTED_MEDIA_METRICS: set = set()
_UNSUPPORTED_RE = re.compile(r"does not support the metrics?:\s*([a-z0-9_,\s]+)", re.IGNORECASE)


def _media_insights(media_id: str, metrics: Any, tok: str) -> Any:
    wanted = [m for m in (metrics if isinstance(metrics, (list, tuple)) else str(metrics).split(",")) if m]
    for attempt in range(2):
        use = [m for m in wanted if m not in _UNSUPPORTED_MEDIA_METRICS]
        if not use:
            return {"data": []}
        try:
            return igl._get(f"{media_id}/insights", {"metric": ",".join(use), "access_token": tok})
        except igl.InstagramLoginError as e:
            found = _UNSUPPORTED_RE.search(str(e))
            names = {n.strip() for n in found.group(1).split(",") if n.strip()} if found else set()
            if attempt or not names or not (names & set(use)):
                raise
            logger.info("instagram organic: Meta does not support media metrics %s; leaving them out", sorted(names))
            _UNSUPPORTED_MEDIA_METRICS.update(names)
    return {"data": []}


def _is_auth_error(e: igl.InstagramLoginError) -> bool:
    raw = getattr(e, "raw", None)
    err = raw.get("error") if isinstance(raw, dict) else None
    code = err.get("code") if isinstance(err, dict) else None
    return code == 190 or getattr(e, "status_code", None) == 401


def execute(db: Session, org_id: uuid.UUID, slug: str, args: Dict[str, Any]) -> Any:
    """Run one organic-data call through Instagram Login when connected, else Composio.

    An org whose Instagram Login connection granted insights never silently falls back to
    Composio: a broken token reads as "reconnect", so the two sources are never mixed."""
    if login_token(db, org_id) is None:
        return cc.execute(db, org_id, slug, args)
    src = login_source(db, org_id)
    if src is None:
        raise InstagramLoginUnusable("Instagram connection cannot be read; reconnect Instagram.")
    try:
        return _login_execute(src, slug, args)
    except igl.InstagramLoginError as e:
        if _is_auth_error(e):
            raise ComposioAuthError("Instagram connection expired; reconnect Instagram.") from e
        if "rate limit" in str(e).lower():
            raise InstagramRateLimited(str(e)[:500], slug=slug, raw=getattr(e, "raw", None)) from e
        raise ComposioToolError(str(e)[:500], slug=slug, raw=getattr(e, "raw", None)) from e

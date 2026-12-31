"""Fill in lead usernames for Instagram DM threads (Instagram User Profile API).

Webhooks carry only the sender's Instagram-scoped id, so threads show "Instagram user"
until the profile is looked up. Meta allows the lookup for people who have messaged the
business. For a thread only the business has written in (comment-to-DM replies, links
sent first), Meta refuses that lookup ("User consent is required"); the Conversations API
still lists the thread's participants with their usernames, so it is the fallback.
Lookups are best effort: capped per delivery, rate limited per org, and a thread that
fails is not retried for a day.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from sqlalchemy import or_
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.encryption import decrypt_token
from app.models.instagram_conversation import InstagramConversation
from app.models.oauth_token import OAuthProvider, OAuthToken

logger = logging.getLogger(__name__)

MAX_LOOKUPS_PER_RUN = 5
RETRY_AFTER = timedelta(days=1)
_FIELDS = "name,username"


def _lookup(login_type: Optional[str], igsid: str, token: str) -> Optional[str]:
    if login_type == "instagram_login":
        from app.services import instagram_login_client as ig_login

        data = ig_login._get(igsid, {"fields": _FIELDS, "access_token": token})
    else:
        from app.services import meta_graph_client as meta

        data = meta._get(igsid, {"fields": _FIELDS, "access_token": token})
    name = (data.get("username") or data.get("name") or "").strip()
    return name[:255] or None


def _lookup_via_conversations(login_type: Optional[str], owner_id: Optional[str], igsid: str, token: str) -> Optional[str]:
    """The participant's username from the Conversations API (owner: IG account or Page id)."""
    if not owner_id:
        return None
    params = {"platform": "instagram", "user_id": igsid, "fields": "participants", "access_token": token}
    if login_type == "instagram_login":
        from app.services import instagram_login_client as ig_login

        data = ig_login._get(f"{ig_login._graph_version()}/{owner_id}/conversations", params)
    else:
        from app.services import meta_graph_client as meta

        data = meta._get(f"{owner_id}/conversations", params)
    for conv in data.get("data") or []:
        for p in ((conv or {}).get("participants") or {}).get("data") or []:
            if str(p.get("id")) == str(igsid):
                name = (p.get("username") or p.get("name") or "").strip()
                if name:
                    return name[:255]
    return None


def _throttled(e: Exception) -> bool:
    return getattr(e, "status_code", None) == 429 or "rate limit" in str(e).lower()


def _allowed(org_id: uuid.UUID) -> bool:
    from app.core.rate_limit import check_sliding_window
    from fastapi import HTTPException

    try:
        check_sliding_window(
            f"ig_dm_graph_{org_id}",
            max(0, int(settings.INSTAGRAM_DM_GRAPH_RATE_LIMIT_PER_MINUTE or 0)),
            60,
            endpoint_name="instagram_dm_profile_lookup",
        )
        return True
    except HTTPException:
        return False


def enrich_missing_usernames(db: Session, org_id: uuid.UUID, *, limit: int = MAX_LOOKUPS_PER_RUN) -> int:
    """Look up usernames for this org's unnamed threads. Returns how many were named."""
    token_row = (
        db.query(OAuthToken)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .first()
    )
    if not token_row or not token_row.access_token:
        return 0
    scope = dict(p.partition(":")[::2] for p in (token_row.scope or "").split("|") if ":" in p)
    login_type = scope.get("login_type") or ("facebook_login_for_business" if scope.get("page_id") else None)
    now = datetime.now(timezone.utc)
    convos = (
        db.query(InstagramConversation)
        .filter(
            InstagramConversation.org_id == org_id,
            InstagramConversation.participant_username.is_(None),
            # Deleted in Sweep and nobody wrote since: its name must stay gone.
            or_(InstagramConversation.deleted_through.is_(None), InstagramConversation.last_message_at.isnot(None)),
            InstagramConversation.ig_participant_id.isnot(None),
            or_(
                InstagramConversation.profile_checked_at.is_(None),
                InstagramConversation.profile_checked_at < now - RETRY_AFTER,
            ),
        )
        .order_by(InstagramConversation.last_message_at.desc().nullslast())
        .limit(limit)
        .all()
    )
    if not convos:
        return 0
    token = decrypt_token(token_row.access_token)
    named = 0
    for convo in convos:
        if not _allowed(org_id):
            break
        prev_checked = convo.profile_checked_at
        convo.profile_checked_at = now
        try:
            name = _lookup(login_type, convo.ig_participant_id, token)
        except Exception as e:  # Graph errors carry no token: clients strip it from messages.
            if _throttled(e):
                # Meta asked us to back off: stop for this account, retry this thread next pass.
                convo.profile_checked_at = prev_checked
                logger.info("instagram_dm profile lookups paused org=%s: rate limited", org_id)
                break
            logger.info("instagram_dm profile lookup failed org=%s: %s", org_id, type(e).__name__)
            name = None
        if not name and _allowed(org_id):
            owner = token_row.account_id if login_type == "instagram_login" else scope.get("page_id")
            try:
                name = _lookup_via_conversations(login_type, owner, convo.ig_participant_id, token)
            except Exception as e:
                if _throttled(e):
                    convo.profile_checked_at = prev_checked
                    logger.info("instagram_dm profile lookups paused org=%s: rate limited", org_id)
                    break
                logger.info("instagram_dm conversations lookup failed org=%s: %s", org_id, type(e).__name__)
                continue
        if name:
            convo.participant_username = name
            named += 1
    db.commit()
    return named

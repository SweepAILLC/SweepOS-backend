"""Keep Instagram Login tokens alive.

Long-lived Instagram Login tokens last 60 days and stop working when they lapse, which
would silently stop an org's inbox and replies. Meta lets a token be refreshed once it is
at least a day old and not yet expired; each refresh grants another 60 days. The worker
calls refresh_expiring_tokens() every few hours and refreshes any token due within
REFRESH_WITHIN. A failure is logged and retried on the next run. Facebook Login (Page)
tokens do not expire this way and are left alone.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Optional

from sqlalchemy.orm import Session

from app.core.encryption import decrypt_token, encrypt_token
from app.models.oauth_token import OAuthProvider, OAuthToken

logger = logging.getLogger(__name__)

REFRESH_WITHIN = timedelta(days=15)
MIN_TOKEN_AGE = timedelta(days=1)
MAX_PER_RUN = 200


class TokenRefreshError(Exception):
    pass


def refresh_token_row(db: Session, token: OAuthToken, *, now: Optional[datetime] = None) -> None:
    """Refresh one Instagram Login token in place and commit. Raises TokenRefreshError."""
    from app.services import instagram_login_client as ig_login

    now = now or datetime.utcnow()
    try:
        refreshed = ig_login.refresh_long_lived_token(decrypt_token(token.access_token))
    except ig_login.InstagramLoginError as e:
        raise TokenRefreshError(str(e)) from e
    new_token = refreshed.get("access_token")
    if not new_token:
        raise TokenRefreshError("Meta did not return a refreshed token.")
    token.access_token = encrypt_token(new_token)
    if refreshed.get("expires_in"):
        token.expires_at = now + timedelta(seconds=int(refreshed["expires_in"]))
    db.commit()


def refresh_expiring_tokens(db: Session, *, now: Optional[datetime] = None) -> int:
    """Refresh Instagram Login tokens that expire within REFRESH_WITHIN. Returns the count refreshed."""
    now = now or datetime.utcnow()
    rows = (
        db.query(OAuthToken)
        .filter(
            OAuthToken.provider == OAuthProvider.INSTAGRAM_DM,
            OAuthToken.scope.like("%login_type:instagram_login%"),
            OAuthToken.expires_at.isnot(None),
            OAuthToken.expires_at > now,  # an expired token cannot be refreshed: the org reconnects
            OAuthToken.expires_at <= now + REFRESH_WITHIN,
        )
        .order_by(OAuthToken.expires_at)
        .limit(MAX_PER_RUN)
        .all()
    )
    refreshed = 0
    for token in rows:
        issued = getattr(token, "updated_at", None) or getattr(token, "created_at", None)
        if issued is not None and now - issued < MIN_TOKEN_AGE:
            continue  # Meta refuses to refresh a token younger than a day
        org_id = token.org_id  # read before a rollback expires the row
        try:
            refresh_token_row(db, token, now=now)
            refreshed += 1
        except Exception as e:  # one org's failure must not stop the others
            db.rollback()
            logger.warning("instagram_dm token refresh failed org=%s: %s", org_id, type(e).__name__)
    return refreshed

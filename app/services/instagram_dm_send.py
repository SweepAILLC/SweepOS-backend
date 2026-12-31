"""Send a DM typed by a person in the Sweep Conversations inbox.

Meta's rules (Messenger Platform / Instagram Messaging policy):
- Within 24 hours of the lead's last message, any reply is allowed.
- From 24 hours to 7 days, only a reply written by a person, sent with the HUMAN_AGENT tag.
  The app needs Meta's approval for the Human Agent feature; until then Meta refuses these.
- After 7 days nothing can be sent until the lead writes again.

The message Meta returns an id for is stored straight away. Meta also sends the business's
own message back as an echo webhook with the same id, which then finds the row and is skipped.
"""
from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Dict, Optional, Tuple

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.encryption import decrypt_token, encrypt_token
from app.models.instagram_conversation import InstagramConversation
from app.models.instagram_dm_event import InstagramDmEvent
from app.models.oauth_token import OAuthProvider, OAuthToken
from app.services import instagram_login_client as ig_login
from app.services import meta_graph_client as meta
from app.services.instagram_dm_ingest import upsert_conversation
from app.services.instagram_dm_pipeline import has_booking_link, mark_pitched

logger = logging.getLogger(__name__)

STANDARD_WINDOW = timedelta(hours=24)
HUMAN_AGENT_WINDOW = timedelta(days=7)
# Instagram rejects message text over 1000 characters.
MAX_TEXT_CHARS = 1000
SENT_BY_SWEEP_USER = "human_sweep"


class SendError(Exception):
    def __init__(self, message: str, *, status_code: int = 502):
        super().__init__(message)
        self.status_code = status_code


def _aware(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def window_state(last_inbound_at: Optional[datetime], now: datetime) -> str:
    """'open' (any reply), 'human_agent' (person-written reply with the tag), or 'closed'."""
    last = _aware(last_inbound_at)
    if last is None:
        return "closed"
    age = now - last
    if age < STANDARD_WINDOW:
        return "open"
    if age < HUMAN_AGENT_WINDOW:
        return "human_agent"
    return "closed"


def _connection(db: Session, org_id: uuid.UUID) -> Tuple[str, str, Dict[str, str], str]:
    """(login_type, token, scope parts, account id) of the org's Instagram DM connection."""
    row = (
        db.query(OAuthToken)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .first()
    )
    if not row or not row.access_token or not row.account_id:
        raise SendError("Instagram is not connected for this workspace.", status_code=409)
    scope = dict(p.partition(":")[::2] for p in (row.scope or "").split("|") if ":" in p)
    login_type = scope.get("login_type") or ("facebook_login_for_business" if scope.get("page_id") else "")
    return login_type, decrypt_token(row.access_token), scope, str(row.account_id)


def _post_message(login_type: str, token: str, scope: Dict[str, str], account_id: str, params: Dict[str, str]) -> Dict:
    if login_type == "instagram_login":
        url = f"{ig_login._GRAPH_BASE}/{ig_login._graph_version()}/{account_id}/messages"
        return ig_login._request("POST", url, params={**params, "access_token": token})
    page_id = scope.get("page_id")
    if not page_id:
        raise SendError("Reconnect Instagram to send messages from Sweep.", status_code=409)
    return meta._post(f"{page_id}/messages", {**params, "access_token": token})


def send_text(
    db: Session,
    org_id: uuid.UUID,
    conv: InstagramConversation,
    text: str,
    *,
    user_id: Optional[uuid.UUID],
    now: Optional[datetime] = None,
) -> InstagramDmEvent:
    text = (text or "").strip()
    if not text:
        raise SendError("Type a message first.", status_code=422)
    if len(text) > MAX_TEXT_CHARS:
        raise SendError(f"Instagram messages can be at most {MAX_TEXT_CHARS} characters.", status_code=422)
    recipient = conv.ig_participant_id or conv.ig_thread_id
    if not recipient:
        raise SendError("This conversation has no Instagram recipient.", status_code=409)

    now = now or datetime.now(timezone.utc)
    state = window_state(conv.last_inbound_at, now)
    if state == "closed":
        raise SendError(
            "Instagram only allows replies within 7 days of the lead's last message. "
            "They need to message you again first.",
            status_code=409,
        )

    login_type, token, scope, account_id = _connection(db, org_id)
    params: Dict[str, str] = {
        "recipient": json.dumps({"id": recipient}),
        "message": json.dumps({"text": text}),
    }
    if state == "human_agent":
        params["messaging_type"] = "MESSAGE_TAG"
        params["tag"] = "HUMAN_AGENT"
    else:
        params["messaging_type"] = "RESPONSE"

    try:
        data = _post_message(login_type, token, scope, account_id, params)
    except (ig_login.InstagramLoginError, meta.MetaGraphError) as e:
        logger.warning(
            "instagram_dm send failed org=%s thread=%s window=%s: %s", org_id, conv.id, state, type(e).__name__
        )
        if isinstance(e, meta.MetaRateLimitError) or getattr(e, "status_code", None) == 429 or "rate limit" in str(e).lower():
            raise SendError(
                "Instagram is limiting requests for this account right now. Your reply was not sent; try again in a few minutes.",
                status_code=429,
            ) from e
        if state == "human_agent":
            raise SendError(
                "Instagram refused the reply. Replies more than 24 hours after the lead's last message "
                "need Meta's Human Agent approval for the Sweep app.",
                status_code=409,
            ) from e
        raise SendError("Instagram did not accept the message. Try again in a moment.") from e

    mid = str((data or {}).get("message_id") or "")
    if not mid:
        raise SendError("Instagram did not confirm the message.")

    stored = upsert_conversation(
        db, org_id, participant_id=conv.ig_thread_id, sent_at=now, inbound=False, referral=None, source_type="dm"
    )
    if stored is None:
        db.rollback()
        raise SendError("Your reply was sent, but someone deleted this conversation in the meantime.", status_code=409)
    table = InstagramDmEvent.__table__
    stmt = pg_insert(table).values(
        id=uuid.uuid4(),
        org_id=org_id,
        conversation_id=conv.id,
        direction="outbound",
        sent_by=SENT_BY_SWEEP_USER,
        sent_at=now,
        rep_user_id=user_id,
        message_type="text",
        text_encrypted=encrypt_token(text),
        raw_ig_message_id=mid[:255],
    )
    # The echo webhook can land first; then mark that row as sent from Sweep by this user.
    stmt = stmt.on_conflict_do_update(
        index_elements=["org_id", "raw_ig_message_id"],
        set_={"sent_by": SENT_BY_SWEEP_USER, "rep_user_id": user_id},
    ).returning(table.c.id)
    stored_id = db.execute(stmt).scalar_one()
    if has_booking_link(text):
        mark_pitched(conv, now)
    db.commit()
    logger.info("instagram_dm sent org=%s thread=%s user=%s window=%s", org_id, conv.id, user_id, state)
    return db.get(InstagramDmEvent, stored_id)

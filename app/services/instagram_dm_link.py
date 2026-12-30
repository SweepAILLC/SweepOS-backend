"""Link an Instagram conversation to a lead or client that is already on the Pipeline.

A conversation finds its card by Instagram handle. When the card was made another way (a
booking, a form, a payment) it usually has a name and an email but no handle, so a person
picks it here. Suggestions compare the handle with each card's handle, name and email.
"""
from __future__ import annotations

import logging
import re
import uuid
from typing import List, Optional, Tuple

from sqlalchemy import and_, case, func, literal, or_
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from app.models.client import Client
from app.models.instagram_conversation import InstagramConversation
from app.services.client_merge_service import after_merge, merge_into
from app.services.instagram_dm_assignment import is_pre_booking
from app.services.instagram_dm_pipeline import _handle

logger = logging.getLogger(__name__)

MAX_RESULTS = 8
# Shorter names and handles match too many people to be worth suggesting.
MIN_NAME_CHARS = 5
MIN_EMAIL_CHARS = 6
# Client.meta key: the conversation whose handle was copied onto the card by linking.
HANDLE_FROM_THREAD = "instagram_from_thread"


class LinkError(Exception):
    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


def display_name(first: Optional[str], last: Optional[str], email: Optional[str], instagram: Optional[str]) -> str:
    full = " ".join(p.strip() for p in (first, last) if p and p.strip())
    if full:
        return full
    if email and email.strip():
        return email.strip()
    handle = _handle(instagram)
    return f"@{handle}" if handle else "Unnamed lead"


def _norm(value: Optional[str]) -> str:
    return re.sub(r"[^a-z0-9]", "", (value or "").lower())


def _norm_sql(column):
    return func.regexp_replace(func.lower(func.coalesce(column, "")), "[^a-z0-9]", "", "g")


def _like(q: str) -> str:
    return "%" + q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"


def _client_handle_sql():
    return func.lower(func.ltrim(func.trim(Client.instagram), "@"))


def find_clients(
    db: Session, org_id: uuid.UUID, conv: InstagramConversation, q: str = ""
) -> List[Tuple[Client, Optional[str]]]:
    """Cards to link this conversation to, best first, each with why it matched ("instagram",
    "email", "name", or None for a plain search hit). Without q, only likely matches."""
    handle = _handle(conv.participant_username) or ""
    norm_handle = _norm(handle)
    name = _norm_sql(func.concat(func.coalesce(Client.first_name, ""), func.coalesce(Client.last_name, "")))
    same_handle = and_(literal(bool(handle)), _client_handle_sql() == handle)
    same_email = and_(
        literal(len(norm_handle) >= MIN_EMAIL_CHARS), _norm_sql(func.split_part(Client.email, "@", 1)) == norm_handle
    )
    same_name = and_(
        literal(bool(norm_handle)),
        func.trim(func.coalesce(Client.first_name, "")) != "",
        func.trim(func.coalesce(Client.last_name, "")) != "",
        func.length(name) >= MIN_NAME_CHARS,
        func.strpos(norm_handle, name) > 0,
    )
    match = case((same_handle, "instagram"), (same_email, "email"), (same_name, "name"), else_=None)
    rank = case((same_handle, 0), (same_email, 1), (same_name, 2), else_=3)
    query = db.query(Client, match).filter(Client.org_id == org_id)
    if conv.client_id:
        query = query.filter(Client.id != conv.client_id)
    q = " ".join((q or "").split())
    if q:
        like = _like(q.lstrip("@") or q)
        full = func.concat(func.coalesce(Client.first_name, ""), " ", func.coalesce(Client.last_name, ""))
        query = query.filter(or_(full.ilike(like), Client.email.ilike(like), Client.instagram.ilike(like)))
    else:
        query = query.filter(or_(same_handle, same_email, same_name))
    rows = query.order_by(rank, func.length(name).desc() if not q else name, Client.id).limit(MAX_RESULTS).all()
    return [(client, why) for client, why in rows]


def threads_like_client(client: Client):
    """SQL condition: conversations whose handle looks like this card, and their sort rank.
    None when the card has nothing to compare."""
    username = InstagramConversation.participant_username
    checks = []
    handle = _handle(client.instagram)
    if handle:
        checks.append(func.lower(username) == handle)
    local = _norm((client.email or "").split("@")[0])
    if len(local) >= MIN_EMAIL_CHARS:
        checks.append(_norm_sql(username) == local)
    first, last = _norm(client.first_name), _norm(client.last_name)
    if first and last and len(first + last) >= MIN_NAME_CHARS:
        checks.append(func.strpos(_norm_sql(username), first + last) > 0)
    if not checks:
        return None
    return or_(*checks), case(*[(c, i) for i, c in enumerate(checks)], else_=len(checks))


def link(
    db: Session, org_id: uuid.UUID, conv: InstagramConversation, client_id: uuid.UUID, *, merge_current: bool = False
) -> bool:
    """Put the conversation on an existing card. With merge_current, the card it was on is
    folded into the new one (that card is deleted); otherwise that card stays as it is.
    Returns True when two cards were combined. Commits."""
    client = db.query(Client).filter(Client.id == client_id, Client.org_id == org_id).first()
    if client is None:
        raise LinkError(404, "That lead or client no longer exists.")
    current = None
    if conv.client_id and conv.client_id != client.id:
        current = db.query(Client).filter(Client.id == conv.client_id, Client.org_id == org_id).first()
    merged = bool(merge_current and current is not None)
    if merged:
        merge_into(db, org_id, client, [current])
    conv.client_id = client.id
    conv.is_lead = True
    handle = _handle(conv.participant_username)
    if handle and not _handle(client.instagram):
        client.instagram = handle
        client.meta = {**(client.meta if isinstance(client.meta, dict) else {}), HANDLE_FROM_THREAD: str(conv.id)}
        flag_modified(client, "meta")
    # The conversation's owner gets setter credit only where nobody has it yet.
    if client.setter_user_id is None and conv.assigned_rep_user_id is not None:
        client.setter_user_id = conv.assigned_rep_user_id
    db.commit()
    if merged:
        after_merge(db, org_id, client)
    logger.info("instagram_dm link org=%s thread=%s client=%s merged=%s", org_id, conv.id, client_id, merged)
    return merged


def unlink(db: Session, org_id: uuid.UUID, conv: InstagramConversation) -> None:
    """Take the conversation off its card. The card stays, minus what linking put on it, so the
    next stage change does not find the same card by handle again. Commits."""
    client = None
    if conv.client_id:
        client = db.query(Client).filter(Client.id == conv.client_id, Client.org_id == org_id).first()
    conv.client_id = None
    if client is not None:
        meta = dict(client.meta) if isinstance(client.meta, dict) else {}
        if meta.pop(HANDLE_FROM_THREAD, None) == str(conv.id):
            if _handle(client.instagram) == _handle(conv.participant_username):
                client.instagram = None
            client.meta = meta
            flag_modified(client, "meta")
            # Credit follows the conversation's owner until the lead books.
            if is_pre_booking(client) and client.setter_user_id == conv.assigned_rep_user_id:
                client.setter_user_id = None
    db.commit()
    logger.info("instagram_dm unlink org=%s thread=%s", org_id, conv.id)

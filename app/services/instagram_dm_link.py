"""Link an Instagram conversation to a lead or client that is already on the Pipeline.

A conversation finds its card by Instagram handle. When the card was made another way (a
booking, a form, a payment) it usually has a name and an email but no handle, so a person
picks it here. Suggestions compare the handle with each card's handle, name and email.
"""
from __future__ import annotations

import logging
import re
import uuid
from typing import Dict, List, Optional, Tuple

from sqlalchemy import and_, case, func, literal, or_
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from app.models.client import CREDIT_META, LINKS_META, Client, LifecycleState, changes_link_records
from app.models.client_checkin import ClientCheckIn
from app.models.instagram_conversation import InstagramConversation
from app.models.manual_payment import ManualPayment
from app.models.sales_call_form import SalesCallForm
from app.models.stripe_payment import StripePayment
from app.models.user import User
from app.models.whop_payment import WhopPayment
from app.services.checkin_sync import is_calendar_placeholder_email, not_calendar_placeholder
from app.services.client_merge_service import after_merge, merge_into
from app.services.instagram_dm_assignment import is_pre_booking
from app.services.instagram_dm_pipeline import _handle, made_from_chat

logger = logging.getLogger(__name__)

MAX_RESULTS = 8
# Shorter names and handles match too many people to be worth suggesting.
MIN_NAME_CHARS = 5
MIN_EMAIL_CHARS = 6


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
    query = db.query(Client, match).filter(Client.org_id == org_id, not_calendar_placeholder())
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


MOVED = "This conversation was moved to another card in the meantime. Nothing was changed."


def _meta(client: Client, key: str, empty):
    meta = client.meta if isinstance(client.meta, dict) else {}
    return type(empty)(meta.get(key) or empty)


def _links(client: Client) -> dict:
    return _meta(client, LINKS_META, {})


def _set(client: Client, links: dict, credit: list) -> None:
    changes_link_records(client)
    meta = dict(client.meta) if isinstance(client.meta, dict) else {}
    meta.pop(LINKS_META, None)
    meta.pop(CREDIT_META, None)
    if links:
        meta[LINKS_META] = links
        if len(credit) > 1:
            meta[CREDIT_META] = credit
    client.meta = meta
    flag_modified(client, "meta")


def is_linked_by_hand(client: Client) -> bool:
    """A person put a conversation on this card, so the card did not come from the chat."""
    return bool(_links(client))


def _text(user_id: Optional[uuid.UUID]) -> Optional[str]:
    return str(user_id) if user_id else None


def record_credit(client: Client, conv: InstagramConversation, previous: Optional[uuid.UUID]) -> None:
    """Note that this linked conversation just changed the card's setter from previous, so
    unlinking can undo it."""
    links, thread = _links(client), str(conv.id)
    if thread not in links:
        return
    credit = _meta(client, CREDIT_META, [])
    if not credit or credit[-1][1] != _text(previous):
        # Someone else set the setter since: that is what undoing goes back to.
        credit = [[None, _text(previous)]]
    credit = [c for c in credit if c[0] != thread] + [[thread, _text(client.setter_user_id)]]
    _set(client, links, credit)


def _has_booked(db: Session, client: Client) -> bool:
    """Whether the lead ever got as far as booking. A lead can fall back to an earlier stage, or go
    to Dead without booking, so there it takes a sales call or a payment. A card moved to Booked by
    hand and back out with neither leaves nothing to see, and counts as not booked."""
    if not is_pre_booking(client) and client.lifecycle_state != LifecycleState.DEAD:
        return True
    if (client.meta or {}).get("no_close"):
        return True
    call = db.query(ClientCheckIn.id).filter(
        ClientCheckIn.org_id == client.org_id,
        ClientCheckIn.client_id == client.id,
        ClientCheckIn.is_sales_call.is_(True),
    )
    return call.first() is not None or any(
        db.query(model.id).filter(model.org_id == client.org_id, model.client_id == client.id).first()
        for model in (SalesCallForm, ManualPayment, StripePayment, WhopPayment)
    )


def _credit_can_go(client: Client, filled: dict) -> bool:
    """A lead that booked while the conversation was linked keeps its setter."""
    if is_pre_booking(client):
        return True
    return filled.get("stage") is not None and not filled.get("booked")


def undo_link(db: Session, client: Client, conv: InstagramConversation) -> None:
    """Put the card back to how it was before this conversation was linked, and nothing else."""
    links, thread = _links(client), str(conv.id)
    filled = links.pop(thread, None)
    if filled is None:
        return
    if filled.get("handle") and _handle(client.instagram) == _handle(conv.participant_username):
        client.instagram = None
    credit = _meta(client, CREDIT_META, [])
    gives_credit = bool(credit) and credit[-1] == [thread, _text(client.setter_user_id)]
    credit = [c for c in credit if c[0] != thread]
    _set(client, links, credit)
    if not gives_credit or not _credit_can_go(client, filled):
        return
    # Back to the credit from before, skipping people whose account is gone.
    previous = client.setter_user_id
    client.setter_user_id = None
    while credit:
        user_id = credit[-1][1]
        if user_id is None or db.query(User.id).filter(User.id == uuid.UUID(user_id)).first():
            client.setter_user_id = uuid.UUID(user_id) if user_id else None
            break
        credit.pop()
    _set(client, links, credit)
    if client.setter_user_id is None and previous is not None:
        # Another conversation on the card may still have an owner to credit.
        other = (
            db.query(InstagramConversation)
            .filter(
                InstagramConversation.org_id == client.org_id,
                InstagramConversation.client_id == client.id,
                InstagramConversation.id != conv.id,
                InstagramConversation.assigned_rep_user_id.isnot(None),
            )
            .order_by(InstagramConversation.id)
            .first()
        )
        if other:
            client.setter_user_id = other.assigned_rep_user_id
            record_credit(client, other, None)


def lock_cards(
    db: Session, org_id: uuid.UUID, conv: InstagramConversation, target: Optional[uuid.UUID] = None
) -> Dict[uuid.UUID, Client]:
    """Hold the cards involved, then the conversation, and read them again. Always cards first,
    in id order, so two people changing the same card take turns instead of blocking each other."""
    seen = conv.client_id
    cards = (
        db.query(Client)
        .filter(Client.id.in_([i for i in (seen, target) if i]), Client.org_id == org_id)
        .order_by(Client.id)
        .populate_existing()
        .with_for_update()
        .all()
    )
    found = db.query(InstagramConversation).filter(
        InstagramConversation.id == conv.id, InstagramConversation.org_id == org_id
    ).populate_existing().with_for_update().one_or_none()
    if found is None:
        raise LinkError(404, "This conversation no longer exists.")
    if conv.client_id != seen:
        raise LinkError(409, MOVED)
    return {c.id: c for c in cards}


def link(
    db: Session,
    org_id: uuid.UUID,
    conv: InstagramConversation,
    client_id: uuid.UUID,
    *,
    merge_card_id: Optional[uuid.UUID] = None,
) -> bool:
    """Put the conversation on an existing card. merge_card_id is the card it is on now, as
    the person saw it when they chose to combine: that card is folded into the new one and
    deleted. Without it, the old card stays. Returns True when two cards were combined. Commits."""
    cards = lock_cards(db, org_id, conv, client_id)
    if merge_card_id is not None and conv.client_id != merge_card_id:
        raise LinkError(409, MOVED)
    if merge_card_id == client_id:
        raise LinkError(409, "This conversation is already on that card.")
    client = cards.get(client_id)
    if client is None or is_calendar_placeholder_email(client.email):
        raise LinkError(404, "That lead or client no longer exists.")
    conv.is_lead = True
    if conv.client_id == client.id:
        db.commit()
        return False
    current = cards.get(conv.client_id)
    if merge_card_id is not None and current is None:
        raise LinkError(404, "The card to combine no longer exists.")
    merged = merge_card_id is not None
    thread = str(conv.id)
    if merged:
        if thread not in _links(current):
            # Not linked by hand: the chat made this card, or found it by handle.
            made = made_from_chat(current, conv)
            setter, credit = _text(current.setter_user_id), _meta(current, CREDIT_META, [])
            known = bool(credit) and credit[-1][1] == setter
            if setter and not known and (made or current.setter_user_id == conv.assigned_rep_user_id):
                credit = [[None, None], [thread, setter]]
            record = {"handle": made, "stage": None}
            if _has_booked(db, current):
                # The lead booked out of this chat, so its setter stays earned.
                record["booked"] = True
            _set(current, {**_links(current), thread: record}, credit)
        merge_into(db, org_id, client, [current])
    else:
        if current is not None:
            undo_link(db, current, conv)
        stage = None if is_pre_booking(client) else client.lifecycle_state.value
        _set(client, {**_links(client), thread: {"handle": False, "stage": stage}}, _meta(client, CREDIT_META, []))
    conv.client_id = client.id
    handle = _handle(conv.participant_username)
    if handle and not _handle(client.instagram):
        client.instagram = handle
        links = _links(client)
        _set(client, {**links, thread: {**links[thread], "handle": True}}, _meta(client, CREDIT_META, []))
    # The conversation's owner gets setter credit only where nobody has it yet.
    if client.setter_user_id is None and conv.assigned_rep_user_id is not None:
        client.setter_user_id = conv.assigned_rep_user_id
        record_credit(client, conv, None)
    db.commit()
    if merged:
        after_merge(db, org_id, client)
    logger.info("instagram_dm link org=%s thread=%s client=%s merged=%s", org_id, conv.id, client_id, merged)
    return merged


def unlink(db: Session, org_id: uuid.UUID, conv: InstagramConversation) -> None:
    """Take the conversation off its card. The card stays, minus what linking put on it, so the
    next stage change does not find the same card by handle again. Commits."""
    client = lock_cards(db, org_id, conv).get(conv.client_id)
    conv.client_id = None
    if client is not None:
        undo_link(db, client, conv)
    db.commit()
    logger.info("instagram_dm unlink org=%s thread=%s", org_id, conv.id)

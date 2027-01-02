"""Conversation tags: custom labels, plus stage tags that place the lead in a pipeline column.

A stage tag is not stored on the thread. Tagging links the thread to a client (found by
Instagram handle, or created) and moves that client's card; the thread's stage is then read
back from the card, so moving the card on the Pipeline board changes the tag too.
"""
from __future__ import annotations

import logging
import re
import uuid
from datetime import datetime
from typing import Dict, List, Optional

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.models.client import MERGED_META, Client, LifecycleState
from app.models.instagram_conversation import InstagramConversation

logger = logging.getLogger(__name__)

# Stage tag -> pipeline column.
STAGE_TO_STATE: Dict[str, LifecycleState] = {
    "cold_lead": LifecycleState.COLD_LEAD,
    "engaged_lead": LifecycleState.ENGAGED,
    "booked": LifecycleState.BOOKED,
    "no_show": LifecycleState.NO_SHOW,
    "no_close": LifecycleState.NO_CLOSE,
    "closed": LifecycleState.ACTIVE,
}
# Pipeline column -> stage tag (Offboarding clients were closed; Dead has no stage tag).
STATE_TO_STAGE: Dict[str, str] = {
    LifecycleState.COLD_LEAD.value: "cold_lead",
    LifecycleState.ENGAGED.value: "engaged_lead",
    LifecycleState.BOOKED.value: "booked",
    LifecycleState.NO_SHOW.value: "no_show",
    LifecycleState.NO_CLOSE.value: "no_close",
    LifecycleState.ACTIVE.value: "closed",
    LifecycleState.OFFBOARDING.value: "closed",
}
MAX_TAGS = 10
MAX_TAG_CHARS = 32


def stage_for_state(state: object) -> Optional[str]:
    if state is None:
        return None
    return STATE_TO_STAGE.get(state.value if hasattr(state, "value") else str(state))


def states_for_stage(stage: str) -> List[LifecycleState]:
    return [LifecycleState(s) for s, tag in STATE_TO_STAGE.items() if tag == stage]


def clean_tags(raw: List[str]) -> List[str]:
    """Trim, drop blanks and case-insensitive repeats, cap count and length."""
    out: List[str] = []
    seen = set()
    for t in raw or []:
        if not isinstance(t, str):
            continue
        t = " ".join(t.split())[:MAX_TAG_CHARS]
        if not t or t.lower() in seen:
            continue
        seen.add(t.lower())
        out.append(t)
    if len(out) > MAX_TAGS:
        raise ValueError(f"A conversation can have at most {MAX_TAGS} tags.")
    return out


def _handle(username: Optional[str]) -> Optional[str]:
    h = (username or "").strip().lstrip("@").lower()
    return h or None


# Client.meta key on a card created from a conversation: that conversation's id.
CHAT_CARD_META = "instagram_card_thread"


def made_from_chat(client: Client, conv: InstagramConversation) -> bool:
    """The chat created this card, rather than finding it by handle. Cards from before the
    mark existed are recognized by their name, which was the handle."""
    meta = client.meta if isinstance(client.meta, dict) else {}
    if meta.get(CHAT_CARD_META):
        return meta[CHAT_CARD_META] == str(conv.id)
    came_by_form = client.source_funnel_id or client.opted_in_at or meta.get("prospect") or meta.get("ghl_contact_id")
    return not came_by_form and _handle(client.first_name) in {"instagram lead", _handle(conv.participant_username)}


def _find_or_create_client(db: Session, org_id: uuid.UUID, conv: InstagramConversation) -> Client:
    """The thread's card, held for a change: the one it is on, else one with the same handle,
    else a new one. Raises LinkError when the thread moves to another card meanwhile."""
    from app.services.instagram_dm_link import lock_cards

    handle, same_handle = _handle(conv.participant_username), None
    if handle and not conv.client_id:
        same_handle = (
            db.query(Client.id)
            .filter(Client.org_id == org_id, func.lower(func.ltrim(func.trim(Client.instagram), "@")) == handle)
            .order_by(Client.created_at)
            .limit(1)
            .scalar()
        )
    client = lock_cards(db, org_id, conv, same_handle).get(conv.client_id or same_handle)
    if client:
        return client
    client = Client(
        org_id=org_id,
        first_name=conv.participant_username or "Instagram lead",
        instagram=conv.participant_username,
        source_channel="paid" if conv.source_type == "ad" else "organic",
        meta={CHAT_CARD_META: str(conv.id)},
    )
    db.add(client)
    db.flush()
    return client


def set_stage(db: Session, org_id: uuid.UUID, conv: InstagramConversation, stage: str) -> Client:
    """Move the thread's lead to the stage's pipeline column (creating the card if needed)."""
    from app.services.client_automation import apply_manual_lifecycle_change

    if stage not in STAGE_TO_STATE:
        raise ValueError(f"stage must be one of {sorted(STAGE_TO_STATE)}")
    if not conv.is_lead:
        raise ValueError("Turn Lead on for this conversation before giving it a pipeline stage.")
    new_state = STAGE_TO_STATE[stage]
    client = _find_or_create_client(db, org_id, conv)
    if not conv.is_lead:
        # Turned off by someone else while this waited for the card.
        raise ValueError("Turn Lead on for this conversation before giving it a pipeline stage.")
    prev = stage_for_state(client.lifecycle_state)
    prev_value = getattr(client.lifecycle_state, "value", client.lifecycle_state)
    entered_dead = new_state == LifecycleState.DEAD and prev_value != LifecycleState.DEAD.value
    # Owner-at-booking: stamp setter credit from the current owner before the card can
    # leave the pre-booking columns, so a move to Booked freezes it on this owner.
    from app.services.instagram_dm_assignment import sync_setter
    from app.services.instagram_dm_link import record_credit

    # An unowned thread says nothing about credit, so it must not clear the card's setter.
    previous = client.setter_user_id
    if conv.assigned_rep_user_id is not None and sync_setter(client, conv.assigned_rep_user_id):
        record_credit(client, conv, previous)
    apply_manual_lifecycle_change(client, new_state)
    conv.client_id = client.id
    if entered_dead:
        from app.services.call_insight_service import on_client_became_dead

        nested = db.begin_nested()
        try:
            on_client_became_dead(db, org_id, client)
            nested.commit()
        except Exception:
            nested.rollback()
            logger.warning("instagram_dm stage: dead lifecycle hook failed client=%s", client.id)
    db.commit()
    try:
        from app.services.health_score_cache_service import invalidate_health_score_cache

        invalidate_health_score_cache(db, client.id, org_id)
    except Exception:
        logger.warning("instagram_dm stage: health cache invalidation failed client=%s", client.id)
    logger.info("instagram_dm stage org=%s thread=%s %s -> %s", org_id, conv.id, prev, stage)
    return client


# Booking pages a setter sends when pitching a call. Matched on outbound text only.
BOOKING_LINK_RE = re.compile(
    r"(calendly\.com/|cal\.com/|savvycal\.com/|tidycal\.com/|youcanbook\.me|oncehub\.com/|"
    r"zcal\.co/|meetings\.hubspot\.com/|/widget/booking/|/booking/|/book-a-call|/book-call|/apply)",
    re.IGNORECASE,
)
PITCHED_TAG = "pitched"


def has_booking_link(text: Optional[str]) -> bool:
    return bool(text) and bool(BOOKING_LINK_RE.search(text))


def mark_pitched(conv: InstagramConversation, at: datetime) -> bool:
    """Record the first pitch on the thread. Later pitches keep the first time. Caller commits."""
    if conv.pitched_at is not None:
        return False
    conv.pitched_at = at
    return True


def tags_pitch(tags: List[str]) -> bool:
    return any(t.lower() == PITCHED_TAG for t in tags or [])


class LeadChange:
    def __init__(self, card_removed: bool = False, card_kept_reason: Optional[str] = None):
        self.card_removed = card_removed
        self.card_kept_reason = card_kept_reason


# Columns a friend or family member could sit in; a client past these is real history.
_LEAD_STATES = {
    LifecycleState.COLD_LEAD.value,
    LifecycleState.ENGAGED.value,
    LifecycleState.BOOKED.value,
    LifecycleState.NO_SHOW.value,
    LifecycleState.NO_CLOSE.value,
    LifecycleState.DEAD.value,
}


def card_kept_reason(
    db: Session, org_id: uuid.UUID, client: Client, conv: InstagramConversation
) -> Optional[str]:
    """Why the card stays on the Pipeline when Lead is turned off for conv, or None when it goes.

    One rule: a card goes only when it exists just because of this chat. It stays when a person
    linked a conversation to it or combined it with another card, when another conversation is
    still on it, and when it holds anything the chat did not put there. Renaming a card the chat
    made does not change that it is only this chat's lead."""
    from app.models.client_checkin import ClientCheckIn
    from app.models.fathom_call_record import FathomCallRecord
    from app.models.manual_payment import ManualPayment
    from app.models.stripe_payment import StripePayment
    from app.models.sales_call_form import SalesCallForm
    from app.models.whop_payment import WhopPayment
    from app.services.instagram_dm_link import hand_linked_threads

    state = getattr(client.lifecycle_state, "value", client.lifecycle_state)
    if state not in _LEAD_STATES:
        return "they are a client"
    for model in (StripePayment, WhopPayment, ManualPayment):
        if db.query(model.id).filter(model.org_id == org_id, model.client_id == client.id).first():
            return "they have payments"
    if db.query(ClientCheckIn.id).filter(ClientCheckIn.org_id == org_id, ClientCheckIn.client_id == client.id).first():
        return "they have calls on the calendar"
    if db.query(FathomCallRecord.id).filter(
        FathomCallRecord.org_id == org_id, FathomCallRecord.client_id == client.id
    ).first():
        return "they have recorded calls"
    if db.query(SalesCallForm.id).filter(SalesCallForm.org_id == org_id, SalesCallForm.client_id == client.id).first():
        return "they have a Close Survey"
    meta = client.meta if isinstance(client.meta, dict) else {}
    mark = meta.get(CHAT_CARD_META)
    # Taking this chat off the card it made and putting it back is not a link to someone else's card.
    if hand_linked_threads(client) - ({str(conv.id)} if mark == str(conv.id) else set()):
        return "it was linked by hand"
    if meta.get(MERGED_META):
        return "it was combined with another card"
    if (
        db.query(InstagramConversation.id)
        .filter(
            InstagramConversation.org_id == org_id,
            InstagramConversation.client_id == client.id,
            InstagramConversation.id != conv.id,
        )
        .first()
    ):
        return "another conversation is on it"
    # Not made from the chat alone: a form, a booking, an import or a person filled it in.
    if client.source_funnel_id or client.opted_in_at or meta.get("prospect") or meta.get("ghl_contact_id"):
        return "they came in through a form"
    if client.get_all_emails_normalized() or (client.phone or "").strip():
        return "it has their contact details"
    # Cards from before the mark existed are recognized by their name, which was the handle: any
    # other name there may mean a person made the card.
    made_names = {"instagram lead", _handle(client.instagram), _handle(conv.participant_username)}
    named_by_hand = _handle(client.first_name) not in made_names or (client.last_name or "").strip()
    if (
        (not mark and named_by_hand)
        or (client.notes or "").strip()
        or client.offer_enrollment
        or client.dialed_at
        or client.stripe_customer_id
        or client.lead_priority_override
        or client.estimated_mrr
        or client.program_start_date
    ):
        return "someone added details to it"
    return None


def set_lead(
    db: Session,
    org_id: uuid.UUID,
    conv: InstagramConversation,
    is_lead: bool,
    allow_card_removal: bool = True,
) -> LeadChange:
    """Turn the lead toggle on or off. Off removes the thread's pipeline card when the card is
    only this chat's lead; any other card stays and is only unlinked (card_kept_reason).
    Without allow_card_removal it raises LinkError instead of deleting a card."""
    from app.services.client_delete_service import purge_client_dependencies
    from app.services.instagram_dm_link import LinkError, lock_cards, undo_link

    change = LeadChange()
    cards = {} if is_lead else lock_cards(db, org_id, conv)
    client = cards.get(conv.client_id) if conv.client_id else None
    reason = card_kept_reason(db, org_id, client, conv) if client is not None else None
    if client is not None and not reason and not allow_card_removal:
        raise LinkError(409, "Their Pipeline card changed in the meantime. Nothing was changed. Try again.")
    conv.is_lead = bool(is_lead)
    if not is_lead:
        from app.services.dm_sales_signal_service import forget_thread

        # Friends and family: their messages stop counting toward DM themes and stall points.
        forget_thread(db, conv)
    if not is_lead and conv.client_id:
        conv.client_id = None
        if client is not None:
            if reason:
                change.card_kept_reason = reason
                undo_link(db, client, conv)
            else:
                purge_client_dependencies(db, org_id, client.id)
                db.query(Client).filter(Client.id == client.id, Client.org_id == org_id).delete(
                    synchronize_session=False
                )
                change.card_removed = True
    db.commit()
    logger.info(
        "instagram_dm lead org=%s thread=%s is_lead=%s card_removed=%s",
        org_id, conv.id, conv.is_lead, change.card_removed,
    )
    return change

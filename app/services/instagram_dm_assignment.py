"""Conversation ownership: who on the team works an Instagram DM thread.

The owner (InstagramConversation.assigned_rep_user_id) is the thread's setter. Setter credit
is stamped on the linked client (Client.setter_user_id) and follows the owner only while the
lead is pre-booking; once the card reaches Booked or later the credit is frozen, so the
person who owned the thread when it booked keeps it. If nobody owned it at booking, the
next assignment fills the empty credit.

Admins and owners can assign any thread to any org member. Members can claim an
unassigned thread for themselves and release only threads they own.
"""
from __future__ import annotations

import logging
import uuid
from typing import Optional

from sqlalchemy.orm import Session

from app.models.client import Client, LifecycleState
from app.models.instagram_conversation import InstagramConversation
from app.services.org_members import list_org_member_options

logger = logging.getLogger(__name__)

# Pipeline columns where setter credit still follows the owner.
PRE_BOOKING_STATES = frozenset({LifecycleState.COLD_LEAD.value, LifecycleState.ENGAGED.value})


class AssignmentError(Exception):
    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


def _state_value(state: object) -> Optional[str]:
    if state is None:
        return None
    return state.value if hasattr(state, "value") else str(state)


def is_pre_booking(client: Client) -> bool:
    state = _state_value(client.lifecycle_state)
    return state is None or state in PRE_BOOKING_STATES


def sync_setter(client: Client, owner_id: Optional[uuid.UUID]) -> bool:
    """Apply the owner-at-booking rule to one client. Returns True when the credit changed."""
    if is_pre_booking(client):
        new = owner_id
    elif client.setter_user_id is None and owner_id is not None:
        new = owner_id
    else:
        return False
    if client.setter_user_id == new:
        return False
    client.setter_user_id = new
    return True


def is_org_member(db: Session, org_id: uuid.UUID, user_id: uuid.UUID) -> bool:
    return any(opt.id == str(user_id) for opt in list_org_member_options(db, org_id))


def check_permission(
    *,
    current_owner: Optional[uuid.UUID],
    target: Optional[uuid.UUID],
    actor_id: uuid.UUID,
    is_admin: bool,
) -> None:
    if is_admin:
        return
    if target is None:
        if current_owner not in (None, actor_id):
            raise AssignmentError(403, "Only an admin can unassign a teammate's conversation.")
        return
    if target != actor_id:
        raise AssignmentError(403, "Only an admin can assign conversations to someone else.")
    if current_owner not in (None, actor_id):
        raise AssignmentError(403, "This conversation belongs to a teammate. Ask an admin to reassign it.")


def assign(
    db: Session,
    org_id: uuid.UUID,
    conv: InstagramConversation,
    target: Optional[uuid.UUID],
    *,
    actor_id: uuid.UUID,
    is_admin: bool,
) -> InstagramConversation:
    check_permission(
        current_owner=conv.assigned_rep_user_id, target=target, actor_id=actor_id, is_admin=is_admin
    )
    if target is not None and not is_org_member(db, org_id, target):
        raise AssignmentError(422, "That person is not a member of this organization.")
    from app.services.instagram_dm_link import record_credit

    prev = conv.assigned_rep_user_id
    client = None
    if conv.client_id:
        # Card before conversation, the same order linking locks them in.
        client = (
            db.query(Client)
            .filter(Client.id == conv.client_id, Client.org_id == org_id)
            .populate_existing()
            .with_for_update()
            .first()
        )
    conv.assigned_rep_user_id = target
    if client is not None and sync_setter(client, target):
        record_credit(client, conv)
    db.commit()
    logger.info("instagram_dm assign org=%s thread=%s %s -> %s", org_id, conv.id, prev, target)
    return conv

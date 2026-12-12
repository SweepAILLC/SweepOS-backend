"""Conversation tags: custom labels, plus stage tags that place the lead in a pipeline column.

A stage tag is not stored on the thread. Tagging links the thread to a client (found by
Instagram handle, or created) and moves that client's card; the thread's stage is then read
back from the card, so moving the card on the Pipeline board changes the tag too.
"""
from __future__ import annotations

import logging
import uuid
from typing import Dict, List, Optional

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.models.client import Client, LifecycleState
from app.models.instagram_conversation import InstagramConversation

logger = logging.getLogger(__name__)

# Stage tag -> pipeline column.
STAGE_TO_STATE: Dict[str, LifecycleState] = {
    "cold_lead": LifecycleState.COLD_LEAD,
    "engaged_lead": LifecycleState.ENGAGED,
    "booked": LifecycleState.BOOKED,
    "no_show": LifecycleState.NO_SHOW,
    "no_close": LifecycleState.DEAD,
    "closed": LifecycleState.ACTIVE,
}
# Pipeline column -> stage tag (Offboarding clients were closed).
STATE_TO_STAGE: Dict[str, str] = {
    LifecycleState.COLD_LEAD.value: "cold_lead",
    LifecycleState.ENGAGED.value: "engaged_lead",
    LifecycleState.BOOKED.value: "booked",
    LifecycleState.NO_SHOW.value: "no_show",
    LifecycleState.DEAD.value: "no_close",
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


def _find_or_create_client(db: Session, org_id: uuid.UUID, conv: InstagramConversation) -> Client:
    if conv.client_id:
        client = db.query(Client).filter(Client.id == conv.client_id, Client.org_id == org_id).first()
        if client:
            return client
    handle = _handle(conv.participant_username)
    if handle:
        client = (
            db.query(Client)
            .filter(Client.org_id == org_id, func.lower(func.ltrim(func.trim(Client.instagram), "@")) == handle)
            .order_by(Client.created_at)
            .first()
        )
        if client:
            return client
    client = Client(
        org_id=org_id,
        first_name=conv.participant_username or "Instagram lead",
        instagram=conv.participant_username,
        source_channel="paid" if conv.source_type == "ad" else "organic",
    )
    db.add(client)
    db.flush()
    return client


def set_stage(db: Session, org_id: uuid.UUID, conv: InstagramConversation, stage: str) -> Client:
    """Move the thread's lead to the stage's pipeline column (creating the card if needed)."""
    from app.services.client_automation import apply_manual_lifecycle_change

    if stage not in STAGE_TO_STATE:
        raise ValueError(f"stage must be one of {sorted(STAGE_TO_STATE)}")
    new_state = STAGE_TO_STATE[stage]
    client = _find_or_create_client(db, org_id, conv)
    prev = stage_for_state(client.lifecycle_state)
    prev_value = getattr(client.lifecycle_state, "value", client.lifecycle_state)
    entered_dead = new_state == LifecycleState.DEAD and prev_value != LifecycleState.DEAD.value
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

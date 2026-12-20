"""Stalled DM threads: we sent the last message and the lead has not replied for
DM_STALL_HOURS (24 by default, which is also when Meta's standard reply window closes).

Computed in SQL from stored messages, never by a model. Only threads where the lead wrote at
least once count: a cold opener nobody answered is not a stall. Not-a-lead threads and
threads whose pipeline card is booked or closed are left out. Read-only; nothing is sent.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import List, Optional

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.client import Client
from app.models.instagram_conversation import InstagramConversation
from app.models.instagram_dm_event import InstagramDmEvent
from app.services.instagram_dm_pipeline import stage_for_state

# Pipeline stages whose threads are not stalls: the lead booked, or already bought.
EXCLUDED_STAGES = frozenset({"booked", "closed"})


def excluded_lifecycle_values() -> list:
    """Client lifecycle values whose card sits in a booked or closed column."""
    from app.services.instagram_dm_pipeline import STATE_TO_STAGE

    return sorted(v for v, stage in STATE_TO_STAGE.items() if stage in EXCLUDED_STAGES)


def excluded_lifecycle_states() -> list:
    from app.models.client import LifecycleState

    return [LifecycleState(v) for v in excluded_lifecycle_values()]


@dataclass(frozen=True)
class StalledThread:
    conversation_id: uuid.UUID
    last_event_id: uuid.UUID
    last_outbound_at: datetime
    last_inbound_at: datetime
    hours_silent: float
    stage: Optional[str]
    pitched_at: Optional[datetime]


def _aware(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def stall_hours() -> int:
    return max(1, int(getattr(settings, "DM_STALL_HOURS", 24) or 24))


def is_stalled(
    *,
    last_direction: Optional[str],
    last_sent_at: Optional[datetime],
    last_inbound_at: Optional[datetime],
    now: datetime,
    hours: Optional[int] = None,
) -> bool:
    """The rule on one thread's values, for callers that already hold them."""
    if last_direction != "outbound" or last_sent_at is None or last_inbound_at is None:
        return False
    return _aware(last_sent_at) <= now - timedelta(hours=hours or stall_hours())


def _newest_event_lateral():
    ev = select(InstagramDmEvent.id, InstagramDmEvent.direction, InstagramDmEvent.sent_at)
    return (
        ev.where(InstagramDmEvent.conversation_id == InstagramConversation.id)
        .order_by(InstagramDmEvent.sent_at.desc(), InstagramDmEvent.id.desc())
        .limit(1)
        .correlate(InstagramConversation)
        .lateral("newest_event")
    )


def find_stalled_threads(
    db: Session,
    org_id: uuid.UUID,
    *,
    now: Optional[datetime] = None,
    hours: Optional[int] = None,
    lookback_days: Optional[int] = None,
    limit: Optional[int] = None,
) -> List[StalledThread]:
    """One org's stalled threads, longest silent first. One query: each thread's newest
    message comes through the (conversation_id, sent_at) index, as the inbox list does."""
    now = now or datetime.now(timezone.utc)
    hours = hours or stall_hours()
    days = lookback_days or int(getattr(settings, "DM_SIGNALS_LOOKBACK_DAYS", 120) or 120)
    cutoff = now - timedelta(hours=hours)
    newest = _newest_event_lateral()
    q = (
        db.query(
            InstagramConversation.id,
            InstagramConversation.last_inbound_at,
            InstagramConversation.pitched_at,
            newest.c.id,
            newest.c.sent_at,
            Client.lifecycle_state,
        )
        .select_from(InstagramConversation)
        .join(newest, newest.c.id.isnot(None))
        .outerjoin(
            Client,
            (Client.id == InstagramConversation.client_id) & (Client.org_id == InstagramConversation.org_id),
        )
        .filter(
            InstagramConversation.org_id == org_id,
            InstagramConversation.is_lead.is_(True),
            InstagramConversation.last_inbound_at.isnot(None),
            InstagramConversation.last_message_at >= now - timedelta(days=days),
            newest.c.direction == "outbound",
            newest.c.sent_at <= cutoff,
        )
        .order_by(newest.c.sent_at.asc())
    )
    out: List[StalledThread] = []
    for conv_id, last_in, pitched, ev_id, ev_at, state in q.all():
        stage = stage_for_state(state)
        if stage in EXCLUDED_STAGES:
            continue
        ev_at = _aware(ev_at)
        out.append(
            StalledThread(
                conversation_id=conv_id,
                last_event_id=ev_id,
                last_outbound_at=ev_at,
                last_inbound_at=_aware(last_in),
                hours_silent=round((now - ev_at).total_seconds() / 3600, 1),
                stage=stage,
                pitched_at=_aware(pitched),
            )
        )
        if limit and len(out) >= limit:
            break
    return out

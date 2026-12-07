"""
Follow-up notifications for automated pipeline stage moves.

Three moves need a human:
- went_cold: engaged → cold_lead after the 7-day window (high priority when
  the lead scores high or is pinned)
- no_show_reengaged: no_show → engaged after 7 days (reach out to rebook)
- entered_offboarding: active → offboarding at 75% program progress
  (always high: renewal revenue is at stake)

Rows are written inside the transition's own transaction, so a rolled-back
move never leaves a notification. A unique key on (client, kind, day) plus
ON CONFLICT DO NOTHING makes repeat sweeps idempotent. Manual column moves
never notify: the operator who dragged the card is already on it.
"""
from __future__ import annotations

import uuid
from datetime import date, datetime, timedelta
from typing import Optional

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.models.client import Client
from app.models.pipeline_notification import PipelineNotification, PipelineNotificationKind as K

# A decay whose window ended longer ago than this is backlog (deploy day, a
# long worker outage): the card still moves, but silently. Only fresh
# transitions notify, so go-live doesn't flood the inbox.
STALE_TRANSITION_GRACE = timedelta(days=1)


def display_name(client: Client) -> str:
    first = (client.first_name or "").strip()
    last = (client.last_name or "").strip()
    if first and last:
        return f"{first[0].upper()}{first[1:]} {last[0].upper()}."
    if first or last:
        return first or last
    return "A lead"


def _copy(kind: str, name: str) -> tuple[str, str]:
    if kind == K.WENT_COLD:
        return f"{name} went cold", "No activity for 7 days. Reach out before the lead goes quiet for good."
    if kind == K.NO_SHOW_REENGAGED:
        return f"{name} no-showed a week ago", "Back in Engaged. Reach out to rebook the call."
    if kind == K.ENTERED_OFFBOARDING:
        return f"{name} is entering offboarding", "75% through their program. Plan the renewal or offboarding conversation."
    return name, ""


def record_transition(
    db: Optional[Session],
    client: Client,
    kind: str,
    *,
    from_state: str,
    to_state: str,
    window_ended_at: Optional[datetime] = None,
    now: Optional[datetime] = None,
) -> bool:
    """
    Queue one notification for an automated stage move. Returns True when a
    row was written (False when skipped as backlog or already recorded today).
    """
    if db is None or kind not in K.ALL:
        return False
    now = now or datetime.utcnow()
    if window_ended_at is not None and now - window_ended_at > STALE_TRANSITION_GRACE:
        return False

    lead_score = getattr(client, "lead_score", None)
    if kind == K.ENTERED_OFFBOARDING:
        priority = "high"
    else:
        from app.services.lead_score import is_high_priority, refresh_lead_score

        try:
            refresh_lead_score(db, client)
            lead_score = client.lead_score
        except Exception as score_err:  # a scoring failure must not block the move
            print(f"[PIPELINE_NOTIFY] score refresh failed for {client.id}: {score_err}")
        priority = "high" if is_high_priority(client) else "normal"

    title, body = _copy(kind, display_name(client))
    stmt = (
        pg_insert(PipelineNotification.__table__)
        .values(
            id=uuid.uuid4(),
            org_id=client.org_id,
            client_id=client.id,
            kind=kind,
            priority=priority,
            lead_score=lead_score,
            title=title[:255],
            body=body,
            from_state=from_state,
            to_state=to_state,
            transition_date=now.date() if isinstance(now, datetime) else date.today(),
            email_attempts=0,
            created_at=now,
        )
        .on_conflict_do_nothing(constraint="uq_pipeline_notifications_client_kind_day")
    )
    result = db.execute(stmt)
    return bool(getattr(result, "rowcount", 0))

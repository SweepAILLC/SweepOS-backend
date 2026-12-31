"""
Write ads, funnel, payment and onboarding events into the internal notification
inbox (the bell, table pipeline_notifications).

`record_event` never raises and runs in its own session by default, so a failed
insert can't roll back or block the caller's work (a webhook, a sync, a public
form). A `dedupe_key` makes it idempotent: a retried webhook or a re-run sweep
writes one row. These rows show in the bell only: the daily report lists pipeline
follow-ups and nothing else from here.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.models.pipeline_notification import NotificationCategory, PipelineNotification

LOG = logging.getLogger(__name__)


def record_event(
    org_id: uuid.UUID,
    category: str,
    kind: str,
    title: str,
    *,
    body: Optional[str] = None,
    client_id: Optional[uuid.UUID] = None,
    priority: str = "normal",
    link_url: Optional[str] = None,  # in-app path, e.g. "/?tab=content_studio&sub=ads"
    dedupe_key: Optional[str] = None,
    session: Optional[Session] = None,
) -> bool:
    """Insert one inbox row. Returns True when a row was written."""
    if category not in NotificationCategory.ALL or category == NotificationCategory.PIPELINE:
        return False
    own = session is None
    if own:
        from app.db.session import SessionLocal

        session = SessionLocal()
    try:
        now = datetime.utcnow()
        stmt = pg_insert(PipelineNotification.__table__).values(
            id=uuid.uuid4(),
            org_id=org_id,
            client_id=client_id,
            kind=kind[:32],
            category=category,
            priority=priority if priority in ("high", "normal") else "normal",
            title=(title or "")[:255],
            body=(body or None) and body[:2000],
            link_url=(link_url or None) and link_url[:512],
            dedupe_key=(dedupe_key or None) and dedupe_key[:255],
            transition_date=now.date(),
            email_attempts=0,
            emailed_at=now,  # bell only: the daily report covers pipeline follow-ups
            created_at=now,
        )
        if dedupe_key:
            stmt = stmt.on_conflict_do_nothing(
                index_elements=["org_id", "dedupe_key"], index_where=text("dedupe_key IS NOT NULL")
            )
        if own:
            written = bool(session.execute(stmt).rowcount)
            session.commit()
        else:
            with session.begin_nested():
                written = bool(session.execute(stmt).rowcount)
        return written
    except Exception:
        LOG.warning("inbox event skipped org=%s category=%s kind=%s", org_id, category, kind, exc_info=True)
        if own:
            try:
                session.rollback()
            except Exception:
                pass
        return False
    finally:
        if own:
            session.close()


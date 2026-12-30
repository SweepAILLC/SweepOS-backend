"""Automatic EOD report: the day's Instagram DM numbers, posted to Discord at 11:59pm.

For every org with Instagram DMs connected and a Discord channel mapped to `eod_form`, one
report per org-local day for the whole account (DMs sent in the Instagram app carry no sender,
so it is not split per setter). Numbers are the day's ledger totals, the same ones the
dashboard shows: counted DM activity plus anything a setter logged by hand.

Skipped when Closeloop is connected (it owns the DM fields and its sync lags the day's end),
when the org turned it off (team settings `auto_eod_enabled`), and for days before Instagram
was connected.

One send per org and day: a `team_kpi_notifications` row is claimed before sending, so worker
restarts and replicas never post twice. A send that may work later gives the claim back and is
tried again until RETRY_UNTIL. Only counts leave Sweep, never names or message text.
"""
from __future__ import annotations

import logging
import time as _time
import uuid
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.models.discord_channel_mapping import DiscordChannelMapping
from app.models.oauth_token import OAuthProvider, OAuthToken
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.models.team_kpi import TeamKpiNotification
from app.services import discord_notify
from app.services.instagram_dm_kpi_sync import (
    closeloop_connected,
    connected_on,
    sync_instagram_dm_kpis_for_org,
)
from app.services.kpi_org_totals import INSTAGRAM_OWNED_FIELDS, fold_org_daily_totals
from app.services.team_kpis import get_team_settings

logger = logging.getLogger(__name__)

EVENT_TYPE = "eod_form"
KIND = "auto_eod"
CHANNEL = "discord"
SEND_AT = time(23, 59)
# A worker that was down at 11:59pm still sends the day's report until this local time.
RETRY_UNTIL = time(6, 0)
RETRY_WAIT_SEC = 900

_LABELS = (
    ("new_conversations", "New conversations"),
    ("outreach_sent", "Outreach sent"),
    ("respondents", "Outreach replies"),
    ("conversations_nurtured", "Conversations nurtured"),
    ("followups_sent", "Follow-ups sent"),
    ("calls_pitched", "Calls pitched"),
    ("inbound_bookings", "Bookings from DMs"),
)

# Orgs whose last send failed, and when to try again (this process only).
_retry_at: Dict[uuid.UUID, float] = {}


def due_day(local_now: datetime) -> Optional[date]:
    """The org-local day whose report is due at this moment, or None."""
    clock = local_now.time()
    if clock >= SEND_AT:
        return local_now.date()
    if clock < RETRY_UNTIL:
        return local_now.date() - timedelta(days=1)
    return None


def auto_tracked_since(db: Session, org_id: uuid.UUID) -> Optional[date]:
    """First day whose DM fields the EOD form should not ask for, or None when it should."""
    if not get_team_settings(db, org_id)["auto_eod_enabled"] or closeloop_connected(db, org_id):
        return None
    from app.services.date_window import org_tz

    return connected_on(db, org_id, org_tz(db, org_id))


def settings_status(db: Session, org_id: uuid.UUID) -> Dict[str, Any]:
    """What the settings card needs to say whether the report will actually go out."""
    mapping = discord_notify.get_channel_mapping(db, org_id, EVENT_TYPE)
    instagram = (
        db.query(OAuthToken.id)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .first()
    )
    return {
        "auto_eod_instagram_connected": instagram is not None,
        "auto_eod_closeloop_connected": closeloop_connected(db, org_id),
        "auto_eod_channel_name": (mapping.channel_name or mapping.channel_id) if mapping else None,
    }


def build_report(day: date, totals: Any) -> Dict[str, Any]:
    """Title, description and fields of the Discord post. `totals` is an OrgDay or None."""
    values: List[Tuple[str, int]] = [
        (label, int(getattr(totals, field, None) or 0)) for field, label in _LABELS
    ]
    description = "Instagram DM activity for the whole account, counted automatically."
    if not any(v for _label, v in values):
        description = "No Instagram DM activity."
    elif getattr(totals, "team_eod_totals", None) and any(
        totals.team_eod_totals.get(f) for f in INSTAGRAM_OWNED_FIELDS
    ):
        description += " Includes numbers setters logged by hand."
    return {
        "title": f"Daily EOD report: {day.strftime('%a, %b')} {day.day}",
        "description": description,
        "fields": [(label, str(v)) for label, v in values],
    }


def _claim(db: Session, org_id: uuid.UUID, day: date) -> Optional[uuid.UUID]:
    claimed = db.execute(
        pg_insert(TeamKpiNotification.__table__)
        .values(
            id=uuid.uuid4(), org_id=org_id, kind=KIND, user_id=None, period_key=day,
            channel=CHANNEL, sent_at=datetime.now(timezone.utc),
        )
        .on_conflict_do_nothing()
        .returning(TeamKpiNotification.__table__.c.id)
    ).scalar()
    db.commit()
    return claimed


def _already_sent(db: Session, org_id: uuid.UUID, day: date) -> bool:
    return (
        db.query(TeamKpiNotification.id)
        .filter(
            TeamKpiNotification.org_id == org_id,
            TeamKpiNotification.kind == KIND,
            TeamKpiNotification.channel == CHANNEL,
            TeamKpiNotification.period_key == day,
        )
        .first()
        is not None
    )


def _worth_retrying(reason: Optional[str]) -> bool:
    """Network trouble, throttling and Discord outages pass; a lost channel or permission does not."""
    text = reason or ""
    return text.startswith(("network error", "HTTP 429", "HTTP 5"))


def send_for_org(db: Session, org_id: uuid.UUID, day: date) -> str:
    """Post one org's report for `day`. Returns sent | skipped | retry | failed. Commits."""
    if _already_sent(db, org_id, day):
        return "skipped"
    if not get_team_settings(db, org_id)["auto_eod_enabled"] or closeloop_connected(db, org_id):
        return "skipped"
    from app.services.date_window import org_tz

    since = connected_on(db, org_id, org_tz(db, org_id))
    if since is None or day < since:
        return "skipped"

    # Pick up messages a webhook missed; without it the report still goes out on what we have.
    try:
        from app.services.instagram_dm_reconcile import reconcile_org

        reconcile_org(db, org_id)
    except Exception as e:
        db.rollback()
        logger.info("auto eod: refresh before report failed org=%s: %s", org_id, type(e).__name__)
    sync_instagram_dm_kpis_for_org(db, org_id, today=day, window_days=1)

    rows = (
        db.query(OrgKpiDailyEntry)
        .filter(OrgKpiDailyEntry.org_id == org_id, OrgKpiDailyEntry.entry_date == day)
        .all()
    )
    folded = fold_org_daily_totals(rows)
    report = build_report(day, folded[0] if folded else None)

    claim_id = _claim(db, org_id, day)
    if claim_id is None:
        return "skipped"  # another worker took it
    ok, reason = discord_notify.send_discord_event(db, org_id, EVENT_TYPE, **report)
    if ok:
        return "sent"
    logger.warning("auto eod: send failed org=%s day=%s: %s", org_id, day, reason)
    if not _worth_retrying(reason):
        return "failed"
    db.query(TeamKpiNotification).filter(
        TeamKpiNotification.id == claim_id, TeamKpiNotification.org_id == org_id
    ).delete(synchronize_session=False)
    db.commit()
    return "retry"


def send_due_reports(db: Session, *, now: Optional[datetime] = None) -> Dict[str, int]:
    """Worker entry point: every org whose local day just ended."""
    from app.services.date_window import org_tz

    stats = {"synced": 0, "failed": 0}
    if not discord_notify.bot_configured():
        return stats
    now = now or datetime.now(timezone.utc)
    org_ids = [
        r.org_id
        for r in db.query(OAuthToken.org_id)
        .join(DiscordChannelMapping, DiscordChannelMapping.org_id == OAuthToken.org_id)
        .filter(
            OAuthToken.provider == OAuthProvider.INSTAGRAM_DM,
            DiscordChannelMapping.event_type == EVENT_TYPE,
        )
        .distinct()
        .all()
    ]
    for org_id in org_ids:
        try:
            day = due_day(now.astimezone(org_tz(db, org_id)))
            if day is None or _retry_at.get(org_id, 0) > _time.monotonic():
                continue
            result = send_for_org(db, org_id, day)
        except Exception:
            db.rollback()
            logger.exception("auto eod failed org=%s", org_id)
            result = "retry"
        if result == "retry":
            _retry_at[org_id] = _time.monotonic() + RETRY_WAIT_SEC
        else:
            _retry_at.pop(org_id, None)
        if result == "sent":
            stats["synced"] += 1
        elif result in ("retry", "failed"):
            stats["failed"] += 1
    return stats


def send_due_reports_job() -> Dict[str, int]:
    from app.db.session import SessionLocal

    with SessionLocal() as db:
        return send_due_reports(db)

"""Automatic EOD report: the day's Instagram DM numbers, posted to Discord at 11:59pm.

For every org with Instagram DMs connected and a Discord channel mapped to `eod_form`, one
report per org-local day for the whole account (DMs sent in the Instagram app carry no sender,
so it is not split per setter). Numbers are the day's ledger totals, the same ones the
dashboard shows: counted DM activity plus anything a setter logged by hand.

Skipped when Closeloop is connected (it owns the DM fields and its sync lags the day's end),
when the org turned it off (team settings `auto_eod_enabled`), and for days before Instagram
was connected.

One send per org and day: a `team_kpi_notifications` row is claimed before sending, so worker
restarts and replicas do not post twice. A send that may work later gives the claim back and is
tried again until RETRY_UNTIL. Two rare gaps: a post Discord took but never confirmed is sent
again, and a worker killed between claim and send skips that day. Only counts leave Sweep,
never names or message text.

If Instagram could not be read just before the report, the post says so instead of passing off
missing messages as a quiet day.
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
from app.models.instagram_conversation import InstagramConversation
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

RECONNECT = "Sweep has lost access to Instagram, so DMs may be missing. Reconnect it in Integrations."
INCOMPLETE = "Instagram could not be fully checked before this report, so some DMs may be missing."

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
    if not _instagram_usable(db, org_id):
        return None  # nothing is being counted, so setters need the fields back
    from app.services.date_window import org_tz

    return connected_on(db, org_id, org_tz(db, org_id))


def _instagram_usable(db: Session, org_id: uuid.UUID) -> bool:
    """An Instagram DM token exists and has not expired (an expired one keeps its row)."""
    row = (
        db.query(OAuthToken.expires_at)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .first()
    )
    if row is None:
        return False
    expires_at = row.expires_at
    if expires_at is None:
        return True
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    return expires_at > datetime.now(timezone.utc)


def settings_status(db: Session, org_id: uuid.UUID) -> Dict[str, Any]:
    """What the settings card needs to say whether the report will actually go out."""
    mapping = discord_notify.get_channel_mapping(db, org_id, EVENT_TYPE)
    return {
        "auto_eod_instagram_connected": _instagram_usable(db, org_id),
        "auto_eod_closeloop_connected": closeloop_connected(db, org_id),
        "auto_eod_channel_name": (mapping.channel_name or mapping.channel_id) if mapping else None,
    }


def build_report(day: date, totals: Any, problem: Optional[str] = None) -> Dict[str, Any]:
    """Title, description and fields of the Discord post. `totals` is an OrgDay or None;
    `problem` is why the counts may be missing messages."""
    values: List[Tuple[str, int]] = [
        (label, int(getattr(totals, field, None) or 0)) for field, label in _LABELS
    ]
    description = "Instagram DM activity for the whole account, counted automatically."
    if not any(v for _label, v in values):
        description = "" if problem else "No Instagram DM activity."
    elif getattr(totals, "team_eod_totals", None) and any(
        totals.team_eod_totals.get(f) for f in INSTAGRAM_OWNED_FIELDS
    ):
        description += " Includes numbers setters logged by hand."
    if problem:
        description = f"{problem} {description}".strip()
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


# Meta error codes: the token itself is dead, or it lacks a permission.
_TOKEN_DEAD = (102, 190)
_NO_PERMISSION = (10, 200)


def _meta_code(e: Exception) -> Optional[int]:
    raw = getattr(e.__cause__, "raw", None)
    err = raw.get("error") if isinstance(raw, dict) else None
    return err.get("code") if isinstance(err, dict) else None


def _dm_token(db: Session, org_id: uuid.UUID):
    return db.query(OAuthToken).filter(
        OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM
    )


def _uncounted_threads(db: Session, org_id: uuid.UUID, day: date) -> bool:
    """Threads active that day that are not counted as new yet: their history is read a few per
    run (instagram_dm_reconcile.HISTORY_PER_RUN), so a burst of new leads takes several runs."""
    from app.services.date_window import org_tz

    start = datetime.combine(day, time.min, tzinfo=org_tz(db, org_id))
    return (
        db.query(InstagramConversation.id)
        .filter(
            InstagramConversation.org_id == org_id,
            InstagramConversation.is_lead.is_(True),
            InstagramConversation.history_checked_at.is_(None),
            InstagramConversation.ig_participant_id.isnot(None),
            InstagramConversation.last_message_at >= start,
        )
        .first()
        is not None
    )


def _refresh(db: Session, org_id: uuid.UUID, day: date) -> Optional[str]:
    """Pick up messages a webhook missed. Returns what to tell the reader if that failed."""
    if not _instagram_usable(db, org_id):
        return RECONNECT
    from app.services.instagram_dm_reconcile import ReconcileError, reconcile_org

    used = _dm_token(db, org_id).with_entities(OAuthToken.access_token).scalar()
    try:
        unread = reconcile_org(db, org_id)["unread"]
        return INCOMPLETE if unread or _uncounted_threads(db, org_id, day) else None
    except Exception as e:
        db.rollback()
        logger.warning("auto eod: refresh before report failed org=%s: %s", org_id, type(e).__name__)
        not_connected = isinstance(e, ReconcileError) and e.status_code == 409
        code = _meta_code(e)
        if code in _TOKEN_DEAD:
            # Record it as expired, which it now is: the form asks setters for the numbers again
            # and the settings card says to reconnect. Reconnecting stores a new token and expiry.
            _dm_token(db, org_id).filter(OAuthToken.access_token == used).update(
                {"expires_at": datetime.utcnow()}, synchronize_session=False
            )
            db.commit()
        return RECONNECT if not_connected or code in _TOKEN_DEAD + _NO_PERMISSION else INCOMPLETE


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

    problem = _refresh(db, org_id, day)
    # The full window, as the regular sync uses: a shorter one leaves out today's bookings and
    # pitches from threads whose last message was earlier, and would overwrite them with 0.
    sync_instagram_dm_kpis_for_org(db, org_id, today=day)

    rows = (
        db.query(OrgKpiDailyEntry)
        .filter(OrgKpiDailyEntry.org_id == org_id, OrgKpiDailyEntry.entry_date == day)
        .all()
    )
    folded = fold_org_daily_totals(rows)
    report = build_report(day, folded[0] if folded else None, problem)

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

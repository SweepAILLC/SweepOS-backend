"""Closeloop → KPI daily rows.

While an org has Closeloop connected, each day's Closeloop counts are written onto
the org's KPI daily row (rep_user_id NULL), marked dm_source='closeloop'
(owned fields: app.services.kpi_org_totals.CLOSELOOP_OWNED_FIELDS). Setters' EOD
rows still add on top through the one-daily-ledger fold, so manual numbers append
to the synced ones. Every existing reader — KPI
snapshot (Total Leads, Convo→Book, series), Funnels Organic strip, bottleneck flags,
MCP KPI tools — then picks the numbers up with no change.

Closeloop's counts are lead cohorts (leads created that day, and where they are
now), so a past day keeps changing as leads progress: each run re-pulls the trailing
REFRESH_DAYS. The first run after connecting backfills up to BACKFILL_DAYS.
See docs/integrations/CLOSELOOP.md.
"""
from __future__ import annotations

import logging
import time
import uuid
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, Optional

from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.oauth_token import OAuthProvider, OAuthToken
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.services.closeloop_client import (
    CloseloopApiError,
    COUNT_KEYS,
    fetch_day,
    fetch_stats,
    get_closeloop_token,
    partner_client_id_from_source,
    token_subdomain,
)
from app.services.kpi_org_totals import CLOSELOOP_OWNED_FIELDS, DM_SOURCE_CLOSELOOP

logger = logging.getLogger(__name__)

REFRESH_DAYS = 45
BACKFILL_DAYS = 365
# Backfill stops after this many consecutive days with no Closeloop activity,
# once past the refresh window (before the dashboard existed).
BACKFILL_EMPTY_STOP = 60
REQUEST_SPACING_SEC = 0.2
COMMIT_EVERY = 30

# Org-row KPI field <- Closeloop field. The remaining owned fields are written as
# None on the org row: Total Leads sums new_conversations + respondents +
# inbound_icp_leads + paid opt-ins, so an org-level value there would double-count
# Closeloop's leads, and bookings are one number (inbound_bookings). Setters' EOD
# rows are never touched; their values add on top through the daily-ledger fold.
FIELD_MAP = {
    "respondents": "total_leads",
    "conversations_nurtured": "conversations",
    "calls_pitched": "invited",
    "followups_sent": "ai_active",
    "inbound_bookings": "booked",
}


class CloseloopNotConnectedError(Exception):
    pass


def kpi_values_from_stats(stats: Dict[str, Any]) -> Dict[str, Optional[int]]:
    out: Dict[str, Optional[int]] = {f: None for f in CLOSELOOP_OWNED_FIELDS}
    for kpi_field, cl_field in FIELD_MAP.items():
        out[kpi_field] = int(stats.get(cl_field) or 0)
    return out


def has_activity(stats: Dict[str, Any]) -> bool:
    return any(int(stats.get(k) or 0) > 0 for k in COUNT_KEYS)


def apply_stats_to_row(row: OrgKpiDailyEntry, stats: Dict[str, Any]) -> None:
    for field, value in kpi_values_from_stats(stats).items():
        setattr(row, field, value)
    row.dm_source = DM_SOURCE_CLOSELOOP
    row.updated_at = datetime.utcnow()


def _org_today(db: Session, org_id: uuid.UUID) -> date:
    from app.services.date_window import org_tz

    return datetime.now(org_tz(db, org_id)).date()


def sync_closeloop_for_org(
    db: Session,
    org_id: uuid.UUID,
    *,
    fetch: Optional[Callable[[str, date], Dict[str, Any]]] = None,
    fetch_range: Optional[Callable[[str, date, date], Dict[str, Any]]] = None,
    today: Optional[date] = None,
    sleep: Callable[[float], None] = time.sleep,
) -> Dict[str, Any]:
    """Pull Closeloop day by day and write the org's KPI rows. Commits.

    A day is written when Closeloop has activity on it, or when its org row is
    already Closeloop-owned (so a cohort that dropped to zero is corrected). Days
    with no Closeloop activity and an EOD-driven org row are left alone, so history
    logged before Closeloop existed is never overwritten with zeros.
    """
    token = get_closeloop_token(db, org_id)
    if token is None:
        raise CloseloopNotConnectedError("Closeloop is not connected")
    subdomain = token_subdomain(token)
    partner_id = partner_client_id_from_source(subdomain)
    if partner_id is not None:
        # SWEEP Setter: same counts, read through the partner API with our key.
        from app.services import closeloop_partner

        if fetch is None:
            fetch = lambda _src, d: closeloop_partner.get_stats(partner_id, start=d, end=d)  # noqa: E731
        if fetch_range is None:
            fetch_range = lambda _src, a, b: closeloop_partner.get_stats(partner_id, start=a, end=b)  # noqa: E731
    if fetch is None:
        fetch = fetch_day
    if fetch_range is None:
        fetch_range = lambda sub, a, b: fetch_stats(sub, start=a, end=b)  # noqa: E731
    backfill = token.last_sync_at is None
    end = today or _org_today(db, org_id)
    span = BACKFILL_DAYS if backfill else REFRESH_DAYS
    start = end - timedelta(days=span - 1)

    existing = {
        r.entry_date: r
        for r in db.query(OrgKpiDailyEntry)
        .filter(
            OrgKpiDailyEntry.org_id == org_id,
            OrgKpiDailyEntry.rep_user_id.is_(None),
            OrgKpiDailyEntry.entry_date >= start,
            OrgKpiDailyEntry.entry_date <= end,
        )
        .all()
    }

    fetched = failed = written = created = 0
    empty_streak = 0
    pending = 0
    last_error: Optional[str] = None
    for i in range(span):
        day = end - timedelta(days=i)
        if i:
            sleep(REQUEST_SPACING_SEC)
        try:
            stats = fetch(subdomain, day)
        except CloseloopApiError as e:
            failed += 1
            last_error = str(e)
            logger.warning("closeloop fetch failed org=%s day=%s: %s", org_id, day, e)
            # Nothing has worked yet: the dashboard is down or gone; stop early.
            if fetched == 0 and failed >= 3:
                break
            continue
        fetched += 1

        active = has_activity(stats)
        empty_streak = 0 if active else empty_streak + 1
        row = existing.get(day)
        if active or (row is not None and row.dm_source == DM_SOURCE_CLOSELOOP):
            if row is None:
                row = OrgKpiDailyEntry(org_id=org_id, entry_date=day)
                db.add(row)
                existing[day] = row
                created += 1
            apply_stats_to_row(row, stats)
            written += 1
            pending += 1
            if pending >= COMMIT_EVERY:
                db.commit()
                pending = 0

        if backfill and i >= REFRESH_DAYS and empty_streak >= BACKFILL_EMPTY_STOP and day > start:
            # A long empty run may be a gap, not the start of history: one range call
            # over everything older decides whether to keep walking back.
            try:
                older = fetch_range(subdomain, start, day - timedelta(days=1))
            except CloseloopApiError:
                break
            if not has_activity(older):
                break
            empty_streak = 0

    if fetched == 0:
        db.rollback()
        raise CloseloopApiError(last_error or "Closeloop returned no data")

    token.last_sync_at = datetime.utcnow()
    db.commit()
    try:
        from app.services.terminal_metrics_service import invalidate_terminal_monthly_trends_cache

        invalidate_terminal_monthly_trends_cache(org_id)
    except Exception:
        logger.debug("terminal trends cache invalidate failed org=%s", org_id, exc_info=True)
    result = {
        "backfill": backfill,
        "days_fetched": fetched,
        "days_failed": failed,
        "days_written": written,
        "rows_created": created,
    }
    logger.info("closeloop sync org=%s %s", org_id, result)
    return result


def run_closeloop_sync_background(org_id: uuid.UUID) -> None:
    """Background-task entry (connect / Sync now): own session, never raises."""
    from app.db.session import SessionLocal

    db = SessionLocal()
    try:
        sync_closeloop_for_org(db, org_id)
    except Exception:
        logger.exception("closeloop sync failed org=%s", org_id)
        try:
            db.rollback()
        except Exception:
            pass
    finally:
        db.close()


def sync_closeloop_all_orgs(db: Session) -> Dict[str, Any]:
    """Worker entry: sync orgs whose last_sync_at is older than the interval."""
    interval = int(getattr(settings, "CLOSELOOP_SYNC_INTERVAL_SEC", 21600) or 21600)
    cutoff = datetime.utcnow() - timedelta(seconds=max(interval, 300))
    tokens = db.query(OAuthToken).filter(OAuthToken.provider == OAuthProvider.CLOSELOOP).all()
    synced = failed = skipped_fresh = 0
    for tok in tokens:
        if tok.last_sync_at is not None and tok.last_sync_at.replace(tzinfo=None) > cutoff:
            skipped_fresh += 1
            continue
        try:
            sync_closeloop_for_org(db, tok.org_id)
            synced += 1
        except Exception:
            failed += 1
            logger.exception("closeloop sync failed org=%s", tok.org_id)
            try:
                db.rollback()
            except Exception:
                pass
    return {"synced": synced, "failed": failed, "skipped_fresh": skipped_fresh, "candidates": len(tokens)}


def sync_closeloop_all_orgs_job() -> Dict[str, Any]:
    from app.db.session import SessionLocal

    db = SessionLocal()
    try:
        return sync_closeloop_all_orgs(db)
    finally:
        db.close()

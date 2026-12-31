"""Instagram DMs -> KPI daily rows, so setters no longer need an EOD for DM activity.

While an org has Instagram DMs connected (and no Closeloop, which owns the same fields when
connected), each org-local day's DM activity is written onto the org's KPI daily row
(rep_user_id NULL), marked dm_source='instagram' (owned fields:
app.services.kpi_org_totals.INSTAGRAM_OWNED_FIELDS). Setters' EOD rows still add on top
through the daily-ledger fold, so manual numbers append to the counted ones, and every KPI
reader (snapshot, Total Leads, Convo->Book, bottleneck flags, MCP tools) picks them up.

Only threads with Lead on count. Per org-local day:
  new_conversations       lead threads the lead started that day
  outreach_sent           threads the business started that day (first message outbound)
  respondents             outreach threads whose first reply from the lead came that day
  conversations_nurtured  threads the business replied in that day (after the lead had written)
  followups_sent          business messages sent with no reply since the business's previous
                          message, at least FOLLOWUP_GAP after it (a burst of messages is one)
  calls_pitched           threads first pitched that day (Pitched tag or a booking link sent)
  inbound_bookings        sales calls booked that day by a client linked to a lead thread

A day is written when it has activity, or when its org row is already Instagram-owned (so a
count that drops, e.g. a thread switched to not-a-lead, is corrected). Days with no DM
activity and an EOD-driven org row are left alone. Message text is never read here.
"""
from __future__ import annotations

import logging
import uuid
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Set

from sqlalchemy.orm import Session

from app.models.client_checkin import ClientCheckIn
from app.models.instagram_conversation import InstagramConversation
from app.models.instagram_dm_event import InstagramDmEvent
from app.models.oauth_token import OAuthProvider, OAuthToken
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.services.kpi_org_totals import DM_SOURCE_INSTAGRAM, INSTAGRAM_OWNED_FIELDS

logger = logging.getLogger(__name__)

# Days recomputed on each run: replies and bookings land on days after the first message.
REFRESH_DAYS = 45
FOLLOWUP_GAP = timedelta(hours=12)
COMMIT_EVERY = 30


def _aware(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _org_tz(db: Session, org_id: uuid.UUID):
    from app.services.date_window import org_tz

    return org_tz(db, org_id)


def closeloop_connected(db: Session, org_id: uuid.UUID) -> bool:
    return (
        db.query(OAuthToken.id)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.CLOSELOOP)
        .first()
        is not None
    )


def connected_on(db: Session, org_id: uuid.UUID, tz) -> Optional[date]:
    """Org-local day Instagram DMs were connected (the token row's creation)."""
    created = (
        db.query(OAuthToken.created_at)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .order_by(OAuthToken.created_at)
        .limit(1)
        .scalar()
    )
    if created is None:
        return None
    return _aware(created).astimezone(tz).date()


def _empty() -> Dict[str, int]:
    return {f: 0 for f in INSTAGRAM_OWNED_FIELDS}


def count_dm_days(
    events: Iterable[Any],
    pitched: Dict[uuid.UUID, Optional[datetime]],
    tz,
    start: date,
    end: date,
    history_known: Optional[Set[uuid.UUID]] = None,
) -> Dict[date, Dict[str, int]]:
    """Count the message-driven fields per org-local day from every event of the lead threads.

    `events` rows carry conversation_id, direction and sent_at, for whole threads (older
    messages decide what a newer one is: a reply, a follow-up). Days outside [start, end]
    are dropped after counting. A thread's start (new conversation or outreach, and the
    outreach's first reply) counts only for threads in `history_known` (None: all of them):
    a thread first seen through a webhook may have started long before.
    """
    by_thread: Dict[uuid.UUID, List[Any]] = defaultdict(list)
    for e in events:
        by_thread[e.conversation_id].append(e)

    days: Dict[date, Dict[str, int]] = defaultdict(_empty)
    nurtured: Dict[date, Set[uuid.UUID]] = defaultdict(set)

    def day_of(dt: datetime) -> date:
        return _aware(dt).astimezone(tz).date()

    for cid, rows in by_thread.items():
        rows.sort(key=lambda r: _aware(r.sent_at))
        first = rows[0]
        known = history_known is None or cid in history_known
        outreach = known and first.direction == "outbound"
        if known:
            days[day_of(first.sent_at)]["outreach_sent" if outreach else "new_conversations"] += 1
        lead_has_written = False
        # The business's last message since the lead last wrote (None: the lead wrote last).
        last_out_unanswered: Optional[datetime] = None
        for r in rows:
            at = _aware(r.sent_at)
            if r.direction == "inbound":
                if outreach and not lead_has_written:
                    days[day_of(at)]["respondents"] += 1
                lead_has_written = True
                last_out_unanswered = None
                continue
            if lead_has_written and last_out_unanswered is None:
                nurtured[day_of(at)].add(cid)
            if last_out_unanswered is None:
                last_out_unanswered = at
            elif at - last_out_unanswered >= FOLLOWUP_GAP:
                days[day_of(at)]["followups_sent"] += 1
                last_out_unanswered = at

    for d, ids in nurtured.items():
        days[d]["conversations_nurtured"] += len(ids)
    for cid, at in pitched.items():
        if at is not None and cid in by_thread:
            days[day_of(at)]["calls_pitched"] += 1
    return {d: v for d, v in days.items() if start <= d <= end}


def _bookings_by_day(
    db: Session, org_id: uuid.UUID, client_ids: Set[uuid.UUID], tz, start: date, end: date
) -> Dict[date, int]:
    """Sales calls booked per org-local day by clients linked to lead threads (one per event)."""
    from app.services.kpi_integration_sync import _sales_call_unique_key, sales_call_booked_at

    if not client_ids:
        return {}
    rows = (
        db.query(ClientCheckIn)
        .filter(
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.client_id.in_(list(client_ids)),
            ClientCheckIn.is_sales_call.is_(True),
        )
        .all()
    )
    out: Dict[date, int] = defaultdict(int)
    seen: Set[str] = set()
    for ci in rows:
        if ci.cancelled:
            continue
        booked_at = sales_call_booked_at(ci)
        if booked_at is None:
            continue
        d = _aware(booked_at).astimezone(tz).date()
        if not (start <= d <= end):
            continue
        key = _sales_call_unique_key(ci)
        if key in seen:
            continue
        seen.add(key)
        out[d] += 1
    return dict(out)


def compute_org_days(
    db: Session, org_id: uuid.UUID, start: date, end: date, tz=None
) -> Dict[date, Dict[str, int]]:
    """Every owned field for every day in [start, end] that has DM activity."""
    tz = tz or _org_tz(db, org_id)
    window_start_utc = datetime.combine(start, datetime.min.time(), tzinfo=tz).astimezone(timezone.utc)
    convs = (
        db.query(
            InstagramConversation.id,
            InstagramConversation.pitched_at,
            InstagramConversation.client_id,
            InstagramConversation.history_checked_at,
            InstagramConversation.deleted_through,
        )
        .filter(
            InstagramConversation.org_id == org_id,
            InstagramConversation.is_lead.is_(True),
            InstagramConversation.last_message_at >= window_start_utc,
        )
        .all()
    )
    if not convs:
        return {}
    ids = [c.id for c in convs]
    # Whole threads, not just the window: an older message decides whether a newer one is a
    # reply or a follow-up. Deleted messages keep their direction and time, so they count.
    events = (
        db.query(InstagramDmEvent.conversation_id, InstagramDmEvent.direction, InstagramDmEvent.sent_at)
        .filter(InstagramDmEvent.org_id == org_id, InstagramDmEvent.conversation_id.in_(ids))
        .all()
    )
    # A conversation deleted in Sweep that continues later did not start with what is stored now.
    known = {c.id for c in convs if c.history_checked_at is not None and c.deleted_through is None}
    days = count_dm_days(events, {c.id: c.pitched_at for c in convs}, tz, start, end, known)
    clients = {c.client_id for c in convs if c.client_id}
    for d, n in _bookings_by_day(db, org_id, clients, tz, start, end).items():
        days.setdefault(d, _empty())["inbound_bookings"] = n
    return days


def sync_instagram_dm_kpis_for_org(
    db: Session, org_id: uuid.UUID, *, today: Optional[date] = None, window_days: int = REFRESH_DAYS
) -> Dict[str, Any]:
    """Write the org's DM-driven KPI fields for the trailing window. Commits."""
    if closeloop_connected(db, org_id):
        return {"skipped": "closeloop"}
    tz = _org_tz(db, org_id)
    end = today or datetime.now(tz).date()
    start = end - timedelta(days=max(1, window_days) - 1)
    # Days before Instagram was connected keep whatever was logged by hand.
    connected = connected_on(db, org_id, tz)
    if connected is None:
        return {"skipped": "not_connected"}
    start = max(start, connected)
    if start > end:
        return {"written": 0, "created": 0, "days": 0}
    counted = compute_org_days(db, org_id, start, end, tz)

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
    written = created = pending = 0
    for i in range((end - start).days + 1):
        day = start + timedelta(days=i)
        values = counted.get(day)
        row = existing.get(day)
        active = bool(values) and any(values.values())
        if not active and not (row is not None and row.dm_source == DM_SOURCE_INSTAGRAM):
            continue
        if row is not None and row.dm_source not in (None, DM_SOURCE_INSTAGRAM):
            continue  # another sync owns this day
        if row is None:
            row = OrgKpiDailyEntry(org_id=org_id, entry_date=day)
            db.add(row)
            created += 1
        changed = row.dm_source != DM_SOURCE_INSTAGRAM
        for field in INSTAGRAM_OWNED_FIELDS:
            v = (values or {}).get(field, 0)
            if getattr(row, field) != v:
                setattr(row, field, v)
                changed = True
        if changed:
            row.dm_source = DM_SOURCE_INSTAGRAM
            row.updated_at = datetime.utcnow()
            written += 1
            pending += 1
        if pending >= COMMIT_EVERY:
            db.commit()
            pending = 0
    db.commit()
    return {"written": written, "created": created, "days": (end - start).days + 1}


def sync_instagram_dm_kpis_all_orgs(db: Session) -> Dict[str, Any]:
    org_ids = [
        r.org_id
        for r in db.query(OAuthToken.org_id)
        .filter(OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .distinct()
        .all()
    ]
    done = failed = 0
    for org_id in org_ids:
        try:
            sync_instagram_dm_kpis_for_org(db, org_id)
            done += 1
        except Exception:
            db.rollback()
            failed += 1
            logger.exception("instagram dm kpi sync failed org=%s", org_id)
    return {"orgs": len(org_ids), "done": done, "failed": failed}


def sync_instagram_dm_kpis_all_orgs_job() -> Dict[str, Any]:
    from app.db.session import SessionLocal

    db = SessionLocal()
    try:
        return sync_instagram_dm_kpis_all_orgs(db)
    finally:
        db.close()

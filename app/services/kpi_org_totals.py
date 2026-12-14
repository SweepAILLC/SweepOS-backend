"""One daily ledger (docs/features/TEAM_KPIS_PRD.md → "one daily ledger").

The org day is folded from that day's rows the same way everywhere:
- activity fields (what setters log on their EOD) = org row + every per-rep row;
- org-wide fields (calendar counts, cash, revenue, followers, content) = org row only.

Calendar sync writes org-wide counts to the org row *and* per-host counts to each
closer's row, so summing every row double-counts calls/closes; ignoring per-rep
rows drops setters' EOD activity. Every org-level reader goes through here.
"""
from __future__ import annotations

import uuid
from datetime import date, datetime
from typing import Any, Dict, Iterable, List, Optional

ACTIVITY_FIELDS = (
    "inboxes_checked",
    "outreach_sent",
    "respondents",
    "inbound_icp_leads",
    "followups_sent",
    "new_conversations",
    "conversations_nurtured",
    "calls_pitched",
    "inbound_bookings",
    "outbound_bookings",
    "offers_made",
)

# Org-row fields the Closeloop sync writes on a day it marks dm_source='closeloop'
# (docs/integrations/CLOSELOOP.md). Only the org row's own value is Closeloop's:
# setters' EODs still add on top through the normal fold, so manual numbers append
# to the synced ones. Bookings are one number (inbound_bookings; outbound is folded
# into it). outreach_sent, inboxes_checked and offers_made stay fully manual.
DM_SOURCE_CLOSELOOP = "closeloop"
CLOSELOOP_OWNED_FIELDS = (
    "respondents",
    "conversations_nurtured",
    "calls_pitched",
    "followups_sent",
    "inbound_bookings",
    "outbound_bookings",
    "new_conversations",
    "inbound_icp_leads",
)

# Org-row fields the Instagram DM sync writes on a day it marks dm_source='instagram'
# (app.services.instagram_dm_kpi_sync). Same contract as Closeloop: only the org row's
# value is synced; setters' EODs add on top through the fold.
DM_SOURCE_INSTAGRAM = "instagram"
INSTAGRAM_OWNED_FIELDS = (
    "new_conversations",
    "outreach_sent",
    "respondents",
    "conversations_nurtured",
    "followups_sent",
    "calls_pitched",
    "inbound_bookings",
)


def synced_fields(dm_source: Optional[str]) -> tuple:
    """Org-row fields a sync owns on a day marked with this dm_source (empty when manual)."""
    if dm_source == DM_SOURCE_CLOSELOOP:
        return CLOSELOOP_OWNED_FIELDS
    if dm_source == DM_SOURCE_INSTAGRAM:
        return INSTAGRAM_OWNED_FIELDS
    return ()


_ORG_ONLY_FIELDS = (
    "total_followers",
    "new_followers",
    "content_posted",
    "best_content_type",
    "calls_booked",
    "calls_booked_activity",
    "calls_taken",
    "no_shows",
    "closes",
    "cash_collected",
    "revenue",
    "setter_context",
    "setter_booked_client_ids",
    "submitted_at",
)

_NAMESPACE = uuid.UUID("5b1f8a2e-9c3d-4e7a-8f10-2d6c4b9e7a11")


class OrgDay:
    """Row-shaped org day: exposes the same attributes as OrgKpiDailyEntry."""

    def __init__(self, org_id: uuid.UUID, entry_date: date):
        self.org_id = org_id
        self.entry_date = entry_date
        self.rep_user_id = None
        # Synthetic days (team EODs but no org row) get a stable id per org+date.
        self.id = uuid.uuid5(_NAMESPACE, f"{org_id}:{entry_date.isoformat()}")
        self.created_at: Optional[datetime] = None
        self.updated_at: Optional[datetime] = None
        self.has_org_row = False
        self.dm_source: Optional[str] = None
        # Per-rep contribution to each activity field (drives "+N from team EODs").
        self.team_eod_totals: Dict[str, int] = {}
        for f in ACTIVITY_FIELDS + _ORG_ONLY_FIELDS:
            setattr(self, f, None)


def fold_org_daily_totals(rows: Iterable[Any]) -> List[OrgDay]:
    """Fold any mix of org + per-rep rows into one OrgDay per (org, date), oldest first."""
    days: Dict[tuple, OrgDay] = {}
    for r in rows:
        key = (r.org_id, r.entry_date)
        day = days.get(key)
        if day is None:
            day = days[key] = OrgDay(r.org_id, r.entry_date)
        if getattr(r, "rep_user_id", None) is None:
            day.has_org_row = True
            day.id = r.id
            day.dm_source = getattr(r, "dm_source", None)
            for f in _ORG_ONLY_FIELDS + ACTIVITY_FIELDS:
                setattr(day, f, getattr(r, f, None))
            day.created_at, day.updated_at = getattr(r, "created_at", None), getattr(r, "updated_at", None)
        else:
            for f in ACTIVITY_FIELDS:
                v = getattr(r, f, None)
                if v is not None:
                    day.team_eod_totals[f] = day.team_eod_totals.get(f, 0) + int(v)
            if not day.has_org_row:
                for ts in ("created_at", "updated_at"):
                    v = getattr(r, ts, None)
                    cur = getattr(day, ts)
                    if v is not None and (cur is None or (ts == "created_at" and v < cur) or (ts == "updated_at" and v > cur)):
                        setattr(day, ts, v)
    for day in days.values():
        for f, team in day.team_eod_totals.items():
            base = getattr(day, f)
            setattr(day, f, (int(base) if base is not None else 0) + team)
        now = datetime.utcnow()
        day.created_at = day.created_at or now
        day.updated_at = day.updated_at or day.created_at
    return sorted(days.values(), key=lambda d: (str(d.org_id), d.entry_date))


def fold_rep_rows_into_org(db: Any, rep_user_id: uuid.UUID) -> int:
    """Move a departing rep's EOD activity onto the org rows, then drop their rows.

    Deleting a user would otherwise SET NULL rep_user_id, turning each per-rep row
    into a second org row for that date (unique violation) or, on a day without an
    org row, promoting the rep's org-only fields into org totals. Adding only the
    activity fields keeps every org total from fold_org_daily_totals unchanged.
    Returns the number of rep rows folded; the caller commits.
    """
    from app.models.org_kpi_daily_entry import OrgKpiDailyEntry

    rep_rows = db.query(OrgKpiDailyEntry).filter(OrgKpiDailyEntry.rep_user_id == rep_user_id).all()
    for rep in rep_rows:
        org_row = (
            db.query(OrgKpiDailyEntry)
            .filter(
                OrgKpiDailyEntry.org_id == rep.org_id,
                OrgKpiDailyEntry.entry_date == rep.entry_date,
                OrgKpiDailyEntry.rep_user_id.is_(None),
            )
            .first()
        )
        if org_row is None:
            org_row = OrgKpiDailyEntry(org_id=rep.org_id, entry_date=rep.entry_date)
            db.add(org_row)
        for f in ACTIVITY_FIELDS:
            v = getattr(rep, f, None)
            if v is not None:
                base = getattr(org_row, f, None)
                setattr(org_row, f, (int(base) if base is not None else 0) + int(v))
        org_row.updated_at = datetime.utcnow()
        db.delete(rep)
        # Flush per row so the rep row is gone before the caller deletes the user
        # (the session doesn't autoflush ahead of raw SQL).
        db.flush()
    return len(rep_rows)

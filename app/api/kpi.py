"""KPI Command Center API — daily entries, rollups, benchmarks, bottleneck flags."""
from __future__ import annotations

import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.orm import Session

from app.api.deps import get_current_user
from app.core.config import settings
from app.db.session import get_db
from app.models.org_kpi_benchmark import OrgKpiBenchmark
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.models.user import User
from app.schemas.kpi import (
    DEFAULT_CONTENT_TYPE_TAGS,
    DEFAULT_KPI_THRESHOLDS,
    KpiAutopopulateStatusResponse,
    KpiBenchmarks,
    KpiBenchmarksUpdate,
    KpiBookableClient,
    KpiBookableClientsResponse,
    KpiBulkImportRequest,
    KpiBulkImportResponse,
    KpiDailyEntryRead,
    KpiEntryLinkResponse,
    KpiDailyEntryUpdate,
    KpiFlagsResponse,
    KpiFunnelSummaryResponse,
    KpiMonthlyRollup,
    KpiRepOptionsResponse,
    KpiRepPerformanceResponse,
    KpiRevenueContributorsResponse,
    KpiSnapshotResponse,
    compute_rates,
)
from app.services.kpi_bottleneck_service import detect_bottlenecks, utcnow
from app.services.kpi_rep_performance import build_rep_performance
from app.services.org_members import list_org_member_options
from app.services.kpi_compute import (
    build_kpi_snapshot,
    build_monthly_rollups,
    normalize_thresholds,
    thresholds_as_dict,
)
from app.services.kpi_org_totals import (
    fold_org_daily_totals,
    synced_fields,
)
from app.services.kpi_integration_sync import (
    paid_leads_by_day,
    compute_funnel_summary,
    compute_live_fields_for_day,
    find_clients_booked_on_day,
    get_revenue_contributors_for_day,
    has_calendar_source as _has_calendar_source,
    has_payment_source as _has_payment_source,
    refresh_kpi_live_fields_for_range,
)

router = APIRouter()

UPSERT_FIELDS = (
    "total_followers",
    "new_followers",
    "content_posted",
    "best_content_type",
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
    "calls_booked",
    "calls_booked_activity",
    "calls_taken",
    "offers_made",
    "no_shows",
    "closes",
    "cash_collected",
    "revenue",
    "setter_context",
    "setter_booked_client_ids",
)

# Survey submissions merge-add these into the day's existing totals.
ADDITIVE_INT_FIELDS = frozenset(
    {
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
        "calls_taken",
        "calls_booked_activity",
        "no_shows",
        "closes",
        "new_followers",
    }
)
ADDITIVE_DECIMAL_FIELDS = frozenset({"cash_collected", "revenue"})


def _org_id(user: User) -> uuid.UUID:
    return getattr(user, "selected_org_id", user.org_id)


def _validated_rep_user_id(
    db: Session, org_id: uuid.UUID, raw: Optional[str]
) -> Optional[uuid.UUID]:
    """Parse + confirm rep_user_id belongs to this org — never trust a bare id from a
    public/authenticated caller for a column that attributes data to another user."""
    if not raw:
        return None
    try:
        parsed = uuid.UUID(raw)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid rep_user_id") from exc
    if not any(str(parsed) == opt.id for opt in list_org_member_options(db, org_id)):
        raise HTTPException(status_code=400, detail="rep_user_id is not a member of this org")
    return parsed


def _parse_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Invalid date '{value}'. Use YYYY-MM-DD.",
        ) from e


def _compute_new_followers_from_previous_day(
    db: Session,
    org_id: uuid.UUID,
    entry_day: date,
    total_followers: Optional[int],
) -> Optional[int]:
    """Auto-fill new_followers from the previous day's total_followers."""
    if total_followers is None:
        return None
    prev = (
        db.query(OrgKpiDailyEntry)
        .filter(
            OrgKpiDailyEntry.org_id == org_id,
            OrgKpiDailyEntry.entry_date < entry_day,
            OrgKpiDailyEntry.total_followers.isnot(None),
        )
        .order_by(OrgKpiDailyEntry.entry_date.desc())
        .first()
    )
    if not prev or prev.total_followers is None:
        return None
    try:
        return int(total_followers) - int(prev.total_followers)
    except (TypeError, ValueError):
        return None


def _get_or_seed_benchmarks(db: Session, org_id: uuid.UUID) -> OrgKpiBenchmark:
    row = db.query(OrgKpiBenchmark).filter(OrgKpiBenchmark.org_id == org_id).first()
    if row:
        return row
    row = OrgKpiBenchmark(
        org_id=org_id,
        thresholds=dict(DEFAULT_KPI_THRESHOLDS),
        content_type_tags=list(DEFAULT_CONTENT_TYPE_TAGS),
    )
    db.add(row)
    db.commit()
    db.refresh(row)
    return row


def _benchmarks_response(row: OrgKpiBenchmark) -> KpiBenchmarks:
    thresholds = normalize_thresholds(row.thresholds if isinstance(row.thresholds, dict) else None)
    tags = row.content_type_tags if isinstance(row.content_type_tags, list) else list(DEFAULT_CONTENT_TYPE_TAGS)
    return KpiBenchmarks(
        org_id=row.org_id,
        thresholds=thresholds,
        content_type_tags=tags,
        updated_at=row.updated_at,
        entry_form_token=str(row.entry_form_token) if row.entry_form_token else None,
    )


def _autopopulate_from_integrations(
    db: Session,
    org_id: uuid.UUID,
    entry_day: date,
    payload: Dict[str, Any],
) -> Dict[str, Any]:
    """Fill live auto fields from integrations without clobbering explicit edits.

    Explicit payload keys (grid / CSV / survey writes) win. Live sync still
    backfills any auto fields the caller did not set. Never writes revenue.
    """
    out = dict(payload)
    live = compute_live_fields_for_day(db, org_id, entry_day)
    for field, value in live.items():
        if field not in out:
            out[field] = value

    # Through today: remaining auto defaults (new_followers) when unset
    if entry_day <= date.today():
        if "new_followers" not in out:
            out["new_followers"] = 0
        calendar_available = _has_calendar_source(db, org_id)
        payments_available = _has_payment_source(db, org_id)
        if calendar_available:
            for field in ("calls_booked", "calls_booked_activity", "calls_taken", "no_shows"):
                if field not in out:
                    out[field] = 0
        if (calendar_available or payments_available) and "closes" not in out:
            out["closes"] = 0
        if payments_available and "cash_collected" not in out:
            out["cash_collected"] = 0.0

    return out


def _with_auto_zero_defaults(
    read: KpiDailyEntryRead,
    entry_day: date,
    *,
    calendar_available: bool,
    payments_available: bool,
) -> KpiDailyEntryRead:
    """Coerce null auto fields to 0 for days through today (display / API consistency)."""
    if entry_day > date.today():
        return read
    data = read.model_dump()
    changed = False
    if data.get("new_followers") is None:
        data["new_followers"] = 0
        changed = True
    if calendar_available:
        for field in ("calls_booked", "calls_booked_activity", "calls_taken", "no_shows"):
            if data.get(field) is None:
                data[field] = 0
                changed = True
    if calendar_available or payments_available:
        if data.get("closes") is None:
            data["closes"] = 0
            changed = True
    if payments_available and data.get("cash_collected") is None:
        data["cash_collected"] = 0.0
        changed = True
    if not changed:
        return read
    data.update(compute_rates(data))
    return KpiDailyEntryRead(**data)


# ---------------------------------------------------------------------------
# Entries
# ---------------------------------------------------------------------------

@router.get("/entries", response_model=List[KpiDailyEntryRead])
def list_kpi_entries(
    start: Optional[str] = Query(None, description="YYYY-MM-DD inclusive"),
    end: Optional[str] = Query(None, description="YYYY-MM-DD inclusive"),
    sync: bool = Query(
        True,
        description="When true, refresh live calendar/payment fields before returning. "
        "Pass false for fast month navigation (cached rows only).",
    ),
    rep_user_id: Optional[str] = Query(
        None, description="Filter to one rep's own rows instead of the org aggregate"
    ),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    today = date.today()
    range_start = _parse_date(start) if start else today - timedelta(days=90)
    range_end = _parse_date(end) if end else today
    # Keep no_shows / closes / cash_collected in sync with calendar + payments.
    # Skip on fast month-nav fetches so 2-month compare stays snappy.
    if sync:
        try:
            refresh_kpi_live_fields_for_range(
                db,
                org_id,
                range_start,
                min(range_end, today),
            )
        except Exception:
            db.rollback()

    rep_uuid = _validated_rep_user_id(db, org_id, rep_user_id)
    q = db.query(OrgKpiDailyEntry).filter(OrgKpiDailyEntry.org_id == org_id)
    q = q.filter(OrgKpiDailyEntry.entry_date >= range_start)
    q = q.filter(OrgKpiDailyEntry.entry_date <= range_end)
    # Grid/Calendar render one row per date. Default: the org day from the one
    # daily ledger (org row + team EOD activity, calendar/cash from the org row
    # only — kpi_org_totals). Pass rep_user_id to scope to one rep's own rows.
    if rep_uuid is not None:
        q = q.filter(OrgKpiDailyEntry.rep_user_id == rep_uuid)
    all_rows = q.order_by(OrgKpiDailyEntry.entry_date.asc()).all()
    rows = [r for r in all_rows if r.rep_user_id == rep_uuid]
    calendar_available = _has_calendar_source(db, org_id)
    payments_available = _has_payment_source(db, org_id)
    dirty = False
    for r in rows:
        if r.entry_date > today:
            continue
        if r.new_followers is None:
            r.new_followers = 0
            dirty = True
        if calendar_available:
            for field in ("calls_booked", "calls_booked_activity", "calls_taken", "no_shows"):
                if getattr(r, field) is None:
                    setattr(r, field, 0)
                    dirty = True
        if calendar_available or payments_available:
            if r.closes is None:
                r.closes = 0
                dirty = True
        if payments_available and r.cash_collected is None:
            r.cash_collected = 0.0
            dirty = True
    if dirty:
        db.commit()
        for r in rows:
            db.refresh(r)
    out_rows = rows if rep_uuid is not None else fold_org_daily_totals(all_rows)
    return [
        _with_auto_zero_defaults(
            KpiDailyEntryRead.from_orm_row(r),
            r.entry_date,
            calendar_available=calendar_available,
            payments_available=payments_available,
        )
        for r in out_rows
    ]


@router.get("/funnel-summary", response_model=KpiFunnelSummaryResponse)
def get_kpi_funnel_summary(
    start: str = Query(..., description="YYYY-MM-DD inclusive"),
    end: str = Query(..., description="YYYY-MM-DD inclusive"),
    channel: Optional[str] = Query(
        None, description="'organic', 'paid', or omit/'all' for both"
    ),
    funnel_id: Optional[uuid.UUID] = Query(None, description="Scope to one funnel (implicitly paid)"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Opt-ins -> Booked -> Showed -> Closed -> Cash stage strip — shared with the
    Funnels dashboard, see kpi_integration_sync.compute_funnel_summary."""
    org_id = _org_id(current_user)
    range_start = _parse_date(start)
    range_end = _parse_date(end)
    ch = (channel or "").strip().lower() or None
    if ch not in (None, "all", "organic", "paid"):
        raise HTTPException(status_code=400, detail="channel must be 'organic', 'paid', or 'all'")
    if ch == "all":
        ch = None
    if funnel_id is not None:
        from app.models.funnel import Funnel

        if not db.query(Funnel.id).filter(Funnel.id == funnel_id, Funnel.org_id == org_id).first():
            raise HTTPException(status_code=404, detail="Funnel not found")
    result = compute_funnel_summary(db, org_id, range_start, range_end, ch, funnel_id)
    return KpiFunnelSummaryResponse(**result)


@router.put("/entries/{entry_date}", response_model=KpiDailyEntryRead)
def upsert_kpi_entry(
    entry_date: str,
    body: KpiDailyEntryUpdate,
    rep_user_id: Optional[str] = Query(
        None, description="Attribute this entry to a rep instead of the org aggregate"
    ),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Upsert a single day's metrics (inline autosave). Omit rep_user_id for the
    org-aggregate row (default); pass it to write/edit one rep's own row instead."""
    org_id = _org_id(current_user)
    d = _parse_date(entry_date)
    rep_uuid = _validated_rep_user_id(db, org_id, rep_user_id)
    return _upsert_kpi_entry_for_org(
        db=db,
        org_id=org_id,
        entry_day=d,
        payload=body.model_dump(exclude_unset=True),
        rep_user_id=rep_uuid,
        mark_submitted=rep_uuid is not None,
    )


@router.post("/entries/bulk", response_model=KpiBulkImportResponse)
def bulk_import_kpi_entries(
    body: KpiBulkImportRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Bulk upsert daily KPI rows (CSV import). Max 500 rows."""
    from sqlalchemy.exc import DataError, IntegrityError

    org_id = _org_id(current_user)
    if len(body.entries) > 500:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Maximum 500 rows per import",
        )
    imported: List[KpiDailyEntryRead] = []
    # Process oldest-first so new_followers can use previous-day totals within the batch.
    ordered = sorted(body.entries, key=lambda e: e.entry_date)
    try:
        for item in ordered:
            payload = item.model_dump(exclude_unset=True, exclude={"entry_date"})
            imported.append(
                _upsert_kpi_entry_for_org(
                    db=db,
                    org_id=org_id,
                    entry_day=item.entry_date,
                    payload=payload,
                )
            )
    except (DataError, IntegrityError) as exc:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=(
                f"Import failed on {ordered[len(imported)].entry_date if len(imported) < len(ordered) else 'a row'}: "
                "a field value is too long or invalid. "
                "best_content_type max length is 512 characters."
            ),
        ) from exc
    return KpiBulkImportResponse(imported=len(imported), entries=imported)


def _merge_additive_payload(row: OrgKpiDailyEntry, payload: Dict[str, Any]) -> Dict[str, Any]:
    """Turn survey deltas into absolute values by adding onto the existing day row."""
    merged: Dict[str, Any] = {}
    for field, incoming in payload.items():
        if field not in UPSERT_FIELDS or incoming is None:
            continue
        if field in ADDITIVE_INT_FIELDS:
            existing = getattr(row, field, None)
            merged[field] = int(existing or 0) + int(incoming)
        elif field in ADDITIVE_DECIMAL_FIELDS:
            existing = getattr(row, field, None)
            try:
                base = float(existing) if existing is not None else 0.0
                merged[field] = base + float(incoming)
            except (TypeError, ValueError):
                merged[field] = incoming
        elif field == "content_posted":
            merged[field] = bool(getattr(row, field, None)) or bool(incoming)
        elif field == "setter_context":
            existing = (getattr(row, field, None) or "").strip()
            text = str(incoming).strip()
            if existing and text:
                merged[field] = f"{existing}\n{text}"
            else:
                merged[field] = text or existing or None
        elif field == "setter_booked_client_ids":
            existing_ids = getattr(row, field, None) or []
            incoming_ids = incoming if isinstance(incoming, list) else []
            merged[field] = list(dict.fromkeys([*existing_ids, *incoming_ids]))
        else:
            # Absolute set: total_followers, best_content_type, calls_booked (rare on survey)
            merged[field] = incoming
    return merged


def _sync_calls_booked_from_booking_split(
    db: Session,
    org_id: uuid.UUID,
    row: OrgKpiDailyEntry,
    payload: Dict[str, Any],
    *,
    additive: bool,
) -> None:
    """When calendar is offline, keep calls_booked = inbound + outbound bookings."""
    if _has_calendar_source(db, org_id):
        return
    # Absolute writes may still set calls_booked directly (CSV / grid).
    if not additive and "calls_booked" in payload:
        return
    if "inbound_bookings" not in payload and "outbound_bookings" not in payload:
        return
    inbound = int(row.inbound_bookings or 0)
    outbound = int(row.outbound_bookings or 0)
    row.calls_booked = inbound + outbound


def _upsert_kpi_entry_for_org(
    db: Session,
    org_id: uuid.UUID,
    entry_day: date,
    payload: Dict[str, Any],
    *,
    additive: bool = False,
    rep_user_id: Optional[uuid.UUID] = None,
    mark_submitted: bool = False,
) -> KpiDailyEntryRead:
    row = (
        db.query(OrgKpiDailyEntry)
        .filter(
            OrgKpiDailyEntry.org_id == org_id,
            OrgKpiDailyEntry.entry_date == entry_day,
            OrgKpiDailyEntry.rep_user_id == rep_user_id,
        )
        .first()
    )
    if row is None:
        row = OrgKpiDailyEntry(org_id=org_id, entry_date=entry_day, rep_user_id=rep_user_id)
        db.add(row)

    payload = dict(payload)
    if rep_user_id is None:
        # The org row's DM fields belong to a sync (Closeloop or Instagram DMs) on a day it
        # marked; a manual org-level edit would be reverted by the next sync, so it is
        # ignored. Setters' own rows (EODs) are editable and add on top.
        for field in synced_fields(getattr(row, "dm_source", None)):
            payload.pop(field, None)
    if additive:
        payload = _merge_additive_payload(row, payload)
    # Auto-fill new_followers from previous day's total if not explicitly provided.
    if "total_followers" in payload and "new_followers" not in payload:
        payload["new_followers"] = _compute_new_followers_from_previous_day(
            db=db,
            org_id=org_id,
            entry_day=entry_day,
            total_followers=payload.get("total_followers"),
        )

    payload = _autopopulate_from_integrations(
        db=db,
        org_id=org_id,
        entry_day=entry_day,
        payload=payload,
    )

    for field in UPSERT_FIELDS:
        if field in payload:
            setattr(row, field, payload[field])

    _sync_calls_booked_from_booking_split(
        db, org_id, row, payload, additive=additive
    )

    # Team KPIs accountability: a person's EOD counts as submitted only when they
    # (or an admin on their behalf) save their own row with actual fields. Keep the
    # first submission time of the day. Org-aggregate rows, calendar sync and CSV
    # import never reach this with mark_submitted.
    if mark_submitted and rep_user_id is not None and payload and row.submitted_at is None:
        row.submitted_at = datetime.now(timezone.utc)

    row.updated_at = datetime.utcnow()
    db.commit()
    db.refresh(row)
    # KPI volume + revenue feed Terminal monthly charts — bust trends cache.
    try:
        from app.services.terminal_metrics_service import invalidate_terminal_monthly_trends_cache

        invalidate_terminal_monthly_trends_cache(org_id)
    except Exception:
        pass
    return _with_auto_zero_defaults(
        KpiDailyEntryRead.from_orm_row(row),
        entry_day,
        calendar_available=_has_calendar_source(db, org_id),
        payments_available=_has_payment_source(db, org_id),
    )


@router.delete("/entries/{entry_date}", status_code=status.HTTP_204_NO_CONTENT)
def delete_kpi_entry(
    entry_date: str,
    rep_user_id: Optional[str] = Query(None, description="Delete a specific rep's row instead of the org aggregate"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    d = _parse_date(entry_date)
    rep_uuid = _validated_rep_user_id(db, org_id, rep_user_id)
    row = (
        db.query(OrgKpiDailyEntry)
        .filter(
            OrgKpiDailyEntry.org_id == org_id,
            OrgKpiDailyEntry.entry_date == d,
            OrgKpiDailyEntry.rep_user_id == rep_uuid,
        )
        .first()
    )
    if not row:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Entry not found")
    db.delete(row)
    db.commit()
    try:
        from app.services.terminal_metrics_service import invalidate_terminal_monthly_trends_cache

        invalidate_terminal_monthly_trends_cache(org_id)
    except Exception:
        pass
    return None


# ---------------------------------------------------------------------------
# Rollups
# ---------------------------------------------------------------------------

@router.get("/rollups", response_model=List[KpiMonthlyRollup])
def list_kpi_rollups(
    months: int = Query(12, ge=1, le=36),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    # Load enough history for the requested month count
    start = date.today().replace(day=1) - timedelta(days=31 * months)
    rows = (
        db.query(OrgKpiDailyEntry)
        .filter(OrgKpiDailyEntry.org_id == org_id, OrgKpiDailyEntry.entry_date >= start)
        .order_by(OrgKpiDailyEntry.entry_date.asc())
        .all()
    )
    # One daily ledger: summing raw rows double-counted calendar fields (org row + host rows).
    return build_monthly_rollups(fold_org_daily_totals(rows), months=months)


# ---------------------------------------------------------------------------
# Benchmarks
# ---------------------------------------------------------------------------

@router.get("/benchmarks", response_model=KpiBenchmarks)
def get_kpi_benchmarks(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    row = _get_or_seed_benchmarks(db, org_id)
    return _benchmarks_response(row)


@router.put("/benchmarks", response_model=KpiBenchmarks)
def update_kpi_benchmarks(
    body: KpiBenchmarksUpdate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    row = _get_or_seed_benchmarks(db, org_id)
    if body.thresholds is not None:
        current = normalize_thresholds(row.thresholds if isinstance(row.thresholds, dict) else None)
        for key, mt in body.thresholds.items():
            current[key] = mt
        row.thresholds = thresholds_as_dict(current)
    if body.content_type_tags is not None:
        row.content_type_tags = body.content_type_tags
    row.updated_at = datetime.utcnow()
    db.commit()
    db.refresh(row)
    return _benchmarks_response(row)


@router.get("/entry-link", response_model=KpiEntryLinkResponse)
def get_kpi_entry_link(
    regenerate: bool = Query(False),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    row = _get_or_seed_benchmarks(db, org_id)
    if regenerate or not row.entry_form_token:
        row.entry_form_token = uuid.uuid4()
        row.updated_at = datetime.utcnow()
        db.commit()
        db.refresh(row)
    base = str(getattr(settings, "FRONTEND_URL", "") or "http://localhost:3003").rstrip("/")
    token = str(row.entry_form_token)
    return KpiEntryLinkResponse(
        token=token,
        url=f"{base}/kpi-entry/{token}",
    )


@router.get("/autopopulate-status", response_model=KpiAutopopulateStatusResponse)
def get_kpi_autopopulate_status(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    calendar_available = _has_calendar_source(db, org_id)
    payments_available = _has_payment_source(db, org_id)
    cols = ["new_followers"]
    if calendar_available:
        cols.extend(["calls_booked", "calls_booked_activity", "calls_taken", "no_shows"])
    if calendar_available or payments_available:
        cols.append("closes")
    if payments_available:
        cols.append("cash_collected")
    return KpiAutopopulateStatusResponse(
        calendar_available=calendar_available,
        payments_available=payments_available,
        autopopulated_columns=cols,
    )


# ---------------------------------------------------------------------------
# Snapshot (cross-tab essentials)
# ---------------------------------------------------------------------------

@router.get("/snapshot", response_model=KpiSnapshotResponse)
def get_kpi_snapshot(
    days: int = Query(30, ge=1, le=365, description="Trailing window length in days"),
    start: Optional[str] = Query(None, description="YYYY-MM-DD inclusive (overrides days)"),
    end: Optional[str] = Query(None, description="YYYY-MM-DD inclusive"),
    include_flags: bool = Query(True),
    include_series: bool = Query(True),
    sync: bool = Query(
        False,
        description="Refresh live calendar/payment fields before building the snapshot",
    ),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Essential KPI cards, series, rollup, and bottleneck flags for other tabs."""
    org_id = _org_id(current_user)
    today = date.today()
    range_end = _parse_date(end) if end else today
    range_start = _parse_date(start) if start else range_end - timedelta(days=days - 1)
    if range_end < range_start:
        raise HTTPException(status_code=400, detail="end must be on or after start")

    if sync:
        try:
            refresh_kpi_live_fields_for_range(
                db, org_id, range_start, min(range_end, today)
            )
        except Exception:
            db.rollback()

    rows = (
        db.query(OrgKpiDailyEntry)
        .filter(
            OrgKpiDailyEntry.org_id == org_id,
            OrgKpiDailyEntry.entry_date >= range_start,
            OrgKpiDailyEntry.entry_date <= range_end,
        )
        .order_by(OrgKpiDailyEntry.entry_date.asc())
        .all()
    )
    # One daily ledger: team EOD activity counts, calendar fields stay org-row only.
    rows = fold_org_daily_totals(rows)
    bench = _get_or_seed_benchmarks(db, org_id)
    flags = []
    if include_flags:
        flags = detect_bottlenecks(
            db,
            org_id,
            thresholds_raw=bench.thresholds if isinstance(bench.thresholds, dict) else None,
        )
    return build_kpi_snapshot(
        rows,
        range_start=range_start,
        range_end=range_end,
        thresholds_raw=bench.thresholds if isinstance(bench.thresholds, dict) else None,
        flags=flags,
        include_series=include_series,
        calendar_available=_has_calendar_source(db, org_id),
        payments_available=_has_payment_source(db, org_id),
        generated_at=utcnow(),
        paid_leads_by_day=paid_leads_by_day(db, org_id, range_start, range_end),
    )


# ---------------------------------------------------------------------------
# By-rep performance
# ---------------------------------------------------------------------------

@router.get("/rep-performance", response_model=KpiRepPerformanceResponse)
def get_kpi_rep_performance(
    days: int = Query(30, ge=1, le=365, description="Trailing window length in days"),
    start: Optional[str] = Query(None, description="YYYY-MM-DD inclusive (overrides days)"),
    end: Optional[str] = Query(None, description="YYYY-MM-DD inclusive"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Per-rep (setter/closer) funnel + close/cash totals: current period, the
    equal-length previous period, and each metric's personal-best month."""
    org_id = _org_id(current_user)
    today = date.today()
    range_end = _parse_date(end) if end else today
    range_start = _parse_date(start) if start else range_end - timedelta(days=days - 1)
    if range_end < range_start:
        raise HTTPException(status_code=400, detail="end must be on or after start")
    return build_rep_performance(db, org_id, range_start=range_start, range_end=range_end)


@router.get("/entries/{entry_date}/revenue-contributors", response_model=KpiRevenueContributorsResponse)
def get_kpi_revenue_contributors(
    entry_date: str,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Which clients' payments made up this day's cash_collected (Stripe/Whop/manual)."""
    org_id = _org_id(current_user)
    day = _parse_date(entry_date)
    contributors = get_revenue_contributors_for_day(db, org_id, day)
    return KpiRevenueContributorsResponse(
        entry_date=day,
        total_cents=sum(c.amount_cents for c in contributors),
        contributors=contributors,
    )


@router.get("/entries/{entry_date}/bookable-clients", response_model=KpiBookableClientsResponse)
def get_kpi_bookable_clients(
    entry_date: str,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Clients booked this day — the EOD setter picker's search list."""
    org_id = _org_id(current_user)
    day = _parse_date(entry_date)
    clients = find_clients_booked_on_day(db, org_id, day)
    return KpiBookableClientsResponse(
        entry_date=day,
        clients=[
            KpiBookableClient(
                client_id=c.id,
                client_name=(f"{c.first_name or ''} {c.last_name or ''}".strip() or c.email or "Unknown"),
                email=c.email,
            )
            for c in clients
        ],
    )


# ---------------------------------------------------------------------------
# Flags
# ---------------------------------------------------------------------------

@router.get("/flags", response_model=KpiFlagsResponse)
def get_kpi_flags(
    month: Optional[str] = Query(
        None,
        description="YYYY-MM-DD (any day) — evaluate bottlenecks for that calendar month",
    ),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    bench = _get_or_seed_benchmarks(db, org_id)
    focus = _parse_date(month) if month else None
    flags = detect_bottlenecks(
        db,
        org_id,
        thresholds_raw=bench.thresholds if isinstance(bench.thresholds, dict) else None,
        focus_month=focus,
    )
    return KpiFlagsResponse(flags=flags, generated_at=utcnow())


def _resolve_bench_by_token(db: Session, token: str) -> OrgKpiBenchmark:
    try:
        token_uuid = uuid.UUID(token)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Invalid entry token") from exc
    bench = (
        db.query(OrgKpiBenchmark)
        .filter(OrgKpiBenchmark.entry_form_token == token_uuid)
        .first()
    )
    if not bench:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Invalid entry token")
    return bench


# Labels for the EOD Discord message (field order = display order).
_EOD_DISCORD_LABELS = (
    ("outreach_sent", "Outreach sent"),
    ("respondents", "Replies"),
    ("followups_sent", "Follow-ups sent"),
    ("new_conversations", "New conversations"),
    ("conversations_nurtured", "Conversations nurtured"),
    ("inbound_icp_leads", "Inbound ICP leads"),
    ("calls_pitched", "Calls pitched"),
    ("inbound_bookings", "Inbound bookings"),
    ("outbound_bookings", "Outbound bookings"),
    ("calls_booked", "Calls booked"),
    ("calls_taken", "Calls taken"),
    ("no_shows", "No-shows"),
    ("closes", "Closes"),
    ("cash_collected", "Cash collected"),
    ("revenue", "Revenue"),
    ("new_followers", "New followers"),
    ("content_posted", "Content posted"),
)


def build_eod_discord_message(rep_label: str, entry_day: date, submitted: Dict[str, Any]) -> Dict[str, Any]:
    """
    Title / description / fields for an EOD form Discord post. Numbers go in compact
    fields; the setter's own words (content attracting ICP, setter context) go in the
    description so long notes aren't truncated into a 1024-char inline field.
    """
    lines = [f"Submitted by: **{rep_label}**"]
    content = (submitted.get("best_content_type") or "").strip()
    if content:
        lines.append(f"\n**Content attracting ICP:** {content}")
    context = (submitted.get("setter_context") or "").strip()
    if context:
        quoted = "\n".join(f"> {line}" if line.strip() else ">" for line in context.splitlines())
        lines.append(f"\n**Setter context**\n{quoted}")
    booked = submitted.get("setter_booked_client_ids") or []

    fields = []
    for key, label in _EOD_DISCORD_LABELS:
        value = submitted.get(key)
        if value is None:
            continue
        if isinstance(value, bool):
            value = "Yes" if value else "No"
        elif key in ("cash_collected", "revenue"):
            value = f"${float(value):,.0f}"
        fields.append((label, str(value)))
    if booked:
        fields.append(("Booked clients tagged", str(len(booked))))

    description = "\n".join(lines)
    if len(description) > 3900:  # Discord embed description limit is 4096
        description = description[:3900].rstrip() + "…"
    return {"title": f"EOD form submitted — {entry_day.isoformat()}", "description": description, "fields": fields[:25]}


def _notify_discord_eod_form(
    db: Session,
    org_id: uuid.UUID,
    entry_day: date,
    rep_user_id: Optional[uuid.UUID],
    body: "KpiDailyEntryUpdate",
) -> None:
    """Best-effort Discord ping for an EOD form submission. Never raises."""
    try:
        from app.services import discord_notify

        rep_label = "Org aggregate"
        if rep_user_id:
            rep = db.query(User).filter(User.id == rep_user_id).first()
            rep_label = (getattr(rep, "name", None) or getattr(rep, "email", None) or str(rep_user_id)) if rep else str(rep_user_id)

        msg = build_eod_discord_message(rep_label, entry_day, body.model_dump(exclude_unset=True))
        discord_notify.send_discord_event_background(org_id, "eod_form", **msg)
    except Exception:
        pass


@router.get("/public/{token}/reps", response_model=KpiRepOptionsResponse)
def get_public_kpi_reps(token: str, db: Session = Depends(get_db)):
    """Rep options for the public entry form's 'who are you?' picker."""
    bench = _resolve_bench_by_token(db, token)
    sales = _sales_rep_ids(db, bench.org_id)
    members = list_org_member_options(db, bench.org_id)
    from app.services.closeloop_client import get_closeloop_token

    closeloop = get_closeloop_token(db, bench.org_id) is not None
    from app.services.auto_eod import auto_tracked_since
    from app.services.kpi_org_totals import INSTAGRAM_OWNED_FIELDS

    since = auto_tracked_since(db, bench.org_id)
    auto = {"auto_tracked_fields": list(INSTAGRAM_OWNED_FIELDS) if since else [], "auto_tracked_since": since}
    if sales:
        return KpiRepOptionsResponse(
            reps=[m for m in members if uuid.UUID(str(m.id)) in sales],
            require_rep=True,
            closeloop_connected=closeloop,
            **auto,
        )
    return KpiRepOptionsResponse(reps=members, closeloop_connected=closeloop, **auto)


def _sales_rep_ids(db: Session, org_id: uuid.UUID) -> set:
    """Members whose role is Sales rep (Settings → Team) — they owe the daily EOD."""
    from app.models.user_organization import UserOrganization

    return {
        uid
        for (uid,) in db.query(UserOrganization.user_id)
        .filter(UserOrganization.org_id == org_id, UserOrganization.team_role == "sales")
        .all()
    }


@router.get(
    "/public/{token}/entries/{entry_date}/bookable-clients",
    response_model=KpiBookableClientsResponse,
)
def get_public_kpi_bookable_clients(token: str, entry_date: str, db: Session = Depends(get_db)):
    """Clients booked this day — the public EOD form's setter picker search list."""
    bench = _resolve_bench_by_token(db, token)
    day = _parse_date(entry_date)
    clients = find_clients_booked_on_day(db, bench.org_id, day)
    return KpiBookableClientsResponse(
        entry_date=day,
        clients=[
            KpiBookableClient(
                client_id=c.id,
                client_name=(f"{c.first_name or ''} {c.last_name or ''}".strip() or c.email or "Unknown"),
                email=c.email,
            )
            for c in clients
        ],
    )


@router.get("/reps", response_model=KpiRepOptionsResponse)
def get_kpi_reps(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Rep options for the in-app entry rep picker."""
    org_id = _org_id(current_user)
    return KpiRepOptionsResponse(reps=list_org_member_options(db, org_id))


@router.get("/public/{token}/entries/{entry_date}", response_model=KpiDailyEntryRead)
def get_public_kpi_entry(
    token: str,
    entry_date: str,
    rep_user_id: Optional[str] = Query(None),
    db: Session = Depends(get_db),
):
    bench = _resolve_bench_by_token(db, token)
    day = _parse_date(entry_date)
    rep_uuid = _validated_rep_user_id(db, bench.org_id, rep_user_id)
    row = (
        db.query(OrgKpiDailyEntry)
        .filter(
            OrgKpiDailyEntry.org_id == bench.org_id,
            OrgKpiDailyEntry.entry_date == day,
            OrgKpiDailyEntry.rep_user_id == rep_uuid,
        )
        .first()
    )
    if row is None:
        row = OrgKpiDailyEntry(org_id=bench.org_id, entry_date=day, rep_user_id=rep_uuid)
        db.add(row)
        db.commit()
        db.refresh(row)
    return _with_auto_zero_defaults(
        KpiDailyEntryRead.from_orm_row(row),
        day,
        calendar_available=_has_calendar_source(db, bench.org_id),
        payments_available=_has_payment_source(db, bench.org_id),
    )


@router.put("/public/{token}/entries/{entry_date}", response_model=KpiDailyEntryRead)
def upsert_public_kpi_entry(
    token: str,
    entry_date: str,
    body: KpiDailyEntryUpdate,
    rep_user_id: Optional[str] = Query(
        None, description="Attribute this entry to a rep instead of the org aggregate"
    ),
    db: Session = Depends(get_db),
):
    bench = _resolve_bench_by_token(db, token)
    day = _parse_date(entry_date)
    rep_uuid = _validated_rep_user_id(db, bench.org_id, rep_user_id)
    if rep_uuid is None and _sales_rep_ids(db, bench.org_id):
        # With sales reps set up, an unattributed EOD would land in the shared org row:
        # not stamped as anyone's EOD and missing from the rep filter / team view.
        raise HTTPException(status_code=400, detail="Choose your name at the top of the form before submitting.")
    # Public survey submissions add to the day's existing totals; grid edits stay absolute.
    result = _upsert_kpi_entry_for_org(
        db=db,
        org_id=bench.org_id,
        entry_day=day,
        payload=body.model_dump(exclude_unset=True),
        additive=True,
        rep_user_id=rep_uuid,
        mark_submitted=rep_uuid is not None,
    )
    _notify_discord_eod_form(db, bench.org_id, day, rep_uuid, body)
    return result

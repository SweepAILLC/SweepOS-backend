"""
Combined Finances (Stripe + Whop + Manual) read APIs.
"""
from __future__ import annotations

import uuid
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Dict, List, Tuple

from fastapi import APIRouter, Depends, Query
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.db.session import get_db
from app.api.deps import get_current_user
from app.models.user import User
from app.models.stripe_payment import StripePayment
from app.models.whop_payment import WhopPayment
from app.models.manual_payment import ManualPayment
from app.models.oauth_token import OAuthToken, OAuthProvider
from app.schemas.finances import (
    FinancesCombinedSummary,
    FinancesSourceSlice,
    FinancesRevenueTimelineResponse,
    FinancesTimelinePoint,
)
from app.api.stripe import check_stripe_connected
from app.services.date_window import EPOCH, explicit_window
from app.services.finances_cash import finances_period_bounds

router = APIRouter()


def _org_id(user: User) -> uuid.UUID:
    return getattr(user, "selected_org_id", user.org_id)


def _whop_connected(db: Session, org_id: uuid.UUID) -> bool:
    return (
        db.query(OAuthToken)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.WHOP)
        .first()
        is not None
    )


def _naive_utc(ts: datetime) -> datetime:
    if ts.tzinfo is not None:
        return ts.astimezone(timezone.utc).replace(tzinfo=None)
    return ts


def _stripe_succeeded_cents_since(
    db: Session, org_id: uuid.UUID, since: datetime, until: datetime
) -> int:
    """Dedupe by stripe_id (latest row wins), then sum amounts with created_at in [since, until]."""
    total = 0
    for p in _stripe_succeeded_in_window(db, org_id, since, until):
        total += p.amount_cents or 0
    return total


_MEMO_KEY = "_finances_summary_memo"


def _memo(db: Session, key: tuple, load):
    """Reuse a loader's rows within one finances_summary request.

    The summary asks for the same full payment lists for ~4 windows plus first-time AOV; without
    this each ask re-reads the org's whole history. Off unless the summary turned it on, so other
    endpoints (and anything that writes) always read fresh.
    """
    memo = getattr(db, "info", {}).get(_MEMO_KEY)
    if memo is None:
        return load()
    if key not in memo:
        memo[key] = load()
    return memo[key]


@contextmanager
def payment_rows_memo(db: Session):
    """Share loaded payment rows between the window helpers for the duration of a read-only block."""
    if db.info.get(_MEMO_KEY) is not None:
        yield
        return
    db.info[_MEMO_KEY] = {}
    try:
        yield
    finally:
        db.info.pop(_MEMO_KEY, None)


def _stripe_succeeded_all(db: Session, org_id: uuid.UUID) -> List[StripePayment]:
    """Dedupe by stripe_id (latest row wins) across all time, no window filter."""
    return _memo(db, ("stripe", org_id), lambda: _load_stripe_succeeded_all(db, org_id))


def _load_stripe_succeeded_all(db: Session, org_id: uuid.UUID) -> List[StripePayment]:
    rows = (
        db.query(StripePayment)
        .filter(StripePayment.org_id == org_id, StripePayment.status == "succeeded")
        .order_by(StripePayment.created_at.desc())
        .all()
    )
    best: Dict[str, StripePayment] = {}
    for p in rows:
        sid = p.stripe_id or ""
        if not sid:
            continue
        if sid not in best:
            best[sid] = p
    return list(best.values())


def _stripe_succeeded_in_window(
    db: Session, org_id: uuid.UUID, since: datetime, until: datetime
) -> List[StripePayment]:
    out: List[StripePayment] = []
    for p in _stripe_succeeded_all(db, org_id):
        ts = p.created_at
        if not ts or ts < since or ts > until:
            continue
        out.append(p)
    return out


def _stripe_order_count_since(db: Session, org_id: uuid.UUID, since: datetime, until: datetime) -> int:
    return len(_stripe_succeeded_in_window(db, org_id, since, until))


def _whop_paid_all(db: Session, org_id: uuid.UUID) -> List[WhopPayment]:
    return _memo(
        db,
        ("whop", org_id),
        lambda: db.query(WhopPayment)
        .filter(WhopPayment.org_id == org_id, func.lower(WhopPayment.status) == "paid")
        .all(),
    )


def _whop_paid_in_window(
    db: Session, org_id: uuid.UUID, since: datetime, until: datetime
) -> List[WhopPayment]:
    out: List[WhopPayment] = []
    for p in _whop_paid_all(db, org_id):
        ts = p.created_at
        if not ts or ts < since or ts > until:
            continue
        out.append(p)
    return out


def _whop_paid_cents_since(db: Session, org_id: uuid.UUID, since: datetime, until: datetime) -> int:
    return sum(p.amount_cents or 0 for p in _whop_paid_in_window(db, org_id, since, until))


def _whop_order_count_since(db: Session, org_id: uuid.UUID, since: datetime, until: datetime) -> int:
    return len(_whop_paid_in_window(db, org_id, since, until))


def _manual_all(db: Session, org_id: uuid.UUID) -> List[ManualPayment]:
    return _memo(
        db,
        ("manual", org_id),
        lambda: db.query(ManualPayment)
        .filter(ManualPayment.org_id == org_id, ManualPayment.superseded_at.is_(None))
        .all(),
    )


def _manual_in_window(
    db: Session, org_id: uuid.UUID, since: datetime, until: datetime
) -> List[ManualPayment]:
    out: List[ManualPayment] = []
    for p in _manual_all(db, org_id):
        ts = p.payment_date or p.created_at
        if not ts:
            continue
        ts = _naive_utc(ts)
        if ts < since or ts > until:
            continue
        out.append(p)
    return out


def _manual_cents_since(db: Session, org_id: uuid.UUID, since: datetime, until: datetime) -> int:
    return sum(p.amount_cents or 0 for p in _manual_in_window(db, org_id, since, until))


def _manual_order_count_since(db: Session, org_id: uuid.UUID, since: datetime, until: datetime) -> int:
    return len(_manual_in_window(db, org_id, since, until))


def _first_time_payment_events(db: Session, org_id: uuid.UUID) -> List[Tuple[datetime, int]]:
    return _memo(db, ("first_time", org_id), lambda: _load_first_time_payment_events(db, org_id))


def _load_first_time_payment_events(db: Session, org_id: uuid.UUID) -> List[Tuple[datetime, int]]:
    """One event per *new* sale: a client's earliest payment across Stripe +
    Whop + manual (all-time), or any payment with no client_id — those can't
    be matched against a repeat, so each counts as its own first-time order.
    Used to keep AOV a "new sale" number instead of being diluted by
    recurring/renewal charges from existing clients."""
    events: List[Tuple[datetime, object, int]] = []
    for p in _stripe_succeeded_all(db, org_id):
        ts = _naive_utc(p.created_at) if p.created_at else None
        if ts:
            events.append((ts, p.client_id, p.amount_cents or 0))
    for p in _whop_paid_all(db, org_id):
        ts = _naive_utc(p.created_at) if p.created_at else None
        if ts:
            events.append((ts, p.client_id, p.amount_cents or 0))
    for p in _manual_all(db, org_id):
        raw_ts = p.payment_date or p.created_at
        ts = _naive_utc(raw_ts) if raw_ts else None
        if ts:
            events.append((ts, p.client_id, p.amount_cents or 0))
    events.sort(key=lambda e: e[0])

    seen_clients = set()
    first_events: List[Tuple[datetime, int]] = []
    for ts, client_id, amount in events:
        if client_id is None:
            first_events.append((ts, amount))
            continue
        if client_id in seen_clients:
            continue
        seen_clients.add(client_id)
        first_events.append((ts, amount))
    return first_events


def _first_time_order_value_since(
    db: Session, org_id: uuid.UUID, since: datetime, until: datetime
) -> Tuple[int, int]:
    """(cents, count) of first-time-payment events landing in [since, until] — the AOV-only view."""
    cents = 0
    count = 0
    for ts, amount in _first_time_payment_events(db, org_id):
        if ts < since or ts > until:
            continue
        cents += amount
        count += 1
    return cents, count


@router.get("/summary", response_model=FinancesCombinedSummary)
def finances_summary(
    range_days: int = Query(30, alias="range", ge=1, le=3660),
    scope: str | None = Query(None, description="Use 'mtd' for month-to-date primary window (matches Stripe dashboard)."),
    start: str | None = Query(None, description="Inclusive org-local YYYY-MM-DD; with `end`, overrides range/scope."),
    end: str | None = Query(None, description="Inclusive org-local YYYY-MM-DD."),
    compare_start: str | None = Query(None, description="Prior-period window start (default: same length before `start`)."),
    compare_end: str | None = Query(None),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """
    Primary KPI window: rolling `range` days ending now, unless scope=mtd (calendar month-to-date)
    or scope=all (all recorded history). Combined cash = Stripe + Whop + manual payments.
    Field `last_30_days_revenue` holds the **primary** window total (not always 30d).
    `start` / `end` (the shared date-range filter) override range/scope; `compare_*` sets the
    prior window, else it is the same length immediately before.
    """
    with payment_rows_memo(db):
        return _finances_summary(db, current_user, range_days, scope, start, end, compare_start, compare_end)


def _finances_summary(db, current_user, range_days, scope, start, end, compare_start, compare_end):
    org_id = _org_id(current_user)
    now = datetime.utcnow()
    mtd_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    explicit = explicit_window(db, org_id, start, end)
    if explicit is not None:
        period_start, period_end = explicit
        if period_start == EPOCH:
            scope = "all"  # all history: no prior period
    else:
        period_start, period_end = finances_period_bounds(scope, range_days, now)
    compare = explicit_window(db, org_id, compare_start, compare_end, name="compare_")

    st_ok = check_stripe_connected(db, org_id)
    wh_ok = _whop_connected(db, org_id)

    smtd_only = _stripe_succeeded_cents_since(db, org_id, mtd_start, now) if st_ok else 0
    wmtd_only = _whop_paid_cents_since(db, org_id, mtd_start, now) if wh_ok else 0
    mmtd_only = _manual_cents_since(db, org_id, mtd_start, now)

    s_pri = _stripe_succeeded_cents_since(db, org_id, period_start, period_end) if st_ok else 0
    w_pri = _whop_paid_cents_since(db, org_id, period_start, period_end) if wh_ok else 0
    m_pri = _manual_cents_since(db, org_id, period_start, period_end)

    s_pri_n = _stripe_order_count_since(db, org_id, period_start, period_end) if st_ok else 0
    w_pri_n = _whop_order_count_since(db, org_id, period_start, period_end) if wh_ok else 0
    m_pri_n = _manual_order_count_since(db, org_id, period_start, period_end)

    smtd_n = _stripe_order_count_since(db, org_id, mtd_start, now) if st_ok else 0
    wmtd_n = _whop_order_count_since(db, org_id, mtd_start, now) if wh_ok else 0
    mmtd_n = _manual_order_count_since(db, org_id, mtd_start, now)

    ft_pri_cents, ft_pri_count = _first_time_order_value_since(db, org_id, period_start, period_end)
    ft_mtd_cents, ft_mtd_count = _first_time_order_value_since(db, org_id, mtd_start, now)

    prior_revenue: float | None = None
    prior_orders: int | None = None
    prior_ft_revenue: float | None = None
    prior_ft_orders: int | None = None
    if compare is not None or scope != "all":
        if compare is not None:
            prior_start, prior_end = compare
        else:
            span = period_end - period_start
            prior_end = period_start
            prior_start = prior_end - span
        sp = _stripe_succeeded_cents_since(db, org_id, prior_start, prior_end) if st_ok else 0
        wp = _whop_paid_cents_since(db, org_id, prior_start, prior_end) if wh_ok else 0
        mp = _manual_cents_since(db, org_id, prior_start, prior_end)
        prior_revenue = (sp + wp + mp) / 100.0
        prior_orders = (
            (_stripe_order_count_since(db, org_id, prior_start, prior_end) if st_ok else 0)
            + (_whop_order_count_since(db, org_id, prior_start, prior_end) if wh_ok else 0)
            + _manual_order_count_since(db, org_id, prior_start, prior_end)
        )
        ft_prior_cents, ft_prior_count = _first_time_order_value_since(db, org_id, prior_start, prior_end)
        prior_ft_revenue = ft_prior_cents / 100.0
        prior_ft_orders = ft_prior_count

    return FinancesCombinedSummary(
        stripe_connected=st_ok,
        whop_connected=wh_ok,
        combined=FinancesSourceSlice(
            last_30_days_revenue=(s_pri + w_pri + m_pri) / 100.0,
            last_mtd_revenue=(smtd_only + wmtd_only + mmtd_only) / 100.0,
            last_30_days_order_count=s_pri_n + w_pri_n + m_pri_n,
            last_mtd_order_count=smtd_n + wmtd_n + mmtd_n,
        ),
        stripe=FinancesSourceSlice(
            last_30_days_revenue=s_pri / 100.0,
            last_mtd_revenue=smtd_only / 100.0,
            last_30_days_order_count=s_pri_n,
            last_mtd_order_count=smtd_n,
        ),
        whop=FinancesSourceSlice(
            last_30_days_revenue=w_pri / 100.0,
            last_mtd_revenue=wmtd_only / 100.0,
            last_30_days_order_count=w_pri_n,
            last_mtd_order_count=wmtd_n,
        ),
        manual=FinancesSourceSlice(
            last_30_days_revenue=m_pri / 100.0,
            last_mtd_revenue=mmtd_only / 100.0,
            last_30_days_order_count=m_pri_n,
            last_mtd_order_count=mmtd_n,
        ),
        prior_period_revenue=prior_revenue,
        prior_period_order_count=prior_orders,
        aov_first_time_revenue=ft_pri_cents / 100.0,
        aov_first_time_order_count=ft_pri_count,
        aov_mtd_first_time_revenue=ft_mtd_cents / 100.0,
        aov_mtd_first_time_order_count=ft_mtd_count,
        prior_period_aov_first_time_revenue=prior_ft_revenue,
        prior_period_aov_first_time_order_count=prior_ft_orders,
    )


@router.get("/revenue-timeline", response_model=FinancesRevenueTimelineResponse)
def finances_revenue_timeline(
    range_days: int = Query(30, ge=1, le=3660, alias="range"),
    scope: str | None = Query(None, description="'mtd' = calendar month start; 'all' = entire history."),
    group_by: str = Query("day"),
    start: str | None = Query(None, description="Inclusive org-local YYYY-MM-DD; with `end`, overrides range/scope."),
    end: str | None = Query(None),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    explicit = explicit_window(db, org_id, start, end)
    since, until = explicit if explicit is not None else finances_period_bounds(scope, range_days)
    # Legacy windows end "now"; only explicit windows cap the end (future-dated rows excluded either way).
    if explicit is None:
        until = datetime.max
    gb = group_by if group_by in ("day", "week") else "day"

    stripe_by_key: Dict[str, float] = defaultdict(float)
    if check_stripe_connected(db, org_id):
        seen: Dict[str, StripePayment] = {}
        for p in (
            db.query(StripePayment)
            .filter(
                StripePayment.org_id == org_id,
                StripePayment.status == "succeeded",
                StripePayment.created_at >= since,
                StripePayment.created_at < until,
            )
            .order_by(StripePayment.created_at.desc())
            .all()
        ):
            sid = p.stripe_id or ""
            if sid and sid not in seen:
                seen[sid] = p
        for p in seen.values():
            ts = p.created_at
            if not ts:
                continue
            if gb == "week":
                iso = ts.isocalendar()
                key = f"{iso[0]}-W{iso[1]:02d}"
            else:
                key = ts.strftime("%Y-%m-%d")
            stripe_by_key[key] += (p.amount_cents or 0) / 100.0

    whop_by_key: Dict[str, float] = defaultdict(float)
    if _whop_connected(db, org_id):
        for p in (
            db.query(WhopPayment)
            .filter(WhopPayment.org_id == org_id, WhopPayment.created_at >= since, WhopPayment.created_at < until)
            .all()
        ):
            if (p.status or "").lower() != "paid":
                continue
            ts = p.created_at
            if not ts:
                continue
            if gb == "week":
                iso = ts.isocalendar()
                key = f"{iso[0]}-W{iso[1]:02d}"
            else:
                key = ts.strftime("%Y-%m-%d")
            whop_by_key[key] += (p.amount_cents or 0) / 100.0

    manual_by_key: Dict[str, float] = defaultdict(float)
    for p in (
        db.query(ManualPayment)
        .filter(ManualPayment.org_id == org_id, ManualPayment.superseded_at.is_(None))
        .all()
    ):
        ts = p.payment_date or p.created_at
        if not ts:
            continue
        ts = _naive_utc(ts)
        if ts < since or ts >= until:
            continue
        if gb == "week":
            iso = ts.isocalendar()
            key = f"{iso[0]}-W{iso[1]:02d}"
        else:
            key = ts.strftime("%Y-%m-%d")
        manual_by_key[key] += (p.amount_cents or 0) / 100.0

    all_keys = sorted(
        set(stripe_by_key.keys()) | set(whop_by_key.keys()) | set(manual_by_key.keys())
    )
    timeline: List[FinancesTimelinePoint] = []
    for k in all_keys:
        sr = stripe_by_key.get(k, 0.0)
        wr = whop_by_key.get(k, 0.0)
        mr = manual_by_key.get(k, 0.0)
        timeline.append(
            FinancesTimelinePoint(
                date=k,
                stripe_revenue=sr,
                whop_revenue=wr,
                manual_revenue=mr,
                total_revenue=sr + wr + mr,
            )
        )
    return FinancesRevenueTimelineResponse(timeline=timeline, group_by=gb)

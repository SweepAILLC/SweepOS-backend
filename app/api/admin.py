"""
Admin API endpoints for managing organizations, permissions, and global settings.
Only accessible to admin/owner users.
"""
import logging
from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from sqlalchemy.orm import Session
from sqlalchemy import func, desc, asc, and_, or_, text, exists
from typing import Dict, List, Optional
from uuid import UUID

from app.core.consulting import CONSULTING_TIER_VALUES, normalize_consulting_tier
from app.db.session import get_db
from app.api.deps import get_current_user, require_admin, MAIN_ORG_ID
from app.models.user import User
from app.models.organization import Organization
from app.models.client import Client
from app.models.funnel import Funnel, FunnelStep
from app.models.event import Event
from app.models.stripe_payment import StripePayment
from app.models.stripe_subscription import StripeSubscription
from app.models.stripe_treasury_transaction import StripeTreasuryTransaction, TreasuryTransactionStatus
from app.models.oauth_token import OAuthToken, OAuthProvider
from app.models.client import LifecycleState
from app.schemas.organization import (
    Organization as OrganizationSchema,
    OrganizationUpdate,
    OrganizationWithStats,
)
from app.schemas.invitation import (
    InviteOrgAdminRequest,
    InviteUserRequest,
    InvitationExpiryUpdate,
    InvitationResponse,
)
from app.models.organization_invitation import OrganizationInvitation
from app.models.client_checkin import ClientCheckIn
from app.models.manual_payment import ManualPayment
from app.models.whop_payment import WhopPayment
from app.schemas.admin import (
    OrganizationDashboardSummary,
    OrganizationFunnelCreate,
    OrganizationFunnelUpdate,
    FunnelConversionMetric,
    FunnelStepConversion,
    GlobalHealthResponse,
    HealthTrendPeriod,
    LlmUsageSummary,
    LlmUsageFeatureBreakdown,
    LlmUsageOrgBreakdown,
    LlmUsageTimeseriesResponse,
    LlmUsageTimeseriesPoint,
    OrgActivityRow,
    OwnerOrgNoticeCreate,
    OwnerOrgNoticeResponse,
)
from app.schemas.funnel import Funnel as FunnelSchema
from app.schemas.permission import (
    OrganizationTabPermission as OrgTabPermissionSchema,
    OrganizationTabPermissionCreate,
    OrganizationTabPermissionUpdate
)
from app.models.organization_tab_permission import OrganizationTabPermission
from app.models.portal_todo import PortalTodo
from app.services.kpi_org_totals import fold_org_daily_totals
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.models.org_kpi_benchmark import OrgKpiBenchmark
from app.schemas.kpi import KpiRepPerformanceResponse, KpiSnapshotResponse
from app.services.kpi_bottleneck_service import detect_bottlenecks, utcnow
from app.services.kpi_compute import build_kpi_snapshot
from app.services.kpi_rep_performance import build_rep_performance
from app.services.kpi_integration_sync import (
    paid_leads_by_day,
    has_calendar_source,
    has_payment_source,
)
from app.schemas.portal import (
    PortalTodoCreate,
    PortalTodoUpdate,
    PortalTodoResponse,
    PortalSharedPadCreate,
    PortalSharedPadRename,
    PortalSharedPadUpdate,
    PortalSharedPadResponse,
    PortalSharedPadSummary,
    PortalSharedPadDefaultUpdate,
    PortalSharedPadDefaultResponse,
    FunnelSimulatorScenarioResponse,
    FunnelSimulatorScenarioCreate,
    FunnelSimulatorScenarioUpdate,
)
from app.schemas.content_angle_map import (
    ContentAngleDeleteBody,
    ContentAngleMapOut,
    ContentAnglePatchBody,
    ContentAnglePillsPutBody,
    ContentAngleRegenerateBody,
)
from app.services import portal_shared_pads as pads_svc
from app.core.config import settings
from app.core.rate_limit import rate_limit, check_sliding_window
import uuid
from datetime import date, datetime, timedelta, timezone

router = APIRouter()


def _org_performance_maps(db: Session, now: datetime):
    """Batched cash / MRR maps for the organizations grid (Finances combined cash)."""
    from app.services.finances_cash import org_combined_cash_maps

    cash_30, cash_prev, cash_all = org_combined_cash_maps(db, now)

    mrr = {}
    try:
        for org_id, val in (
            db.query(StripeSubscription.org_id, func.coalesce(func.sum(StripeSubscription.mrr), 0))
            .filter(StripeSubscription.status.in_(["active", "trialing"]))
            .group_by(StripeSubscription.org_id)
            .all()
        ):
            mrr[org_id] = float(val or 0)
    except Exception:
        db.rollback()

    return cash_30, cash_prev, cash_all, mrr


def _utc_naive(dt_aware: datetime) -> datetime:
    return dt_aware.astimezone(timezone.utc).replace(tzinfo=None)


def _sales_calls_booked_count(
    db: Session,
    *,
    start: datetime,
    end: datetime,
    org_id: Optional[UUID] = None,
) -> int:
    """Booked-call KPIs count sales calls only (non-cancelled), matching Sales KPIs live fields."""
    q = db.query(func.count(ClientCheckIn.id)).filter(
        ClientCheckIn.is_sales_call == True,  # noqa: E712
        ClientCheckIn.cancelled == False,  # noqa: E712
        ClientCheckIn.start_time >= start,
        ClientCheckIn.start_time < end,
    )
    if org_id is not None:
        q = q.filter(ClientCheckIn.org_id == org_id)
    return q.scalar() or 0


def _global_show_up_rate_pct(
    db: Session,
    period_start: datetime,
    period_end: datetime,
    now_utc: datetime,
) -> Optional[float]:
    """Past sales-call check-ins in window: attended / scheduled (non-cancelled, sales calls only)."""
    q = db.query(ClientCheckIn).filter(
        ClientCheckIn.is_sales_call == True,  # noqa: E712
        ClientCheckIn.cancelled == False,  # noqa: E712
        ClientCheckIn.provider.in_(["calcom", "calendly"]),
        ClientCheckIn.start_time >= period_start,
        ClientCheckIn.start_time < period_end,
        ClientCheckIn.start_time < now_utc,
    )
    rows = q.all()
    if not rows:
        return None
    attended = sum(1 for c in rows if not getattr(c, "no_show", False))
    total = len(rows)
    return round((attended / total) * 100.0, 1) if total else None


def _global_close_rate_pct(
    db: Session,
    period_start: datetime,
    period_end: datetime,
    now_utc: datetime,
) -> Optional[float]:
    """Sales calls: share with client having at least one succeeded Stripe payment (matches org calendar endpoint)."""
    has_succeeded_payment = exists().where(
        and_(
            StripePayment.client_id == ClientCheckIn.client_id,
            StripePayment.org_id == ClientCheckIn.org_id,
            StripePayment.status == "succeeded",
        )
    )
    base = (
        db.query(func.count(ClientCheckIn.id))
        .filter(
            ClientCheckIn.is_sales_call == True,
            ClientCheckIn.cancelled == False,
            ClientCheckIn.provider.in_(["calcom", "calendly"]),
            ClientCheckIn.start_time >= period_start,
            ClientCheckIn.start_time < period_end,
            ClientCheckIn.start_time < now_utc,
        )
    )
    total = base.scalar() or 0
    if not total:
        return None
    closed = (
        db.query(func.count(ClientCheckIn.id))
        .filter(
            ClientCheckIn.is_sales_call == True,
            ClientCheckIn.cancelled == False,
            ClientCheckIn.provider.in_(["calcom", "calendly"]),
            ClientCheckIn.start_time >= period_start,
            ClientCheckIn.start_time < period_end,
            ClientCheckIn.start_time < now_utc,
        )
        .filter(has_succeeded_payment)
        .scalar()
        or 0
    )
    return round((closed / total) * 100.0, 1)


def _utc_month_start(dt: datetime) -> datetime:
    """UTC-aware instant at start of calendar month for dt (naive assumed UTC)."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt = dt.astimezone(timezone.utc)
    return dt.replace(day=1, hour=0, minute=0, second=0, microsecond=0)


def _add_one_calendar_month_first(dt_start: datetime) -> datetime:
    """dt_start must be UTC-aware first-of-month."""
    y, m = dt_start.year, dt_start.month
    if m == 12:
        return dt_start.replace(year=y + 1, month=1)
    return dt_start.replace(month=m + 1)


def _org_sales_call_rates(
    db: Session,
    org_id: UUID,
    period_start: datetime,
    period_end: datetime,
    now_utc: datetime,
    conversion_dates=None,
) -> Dict[str, Optional[float]]:
    """
    Show-up rate + close rate for Terminal / health trends — shared engine,
    see kpi_integration_sync.compute_sales_call_rates_for_window for the
    exact denominator/provider/payment-source rules.
    """
    from app.services.kpi_integration_sync import compute_sales_call_rates_for_window

    result = compute_sales_call_rates_for_window(
        db, org_id, period_start, period_end, now_utc=now_utc, conversion_dates=conversion_dates
    )
    return {
        "show_up_rate_pct": result["show_up_rate_pct"],
        "close_rate_pct": result["close_rate_pct"],
    }


def _org_cash_usd_window(
    db: Session,
    org_id: UUID,
    org_created_naive: datetime,
    ps_naive: datetime,
    pe_exclusive_naive: datetime,
    uses_treasury: bool,
    now_naive: datetime,
) -> float:
    """Cash in [ps, pe); clips start to onboarding. Treasury or Stripe-only (matches single-org 30d logic)."""
    effective_start = max(ps_naive.replace(tzinfo=None) if ps_naive.tzinfo else ps_naive, org_created_naive)
    if effective_start >= pe_exclusive_naive:
        return 0.0
    ce = min(pe_exclusive_naive.replace(tzinfo=None) if pe_exclusive_naive.tzinfo else pe_exclusive_naive, now_naive)
    if effective_start >= ce:
        return 0.0
    if uses_treasury:
        tsum = db.query(func.coalesce(func.sum(StripeTreasuryTransaction.amount), 0)).filter(
            StripeTreasuryTransaction.org_id == org_id,
            StripeTreasuryTransaction.status == TreasuryTransactionStatus.POSTED,
            StripeTreasuryTransaction.amount > 0,
            StripeTreasuryTransaction.posted_at >= effective_start,
            StripeTreasuryTransaction.posted_at < ce,
            StripeTreasuryTransaction.posted_at >= org_created_naive,
        ).scalar()
        return float(tsum or 0) / 100.0
    cents = db.query(func.coalesce(func.sum(StripePayment.amount_cents), 0)).filter(
        StripePayment.org_id == org_id,
        StripePayment.status == "succeeded",
        StripePayment.created_at >= effective_start,
        StripePayment.created_at < ce,
        StripePayment.created_at >= org_created_naive,
    ).scalar()
    return float(cents or 0) / 100.0


def _org_cash_total_since_onboarding(
    db: Session,
    org_id: UUID,
    org_created_naive: datetime,
    uses_treasury: bool,
    now_naive: datetime,
) -> float:
    if uses_treasury:
        tsum = db.query(func.coalesce(func.sum(StripeTreasuryTransaction.amount), 0)).filter(
            StripeTreasuryTransaction.org_id == org_id,
            StripeTreasuryTransaction.status == TreasuryTransactionStatus.POSTED,
            StripeTreasuryTransaction.amount > 0,
            StripeTreasuryTransaction.posted_at >= org_created_naive,
            StripeTreasuryTransaction.posted_at <= now_naive,
        ).scalar()
        return float(tsum or 0) / 100.0
    cents = db.query(func.coalesce(func.sum(StripePayment.amount_cents), 0)).filter(
        StripePayment.org_id == org_id,
        StripePayment.status == "succeeded",
        StripePayment.created_at >= org_created_naive,
        StripePayment.created_at <= now_naive,
    ).scalar()
    return float(cents or 0) / 100.0


def _org_cash_all_time(
    db: Session,
    org_id: UUID,
    uses_treasury: bool,
    now_naive: datetime,
) -> float:
    """Canonical all-time cash for one org (Treasury if present, else Stripe), through now."""
    if uses_treasury:
        tsum = db.query(func.coalesce(func.sum(StripeTreasuryTransaction.amount), 0)).filter(
            StripeTreasuryTransaction.org_id == org_id,
            StripeTreasuryTransaction.status == TreasuryTransactionStatus.POSTED,
            StripeTreasuryTransaction.amount > 0,
            StripeTreasuryTransaction.posted_at <= now_naive,
        ).scalar()
        return float(tsum or 0) / 100.0
    cents = db.query(func.coalesce(func.sum(StripePayment.amount_cents), 0)).filter(
        StripePayment.org_id == org_id,
        StripePayment.status == "succeeded",
        StripePayment.created_at <= now_naive,
    ).scalar()
    return float(cents or 0) / 100.0


def _org_manual_cash_all_time(db: Session, org_id: UUID) -> float:
    cents = db.query(func.coalesce(func.sum(ManualPayment.amount_cents), 0)).filter(
        ManualPayment.org_id == org_id,
    ).scalar()
    return float(cents or 0) / 100.0


def _global_stripe_rev_month_post_onboarding(
    db: Session,
    ps_naive: datetime,
    pe_exclusive_naive: datetime,
) -> float:
    """Succeeded Stripe volume in window, only for payments at/after each organization's created_at."""
    cents = (
        db.query(func.coalesce(func.sum(StripePayment.amount_cents), 0))
        .join(Organization, Organization.id == StripePayment.org_id)
        .filter(
            StripePayment.status == "succeeded",
            StripePayment.created_at >= ps_naive,
            StripePayment.created_at < pe_exclusive_naive,
            StripePayment.created_at >= Organization.created_at,
        )
        .scalar()
        or 0
    )
    return float(cents) / 100.0


def _first_of_month_n_months_ago(now_utc: datetime, n: int) -> datetime:
    cur = _utc_month_start(now_utc)
    for _ in range(n):
        y, m = cur.year, cur.month
        if m == 1:
            cur = cur.replace(year=y - 1, month=12)
        else:
            cur = cur.replace(month=m - 1)
    return cur


def _month_series_global_start(db: Session, now_utc: datetime, max_months: int) -> datetime:
    """UTC-aware first-of-month for trend grid (earliest org vs capped lookback)."""
    earliest_month = _utc_month_start(now_utc)
    row = db.query(func.min(Organization.created_at)).scalar()
    if row is not None:
        anchor = row.replace(tzinfo=timezone.utc) if row.tzinfo is None else row.astimezone(timezone.utc)
        earliest_month = _utc_month_start(anchor)
    capped = _first_of_month_n_months_ago(now_utc, max(0, max_months - 1))
    return max(earliest_month, capped)


# Organizations Management
@router.get("/organizations", response_model=List[OrganizationWithStats])
def list_organizations(
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """List all organizations with stats"""
    orgs = db.query(Organization).order_by(Organization.created_at.desc()).all()
    now = datetime.utcnow()
    cash_30, cash_prev, cash_all, mrr_map = _org_performance_maps(db, now)
    from app.services.org_app_activity import activity_maps

    sec_7, sec_30, last_seen, online = activity_maps(db, now)

    # One grouped count per table (was three queries per org).
    def _counts(col):
        return {oid: int(n) for oid, n in db.query(col, func.count()).group_by(col).all()}

    users_by_org = _counts(User.org_id)
    clients_by_org = _counts(Client.org_id)
    funnels_by_org = _counts(Funnel.org_id)

    result = []
    for org in orgs:
        user_count = users_by_org.get(org.id, 0)
        client_count = clients_by_org.get(org.id, 0)
        funnel_count = funnels_by_org.get(org.id, 0)

        org_dict = OrganizationWithStats.model_validate(org, from_attributes=True)
        org_dict.user_count = user_count
        org_dict.client_count = client_count
        org_dict.funnel_count = funnel_count
        org_dict.cash_collected_30d_usd = cash_30.get(org.id, 0.0)
        org_dict.cash_collected_prev_30d_usd = cash_prev.get(org.id, 0.0)
        org_dict.cash_collected_all_time_usd = cash_all.get(org.id, 0.0)
        org_dict.mrr_usd = mrr_map.get(org.id, 0.0)
        org_dict.active_seconds_7d = sec_7.get(org.id, 0)
        org_dict.active_seconds_30d = sec_30.get(org.id, 0)
        org_dict.last_seen_at = last_seen.get(org.id)
        org_dict.currently_online = online.get(org.id, 0) > 0
        result.append(org_dict)
    
    return result


# Signup-link org onboarding (recipient names the org and creates their account)
@router.post("/organizations/invite", response_model=dict, status_code=status.HTTP_201_CREATED)
@rate_limit(max_requests=10, window_seconds=900)  # 10 org invite links per 15 min per admin
def invite_organization(
    body: InviteOrgAdminRequest,
    request: Request,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Mint a signup link. No email is sent. Recipient creates the org and account on accept."""
    import secrets

    name = (body.name or "").strip() or None
    try:
        consulting_tier = normalize_consulting_tier(body.consulting_tier)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid consulting tier")

    org = None
    if name:
        org = Organization(name=name, consulting_tier=consulting_tier)
        db.add(org)
        db.flush()

    from app.services.organization_invitations import (
        invitation_response,
        resolve_invitation_expires_at,
    )

    token = secrets.token_urlsafe(32)
    expires_at = resolve_invitation_expires_at(
        never_expires=body.never_expires,
        expires_at=body.expires_at,
        expires_in_days=body.expires_in_days,
    )
    inv = OrganizationInvitation(
        org_id=org.id if org else None,
        invitee_email=None,
        invitation_type="ORG_ADMIN",
        role="admin",
        token=token,
        expires_at=expires_at,
        created_by=admin_user.id,
        multi_use=bool(body.multi_use),
    )
    db.add(inv)
    db.commit()
    if org:
        db.refresh(org)
    db.refresh(inv)

    return {
        "organization": OrganizationSchema.model_validate(org) if org else None,
        "invitation": invitation_response(inv),
    }


@router.get("/organizations/invitations", response_model=List[InvitationResponse])
def list_all_invitations(
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """List all pending invitations across all organizations (system owner only)."""
    from app.services.organization_invitations import (
        invitation_response,
        pending_invitation_filters,
    )

    invs = (
        db.query(OrganizationInvitation)
        .filter(*pending_invitation_filters())
        .order_by(OrganizationInvitation.created_at.desc())
        .all()
    )
    return [invitation_response(i) for i in invs]


@router.patch(
    "/organizations/invitations/{invitation_id}",
    response_model=InvitationResponse,
)
def admin_update_invitation_expiry(
    invitation_id: UUID,
    body: InvitationExpiryUpdate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    from app.schemas.invitation import InvitationExpiryUpdate as _Expiry  # noqa: F401
    from app.services.organization_invitations import (
        invitation_response,
        resolve_invitation_expires_at,
    )

    inv = (
        db.query(OrganizationInvitation)
        .filter(
            OrganizationInvitation.id == invitation_id,
            OrganizationInvitation.used_at.is_(None),
        )
        .first()
    )
    if not inv:
        raise HTTPException(status_code=404, detail="Invitation not found or already used")
    inv.expires_at = resolve_invitation_expires_at(
        never_expires=body.never_expires,
        expires_at=body.expires_at,
        expires_in_days=body.expires_in_days,
    )
    inv.updated_at = datetime.utcnow()
    db.commit()
    db.refresh(inv)
    return invitation_response(inv)


@router.delete(
    "/organizations/invitations/{invitation_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
def admin_cancel_invitation(
    invitation_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    inv = (
        db.query(OrganizationInvitation)
        .filter(
            OrganizationInvitation.id == invitation_id,
            OrganizationInvitation.used_at.is_(None),
        )
        .first()
    )
    if not inv:
        raise HTTPException(status_code=404, detail="Invitation not found or already used")
    db.delete(inv)
    db.commit()
    return None


@router.post(
    "/organizations/{org_id}/invite-user",
    response_model=InvitationResponse,
    status_code=status.HTTP_201_CREATED,
)
@rate_limit(max_requests=20, window_seconds=900)
def admin_invite_user_to_org(
    org_id: UUID,
    body: InviteUserRequest,
    request: Request,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Create a single-use user invite for any org. Returns the accept link; email is optional."""
    from app.services.organization_invitations import (
        create_user_invitation,
        invitation_accept_link,
        invitation_response,
    )
    from app.services.onboarding_email import send_user_invitation_email

    org = _require_org(db, org_id)
    inv = create_user_invitation(
        db,
        org=org,
        email=body.email,
        role=body.role or "member",
        created_by=admin_user.id,
    )
    email_sent = False
    if body.send_email:
        email_sent = bool(
            send_user_invitation_email(
                to_email=inv.invitee_email,
                org_name=org.name,
                invitation_link=invitation_accept_link(inv.token),
                role=inv.role,
                inviter_name=admin_user.email,
                existing_user=False,
            )
        )
    return invitation_response(inv, email_sent=email_sent)


@router.get("/organizations/{org_id}", response_model=OrganizationWithStats)
def get_organization(
    org_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """Get organization details with stats"""
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Organization not found"
        )
    
    user_count = db.query(func.count(User.id)).filter(
        User.org_id == org.id
    ).scalar() or 0
    
    client_count = db.query(func.count(Client.id)).filter(
        Client.org_id == org.id
    ).scalar() or 0
    
    funnel_count = db.query(func.count(Funnel.id)).filter(
        Funnel.org_id == org.id
    ).scalar() or 0
    
    org_dict = OrganizationWithStats.model_validate(org, from_attributes=True)
    org_dict.user_count = user_count
    org_dict.client_count = client_count
    org_dict.funnel_count = funnel_count
    return org_dict


@router.patch("/organizations/{org_id}", response_model=OrganizationSchema)
def update_organization(
    org_id: UUID,
    org_data: OrganizationUpdate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """Update organization"""
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Organization not found"
        )
    
    if org_data.name is not None:
        org.name = org_data.name
    if org_data.max_user_seats is not None:
        if org_data.max_user_seats < 0:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="max_user_seats must be 0 or greater",
            )
        org.max_user_seats = org_data.max_user_seats
    if org_data.consulting_tier is not None:
        try:
            org.consulting_tier = normalize_consulting_tier(org_data.consulting_tier)
        except ValueError:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Invalid consulting tier",
            )
    if org_data.booking_url is not None:
        org.booking_url = (org_data.booking_url or "").strip() or None
    updates = org_data.model_dump(exclude_unset=True)
    if "program_start_date" in updates:
        org.program_start_date = updates["program_start_date"]
    if "program_end_date" in updates:
        org.program_end_date = updates["program_end_date"]
    start = getattr(org, "program_start_date", None)
    end = getattr(org, "program_end_date", None)
    if start and end and end < start:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="program_end_date must be on or after program_start_date",
        )
    if "program_start_date" in updates or "program_end_date" in updates:
        # The client roadmap runs on these dates: pausing or extending the program
        # here moves the roadmap's end and adds or drops months to match.
        from app.services.client_roadmap_view import sync_roadmap_to_program

        sync_roadmap_to_program(db, org)
        _mirror_program_to_pipeline(db, org)

    db.commit()
    db.refresh(org)
    return org


def _mirror_program_to_pipeline(db: Session, org) -> None:
    """Copy the org's program dates to its client in Sweep's pipeline (best effort)."""
    sp = db.begin_nested()
    try:
        from app.services.client_org_link import push_org_program_to_client

        push_org_program_to_client(db, org)
        sp.commit()
    except Exception as e:
        sp.rollback()
        logging.getLogger(__name__).warning("program sync to pipeline client failed org=%s: %s", org.id, e)


def _safe_sql_ident(name: str) -> bool:
    return bool(name) and name.replace("_", "").isalnum() and name[0].isalpha()


def _purge_organization_rows(db: Session, org_id: UUID) -> None:
    """Delete every row that belongs to this org, including tables added after the manual list.

    A leftover foreign key aborts the transaction, so the org stays in the owner
    portal after delete and after reload. Child tables are cleared in passes
    until the organization row itself can go.
    """
    org_tables = {
        row[0]
        for row in db.execute(
            text(
                """
                SELECT c.relname
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_attribute a
                  ON a.attrelid = c.oid
                 AND a.attname = 'org_id'
                 AND NOT a.attisdropped
                WHERE n.nspname = 'public'
                  AND c.relkind = 'r'
                """
            )
        ).fetchall()
        if _safe_sql_ident(row[0])
    }
    fks = [
        row
        for row in db.execute(
            text(
                """
                SELECT child.relname, att.attname, parent.relname, patt.attname,
                       att.attnotnull, con.confdeltype::text
                FROM pg_constraint con
                JOIN pg_class child ON child.oid = con.conrelid
                JOIN pg_namespace nsp ON nsp.oid = child.relnamespace
                JOIN pg_class parent ON parent.oid = con.confrelid
                JOIN pg_attribute att
                  ON att.attrelid = child.oid
                 AND att.attnum = con.conkey[1]
                 AND NOT att.attisdropped
                JOIN pg_attribute patt
                  ON patt.attrelid = parent.oid
                 AND patt.attnum = con.confkey[1]
                 AND NOT patt.attisdropped
                WHERE con.contype = 'f'
                  AND nsp.nspname = 'public'
                  AND child.relkind = 'r'
                  AND array_length(con.conkey, 1) = 1
                """
            )
        ).fetchall()
        if all(_safe_sql_ident(part) for part in row[:4])
    ]

    def _try(sql: str, params: dict) -> None:
        try:
            with db.begin_nested():
                db.execute(text(sql), params)
        except Exception:
            return

    for _ in range(8):
        for child, child_col, parent, parent_col, not_null, on_delete in fks:
            if parent == "organizations":
                _try(
                    f'DELETE FROM "{child}" WHERE "{child_col}" = :oid',
                    {"oid": org_id},
                )
                continue
            if parent not in org_tables or parent == child:
                continue
            join = f'c."{child_col}" = p."{parent_col}" AND p.org_id = :oid'
            child_is_org_owned = child in org_tables
            if child_is_org_owned:
                # This org's own child rows go.
                _try(
                    f'DELETE FROM "{child}" AS c USING "{parent}" AS p WHERE {join} AND c.org_id = :oid',
                    {"oid": org_id},
                )
            # Rows outside this org that point at this org's rows (another org's KPI entry
            # whose rep was one of this org's users) must never be deleted: unlink them.
            outside = 'AND c.org_id IS DISTINCT FROM :oid' if child_is_org_owned else ''
            if not not_null:
                _try(
                    f'UPDATE "{child}" AS c SET "{child_col}" = NULL FROM "{parent}" AS p '
                    f'WHERE {join} {outside}',
                    {"oid": org_id},
                )
            elif not child_is_org_owned and on_delete != "c":
                # Required link from a table no org owns (per-user settings): it belongs
                # to the parent row, so it goes with it.
                _try(
                    f'DELETE FROM "{child}" AS c USING "{parent}" AS p WHERE {join}',
                    {"oid": org_id},
                )
            # Required link from another org's row: leave it. Deleting the org then fails
            # and rolls back instead of removing another tenant's data.
        for table in org_tables:
            if table == "organizations":
                continue
            _try(f'DELETE FROM "{table}" WHERE org_id = :oid', {"oid": org_id})

    db.execute(text("DELETE FROM organizations WHERE id = :oid"), {"oid": org_id})


@router.delete("/organizations/{org_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_organization(
    org_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """
    Delete organization and all related data.
    Clears every public table that points at this org, then the org row.
    """
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Organization not found"
        )

    # Prevent deleting the main org (safety check)
    if str(org_id) == str(MAIN_ORG_ID):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Cannot delete the main organization"
        )

    try:
        _purge_organization_rows(db, org_id)
        db.commit()
        return None
    except Exception as e:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to delete organization: {str(e)}"
        )


# Global Health Stats
@router.get("/health", response_model=GlobalHealthResponse)
def get_global_health(
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """Platform-wide metrics: revenue, scale, funnel engagement, growth (30d), integrations."""
    now = datetime.utcnow()
    thirty_days_ago = now - timedelta(days=30)

    total_orgs = db.query(func.count(Organization.id)).scalar() or 0
    orgs_created_30d = db.query(func.count(Organization.id)).filter(
        Organization.created_at >= thirty_days_ago
    ).scalar() or 0

    total_users = db.query(func.count(User.id)).scalar() or 0
    users_created_30d = db.query(func.count(User.id)).filter(
        User.created_at >= thirty_days_ago
    ).scalar() or 0

    total_clients = db.query(func.count(Client.id)).scalar() or 0
    clients_created_30d = db.query(func.count(Client.id)).filter(
        Client.created_at >= thirty_days_ago
    ).scalar() or 0

    total_funnels = db.query(func.count(Funnel.id)).scalar() or 0
    total_events = db.query(func.count(Event.id)).scalar() or 0
    total_events_30d = db.query(func.count(Event.id)).filter(
        Event.occurred_at >= thirty_days_ago
    ).scalar() or 0

    total_payments = db.query(func.count(StripePayment.id)).scalar() or 0
    total_subscriptions = db.query(func.count(StripeSubscription.id)).scalar() or 0
    active_subscriptions = db.query(func.count(StripeSubscription.id)).filter(
        StripeSubscription.status.in_(["active", "trialing"])
    ).scalar() or 0

    mrr_sum = db.query(func.sum(StripeSubscription.mrr)).filter(
        StripeSubscription.status.in_(["active", "trialing"])
    ).scalar()
    total_mrr_usd = float(mrr_sum) if mrr_sum is not None else 0.0

    rev_all = db.query(func.sum(StripePayment.amount_cents)).filter(
        StripePayment.status == "succeeded"
    ).scalar() or 0
    total_revenue_stripe = float(rev_all) / 100.0

    rev_30 = db.query(func.sum(StripePayment.amount_cents)).filter(
        StripePayment.status == "succeeded",
        StripePayment.created_at >= thirty_days_ago,
    ).scalar() or 0
    last_30_stripe = float(rev_30) / 100.0

    treasury_30 = 0.0
    try:
        tsum = db.query(func.sum(StripeTreasuryTransaction.amount)).filter(
            StripeTreasuryTransaction.status == TreasuryTransactionStatus.POSTED,
            StripeTreasuryTransaction.amount > 0,
            StripeTreasuryTransaction.posted_at >= thirty_days_ago,
            StripeTreasuryTransaction.posted_at <= now,
        ).scalar()
        treasury_30 = float(tsum) / 100.0 if tsum else 0.0
    except Exception:
        # Failed SQL poisons the transaction; must rollback before further queries
        db.rollback()
        treasury_30 = 0.0

    treasury_all_time_usd = 0.0
    try:
        tsum_all = db.query(func.coalesce(func.sum(StripeTreasuryTransaction.amount), 0)).filter(
            StripeTreasuryTransaction.status == TreasuryTransactionStatus.POSTED,
            StripeTreasuryTransaction.amount > 0,
        ).scalar()
        treasury_all_time_usd = float(tsum_all or 0) / 100.0
    except Exception:
        db.rollback()
        treasury_all_time_usd = 0.0

    cash_collected_all_time_combined_usd = total_revenue_stripe + treasury_all_time_usd

    manual_cash_all_time_usd = 0.0
    try:
        msum = db.query(func.coalesce(func.sum(ManualPayment.amount_cents), 0)).scalar() or 0
        manual_cash_all_time_usd = float(msum) / 100.0
    except Exception:
        db.rollback()
        manual_cash_all_time_usd = 0.0

    total_processor_revenue_all_time_usd = (
        cash_collected_all_time_combined_usd + manual_cash_all_time_usd
    )

    # First funnel step = event rows matching each funnel's lowest step_order (PostgreSQL DISTINCT ON)
    funnel_first_all = 0
    funnel_first_30d = 0
    try:
        row_all = db.execute(
            text("""
                WITH first_steps AS (
                    SELECT DISTINCT ON (funnel_id) funnel_id, event_name
                    FROM funnel_steps
                    ORDER BY funnel_id, step_order ASC
                )
                SELECT COUNT(e.id)::bigint AS cnt
                FROM events e
                INNER JOIN first_steps fs ON e.funnel_id = fs.funnel_id AND e.event_name = fs.event_name
            """)
        ).fetchone()
        funnel_first_all = int(row_all[0] or 0) if row_all else 0

        row_30 = db.execute(
            text("""
                WITH first_steps AS (
                    SELECT DISTINCT ON (funnel_id) funnel_id, event_name
                    FROM funnel_steps
                    ORDER BY funnel_id, step_order ASC
                )
                SELECT COUNT(e.id)::bigint AS cnt
                FROM events e
                INNER JOIN first_steps fs ON e.funnel_id = fs.funnel_id AND e.event_name = fs.event_name
                WHERE e.occurred_at >= :thirty
            """),
            {"thirty": thirty_days_ago},
        ).fetchone()
        funnel_first_30d = int(row_30[0] or 0) if row_30 else 0
    except Exception:
        db.rollback()
        funnel_first_all = 0
        funnel_first_30d = 0

    unique_visitors_all = db.query(func.count(func.distinct(Event.visitor_id))).filter(
        Event.visitor_id.isnot(None)
    ).scalar() or 0
    unique_visitors_30d = db.query(func.count(func.distinct(Event.visitor_id))).filter(
        Event.visitor_id.isnot(None),
        Event.occurred_at >= thirty_days_ago,
    ).scalar() or 0

    orgs_stripe = db.query(func.count(func.distinct(OAuthToken.org_id))).filter(
        OAuthToken.provider == OAuthProvider.STRIPE
    ).scalar() or 0
    orgs_brevo = db.query(func.count(func.distinct(OAuthToken.org_id))).filter(
        OAuthToken.provider == OAuthProvider.BREVO
    ).scalar() or 0

    from app.services.organization_invitations import pending_invitation_filters

    pending_inv = db.query(func.count(OrganizationInvitation.id)).filter(
        *pending_invitation_filters()
    ).scalar() or 0

    sixty_days_ago = now - timedelta(days=30) * 2

    # Succeeded Stripe (all time) at/after each org's platform onboarding
    stripe_post_onboarding_cents = (
        db.query(func.coalesce(func.sum(StripePayment.amount_cents), 0))
        .join(Organization, Organization.id == StripePayment.org_id)
        .filter(
            StripePayment.status == "succeeded",
            StripePayment.created_at >= Organization.created_at,
            StripePayment.created_at <= now,
        )
        .scalar()
        or 0
    )
    stripe_revenue_post_onboarding_usd = float(stripe_post_onboarding_cents) / 100.0

    invitation_emails_sent_last_30d = (
        db.query(func.count(OrganizationInvitation.id))
        .filter(OrganizationInvitation.created_at >= thirty_days_ago)
        .scalar()
        or 0
    )
    invitation_emails_sent_previous_30d = (
        db.query(func.count(OrganizationInvitation.id))
        .filter(
            OrganizationInvitation.created_at >= sixty_days_ago,
            OrganizationInvitation.created_at < thirty_days_ago,
        )
        .scalar()
        or 0
    )

    now_utc = datetime.now(timezone.utc)
    thirty_utc = now_utc - timedelta(days=30)
    sixty_utc = now_utc - timedelta(days=60)

    calls_booked_last_30d = _sales_calls_booked_count(
        db, start=thirty_utc, end=now_utc
    )
    calls_booked_previous_30d = _sales_calls_booked_count(
        db, start=sixty_utc, end=thirty_utc
    )

    lifecycle_active_clients_current = (
        db.query(func.count(Client.id))
        .filter(Client.lifecycle_state == LifecycleState.ACTIVE)
        .scalar()
        or 0
    )
    lifecycle_active_clients_previous_30d_cohort = (
        db.query(func.count(Client.id))
        .filter(
            Client.lifecycle_state == LifecycleState.ACTIVE,
            Client.created_at < thirty_days_ago,
        )
        .scalar()
        or 0
    )

    show_up_rate_last_30d_pct = _global_show_up_rate_pct(db, thirty_utc, now_utc, now_utc)
    close_rate_last_30d_pct = _global_close_rate_pct(db, thirty_utc, now_utc, now_utc)

    # Calendar months since first org onboarding (cap 36 months): monthly show-up, close rate, Stripe post-onboarding
    health_trend_periods: List[HealthTrendPeriod] = []
    MAX_HEALTH_MONTHS = 36
    grid_start = _month_series_global_start(db, now_utc, MAX_HEALTH_MONTHS)
    # Sales calls across the whole grid in one narrow query (was four queries per month).
    grid_calls = (
        db.query(ClientCheckIn.start_time, ClientCheckIn.provider, ClientCheckIn.no_show, ClientCheckIn.client_id, ClientCheckIn.org_id)
        .filter(
            ClientCheckIn.is_sales_call == True,  # noqa: E712
            ClientCheckIn.cancelled == False,  # noqa: E712
            ClientCheckIn.start_time >= grid_start,
        )
        .all()
    )
    paid_client_keys = {
        (cid, oid)
        for cid, oid in db.query(StripePayment.client_id, StripePayment.org_id)
        .filter(StripePayment.status == "succeeded", StripePayment.client_id.isnot(None))
        .distinct()
    }
    month_cursor = grid_start
    while month_cursor <= now_utc:
        month_end_exclusive = min(_add_one_calendar_month_first(month_cursor), now_utc)
        ps_naive = _utc_naive(month_cursor)
        pe_naive_exclusive = _utc_naive(month_end_exclusive)

        period_label = month_cursor.strftime("%b %Y")

        stripe_rev = _global_stripe_rev_month_post_onboarding(db, ps_naive, pe_naive_exclusive)

        in_month = [c for c in grid_calls if month_cursor <= c.start_time < month_end_exclusive]
        calls_ct = len(in_month)
        past = [c for c in in_month if c.provider in ("calcom", "calendly") and c.start_time < now_utc]
        if past:
            sup = round(sum(1 for c in past if not c.no_show) / len(past) * 100.0, 1)
            cr = round(sum(1 for c in past if (c.client_id, c.org_id) in paid_client_keys) / len(past) * 100.0, 1)
        else:
            sup = cr = None

        cum_clients = (
            db.query(func.count(Client.id)).filter(Client.created_at < pe_naive_exclusive).scalar() or 0
        )
        active_cohort = (
            db.query(func.count(Client.id))
            .filter(
                Client.lifecycle_state == LifecycleState.ACTIVE,
                Client.created_at < pe_naive_exclusive,
            )
            .scalar()
            or 0
        )

        health_trend_periods.append(
            HealthTrendPeriod(
                period_label=period_label,
                period_start=month_cursor.isoformat(),
                period_end=month_end_exclusive.isoformat(),
                show_up_rate_pct=sup,
                close_rate_pct=cr,
                stripe_revenue_usd=stripe_rev,
                calls_booked_count=calls_ct,
                cumulative_total_clients=cum_clients,
                active_clients_cohort=active_cohort,
            )
        )

        if month_end_exclusive >= now_utc:
            break
        month_cursor = _add_one_calendar_month_first(month_cursor)

    llm_usage_last_30d = None
    try:
        from app.services.llm_usage import summarize_platform_llm_usage

        raw = summarize_platform_llm_usage(db, days=30)
        llm_usage_last_30d = LlmUsageSummary(
            days=raw["days"],
            calls=raw["calls"],
            prompt_tokens=raw["prompt_tokens"],
            completion_tokens=raw["completion_tokens"],
            total_tokens=raw["total_tokens"],
            estimated_cost_usd=raw["estimated_cost_usd"],
            by_feature=[LlmUsageFeatureBreakdown(**f) for f in raw.get("by_feature", [])],
            by_org=[LlmUsageOrgBreakdown(**o) for o in raw.get("by_org", [])],
        )
    except Exception:
        # Table may not exist until migration 049 is applied.
        pass

    activity_rows, online_orgs, online_users, active_sec_7, active_sec_30 = [], 0, 0, 0, 0
    try:
        from app.services.org_app_activity import health_activity_rows

        activity_rows, online_orgs, online_users, active_sec_7, active_sec_30 = health_activity_rows(db, now)
    except Exception:
        db.rollback()

    return GlobalHealthResponse(
        total_organizations=total_orgs,
        organizations_created_last_30_days=orgs_created_30d,
        total_users=total_users,
        users_created_last_30_days=users_created_30d,
        total_clients=total_clients,
        clients_created_last_30_days=clients_created_30d,
        total_funnels=total_funnels,
        total_events=total_events,
        total_events_last_30_days=total_events_30d,
        total_payments=total_payments,
        total_subscriptions=total_subscriptions,
        active_subscriptions=active_subscriptions,
        total_mrr_usd=total_mrr_usd,
        total_revenue_stripe_succeeded_usd=total_revenue_stripe,
        last_30_days_revenue_stripe_usd=last_30_stripe,
        treasury_posted_last_30_days_usd=treasury_30,
        treasury_posted_all_time_usd=treasury_all_time_usd,
        cash_collected_all_time_combined_usd=cash_collected_all_time_combined_usd,
        manual_cash_all_time_usd=manual_cash_all_time_usd,
        total_processor_revenue_all_time_usd=total_processor_revenue_all_time_usd,
        funnel_first_step_views_all_time=funnel_first_all,
        funnel_first_step_views_last_30_days=funnel_first_30d,
        unique_visitors_all_time=unique_visitors_all,
        unique_visitors_last_30_days=unique_visitors_30d,
        orgs_with_stripe_connected=orgs_stripe,
        orgs_with_brevo_connected=orgs_brevo,
        pending_invitations=pending_inv,
        stripe_revenue_post_onboarding_usd=stripe_revenue_post_onboarding_usd,
        invitation_emails_sent_last_30d=invitation_emails_sent_last_30d,
        invitation_emails_sent_previous_30d=invitation_emails_sent_previous_30d,
        calls_booked_last_30d=calls_booked_last_30d,
        calls_booked_previous_30d=calls_booked_previous_30d,
        lifecycle_active_clients_current=lifecycle_active_clients_current,
        lifecycle_active_clients_previous_30d_cohort=lifecycle_active_clients_previous_30d_cohort,
        show_up_rate_last_30d_pct=show_up_rate_last_30d_pct,
        close_rate_last_30d_pct=close_rate_last_30d_pct,
        health_trend_periods=health_trend_periods,
        llm_usage_last_30d=llm_usage_last_30d,
        org_activity=[OrgActivityRow(**r) for r in activity_rows],
        currently_online_orgs=online_orgs,
        currently_online_users=online_users,
        active_seconds_7d=active_sec_7,
        active_seconds_30d=active_sec_30,
    )


@router.get("/llm-usage/timeseries", response_model=LlmUsageTimeseriesResponse)
def get_llm_usage_timeseries(
    days: int = Query(30, ge=1, le=1095, description="Rolling window in days when scope is unset."),
    scope: Optional[str] = Query(None, description="'mtd' = month-to-date; 'all' = entire history."),
    org_id: Optional[UUID] = Query(None, description="Filter to a single organization; omit for platform total."),
    start: Optional[str] = Query(None, description="Inclusive YYYY-MM-DD (UTC days); with `end`, overrides days/scope."),
    end: Optional[str] = Query(None),
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Daily estimated LLM API cost over time (platform or per org)."""
    if scope is not None and scope not in ("mtd", "all"):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="scope must be mtd or all")
    if org_id is not None:
        org = db.query(Organization).filter(Organization.id == org_id).first()
        if not org:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Organization not found")
    try:
        from app.services.llm_usage import llm_usage_timeseries

        from zoneinfo import ZoneInfo

        from app.services.date_window import parse_ymd, window_from_dates

        end_d = parse_ymd(end, "end")
        window = window_from_dates(parse_ymd(start, "start"), end_d, ZoneInfo("UTC")) if end_d else None
        raw = llm_usage_timeseries(db, org_id=org_id, days=days, scope=scope, window=window)
    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)) from e
    return LlmUsageTimeseriesResponse(
        org_id=raw.get("org_id"),
        organization_name=raw.get("organization_name"),
        scope=raw.get("scope"),
        days=raw.get("days"),
        period_start=raw["period_start"],
        period_end=raw["period_end"],
        calls=int(raw.get("calls") or 0),
        total_tokens=int(raw.get("total_tokens") or 0),
        estimated_cost_usd=float(raw.get("estimated_cost_usd") or 0),
        points=[LlmUsageTimeseriesPoint(**p) for p in (raw.get("points") or [])],
    )


# Global Settings (read-only for now, can be extended)
@router.get("/settings")
def get_global_settings(
    admin_user: User = Depends(require_admin)
):
    """Get global system settings"""
    return {
        "sudo_admin_email": settings.SUDO_ADMIN_EMAIL,
        "frontend_url": settings.FRONTEND_URL,
        "stripe_configured": bool(settings.STRIPE_CLIENT_ID),
        "brevo_configured": bool(settings.BREVO_CLIENT_ID),
    }


def _as_aware_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _org_upcoming_window_end(scope: Optional[str], range_days: int, now_utc: datetime) -> datetime:
    """Match frontend getCalendarTrendsActivityWindow upcoming end."""
    if scope == "all":
        return now_utc + timedelta(days=3650)
    if scope == "mtd":
        y, m = now_utc.year, now_utc.month
        if m == 12:
            return datetime(y + 1, 1, 1, tzinfo=timezone.utc) - timedelta(microseconds=1)
        return datetime(y, m + 1, 1, tzinfo=timezone.utc) - timedelta(microseconds=1)
    return now_utc + timedelta(days=range_days)


# Organization Dashboard View
@router.get("/organizations/{org_id}/dashboard", response_model=OrganizationDashboardSummary)
def get_organization_dashboard(
    org_id: UUID,
    range_days: int = Query(30, alias="range", ge=1, le=3660),
    scope: Optional[str] = Query(
        None,
        description="Use 'mtd' for month-to-date, 'all' for all-time (matches Terminal KPI filter).",
    ),
    start: Optional[str] = Query(None, description="Inclusive org-local YYYY-MM-DD; with `end`, overrides range/scope."),
    end: Optional[str] = Query(None),
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """
    Get dashboard summary for a specific organization.
    Only accessible to admins in the main org.
    Optional range/scope filters Terminal-style KPIs (combined cash, AOV, calendar rates).
    """
    # Verify organization exists
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Organization not found"
        )

    total_users = db.query(func.count(User.id)).filter(User.org_id == org_id).scalar() or 0

    # Client stats: group by normalized email (same as frontend merge); count one per group; status = priority state in group
    import re
    all_org_clients = db.query(Client).filter(Client.org_id == org_id).all()
    # Group by normalized email (empty email -> each client its own group by id)
    email_to_clients: dict = {}
    for c in all_org_clients:
        if c.email:
            normalized = re.sub(r"\s+", "", (c.email or "").lower().strip())
            key = normalized or str(c.id)
        else:
            key = str(c.id)
        if key not in email_to_clients:
            email_to_clients[key] = []
        email_to_clients[key].append(c)
    # Priority for merged state (match frontend kanban merge priority)
    state_priority = {
        LifecycleState.ACTIVE: 7,
        LifecycleState.OFFBOARDING: 6,
        LifecycleState.BOOKED: 5,
        LifecycleState.NO_SHOW: 4,
        LifecycleState.ENGAGED: 3,
        LifecycleState.COLD_LEAD: 2,
        LifecycleState.DEAD: 1,
    }
    total_clients = len(email_to_clients)
    clients_by_status = {s.value: 0 for s in LifecycleState}
    for group in email_to_clients.values():
        merged_state = max(
            (c.lifecycle_state for c in group if c.lifecycle_state is not None),
            key=lambda s: state_priority.get(s, 0),
            default=LifecycleState.COLD_LEAD,
        )
        st = merged_state.value
        if st in clients_by_status:
            clients_by_status[st] += 1
        else:
            clients_by_status[st] = 1
    
    # Funnel stats
    total_funnels = db.query(func.count(Funnel.id)).filter(
        Funnel.org_id == org_id
    ).scalar() or 0
    
    # Active funnels (have events in last 7 days)
    seven_days_ago = datetime.utcnow() - timedelta(days=7)
    active_funnels = db.query(func.count(func.distinct(Event.funnel_id))).filter(
        Event.org_id == org_id,
        Event.funnel_id.isnot(None),
        Event.received_at >= seven_days_ago
    ).scalar() or 0
    
    total_events = db.query(func.count(Event.id)).filter(
        Event.org_id == org_id
    ).scalar() or 0
    
    total_visitors = db.query(func.count(func.distinct(Event.visitor_id))).filter(
        Event.org_id == org_id,
        Event.visitor_id.isnot(None)
    ).scalar() or 0
    
    # Stripe stats (align with Stripe dashboard: active + trialing for MRR/subs; revenue from Treasury or Payment)
    thirty_days_ago = datetime.utcnow() - timedelta(days=30)
    total_mrr_result = db.query(func.sum(StripeSubscription.mrr)).filter(
        StripeSubscription.org_id == org_id,
        StripeSubscription.status.in_(["active", "trialing"])
    ).scalar()
    total_mrr = float(total_mrr_result) if total_mrr_result else 0.0
    total_arr = total_mrr * 12
    active_subscriptions = db.query(func.count(StripeSubscription.id)).filter(
        StripeSubscription.org_id == org_id,
        StripeSubscription.status.in_(["active", "trialing"])
    ).scalar() or 0
    total_payments = db.query(func.count(StripePayment.id)).filter(
        StripePayment.org_id == org_id
    ).scalar() or 0
    # Last 30 days revenue: use Treasury if org uses it, else StripePayment (match Stripe dashboard)
    treasury_count = db.query(StripeTreasuryTransaction.id).filter(
        StripeTreasuryTransaction.org_id == org_id
    ).limit(1).first()
    if treasury_count:
        last_30_days_revenue = db.query(func.sum(StripeTreasuryTransaction.amount)).filter(
            StripeTreasuryTransaction.org_id == org_id,
            StripeTreasuryTransaction.status == TreasuryTransactionStatus.POSTED,
            StripeTreasuryTransaction.amount > 0,
            StripeTreasuryTransaction.posted_at >= thirty_days_ago,
            StripeTreasuryTransaction.posted_at <= datetime.utcnow()
        ).scalar() or 0
        last_30_days_revenue = float(last_30_days_revenue) / 100.0  # cents to dollars
    else:
        rev_result = db.query(func.sum(StripePayment.amount_cents)).filter(
            StripePayment.org_id == org_id,
            StripePayment.status == "succeeded",
            StripePayment.created_at >= thirty_days_ago
        ).scalar() or 0
        last_30_days_revenue = float(rev_result) / 100.0  # cents to dollars
    
    # Brevo connection status
    brevo_token = db.query(OAuthToken).filter(
        OAuthToken.org_id == org_id,
        OAuthToken.provider == OAuthProvider.BREVO
    ).first()
    brevo_connected = brevo_token is not None
    
    # Get all funnels for the organization
    all_funnels = db.query(Funnel).filter(
        Funnel.org_id == org_id
    ).order_by(desc(Funnel.created_at)).all()
    all_funnels_data = [
        {
            "id": str(f.id),
            "name": f.name,
            "domain": f.domain,
            "slug": f.slug,
            "created_at": f.created_at.isoformat() if f.created_at else None
        }
        for f in all_funnels
    ]

    # Funnel conversion metrics (last 30 days, same logic as funnel analytics)
    funnel_conversion_metrics: List[FunnelConversionMetric] = []
    range_days = 30
    end_date = datetime.utcnow()
    start_date = end_date - timedelta(days=range_days)
    for funnel in all_funnels:
        steps = db.query(FunnelStep).filter(
            FunnelStep.funnel_id == funnel.id,
            FunnelStep.org_id == org_id
        ).order_by(asc(FunnelStep.step_order)).all()
        if not steps:
            funnel_conversion_metrics.append(FunnelConversionMetric(
                funnel_id=funnel.id,
                funnel_name=funnel.name or "Unnamed",
                total_visitors=0,
                total_conversions=0,
                overall_conversion_rate=0.0,
                step_counts=[]
            ))
            continue
        step_counts_list: List[FunnelStepConversion] = []
        previous_count: Optional[int] = None
        for step in steps:
            count = db.query(func.count(Event.id)).filter(
                Event.funnel_id == funnel.id,
                Event.org_id == org_id,
                Event.event_name == step.event_name,
                Event.occurred_at >= start_date,
                Event.occurred_at <= end_date
            ).scalar() or 0
            conversion_rate = None
            if previous_count is not None and previous_count > 0:
                conversion_rate = (count / previous_count) * 100.0
            step_counts_list.append(FunnelStepConversion(
                step_order=step.step_order,
                label=step.label,
                event_name=step.event_name,
                count=count,
                conversion_rate=conversion_rate
            ))
            previous_count = count
        first_step = steps[0]
        total_visitors = db.query(func.count(func.distinct(Event.visitor_id))).filter(
            Event.funnel_id == funnel.id,
            Event.org_id == org_id,
            Event.event_name == first_step.event_name,
            Event.occurred_at >= start_date,
            Event.occurred_at <= end_date,
            Event.visitor_id.isnot(None)
        ).scalar() or 0
        last_step = steps[-1]
        total_conversions = db.query(func.count(func.distinct(Event.visitor_id))).filter(
            Event.funnel_id == funnel.id,
            Event.org_id == org_id,
            Event.event_name == last_step.event_name,
            Event.occurred_at >= start_date,
            Event.occurred_at <= end_date,
            Event.visitor_id.isnot(None)
        ).scalar() or 0
        overall_conversion_rate = (total_conversions / total_visitors * 100.0) if total_visitors > 0 else 0.0
        funnel_conversion_metrics.append(FunnelConversionMetric(
            funnel_id=funnel.id,
            funnel_name=funnel.name or "Unnamed",
            total_visitors=total_visitors,
            total_conversions=total_conversions,
            overall_conversion_rate=overall_conversion_rate,
            step_counts=step_counts_list
        ))

    # Owner modal: cash + monthly coaching metrics since org onboarding (calendar months)
    uses_treasury = treasury_count is not None
    org_created_naive = org.created_at.replace(tzinfo=None) if org.created_at else datetime.utcnow()
    now_naive = datetime.utcnow()
    now_utc_dash = datetime.now(timezone.utc)
    # Resolved once and shared by every close-rate window below (was once per window).
    from app.services.kpi_integration_sync import org_conversion_dates

    _conv_dates = org_conversion_dates(db, org_id)
    cash_collected_since_onboarding_usd = _org_cash_total_since_onboarding(
        db, org_id, org_created_naive, uses_treasury, now_naive
    )
    cash_collected_all_time_usd = _org_cash_all_time(db, org_id, uses_treasury, now_naive)
    manual_cash_all_time_usd = _org_manual_cash_all_time(db, org_id)
    total_processor_revenue_all_time_usd = cash_collected_all_time_usd + manual_cash_all_time_usd

    monthly_health_since_onboarding: List[HealthTrendPeriod] = []
    if org.created_at:
        oc_anchor = (
            org.created_at.replace(tzinfo=timezone.utc)
            if org.created_at.tzinfo is None
            else org.created_at.astimezone(timezone.utc)
        )
    else:
        oc_anchor = now_utc_dash
    month_cursor = _utc_month_start(oc_anchor)
    cap_month = _first_of_month_n_months_ago(now_utc_dash, 35)
    if month_cursor < cap_month:
        month_cursor = cap_month

    while month_cursor <= now_utc_dash:
        month_end_exclusive = min(_add_one_calendar_month_first(month_cursor), now_utc_dash)
        ps_naive = _utc_naive(month_cursor)
        pe_naive_exclusive = _utc_naive(month_end_exclusive)

        cash_m = _org_cash_usd_window(
            db,
            org_id,
            org_created_naive,
            ps_naive,
            pe_naive_exclusive,
            uses_treasury,
            now_naive,
        )

        calls_ct = _sales_calls_booked_count(
            db, start=month_cursor, end=month_end_exclusive, org_id=org_id
        )

        cum_clients = (
            db.query(func.count(Client.id))
            .filter(Client.org_id == org_id, Client.created_at < pe_naive_exclusive)
            .scalar()
            or 0
        )
        active_cohort = (
            db.query(func.count(Client.id))
            .filter(
                Client.org_id == org_id,
                Client.lifecycle_state == LifecycleState.ACTIVE,
                Client.created_at < pe_naive_exclusive,
            )
            .scalar()
            or 0
        )

        _rates = _org_sales_call_rates(db, org_id, month_cursor, month_end_exclusive, now_utc_dash, _conv_dates)
        sup = _rates["show_up_rate_pct"]
        cr = _rates["close_rate_pct"]

        monthly_health_since_onboarding.append(
            HealthTrendPeriod(
                period_label=month_cursor.strftime("%b %Y"),
                period_start=month_cursor.isoformat(),
                period_end=month_end_exclusive.isoformat(),
                show_up_rate_pct=sup,
                close_rate_pct=cr,
                stripe_revenue_usd=cash_m,
                calls_booked_count=calls_ct,
                cumulative_total_clients=cum_clients,
                active_clients_cohort=active_cohort,
            )
        )

        if month_end_exclusive >= now_utc_dash:
            break
        month_cursor = _add_one_calendar_month_first(month_cursor)

    llm_usage_last_30d = None
    try:
        from app.services.llm_usage import summarize_org_llm_usage

        raw = summarize_org_llm_usage(db, org_id, days=30)
        llm_usage_last_30d = LlmUsageSummary(
            days=raw["days"],
            calls=raw["calls"],
            prompt_tokens=raw["prompt_tokens"],
            completion_tokens=raw["completion_tokens"],
            total_tokens=raw["total_tokens"],
            estimated_cost_usd=raw["estimated_cost_usd"],
            by_feature=[LlmUsageFeatureBreakdown(**f) for f in raw.get("by_feature", [])],
            by_org=[],
        )
    except Exception:
        pass

    # ----- Terminal-style KPIs for requested time scope (Finances combined) -----
    from app.services.finances_cash import finances_period_bounds
    from app.api.finances import (
        _stripe_succeeded_cents_since,
        _whop_paid_cents_since,
        _manual_cents_since,
        _stripe_order_count_since,
        _whop_order_count_since,
        _manual_order_count_since,
        _whop_connected,
        payment_rows_memo,
        _first_time_order_value_since,
    )
    from app.api.stripe import check_stripe_connected

    scope_norm = (scope or "").strip().lower() or None
    if scope_norm not in (None, "mtd", "all"):
        scope_norm = None
    from app.services.date_window import explicit_window

    explicit = explicit_window(db, org_id, start, end)
    if explicit is not None:
        period_start, period_end = explicit
    else:
        period_start, period_end = finances_period_bounds(scope_norm, range_days, now_naive)
    st_ok = check_stripe_connected(db, org_id)
    wh_ok = _whop_connected(db, org_id)
    with payment_rows_memo(db):
        s_cents = _stripe_succeeded_cents_since(db, org_id, period_start, period_end) if st_ok else 0
        w_cents = _whop_paid_cents_since(db, org_id, period_start, period_end) if wh_ok else 0
        m_cents = _manual_cents_since(db, org_id, period_start, period_end)
        kpi_order_count = (
            (_stripe_order_count_since(db, org_id, period_start, period_end) if st_ok else 0)
            + (_whop_order_count_since(db, org_id, period_start, period_end) if wh_ok else 0)
            + _manual_order_count_since(db, org_id, period_start, period_end)
        )
    kpi_cash_usd = (s_cents + w_cents + m_cents) / 100.0
    kpi_ft_cents, kpi_ft_order_count = _first_time_order_value_since(db, org_id, period_start, period_end)
    kpi_aov_usd = (kpi_ft_cents / 100.0 / kpi_ft_order_count) if kpi_ft_order_count > 0 else None
    kpi_avg_ltv_usd = (
        (cash_collected_since_onboarding_usd / total_clients) if total_clients > 0 else None
    )

    past_start_utc = _as_aware_utc(period_start)
    past_end_utc = _as_aware_utc(period_end)
    upcoming_end_utc = (
        max(past_end_utc, now_utc_dash)
        if explicit is not None
        else _org_upcoming_window_end(scope_norm, range_days, now_utc_dash)
    )
    if explicit is not None:
        past_end_utc = min(past_end_utc, now_utc_dash)
    kpi_upcoming_count = (
        db.query(func.count(ClientCheckIn.id))
        .filter(
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.cancelled == False,  # noqa: E712
            ClientCheckIn.start_time >= now_utc_dash,
            ClientCheckIn.start_time <= upcoming_end_utc,
        )
        .scalar()
        or 0
    )
    _kpi_rates = _org_sales_call_rates(db, org_id, past_start_utc, past_end_utc, now_utc_dash, _conv_dates)
    kpi_show_up_rate_pct = _kpi_rates["show_up_rate_pct"]
    kpi_close_rate_pct = _kpi_rates["close_rate_pct"]

    # ----- Growth / coaching (30d), mirrors Owner Health product cards -----
    thirty_utc = now_utc_dash - timedelta(days=30)
    sixty_utc = now_utc_dash - timedelta(days=60)
    _rates_30d = _org_sales_call_rates(db, org_id, thirty_utc, now_utc_dash, now_utc_dash, _conv_dates)
    show_up_rate_last_30d_pct = _rates_30d["show_up_rate_pct"]
    close_rate_last_30d_pct = _rates_30d["close_rate_pct"]
    calls_booked_last_30d = _sales_calls_booked_count(
        db, start=thirty_utc, end=now_utc_dash, org_id=org_id
    )
    calls_booked_previous_30d = _sales_calls_booked_count(
        db, start=sixty_utc, end=thirty_utc, org_id=org_id
    )
    lifecycle_active_clients_current = clients_by_status.get(LifecycleState.ACTIVE.value, 0)
    thirty_naive = now_naive - timedelta(days=30)
    lifecycle_active_clients_previous_30d_cohort = (
        db.query(func.count(Client.id))
        .filter(
            Client.org_id == org_id,
            Client.lifecycle_state == LifecycleState.ACTIVE,
            Client.created_at < thirty_naive,
        )
        .scalar()
        or 0
    )

    return OrganizationDashboardSummary(
        organization_id=org_id,
        organization_name=org.name,
        program_start_date=org.program_start_date.isoformat() if getattr(org, "program_start_date", None) else None,
        program_end_date=org.program_end_date.isoformat() if getattr(org, "program_end_date", None) else None,
        total_users=total_users,
        max_user_seats=getattr(org, "max_user_seats", None),
        total_clients=total_clients,
        clients_by_status=clients_by_status,
        total_funnels=total_funnels,
        active_funnels=active_funnels,
        total_events=total_events,
        total_visitors=total_visitors,
        total_mrr=total_mrr,
        total_arr=total_arr,
        active_subscriptions=active_subscriptions,
        total_payments=total_payments,
        last_30_days_revenue=last_30_days_revenue,
        brevo_connected=brevo_connected,
        funnel_conversion_metrics=funnel_conversion_metrics,
        recent_funnels=all_funnels_data,
        organization_onboarded_at=org.created_at.isoformat() if org.created_at else None,
        cash_collected_since_onboarding_usd=cash_collected_since_onboarding_usd,
        cash_collected_all_time_usd=cash_collected_all_time_usd,
        manual_cash_all_time_usd=manual_cash_all_time_usd,
        total_processor_revenue_all_time_usd=total_processor_revenue_all_time_usd,
        monthly_health_since_onboarding=monthly_health_since_onboarding,
        kpi_scope=scope_norm,
        kpi_range_days=None if scope_norm in ("mtd", "all") else range_days,
        kpi_cash_usd=kpi_cash_usd,
        kpi_mrr_usd=total_mrr,
        kpi_avg_ltv_usd=kpi_avg_ltv_usd,
        kpi_upcoming_count=int(kpi_upcoming_count),
        kpi_aov_usd=kpi_aov_usd,
        kpi_order_count=int(kpi_order_count),
        kpi_close_rate_pct=kpi_close_rate_pct,
        kpi_show_up_rate_pct=kpi_show_up_rate_pct,
        show_up_rate_last_30d_pct=show_up_rate_last_30d_pct,
        close_rate_last_30d_pct=close_rate_last_30d_pct,
        calls_booked_last_30d=int(calls_booked_last_30d),
        calls_booked_previous_30d=int(calls_booked_previous_30d),
        lifecycle_active_clients_current=int(lifecycle_active_clients_current),
        lifecycle_active_clients_previous_30d_cohort=int(
            lifecycle_active_clients_previous_30d_cohort
        ),
        llm_usage_last_30d=llm_usage_last_30d,
    )


# Admin endpoints for managing funnels in any organization
@router.get("/organizations/{org_id}/funnels", response_model=List[FunnelSchema])
def list_organization_funnels(
    org_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """List all funnels for a specific organization"""
    # Verify organization exists
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Organization not found"
        )
    
    funnels = db.query(Funnel).filter(
        Funnel.org_id == org_id
    ).order_by(desc(Funnel.created_at)).all()
    
    return [FunnelSchema.model_validate(f, from_attributes=True) for f in funnels]


@router.post("/organizations/{org_id}/funnels", response_model=FunnelSchema, status_code=status.HTTP_201_CREATED)
def create_organization_funnel(
    org_id: UUID,
    funnel_data: OrganizationFunnelCreate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """Create a funnel for a specific organization"""
    # Verify organization exists
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Organization not found"
        )
    
    # Verify client_id belongs to org if provided
    if funnel_data.client_id:
        client = db.query(Client).filter(
            Client.id == funnel_data.client_id,
            Client.org_id == org_id
        ).first()
        if not client:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Client not found in this organization"
            )
    
    # Create funnel with org_id
    funnel = Funnel(
        org_id=org_id,
        name=funnel_data.name,
        client_id=funnel_data.client_id,
        slug=funnel_data.slug,
        domain=funnel_data.domain,
        env=funnel_data.env
    )
    db.add(funnel)
    db.commit()
    db.refresh(funnel)
    
    return funnel


@router.get("/organizations/{org_id}/funnels/{funnel_id}", response_model=FunnelSchema)
def get_organization_funnel(
    org_id: UUID,
    funnel_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """Get a specific funnel for an organization"""
    funnel = db.query(Funnel).filter(
        Funnel.id == funnel_id,
        Funnel.org_id == org_id
    ).first()
    
    if not funnel:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Funnel not found"
        )
    
    return funnel


@router.patch("/organizations/{org_id}/funnels/{funnel_id}", response_model=FunnelSchema)
def update_organization_funnel(
    org_id: UUID,
    funnel_id: UUID,
    funnel_data: OrganizationFunnelUpdate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """Update a funnel for an organization"""
    funnel = db.query(Funnel).filter(
        Funnel.id == funnel_id,
        Funnel.org_id == org_id
    ).first()
    
    if not funnel:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Funnel not found"
        )
    
    # Verify client_id belongs to org if provided
    if funnel_data.client_id is not None:
        client = db.query(Client).filter(
            Client.id == funnel_data.client_id,
            Client.org_id == org_id
        ).first()
        if not client:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Client not found in this organization"
            )
    
    if funnel_data.name is not None:
        funnel.name = funnel_data.name
    if funnel_data.client_id is not None:
        funnel.client_id = funnel_data.client_id
    if funnel_data.slug is not None:
        funnel.slug = funnel_data.slug
    if funnel_data.domain is not None:
        funnel.domain = funnel_data.domain
    if funnel_data.env is not None:
        funnel.env = funnel_data.env
    
    db.commit()
    db.refresh(funnel)
    return funnel


@router.delete("/organizations/{org_id}/funnels/{funnel_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_organization_funnel(
    org_id: UUID,
    funnel_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """Delete a funnel for an organization"""
    funnel = db.query(Funnel).filter(
        Funnel.id == funnel_id,
        Funnel.org_id == org_id
    ).first()
    
    if not funnel:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Funnel not found"
        )
    
    db.delete(funnel)
    db.commit()
    return None


def _require_lockable_tab(db: Session, tab_name: str) -> None:
    """Only lockable tabs and existing SOP categories may be written; base tabs are always on."""
    from app.api.users import AVAILABLE_TABS
    from app.services.sop_categories import SOP_LOCK_PREFIX, ensure_sop_categories_table, valid_category_slugs

    if tab_name in AVAILABLE_TABS:
        return
    if tab_name.startswith(SOP_LOCK_PREFIX):
        ensure_sop_categories_table(db)
        if tab_name[len(SOP_LOCK_PREFIX):] in valid_category_slugs(db):
            return
    raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail=f"'{tab_name}' cannot be locked per organization",
    )


# Admin: Organization Tab Permissions Management
@router.get("/organizations/{org_id}/tabs", response_model=List[OrgTabPermissionSchema])
def list_organization_tab_permissions(
    org_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """List all tab permissions for an organization"""
    from app.api.users import AVAILABLE_TABS, LEGACY_TAB_ALIASES
    from app.services.sop_categories import SOP_LOCK_PREFIX, ensure_sop_categories_table, list_categories

    # Verify organization exists
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Organization not found"
        )

    # Get existing permissions
    existing_permissions = db.query(OrganizationTabPermission).filter(
        OrganizationTabPermission.org_id == org_id
    ).all()

    # Create a map of existing permissions
    permission_map = {p.tab_name: p for p in existing_permissions}

    # Return all current product tabs with their permissions (create defaults if missing)
    result = []
    ensure_sop_categories_table(db)
    sop_keys = [f"{SOP_LOCK_PREFIX}{c['slug']}" for c in list_categories(db)]
    for tab in [*AVAILABLE_TABS, *sop_keys]:
        row = permission_map.get(tab)
        if row is None:
            legacy = LEGACY_TAB_ALIASES.get(tab)
            if legacy:
                row = permission_map.get(legacy)
        if row is not None:
            # Prefer current tab_name in the response even when reading a legacy row
            data = OrgTabPermissionSchema.model_validate(row, from_attributes=True)
            result.append(
                OrgTabPermissionSchema(
                    id=data.id,
                    org_id=data.org_id,
                    tab_name=tab,
                    enabled=data.enabled,
                    created_at=data.created_at,
                    updated_at=data.updated_at,
                )
            )
        else:
            # Return default (enabled) for tabs without explicit permissions
            result.append(OrgTabPermissionSchema(
                id=uuid.uuid4(),  # Placeholder
                org_id=org_id,
                tab_name=tab,
                enabled=True,  # Default enabled
                created_at=datetime.utcnow(),
                updated_at=datetime.utcnow()
            ))

    return result


@router.post("/organizations/{org_id}/tabs", response_model=OrgTabPermissionSchema, status_code=status.HTTP_201_CREATED)
def create_organization_tab_permission(
    org_id: UUID,
    permission_data: OrganizationTabPermissionCreate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """Create or update tab permission for an organization"""
    from app.schemas.permission import (
        OrganizationTabPermission as OrgTabPermissionSchema,
        OrganizationTabPermissionCreate
    )
    
    _require_lockable_tab(db, permission_data.tab_name)

    # Verify organization exists
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Organization not found"
        )
    
    # Check if permission already exists
    existing = db.query(OrganizationTabPermission).filter(
        OrganizationTabPermission.org_id == org_id,
        OrganizationTabPermission.tab_name == permission_data.tab_name
    ).first()
    
    if existing:
        existing.enabled = permission_data.enabled
        db.commit()
        db.refresh(existing)
        return OrgTabPermissionSchema.model_validate(existing, from_attributes=True)
    
    # Create new permission
    permission = OrganizationTabPermission(
        org_id=org_id,
        tab_name=permission_data.tab_name,
        enabled=permission_data.enabled
    )
    db.add(permission)
    db.commit()
    db.refresh(permission)
    return OrgTabPermissionSchema.model_validate(permission, from_attributes=True)


@router.patch("/organizations/{org_id}/tabs/{tab_name}", response_model=OrgTabPermissionSchema)
def update_organization_tab_permission(
    org_id: UUID,
    tab_name: str,
    permission_update: OrganizationTabPermissionUpdate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin)
):
    """Update tab permission for an organization (creates if doesn't exist)"""
    from app.schemas.permission import (
        OrganizationTabPermission as OrgTabPermissionSchema,
        OrganizationTabPermissionUpdate
    )
    
    _require_lockable_tab(db, tab_name)

    # Verify organization exists
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Organization not found"
        )
    
    permission = db.query(OrganizationTabPermission).filter(
        OrganizationTabPermission.org_id == org_id,
        OrganizationTabPermission.tab_name == tab_name
    ).first()
    
    # If permission doesn't exist, create it
    if not permission:
        permission = OrganizationTabPermission(
            org_id=org_id,
            tab_name=tab_name,
            enabled=permission_update.enabled if permission_update.enabled is not None else True
        )
        db.add(permission)
    else:
        # Update existing permission
        if permission_update.enabled is not None:
            permission.enabled = permission_update.enabled
    
    db.commit()
    db.refresh(permission)
    return OrgTabPermissionSchema.model_validate(permission, from_attributes=True)


# ----- Admin: org portal to-dos (cross-org) ------------------------------------

def _require_org(db: Session, org_id: UUID) -> Organization:
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Organization not found")
    return org


@router.get("/organizations/{org_id}/portal-todos", response_model=List[PortalTodoResponse])
def admin_list_portal_todos(
    org_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """List portal to-dos for any organization (system owner)."""
    _require_org(db, org_id)
    return (
        db.query(PortalTodo)
        .filter(PortalTodo.org_id == org_id)
        .order_by(PortalTodo.completed.asc(), PortalTodo.created_at.desc())
        .all()
    )


@router.post(
    "/organizations/{org_id}/portal-todos",
    response_model=PortalTodoResponse,
    status_code=status.HTTP_201_CREATED,
)
def admin_create_portal_todo(
    org_id: UUID,
    body: PortalTodoCreate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Create a portal to-do for any organization (system owner)."""
    _require_org(db, org_id)
    title = (body.title or "").strip()
    if not title:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Title is required")
    now = datetime.utcnow()
    todo = PortalTodo(
        org_id=org_id,
        title=title,
        description=(body.description or None),
        completed=False,
        due_date=body.due_date,
        created_by=admin_user.id,
        created_at=now,
        updated_at=now,
    )
    db.add(todo)
    db.commit()
    db.refresh(todo)
    return todo


@router.patch(
    "/organizations/{org_id}/portal-todos/{todo_id}",
    response_model=PortalTodoResponse,
)
def admin_update_portal_todo(
    org_id: UUID,
    todo_id: UUID,
    body: PortalTodoUpdate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Update a portal to-do for any organization (system owner)."""
    _require_org(db, org_id)
    todo = (
        db.query(PortalTodo)
        .filter(PortalTodo.id == todo_id, PortalTodo.org_id == org_id)
        .first()
    )
    if not todo:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="To-do not found")
    if body.title is not None:
        title = body.title.strip()
        if not title:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Title is required")
        todo.title = title
    if body.description is not None:
        todo.description = body.description or None
    if body.completed is not None:
        todo.completed = body.completed
    if body.due_date is not None:
        todo.due_date = body.due_date
    todo.updated_at = datetime.utcnow()
    db.commit()
    db.refresh(todo)
    return todo


@router.delete(
    "/organizations/{org_id}/portal-todos/{todo_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
def admin_delete_portal_todo(
    org_id: UUID,
    todo_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Delete a portal to-do for any organization (system owner)."""
    _require_org(db, org_id)
    todo = (
        db.query(PortalTodo)
        .filter(PortalTodo.id == todo_id, PortalTodo.org_id == org_id)
        .first()
    )
    if not todo:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="To-do not found")
    db.delete(todo)
    db.commit()
    return None


# ----- Admin: org portal shared pads (multi-tab live notepad) -----------------


@router.get(
    "/organizations/{org_id}/portal-shared-pads",
    response_model=List[PortalSharedPadSummary],
)
def admin_list_portal_shared_pads(
    org_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """List shared-space tabs for any organization (system owner)."""
    _require_org(db, org_id)
    pads_svc.ensure_default_pad(db, org_id)
    return [pads_svc.pad_summary(p) for p in pads_svc.list_pads(db, org_id)]


@router.post(
    "/organizations/{org_id}/portal-shared-pads",
    response_model=PortalSharedPadResponse,
    status_code=status.HTTP_201_CREATED,
)
def admin_create_portal_shared_pad(
    org_id: UUID,
    body: PortalSharedPadCreate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Create a shared-space tab for any organization (system owner)."""
    _require_org(db, org_id)
    pad = pads_svc.create_pad(db, org_id, title=body.title, user=admin_user)
    return pads_svc.pad_response(pad)


@router.get(
    "/organizations/{org_id}/portal-shared-pads/{pad_id}",
    response_model=PortalSharedPadResponse,
)
def admin_get_portal_shared_pad_by_id(
    org_id: UUID,
    pad_id: UUID,
    since_revision: Optional[int] = Query(None),
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Get one shared-space tab for any organization (system owner)."""
    _require_org(db, org_id)
    pad = pads_svc.get_pad(db, org_id, pad_id)
    if since_revision is not None and int(since_revision) == int(pad.revision or 0):
        return pads_svc.pad_response(pad, unchanged=True)
    return pads_svc.pad_response(pad)


@router.put(
    "/organizations/{org_id}/portal-shared-pads/{pad_id}",
    response_model=PortalSharedPadResponse,
)
def admin_put_portal_shared_pad_by_id(
    org_id: UUID,
    pad_id: UUID,
    body: PortalSharedPadUpdate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Update shared-space tab content for any organization (system owner)."""
    _require_org(db, org_id)
    pad = pads_svc.get_pad(db, org_id, pad_id)
    content = body.content if body.content is not None else ""
    pad = pads_svc.write_pad_content(db, pad, content, admin_user)
    return pads_svc.pad_response(pad)


@router.patch(
    "/organizations/{org_id}/portal-shared-pads/{pad_id}",
    response_model=PortalSharedPadResponse,
)
def admin_rename_portal_shared_pad(
    org_id: UUID,
    pad_id: UUID,
    body: PortalSharedPadRename,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Rename a shared-space tab for any organization (system owner)."""
    _require_org(db, org_id)
    pad = pads_svc.get_pad(db, org_id, pad_id)
    pad = pads_svc.rename_pad(db, pad, body.title, admin_user)
    return pads_svc.pad_response(pad)


@router.delete(
    "/organizations/{org_id}/portal-shared-pads/{pad_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
def admin_delete_portal_shared_pad(
    org_id: UUID,
    pad_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Delete a shared-space tab for any organization (system owner)."""
    _require_org(db, org_id)
    pad = pads_svc.get_pad(db, org_id, pad_id)
    pads_svc.delete_pad(db, org_id, pad)
    return None


# Legacy single-pad admin routes (first tab)
@router.get(
    "/organizations/{org_id}/portal-shared-pad",
    response_model=PortalSharedPadResponse,
)
def admin_get_portal_shared_pad(
    org_id: UUID,
    since_revision: Optional[int] = Query(None),
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Legacy: get the first shared pad for an organization."""
    _require_org(db, org_id)
    pad = pads_svc.ensure_default_pad(db, org_id)
    if since_revision is not None and int(since_revision) == int(pad.revision or 0):
        return pads_svc.pad_response(pad, unchanged=True)
    return pads_svc.pad_response(pad)


@router.put(
    "/organizations/{org_id}/portal-shared-pad",
    response_model=PortalSharedPadResponse,
)
def admin_put_portal_shared_pad(
    org_id: UUID,
    body: PortalSharedPadUpdate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Legacy: update the first shared pad for an organization."""
    _require_org(db, org_id)
    pad = pads_svc.ensure_default_pad(db, org_id)
    content = body.content if body.content is not None else ""
    pad = pads_svc.write_pad_content(db, pad, content, admin_user)
    return pads_svc.pad_response(pad)


@router.get("/portal-shared-pad-default", response_model=PortalSharedPadDefaultResponse)
def admin_get_portal_shared_pad_default(
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Template copied into a new consulting org's first shared space."""
    row = pads_svc.get_or_create_pad_default(db)
    return PortalSharedPadDefaultResponse(
        title=row.title or "",
        content=row.content or "",
        updated_by_name=row.updated_by_name,
        updated_at=row.updated_at,
    )


@router.put("/portal-shared-pad-default", response_model=PortalSharedPadDefaultResponse)
def admin_put_portal_shared_pad_default(
    body: PortalSharedPadDefaultUpdate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Update the new-portal shared-space template. Existing org pads are not changed."""
    row = pads_svc.update_pad_default(
        db,
        title=body.title,
        content=body.content,
        user=admin_user,
    )
    return PortalSharedPadDefaultResponse(
        title=row.title or "",
        content=row.content or "",
        updated_by_name=row.updated_by_name,
        updated_at=row.updated_at,
    )


@router.get("/organizations/{org_id}/content-angle-map", response_model=ContentAngleMapOut)
def admin_get_content_angle_map(
    org_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Content Angle Map for any organization (system owner)."""
    from app.services import content_angle_map as cam

    _require_org(db, org_id)
    payload = cam.load_map_out(db, org_id)
    if (payload.can_generate_icp and not payload.icp_angles) or (
        payload.can_generate_brand and not payload.personal_brand_angles
    ):
        cam.maybe_queue_initial_generation(org_id)
    return payload


@router.patch("/organizations/{org_id}/content-angle-map/angles", response_model=ContentAngleMapOut)
def admin_patch_content_angle_map_angle(
    org_id: UUID,
    body: ContentAnglePatchBody,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    from app.services import content_angle_map as cam

    _require_org(db, org_id)
    try:
        return cam.patch_angle(db, org_id, body.card, body.id, body.text)
    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)) from e


@router.delete("/organizations/{org_id}/content-angle-map/angles", response_model=ContentAngleMapOut)
def admin_delete_content_angle_map_angle(
    org_id: UUID,
    body: ContentAngleDeleteBody,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    from app.services import content_angle_map as cam

    _require_org(db, org_id)
    return cam.delete_angle(db, org_id, body.card, body.id)


@router.put("/organizations/{org_id}/content-angle-map/pills", response_model=ContentAngleMapOut)
def admin_put_content_angle_map_pills(
    org_id: UUID,
    body: ContentAnglePillsPutBody,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    from app.services import content_angle_map as cam

    _require_org(db, org_id)
    try:
        return cam.replace_pills(db, org_id, body.stage, body.pills)
    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)) from e


@router.post("/organizations/{org_id}/content-angle-map/regenerate", response_model=ContentAngleMapOut)
def admin_regenerate_content_angle_map(
    org_id: UUID,
    body: ContentAngleRegenerateBody,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    from app.services import content_angle_map as cam
    from app.services.llm_client import llm_available

    _require_org(db, org_id)
    check_sliding_window(
        f"cam_regen_admin_{org_id}_{admin_user.id}",
        max_requests=6,
        window_seconds=3600,
        endpoint_name="content_angle_map_regenerate",
    )
    if not llm_available():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="AI generation is not configured",
        )
    try:
        return cam.generate_card(db, org_id, body.card, full=body.full)
    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)) from e
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(e) or "Generation failed") from e


@router.get("/organizations/{org_id}/kpi-entries")
def admin_get_kpi_entries(
    org_id: UUID,
    start: Optional[str] = Query(None),
    end: Optional[str] = Query(None),
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Return KPI daily entries for any organization (system owner)."""
    _require_org(db, org_id)
    q = db.query(OrgKpiDailyEntry).filter(OrgKpiDailyEntry.org_id == org_id)
    if start:
        q = q.filter(OrgKpiDailyEntry.entry_date >= start)
    if end:
        q = q.filter(OrgKpiDailyEntry.entry_date <= end)
    # One daily ledger (kpi_org_totals): org day = org row + team EOD activity.
    entries = fold_org_daily_totals(q.order_by(OrgKpiDailyEntry.entry_date).all())

    def _rate(numer, denom):
        if numer is None or denom is None or denom == 0:
            return None
        return round(float(numer) / float(denom) * 100, 1)

    return [
        {
            "entry_date": str(e.entry_date),
            "outreach_sent": e.outreach_sent,
            "calls_booked": e.calls_booked,
            "calls_taken": e.calls_taken,
            "closes": e.closes,
            "cash_collected": float(e.cash_collected) if e.cash_collected is not None else None,
            "closing_rate_pct": _rate(e.closes, e.calls_taken),
            "show_up_pct": _rate(
                (e.calls_taken or 0),
                (e.calls_booked or 0),
            ),
            "convo_to_booking_pct": _rate(e.calls_booked, e.outreach_sent),
        }
        for e in entries
    ]



@router.get(
    "/organizations/{org_id}/funnel-simulator/scenarios",
    response_model=List[FunnelSimulatorScenarioResponse],
)
def admin_list_funnel_simulator_scenarios(
    org_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Saved Funnel Simulator scenarios created in this org's consulting portal."""
    from app.models.funnel_simulator_scenario import FunnelSimulatorScenario
    from app.services.funnel_simulator import ensure_funnel_simulator_scenarios_table

    _require_org(db, org_id)
    try:
        ensure_funnel_simulator_scenarios_table(db)
        db.commit()
    except Exception:
        db.rollback()
    return (
        db.query(FunnelSimulatorScenario)
        .filter(FunnelSimulatorScenario.org_id == org_id)
        .order_by(FunnelSimulatorScenario.updated_at.desc())
        .all()
    )


def _ensure_funnel_simulator_table(db: Session) -> None:
    from app.services.funnel_simulator import ensure_funnel_simulator_scenarios_table

    try:
        ensure_funnel_simulator_scenarios_table(db)
        db.commit()
    except Exception:
        db.rollback()


@router.get("/organizations/{org_id}/funnel-simulator/baselines")
def admin_get_funnel_simulator_baselines(
    org_id: UUID,
    days: int = Query(90, ge=1, le=365),
    mtd: bool = Query(False),
    funnel_id: Optional[UUID] = Query(None),
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Historic rates for the simulator for any org (system owner). Always 30d."""
    from app.services.funnel_simulator import build_funnel_simulator_baselines

    _require_org(db, org_id)
    payload = build_funnel_simulator_baselines(
        db, org_id, days=30, mtd=False, funnel_id=funnel_id
    )
    if payload.get("error"):
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=payload["error"])
    return payload


@router.post(
    "/organizations/{org_id}/funnel-simulator/scenarios",
    response_model=FunnelSimulatorScenarioResponse,
    status_code=status.HTTP_201_CREATED,
)
def admin_create_funnel_simulator_scenario(
    org_id: UUID,
    body: FunnelSimulatorScenarioCreate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    from app.models.funnel_simulator_scenario import (
        MAX_FUNNEL_SIMULATOR_SCENARIOS_PER_ORG,
        FunnelSimulatorScenario,
    )

    _require_org(db, org_id)
    _ensure_funnel_simulator_table(db)
    count = (
        db.query(FunnelSimulatorScenario)
        .filter(FunnelSimulatorScenario.org_id == org_id)
        .count()
    )
    if count >= MAX_FUNNEL_SIMULATOR_SCENARIOS_PER_ORG:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Maximum {MAX_FUNNEL_SIMULATOR_SCENARIOS_PER_ORG} scenarios per organization.",
        )
    name = (body.name or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="Name is required")
    now = datetime.utcnow()
    row = FunnelSimulatorScenario(
        org_id=org_id,
        name=name[:120],
        mode=body.mode,
        funnel_id=body.funnel_id,
        lookback_days="30",
        inputs=body.inputs if isinstance(body.inputs, dict) else {},
        created_by=admin_user.id,
        created_at=now,
        updated_at=now,
    )
    db.add(row)
    db.commit()
    db.refresh(row)
    return row


@router.patch(
    "/organizations/{org_id}/funnel-simulator/scenarios/{scenario_id}",
    response_model=FunnelSimulatorScenarioResponse,
)
def admin_update_funnel_simulator_scenario(
    org_id: UUID,
    scenario_id: UUID,
    body: FunnelSimulatorScenarioUpdate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    from app.models.funnel_simulator_scenario import FunnelSimulatorScenario

    _require_org(db, org_id)
    _ensure_funnel_simulator_table(db)
    row = (
        db.query(FunnelSimulatorScenario)
        .filter(
            FunnelSimulatorScenario.id == scenario_id,
            FunnelSimulatorScenario.org_id == org_id,
        )
        .first()
    )
    if not row:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Scenario not found")
    if body.name is not None:
        name = body.name.strip()
        if not name:
            raise HTTPException(status_code=400, detail="Name is required")
        row.name = name[:120]
    if body.mode is not None:
        row.mode = body.mode
    if body.funnel_id is not None or (body.model_fields_set and "funnel_id" in body.model_fields_set):
        row.funnel_id = body.funnel_id
    row.lookback_days = "30"
    if body.inputs is not None:
        row.inputs = body.inputs if isinstance(body.inputs, dict) else {}
    row.updated_at = datetime.utcnow()
    db.commit()
    db.refresh(row)
    return row


@router.delete(
    "/organizations/{org_id}/funnel-simulator/scenarios/{scenario_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
def admin_delete_funnel_simulator_scenario(
    org_id: UUID,
    scenario_id: UUID,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    from app.models.funnel_simulator_scenario import FunnelSimulatorScenario

    _require_org(db, org_id)
    _ensure_funnel_simulator_table(db)
    row = (
        db.query(FunnelSimulatorScenario)
        .filter(
            FunnelSimulatorScenario.id == scenario_id,
            FunnelSimulatorScenario.org_id == org_id,
        )
        .first()
    )
    if not row:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Scenario not found")
    db.delete(row)
    db.commit()
    return None


@router.get("/organizations/{org_id}/kpi-snapshot", response_model=KpiSnapshotResponse)
def admin_get_kpi_snapshot(
    org_id: UUID,
    days: int = Query(30, ge=1, le=365),
    start: Optional[str] = Query(None, description="YYYY-MM-DD inclusive"),
    end: Optional[str] = Query(None, description="YYYY-MM-DD inclusive"),
    include_flags: bool = Query(True),
    include_series: bool = Query(True),
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Compact KPI insights snapshot for any org (owner dashboard / cross-tab)."""
    _require_org(db, org_id)
    today = date.today()

    def _parse(raw: Optional[str]) -> Optional[date]:
        if not raw:
            return None
        try:
            return date.fromisoformat(raw)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"Invalid date: {raw}") from exc

    range_end = _parse(end) or today
    range_start = _parse(start) or (range_end - timedelta(days=days - 1))
    if range_end < range_start:
        raise HTTPException(status_code=400, detail="end must be on or after start")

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
    rows = fold_org_daily_totals(rows)  # one daily ledger (kpi_org_totals)
    bench = (
        db.query(OrgKpiBenchmark)
        .filter(OrgKpiBenchmark.org_id == org_id)
        .first()
    )
    thresholds_raw = bench.thresholds if bench and isinstance(bench.thresholds, dict) else None
    flags = []
    if include_flags:
        flags = detect_bottlenecks(db, org_id, thresholds_raw=thresholds_raw)
    return build_kpi_snapshot(
        rows,
        range_start=range_start,
        range_end=range_end,
        thresholds_raw=thresholds_raw,
        flags=flags,
        include_series=include_series,
        calendar_available=has_calendar_source(db, org_id),
        payments_available=has_payment_source(db, org_id),
        generated_at=utcnow(),
        paid_leads_by_day=paid_leads_by_day(db, org_id, range_start, range_end),
    )


@router.get("/organizations/{org_id}/kpi/rep-performance", response_model=KpiRepPerformanceResponse)
def admin_get_kpi_rep_performance(
    org_id: UUID,
    days: int = Query(30, ge=1, le=365),
    start: Optional[str] = Query(None, description="YYYY-MM-DD inclusive"),
    end: Optional[str] = Query(None, description="YYYY-MM-DD inclusive"),
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Per-rep (setter/closer) performance for any org (system owner)."""
    _require_org(db, org_id)

    def _parse_qdate(raw: Optional[str]) -> Optional[date]:
        if not raw:
            return None
        try:
            return date.fromisoformat(raw)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"Invalid date: {raw}") from exc

    today = date.today()
    range_end = _parse_qdate(end) or today
    range_start = _parse_qdate(start) or (range_end - timedelta(days=days - 1))
    if range_end < range_start:
        raise HTTPException(status_code=400, detail="end must be on or after start")
    return build_rep_performance(db, org_id, range_start=range_start, range_end=range_end)


@router.get("/fulfillment-vsl")
def get_fulfillment_vsl_settings(
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Read configured fulfillment VSL URLs and pacing/ROI thresholds (env-backed)."""
    from app.services.vsl_fulfillment import get_vsl_settings_public

    return get_vsl_settings_public()


@router.patch("/fulfillment-vsl")
def update_fulfillment_vsl_settings(
    body: Dict[str, Optional[str]],
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Update process-local VSL URL settings (survives until restart; prefer env in prod).

    Accepts ``consulting_to_dfy_url`` and/or ``dfy_to_retainer_url`` (empty string clears).
    """
    from app.core.config import settings as app_settings
    from app.services.vsl_fulfillment import get_vsl_settings_public

    if "consulting_to_dfy_url" in body:
        raw = body.get("consulting_to_dfy_url")
        app_settings.VSL_FULFILLMENT_CONSULTING_TO_DFY_URL = (raw or "").strip() or None
    if "dfy_to_retainer_url" in body:
        raw = body.get("dfy_to_retainer_url")
        app_settings.VSL_FULFILLMENT_DFY_TO_RETAINER_URL = (raw or "").strip() or None
    return get_vsl_settings_public()


@router.get("/notices", response_model=List[OwnerOrgNoticeResponse])
def list_owner_notices(
    limit: int = Query(50, ge=1, le=200),
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Recent notices the system owner sent to orgs."""
    from app.models.owner_org_notice import OwnerOrgNotice

    rows = (
        db.query(OwnerOrgNotice, Organization.name)
        .join(Organization, Organization.id == OwnerOrgNotice.org_id)
        .order_by(OwnerOrgNotice.created_at.desc())
        .limit(limit)
        .all()
    )
    return [
        OwnerOrgNoticeResponse(
            id=n.id,
            org_id=n.org_id,
            organization_name=name,
            title=n.title,
            body=n.body,
            cta_url=getattr(n, "cta_url", None),
            cta_label=getattr(n, "cta_label", None),
            created_at=n.created_at,
        )
        for n, name in rows
    ]


@router.post("/notices", response_model=List[OwnerOrgNoticeResponse], status_code=status.HTTP_201_CREATED)
def create_owner_notices(
    body: OwnerOrgNoticeCreate,
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),
):
    """Send a notice to selected orgs, or every consulting-tier org if org_ids is empty."""
    from app.models.owner_org_notice import OwnerOrgNotice

    title = (body.title or "").strip()
    text_body = (body.body or "").strip()
    if not title:
        raise HTTPException(status_code=400, detail="Title is required")
    if not text_body:
        raise HTTPException(status_code=400, detail="Message is required")

    if body.org_ids:
        orgs = db.query(Organization).filter(Organization.id.in_(body.org_ids)).all()
    else:
        orgs = (
            db.query(Organization)
            .filter(Organization.consulting_tier.in_(sorted(CONSULTING_TIER_VALUES)))
            .all()
        )
    if not orgs:
        raise HTTPException(status_code=400, detail="No matching organizations to notify")

    cta_url = (body.cta_url or "").strip() or None
    cta_label = (body.cta_label or "").strip() or None
    if cta_label:
        cta_label = cta_label[:80]
    if cta_url and not cta_label:
        cta_label = "Watch now"

    created = []
    for org in orgs:
        notice = OwnerOrgNotice(
            org_id=org.id,
            title=title[:200],
            body=text_body,
            cta_url=cta_url,
            cta_label=cta_label,
            created_by=admin_user.id,
        )
        db.add(notice)
        created.append((notice, org.name))
    db.commit()
    for notice, _ in created:
        db.refresh(notice)
    return [
        OwnerOrgNoticeResponse(
            id=n.id,
            org_id=n.org_id,
            organization_name=name,
            title=n.title,
            body=n.body,
            cta_url=getattr(n, "cta_url", None),
            cta_label=getattr(n, "cta_label", None),
            created_at=n.created_at,
        )
        for n, name in created
    ]


@router.get("/mcp-writes")
def list_mcp_writes(
    tool: Optional[str] = Query(None, description="Only this tool, e.g. owner_delete_sop"),
    prefix: Optional[str] = Query(None, description="Only tools starting with this, e.g. owner_"),
    outcome: Optional[str] = Query(None, description="ok | error | rate_limited"),
    days: int = Query(7, ge=1, le=90),
    limit: int = Query(100, ge=1, le=500),
    admin_user: User = Depends(require_admin),
    db: Session = Depends(get_db),
):
    """Recent MCP write-tool calls across all orgs (the audit_logs mcp_tool_write rows):
    who, which tool and connection, what it touched and how it ended. Argument bodies are
    left out; the full row stays in audit_logs."""
    import json as _json
    from datetime import datetime, timedelta

    from app.api.deps import user_is_system_owner

    if not user_is_system_owner(admin_user, db):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="System owner access required.")

    # Raw SQL: the auditeventtype enum stores lowercase values, which the ORM enum maps by name.
    where = ["a.event_type = CAST('mcp_tool_write' AS auditeventtype)", "a.created_at >= :since"]
    params: Dict[str, object] = {
        "since": datetime.utcnow() - timedelta(days=days),
        "lim": limit * 3 if outcome else limit,
    }
    if tool:
        where.append("a.resource_id = :tool")
        params["tool"] = tool
    elif prefix:
        where.append("left(a.resource_id, :plen) = :prefix")
        params["prefix"] = prefix
        params["plen"] = len(prefix)
    rows = db.execute(
        text(
            f"""
            SELECT a.created_at, a.resource_id, a.details, a.org_id, a.ip_address, u.email, o.name
            FROM audit_logs a
            LEFT JOIN users u ON u.id = a.user_id
            LEFT JOIN organizations o ON o.id = a.org_id
            WHERE {' AND '.join(where)}
            ORDER BY a.created_at DESC
            LIMIT :lim
            """
        ),
        params,
    ).fetchall()

    out = []
    for created_at, tool_name, raw_details, org_id, ip, email, org_name in rows:
        try:
            details = _json.loads(raw_details or "{}")
        except ValueError:
            details = {}
        if outcome and details.get("outcome") != outcome:
            continue
        args = details.get("arguments") if isinstance(details.get("arguments"), dict) else {}
        out.append(
            {
                "at": created_at.isoformat() + "Z" if created_at else None,
                "tool": tool_name,
                "outcome": details.get("outcome"),
                "error": details.get("error"),
                "message": details.get("message"),
                "retry_after_seconds": details.get("retry_after_seconds"),
                "user_email": email,
                "org_id": str(org_id),
                "org_name": org_name,
                "client": details.get("client"),
                "ip": ip,
                "target": {k: args[k] for k in ("resource_id", "title", "expected_title", "client_id") if k in args},
                "argument_keys": sorted(args.keys()),
            }
        )
        if len(out) >= limit:
            break
    return out

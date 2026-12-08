"""SWEEP Setter tab: status, dashboard metrics, setup link, and the Stripe webhook.

The dashboard reads range totals from the Closeloop partner API (one call) and the
daily lead series from the org's Closeloop-owned KPI rows, which the existing
Closeloop sync fills (app.services.closeloop_sync, partner mode).
See docs/integrations/SWEEP_SETTER.md.
"""
from __future__ import annotations

import logging
import time
import uuid
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Tuple

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.responses import Response
from pydantic import BaseModel
from sqlalchemy.orm import Session

from app.api.deps import get_current_user, get_db, require_admin_or_owner, user_is_system_owner
from app.core.config import settings
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.models.organization import Organization
from app.models.sweep_setter_account import SweepSetterStatus
from app.models.user import User
from app.services import closeloop_partner as partner
from app.services import sweep_setter as svc
from app.services.closeloop_client import (
    CloseloopApiError,
    fetch_stats,
    get_closeloop_token,
    partner_client_id_from_source,
    token_subdomain,
)
from app.services.kpi_org_totals import DM_SOURCE_CLOSELOOP
from app.services.org_user_context import user_can_manage_org_integrations

logger = logging.getLogger(__name__)
router = APIRouter()
webhook_router = APIRouter()

_STATS_CACHE_TTL = 300.0
_stats_cache: Dict[Tuple[str, str, str], Tuple[float, Dict[str, Any]]] = {}


def _org_id(user: User) -> uuid.UUID:
    raw = getattr(user, "selected_org_id", None) or user.org_id
    return raw if isinstance(raw, uuid.UUID) else uuid.UUID(str(raw))


class SweepSetterStatusResponse(BaseModel):
    configured: bool
    status: Optional[str] = None
    host: Optional[str] = None
    last_error: Optional[str] = None
    # Signed reference for the Stripe buy button. A raw org id is not accepted.
    client_reference_id: str
    customer_email: Optional[str] = None
    # Admin/owner: may buy, and may open the setup link.
    can_manage: bool = False
    # Sweep platform owner: sees the dashboard without buying (preview).
    can_preview: bool = False
    # The setter's own conversation dashboard (sign-in required there).
    dashboard_url: Optional[str] = None
    # Closeloop connected under Integrations: show its dashboard, never the sales page.
    closeloop_connected: bool = False
    # Started by a platform owner without payment (owner demo); owners may reset it.
    demo: bool = False


class Stage(BaseModel):
    key: str
    label: str
    count: int


class SeriesPoint(BaseModel):
    date: str
    leads: int


class AiUsage(BaseModel):
    calls: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    cache_write_tokens: int = 0
    cache_read_tokens: int = 0
    estimated_cost_usd: Optional[float] = None


class SweepSetterDashboardResponse(BaseModel):
    start: str
    end: str
    total_leads: int
    stages: List[Stage]
    series: List[SeriesPoint]
    lead_quality: Optional[float] = None
    ai_active: int = 0
    conversations: int = 0
    handed_off: int = 0
    ai_usage: Optional[AiUsage] = None
    # partner = this org's SWEEP Setter; closeloop = its Closeloop integration (public
    # dashboard); sample = illustrative numbers (owner preview, nothing connected).
    source: str = "partner"


def _can_preview(user: User, db: Session) -> bool:
    try:
        return bool(user_is_system_owner(user, db))
    except Exception:
        return False


@router.get("/status", response_model=SweepSetterStatusResponse)
def get_status(db: Session = Depends(get_db), current_user: User = Depends(get_current_user)):
    org_id = _org_id(current_user)
    acct = svc.get_account(db, org_id)
    if acct is not None:
        try:
            acct = svc.refresh_account(db, acct)
        except CloseloopApiError as e:
            if e.status_code != 429:
                raise
    return SweepSetterStatusResponse(
        configured=partner.is_configured(),
        status=acct.status if acct else None,
        host=svc.client_host(acct.slug) if acct and acct.status != SweepSetterStatus.CANCELLED else None,
        last_error=acct.last_error if acct and acct.status == SweepSetterStatus.FAILED else None,
        client_reference_id=svc.client_reference_for_org(org_id),
        customer_email=getattr(current_user, "email", None),
        can_manage=user_can_manage_org_integrations(current_user, db),
        can_preview=_can_preview(current_user, db),
        dashboard_url=_dashboard_url(db, org_id, acct),
        closeloop_connected=get_closeloop_token(db, org_id) is not None,
        demo=bool(acct is not None and svc.is_unpaid(acct)),
    )


def _dashboard_url(db: Session, org_id: uuid.UUID, acct: Any) -> Optional[str]:
    """This org's setter, or else its public Closeloop dashboard (owner preview source)."""
    if acct is not None and acct.status != SweepSetterStatus.CANCELLED:
        return f"https://{svc.client_host(acct.slug)}"
    tok = get_closeloop_token(db, org_id)
    host = getattr(tok, "account_id", None) if tok is not None else None
    return f"https://{host}" if host else None


MAX_RANGE_DAYS = 366


def _resolve_window(start: Optional[date], end: Optional[date], days: int, today: date) -> Tuple[date, date, int]:
    """Inclusive window from the page's date range (start/end) or the legacy `days`."""
    end = end or today
    start = start or end - timedelta(days=days - 1)
    if start > end:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="start must be on or before end.")
    span = (end - start).days + 1
    if span > MAX_RANGE_DAYS:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=f"Date range can be at most {MAX_RANGE_DAYS} days."
        )
    return start, end, span


def _org_today(db: Session, org_id: uuid.UUID) -> date:
    from app.services.date_window import org_tz

    return datetime.now(org_tz(db, org_id)).date()


def _cached_stats(source: str, fetch: Callable[[], Dict[str, Any]], start: date, end: date) -> Dict[str, Any]:
    key = (source, start.isoformat(), end.isoformat())
    hit = _stats_cache.get(key)
    now = time.monotonic()
    if hit and now - hit[0] < _STATS_CACHE_TTL:
        return hit[1]
    stats = fetch()
    _stats_cache[key] = (now, stats)
    if len(_stats_cache) > 500:
        for k, (ts, _) in list(_stats_cache.items()):
            if now - ts >= _STATS_CACHE_TTL:
                _stats_cache.pop(k, None)
    return stats


@router.get("/dashboard", response_model=SweepSetterDashboardResponse)
def get_dashboard(
    start: Optional[date] = Query(None, description="Inclusive YYYY-MM-DD (the tab's date range)"),
    end: Optional[date] = Query(None, description="Inclusive YYYY-MM-DD; defaults to today (org timezone)"),
    days: int = Query(90, ge=1, le=MAX_RANGE_DAYS, description="Used only when start is omitted"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    start, end, days = _resolve_window(start, end, days, _org_today(db, org_id))
    acct = svc.get_account(db, org_id)
    live = (
        acct is not None
        and acct.partner_client_id is not None
        and acct.status in (SweepSetterStatus.LIVE, SweepSetterStatus.PAUSED)
    )
    if live:
        source = "partner"
        cid = acct.partner_client_id
        key = f"partner:{cid}"
        fetch = lambda: partner.get_stats(cid, start=start, end=end)  # noqa: E731
    elif (tok := get_closeloop_token(db, org_id)) is not None:
        # Closeloop already connected under Integrations: its numbers, no purchase needed.
        src = token_subdomain(tok)
        pid = partner_client_id_from_source(src)
        source = "partner" if pid is not None else "closeloop"
        key = src
        if pid is not None:
            fetch = lambda: partner.get_stats(pid, start=start, end=end)  # noqa: E731
        else:
            fetch = lambda: {**fetch_stats(src, start=start, end=end), "closed": 0, "ai_usage": None}  # noqa: E731
    elif _can_preview(current_user, db):
        # Owner preview with nothing connected: sample data.
        return _sample_dashboard(start, days)
    else:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="SWEEP Setter is not live for this organization.")

    try:
        stats = _cached_stats(key, fetch, start, end)
    except (CloseloopApiError, partner.PartnerNotConfiguredError) as e:
        logger.warning("sweep setter stats failed org=%s: %s", org_id, e)
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Could not load SWEEP Setter stats.") from e

    rows = (
        db.query(OrgKpiDailyEntry.entry_date, OrgKpiDailyEntry.respondents)
        .filter(
            OrgKpiDailyEntry.org_id == org_id,
            OrgKpiDailyEntry.rep_user_id.is_(None),
            OrgKpiDailyEntry.dm_source == DM_SOURCE_CLOSELOOP,
            OrgKpiDailyEntry.entry_date >= start,
            OrgKpiDailyEntry.entry_date <= end,
        )
        .all()
    )
    by_day = {d: int(v or 0) for d, v in rows}
    series = [
        SeriesPoint(date=(start + timedelta(days=i)).isoformat(), leads=by_day.get(start + timedelta(days=i), 0))
        for i in range(days)
    ]
    stages = [
        Stage(key="invited", label="Invited", count=stats["invited"]),
        Stage(key="booked", label="Booked", count=stats["booked"]),
        Stage(key="showed_up", label="Showed Up", count=stats["showed_up"]),
        Stage(key="closed", label="Closed", count=stats["closed"]),
    ]
    return SweepSetterDashboardResponse(
        start=start.isoformat(),
        end=end.isoformat(),
        total_leads=stats["total_leads"],
        stages=stages,
        series=series,
        lead_quality=stats.get("lead_quality"),
        ai_active=stats["ai_active"],
        conversations=stats["conversations"],
        handed_off=stats["handed_off"],
        ai_usage=AiUsage(**stats["ai_usage"]) if stats.get("ai_usage") else None,
        source=source,
    )


def _sample_dashboard(start: date, days: int) -> SweepSetterDashboardResponse:
    """Illustrative numbers for an owner previewing an org with nothing connected."""
    import math

    series = []
    for i in range(days):
        v = 30 + 14 * math.sin(i / 9.0) + 8 * math.sin(i / 3.7 + 1)
        series.append(SeriesPoint(date=(start + timedelta(days=i)).isoformat(), leads=max(0, int(round(v)))))
    total = sum(p.leads for p in series)
    invited = int(total * 0.12)
    booked = int(invited * 0.35)
    showed = int(booked * 0.6)
    closed = int(showed * 0.38)
    return SweepSetterDashboardResponse(
        start=start.isoformat(),
        end=series[-1].date if series else start.isoformat(),
        total_leads=total,
        stages=[
            Stage(key="invited", label="Invited", count=invited),
            Stage(key="booked", label="Booked", count=booked),
            Stage(key="showed_up", label="Showed Up", count=showed),
            Stage(key="closed", label="Closed", count=closed),
        ],
        series=series,
        lead_quality=4.6,
        ai_active=int(total * 0.4),
        conversations=int(total * 0.55),
        handed_off=int(total * 0.05),
        ai_usage=AiUsage(
            calls=total * 6,
            input_tokens=total * 6 * 2100,
            output_tokens=total * 6 * 90,
            cache_write_tokens=total * 6 * 300,
            cache_read_tokens=total * 6 * 1800,
            estimated_cost_usd=round(total * 6 * 0.0021, 2),
        ),
        source="sample",
    )


@router.post("/setup-link")
def create_setup_link(
    db: Session = Depends(get_db),
    current_user: User = Depends(require_admin_or_owner),
):
    acct = svc.get_account(db, _org_id(current_user))
    if acct is None or acct.partner_client_id is None or acct.status == SweepSetterStatus.CANCELLED:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="SWEEP Setter is not set up for this organization.")
    try:
        url = partner.setup_link(acct.partner_client_id)
    except (CloseloopApiError, partner.PartnerNotConfiguredError) as e:
        logger.warning("sweep setter setup link failed org=%s: %s", acct.org_id, e)
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Could not create a setup link.") from e
    if not url:
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Closeloop returned no setup link.")
    return {"url": url}


@router.post("/login-link")
def create_login_link(
    db: Session = Depends(get_db),
    current_user: User = Depends(require_admin_or_owner),
):
    """One-click (2-minute) sign-in to the org's own conversation dashboard."""
    acct = svc.get_account(db, _org_id(current_user))
    if acct is None or acct.partner_client_id is None or acct.status not in (
        SweepSetterStatus.LIVE,
        SweepSetterStatus.PAUSED,
    ):
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="SWEEP Setter is not live for this organization.")
    try:
        url = partner.login_link(acct.partner_client_id)
    except (CloseloopApiError, partner.PartnerNotConfiguredError) as e:
        logger.warning("sweep setter login link failed org=%s: %s", acct.org_id, e)
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Could not open the conversation dashboard.") from e
    if not url:
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Closeloop returned no login link.")
    logger.info("sweep setter login link issued org=%s user=%s", acct.org_id, getattr(current_user, "id", None))
    return {"url": url}


def _require_owner(user: User, db: Session) -> None:
    if not _can_preview(user, db):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Sweep platform owners only.")


@router.post("/demo/start")
def start_demo(db: Session = Depends(get_db), current_user: User = Depends(get_current_user)):
    """Platform owner: onboard this org for real (partner client), skipping Stripe."""
    _require_owner(current_user, db)
    org_id = _org_id(current_user)
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if org is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Organization not found.")
    try:
        acct = svc.start_without_payment(db, org, getattr(current_user, "email", None))
    except svc.DemoError as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e)) from e
    logger.info("sweep setter demo start org=%s user=%s", org_id, getattr(current_user, "id", None))
    return {"status": acct.status}


@router.post("/demo/reset")
def reset_demo(db: Session = Depends(get_db), current_user: User = Depends(get_current_user)):
    """Platform owner: delete an unpaid (demo) setter and its partner client."""
    _require_owner(current_user, db)
    org_id = _org_id(current_user)
    acct = svc.get_account(db, org_id)
    if acct is None:
        return {"status": None}
    try:
        svc.reset_unpaid(db, acct)
    except svc.DemoError as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e)) from e
    except CloseloopApiError as e:
        logger.warning("sweep setter demo reset failed org=%s: %s", org_id, e)
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Closeloop could not delete the client.") from e
    _stats_cache.clear()
    logger.info("sweep setter demo reset org=%s user=%s", org_id, getattr(current_user, "id", None))
    return {"status": None}


# ---------------------------------------------------------------------------
# Stripe webhook (Sweep's own Stripe account, dedicated endpoint + secret)
# ---------------------------------------------------------------------------


def _plain(obj: Any) -> Dict[str, Any]:
    if hasattr(obj, "to_dict_recursive"):
        return obj.to_dict_recursive()
    if hasattr(obj, "to_dict"):
        return obj.to_dict()
    return dict(obj)


@webhook_router.post("/sweep-setter/stripe")
async def sweep_setter_stripe_webhook(request: Request, db: Session = Depends(get_db)):
    secret = (settings.SWEEP_SETTER_STRIPE_WEBHOOK_SECRET or "").strip()
    if not secret:
        # Provisioning is billable: never act on an unverified event.
        logger.error("sweep setter webhook: SWEEP_SETTER_STRIPE_WEBHOOK_SECRET not set")
        return Response(status_code=503, content="Webhook secret not configured")
    sig = request.headers.get("stripe-signature")
    if not sig:
        return Response(status_code=400, content="Missing signature")
    body = await request.body()
    try:
        import stripe

        event = stripe.Webhook.construct_event(body, sig, secret)
    except Exception:
        return Response(status_code=400, content="Invalid signature")

    event_type = event["type"]
    handler = svc.STRIPE_HANDLERS.get(event_type)
    if handler is None:
        return Response(status_code=200, content="ignored")
    try:
        result = handler(db, _plain(event["data"]["object"]))
    except Exception:
        db.rollback()
        logger.exception("sweep setter webhook failed type=%s id=%s", event_type, event["id"])
        # Non-2xx so Stripe retries.
        return Response(status_code=500, content="processing failed")
    logger.info("sweep setter webhook type=%s id=%s -> %s", event_type, event["id"], result)
    return Response(status_code=200, content=str(result))

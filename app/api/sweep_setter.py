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
from typing import Any, Dict, List, Optional, Tuple

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.responses import Response
from pydantic import BaseModel
from sqlalchemy.orm import Session

from app.api.deps import get_current_user, get_db, require_admin_or_owner
from app.core.config import settings
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.models.sweep_setter_account import SweepSetterStatus
from app.models.user import User
from app.services import closeloop_partner as partner
from app.services import sweep_setter as svc
from app.services.closeloop_client import CloseloopApiError
from app.services.kpi_org_totals import DM_SOURCE_CLOSELOOP
from app.services.org_user_context import user_can_manage_org_integrations

logger = logging.getLogger(__name__)
router = APIRouter()
webhook_router = APIRouter()

_STATS_CACHE_TTL = 300.0
_stats_cache: Dict[Tuple[str, int, str, str], Tuple[float, Dict[str, Any]]] = {}


def _org_id(user: User) -> uuid.UUID:
    raw = getattr(user, "selected_org_id", None) or user.org_id
    return raw if isinstance(raw, uuid.UUID) else uuid.UUID(str(raw))


class SweepSetterStatusResponse(BaseModel):
    configured: bool
    status: Optional[str] = None
    host: Optional[str] = None
    last_error: Optional[str] = None
    # Passed to the Stripe buy button so the purchase maps back to this org.
    client_reference_id: str
    customer_email: Optional[str] = None
    # Admin/owner: may buy, and may open the setup link.
    can_manage: bool = False


class Stage(BaseModel):
    key: str
    label: str
    count: int


class SeriesPoint(BaseModel):
    date: str
    leads: int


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


@router.get("/status", response_model=SweepSetterStatusResponse)
def get_status(db: Session = Depends(get_db), current_user: User = Depends(get_current_user)):
    org_id = _org_id(current_user)
    acct = svc.get_account(db, org_id)
    if acct is not None:
        acct = svc.refresh_account(db, acct)
    return SweepSetterStatusResponse(
        configured=partner.is_configured(),
        status=acct.status if acct else None,
        host=svc.client_host(acct.slug) if acct and acct.status != SweepSetterStatus.CANCELLED else None,
        last_error=acct.last_error if acct and acct.status == SweepSetterStatus.FAILED else None,
        client_reference_id=str(org_id),
        customer_email=getattr(current_user, "email", None),
        can_manage=user_can_manage_org_integrations(current_user, db),
    )


def _org_today(db: Session, org_id: uuid.UUID) -> date:
    from app.services.date_window import org_tz

    return datetime.now(org_tz(db, org_id)).date()


def _cached_stats(org_id: uuid.UUID, client_id: int, start: date, end: date) -> Dict[str, Any]:
    key = (str(org_id), client_id, start.isoformat(), end.isoformat())
    hit = _stats_cache.get(key)
    now = time.monotonic()
    if hit and now - hit[0] < _STATS_CACHE_TTL:
        return hit[1]
    stats = partner.get_stats(client_id, start=start, end=end)
    _stats_cache[key] = (now, stats)
    if len(_stats_cache) > 500:
        for k, (ts, _) in list(_stats_cache.items()):
            if now - ts >= _STATS_CACHE_TTL:
                _stats_cache.pop(k, None)
    return stats


@router.get("/dashboard", response_model=SweepSetterDashboardResponse)
def get_dashboard(
    days: int = Query(90, ge=1, le=366),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    org_id = _org_id(current_user)
    acct = svc.get_account(db, org_id)
    if acct is None or acct.partner_client_id is None or acct.status not in (
        SweepSetterStatus.LIVE,
        SweepSetterStatus.PAUSED,
    ):
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="SWEEP Setter is not live for this organization.")

    end = _org_today(db, org_id)
    start = end - timedelta(days=days - 1)
    try:
        stats = _cached_stats(org_id, acct.partner_client_id, start, end)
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

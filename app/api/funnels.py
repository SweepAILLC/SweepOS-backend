"""
Funnel Analytics API
Provides CRUD for funnels, steps, event ingestion, analytics, and health monitoring.
"""
from fastapi import APIRouter, Depends, HTTPException, status, Query
from fastapi import Request
from sqlalchemy.orm import Session
from sqlalchemy import func, and_, or_, desc, asc, text, cast
from sqlalchemy.dialects.postgresql import JSONB
from typing import Any, List, Optional, Union
from datetime import date as date_type, datetime, timedelta, timezone
from uuid import UUID
import uuid
import re

from app.db.session import get_db
from app.api.deps import get_current_user
from app.models.user import User
from app.models.funnel import Funnel, FunnelStep
from app.models.event import Event
from app.models.session import Session
from app.models.event_error import EventError
from app.models.client import Client
from app.schemas.funnel import (
    Funnel as FunnelSchema,
    FunnelCreate,
    FunnelGhlExtraFormsIn,
    FunnelGhlPairIn,
    FunnelScorecardOverrideIn,
    FunnelUpdate,
    FunnelWithSteps,
    FunnelStep as FunnelStepSchema,
    FunnelStepCreate,
    FunnelStepUpdate,
    EventIn,
    EventResponse,
    FunnelLeadIn,
    FunnelLeadResponse,
    FunnelLeadListItem,
    FunnelLeadListResponse,
    FunnelHealth,
    FunnelAnalytics,
    StepCount,
    UTMSourceStats,
    ReferrerStats,
    FunnelAdSpendIn,
    FunnelAdSpendRead,
    FunnelDashboardResponse,
)
from sqlalchemy.orm.attributes import flag_modified
from app.services.funnel_dashboard import is_video_tracking_event_name
from app.services.funnel_tracking_rules import (
    PAGE_HOST_KEY,
    TEST_LEAD_KEY,
    event_host,
    hidden_test_event_count,
    is_test_event,
    load_steps,
    lock_funnel,
    real_events,
    record_step_change,
    step_signature,
    steps_note,
    steps_window_start,
)

router = APIRouter()


# Funnel CRUD
@router.get("", response_model=List[FunnelSchema])
def list_funnels(
    client_id: Optional[UUID] = Query(None),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """List all funnels for the current organization"""
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    query = db.query(Funnel).filter(Funnel.org_id == org_id)
    
    if client_id:
        query = query.filter(Funnel.client_id == client_id)
    
    funnels = query.order_by(desc(Funnel.created_at)).all()
    return funnels


@router.post("", response_model=FunnelSchema, status_code=status.HTTP_201_CREATED)
def create_funnel(
    funnel_data: FunnelCreate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """Create a new funnel. With source="ghl", pair it with a GoHighLevel funnel in
    the same transaction (admin/owner only; see app.services.ghl_funnels)."""
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    # CRITICAL: Set org_id from selected org (token)
    funnel_dict = funnel_data.model_dump(exclude={"source", "ghl_funnel_id"})
    funnel_dict['org_id'] = org_id
    
    # Verify client_id belongs to org if provided
    if funnel_dict.get('client_id'):
        client = db.query(Client).filter(
            Client.id == funnel_dict['client_id'],
            Client.org_id == org_id
        ).first()
        if not client:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Client not found"
            )

    if funnel_data.source == "ghl":
        _require_integration_manager(current_user, db)
        ghl_funnel = _fetch_ghl_funnel_or_raise(db, org_id, funnel_data.ghl_funnel_id, current_user.id)
        funnel = Funnel(**funnel_dict)
        db.add(funnel)
        return _pair_or_raise(db, funnel, ghl_funnel)

    funnel = Funnel(**funnel_dict)
    db.add(funnel)
    db.commit()
    db.refresh(funnel)
    return funnel


def _require_integration_manager(user: User, db: Session) -> None:
    from app.services.org_user_context import user_can_manage_org_integrations

    if not user_can_manage_org_integrations(user, db):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Admin or owner access required to pair a GoHighLevel funnel.",
        )


def _fetch_ghl_funnel_or_raise(db: Session, org_id, ghl_funnel_id: str, user_id) -> dict:
    from app.services import ghl_client as gc
    from app.services.ghl_funnels import GhlFunnelNotFoundError, fetch_ghl_funnel

    try:
        return fetch_ghl_funnel(db, org_id, ghl_funnel_id, user_id=user_id)
    except gc.GhlNotConnectedError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Connect GoHighLevel first.") from e
    except GhlFunnelNotFoundError as e:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(e)) from e
    except gc.GhlApiError as e:
        # A GHL 401 must not read as our own session expiring (same rule as app.api.ghl).
        code = status.HTTP_400_BAD_REQUEST if e.status_code == 401 else status.HTTP_502_BAD_GATEWAY
        raise HTTPException(status_code=code, detail="GoHighLevel request failed. Check the GHL connection.") from e


def _pair_or_raise(db: Session, funnel: Funnel, ghl_funnel: dict) -> Funnel:
    from app.services.ghl_funnels import GhlFunnelAlreadyPairedError, pair_funnel_with_ghl

    try:
        return pair_funnel_with_ghl(db, funnel, ghl_funnel)
    except GhlFunnelAlreadyPairedError as e:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "message": f"This GoHighLevel funnel is already paired to '{e.funnel.name}'.",
                "paired_funnel_id": str(e.funnel.id),
                "paired_funnel_name": e.funnel.name,
            },
        ) from e


# --- Funnels dashboard + weekly ad spend (PRD phase 8) ---------------------
# Static paths: must stay above "/{funnel_id}" or FastAPI matches that first.


def _parse_ymd(value: str, name: str) -> date_type:
    try:
        return date_type.fromisoformat(value)
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Invalid {name} '{value}'. Use YYYY-MM-DD.",
        ) from e


def _parse_channel(channel: Optional[str]) -> Optional[str]:
    ch = (channel or "").strip().lower() or None
    if ch not in (None, "all", "organic", "paid"):
        raise HTTPException(status_code=400, detail="channel must be 'organic', 'paid', or 'all'")
    return None if ch == "all" else ch


def _require_org_funnel(db: Session, org_id, funnel_id: Optional[UUID]) -> None:
    if funnel_id is None:
        return
    exists = db.query(Funnel.id).filter(Funnel.id == funnel_id, Funnel.org_id == org_id).first()
    if not exists:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Funnel not found")


@router.get("/dashboard", response_model=FunnelDashboardResponse)
def get_funnel_dashboard(
    start: str = Query(..., description="YYYY-MM-DD inclusive"),
    end: str = Query(..., description="YYYY-MM-DD inclusive"),
    channel: Optional[str] = Query(None, description="'organic', 'paid', or omit/'all'"),
    funnel_id: Optional[UUID] = Query(None, description="Omit for all funnels"),
    compare_start: Optional[str] = Query(None, description="Compare range (benchmark = its average week)"),
    compare_end: Optional[str] = Query(None),
    utm_group_by: Optional[str] = Query(
        None, description="UTM sources panel grouping: 'source' (default), 'medium', 'campaign', or 'content' (ad)"
    ),
    campaign_id: Optional[UUID] = Query(
        None, description="Scorecard's campaign toggle: one of the funnel's linked MetaCampaign ids, or omit for all"
    ),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Whole Funnels dashboard in one call — see services/funnel_dashboard.py."""
    from app.models.meta_campaign import MetaCampaign
    from app.services.funnel_dashboard import UTM_GROUP_FIELDS, compute_funnel_dashboard

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    window_start, window_end = _parse_ymd(start, "start"), _parse_ymd(end, "end")
    if window_end < window_start:
        raise HTTPException(status_code=400, detail="end must be on or after start")
    if utm_group_by is not None and utm_group_by not in UTM_GROUP_FIELDS:
        raise HTTPException(status_code=400, detail="utm_group_by must be 'source', 'medium', 'campaign', or 'content'")
    _require_org_funnel(db, org_id, funnel_id)
    campaign_meta_id: Optional[str] = None
    if campaign_id is not None:
        campaign = (
            db.query(MetaCampaign)
            .filter(MetaCampaign.id == campaign_id, MetaCampaign.org_id == org_id, MetaCampaign.funnel_id == funnel_id)
            .first()
        )
        if campaign is None:
            raise HTTPException(status_code=404, detail="Campaign not found or not linked to this funnel")
        campaign_meta_id = campaign.meta_campaign_id
    compare = None
    if compare_start and compare_end:
        compare = (_parse_ymd(compare_start, "compare_start"), _parse_ymd(compare_end, "compare_end"))
        if compare[1] < compare[0]:
            raise HTTPException(status_code=400, detail="compare_end must be on or after compare_start")
    return FunnelDashboardResponse(
        **compute_funnel_dashboard(
            db,
            org_id,
            window_start,
            window_end,
            _parse_channel(channel),
            funnel_id,
            compare=compare,
            utm_group_by=utm_group_by or "source",
            campaign_meta_id=campaign_meta_id,
        )
    )


@router.get("/ad-spend", response_model=List[FunnelAdSpendRead])
def list_funnel_ad_spend(
    start: str = Query(..., description="YYYY-MM-DD inclusive"),
    end: str = Query(..., description="YYYY-MM-DD inclusive"),
    funnel_id: Optional[UUID] = Query(None),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    from app.services.funnel_dashboard import list_ad_spend

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    _require_org_funnel(db, org_id, funnel_id)
    rows = list_ad_spend(db, org_id, _parse_ymd(start, "start"), _parse_ymd(end, "end"), funnel_id)
    return [
        FunnelAdSpendRead(
            id=r.id,
            funnel_id=r.funnel_id,
            week_start=r.week_start,
            amount_usd=r.amount_cents / 100.0,
            ads_deployed=r.ads_deployed,
            angles_deployed=r.angles_deployed,
        )
        for r in rows
    ]


@router.get("/ad-spend/total")
def get_funnel_ad_spend_total(
    start: str = Query(..., description="YYYY-MM-DD inclusive"),
    end: str = Query(..., description="YYYY-MM-DD inclusive"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """
    Total ad spend across all paid funnels for the range, with scorecard overrides
    applied: the figure the "All paid funnels" view shows. Home's blended ROAS divides
    cash collected by it.
    """
    from app.services.funnel_dashboard import total_paid_ad_spend

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    window_start, window_end = _parse_ymd(start, "start"), _parse_ymd(end, "end")
    if window_end < window_start:
        raise HTTPException(status_code=400, detail="end must be on or after start")
    spend = total_paid_ad_spend(db, org_id, window_start, window_end)
    return {"start": window_start.isoformat(), "end": window_end.isoformat(), "spend_usd": spend}


@router.put("/ad-spend", response_model=Optional[FunnelAdSpendRead])
def put_funnel_ad_spend(
    body: FunnelAdSpendIn,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Set one (funnel, week) spend. amount_usd = 0 clears it and returns null."""
    from app.services.funnel_dashboard import upsert_ad_spend

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    _require_org_funnel(db, org_id, body.funnel_id)
    row = upsert_ad_spend(
        db,
        org_id,
        body.funnel_id,
        body.week_start,
        int(round(body.amount_usd * 100)),
        getattr(current_user, "id", None),
        ads_deployed=body.ads_deployed,
        angles_deployed=body.angles_deployed,
    )
    if row is None:
        return None
    return FunnelAdSpendRead(
        id=row.id,
        funnel_id=row.funnel_id,
        week_start=row.week_start,
        amount_usd=row.amount_cents / 100.0,
        ads_deployed=row.ads_deployed,
        angles_deployed=row.angles_deployed,
    )


@router.put("/scorecard/override", status_code=status.HTTP_204_NO_CONTENT)
def put_funnel_scorecard_override(
    body: FunnelScorecardOverrideIn,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Hand-edit one week's count in the scorecard grid for one view (funnel + channel).
    value null reverts the cell to the computed number."""
    from app.services.funnel_scorecard import set_override

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    _require_org_funnel(db, org_id, body.funnel_id)
    try:
        set_override(
            db,
            org_id,
            body.funnel_id,
            _parse_channel(body.channel),
            body.week_start,
            body.metric_key,
            body.value,
            getattr(current_user, "id", None),
        )
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


@router.get("/{funnel_id}", response_model=FunnelWithSteps)
def get_funnel(
    funnel_id: UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """Get funnel details with steps"""
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    funnel = db.query(Funnel).filter(
        Funnel.id == funnel_id,
        Funnel.org_id == org_id
    ).first()
    
    if not funnel:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Funnel not found"
        )
    
    # Load steps
    steps = db.query(FunnelStep).filter(
        FunnelStep.funnel_id == funnel_id,
        FunnelStep.org_id == org_id
    ).order_by(asc(FunnelStep.step_order)).all()
    
    funnel_dict = {
        **FunnelSchema.model_validate(funnel, from_attributes=True).model_dump(),
        "steps": [FunnelStepSchema.model_validate(step, from_attributes=True) for step in steps]
    }
    
    return FunnelWithSteps(**funnel_dict)


@router.get("/{funnel_id}/tracking-snippet")
def get_funnel_tracking_snippet(
    funnel_id: UUID,
    kind: str = Query("visitor"),
    video_selector: Optional[str] = Query(None, max_length=200),
    event_prefix: Optional[str] = Query(None, max_length=20),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Tracking code to paste on the funnel's pages (visitor, video or steps)."""
    from app.services.funnel_snippets import build_snippet

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    funnel = db.query(Funnel).filter(Funnel.id == funnel_id, Funnel.org_id == org_id).first()
    if not funnel:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Funnel not found")
    try:
        return build_snippet(
            kind, funnel.id, load_steps(db, funnel), video_selector=video_selector, event_prefix=event_prefix
        )
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))


@router.patch("/{funnel_id}", response_model=FunnelSchema)
def update_funnel(
    funnel_id: UUID,
    funnel_update: FunnelUpdate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """Update a funnel"""
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    funnel = db.query(Funnel).filter(
        Funnel.id == funnel_id,
        Funnel.org_id == org_id
    ).first()
    
    if not funnel:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Funnel not found"
        )
    
    update_data = funnel_update.model_dump(exclude_unset=True)
    
    # Verify client_id belongs to org if provided
    if 'client_id' in update_data and update_data['client_id']:
        client = db.query(Client).filter(
            Client.id == update_data['client_id'],
            Client.org_id == org_id
        ).first()
        if not client:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Client not found"
            )
    
    for field, value in update_data.items():
        setattr(funnel, field, value)
    
    funnel.updated_at = datetime.utcnow()
    db.commit()
    db.refresh(funnel)
    return funnel


@router.post("/{funnel_id}/ghl/pair", response_model=FunnelSchema)
def pair_funnel_ghl(
    funnel_id: UUID,
    body: FunnelGhlPairIn,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Pair an existing funnel with a GoHighLevel funnel (admin/owner)."""
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    _require_integration_manager(current_user, db)
    funnel = db.query(Funnel).filter(Funnel.id == funnel_id, Funnel.org_id == org_id).first()
    if not funnel:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Funnel not found")
    ghl_funnel = _fetch_ghl_funnel_or_raise(db, org_id, body.ghl_funnel_id, current_user.id)
    return _pair_or_raise(db, funnel, ghl_funnel)


@router.post("/{funnel_id}/ghl/sync", status_code=status.HTTP_202_ACCEPTED)
def sync_funnel_ghl_leads(
    funnel_id: UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Run the GHL lead reconcile pull for this org now (admin/owner). One pull covers
    every GHL-paired funnel in the org; progress lands in ghl_config.sync."""
    from app.long_jobs import schedule_background_work
    from app.services.ghl_funnels import GHL_SOURCE
    from app.services.ghl_lead_sync import run_ghl_lead_sync_job

    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    _require_integration_manager(current_user, db)
    funnel = db.query(Funnel).filter(Funnel.id == funnel_id, Funnel.org_id == org_id).first()
    if not funnel:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Funnel not found")
    if funnel.source != GHL_SOURCE:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Funnel is not paired with GoHighLevel")
    schedule_background_work(run_ghl_lead_sync_job, None, str(org_id), job_timeout=1800)
    return {"started": True}


@router.put("/{funnel_id}/ghl/extra-forms", response_model=FunnelSchema)
def set_funnel_ghl_extra_forms(
    funnel_id: UUID,
    body: FunnelGhlExtraFormsIn,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Forms outside the funnel's pages whose submissions count as this funnel's
    opt-ins (admin/owner). Takes effect on the next lead pull."""
    from app.services.ghl_funnels import GHL_SOURCE, set_extra_form_ids

    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    _require_integration_manager(current_user, db)
    funnel = db.query(Funnel).filter(Funnel.id == funnel_id, Funnel.org_id == org_id).first()
    if not funnel:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Funnel not found")
    if funnel.source != GHL_SOURCE:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Funnel is not paired with GoHighLevel")
    return set_extra_form_ids(db, funnel, body.form_ids)


@router.delete("/{funnel_id}/ghl/pair", response_model=FunnelSchema)
def unpair_funnel_ghl(
    funnel_id: UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Unpair from GoHighLevel (admin/owner). Already-tagged leads keep their funnel."""
    from app.services.ghl_funnels import unpair_funnel

    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    _require_integration_manager(current_user, db)
    funnel = db.query(Funnel).filter(Funnel.id == funnel_id, Funnel.org_id == org_id).first()
    if not funnel:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Funnel not found")
    return unpair_funnel(db, funnel)


@router.delete("/{funnel_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_funnel(
    funnel_id: UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """Delete a funnel (cascades to steps)"""
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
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


# Funnel Steps CRUD
@router.post("/{funnel_id}/steps", response_model=FunnelStepSchema, status_code=status.HTTP_201_CREATED)
def create_funnel_step(
    funnel_id: UUID,
    step_data: FunnelStepCreate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """Add a step to a funnel"""
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    # Verify funnel exists and belongs to org
    funnel = lock_funnel(db, org_id, funnel_id)
    
    if not funnel:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Funnel not found"
        )
    
    step_dict = step_data.model_dump()
    step_dict['org_id'] = org_id
    step_dict['funnel_id'] = funnel_id
    
    before = step_signature(load_steps(db, funnel))
    step = FunnelStep(**step_dict)
    db.add(step)
    record_step_change(db, funnel, before)
    db.commit()
    db.refresh(step)
    return step


@router.patch("/{funnel_id}/steps/{step_id}", response_model=FunnelStepSchema)
def update_funnel_step(
    funnel_id: UUID,
    step_id: UUID,
    step_update: FunnelStepUpdate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """Update a funnel step"""
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    funnel = lock_funnel(db, org_id, funnel_id)
    step = db.query(FunnelStep).filter(
        FunnelStep.id == step_id,
        FunnelStep.funnel_id == funnel_id,
        FunnelStep.org_id == org_id
    ).first()
    
    if not funnel or not step:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Step not found"
        )
    
    before = step_signature(load_steps(db, funnel))
    update_data = step_update.model_dump(exclude_unset=True)
    for field, value in update_data.items():
        setattr(step, field, value)
    
    step.updated_at = datetime.utcnow()
    record_step_change(db, funnel, before)
    db.commit()
    db.refresh(step)
    return step


@router.delete("/{funnel_id}/steps/{step_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_funnel_step(
    funnel_id: UUID,
    step_id: UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """Delete a funnel step"""
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    funnel = lock_funnel(db, org_id, funnel_id)
    step = db.query(FunnelStep).filter(
        FunnelStep.id == step_id,
        FunnelStep.funnel_id == funnel_id,
        FunnelStep.org_id == org_id
    ).first()
    
    if not funnel or not step:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Step not found"
        )
    
    before = step_signature(load_steps(db, funnel))
    db.delete(step)
    record_step_change(db, funnel, before)
    db.commit()
    return None


@router.post("/{funnel_id}/steps/reorder", response_model=List[FunnelStepSchema])
def reorder_funnel_steps(
    funnel_id: UUID,
    step_orders: List[dict],  # [{"step_id": "uuid", "step_order": 1}, ...]
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """Reorder funnel steps by updating step_order"""
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    # Verify funnel exists
    funnel = lock_funnel(db, org_id, funnel_id)
    
    if not funnel:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Funnel not found"
        )
    
    before = step_signature(load_steps(db, funnel))
    # Update step orders
    for item in step_orders:
        step_id = UUID(item['step_id'])
        new_order = item['step_order']
        
        step = db.query(FunnelStep).filter(
            FunnelStep.id == step_id,
            FunnelStep.funnel_id == funnel_id,
            FunnelStep.org_id == org_id
        ).first()
        
        if step:
            step.step_order = new_order
            step.updated_at = datetime.utcnow()
    
    record_step_change(db, funnel, before)
    db.commit()
    
    # Return updated steps
    steps = db.query(FunnelStep).filter(
        FunnelStep.funnel_id == funnel_id,
        FunnelStep.org_id == org_id
    ).order_by(asc(FunnelStep.step_order)).all()
    
    return [FunnelStepSchema.model_validate(step, from_attributes=True) for step in steps]


# Event Ingestion - Public endpoint for client-side tracking
@router.post("/events", response_model=EventResponse, status_code=status.HTTP_202_ACCEPTED)
def ingest_event(
    event_data: EventIn,
    request: Request,
    db: Session = Depends(get_db)
):
    """
    Ingest a funnel event (public endpoint for client-side tracking).
    Accepts event payload and stores it, then processes synchronously.
    No authentication required - org_id is determined from funnel_id.
    """
    try:
        # Funnel ID is required for public endpoint
        if not event_data.funnel_id:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="funnel_id is required"
            )
        
        # Validate funnel exists and get org_id
        funnel = db.query(Funnel).filter(
            Funnel.id == event_data.funnel_id
        ).first()
        
        if not funnel:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Funnel not found"
            )
        
        org_id = funnel.org_id
        
        # Validate client_id if provided (must belong to same org)
        if event_data.client_id:
            client = db.query(Client).filter(
                Client.id == event_data.client_id,
                Client.org_id == org_id
            ).first()
            if not client:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Client not found"
                )
        
        # Check idempotency if key provided. event_metadata is PG json, not jsonb; this
        # exact expression is indexed by ix_events_org_idempotency_key (migration 137),
        # so keep it in step with that index or the lookup falls back to a full scan.
        if event_data.idempotency_key:
            existing = db.query(Event).filter(
                Event.org_id == org_id,
                cast(Event.event_metadata, JSONB)["idempotency_key"].astext
                == event_data.idempotency_key,
            ).first()
            if existing:
                return EventResponse(event_id=existing.id, status="duplicate")
        
        # Create event
        event_timestamp = event_data.event_timestamp or datetime.utcnow()
        
        event_metadata = dict(event_data.metadata or {})
        if event_data.idempotency_key:
            event_metadata["idempotency_key"] = event_data.idempotency_key
        # Always the server's reading of the host, never one the page claims.
        host = event_host(event_metadata, request.headers.get("origin"))
        event_metadata.pop(PAGE_HOST_KEY, None)
        if host:
            event_metadata[PAGE_HOST_KEY] = host

        event = Event(
            org_id=org_id,
            funnel_id=event_data.funnel_id,
            client_id=event_data.client_id,
            type="funnel_event",
            event_name=event_data.event_name,
            visitor_id=event_data.visitor_id,
            session_id=event_data.session_id,
            event_metadata=event_metadata,
            payload=event_data.metadata,  # Store metadata in payload for backward compatibility
            is_test=is_test_event(funnel, host),
            occurred_at=event_timestamp,
            received_at=datetime.utcnow()
        )
        
        db.add(event)
        db.commit()
        db.refresh(event)
        
        # Process event synchronously (enrichment and session tracking)
        _enrich_and_process_event(db, event, org_id)
        
        return EventResponse(event_id=event.id, status="accepted")
        
    except HTTPException:
        raise
    except Exception as e:
        # Log error
        error = EventError(
            payload=event_data.model_dump(),
            reason=str(e)
        )
        db.add(error)
        db.commit()
        
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error processing event: {str(e)}"
        )


# Lead capture - Public endpoint: create/update client from funnel (lead forms, quiz funnels)
UTM_KEYS = ("source", "medium", "campaign", "term", "content")


def normalize_utm(raw: Any) -> Optional[dict]:
    """Keep only the five standard UTM keys as short strings; accepts `utm_source` or `source`."""
    if not isinstance(raw, dict):
        return None
    out: dict = {}
    for key in UTM_KEYS:
        val = raw.get(key)
        if val is None:
            val = raw.get(f"utm_{key}")
        if val is None:
            continue
        text_val = str(val).strip()[:200]
        if text_val:
            out[key] = text_val
    return out or None


def _resolve_lead_utm(db: Session, org_id: UUID, lead_data: FunnelLeadIn) -> Optional[dict]:
    """
    UTM for a lead capture: explicit `utm` on the payload wins; otherwise look up
    the trackEvent session (org-scoped) by session_id, then visitor_id.
    """
    explicit = normalize_utm(lead_data.utm)
    if explicit:
        return explicit
    for column, value in ((Session.session_id, lead_data.session_id), (Session.visitor_id, lead_data.visitor_id)):
        if not value:
            continue
        try:
            row = (
                db.query(Session.utm)
                .filter(Session.org_id == org_id, column == value, Session.utm.isnot(None))
                .order_by(desc(Session.last_seen))
                .first()
            )
        except Exception as e:
            print(f"[FUNNEL LEAD] utm session lookup skipped: {e}")
            db.rollback()
            return None
        found = normalize_utm(row[0]) if row else None
        if found:
            return found
    return None


@router.post("/leads", response_model=FunnelLeadResponse, status_code=status.HTTP_201_CREATED)
def create_lead_from_funnel(
    lead_data: FunnelLeadIn,
    request: Request,
    db: Session = Depends(get_db),
):
    """
    Create or update a client from a funnel lead capture form or quiz.
    No authentication required - org_id is determined from funnel_id.
    Clients appear on the Client Board in Sweep OS.

    Dedupes by email first, then by phone (digits-normalized) within the org.
    A submission from a test page or a staging/development funnel makes a test lead.
    Shared with GHL lead intake via app.services.funnel_leads.upsert_funnel_lead.
    """
    from app.services.funnel_leads import upsert_funnel_lead

    funnel = db.query(Funnel).filter(Funnel.id == lead_data.funnel_id).first()
    if not funnel:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Funnel not found"
        )
    result = upsert_funnel_lead(
        db,
        funnel,
        lead_data,
        utm=_resolve_lead_utm(db, funnel.org_id, lead_data),
        page_host=event_host(None, request.headers.get("origin")),
    )
    return FunnelLeadResponse(
        client_id=result.client.id,
        created=result.created,
        message="Client created" if result.created else "Client updated",
    )


def _enrich_and_process_event(db: Session, event: Event, org_id: UUID):
    """Enrich event and update session tracking"""
    # Update or create session
    if event.visitor_id or event.session_id:
        session = db.query(Session).filter(
            Session.org_id == org_id,
            or_(
                Session.session_id == event.session_id,
                Session.visitor_id == event.visitor_id
            )
        ).first()
        
        if session:
            session.last_seen = datetime.utcnow()
            # Update UTM if present in metadata
            if event.event_metadata and 'utm' in event.event_metadata:
                session.utm = event.event_metadata['utm']
            # Update referrer if present in metadata (only on first event of session)
            if event.event_metadata and 'referrer' in event.event_metadata and not session.referrer:
                session.referrer = event.event_metadata['referrer']
        else:
            # Create new session
            utm = event.event_metadata.get('utm') if event.event_metadata else None
            referrer = event.event_metadata.get('referrer') if event.event_metadata else None
            session = Session(
                org_id=org_id,
                visitor_id=event.visitor_id,
                session_id=event.session_id,
                first_seen=event.occurred_at,
                last_seen=event.occurred_at,
                utm=utm,
                referrer=referrer,
                session_metadata=event.event_metadata
            )
            db.add(session)
        
        db.commit()
    
    # Try to infer funnel_id from metadata if not provided
    if not event.funnel_id and event.event_metadata:
        page_url = event.event_metadata.get('page_url') or event.event_metadata.get('url')
        if page_url:
            # Try to match by domain
            try:
                from urllib.parse import urlparse
                parsed = urlparse(page_url)
                domain = parsed.netloc
                
                funnel = db.query(Funnel).filter(
                    Funnel.org_id == org_id,
                    Funnel.domain == domain
                ).first()
                
                if funnel:
                    event.funnel_id = funnel.id
                    db.commit()
            except Exception:
                # URL parsing failed, skip
                pass


def _parse_iso_datetime(value: Optional[str]) -> Optional[datetime]:
    if not value or not isinstance(value, str):
        return None
    try:
        raw = value.strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None


def _flatten_answers(prospect: dict) -> dict:
    """Merge quiz_answers + opt_in_data into a flat dict for the Answers column."""
    out: dict = {}
    for key in ("quiz_answers", "opt_in_data"):
        block = prospect.get(key)
        if isinstance(block, dict):
            for k, v in block.items():
                if k is None:
                    continue
                label = str(k).strip()
                if not label:
                    continue
                # Prefer first non-empty; later keys don't overwrite
                if label in out:
                    continue
                out[label] = v
        elif block is not None and not isinstance(block, (dict, list)):
            out[key] = block
    # Any other simple prospect fields (excluding known structural keys)
    skip = {
        "source",
        "quiz_answers",
        "opt_in_data",
        "funnel_step_reached",
        "funnel_id",
        "captured_at",
        TEST_LEAD_KEY,
    }
    for k, v in prospect.items():
        if k in skip or not isinstance(k, str):
            continue
        if isinstance(v, (dict, list)):
            continue
        if k not in out and v is not None and str(v).strip() != "":
            out[k] = v
    return out


@router.get("/{funnel_id}/leads", response_model=FunnelLeadListResponse)
def list_funnel_leads(
    funnel_id: UUID,
    limit: int = Query(200, ge=1, le=1000),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """
    List pipeline clients associated with this funnel.

    Same ``clients`` table as the pipeline board — filtered to people who came
    in via this funnel (``meta.prospect.funnel_id`` and/or digest queue links).
    ``lifecycle_state`` is the live pipeline column.
    """
    from app.services.funnel_lead_notifications import (
        ensure_funnel_lead_notifications_schema,
        table_exists,
    )
    from app.models.funnel_lead_notification import FunnelLeadNotification

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)

    funnel = db.query(Funnel).filter(
        Funnel.id == funnel_id,
        Funnel.org_id == org_id,
    ).first()
    if not funnel:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Funnel not found",
        )

    funnel_id_str = str(funnel_id)
    client_ids: set = set()

    # 1) Clients stamped with this funnel on prospect meta (canonical filter).
    # Use JSON path ops (meta is JSON) — avoid CAST(... AS jsonb) which can abort
    # the whole statement on a single bad row.
    try:
        stamped = db.execute(
            text(
                """
                SELECT id FROM clients
                WHERE org_id = :org_id
                  AND meta IS NOT NULL
                  AND (meta -> 'prospect' ->> 'funnel_id') = :funnel_id_str
                """
            ),
            {"org_id": str(org_id), "funnel_id_str": funnel_id_str},
        ).fetchall()
        for row in stamped:
            client_ids.add(row[0])
    except Exception as e:
        # Never leave the request session in an aborted transaction
        print(f"[FUNNEL LEADS] prospect filter failed: {e}")
        try:
            db.rollback()
        except Exception:
            pass

    # 2) Also include clients linked via digest queue (historical captures)
    notif_by_client: dict = {}
    if not table_exists(db, "funnel_lead_notifications"):
        ensure_funnel_lead_notifications_schema(db)

    if table_exists(db, "funnel_lead_notifications"):
        try:
            notif_rows = (
                db.query(FunnelLeadNotification)
                .filter(
                    FunnelLeadNotification.org_id == org_id,
                    FunnelLeadNotification.funnel_id == funnel_id,
                    FunnelLeadNotification.client_id.isnot(None),
                )
                .order_by(desc(FunnelLeadNotification.created_at))
                .all()
            )
            for n in notif_rows:
                if n.client_id is None:
                    continue
                client_ids.add(n.client_id)
                key = str(n.client_id)
                if key not in notif_by_client:
                    notif_by_client[key] = n
        except Exception as e:
            print(f"[FUNNEL LEADS] notification client lookup skipped: {e}")
            try:
                db.rollback()
            except Exception:
                pass

    if not client_ids:
        return FunnelLeadListResponse(funnel_id=funnel_id, total=0, leads=[])

    try:
        clients = (
            db.query(Client)
            .filter(Client.org_id == org_id, Client.id.in_(list(client_ids)))
            .all()
        )
    except Exception as e:
        print(f"[FUNNEL LEADS] client load failed: {e}")
        try:
            db.rollback()
        except Exception:
            pass
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to load funnel leads",
        )

    leads: List[FunnelLeadListItem] = []
    for c in clients:
        meta = c.meta if isinstance(c.meta, dict) else {}
        prospect = meta.get("prospect") if isinstance(meta.get("prospect"), dict) else {}
        first = (c.first_name or "").strip() or None
        last = (c.last_name or "").strip() or None
        name_parts = [p for p in (first, last) if p]
        name = " ".join(name_parts) if name_parts else None
        captured = _parse_iso_datetime(prospect.get("captured_at"))
        lifecycle = None
        if c.lifecycle_state is not None:
            lifecycle = getattr(c.lifecycle_state, "value", str(c.lifecycle_state))

        notif = notif_by_client.get(str(c.id))
        is_new = bool(notif.is_new_client) if notif is not None else None
        source = (prospect.get("source") or None) or (notif.source if notif else None)
        step = (prospect.get("funnel_step_reached") or None) or (
            notif.funnel_step_reached if notif else None
        )
        if not captured and notif and notif.created_at:
            ca = notif.created_at
            captured = ca.replace(tzinfo=timezone.utc) if ca.tzinfo is None else ca
        if not captured and c.created_at:
            ca = c.created_at
            captured = ca.replace(tzinfo=timezone.utc) if ca.tzinfo is None else ca

        leads.append(
            FunnelLeadListItem(
                id=str(c.id),
                client_id=c.id,
                first_name=first,
                last_name=last,
                name=name,
                email=(c.email or "").strip() or None,
                phone=(c.phone or "").strip() or None,
                instagram=(c.instagram or "").strip() or None,
                source=source,
                funnel_step_reached=step,
                lifecycle_state=lifecycle,
                is_new_client=is_new,
                is_test=prospect.get(TEST_LEAD_KEY) is True,
                captured_at=captured,
                answers=_flatten_answers(prospect),
            )
        )

    leads.sort(
        key=lambda x: x.captured_at or datetime.min.replace(tzinfo=timezone.utc),
        reverse=True,
    )
    leads = leads[:limit]
    return FunnelLeadListResponse(
        funnel_id=funnel_id,
        total=len(leads),
        leads=leads,
    )


@router.delete("/{funnel_id}/leads/{lead_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_funnel_lead(
    funnel_id: UUID,
    lead_id: UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """
    Remove a lead from this funnel's Leads tab.

    Clears prospect association on the client (if present) and deletes matching
    funnel_lead_notifications rows. Does not delete the client from the pipeline.
    """
    org_id = getattr(current_user, "selected_org_id", current_user.org_id)

    funnel = db.query(Funnel).filter(
        Funnel.id == funnel_id,
        Funnel.org_id == org_id,
    ).first()
    if not funnel:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Funnel not found",
        )

    from app.models.funnel_lead_notification import FunnelLeadNotification
    from app.services.funnel_lead_notifications import (
        ensure_funnel_lead_notifications_schema,
        table_exists,
    )

    if not table_exists(db, "funnel_lead_notifications"):
        ensure_funnel_lead_notifications_schema(db)

    removed = False
    funnel_id_str = str(funnel_id)

    def _clear_prospect_for_funnel(c: Client) -> bool:
        meta = c.meta if isinstance(c.meta, dict) else {}
        prospect = meta.get("prospect") if isinstance(meta.get("prospect"), dict) else None
        if not prospect or str(prospect.get("funnel_id") or "") != funnel_id_str:
            return False
        meta = {k: v for k, v in meta.items() if k != "prospect"}
        if prospect.get(TEST_LEAD_KEY) is True:
            # Without the marker, a removed test lead would start counting as a real one.
            meta["prospect"] = {TEST_LEAD_KEY: True}
        c.meta = meta if meta else None
        flag_modified(c, "meta")
        c.updated_at = datetime.utcnow()
        return True

    client = (
        db.query(Client)
        .filter(Client.id == lead_id, Client.org_id == org_id)
        .first()
    )
    if client:
        cleared = _clear_prospect_for_funnel(client)
        deleted_n = (
            db.query(FunnelLeadNotification)
            .filter(
                FunnelLeadNotification.org_id == org_id,
                FunnelLeadNotification.funnel_id == funnel_id,
                FunnelLeadNotification.client_id == client.id,
            )
            .delete(synchronize_session=False)
        )
        if cleared or deleted_n:
            removed = True

    notif = (
        db.query(FunnelLeadNotification)
        .filter(
            FunnelLeadNotification.id == lead_id,
            FunnelLeadNotification.org_id == org_id,
            FunnelLeadNotification.funnel_id == funnel_id,
        )
        .first()
    )
    if notif:
        # If notification points at a client, also clear that client's prospect for this funnel
        if notif.client_id and (client is None or client.id != notif.client_id):
            linked = (
                db.query(Client)
                .filter(Client.id == notif.client_id, Client.org_id == org_id)
                .first()
            )
            if linked:
                _clear_prospect_for_funnel(linked)
        db.delete(notif)
        removed = True

    if not removed:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Lead not found for this funnel",
        )

    db.commit()
    return None


# Analytics & Health
@router.get("/{funnel_id}/health", response_model=FunnelHealth)
def get_funnel_health(
    funnel_id: UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """Get funnel health metrics"""
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    # Verify funnel exists
    funnel = db.query(Funnel).filter(
        Funnel.id == funnel_id,
        Funnel.org_id == org_id
    ).first()
    
    if not funnel:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Funnel not found"
        )
    
    # Get last event time - use received_at (server timestamp) for accuracy
    # This is more reliable than occurred_at which depends on client clock
    last_event = db.query(Event).filter(
        Event.funnel_id == funnel_id,
        Event.org_id == org_id,
    ).order_by(desc(Event.received_at)).first()
    
    # Use received_at for last event time (when we actually received it)
    # Fall back to occurred_at if received_at is not set (backward compatibility)
    # Ensure timezone-aware datetime for proper serialization
    if last_event:
        if last_event.received_at:
            last_event_at = last_event.received_at
        elif last_event.occurred_at:
            last_event_at = last_event.occurred_at
        else:
            last_event_at = None
        
        # Ensure timezone-aware (UTC) for proper JSON serialization
        # FastAPI/Pydantic will serialize timezone-aware datetimes correctly
        if last_event_at and last_event_at.tzinfo is None:
            # If naive datetime, assume it's UTC and make it timezone-aware
            last_event_at = last_event_at.replace(tzinfo=timezone.utc)
    else:
        last_event_at = None
    
    # Calculate events per minute (last 60 minutes)
    # Use received_at for accurate server-side timing
    now = datetime.utcnow()
    one_hour_ago = now - timedelta(hours=1)
    
    # Get events in the last hour using received_at
    events_in_last_hour = db.query(Event).filter(
        Event.funnel_id == funnel_id,
        Event.org_id == org_id,
        Event.received_at >= one_hour_ago,
        real_events(),
    ).all()
    
    events_count = len(events_in_last_hour)
    
    # Calculate events per minute based on actual time span
    if events_count > 0:
        # Get the oldest and newest event times in the last hour
        event_times = [
            evt.received_at if evt.received_at else evt.occurred_at 
            for evt in events_in_last_hour
            if evt.received_at or evt.occurred_at
        ]
        
        if event_times:
            oldest_event_time = min(event_times)
            newest_event_time = max(event_times)
            
            # Calculate time difference in minutes
            time_diff_seconds = (newest_event_time - oldest_event_time).total_seconds()
            time_diff_minutes = time_diff_seconds / 60.0
            
            # If all events happened in less than 1 minute, calculate rate based on time since oldest event
            # Otherwise use the actual time span between oldest and newest
            if time_diff_minutes < 1.0:
                # Use time since oldest event to now, but cap at 60 minutes
                time_since_oldest = (now - oldest_event_time).total_seconds() / 60.0
                time_since_oldest = min(time_since_oldest, 60.0)  # Cap at 60 minutes
                if time_since_oldest > 0:
                    events_per_minute = events_count / time_since_oldest
                else:
                    events_per_minute = float(events_count)  # All events in same instant
            else:
                # Use actual time span between events
                events_per_minute = events_count / time_diff_minutes
        else:
            events_per_minute = 0.0
    else:
        events_per_minute = 0.0
    
    # Error count last 24 hours - filter by org_id for multi-tenant isolation
    one_day_ago = datetime.utcnow() - timedelta(days=1)
    # Note: EventError doesn't have org_id, but we can filter by funnel_id if we track it
    # For now, we'll get all errors and filter by checking if the payload contains the funnel_id
    # This is a limitation - ideally EventError should have org_id and funnel_id
    all_errors = db.query(EventError).filter(
        EventError.created_at >= one_day_ago
    ).all()
    
    # Filter errors that belong to this funnel (check payload for funnel_id)
    error_count = 0
    funnel_id_str = str(funnel_id)
    for error in all_errors:
        if error.payload and isinstance(error.payload, dict):
            # Check if error payload contains this funnel_id
            payload_funnel_id = error.payload.get('funnel_id')
            if payload_funnel_id and str(payload_funnel_id) == funnel_id_str:
                error_count += 1
    
    # Total events - count all events for this funnel
    total_events = db.query(func.count(Event.id)).filter(
        Event.funnel_id == funnel_id,
        Event.org_id == org_id,
        real_events(),
    ).scalar() or 0
    
    return FunnelHealth(
        funnel_id=funnel_id,
        last_event_at=last_event_at,
        events_per_minute=events_per_minute,
        error_count_last_24h=error_count,
        total_events=total_events
    )


def _pct(n: int, d: Optional[int]) -> Optional[float]:
    return (n / d) * 100.0 if d else None


def build_step_counts(steps: List[Any], totals: dict) -> List[StepCount]:
    """Ordered steps + {event_name: (events, unique_visitors)} → StepCount rows.

    Video/VSL snippet events (play, pause, % milestones, heartbeat, complete) are omitted — those are dashboard KPIs, not funnel steps. Rates compare each remaining step with the previous one: `conversion_rate` on raw events
    (unchanged contract), `unique_conversion_rate` on distinct visitors.
    """
    out: List[StepCount] = []
    prev_events: Optional[int] = None
    prev_uniques: Optional[int] = None
    for step in steps:
        if is_video_tracking_event_name(getattr(step, "event_name", None)):
            continue
        events, uniques = totals.get(step.event_name, (0, 0))
        out.append(StepCount(
            step_order=step.step_order,
            label=step.label,
            event_name=step.event_name,
            count=events,
            conversion_rate=_pct(events, prev_events),
            unique_visitors=uniques,
            unique_conversion_rate=_pct(uniques, prev_uniques),
        ))
        prev_events, prev_uniques = events, uniques
    return out


@router.get("/{funnel_id}/analytics", response_model=FunnelAnalytics)
def get_funnel_analytics(
    funnel_id: UUID,
    range_days: int = Query(30, alias="range", ge=1, le=365),
    start: Optional[str] = Query(None, description="Inclusive org-local YYYY-MM-DD; with `end`, overrides range."),
    end: Optional[str] = Query(None),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """Get funnel analytics: step counts, conversion rates, bookings, revenue"""
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    # Verify funnel exists
    funnel = db.query(Funnel).filter(
        Funnel.id == funnel_id,
        Funnel.org_id == org_id
    ).first()
    
    if not funnel:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Funnel not found"
        )
    
    # Get steps
    steps = db.query(FunnelStep).filter(
        FunnelStep.funnel_id == funnel_id,
        FunnelStep.org_id == org_id
    ).order_by(asc(FunnelStep.step_order)).all()
    
    # Calculate date range (explicit start/end from the shared date-range filter wins)
    from app.services.date_window import explicit_window, org_tz

    window = explicit_window(db, org_id, start, end)
    if window is not None:
        start_date, end_date = window
    else:
        end_date = datetime.utcnow()
        start_date = end_date - timedelta(days=range_days)
    # Step counts, conversions and the source tables start at the last step change; bookings
    # and revenue don't depend on the step list, so they keep the full range.
    steps_from = steps_window_start(funnel, start_date)
    note, before_change = steps_note(funnel, start_date, end_date, org_tz(db, org_id))
    reset_info = {
        "steps_changed_at": funnel.steps_changed_at,
        "steps_note": note,
        "range_before_steps_change": before_change,
        "hidden_test_events": hidden_test_event_count(db, org_id, funnel_id, start_date, end_date),
    }

    if not steps:
        return FunnelAnalytics(
            funnel_id=funnel_id,
            range_days=range_days,
            step_counts=[],
            total_visitors=0,
            total_conversions=0,
            overall_conversion_rate=0.0,
            bookings=0,
            revenue_cents=0,
            top_utm_sources=[],
            top_referrers=[],
            **reset_info,
        )
    
    # Get step counts: one grouped query instead of one per step
    totals_rows = db.query(
        Event.event_name,
        func.count(Event.id),
        func.count(func.distinct(Event.visitor_id)),
    ).filter(
        Event.funnel_id == funnel_id,
        Event.org_id == org_id,
        Event.event_name.in_({s.event_name for s in steps}),
        Event.occurred_at >= steps_from,
        Event.occurred_at <= end_date,
        real_events(),
    ).group_by(Event.event_name).all()
    step_counts = build_step_counts(
        steps, {name: (int(events), int(uniques)) for name, events, uniques in totals_rows}
    )

    # Get total unique visitors (visitors who triggered the first step)
    first_step = steps[0] if steps else None
    total_visitors = 0
    if first_step:
        total_visitors = db.query(func.count(func.distinct(Event.visitor_id))).filter(
            Event.funnel_id == funnel_id,
            Event.org_id == org_id,
            Event.event_name == first_step.event_name,
            Event.occurred_at >= steps_from,
            Event.occurred_at <= end_date,
            real_events(),
            Event.visitor_id.isnot(None)
        ).scalar() or 0
    
    # Get conversions (unique visitors who triggered the last step)
    if steps:
        last_step = steps[-1]
        # Count unique visitors who converted (triggered last step)
        total_conversions = db.query(func.count(func.distinct(Event.visitor_id))).filter(
            Event.funnel_id == funnel_id,
            Event.org_id == org_id,
            Event.event_name == last_step.event_name,
            Event.occurred_at >= steps_from,
            Event.occurred_at <= end_date,
            real_events(),
            Event.visitor_id.isnot(None)
        ).scalar() or 0
    else:
        total_conversions = 0
    
    # Calculate overall conversion rate based on unique visitors
    overall_conversion_rate = 0.0
    if total_visitors > 0:
        overall_conversion_rate = (total_conversions / total_visitors) * 100.0
    
    # Get bookings and revenue from events with payment_succeeded
    bookings = db.query(func.count(Event.id)).filter(
        Event.funnel_id == funnel_id,
        Event.org_id == org_id,
        Event.event_name == "payment_succeeded",
        Event.occurred_at >= start_date,
        Event.occurred_at <= end_date,
        real_events(),
    ).scalar() or 0
    
    # Revenue from metadata — aggregate in SQL (avoid loading every payment row into Python).
    revenue_row = db.execute(
        text(
            """
            SELECT COALESCE(SUM((event_metadata::jsonb->>'amount_cents')::bigint), 0)
            FROM events
            WHERE funnel_id = CAST(:fid AS uuid)
              AND org_id = CAST(:oid AS uuid)
              AND event_name = 'payment_succeeded'
              AND occurred_at >= :start
              AND occurred_at <= :end
              AND is_test IS NOT TRUE
              AND event_metadata IS NOT NULL
              AND (event_metadata::jsonb ? 'amount_cents')
            """
        ),
        {
            "fid": str(funnel_id),
            "oid": str(org_id),
            "start": start_date,
            "end": end_date,
        },
    ).scalar()
    revenue_cents = int(revenue_row or 0)
    
    # Aggregate UTM sources
    # Get all events in range with sessions
    events_with_sessions = (
        db.query(Event, Session)
        .join(
            Session,
            and_(
                Event.session_id == Session.session_id,
                Event.org_id == Session.org_id,
            ),
        )
        .filter(
            Event.funnel_id == funnel_id,
            Event.org_id == org_id,
            Event.occurred_at >= steps_from,
            Event.occurred_at <= end_date,
            real_events(),
            Session.utm.isnot(None),
        )
        .yield_per(2000)
    )
    
    # Aggregate UTM sources
    # Track unique visitors per source for conversion calculation
    utm_source_visitors = {}  # {source: set(visitor_ids)}
    utm_source_converted_visitors = {}  # {source: set(visitor_ids)}
    utm_source_stats = {}
    
    for event, session in events_with_sessions:
        if session.utm and 'source' in session.utm and event.visitor_id:
            source = session.utm['source']
            if source not in utm_source_stats:
                utm_source_stats[source] = {'count': 0, 'conversions': 0, 'revenue_cents': 0}
                utm_source_visitors[source] = set()
                utm_source_converted_visitors[source] = set()
            
            utm_source_stats[source]['count'] += 1
            utm_source_visitors[source].add(event.visitor_id)
            
            # Check if this is a conversion (last step) - track unique visitors
            if steps and event.event_name == steps[-1].event_name:
                utm_source_converted_visitors[source].add(event.visitor_id)
            
            # Add revenue if payment succeeded
            if event.event_name == "payment_succeeded" and event.event_metadata and 'amount_cents' in event.event_metadata:
                utm_source_stats[source]['revenue_cents'] += int(event.event_metadata['amount_cents'])
    
    # Update conversions to use unique visitors and add unique visitor count
    for source in utm_source_stats:
        utm_source_stats[source]['conversions'] = len(utm_source_converted_visitors.get(source, set()))
        utm_source_stats[source]['unique_visitors'] = len(utm_source_visitors.get(source, set()))
    
    # Convert to list and sort by unique visitors
    top_utm_sources = [
        UTMSourceStats(
            source=source,
            count=stats['count'],
            unique_visitors=stats['unique_visitors'],
            conversions=stats['conversions'],
            revenue_cents=stats['revenue_cents']
        )
        for source, stats in sorted(utm_source_stats.items(), key=lambda x: x[1]['unique_visitors'], reverse=True)[:10]
    ]
    
    # Aggregate referrers
    events_with_referrers = (
        db.query(Event, Session)
        .join(
            Session,
            and_(
                Event.session_id == Session.session_id,
                Event.org_id == Session.org_id,
            ),
        )
        .filter(
            Event.funnel_id == funnel_id,
            Event.org_id == org_id,
            Event.occurred_at >= steps_from,
            Event.occurred_at <= end_date,
            real_events(),
            Session.referrer.isnot(None),
        )
        .yield_per(2000)
    )
    
    # Track unique visitors per referrer for conversion calculation
    referrer_visitors = {}  # {referrer: set(visitor_ids)}
    referrer_converted_visitors = {}  # {referrer: set(visitor_ids)}
    referrer_stats = {}
    
    for event, session in events_with_referrers:
        if session.referrer and event.visitor_id:
            # Normalize referrer (remove protocol, trailing slash)
            referrer = re.sub(r'^https?://', '', session.referrer)
            referrer = referrer.rstrip('/')
            if not referrer:
                referrer = "Direct"
            
            if referrer not in referrer_stats:
                referrer_stats[referrer] = {'count': 0, 'conversions': 0, 'revenue_cents': 0}
                referrer_visitors[referrer] = set()
                referrer_converted_visitors[referrer] = set()
            
            referrer_stats[referrer]['count'] += 1
            referrer_visitors[referrer].add(event.visitor_id)
            
            # Check if this is a conversion (last step) - track unique visitors
            if steps and event.event_name == steps[-1].event_name:
                referrer_converted_visitors[referrer].add(event.visitor_id)
            
            # Add revenue if payment succeeded
            if event.event_name == "payment_succeeded" and event.event_metadata and 'amount_cents' in event.event_metadata:
                referrer_stats[referrer]['revenue_cents'] += int(event.event_metadata['amount_cents'])
    
    # Update conversions to use unique visitors and add unique visitor count
    for referrer in referrer_stats:
        referrer_stats[referrer]['conversions'] = len(referrer_converted_visitors.get(referrer, set()))
        referrer_stats[referrer]['unique_visitors'] = len(referrer_visitors.get(referrer, set()))
    
    # Convert to list and sort by unique visitors
    top_referrers = [
        ReferrerStats(
            referrer=ref,
            count=stats['count'],
            unique_visitors=stats['unique_visitors'],
            conversions=stats['conversions'],
            revenue_cents=stats['revenue_cents']
        )
        for ref, stats in sorted(referrer_stats.items(), key=lambda x: x[1]['unique_visitors'], reverse=True)[:10]
    ]
    
    return FunnelAnalytics(
        funnel_id=funnel_id,
        range_days=range_days,
        step_counts=step_counts,
        total_visitors=total_visitors,
        total_conversions=total_conversions,
        overall_conversion_rate=overall_conversion_rate,
        bookings=bookings,
        revenue_cents=revenue_cents,
        top_utm_sources=top_utm_sources,
        top_referrers=top_referrers,
        **reset_info,
    )


# Event Explorer
@router.get("/events")
def explore_events(
    request: Request,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """Explore events with filters"""
    try:
        # Manually parse query parameters to avoid FastAPI validation issues
        query_params = request.query_params
        
        funnel_id = query_params.get("funnel_id")
        event_name = query_params.get("event_name")
        visitor_id = query_params.get("visitor_id")
        start_date = query_params.get("start_date")
        end_date = query_params.get("end_date")
        limit_str = query_params.get("limit", "50")
        offset_str = query_params.get("offset", "0")
        
        # Convert limit and offset to int with defaults
        try:
            limit_int = int(limit_str) if limit_str else 50
            if limit_int < 1 or limit_int > 200:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"limit must be between 1 and 200, got {limit_int}"
                )
        except (ValueError, TypeError):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Invalid limit format: {limit_str}. Must be an integer."
            )
        
        try:
            offset_int = int(offset_str) if offset_str else 0
            if offset_int < 0:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"offset must be >= 0, got {offset_int}"
                )
        except (ValueError, TypeError):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Invalid offset format: {offset_str}. Must be an integer."
            )
        
        # Get selected org_id from user object (set by get_current_user)
        org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
        
        # Build query
        query = db.query(Event).filter(Event.org_id == org_id)
        
        # Convert funnel_id string to UUID if provided
        funnel_uuid = None
        if funnel_id:
            try:
                funnel_uuid = UUID(funnel_id)
                query = query.filter(Event.funnel_id == funnel_uuid)
            except (ValueError, TypeError):
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Invalid funnel_id format: {funnel_id}"
                )
        
        if event_name:
            query = query.filter(Event.event_name == event_name)
        
        if visitor_id:
            query = query.filter(Event.visitor_id == visitor_id)
        
        # Parse datetime strings if provided
        if start_date:
            try:
                # Try parsing ISO format datetime string
                if isinstance(start_date, str):
                    start_datetime = datetime.fromisoformat(start_date.replace('Z', '+00:00'))
                else:
                    start_datetime = start_date
                query = query.filter(Event.occurred_at >= start_datetime)
            except (ValueError, AttributeError) as e:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Invalid start_date format: {start_date}. Use ISO 8601 format. Error: {str(e)}"
                )
        
        if end_date:
            try:
                # Try parsing ISO format datetime string
                if isinstance(end_date, str):
                    end_datetime = datetime.fromisoformat(end_date.replace('Z', '+00:00'))
                else:
                    end_datetime = end_date
                query = query.filter(Event.occurred_at <= end_datetime)
            except (ValueError, AttributeError) as e:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Invalid end_date format: {end_date}. Use ISO 8601 format. Error: {str(e)}"
                )
        
        events = query.order_by(desc(Event.occurred_at)).offset(offset_int).limit(limit_int).all()
        
        # Convert to dict for JSON serialization
        result = []
        for event in events:
            # Get session data for UTM/referrer if available
            utm_data = None
            referrer_data = None
            if event.session_id:
                session = db.query(Session).filter(
                    Session.org_id == org_id,
                    Session.session_id == event.session_id
                ).first()
                if session:
                    utm_data = session.utm
                    referrer_data = session.referrer
            
            result.append({
                "id": str(event.id),
                "funnel_id": str(event.funnel_id) if event.funnel_id else None,
                "client_id": str(event.client_id) if event.client_id else None,
                "event_name": event.event_name,
                "visitor_id": event.visitor_id,
                "session_id": event.session_id,
                "metadata": event.event_metadata,
                "utm": utm_data,  # UTM parameters from session
                "referrer": referrer_data,  # Referrer from session
                "is_test": bool(event.is_test),
                "occurred_at": event.occurred_at.isoformat() if event.occurred_at else None,
                "received_at": event.received_at.isoformat() if event.received_at else None
            })
        
        return result
    except HTTPException:
        raise
    except Exception as e:
        # Log the error for debugging
        import traceback
        print(f"Error in explore_events: {str(e)}")
        print(traceback.format_exc())
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Internal server error: {str(e)}"
        )


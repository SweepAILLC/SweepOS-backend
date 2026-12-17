"""Sales Dashboard: cash attributed to each rep and the commission it earns.

GET  /sales-commissions                      per-rep cash, rates and payout for a date range
GET  /sales-commissions/credit                who closed / set one deal, plus its DM activity (admins)
PUT  /sales-commissions/credit                fix who closed / set one deal (admins)
GET  /sales-commissions/profiles              per-rep profiles: cash, payout and closer scorecard
GET  /sales-commissions/lines                 the payments behind one rep's numbers
GET  /sales-commissions/rates/{user_id}       a rep's rate history
PUT  /sales-commissions/rates/{user_id}       set a rep's setter % / closer % (admins only)

Admins/owners see every rep and org totals. Members see only themselves.
See docs/features/SALES_COMMISSIONS_PRD.md.
"""
from __future__ import annotations

import uuid
from datetime import date, datetime, timedelta
from typing import Annotated, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, Field, StringConstraints
from sqlalchemy.orm import Session

from app.api.deps import check_tab_access, get_current_user, get_db
from app.models.rep_commission_rate import ALL_HISTORY
from app.models.user import User
from app.services import sales_commissions as sc
from app.services.date_window import org_tz, parse_ymd, window_from_dates
from app.services.org_members import list_org_member_options
from app.services.org_user_context import user_can_manage_org_integrations

router = APIRouter()


def _org_id(user: User) -> uuid.UUID:
    raw = getattr(user, "selected_org_id", None) or user.org_id
    return raw if isinstance(raw, uuid.UUID) else uuid.UUID(str(raw))


def _require_tab(db: Session, user: User) -> None:
    # Same gate as the Sales Dashboard it lives on.
    if not check_tab_access("call_library", user, db):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Sales Data is not enabled for your organization.")


def _window(db: Session, org_id: uuid.UUID, start: Optional[str], end: Optional[str]):
    tz = org_tz(db, org_id)
    end_d = parse_ymd(end, "end") or datetime.now(tz).date()
    start_d = parse_ymd(start, "start")
    if start is None and end is None:
        start_d = end_d - timedelta(days=89)  # dashboard default: last 90 days
    lo, hi = window_from_dates(start_d, end_d, tz)
    return start_d, end_d, lo, hi, tz


def _raise(e: sc.CommissionError):
    raise HTTPException(status_code=e.status_code, detail=e.detail)


@router.get("")
def get_commissions(
    start: Optional[str] = Query(None, max_length=10, description="Inclusive org-local YYYY-MM-DD; omit for all history up to end."),
    end: Optional[str] = Query(None, max_length=10, description="Inclusive org-local YYYY-MM-DD; defaults to today."),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    _require_tab(db, current_user)
    org_id = _org_id(current_user)
    start_d, end_d, lo, hi, tz = _window(db, org_id, start, end)
    return sc.summarize(
        db,
        org_id,
        start=start_d,
        end=end_d,
        lo=lo,
        hi=hi,
        tz=tz,
        viewer_id=current_user.id,
        is_admin=user_can_manage_org_integrations(current_user, db),
    )


@router.get("/profiles")
def get_rep_profiles(
    start: Optional[str] = Query(None, max_length=10),
    end: Optional[str] = Query(None, max_length=10),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Rep Management tab: each rep's cash attributed, payout and closer scorecard."""
    _require_tab(db, current_user)
    org_id = _org_id(current_user)
    start_d, end_d, lo, hi, tz = _window(db, org_id, start, end)
    return sc.rep_profiles(
        db, org_id, start=start_d, end=end_d, lo=lo, hi=hi, tz=tz,
        viewer_id=current_user.id, is_admin=user_can_manage_org_integrations(current_user, db),
    )


def _self_or_admin(db: Session, user: User, rep_user_id: uuid.UUID) -> None:
    if rep_user_id != user.id and not user_can_manage_org_integrations(user, db):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="You can only see your own commission.")


@router.get("/lines")
def get_commission_lines(
    rep_user_id: uuid.UUID,
    start: Optional[str] = Query(None, max_length=10),
    end: Optional[str] = Query(None, max_length=10),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    _require_tab(db, current_user)
    _self_or_admin(db, current_user, rep_user_id)
    org_id = _org_id(current_user)
    _, end_d, lo, hi, tz = _window(db, org_id, start, end)
    return sc.lines_for_rep(db, org_id, rep_user_id, lo=lo, hi=hi, end=end_d, tz=tz)


def _history(db: Session, org_id: uuid.UUID, user_id: uuid.UUID) -> dict:
    book = sc.RateBook.load(db, org_id)
    return {
        "rep_user_id": str(user_id),
        "history": [
            {
                "effective_from": None if r.effective_from == ALL_HISTORY else r.effective_from.isoformat(),
                "setter_pct": float(r.setter_pct),
                "closer_pct": float(r.closer_pct),
            }
            for r in reversed(book.history(user_id))
        ],
    }


@router.get("/rates/{user_id}")
def get_rate_history(
    user_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    _require_tab(db, current_user)
    _self_or_admin(db, current_user, user_id)
    return _history(db, _org_id(current_user), user_id)


class RateBody(BaseModel):
    # Strings or numbers; validated to 0–100 with two decimals in the service.
    setter_pct: float | Annotated[str, StringConstraints(max_length=12)] = Field(...)
    closer_pct: float | Annotated[str, StringConstraints(max_length=12)] = Field(...)
    effective_from: Optional[date] = None
    all_history: bool = False


@router.put("/rates/{user_id}")
def put_rate(
    user_id: uuid.UUID,
    body: RateBody,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    _require_tab(db, current_user)
    if not user_can_manage_org_integrations(current_user, db):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Only an admin can change commission rates.")
    org_id = _org_id(current_user)
    if not any(opt.id == str(user_id) for opt in list_org_member_options(db, org_id)):
        raise HTTPException(status_code=422, detail="That person is not a member of this organization.")
    try:
        sc.set_rate(
            db,
            org_id,
            user_id,
            setter_pct=body.setter_pct,
            closer_pct=body.closer_pct,
            effective_from=body.effective_from,
            all_history=body.all_history,
            actor_id=current_user.id,
            today=datetime.now(org_tz(db, org_id)).date(),
        )
    except sc.CommissionError as e:
        _raise(e)
    return _history(db, org_id, user_id)


# --- Fix credit (who closed / who set a deal) ---------------------------------------------------

_WHO = r"^(none|ai|[0-9a-fA-F-]{36})$"


class CreditBody(BaseModel):
    """Leave a role out to keep it. "none" clears it; the setter also takes "ai" (the AI setter)."""

    closer: Optional[Annotated[str, StringConstraints(pattern=_WHO, max_length=36)]] = None
    setter: Optional[Annotated[str, StringConstraints(pattern=_WHO, max_length=36)]] = None
    note: Optional[Annotated[str, StringConstraints(max_length=500)]] = None


def _who(raw: Optional[str], *, allow_ai: bool):
    from app.services.sales_credit import UNSET

    if raw is None:
        return UNSET
    if raw == "none":
        return None
    if raw == "ai":
        if not allow_ai:
            raise HTTPException(status_code=422, detail="Only the setter can be the AI setter.")
        return "ai"
    try:
        return uuid.UUID(raw)
    except ValueError:
        raise HTTPException(status_code=422, detail="Pick someone on your team.")


def _require_admin(db: Session, user: User) -> None:
    _require_tab(db, user)
    if not user_can_manage_org_integrations(user, db):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Only an admin can change deal credit.")


@router.get("/credit")
def get_credit(
    client_id: uuid.UUID,
    close_day: date,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Who closed and set one deal, the Instagram (SWEEP Setter) activity behind it, and the
    setter the rules would pick. Admins only."""
    from app.services import sales_credit as cr

    _require_admin(db, current_user)
    try:
        return cr.get_credit(db, _org_id(current_user), client_id, close_day)
    except cr.CreditError as e:
        raise HTTPException(status_code=e.status_code, detail=e.detail)


@router.put("/credit")
def put_credit(
    client_id: uuid.UUID,
    close_day: date,
    body: CreditBody,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Fix who closed and/or set one deal. Every payment from that deal moves with it."""
    from app.services import sales_credit as cr

    _require_admin(db, current_user)
    try:
        return cr.fix_credit(
            db,
            _org_id(current_user),
            client_id,
            close_day,
            actor_id=current_user.id,
            closer=_who(body.closer, allow_ai=False),
            setter=_who(body.setter, allow_ai=True),
            note=body.note,
        )
    except cr.CreditError as e:
        raise HTTPException(status_code=e.status_code, detail=e.detail)

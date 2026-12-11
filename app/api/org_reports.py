"""Weekly AI org report: settings, a test send, and the latest report.

The active org comes from `selected_org_id`. Any member can read the settings (the
Notifications card shows them); only admins/owners change them, send a test, or read
the latest report, which lists leads with their contact details.
"""
from __future__ import annotations

from datetime import date, datetime
from typing import Any, Dict, Optional
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.api.deps import get_current_user
from app.core.rate_limit import rate_limit
from app.db.session import get_db
from app.models.org_report import OrgReport
from app.models.organization import Organization
from app.models.user import User

router = APIRouter()


def _org_id(user: User) -> UUID:
    return getattr(user, "selected_org_id", None) or user.org_id


def _require_admin(db: Session, user: User, org_id: UUID) -> Organization:
    from app.api.organizations import _require_org_admin

    _require_org_admin(db, user, org_id)
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if org is None:
        raise HTTPException(status_code=404, detail="Organization not found")
    return org


class ReportSettings(BaseModel):
    enabled: bool
    weekday: int = Field(ge=0, le=6)
    send_hour: int = Field(ge=0, le=23)
    timezone: str = "UTC"
    last_sent_at: Optional[datetime] = None
    last_period_start: Optional[date] = None
    last_period_end: Optional[date] = None
    last_status: Optional[str] = None


class ReportSettingsPatch(BaseModel):
    enabled: Optional[bool] = None
    weekday: Optional[int] = Field(default=None, ge=0, le=6)
    send_hour: Optional[int] = Field(default=None, ge=0, le=23)


class LatestReport(BaseModel):
    period_start: date
    period_end: date
    status: str
    ai_used: bool
    subject: Optional[str] = None
    html: Optional[str] = None
    sent_at: Optional[datetime] = None
    created_at: datetime


def _latest(db: Session, org_id: UUID) -> Optional[OrgReport]:
    return (db.query(OrgReport)
            .filter(OrgReport.org_id == org_id, OrgReport.status != "pending")
            .order_by(OrgReport.period_start.desc()).first())


def _settings_out(db: Session, org: Organization) -> ReportSettings:
    from app.services.org_report import get_settings

    last = _latest(db, org.id)
    return ReportSettings(
        **get_settings(org),
        timezone=org.timezone or "UTC",
        last_sent_at=last.sent_at if last else None,
        last_period_start=last.period_start if last else None,
        last_period_end=last.period_end if last else None,
        last_status=last.status if last else None,
    )


@router.get("/settings", response_model=ReportSettings)
def get_report_settings(db: Session = Depends(get_db), current_user: User = Depends(get_current_user)):
    org = db.query(Organization).filter(Organization.id == _org_id(current_user)).first()
    if org is None:
        raise HTTPException(status_code=404, detail="Organization not found")
    return _settings_out(db, org)


@router.patch("/settings", response_model=ReportSettings)
def update_report_settings(
    body: ReportSettingsPatch,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    from app.services.org_report import merge_settings

    org = _require_admin(db, current_user, _org_id(current_user))
    try:
        merge_settings(org, body.model_dump(exclude_unset=True))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    db.commit()
    return _settings_out(db, org)


@router.post("/test")
@rate_limit(max_requests=3, window_seconds=900)  # each test runs the real report, including one LLM call
def send_test_report(db: Session = Depends(get_db), current_user: User = Depends(get_current_user)) -> Dict[str, Any]:
    """Build last week's report now and send it to the report recipients, marked [Test].
    Nothing is stored and no follow-up is marked emailed: the scheduled report still goes out."""
    from app.services import org_report as R
    from app.services import org_report_facts as F
    from app.services.funnel_lead_notifications import _brevo_configured

    org = _require_admin(db, current_user, _org_id(current_user))
    recipients = R.recipients_for(db, org)
    if not recipients:
        return {"success": False, "message": "No recipients configured. Add them under New lead emails.", "recipients": []}
    if not _brevo_configured():
        return {"success": False, "message": "Email is not configured on the server (BREVO_API_KEY).",
                "recipients": recipients}
    now = datetime.utcnow()
    period = F.period_ending_yesterday(R.org_local_now(org, now).date())
    built = R.build_report(db, org, period, now=now)
    db.rollback()  # the build only reads; do not hold a transaction open across the send
    if not built["has_anything"]:
        return {"success": False, "recipients": recipients,
                "message": "Not enough data for a report yet: no section had data for the last 7 days."}
    sent = R.send_html("[Test] " + built["subject"], built["html"], recipients)
    ai_note = "" if built["output"] is not None else " AI recommendations were not available, so it shows data only."
    return {
        "success": bool(sent),
        "message": f"Sent to {sent} recipient(s).{ai_note}" if sent else "Send failed. Try again in a few minutes.",
        "recipients": recipients,
        "ai_used": built["output"] is not None,
    }


@router.get("/latest", response_model=Optional[LatestReport])
def latest_report(db: Session = Depends(get_db), current_user: User = Depends(get_current_user)):
    org = _require_admin(db, current_user, _org_id(current_user))
    row = _latest(db, org.id)
    if row is None:
        return None
    return LatestReport(period_start=row.period_start, period_end=row.period_end, status=row.status,
                        ai_used=bool(row.ai_used), subject=row.subject, html=row.html, sent_at=row.sent_at,
                        created_at=row.created_at)

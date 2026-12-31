"""The daily report: settings, a test send, and the latest report.

The active org comes from `selected_org_id`. Any member can read the settings (the
Notifications card shows them) except the email addresses; only admins/owners see those,
change the settings, send a test, or read the latest report, which lists leads with their contact details.
"""
from __future__ import annotations

from datetime import date, datetime
from typing import Any, Dict, List, Optional
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.api.deps import get_current_user
from app.core.rate_limit import rate_limit
from app.db.session import get_db
from app.models.ads_daily_report import AdsDailyReport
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


class AdsReportSettings(BaseModel):
    enabled: bool
    send_hour: int
    weekday: int  # 0 is Monday: the day the "This week" part is added
    high_priority_only: bool  # pipeline follow-ups to list
    email_enabled: bool
    recipients: List[str]
    timezone: str = "UTC"
    ads_connected: bool = False
    account_name: Optional[str] = None
    last_report_date: Optional[date] = None
    last_status: Optional[str] = None
    last_sent_at: Optional[datetime] = None
    last_email_status: Optional[str] = None
    last_discord_status: Optional[str] = None
    last_error: Optional[str] = None


class AdsReportSettingsPatch(BaseModel):
    enabled: Optional[bool] = None
    send_hour: Optional[int] = Field(default=None, ge=0, le=23)
    weekday: Optional[int] = Field(default=None, ge=0, le=6)
    high_priority_only: Optional[bool] = None
    email_enabled: Optional[bool] = None
    recipients: Optional[List[str]] = Field(default=None, max_length=50)


class LatestAdsReport(BaseModel):
    report_date: date
    status: str
    subject: Optional[str] = None
    html: Optional[str] = None
    sent_at: Optional[datetime] = None


def _latest(db: Session, org_id: UUID) -> Optional[AdsDailyReport]:
    return (db.query(AdsDailyReport)
            .filter(AdsDailyReport.org_id == org_id, AdsDailyReport.status != "pending")
            .order_by(AdsDailyReport.report_date.desc()).first())


def _settings_out(db: Session, org: Organization) -> AdsReportSettings:
    from app.services.ads_report import get_settings
    from app.services.ads_report_facts import account_for

    account = account_for(db, org.id)
    last = _latest(db, org.id)
    return AdsReportSettings(
        **get_settings(org),
        timezone=org.timezone or "UTC",
        ads_connected=account is not None,
        account_name=account.account_name if account else None,
        last_report_date=last.report_date if last else None,
        last_status=last.status if last else None,
        last_sent_at=last.sent_at if last else None,
        last_email_status=last.email_status if last else None,
        last_discord_status=last.discord_status if last else None,
        last_error=last.error if last else None,
    )


@router.get("/settings", response_model=AdsReportSettings)
def get_ads_report_settings(db: Session = Depends(get_db), current_user: User = Depends(get_current_user)):
    org = db.query(Organization).filter(Organization.id == _org_id(current_user)).first()
    if org is None:
        raise HTTPException(status_code=404, detail="Organization not found")
    out = _settings_out(db, org)
    try:
        _require_admin(db, current_user, org.id)
    except HTTPException:
        out.recipients = []
    return out


@router.patch("/settings", response_model=AdsReportSettings)
def update_ads_report_settings(
    body: AdsReportSettingsPatch,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    from app.services.ads_report import merge_settings

    org = _require_admin(db, current_user, _org_id(current_user))
    # Settings share one JSON column: lock it so two saves at once cannot undo each other.
    org = db.query(Organization).filter(Organization.id == org.id).populate_existing().with_for_update().one()
    try:
        merge_settings(org, body.model_dump(exclude_unset=True), now=datetime.utcnow())
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    db.commit()
    return _settings_out(db, org)


@router.post("/test")
@rate_limit(max_requests=3, window_seconds=900)  # each test sends real messages, and may make one LLM call
def send_test_ads_report(db: Session = Depends(get_db), current_user: User = Depends(get_current_user)) -> Dict[str, Any]:
    """Build today's report from the numbers already synced and send it to the report's email
    recipients and Discord channel, marked [Test]. Nothing is stored: the scheduled one still goes out."""
    from app.services import ads_report as R
    from app.services.discord_notify import bot_configured, get_channel_mapping, send_discord_embeds
    from app.services.funnel_lead_notifications import _brevo_configured
    from app.services.org_report import org_local_now, send_html

    org = _require_admin(db, current_user, _org_id(current_user))
    org_id = org.id
    recipients = R.recipients_for(db, org) if R.get_settings(org)["email_enabled"] and _brevo_configured() else []
    channel = get_channel_mapping(db, org_id, R.EVENT_TYPE) if bot_configured() else None
    if not recipients and channel is None:
        return {"success": False, "message": "Nowhere to send it. Add an email recipient or pick a Discord channel."}
    now = datetime.utcnow()
    built = R.build(db, org, org_local_now(org, now).date(), now=now)
    db.rollback()  # the build only reads; do not hold a transaction open across the sends
    if not built.get("html"):
        return {"success": False, "message": f"Nothing to report: {built['skip']}."}
    done, failed = [], []
    if recipients:
        sent = send_html("[Test] " + built["subject"], built["html"], recipients)
        (done if sent else failed).append(f"{sent} email recipient(s)" if sent else "email")
    if channel is not None:
        messages = built["messages"]
        messages[0][0]["title"] = ("[Test] " + messages[0][0]["title"])[:256]
        ok = True
        for m in messages:
            ok, _reason = send_discord_embeds(db, org_id, R.EVENT_TYPE, m)
            if not ok:
                break
        (done if ok else failed).append("Discord")
    message = f"Sent to {' and '.join(done)}." if done else ""
    if failed:
        message += f" Failed: {' and '.join(failed)}. Try again in a few minutes."
    return {"success": not failed, "message": message.strip()}


@router.get("/latest", response_model=Optional[LatestAdsReport])
def latest_ads_report(db: Session = Depends(get_db), current_user: User = Depends(get_current_user)):
    org = _require_admin(db, current_user, _org_id(current_user))
    row = _latest(db, org.id)
    if row is None:
        return None
    return LatestAdsReport(report_date=row.report_date, status=row.status, subject=row.subject, html=row.html,
                           sent_at=row.sent_at)

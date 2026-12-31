"""The weekly report's old endpoints. That report is now the "This week" part of the daily one,
so these read and change the daily report's settings (ads_reports.py).

Only for browsers still running the settings page from before the merge. Remove together with
the /pipeline-notifications/settings routes once no traffic reaches them.
"""
from __future__ import annotations

from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.api import ads_reports as daily
from app.api.deps import get_current_user
from app.db.session import get_db
from app.models.user import User

router = APIRouter()


class ReportSettings(BaseModel):
    enabled: bool
    weekday: int
    send_hour: int
    timezone: str = "UTC"
    last_sent_at: Optional[datetime] = None
    # Not filled: the old card pairs it with a week, which daily reports do not have.
    last_status: None = None


class ReportSettingsPatch(BaseModel):
    enabled: Optional[bool] = None
    weekday: Optional[int] = Field(default=None, ge=0, le=6)
    send_hour: Optional[int] = Field(default=None, ge=0, le=23)


@router.get("/settings", response_model=ReportSettings)
def get_report_settings(db: Session = Depends(get_db), current_user: User = Depends(get_current_user)):
    return daily.get_ads_report_settings(db, current_user).model_dump(exclude={"last_status"})


@router.patch("/settings", response_model=ReportSettings)
def update_report_settings(
    body: ReportSettingsPatch,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    patch = daily.AdsReportSettingsPatch(**body.model_dump(exclude_unset=True))
    return daily.update_ads_report_settings(patch, db, current_user).model_dump(exclude={"last_status"})


@router.get("/latest")
def latest_report(current_user: User = Depends(get_current_user)) -> None:
    return None


router.add_api_route("/test", daily.send_test_ads_report, methods=["POST"])

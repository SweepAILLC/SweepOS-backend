"""Closeloop API routes + the KPI write guard on Closeloop-owned days."""
import uuid
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException

from app.api import closeloop as api
from app.api import kpi
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.services import closeloop_client as cl

ORG = uuid.uuid4()
OTHER_ORG = uuid.uuid4()


def _user(org=ORG, selected=None):
    return SimpleNamespace(org_id=org, selected_org_id=selected)


LIFETIME = dict(total_leads=3970, ai_active=0, handed_off=0, invited=0, booked=0, showed_up=0,
                conversations=0, lead_quality=None)


class TestConnect:
    def test_verifies_saves_and_schedules_backfill(self):
        saved = SimpleNamespace(account_id="knight.closeloopdm.com")
        with patch.object(cl, "fetch_stats", return_value=LIFETIME) as fetch, patch.object(
            cl, "upsert_closeloop_connection", return_value=saved
        ) as upsert, patch.object(api, "schedule_background_work") as sched:
            out = api.connect_closeloop(
                api.CloseloopConnectIn(dashboard_url="https://knight.closeloopdm.com/api/public/stats"),
                background_tasks=MagicMock(), db=MagicMock(), current_user=_user(),
            )
        fetch.assert_called_once_with("knight")
        assert upsert.call_args.args[1:] == (ORG, "knight")
        assert sched.called and sched.call_args.args[2] == ORG
        assert out.connected and out.host == "knight.closeloopdm.com" and out.lifetime_leads == 3970

    def test_uses_selected_org(self):
        with patch.object(cl, "fetch_stats", return_value=LIFETIME), patch.object(
            cl, "upsert_closeloop_connection", return_value=SimpleNamespace(account_id="x")
        ) as upsert, patch.object(api, "schedule_background_work"):
            api.connect_closeloop(
                api.CloseloopConnectIn(dashboard_url="knight"), background_tasks=MagicMock(),
                db=MagicMock(), current_user=_user(selected=OTHER_ORG),
            )
        assert upsert.call_args.args[1] == OTHER_ORG

    def test_rejects_non_closeloop_url_without_fetching(self):
        with patch.object(cl, "fetch_stats") as fetch, pytest.raises(HTTPException) as err:
            api.connect_closeloop(
                api.CloseloopConnectIn(dashboard_url="http://169.254.169.254/latest"),
                background_tasks=MagicMock(), db=MagicMock(), current_user=_user(),
            )
        assert err.value.status_code == 400 and not fetch.called

    def test_dead_dashboard_is_not_saved_and_never_401(self):
        with patch.object(cl, "fetch_stats", side_effect=cl.CloseloopApiError("HTTP 401", status_code=401)), patch.object(
            cl, "upsert_closeloop_connection"
        ) as upsert, pytest.raises(HTTPException) as err:
            api.connect_closeloop(
                api.CloseloopConnectIn(dashboard_url="knight"), background_tasks=MagicMock(),
                db=MagicMock(), current_user=_user(),
            )
        assert err.value.status_code == 400 and not upsert.called


class TestStatusAndSync:
    def test_status_not_connected(self):
        with patch.object(cl, "get_closeloop_token", return_value=None):
            assert api.get_closeloop_status(db=MagicMock(), current_user=_user()).connected is False

    def test_status_stale_after_two_intervals(self):
        row = SimpleNamespace(account_id="knight.closeloopdm.com", last_sync_at=datetime.utcnow() - timedelta(hours=3))
        with patch.object(cl, "get_closeloop_token", return_value=row):
            out = api.get_closeloop_status(db=MagicMock(), current_user=_user())
        assert out.connected and out.stale and out.host == "knight.closeloopdm.com"
        assert out.last_sync_at.endswith("+00:00")

    def test_status_fresh(self):
        row = SimpleNamespace(account_id="k", last_sync_at=datetime.utcnow() - timedelta(hours=1))
        with patch.object(cl, "get_closeloop_token", return_value=row):
            assert api.get_closeloop_status(db=MagicMock(), current_user=_user()).stale is False

    def test_sync_debounced(self):
        row = SimpleNamespace(last_sync_at=datetime.utcnow() - timedelta(seconds=10))
        with patch.object(cl, "get_closeloop_token", return_value=row), patch.object(api, "schedule_background_work") as sched:
            out = api.sync_closeloop_now(background_tasks=MagicMock(), db=MagicMock(), current_user=_user())
        assert out.started is False and not sched.called

    def test_sync_starts(self):
        row = SimpleNamespace(last_sync_at=datetime.utcnow() - timedelta(hours=2))
        with patch.object(cl, "get_closeloop_token", return_value=row), patch.object(api, "schedule_background_work") as sched:
            out = api.sync_closeloop_now(background_tasks=MagicMock(), db=MagicMock(), current_user=_user())
        assert out.started and sched.call_args.args[2] == ORG

    def test_sync_not_connected(self):
        with patch.object(cl, "get_closeloop_token", return_value=None):
            assert api.sync_closeloop_now(background_tasks=MagicMock(), db=MagicMock(), current_user=_user()).started is False


class TestKpiWriteGuard:
    def _upsert(self, row, payload, rep_user_id=None):
        db = MagicMock()
        db.query.return_value.filter.return_value.first.return_value = row
        with patch.object(kpi, "_autopopulate_from_integrations", side_effect=lambda **kw: kw["payload"]), patch.object(
            kpi, "_sync_calls_booked_from_booking_split"
        ), patch.object(kpi, "KpiDailyEntryRead"):
            kpi._upsert_kpi_entry_for_org(db=db, org_id=ORG, entry_day=date(2026, 11, 30),
                                          payload=payload, rep_user_id=rep_user_id)

    def test_owned_fields_ignored_on_closeloop_org_row(self):
        row = OrgKpiDailyEntry(org_id=ORG, entry_date=date(2026, 11, 30), dm_source="closeloop", respondents=4)
        self._upsert(row, {"respondents": 99, "outreach_sent": 50, "offers_made": 2, "revenue": 1000})
        assert row.respondents == 4
        assert row.outreach_sent == 50  # outbound stays manually editable
        assert row.offers_made == 2 and row.revenue == 1000

    def test_eod_org_row_still_editable(self):
        row = OrgKpiDailyEntry(org_id=ORG, entry_date=date(2026, 11, 30), respondents=4)
        self._upsert(row, {"respondents": 99})
        assert row.respondents == 99


def test_public_form_reports_closeloop_connected():
    members = []
    with patch.object(kpi, "_resolve_bench_by_token", return_value=SimpleNamespace(org_id=ORG)), patch.object(
        kpi, "list_org_member_options", return_value=members
    ), patch.object(kpi, "_sales_rep_ids", return_value=set()), patch.object(
        cl, "get_closeloop_token", return_value=SimpleNamespace()
    ):
        assert kpi.get_public_kpi_reps("tok", db=MagicMock()).closeloop_connected is True
    with patch.object(kpi, "_resolve_bench_by_token", return_value=SimpleNamespace(org_id=ORG)), patch.object(
        kpi, "list_org_member_options", return_value=members
    ), patch.object(kpi, "_sales_rep_ids", return_value=set()), patch.object(
        cl, "get_closeloop_token", return_value=None
    ):
        assert kpi.get_public_kpi_reps("tok", db=MagicMock()).closeloop_connected is False

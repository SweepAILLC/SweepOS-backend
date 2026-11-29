"""Cal.com team / organization support: scope detection, event types, webhook registration.

A fake httpx client records calls, so nothing touches the network.
"""
import uuid
from unittest.mock import MagicMock, patch

from app.api import calendar_webhooks as cw
from app.services import calcom_teams as ct
from app.services import calendar_webhook_onboard as onboard

DEST = "https://api.example.com/webhooks/calcom/abc"
TRIGGERS = ["BOOKING_CREATED", "BOOKING_REASSIGNED"]
SECRET = "shared-secret"


class Resp:
    def __init__(self, status=200, data=None):
        self.status_code = status
        self._body = {"status": "success", "data": data if data is not None else []}
        self.text = str(self._body)

    def json(self):
        return self._body


class FakeClient:
    """Routes GET by URL suffix; records POST/PATCH."""

    def __init__(self, gets=None):
        self.gets = gets or {}
        self.writes = []

    def get(self, url, headers=None, **_):
        for suffix, resp in self.gets.items():
            if url.endswith(suffix):
                return resp
        return Resp(404)

    def post(self, url, headers=None, json=None):
        self.writes.append(("POST", url, json))
        return Resp(201, {"id": 900})

    def patch(self, url, headers=None, json=None):
        self.writes.append(("PATCH", url, json))
        return Resp(200, {"id": 1})

    def close(self):
        pass


TEAMS_PLAN = [{"id": 10, "name": "Closers", "isOrganization": False}, {"id": 11, "name": "Setters", "isOrganization": False}]
ORG_PLAN = [{"id": 1, "name": "Acme", "isOrganization": True}, {"id": 10, "name": "Closers", "isOrganization": False}]


def test_detect_scope_auto_teams_vs_org():
    assert ct.detect_scope(TEAMS_PLAN)["mode"] == "teams"
    org = ct.detect_scope(ORG_PLAN)
    assert (org["mode"], org["org_id"]) == ("organization", 1)
    assert ct.detect_scope([])["mode"] is None


def test_detect_scope_override():
    # Forcing teams on an org account still uses the plain teams.
    assert ct.detect_scope(ORG_PLAN, "teams")["mode"] == "teams"
    # Forcing organization with no org is a no-op, not a crash.
    assert ct.detect_scope(TEAMS_PLAN, "organization")["mode"] is None
    assert ct.detect_scope(TEAMS_PLAN, "bogus")["mode"] == "teams"


def test_fetch_team_event_types_teams_mode_tags_team():
    client = FakeClient(
        {
            "/teams/10/event-types": Resp(200, [{"id": 5, "title": "RR Call", "schedulingType": "roundRobin", "teamId": 10}]),
            "/teams/11/event-types": Resp(200, [{"id": 6, "title": "Setter Call"}]),
        }
    )
    scope = ct.detect_scope(TEAMS_PLAN)
    out = ct.fetch_team_event_types(client, "tok", scope)
    assert {(e["id"], e["teamId"], e["teamName"]) for e in out} == {(5, 10, "Closers"), (6, 11, "Setters")}


def test_fetch_team_event_types_org_mode_uses_org_path():
    client = FakeClient(
        {
            "/organizations/1/teams": Resp(200, [{"id": 10, "name": "Closers"}]),
            "/organizations/1/teams/10/event-types": Resp(200, [{"id": 5, "title": "Org RR"}]),
        }
    )
    out = ct.fetch_team_event_types(client, "tok", ct.detect_scope(ORG_PLAN))
    assert [(e["id"], e["teamId"]) for e in out] == [(5, 10)]


def test_team_event_types_failure_returns_empty():
    client = FakeClient({"/teams/10/event-types": Resp(500), "/teams/11/event-types": Resp(403)})
    assert ct.fetch_team_event_types(client, "tok", ct.detect_scope(TEAMS_PLAN)) == []


def test_register_teams_mode_one_webhook_per_event_type_with_shared_secret():
    client = FakeClient(
        {
            "/teams": Resp(200, TEAMS_PLAN),
            "/teams/10/event-types": Resp(200, [{"id": 5, "title": "RR"}]),
            "/teams/11/event-types": Resp(200, [{"id": 6, "title": "Col"}]),
            "/webhooks": Resp(200, []),
        }
    )
    summary = ct.register_team_webhooks("tok", DEST, TRIGGERS, SECRET, client=client)
    assert summary["mode"] == "teams" and summary["created"] == 2 and summary["failed"] == 0
    urls = sorted(w[1] for w in client.writes)
    assert urls == [
        "https://api.cal.com/v2/teams/10/event-types/5/webhooks",
        "https://api.cal.com/v2/teams/11/event-types/6/webhooks",
    ]
    assert all(w[2]["secret"] == SECRET and w[2]["subscriberUrl"] == DEST for w in client.writes)


def test_register_is_idempotent_patches_existing_webhook():
    client = FakeClient(
        {
            "/teams": Resp(200, [TEAMS_PLAN[0]]),
            "/teams/10/event-types": Resp(200, [{"id": 5, "title": "RR"}]),
            "/webhooks": Resp(200, [{"id": 77, "subscriberUrl": DEST + "/"}]),
        }
    )
    summary = ct.register_team_webhooks("tok", DEST, TRIGGERS, SECRET, client=client)
    assert summary["updated"] == 1 and summary["created"] == 0
    assert client.writes[0][0] == "PATCH" and client.writes[0][1].endswith("/webhooks/77")


def test_register_org_mode_single_org_webhook():
    client = FakeClient(
        {
            "/teams": Resp(200, ORG_PLAN),
            "/organizations/1/teams": Resp(200, [{"id": 10, "name": "Closers"}]),
            "/organizations/1/webhooks": Resp(200, []),
        }
    )
    summary = ct.register_team_webhooks("tok", DEST, TRIGGERS, SECRET, client=client)
    assert summary["mode"] == "organization" and summary["created"] == 1
    assert [w[1] for w in client.writes] == ["https://api.cal.com/v2/organizations/1/webhooks"]


def test_register_no_teams_does_nothing():
    client = FakeClient({"/teams": Resp(200, [])})
    summary = ct.register_team_webhooks("tok", DEST, TRIGGERS, SECRET, client=client)
    assert summary["mode"] is None and client.writes == []


def test_team_sync_failure_never_breaks_personal_webhook():
    with patch("app.services.calcom_teams.register_team_webhooks", side_effect=RuntimeError("boom")):
        out = onboard._sync_calcom_team_webhooks("tok", DEST, SECRET, "auto")
    assert out["failed"] == 1 and out["mode"] is None


def test_triggers_include_reassigned():
    assert "BOOKING_REASSIGNED" in onboard.CALCOM_TRIGGERS


def _patched_process(body):
    client = MagicMock(id=uuid.uuid4())
    checkin = MagicMock(is_sales_call=True)
    with patch.object(cw, "ensure_client_for_booking_attendee", return_value=client), patch.object(
        cw, "_upsert_check_in", return_value=(checkin, False)
    ) as upsert, patch.object(cw, "invalidate_terminal_monthly_trends_cache"), patch.object(
        cw, "_run_pipeline_after_webhook"
    ), patch("app.services.kpi_integration_sync.sync_kpi_for_datetime"):
        out = cw.process_calcom_webhook_payload(MagicMock(), uuid.uuid4(), body)
    return out, upsert


def test_reassigned_trigger_is_processed_not_skipped():
    """BOOKING_REASSIGNED must reach the upsert (with refresh_host) instead of being dropped."""
    body = {
        "triggerEvent": "BOOKING_REASSIGNED",
        "payload": {
            "uid": "b1",
            "title": "Strategy call",
            "startTime": "2026-11-30T15:00:00Z",
            "endTime": "2026-11-30T15:30:00Z",
            "eventTypeId": 5,
            "organizer": {"email": "closer2@team.com"},
            "attendees": [{"email": "lead@example.com", "name": "Lead"}],
        },
    }
    out, upsert = _patched_process(body)
    assert out["ok"] is True and not out.get("skipped")
    kwargs = upsert.call_args.kwargs
    assert kwargs["refresh_host"] is True and kwargs["host_email"] == "closer2@team.com"
    assert kwargs["event_type_id"] == "5"


def test_created_trigger_does_not_refresh_host():
    body = {
        "triggerEvent": "BOOKING_CREATED",
        "payload": {
            "uid": "b2",
            "startTime": "2026-11-30T15:00:00Z",
            "eventTypeId": 5,
            "organizer": {"email": "closer@team.com"},
            "attendees": [{"email": "lead@example.com"}],
        },
    }
    _, upsert = _patched_process(body)
    assert upsert.call_args.kwargs["refresh_host"] is False

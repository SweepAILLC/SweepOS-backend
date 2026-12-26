"""SWEEP Setter: partner API client, Stripe lifecycle, KPI sync partner mode, webhook route."""
import asyncio
import hashlib
import hmac
import json
import time
import uuid
from datetime import date, datetime
from types import SimpleNamespace

import httpx
import pytest

from app.api import sweep_setter as api
from app.models.sweep_setter_account import SweepSetterAccount, SweepSetterStatus
from app.services import closeloop_partner as partner
from app.services import closeloop_sync as cs
from app.services import sweep_setter as svc
from app.services.closeloop_client import CloseloopApiError, partner_client_id_from_source

ORG_ID = uuid.UUID("12345678-1234-5678-1234-567812345678")


# ---------------------------------------------------------------- partner client


@pytest.fixture
def key(monkeypatch):
    monkeypatch.setattr(partner.settings, "CLOSELOOP_PARTNER_API_KEY", "test-key", raising=False)
    monkeypatch.setattr(partner.settings, "CLOSELOOP_PARTNER_BASE_URL", "https://partners.example/api/v1", raising=False)


def _mock_client(handler):
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_request_sends_bearer_and_parses(key):
    seen = {}

    def handler(req):
        seen["auth"] = req.headers["authorization"]
        seen["url"] = str(req.url)
        return httpx.Response(202, json={"client": {"id": 12, "status": "provisioning"}, "job_id": 3})

    data = partner._request("POST", "/clients", json={"slug": "x"}, client=_mock_client(handler))
    assert seen["auth"] == "Bearer test-key"
    assert seen["url"] == "https://partners.example/api/v1/clients"
    assert partner._client_obj(data) == {"id": 12, "status": "provisioning"}


def test_request_maps_errors(key):
    c = _mock_client(lambda req: httpx.Response(401, json={"error": "bad key"}))
    with pytest.raises(CloseloopApiError) as e:
        partner._request("GET", "/clients", client=c)
    assert e.value.status_code == 401
    assert "bad key" in str(e.value)


def test_request_requires_key(monkeypatch):
    monkeypatch.setattr(partner.settings, "CLOSELOOP_PARTNER_API_KEY", None, raising=False)
    with pytest.raises(partner.PartnerNotConfiguredError):
        partner._request("GET", "/clients")


def test_parse_partner_stats_shapes():
    flat = partner.parse_partner_stats({"total_leads": 10, "invited": 4, "booked": 2, "closed": 1})
    assert flat["total_leads"] == 10 and flat["closed"] == 1 and flat["showed_up"] == 0
    nested = partner.parse_partner_stats({"stats": {"total_leads": 5, "booked": True}})
    assert nested["total_leads"] == 5 and nested["booked"] == 0
    with pytest.raises(CloseloopApiError):
        partner.parse_partner_stats({"leads": 3})


# ---------------------------------------------------------------- lifecycle


def test_slug_is_unique_per_org():
    a = svc.slug_for_org(SimpleNamespace(name="Knight Nakanishi Coaching!", id=ORG_ID))
    b = svc.slug_for_org(SimpleNamespace(name="Knight Nakanishi Coaching!", id=uuid.uuid4()))
    assert a.startswith("knight-nakanishi-coaching-") and a != b
    assert svc.slug_for_org(SimpleNamespace(name="!!!", id=ORG_ID)).startswith("coach-")


class _OrgQuery:
    def __init__(self, org):
        self.org = org

    def filter(self, *_):
        return self

    def first(self):
        return self.org


class _Db:
    def __init__(self, org=None):
        self.org = org
        self.added = []
        self.commits = 0

    def query(self, _model):
        return _OrgQuery(self.org)

    def add(self, row):
        self.added.append(row)

    def delete(self, row):
        self.deleted = row

    def commit(self):
        self.commits += 1

    def rollback(self):
        pass


@pytest.fixture
def org():
    return SimpleNamespace(id=ORG_ID, name="Knight Coaching")


@pytest.fixture
def calls(monkeypatch):
    log = []
    monkeypatch.setattr(svc.partner, "pause_client", lambda cid: log.append(("pause", cid)))
    monkeypatch.setattr(svc.partner, "resume_client", lambda cid: log.append(("resume", cid)))
    monkeypatch.setattr(svc.partner, "delete_client", lambda cid: log.append(("delete", cid)))
    monkeypatch.setattr(
        svc, "upsert_partner_connection", lambda db, org_id, cid, host: log.append(("connect", cid, host))
    )
    monkeypatch.setattr(svc, "_disconnect_kpi_sync", lambda db, org_id: log.append(("disconnect", org_id)))
    monkeypatch.setattr(svc.settings, "SECRET_KEY", "test-secret", raising=False)
    monkeypatch.setattr(svc.settings, "SWEEP_SETTER_PAYMENT_LINK_ID", "plink_1", raising=False)
    return log


def _session(**kw):
    base = {
        "id": "cs_1",
        "client_reference_id": svc.client_reference_for_org(ORG_ID),
        "customer": "cus_1",
        "subscription": "sub_1",
        "customer_details": {"email": "coach@example.com"},
        "payment_link": "plink_1",
    }
    base.update(kw)
    return base


def test_checkout_ignores_without_org_reference(org, calls, monkeypatch):
    monkeypatch.setattr(svc, "get_account", lambda db, oid: None)
    assert svc.handle_checkout_completed(_Db(org), _session(client_reference_id=None)).startswith("ignored")
    assert svc.handle_checkout_completed(_Db(org), _session(client_reference_id="nope")).startswith("ignored")
    # A raw org id is not a signature. Knowing the UUID is not enough to attach a purchase.
    assert svc.handle_checkout_completed(_Db(org), _session(client_reference_id=str(ORG_ID))).startswith("ignored")
    forged = svc.client_reference_for_org(ORG_ID)[:-1] + ("a" if svc.client_reference_for_org(ORG_ID)[-1] != "a" else "b")
    assert svc.handle_checkout_completed(_Db(org), _session(client_reference_id=forged)).startswith("ignored")
    assert svc.handle_checkout_completed(_Db(None), _session()).startswith("ignored")


def test_checkout_requires_payment_link(org, calls, monkeypatch):
    monkeypatch.setattr(svc.settings, "SWEEP_SETTER_PAYMENT_LINK_ID", None, raising=False)
    monkeypatch.setattr(svc, "get_account", lambda db, oid: None)
    monkeypatch.setattr(svc.partner, "create_client", lambda **kw: pytest.fail("should not provision"))
    assert svc.handle_checkout_completed(_Db(org), _session()) == "ignored: payment link not configured"


def test_checkout_filters_payment_link(org, calls, monkeypatch):
    monkeypatch.setattr(svc.settings, "SWEEP_SETTER_PAYMENT_LINK_ID", "plink_setter", raising=False)
    monkeypatch.setattr(svc, "get_account", lambda db, oid: None)
    assert svc.handle_checkout_completed(_Db(org), _session()) == "ignored: other payment link"


def test_checkout_provisions_new_client(org, calls, monkeypatch):
    monkeypatch.setattr(svc, "get_account", lambda db, oid: None)
    created = {}

    def create_client(**kw):
        created.update(kw)
        return {"id": 77, "status": "provisioning"}

    monkeypatch.setattr(svc.partner, "create_client", create_client)
    db = _Db(org)
    assert svc.handle_checkout_completed(db, _session()) == SweepSetterStatus.PROVISIONING
    acct = db.added[0]
    assert acct.partner_client_id == 77
    assert acct.stripe_subscription_id == "sub_1" and acct.customer_email == "coach@example.com"
    assert created["slug"] == acct.slug and created["customer_email"] == "coach@example.com"
    assert not any(c[0] == "connect" for c in calls)


def test_checkout_live_client_connects_kpi_sync(org, calls, monkeypatch):
    monkeypatch.setattr(svc, "get_account", lambda db, oid: None)
    monkeypatch.setattr(svc.partner, "create_client", lambda **kw: {"id": 9, "status": "live"})
    db = _Db(org)
    assert svc.handle_checkout_completed(db, _session()) == SweepSetterStatus.LIVE
    assert ("connect", 9, svc.client_host(db.added[0].slug)) in calls


def test_checkout_retries_failed_same_session(org, calls, monkeypatch):
    acct = SweepSetterAccount(
        org_id=ORG_ID, slug="k", status=SweepSetterStatus.FAILED, partner_client_id=None,
        stripe_checkout_session_id="cs_1",
    )
    monkeypatch.setattr(svc, "get_account", lambda db, oid: acct)
    monkeypatch.setattr(svc.partner, "create_client", lambda **kw: {"id": 5, "status": "provisioning"})
    assert svc.handle_checkout_completed(_Db(org), _session()) == SweepSetterStatus.PROVISIONING
    assert acct.partner_client_id == 5


def test_checkout_duplicate_session_is_noop(org, calls, monkeypatch):
    acct = SweepSetterAccount(org_id=ORG_ID, slug="k", status=SweepSetterStatus.LIVE, partner_client_id=1,
                              stripe_checkout_session_id="cs_1")
    monkeypatch.setattr(svc, "get_account", lambda db, oid: acct)
    assert svc.handle_checkout_completed(_Db(org), _session()) == "duplicate"


def test_checkout_failure_marks_failed(org, calls, monkeypatch):
    monkeypatch.setattr(svc, "get_account", lambda db, oid: None)

    def boom(**kw):
        raise CloseloopApiError("Closeloop partner API 409: not allowed", status_code=409)

    monkeypatch.setattr(svc.partner, "create_client", boom)
    db = _Db(org)
    assert svc.handle_checkout_completed(db, _session()) == SweepSetterStatus.FAILED
    assert "409" in db.added[0].last_error


def test_rebuy_after_cancel_starts_fresh(org, calls, monkeypatch):
    acct = SweepSetterAccount(org_id=ORG_ID, slug="k-123456", status=SweepSetterStatus.CANCELLED,
                              partner_client_id=None, stripe_checkout_session_id="cs_old")
    monkeypatch.setattr(svc, "get_account", lambda db, oid: acct)
    monkeypatch.setattr(svc.partner, "create_client", lambda **kw: {"id": 5, "status": "provisioning"})
    assert svc.handle_checkout_completed(_Db(org), _session(id="cs_new", subscription="sub_2")) == "provisioning"
    assert acct.partner_client_id == 5 and acct.stripe_subscription_id == "sub_2"


def _acct(status, cid=4):
    return SweepSetterAccount(org_id=ORG_ID, slug="k", status=status, partner_client_id=cid,
                              stripe_subscription_id="sub_1")


def test_payment_failed_pauses_then_paid_resumes(calls, monkeypatch):
    acct = _acct(SweepSetterStatus.LIVE)
    monkeypatch.setattr(svc, "_account_by_subscription", lambda db, sid: acct if sid == "sub_1" else None)
    assert svc.handle_payment_failed(_Db(), {"subscription": "sub_1"}) == "paused"
    assert acct.status == SweepSetterStatus.PAUSED
    # Newer Stripe API: subscription under parent.subscription_details.
    paid = {"parent": {"subscription_details": {"subscription": "sub_1"}}}
    assert svc.handle_invoice_paid(_Db(), paid) == "resumed"
    assert acct.status == SweepSetterStatus.LIVE
    assert calls[:2] == [("pause", 4), ("resume", 4)]
    # A routine renewal on a live client does nothing.
    assert svc.handle_invoice_paid(_Db(), {"subscription": "sub_1"}) == "ignored"


def test_unknown_subscription_ignored(calls, monkeypatch):
    monkeypatch.setattr(svc, "_account_by_subscription", lambda db, sid: None)
    assert svc.handle_payment_failed(_Db(), {"subscription": "sub_other"}) == "ignored"
    assert svc.handle_subscription_deleted(_Db(), {"id": "sub_other"}) == "ignored"
    assert calls == []


def test_subscription_deleted_deletes_client(calls, monkeypatch):
    acct = _acct(SweepSetterStatus.LIVE)
    monkeypatch.setattr(svc, "_account_by_subscription", lambda db, sid: acct)
    assert svc.handle_subscription_deleted(_Db(), {"id": "sub_1"}) == "cancelled"
    assert acct.status == SweepSetterStatus.CANCELLED and acct.partner_client_id is None
    assert ("delete", 4) in calls and ("disconnect", ORG_ID) in calls


def test_refresh_moves_provisioning_to_live(calls, monkeypatch):
    acct = _acct(SweepSetterStatus.PROVISIONING)
    monkeypatch.setattr(svc.partner, "get_client", lambda cid: {"id": cid, "status": "live"})
    svc.refresh_account(_Db(), acct, force=True)
    assert acct.status == SweepSetterStatus.LIVE and ("connect", 4, "k.sweepai.site") in calls


def test_refresh_throttled(calls, monkeypatch):
    acct = _acct(SweepSetterStatus.PROVISIONING)
    acct.last_checked_at = datetime.utcnow()
    monkeypatch.setattr(svc.partner, "get_client", lambda cid: pytest.fail("should not poll"))
    svc.refresh_account(_Db(), acct)


# ---------------------------------------------------------------- KPI sync partner mode


def test_partner_source_parse():
    assert partner_client_id_from_source("partner:42") == 42
    assert partner_client_id_from_source("knight") is None
    assert partner_client_id_from_source("partner:x") is None


def test_sync_uses_partner_api(monkeypatch):
    tok = SimpleNamespace(org_id=ORG_ID, last_sync_at=datetime(2026, 11, 29), access_token="enc")
    monkeypatch.setattr(cs, "get_closeloop_token", lambda db, org_id: tok)
    monkeypatch.setattr(cs, "token_subdomain", lambda row: "partner:42")
    seen = []

    def get_stats(cid, start=None, end=None):
        seen.append(cid)
        leads = 1 if start == end == date(2026, 11, 30) else 0
        return dict(total_leads=leads, ai_active=0, handed_off=0, invited=0, booked=0,
                    showed_up=0, conversations=0, closed=0, lead_quality=None)

    monkeypatch.setattr(partner, "get_stats", get_stats)

    class _Q:
        def filter(self, *_):
            return self

        def all(self):
            return []

    db = SimpleNamespace(query=lambda m: _Q(), add=lambda r: None, commit=lambda: None, rollback=lambda: None)
    out = cs.sync_closeloop_for_org(db, ORG_ID, today=date(2026, 11, 30), sleep=lambda s: None)
    assert out["days_written"] == 1
    assert seen and all(c == 42 for c in seen)


# ---------------------------------------------------------------- webhook route


class _Req:
    def __init__(self, body: bytes, headers):
        self._body = body
        self.headers = headers

    async def body(self):
        return self._body


def _signed(payload: dict, secret: str):
    body = json.dumps(payload).encode()
    ts = int(time.time())
    sig = hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
    return body, {"stripe-signature": f"t={ts},v1={sig}"}


def test_webhook_requires_secret(monkeypatch):
    monkeypatch.setattr(api.settings, "SWEEP_SETTER_STRIPE_WEBHOOK_SECRET", None, raising=False)
    resp = asyncio.run(api.sweep_setter_stripe_webhook(_Req(b"{}", {"stripe-signature": "x"}), db=None))
    assert resp.status_code == 503


def test_webhook_rejects_bad_signature(monkeypatch):
    monkeypatch.setattr(api.settings, "SWEEP_SETTER_STRIPE_WEBHOOK_SECRET", "whsec_test", raising=False)
    body, headers = _signed({"id": "evt_1", "type": "x", "data": {"object": {}}}, "whsec_other")
    resp = asyncio.run(api.sweep_setter_stripe_webhook(_Req(body, headers), db=None))
    assert resp.status_code == 400


def test_webhook_dispatches_verified_event(monkeypatch):
    pytest.importorskip("stripe")
    monkeypatch.setattr(api.settings, "SWEEP_SETTER_STRIPE_WEBHOOK_SECRET", "whsec_test", raising=False)
    got = {}

    def handler(db, obj):
        got["obj"] = obj
        return "provisioning"

    monkeypatch.setitem(svc.STRIPE_HANDLERS, "checkout.session.completed", handler)
    payload = {"id": "evt_1", "object": "event", "type": "checkout.session.completed",
               "data": {"object": {"id": "cs_1", "object": "checkout.session", "client_reference_id": str(ORG_ID)}}}
    body, headers = _signed(payload, "whsec_test")
    resp = asyncio.run(api.sweep_setter_stripe_webhook(_Req(body, headers), db=None))
    assert resp.status_code == 200
    assert got["obj"]["client_reference_id"] == str(ORG_ID)


# ---------------------------------------------------------------- ai_usage + owner preview


def test_parse_ai_usage():
    stats = partner.parse_partner_stats({
        "total_leads": 3,
        "ai_usage": {"calls": 1234, "input_tokens": 10, "output_tokens": 5, "cache_write_tokens": 2,
                     "cache_read_tokens": 7, "estimated_cost_usd": 12.34567},
    })
    assert stats["ai_usage"] == {"calls": 1234, "input_tokens": 10, "output_tokens": 5,
                                 "cache_write_tokens": 2, "cache_read_tokens": 7, "estimated_cost_usd": 12.3457}
    assert partner.parse_partner_stats({"total_leads": 1})["ai_usage"] is None
    # Top-level ai_usage next to a nested stats block.
    nested = partner.parse_partner_stats({"stats": {"total_leads": 1}, "ai_usage": {"calls": 2}})
    assert nested["ai_usage"]["calls"] == 2 and nested["ai_usage"]["estimated_cost_usd"] is None


class _Rows:
    def filter(self, *_):
        return self

    def all(self):
        return []


@pytest.fixture
def dash(monkeypatch):
    monkeypatch.setattr(api, "_org_today", lambda db, org_id: date(2026, 12, 1))
    monkeypatch.setattr(api, "_org_id", lambda user: ORG_ID)
    api._stats_cache.clear()
    return SimpleNamespace(query=lambda *a: _Rows())


def test_dashboard_requires_live_or_owner(dash, monkeypatch):
    from fastapi import HTTPException

    monkeypatch.setattr(api.svc, "get_account", lambda db, oid: None)
    monkeypatch.setattr(api, "_can_preview", lambda user, db: False)
    monkeypatch.setattr(api, "get_closeloop_token", lambda db, oid: None)
    with pytest.raises(HTTPException) as e:
        api.get_dashboard(start=None, end=None, days=30, db=dash, current_user=SimpleNamespace())
    assert e.value.status_code == 409


def test_owner_preview_is_all_zero_when_nothing_connected(dash, monkeypatch):
    monkeypatch.setattr(api.svc, "get_account", lambda db, oid: None)
    monkeypatch.setattr(api, "_can_preview", lambda user, db: True)
    monkeypatch.setattr(api, "get_closeloop_token", lambda db, oid: None)
    out = api.get_dashboard(start=None, end=None, days=30, db=dash, current_user=SimpleNamespace())
    assert out.source == "none" and len(out.series) == 30
    assert out.total_leads == 0 and all(p.leads == 0 for p in out.series)
    assert all(s.count == 0 for s in out.stages)
    assert out.conversations == out.ai_active == out.handed_off == 0 and out.lead_quality is None
    assert out.ai_usage.calls == 0 and out.ai_usage.estimated_cost_usd == 0.0
    assert out.end == "2026-12-01"


def test_owner_preview_zero_series_matches_explicit_range(dash, monkeypatch):
    monkeypatch.setattr(api.svc, "get_account", lambda db, oid: None)
    monkeypatch.setattr(api, "_can_preview", lambda user, db: True)
    monkeypatch.setattr(api, "get_closeloop_token", lambda db, oid: None)
    out = api.get_dashboard(
        start=date(2026, 11, 25), end=date(2026, 12, 1), days=90, db=dash, current_user=SimpleNamespace()
    )
    assert out.start == "2026-11-25" and out.end == "2026-12-01"
    assert [p.date for p in out.series][0] == "2026-11-25" and len(out.series) == 7


def test_closeloop_integration_shows_dashboard_without_purchase(dash, monkeypatch):
    monkeypatch.setattr(api.svc, "get_account", lambda db, oid: None)
    monkeypatch.setattr(api, "_can_preview", lambda user, db: False)
    monkeypatch.setattr(api, "get_closeloop_token", lambda db, oid: object())
    monkeypatch.setattr(api, "token_subdomain", lambda tok: "knight")
    monkeypatch.setattr(api, "fetch_stats", lambda sub, start=None, end=None: dict(
        total_leads=50, ai_active=1, handed_off=2, invited=6, booked=3, showed_up=1, conversations=9, lead_quality=4.0))
    out = api.get_dashboard(start=None, end=None, days=30, db=dash, current_user=SimpleNamespace())
    assert out.source == "closeloop" and out.total_leads == 50 and out.ai_usage is None
    assert [s.count for s in out.stages] == [6, 3, 1, 0]


def test_live_dashboard_returns_ai_usage(dash, monkeypatch):
    acct = _acct(SweepSetterStatus.LIVE, cid=8)
    monkeypatch.setattr(api.svc, "get_account", lambda db, oid: acct)
    monkeypatch.setattr(api.partner, "get_stats", lambda cid, start=None, end=None: partner.parse_partner_stats(
        {"total_leads": 4, "closed": 1, "ai_usage": {"calls": 9, "estimated_cost_usd": 1.5}}))
    out = api.get_dashboard(start=None, end=None, days=7, db=dash, current_user=SimpleNamespace())
    assert out.source == "partner" and out.ai_usage.calls == 9 and out.ai_usage.estimated_cost_usd == 1.5


def test_dashboard_uses_page_date_range(dash, monkeypatch):
    acct = _acct(SweepSetterStatus.LIVE, cid=8)
    monkeypatch.setattr(api.svc, "get_account", lambda db, oid: acct)
    seen = {}

    def get_stats(cid, start=None, end=None):
        seen.update(start=start, end=end)
        return partner.parse_partner_stats({"total_leads": 1})

    monkeypatch.setattr(api.partner, "get_stats", get_stats)
    out = api.get_dashboard(start=date(2026, 11, 1), end=date(2026, 11, 30), days=90, db=dash,
                            current_user=SimpleNamespace())
    assert seen == {"start": date(2026, 11, 1), "end": date(2026, 11, 30)}
    assert len(out.series) == 30 and out.series[0].date == "2026-11-01"


def test_dashboard_rejects_bad_window():
    from fastapi import HTTPException

    with pytest.raises(HTTPException):
        api._resolve_window(date(2026, 12, 2), date(2026, 12, 1), 90, date(2026, 12, 3))
    with pytest.raises(HTTPException):
        api._resolve_window(date(2025, 1, 1), date(2026, 12, 1), 90, date(2026, 12, 3))
    assert api._resolve_window(None, None, 7, date(2026, 12, 3)) == (date(2026, 11, 27), date(2026, 12, 3), 7)


def test_login_link_parses_and_requires_live(monkeypatch):
    from fastapi import HTTPException

    monkeypatch.setattr(partner, "_request", lambda method, path, **kw: {"login_url": "https://k.sweepai.site/x"})
    assert partner.login_link(4) == "https://k.sweepai.site/x"
    monkeypatch.setattr(partner, "_request", lambda method, path, **kw: {"url": "http://insecure"})
    assert partner.login_link(4) is None

    monkeypatch.setattr(api, "_org_id", lambda user: ORG_ID)
    monkeypatch.setattr(api.svc, "get_account", lambda db, oid: _acct(SweepSetterStatus.PROVISIONING))
    with pytest.raises(HTTPException) as e:
        api.create_login_link(db=None, current_user=SimpleNamespace())
    assert e.value.status_code == 409
    monkeypatch.setattr(api.svc, "get_account", lambda db, oid: _acct(SweepSetterStatus.LIVE))
    monkeypatch.setattr(api.partner, "login_link", lambda cid: "https://k.sweepai.site/go")
    assert api.create_login_link(db=None, current_user=SimpleNamespace()) == {"url": "https://k.sweepai.site/go"}


def test_dashboard_url(monkeypatch):
    assert api._dashboard_url(None, ORG_ID, _acct(SweepSetterStatus.LIVE)) == "https://k.sweepai.site"
    monkeypatch.setattr(api, "get_closeloop_token", lambda db, oid: SimpleNamespace(account_id="knight.closeloopdm.com"))
    assert api._dashboard_url(None, ORG_ID, None) == "https://knight.closeloopdm.com"
    monkeypatch.setattr(api, "get_closeloop_token", lambda db, oid: None)
    assert api._dashboard_url(None, ORG_ID, _acct(SweepSetterStatus.CANCELLED)) is None


# ---------------------------------------------------------------- owner demo (no payment)


def test_demo_start_provisions_without_stripe(org, calls, monkeypatch):
    monkeypatch.setattr(svc, "get_account", lambda db, oid: None)
    monkeypatch.setattr(svc.partner, "create_client", lambda **kw: {"id": 9, "status": "provisioning"})
    db = _Db(org)
    acct = svc.start_without_payment(db, org, "owner@example.com")
    assert acct.status == SweepSetterStatus.PROVISIONING and acct.partner_client_id == 9
    assert acct.stripe_subscription_id is None and svc.is_unpaid(acct)
    assert db.added == [acct]


def test_demo_start_refused_when_setter_exists(org, calls, monkeypatch):
    acct = _acct(SweepSetterStatus.LIVE)
    monkeypatch.setattr(svc, "get_account", lambda db, oid: acct)
    with pytest.raises(svc.DemoError):
        svc.start_without_payment(_Db(org), org, None)


def test_demo_reset_deletes_client_and_row(calls):
    acct = SweepSetterAccount(org_id=ORG_ID, slug="k", status=SweepSetterStatus.LIVE, partner_client_id=9)
    db = _Db()
    svc.reset_unpaid(db, acct)
    assert ("delete", 9) in calls and ("disconnect", ORG_ID) in calls and db.deleted is acct


def test_demo_reset_never_touches_paid_setter(calls):
    with pytest.raises(svc.DemoError):
        svc.reset_unpaid(_Db(), _acct(SweepSetterStatus.LIVE))
    assert calls == []


def test_demo_endpoints_owner_only(monkeypatch):
    monkeypatch.setattr(api, "_can_preview", lambda user, db: False)
    user = SimpleNamespace(org_id=ORG_ID, selected_org_id=ORG_ID)
    for fn in (api.start_demo, api.reset_demo):
        with pytest.raises(api.HTTPException) as e:
            fn(db=_Db(), current_user=user)
        assert e.value.status_code == 403


def test_checkout_reference_only_uses_characters_stripe_keeps():
    # Stripe silently drops a Payment Link / Buy Button client_reference_id with any other
    # character, which would leave the purchase with no org.
    import re

    ref = svc.client_reference_for_org(ORG_ID)
    assert re.fullmatch(r"[A-Za-z0-9_-]{1,200}", ref)
    assert svc.org_id_from_client_reference(ref) == ORG_ID


from tests.test_instagram_dm_ingest import db, pg  # noqa: E402,F401  (fixtures)


@pg
def test_worker_refresh_releases_its_lock_and_skips_while_held(db, monkeypatch):
    from sqlalchemy import create_engine, text

    from tests.test_instagram_dm_ingest import PG_URL

    monkeypatch.setattr(svc, "_refresh_setter_rows", lambda _db: {"checked": 7})
    other = create_engine(PG_URL)
    try:
        with other.connect() as holder:
            key = {"k": svc.SETTER_REFRESH_LOCK_KEY}
            assert holder.execute(text("select pg_try_advisory_lock(:k)"), key).scalar()
            assert svc.refresh_provisioning_accounts(db) == {"checked": 0}
            holder.execute(text("select pg_advisory_unlock(:k)"), key)
            holder.commit()
        assert svc.refresh_provisioning_accounts(db) == {"checked": 7}
        # Released after the run: another connection can take it, and a second run works.
        with other.connect() as probe:
            assert probe.execute(text("select pg_try_advisory_lock(:k)"), key).scalar()
            probe.execute(text("select pg_advisory_unlock(:k)"), key)
            probe.commit()
        assert svc.refresh_provisioning_accounts(db) == {"checked": 7}
    finally:
        other.dispose()

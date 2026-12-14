"""Org report API against Postgres: who may read and change what, validation, the test
send, and the latest report. One rolled-back transaction per test."""
import os
import uuid
from datetime import date, datetime, timedelta

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


@pytest.fixture()
def db(monkeypatch):
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    monkeypatch.setattr(session, "commit", session.flush)
    monkeypatch.setattr(session, "rollback", lambda: None)
    try:
        yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


def _org_user(db, role):
    from app.models.organization import Organization
    from app.models.user import User, UserRole

    o = Organization(id=uuid.uuid4(), name=f"api-{uuid.uuid4().hex[:6]}", timezone="America/Chicago")
    db.add(o)
    db.flush()
    u = User(id=uuid.uuid4(), org_id=o.id, email=f"{uuid.uuid4().hex[:8]}@example.test", role=getattr(UserRole, role))
    db.add(u)
    db.flush()
    return o, u


def _client(db, user):
    from app.api import org_reports
    from app.api.deps import get_current_user
    from app.db.session import get_db

    app = FastAPI()
    app.include_router(org_reports.router, prefix="/org-reports")
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


def _report(db, org, start, status, html="<p>hi</p>"):
    from app.models.org_report import OrgReport

    r = OrgReport(org_id=org.id, period_start=start, period_end=start + timedelta(days=6), status=status,
                  subject="Your week", html=html, ai_used=True,
                  sent_at=datetime(2026, 12, 7, 14) if status == "sent" else None)
    db.add(r)
    db.flush()
    return r


def test_member_reads_settings_but_cannot_change_them(db):
    org, member = _org_user(db, "MEMBER")
    c = _client(db, member)
    r = c.get("/org-reports/settings")
    assert r.status_code == 200, r.text
    assert r.json()["enabled"] is True and r.json()["weekday"] == 0 and r.json()["timezone"] == "America/Chicago"
    assert c.patch("/org-reports/settings", json={"enabled": False}).status_code == 403
    assert c.post("/org-reports/test").status_code == 403
    assert c.get("/org-reports/latest").status_code == 403  # it lists lead contact details


def test_admin_updates_and_validation(db):
    org, admin = _org_user(db, "ADMIN")
    org.notification_settings = {"funnel_leads": {"recipients": ["a@b.test"]}}
    db.flush()
    c = _client(db, admin)
    r = c.patch("/org-reports/settings", json={"weekday": 4, "send_hour": 7})
    assert r.status_code == 200, r.text
    assert (r.json()["weekday"], r.json()["send_hour"], r.json()["enabled"]) == (4, 7, True)
    db.refresh(org)
    assert org.notification_settings["org_report"] == {"enabled": True, "weekday": 4, "send_hour": 7}
    assert org.notification_settings["funnel_leads"] == {"recipients": ["a@b.test"]}
    assert c.patch("/org-reports/settings", json={"weekday": 7}).status_code == 422
    assert c.patch("/org-reports/settings", json={"send_hour": 24}).status_code == 422
    assert c.patch("/org-reports/settings", json={"enabled": False}).json()["enabled"] is False


def test_settings_are_per_selected_org(db):
    a, admin = _org_user(db, "ADMIN")
    b, _ = _org_user(db, "ADMIN")
    _report(db, b, date(2026, 11, 30), "sent")
    c = _client(db, admin)
    assert c.get("/org-reports/settings").json()["last_status"] is None  # b's report never shows in a's view
    assert c.get("/org-reports/latest").json() is None


def test_latest_skips_pending_and_shows_newest(db):
    org, admin = _org_user(db, "OWNER")
    _report(db, org, date(2026, 11, 23), "sent", html="<p>old</p>")
    _report(db, org, date(2026, 11, 30), "pending", html=None)
    c = _client(db, admin)
    got = c.get("/org-reports/latest").json()
    assert got["period_start"] == "2026-11-23" and got["html"] == "<p>old</p>" and got["status"] == "sent"
    s = c.get("/org-reports/settings").json()
    assert s["last_period_start"] == "2026-11-23" and s["last_sent_at"].startswith("2026-12-07")


def test_test_send_reports_missing_setup_and_sends_without_storing(db, monkeypatch):
    from app.models.org_report import OrgReport
    from app.services import funnel_lead_notifications as fln
    from app.services import org_report as R
    from app.services import org_report_ai as AI
    from app.services import org_report_facts as F
    from app.services.org_report_facts import OK, Fact, Section

    org, admin = _org_user(db, "ADMIN")
    c = _client(db, admin)
    monkeypatch.setattr(fln, "resolve_recipients", lambda *a, **k: [])
    r = c.post("/org-reports/test").json()
    assert r["success"] is False and "No recipients" in r["message"]

    monkeypatch.setattr(fln, "resolve_recipients", lambda *a, **k: ["owner@org.test"])
    monkeypatch.setattr(fln, "_brevo_configured", lambda: True)
    monkeypatch.setattr(R, "build_sections", lambda *a, **k: [
        Section("kpis", OK, facts=[Fact("K1", "kpi", "Cash: $5", {"label": "Cash", "value": 5.0, "kind": "currency"})])])
    monkeypatch.setattr(F, "has_matrix_access", lambda *a, **k: False)
    monkeypatch.setattr(AI, "generate", lambda *a, **k: (None, {"prompt_version": "v1.0", "error": "llm_unavailable"}))
    sent = []
    monkeypatch.setattr(R, "send_html", lambda s, b, to: sent.append((s, to)) or len(to))
    r = c.post("/org-reports/test").json()
    assert r["success"] is True and "data only" in r["message"] and r["ai_used"] is False
    assert sent[0][0].startswith("[Test] Your week at ") and sent[0][1] == ["owner@org.test"]
    assert db.query(OrgReport).filter(OrgReport.org_id == org.id).count() == 0  # the scheduled report is untouched

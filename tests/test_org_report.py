"""Weekly org report: settings, schedule, rendering, and the claim/build/send path.

Rendering and scheduling are unit tests; the claim, send, retry and digest hand-off run on
Postgres (TEST_POSTGRES_URL) inside a rolled-back transaction.
"""
import os
import uuid
from datetime import date, datetime, timedelta
from types import SimpleNamespace

import pytest

from app.services import org_report as R
from app.services import org_report_facts as F
from app.services.org_report_facts import INSUFFICIENT, OK, PARTIAL, UNAVAILABLE, Fact, Horizon, Section


def _org(tz="UTC", bag=None, name="Acme"):
    return SimpleNamespace(id=uuid.uuid4(), name=name, timezone=tz, notification_settings=bag)


# ----- settings ---------------------------------------------------------------------------


def test_settings_default_follows_the_old_pipeline_email():
    assert R.get_settings(_org()) == {"enabled": True, "weekday": 0, "send_hour": 8}
    off = _org(bag={"pipeline_followups": {"enabled": False, "send_hour": 6}})
    assert R.get_settings(off) == {"enabled": False, "weekday": 0, "send_hour": 6}
    own = _org(bag={"pipeline_followups": {"enabled": False}, "org_report": {"enabled": True, "weekday": 4}})
    assert R.get_settings(own)["enabled"] is True and R.get_settings(own)["weekday"] == 4


def test_settings_tolerate_junk_and_merge_validates():
    org = _org(bag={"org_report": {"weekday": "x", "send_hour": 99}})
    assert R.get_settings(org)["weekday"] == 0 and R.get_settings(org)["send_hour"] == 23
    org = _org(bag={"funnel_leads": {"x": 1}})
    cfg = R.merge_settings(org, {"weekday": 2, "send_hour": 7})
    assert cfg == {"enabled": True, "weekday": 2, "send_hour": 7}
    assert org.notification_settings["funnel_leads"] == {"x": 1}  # other settings untouched
    with pytest.raises(ValueError):
        R.merge_settings(org, {"weekday": 7})
    with pytest.raises(ValueError):
        R.merge_settings(org, {"send_hour": -1})


# ----- schedule ---------------------------------------------------------------------------


def test_due_period_on_the_day_after_the_hour():
    org = _org()
    assert R.due_period(org, datetime(2026, 12, 7, 7, 59)) is None
    p = R.due_period(org, datetime(2026, 12, 7, 8, 0))
    assert (p.start, p.end) == (date(2026, 11, 30), date(2026, 12, 6))


def test_due_period_catches_up_one_day_with_the_same_week():
    org = _org()
    p = R.due_period(org, datetime(2026, 12, 8, 3, 0))  # Tuesday, before the hour: still Monday's report
    assert (p.start, p.end) == (date(2026, 11, 30), date(2026, 12, 6))
    assert R.due_period(org, datetime(2026, 12, 9, 12, 0)) is None  # two days late: wait for next week


def test_due_period_uses_the_org_timezone_and_honours_off():
    org = _org(tz="America/Chicago")
    assert R.due_period(org, datetime(2026, 12, 7, 13, 0)) is None  # 7:00 in Chicago
    assert R.due_period(org, datetime(2026, 12, 7, 14, 0)).end == date(2026, 12, 6)
    assert R.due_period(_org(tz="Not/AZone"), datetime(2026, 12, 7, 9, 0)) is not None  # bad tz falls back to UTC
    off = _org(bag={"org_report": {"enabled": False}})
    assert R.due_period(off, datetime(2026, 12, 7, 12, 0)) is None
    assert not R.is_report_day(off, datetime(2026, 12, 7, 12, 0))
    assert R.is_report_day(_org(), datetime(2026, 12, 7, 1, 0))


# ----- render -----------------------------------------------------------------------------


def _sections(client_id=None):
    return [
        Section("kpis", OK, horizon=Horizon(note="No comparison yet."),
                extra={"window": "Nov 30 to Dec 6", "baseline_window": None},
                facts=[Fact("K1", "kpi", "Cash: $500", {"label": "Cash <b>", "value": 500.0, "kind": "currency",
                                                          "aggregation": "sum", "baseline": None})]),
        Section("leads", OK, facts=[Fact("L1", "lead", "L1: went cold", {
            "client_id": client_id or str(uuid.uuid4()), "name": "Zelda <Rivera>", "email": "zelda@lead.test",
            "phone": "+15555550100", "instagram": "zelda.ig", "event": "went_cold", "why": "went cold on Dec 3"})]),
        Section("content", INSUFFICIENT, reason="3 Instagram posts in the last 28 days; need 8.",
                extra={"link_path": "/?tab=x"}),
        Section("ads", UNAVAILABLE, reason="No Meta ad account connected."),
        Section("roadmap", OK, extra={"link_path": "/?tab=roadmap"}, facts=[
            Fact("R1", "task", "Roadmap task (this week): Script VSL", {"title": "Script VSL", "when": "this week", "sop": "S1"}),
            Fact("R2", "task", "Roadmap task: Old", {"title": "Old", "when": "unfinished from last week", "sop": None}),
            Fact("S1", "sop", 'SOP "VSL"', {"resource_id": "doc/../1?x=<y>", "title": "How to <VSL>"}),
        ]),
    ]


PERIOD = F.Period(date(2026, 11, 30), date(2026, 12, 6))


def test_render_without_ai_shows_data_reasons_and_safe_links(monkeypatch):
    monkeypatch.setattr(R.settings, "FRONTEND_URL", "https://app.test/")
    subject, body = R.render("Acme <Co>", PERIOD, _sections(), None, ai_attempted=True, cfg=R.DEFAULTS)
    assert subject == "Your week at Acme <Co>: Nov 30 to Dec 6"
    assert "Acme &lt;Co&gt;" in body and "<Co>" not in body
    assert "AI recommendations are not available this week" in body
    assert "Cash &lt;b&gt;" in body and "No comparison yet." in body
    assert "Zelda &lt;Rivera&gt;" in body and "mailto:zelda@lead.test" in body and "instagram.com/zelda.ig" in body
    assert "3 Instagram posts in the last 28 days; need 8." in body  # insufficient: the reason is shown
    assert "Ads actions" not in body  # unavailable: the section is left out
    assert "https://app.test/?sop=doc%2F..%2F1%3Fx%3D%3Cy%3E" in body and "How to &lt;VSL&gt;" in body
    assert "(carried over)" in body and "Sent every Monday" in body
    assert "AI-generated" not in body


def test_render_with_ai_uses_only_validated_items(monkeypatch):
    monkeypatch.setattr(R.settings, "FRONTEND_URL", "https://app.test")
    out = {"action_items": [{"title": "Do <it>", "detail": "x", "facts": ["R1", "S1"], "sops": ["S1", "K1", "S9"]}],
           "leads": [{"fact": "L1", "reason": "Hot <lead>"}], "ads": [], "roadmap": [{"fact": "R2", "why": "Due", "sop": None}],
           "content": {"double_down": [], "new_angles": [], "avoid": []}}
    subject, body = R.render("Acme", PERIOD, _sections(), out, ai_attempted=True, cfg=R.DEFAULTS)
    assert subject == "Your week at Acme: 1 action item"
    assert "Do &lt;it&gt;" in body and "Hot &lt;lead&gt;" in body
    assert body.count("?sop=") == 1  # K1 and an unknown S9 never become links
    assert "not available this week" not in body and "AI-generated" in body
    roadmap = body.split("Roadmap focus", 1)[1]
    assert "Old" in roadmap and "Script VSL" not in roadmap  # the AI's pick, not the full list


def test_nothing_to_report_when_every_section_is_thin():
    assert not R.has_anything([Section("kpis", INSUFFICIENT), Section("leads", UNAVAILABLE)])
    assert R.has_anything([Section("kpis", PARTIAL, facts=[Fact("K1", "kpi", "x")])])


# ----- Postgres: claim, build, send, retry ------------------------------------------------

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")
NOW = datetime(2026, 12, 7, 9, 0)  # Monday 09:00 UTC
WEEK = date(2026, 11, 30)
PERIOD_ROW = F.Period(WEEK, WEEK + timedelta(days=6))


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
    monkeypatch.setattr(R, "NEW_CLAIMS_PER_PASS", 1000)
    try:
        yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


@pytest.fixture()
def mail(monkeypatch):
    from app.services import funnel_lead_notifications as fln
    from app.services import onboarding_email

    box = SimpleNamespace(sent=[], ok=True)
    monkeypatch.setattr(fln, "resolve_recipients", lambda *a, **k: ["owner@org.test"])
    monkeypatch.setattr(fln, "_brevo_configured", lambda: True)
    monkeypatch.setattr(onboarding_email, "send_onboarding_email",
                        lambda to, s, b: box.sent.append((to, s, b)) or box.ok)
    return box


def _db_org(db):
    from app.models.organization import Organization

    o = Organization(id=uuid.uuid4(), name=f"rep-{uuid.uuid4().hex[:6]}", timezone="UTC")
    db.add(o)
    db.flush()
    return o


def _client(db, org):
    from app.models.client import Client

    c = Client(id=uuid.uuid4(), org_id=org.id, first_name="Ana", last_name="R", lifecycle_state="cold_lead", meta={})
    db.add(c)
    db.flush()
    return c


def _notification(db, org, client, day):
    from app.models.pipeline_notification import PipelineNotification, PipelineNotificationKind as K

    pn = PipelineNotification(org_id=org.id, client_id=client.id, kind=K.WENT_COLD, priority="high",
                              title="went cold", transition_date=day)
    db.add(pn)
    db.flush()
    return pn


def _stub_build(monkeypatch, sections):
    monkeypatch.setattr(R, "build_sections", lambda *a, **k: sections)
    monkeypatch.setattr(F, "has_matrix_access", lambda *a, **k: False)


def _row(db, org, start=WEEK):
    from app.models.org_report import OrgReport

    return db.query(OrgReport).filter(OrgReport.org_id == org.id, OrgReport.period_start == start).one_or_none()


@pg
def test_claim_once_build_send_and_stamp_followups(db, mail, monkeypatch):
    org = _db_org(db)
    lead = _client(db, org)
    pn = _notification(db, org, lead, date(2026, 12, 3))
    _stub_build(monkeypatch, _sections(str(lead.id)))

    scheduled = []
    sched = lambda org_id, start: scheduled.append((org_id, start))  # noqa: E731
    R.flush_due_org_reports(db, now=NOW, schedule=sched)
    assert [s for s in scheduled if s[0] == org.id] == [(org.id, WEEK)]
    R.flush_due_org_reports(db, now=NOW + timedelta(minutes=5), schedule=sched)
    assert [s for s in scheduled if s[0] == org.id] == [(org.id, WEEK)]  # claimed once

    calls = []
    status = R.generate_and_send(db, org.id, WEEK, now=NOW, llm=lambda *a, **k: calls.append(k) or {"confidence": 0.3})
    row = _row(db, org)
    assert status == "sent" and row.sent_at == NOW and row.ai_used is False and row.error == "rejected"
    assert calls and calls[0]["org_id"] == org.id and calls[0]["feature"] == "org_report"
    assert len(mail.sent) == 1 and "mailto:zelda@lead.test" in mail.sent[0][2]
    db.refresh(pn)
    assert pn.emailed_at == NOW  # the daily email will not repeat it
    assert R.generate_and_send(db, org.id, WEEK, now=NOW) is None  # not pending any more: no second send
    assert len(mail.sent) == 1


@pg
def test_followups_of_other_orgs_are_never_stamped(db, mail, monkeypatch):
    mine, other = _db_org(db), _db_org(db)
    theirs = _client(db, other)
    pn = _notification(db, other, theirs, date(2026, 12, 3))
    _stub_build(monkeypatch, _sections(str(theirs.id)))  # a forged lead id from another org
    R._claim(db, mine.id, PERIOD_ROW, NOW)
    assert R.generate_and_send(db, mine.id, WEEK, now=NOW, llm=lambda *a, **k: {}) == "sent"
    db.refresh(pn)
    assert pn.emailed_at is None


@pg
def test_send_failure_backs_off_then_gives_up(db, mail, monkeypatch):
    org = _db_org(db)
    _stub_build(monkeypatch, _sections())
    R._claim(db, org.id, PERIOD_ROW, NOW)
    mail.ok = False
    assert R.generate_and_send(db, org.id, WEEK, now=NOW, llm=lambda *a, **k: {"confidence": 0.1}) == "generated"
    row = _row(db, org)
    assert row.email_attempts == 1 and row.email_next_attempt_at == NOW + timedelta(minutes=5)
    assert row.error == "send failed; will retry"

    R.flush_due_org_reports(db, now=NOW + timedelta(minutes=1), schedule=lambda *a: None)
    assert row.email_attempts == 1  # backoff not over: no retry yet
    mail.ok = True
    R.flush_due_org_reports(db, now=NOW + timedelta(minutes=6), schedule=lambda *a: None)
    assert row.status == "sent" and row.error is None

    org2 = _db_org(db)
    R._claim(db, org2.id, PERIOD_ROW, NOW)
    mail.ok = False
    R.generate_and_send(db, org2.id, WEEK, now=NOW, llm=lambda *a, **k: {})
    row2 = _row(db, org2)
    for _ in range(R.MAX_SEND_ATTEMPTS - 1):
        R.send_stored(db, row2, org2, now=NOW)
    assert row2.status == "failed" and row2.sent_at is None


@pg
def test_no_recipients_or_no_data_skips(db, mail, monkeypatch):
    from app.services import funnel_lead_notifications as fln

    org = _db_org(db)
    _stub_build(monkeypatch, [Section("kpis", INSUFFICIENT, reason="none")])
    R._claim(db, org.id, PERIOD_ROW, NOW)
    assert R.generate_and_send(db, org.id, WEEK, now=NOW, llm=lambda *a, **k: pytest.fail("no LLM call")) == "skipped"
    assert _row(db, org).error == "no data for any section" and not mail.sent

    org2 = _db_org(db)
    _stub_build(monkeypatch, _sections())
    monkeypatch.setattr(fln, "resolve_recipients", lambda *a, **k: [])
    R._claim(db, org2.id, PERIOD_ROW, NOW)
    assert R.generate_and_send(db, org2.id, WEEK, now=NOW, llm=lambda *a, **k: {}) == "skipped"
    assert _row(db, org2).error == "no recipients" and not mail.sent


@pg
def test_build_crash_stays_pending_and_is_retried_when_stale(db, mail, monkeypatch):
    org = _db_org(db)

    def boom(*a, **k):
        raise RuntimeError("db hiccup")

    monkeypatch.setattr(R, "build_sections", boom)
    R._claim(db, org.id, PERIOD_ROW, NOW)
    assert R.generate_and_send(db, org.id, WEEK, now=NOW + timedelta(minutes=1)) == "pending"
    assert _row(db, org).error == "build failed: RuntimeError"

    scheduled = []
    R.flush_due_org_reports(db, now=NOW + timedelta(minutes=10), schedule=lambda o, s: scheduled.append(o))
    assert org.id not in scheduled  # not stale yet
    R.flush_due_org_reports(db, now=NOW + timedelta(minutes=45), schedule=lambda o, s: scheduled.append(o))
    assert org.id in scheduled


@pg
def test_old_rows_are_pruned(db):
    from app.models.org_report import OrgReport

    org = _db_org(db)
    old = date(2026, 1, 5)
    R._claim(db, org.id, F.Period(old, old + timedelta(days=6)), NOW)
    R._claim(db, org.id, PERIOD_ROW, NOW)
    R.flush_due_org_reports(db, now=NOW, schedule=lambda *a: None)
    assert {r.period_start for r in db.query(OrgReport).filter(OrgReport.org_id == org.id)} == {WEEK}


@pg
def test_daily_leads_email_waits_on_the_report_day(db, mail):
    from app.services.pipeline_digest import _flush_one_org

    org = _db_org(db)
    _notification(db, org, _client(db, org), date(2026, 12, 6))
    assert _flush_one_org(db, org.id, NOW) is False and not mail.sent  # Monday: the weekly report covers it
    assert _flush_one_org(db, org.id, NOW + timedelta(days=1)) is True and len(mail.sent) == 1


def test_fact_ids_become_names_for_the_reader():
    facts = {f.id: f for s in _sections() for f in s.facts}
    out = R.humanize_ids({"action_items": [{"title": "Call L1 today", "detail": "Behind on Cash <b> (K1, R1). Use S1.",
                                            "facts": ["L1", "K1"], "sops": ["S1"]}],
                          "leads": [{"fact": "L1", "reason": "Went cold (see L1)"}]}, facts)
    a = out["action_items"][0]
    assert a["title"] == "Call Zelda <Rivera> today"
    assert a["detail"] == 'Behind on Cash <b>. Use the "How to <VSL>" SOP.'
    assert a["facts"] == ["L1", "K1"] and a["sops"] == ["S1"]  # id fields untouched
    assert out["leads"][0] == {"fact": "L1", "reason": "Went cold"}
    assert R.humanize_ids(None, facts) is None


def test_rendered_report_never_shows_raw_ids(monkeypatch):
    out = {"action_items": [{"title": "Re-engage L1 and K9", "detail": "L1 went cold (L1).", "facts": ["L1"], "sops": []}],
           "leads": [], "ads": [], "roadmap": [], "content": {"double_down": [], "new_angles": [], "avoid": []}}
    _, body = R.render("Acme", PERIOD, _sections(), out, ai_attempted=True, cfg=R.DEFAULTS)
    assert "Re-engage Zelda &lt;Rivera&gt; and this" in body and "L1" not in body and "K9" not in body


# ----- sender ------------------------------------------------------------------------------


def test_reports_send_through_the_global_onboarding_brevo_sender(monkeypatch):
    """Scheduled and test reports must go out from the same global Brevo account and sender
    as onboarding invites (BREVO_API_KEY + SUDO_ADMIN_EMAIL), never an org's own Brevo."""
    import app.services.onboarding_email as onboarding_email

    calls = []

    def fake_send(to_email, subject, html, *a, **k):
        calls.append((to_email, subject))
        return to_email != "fails@example.com"

    monkeypatch.setattr(onboarding_email, "send_onboarding_email", fake_send)
    sent = R.send_html("Weekly report", "<p>hi</p>", ["a@example.com", "fails@example.com"])
    assert sent == 1
    assert calls == [("a@example.com", "Weekly report"), ("fails@example.com", "Weekly report")]

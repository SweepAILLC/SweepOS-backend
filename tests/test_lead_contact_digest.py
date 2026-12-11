"""Daily leads digest: contact details under each card.

Unit tests for the cleaners and the rendered HTML; Postgres tests (TEST_POSTGRES_URL) for
org scoping and the flush path.
"""
import os
import uuid
from datetime import datetime, timedelta

import pytest

from app.models.pipeline_notification import PipelineNotification, PipelineNotificationKind as K
from app.services.lead_contact import (
    LeadContact,
    clean_email,
    clean_instagram,
    clean_phone,
    contact_links_html,
    display_name,
)
from app.services.pipeline_digest import render_digest


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("ana@lead.test", "ana@lead.test"),
        ("  ana@lead.test ", "ana@lead.test"),
        ("not-an-email", None),
        ("a@b", None),
        ("x'@evil.com", None),
        ("<script>@x.com", None),
        ("", None),
        (None, None),
    ],
)
def test_clean_email(raw, expected):
    assert clean_email(raw) == expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("+1 (555) 555-0123", "+15555550123"),
        ("555.555.0123", "5555550123"),
        ("12345", None),
        ("1" * 16, None),
        ("call me", None),
        ("javascript:alert(1)", None),
        (None, None),
    ],
)
def test_clean_phone(raw, expected):
    assert clean_phone(raw) == expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("@ana.rivera", "ana.rivera"),
        ("ana_rivera", "ana_rivera"),
        ("https://www.instagram.com/ana.rivera/", "ana.rivera"),
        ("instagram.com/ana.rivera?igsh=abc", "ana.rivera"),
        ("https://evil.com/ana", None),
        ("https://instagram.com/", None),
        ("ana rivera", None),
        ("a" * 31, None),
        ("javascript:alert(1)", None),
        ("", None),
    ],
)
def test_clean_instagram(raw, expected):
    assert clean_instagram(raw) == expected


def test_display_name_falls_back():
    assert display_name(" Ana ", "Rivera", None) == "Ana Rivera"
    assert display_name(None, None, "ana@lead.test") == "ana"
    assert display_name(None, None, None) == "Unnamed lead"


def test_contact_links_build_safe_hrefs():
    c = LeadContact(uuid.uuid4(), "Ana", "ana+vip@lead.test", "+15555550123", "ana.rivera")
    out = contact_links_html(c)
    assert "mailto:ana+vip@lead.test" in out
    assert "tel:+15555550123" in out
    assert "https://instagram.com/ana.rivera" in out and "@ana.rivera" in out


def test_contact_links_when_nothing_on_file():
    c = LeadContact(uuid.uuid4(), "Ana", None, None, None)
    assert "No contact details on file" in contact_links_html(c)
    assert contact_links_html(None) == ""


def _row(client_id, title, priority="high", score=None):
    return PipelineNotification(
        client_id=client_id, kind=K.WENT_COLD, priority=priority, title=title,
        lead_score=score, created_at=datetime.utcnow(),
    )


def test_render_digest_shows_contacts_and_escapes_title():
    cid = uuid.uuid4()
    rows = [_row(cid, "<b>Ana</b> went cold", score=80), _row(uuid.uuid4(), "Ben went cold")]
    contacts = {cid: LeadContact(cid, "Ana", "ana@lead.test", None, "ana")}
    subject, body = render_digest(rows, "Acme <Coaching>", contacts)
    assert subject.startswith("2 pipeline follow-ups")
    assert "&lt;b&gt;Ana&lt;/b&gt;" in body and "<b>Ana</b>" not in body
    assert "Acme &lt;Coaching&gt;" in body
    assert "mailto:ana@lead.test" in body and "instagram.com/ana" in body
    assert body.count("margin-top:4px") == 1  # a card with no loaded contact gets no line


def test_render_digest_without_contacts():
    subject, body = render_digest([_row(uuid.uuid4(), "Ana went cold")], "Acme")
    assert subject.startswith("1 pipeline follow-up ")
    assert "mailto:" not in body


# ----- Postgres -------------------------------------------------------------------------

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


@pytest.fixture()
def db():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    try:
        yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


def _org(db):
    from app.models.organization import Organization

    o = Organization(id=uuid.uuid4(), name=f"lc-test-{uuid.uuid4().hex[:6]}", timezone="UTC")
    db.add(o)
    db.flush()
    return o


def _client(db, org, **kw):
    from app.models.client import Client

    c = Client(id=uuid.uuid4(), org_id=org.id, first_name="Ana", last_name="Rivera",
               lifecycle_state="cold_lead", meta={}, **kw)
    db.add(c)
    db.flush()
    return c


@pg
def test_load_contacts_is_org_scoped(db):
    from app.services.lead_contact import load_contacts

    a, b = _org(db), _org(db)
    mine = _client(db, a, email="mine@lead.test", phone="555 555 0100", instagram="@mine")
    theirs = _client(db, b, email="theirs@lead.test")
    got = load_contacts(db, a.id, [mine.id, theirs.id, None])
    assert set(got) == {mine.id}
    assert got[mine.id].phone == "5555550100" and got[mine.id].instagram == "mine"


@pg
def test_flush_sends_contacts_and_stamps_rows(db, monkeypatch):
    from app.services import funnel_lead_notifications as fln
    from app.services import onboarding_email
    from app.services.pipeline_digest import _flush_one_org

    org = _org(db)
    lead = _client(db, org, email="lead@lead.test", instagram="lead.ig")
    row = PipelineNotification(
        org_id=org.id, client_id=lead.id, kind=K.WENT_COLD, priority="high",
        title="Ana Rivera went cold", transition_date=datetime.utcnow().date(),
    )
    db.add(row)
    db.flush()

    sent = []
    monkeypatch.setattr(fln, "resolve_recipients", lambda *a, **k: ["owner@org.test"])
    monkeypatch.setattr(fln, "_brevo_configured", lambda: True)
    monkeypatch.setattr(onboarding_email, "send_onboarding_email", lambda to, s, b: sent.append((to, s, b)) or True)
    monkeypatch.setattr(db, "commit", db.flush)

    now = datetime(2026, 12, 10, 12)  # a Thursday: not the weekly report's day (Monday)
    assert _flush_one_org(db, org.id, now) is True
    assert len(sent) == 1
    to, subject, body = sent[0]
    assert to == "owner@org.test"
    assert "mailto:lead@lead.test" in body and "instagram.com/lead.ig" in body
    assert row.emailed_at == now
    assert _flush_one_org(db, org.id, now + timedelta(minutes=5)) is False
    assert len(sent) == 1

"""Daily leads digest: contact details under each card.

Unit tests for the cleaners and the rendered HTML; Postgres tests (TEST_POSTGRES_URL) for
org scoping and the flush path.
"""
import os
import uuid

import pytest

from app.services.lead_contact import (
    LeadContact,
    clean_email,
    clean_instagram,
    clean_phone,
    contact_links_html,
    display_name,
)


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

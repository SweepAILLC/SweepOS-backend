"""Integration connection health: classify, pause, notify once, recover.

Runs when TEST_POSTGRES_URL points at a database migrated to head. Every test runs
inside one outer transaction that is rolled back, including the sessions the
service opens for itself.
"""
import os
import uuid
from datetime import datetime, timedelta

import httpx
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from app.models.integration_connection_health import (
    CAPABILITY_CREDENTIALS,
    CAPABILITY_WEBHOOKS,
    STATUS_NEEDS_RECONNECT,
    STATUS_OK,
    IntegrationConnectionHealth,
)
from app.models.pipeline_notification import PipelineNotification
from app.services import integration_health as ih

PG_URL = os.environ.get("TEST_POSTGRES_URL")
MAIN_ORG = uuid.UUID("00000000-0000-0000-0000-000000000001")

STRIPE_EXPIRED = "Expired API Key provided: sk_live_************************TNwv"
FATHOM_401 = "Client error '401 Unauthorized' for url 'https://api.fathom.ai/external/v1/webhooks'"
CALENDLY_SCOPE = (
    'Calendly webhook register failed: organization scope HTTP 403: {"title":"Insufficient scope",'
    '"required_scopes":["webhooks:write"]}'
)
COMPOSIO_403 = "Error code: 403 - {'error': {'message': 'This API key does not have the permissions required'}}"


# --- classification (no database) -------------------------------------------------


@pytest.mark.parametrize(
    "error, attempted, expected",
    [
        (STRIPE_EXPIRED, CAPABILITY_CREDENTIALS, CAPABILITY_CREDENTIALS),
        (FATHOM_401, CAPABILITY_WEBHOOKS, CAPABILITY_CREDENTIALS),  # a rejected key breaks everything
        (CALENDLY_SCOPE, CAPABILITY_WEBHOOKS, CAPABILITY_WEBHOOKS),  # scope only blocks webhooks
        (COMPOSIO_403, CAPABILITY_CREDENTIALS, CAPABILITY_CREDENTIALS),
        ("invalid_grant", CAPABILITY_CREDENTIALS, CAPABILITY_CREDENTIALS),
        ("Client error '400 Bad Request' for url 'https://api.whop.com/api/v1/webhooks'", CAPABILITY_WEBHOOKS, None),
        ("Server error '503 Service Unavailable'", CAPABILITY_CREDENTIALS, None),
        ("timed out", CAPABILITY_CREDENTIALS, None),
        (None, CAPABILITY_CREDENTIALS, None),
    ],
)
def test_classify_failure(error, attempted, expected):
    assert ih.classify_failure(error, attempted) == expected


def test_classify_uses_http_status_on_exceptions():
    req = httpx.Request("GET", "https://example.invalid")
    err = httpx.HTTPStatusError("boom", request=req, response=httpx.Response(401, request=req))
    assert ih.classify_failure(err) == CAPABILITY_CREDENTIALS


def test_secrets_are_masked_in_stored_error():
    cleaned = ih._clean_error("bad key sk_live_abc123XYZ and header Bearer eyJhbGciOi.secret")
    assert "abc123XYZ" not in cleaned and "eyJhbGciOi" not in cleaned
    assert "sk_live_***" in cleaned and "Bearer ***" in cleaned


# --- database-backed ---------------------------------------------------------------

pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


@pytest.fixture()
def conn(monkeypatch):
    engine = create_engine(PG_URL)
    connection = engine.connect()
    outer = connection.begin()
    # A fresh database (CI) has no organizations; local ones often do. Create the org the
    # tests write under inside the rolled-back transaction, so both start the same.
    connection.execute(
        text(
            "insert into organizations (id, name, timezone, mcp_scorecard_write_enabled,"
            " intelligence_setup_required, created_at, updated_at)"
            " values (:id, 'integration-health-test', 'UTC', false, false, now(), now())"
            " on conflict (id) do nothing"
        ),
        {"id": MAIN_ORG},
    )

    def session_factory():
        return Session(bind=connection, join_transaction_mode="create_savepoint")

    # integration_health and inbox_events both open SessionLocal() themselves.
    import app.db.session as db_session

    monkeypatch.setattr(db_session, "SessionLocal", session_factory)
    try:
        yield session_factory
    finally:
        outer.rollback()
        connection.close()
        engine.dispose()


def _rows(factory, provider="stripe"):
    s = factory()
    try:
        return (
            s.query(IntegrationConnectionHealth)
            .filter(IntegrationConnectionHealth.org_id == MAIN_ORG, IntegrationConnectionHealth.provider == provider)
            .all()
        )
    finally:
        s.close()


def _inbox(factory, provider="stripe"):
    s = factory()
    try:
        return (
            s.query(PipelineNotification)
            .filter(
                PipelineNotification.org_id == MAIN_ORG,
                PipelineNotification.dedupe_key.like(f"integration:{provider}:%"),
            )
            .all()
        )
    finally:
        s.close()


@pg
def test_first_failure_marks_broken_and_notifies_once(conn):
    assert ih.record_failure(MAIN_ORG, "stripe", STRIPE_EXPIRED) is True
    assert ih.record_failure(MAIN_ORG, "stripe", STRIPE_EXPIRED) is True

    rows = _rows(conn)
    assert len(rows) == 1
    assert rows[0].status == STATUS_NEEDS_RECONNECT and rows[0].capability == CAPABILITY_CREDENTIALS
    assert rows[0].last_error == "Expired API Key provided: sk_live_***"  # no key fragment stored

    notes = _inbox(conn)
    assert len(notes) == 1
    assert notes[0].category == "integration"
    assert notes[0].title == "Stripe needs to be reconnected"
    assert notes[0].link_url == ih.SETTINGS_LINK
    assert notes[0].priority == "high"


@pg
def test_transient_error_is_not_recorded(conn):
    assert ih.record_failure(MAIN_ORG, "stripe", "Server error '502 Bad Gateway'") is False
    assert _rows(conn) == []
    assert ih.should_attempt(MAIN_ORG, "stripe") is True


@pg
def test_broken_connection_is_paused_then_retested_daily(conn):
    ih.record_failure(MAIN_ORG, "stripe", STRIPE_EXPIRED)
    assert ih.should_attempt(MAIN_ORG, "stripe") is False

    s = conn()
    row = s.query(IntegrationConnectionHealth).filter_by(org_id=MAIN_ORG, provider="stripe").one()
    row.last_checked_at = datetime.utcnow() - ih.RECHECK_AFTER - timedelta(minutes=1)
    s.commit()
    s.close()

    assert ih.should_attempt(MAIN_ORG, "stripe") is True  # the daily re-test
    assert ih.should_attempt(MAIN_ORG, "stripe") is False  # stamped, paused again


@pg
def test_success_recovers_and_a_later_break_notifies_again(conn):
    ih.record_failure(MAIN_ORG, "stripe", STRIPE_EXPIRED)
    ih.record_success(MAIN_ORG, "stripe")
    rows = _rows(conn)
    assert rows[0].status == STATUS_OK and rows[0].last_error is None and rows[0].last_ok_at
    assert ih.should_attempt(MAIN_ORG, "stripe") is True

    # The dedupe key carries the break time, so a new break gets a new notification.
    s = conn()
    s.query(PipelineNotification).filter(PipelineNotification.dedupe_key.like("integration:stripe:%")).update(
        {PipelineNotification.dedupe_key: "integration:stripe:credentials:earlier"}, synchronize_session=False
    )
    s.commit()
    s.close()
    ih.record_failure(MAIN_ORG, "stripe", STRIPE_EXPIRED)
    assert len(_inbox(conn)) == 2


@pg
def test_webhook_scope_only_pauses_webhooks(conn):
    ih.record_failure(MAIN_ORG, "calendly", CALENDLY_SCOPE, attempted=CAPABILITY_WEBHOOKS)
    assert ih.should_attempt(MAIN_ORG, "calendly", CAPABILITY_WEBHOOKS) is False
    assert ih.should_attempt(MAIN_ORG, "calendly") is True  # polling sync keeps running
    note = _inbox(conn, "calendly")[0]
    assert "webhooks:write" in note.body and note.priority == "normal"


@pg
def test_broken_credentials_also_pause_webhooks(conn):
    ih.record_failure(MAIN_ORG, "fathom", FATHOM_401, attempted=CAPABILITY_WEBHOOKS)
    assert ih.should_attempt(MAIN_ORG, "fathom", CAPABILITY_WEBHOOKS) is False
    assert ih.should_attempt(MAIN_ORG, "fathom") is False


@pg
def test_saving_new_credentials_clears_the_mark(conn):
    from app.models.oauth_token import OAuthProvider, OAuthToken

    ih.record_failure(MAIN_ORG, "whop", "401 Unauthorized")
    assert _rows(conn, "whop")

    s = conn()
    token = s.query(OAuthToken).filter_by(org_id=MAIN_ORG, provider=OAuthProvider.WHOP).first()
    if token is None:
        token = OAuthToken(org_id=MAIN_ORG, provider=OAuthProvider.WHOP, access_token="enc-old")
        s.add(token)
        s.commit()
        ih.record_failure(MAIN_ORG, "whop", "401 Unauthorized")  # the insert itself cleared it
    token.access_token = "enc-new"
    s.commit()
    s.close()

    assert _rows(conn, "whop") == []
    assert ih.should_attempt(MAIN_ORG, "whop") is True


@pg
def test_stripe_catchup_stops_calling_a_rejected_key(conn, monkeypatch):
    """The 714-lines-in-6-hours case: after one rejection the loop leaves the org alone."""
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.services import stripe_sync_v2, stripe_webhook_onboard

    s = conn()
    token = s.query(OAuthToken).filter_by(org_id=MAIN_ORG, provider=OAuthProvider.STRIPE).first()
    if token is None:
        token = OAuthToken(org_id=MAIN_ORG, provider=OAuthProvider.STRIPE, access_token="enc")
        s.add(token)
    token.last_webhook_processed_at = None
    s.commit()
    s.close()

    calls = []

    def fake_sync(db, org_id, **kwargs):
        calls.append(org_id)
        return {"error": STRIPE_EXPIRED}

    monkeypatch.setattr(stripe_sync_v2, "sync_stripe_incremental", fake_sync)
    monkeypatch.setattr(stripe_webhook_onboard, "SessionLocal", conn)

    stripe_webhook_onboard.catchup_stripe_recent_for_all_orgs()
    stripe_webhook_onboard.catchup_stripe_recent_for_all_orgs()

    assert calls.count(MAIN_ORG) == 1
    assert len(_inbox(conn)) == 1


@pg
def test_scope_only_change_keeps_the_mark(conn):
    """Composio flips an auth-invalid marker in scope; that is not a reconnect."""
    from app.models.oauth_token import OAuthProvider, OAuthToken

    s = conn()
    token = s.query(OAuthToken).filter_by(org_id=MAIN_ORG, provider=OAuthProvider.COMPOSIO).first()
    if token is None:
        token = OAuthToken(org_id=MAIN_ORG, provider=OAuthProvider.COMPOSIO, access_token="enc")
        s.add(token)
        s.commit()
    s.close()
    ih.record_failure(MAIN_ORG, "composio", COMPOSIO_403)

    s = conn()
    token = s.query(OAuthToken).filter_by(org_id=MAIN_ORG, provider=OAuthProvider.COMPOSIO).one()
    token.scope = (token.scope or "") + " auth_invalid"
    s.commit()
    s.close()

    assert [r.status for r in _rows(conn, "composio")] == [STATUS_NEEDS_RECONNECT]


@pg
def test_webhook_reconcile_success_clears_both_marks(conn, monkeypatch):
    from app.models.organization import Organization
    from app.services import fathom_client, fathom_onboard

    # Give the main org a Fathom key first: saving a key clears marks by itself.
    s = conn()
    s.query(Organization).filter(Organization.id == MAIN_ORG).one().fathom_api_key = "test-key"
    s.commit()
    s.close()
    ih.record_failure(MAIN_ORG, "fathom", FATHOM_401, attempted=CAPABILITY_WEBHOOKS)
    ih.record_failure(MAIN_ORG, "fathom", "403 Forbidden", attempted=CAPABILITY_WEBHOOKS)
    s = conn()
    s.query(IntegrationConnectionHealth).filter_by(org_id=MAIN_ORG, provider="fathom").update(
        {IntegrationConnectionHealth.last_checked_at: datetime.utcnow() - timedelta(days=2)}
    )
    s.commit()
    s.close()
    assert len(ih.broken_for_org(conn(), MAIN_ORG)) == 2

    monkeypatch.setattr(fathom_onboard, "SessionLocal", conn)
    monkeypatch.setattr(fathom_onboard, "fathom_webhook_destination_for_org", lambda org_id: "https://x.invalid/hook")
    monkeypatch.setattr(fathom_client, "decrypt_fathom_api_key", lambda v: v)
    monkeypatch.setattr(fathom_client, "normalize_fathom_api_key", lambda v: v)
    registered = []
    monkeypatch.setattr(
        fathom_onboard,
        "register_fathom_webhook_for_org",
        lambda org_id, force=False: registered.append(org_id) or {"success": True, "webhook_active": True},
    )
    fathom_onboard.reconcile_fathom_webhooks_for_existing_orgs()

    assert str(MAIN_ORG) in registered  # the daily re-test ran
    assert ih.broken_for_org(conn(), MAIN_ORG) == []

"""Pipeline stages + lead score + follow-up notifications end to end on real Postgres.

Runs when TEST_POSTGRES_URL is set (a DB migrated to head). Everything runs
in one outer transaction that is rolled back.
"""
import os
import uuid
from datetime import datetime, timedelta

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


@pytest.fixture()
def db():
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
    from app.models.user import User

    o = Organization(id=uuid.uuid4(), name=f"pn-test-{uuid.uuid4().hex[:6]}")
    db.add(o)
    db.flush()
    u = User(id=uuid.uuid4(), org_id=o.id, email=f"{uuid.uuid4().hex[:8]}@example.test")
    db.add(u)
    db.flush()
    return o, u


def _client(db, org, state, *, days_idle=7.5, **kw):
    from app.models.client import Client

    c = Client(
        id=uuid.uuid4(),
        org_id=org.id,
        first_name="Ana",
        last_name="Rivera",
        email=f"{uuid.uuid4().hex[:8]}@lead.test",
        lifecycle_state=state,
        last_activity_at=datetime.utcnow() - timedelta(days=days_idle),
        created_at=datetime.utcnow() - timedelta(days=40),
        meta={},
        **kw,
    )
    db.add(c)
    db.flush()
    return c


def _api(db, user):
    from app.api import pipeline_notifications as api
    from app.api.deps import get_current_user
    from app.db.session import get_db

    app = FastAPI()
    app.include_router(api.router, prefix="/pipeline-notifications")
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


def test_engaged_decay_writes_one_notification_with_score(db):
    from app.models.client import LifecycleState
    from app.models.pipeline_notification import PipelineNotification
    from app.services.client_automation import update_expired_follow_ups

    org, _ = _org(db)
    c = _client(db, org, LifecycleState.ENGAGED, lead_priority_override="high")
    assert update_expired_follow_ups(db, c) is True
    db.flush()
    assert c.lifecycle_state == LifecycleState.COLD_LEAD
    assert c.lead_score is not None and c.lead_score_band is not None
    rows = db.query(PipelineNotification).filter_by(client_id=c.id).all()
    assert len(rows) == 1
    assert rows[0].kind == "went_cold" and rows[0].priority == "high"

    # Same move recorded again the same day: no duplicate.
    from app.services.pipeline_notifications import record_transition

    assert record_transition(db, c, "went_cold", from_state="engaged", to_state="cold_lead") is False
    assert db.query(PipelineNotification).filter_by(client_id=c.id).count() == 1


def test_backlog_decay_moves_card_without_notifying(db):
    from app.models.client import LifecycleState
    from app.models.pipeline_notification import PipelineNotification
    from app.services.client_automation import update_expired_follow_ups

    org, _ = _org(db)
    c = _client(db, org, LifecycleState.ENGAGED, days_idle=30)
    assert update_expired_follow_ups(db, c) is True
    assert c.lifecycle_state == LifecycleState.COLD_LEAD
    assert db.query(PipelineNotification).filter_by(client_id=c.id).count() == 0


def test_bell_is_org_scoped_and_snooze_hides(db):
    from app.models.client import LifecycleState
    from app.services.client_automation import update_expired_follow_ups

    org_a, user_a = _org(db)
    org_b, user_b = _org(db)
    c = _client(db, org_a, LifecycleState.NO_SHOW)
    assert update_expired_follow_ups(db, c) is True
    db.flush()

    a, b = _api(db, user_a), _api(db, user_b)
    items = a.get("/pipeline-notifications").json()
    assert len(items) == 1 and items[0]["kind"] == "no_show_reengaged"
    assert items[0]["client_stage"] == "engaged"
    assert a.get("/pipeline-notifications/unread-count").json()["unread"] == 1

    assert b.get("/pipeline-notifications").json() == []
    nid = items[0]["id"]
    assert b.post(f"/pipeline-notifications/{nid}/read").status_code == 404

    assert a.post(f"/pipeline-notifications/{nid}/snooze", json={"hours": 24}).status_code == 200
    assert a.get("/pipeline-notifications/unread-count").json()["unread"] == 0

    r = a.post(f"/pipeline-notifications/{nid}/read")
    assert r.status_code == 200 and r.json()["read_at"]


def test_scores_persist_for_leads_only(db):
    from app.models.client import LifecycleState
    from app.services.lead_score import apply_scores

    org, _ = _org(db)
    lead = _client(db, org, LifecycleState.ENGAGED, days_idle=1, source_channel="paid")
    active = _client(db, org, LifecycleState.ACTIVE, days_idle=1)
    assert apply_scores(db, org.id, [lead, active]) == 1
    assert lead.lead_score == 20  # paid 5 + active in last 3 days 15
    assert active.lead_score is None


def test_rescore_pass_includes_legacy_lowercase_rows(db):
    """Older rows store 'cold_lead' lowercase; the ORM binds 'COLD_LEAD'. Both must be scored."""
    from sqlalchemy import text

    from app.models.client import Client, LifecycleState
    from app.services.lead_score import rescore_stale_leads_all_orgs

    org, _ = _org(db)
    upper = _client(db, org, LifecycleState.COLD_LEAD)
    lower = _client(db, org, LifecycleState.COLD_LEAD)
    db.execute(text("UPDATE clients SET lifecycle_state = 'cold_lead'::lifecyclestate WHERE id = :id"), {"id": lower.id})
    db.expire_all()
    with __import__("unittest.mock").mock.patch.object(db, "commit", db.flush):
        rescore_stale_leads_all_orgs(db, batch=100000)
    scored = {c.id: c.lead_score for c in db.query(Client).filter(Client.id.in_([upper.id, lower.id]))}
    assert scored[upper.id] is not None and scored[lower.id] is not None


def test_inbox_events_dedupe_skip_digest_and_show_in_bell(db):
    from app.models.client import LifecycleState
    from app.models.pipeline_notification import PipelineNotification
    from app.services.inbox_events import record_event

    org, user = _org(db)
    other_org, other_user = _org(db)
    c = _client(db, org, LifecycleState.ACTIVE)

    assert record_event(org.id, "ads", "fatigue", "Fatigue: Cold Broad", link_url="/?tab=content_studio&sub=ads",
                        dedupe_key="ads:1", priority="high", session=db)
    assert record_event(org.id, "ads", "fatigue", "Fatigue: Cold Broad", dedupe_key="ads:1", session=db) is False
    assert record_event(org.id, "payment", "new_payment", "New payment: $100.00 USD", client_id=c.id,
                        dedupe_key="payment:stripe:ch_1", session=db)
    assert record_event(org.id, "pipeline", "went_cold", "x", session=db) is False  # pipeline rows come from moves
    assert record_event(org.id, "bogus", "x", "x", session=db) is False
    # The same dedupe key in another org is a different event.
    assert record_event(other_org.id, "ads", "fatigue", "Theirs", dedupe_key="ads:1", session=db)
    db.flush()

    rows = db.query(PipelineNotification).filter_by(org_id=org.id).all()
    assert len(rows) == 2 and all(r.emailed_at is not None for r in rows)  # never in the digest

    a = _api(db, user)
    items = a.get("/pipeline-notifications").json()
    assert [i["category"] for i in items] == ["ads", "payment"]  # high priority first
    assert items[0]["client_id"] is None and items[0]["link_url"] == "/?tab=content_studio&sub=ads"
    assert items[1]["client_id"] == str(c.id) and items[1]["client_stage"] == "active"
    assert [i["category"] for i in a.get("/pipeline-notifications?category=payment").json()] == ["payment"]
    assert a.get("/pipeline-notifications/unread-count").json() == {"unread": 2, "high_priority": 1}
    assert [i["title"] for i in _api(db, other_user).get("/pipeline-notifications").json()] == ["Theirs"]


def test_emitters_write_inbox_rows():
    from types import SimpleNamespace
    from unittest.mock import patch

    from app.services import funnel_lead_notifications as fl
    from app.services import inbox_events
    from app.services import integration_side_effects as ise

    calls = []
    with patch.object(inbox_events, "record_event", side_effect=lambda *a, **k: calls.append((a, k)) or True):
        org_id = uuid.uuid4()
        client = SimpleNamespace(id=uuid.uuid4(), first_name="Ana", last_name="Rivera", email="a@x.test")
        with patch.object(ise, "claim_dispatch", return_value=True), patch(
            "app.services.discord_notify.send_discord_event_background"
        ):
            ise.emit_new_payment_discord(
                None, org_id=org_id, source="stripe", payment_id="ch_9", amount_cents=150000, client=client
            )
        fl._record_inbox_lead(org_id, client, SimpleNamespace(name="VSL"), SimpleNamespace(), stage="complete", is_new_client=True)

    (pay_args, pay_kw), (lead_args, lead_kw) = calls
    assert pay_args[1] == "payment" and pay_kw["dedupe_key"] == "payment:stripe:ch_9"
    assert pay_args[3].startswith("New payment: $1,500.00 USD") and pay_kw["client_id"] == client.id
    assert lead_args[1] == "funnel" and lead_args[3].startswith("Lead completed form:")
    assert lead_kw["body"] == "Funnel: VSL" and lead_kw["dedupe_key"].startswith(f"funnel:{client.id}:complete:")

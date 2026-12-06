"""Pipeline client <-> consulting org: program-date sync and call takeaways as roadmap drafts.

Runs when TEST_POSTGRES_URL is set; everything is rolled back.
"""
import os
import uuid
from datetime import date, datetime, timedelta, timezone

import pytest

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")

START = date.today() - timedelta(days=20)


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


@pytest.fixture()
def world(db):
    """Main org (Sweep) with a pipeline client whose email owns a consulting org."""
    from app.api.deps import MAIN_ORG_ID
    from app.models.client import Client
    from app.models.organization import Organization
    from app.models.user import User

    main = db.query(Organization).filter(Organization.id == MAIN_ORG_ID).first()
    if main is None:
        main = Organization(id=MAIN_ORG_ID, name="Sweep Internal")
        db.add(main)
        db.flush()
    coach = User(id=uuid.uuid4(), org_id=MAIN_ORG_ID, email=f"coach-{uuid.uuid4().hex[:6]}@example.test")
    org = Organization(id=uuid.uuid4(), name=f"client-org-{uuid.uuid4().hex[:6]}", consulting_tier="consulting", timezone="UTC")
    db.add_all([coach, org])
    db.flush()
    email = f"owner-{uuid.uuid4().hex[:6]}@example.test"
    owner = User(id=uuid.uuid4(), org_id=org.id, email=email, role="OWNER")
    client = Client(id=uuid.uuid4(), org_id=MAIN_ORG_ID, email=email.upper())  # case differs on purpose
    db.add_all([owner, client])
    db.flush()
    return {"main": main, "coach": coach, "org": org, "owner": owner, "client": client}


def _app(db, user):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.api import client_roadmap as api
    from app.api.deps import get_current_user, require_admin
    from app.db.session import get_db

    app = FastAPI()
    app.include_router(api.portal_router, prefix="/portal")
    app.include_router(api.admin_router, prefix="/admin")
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    app.dependency_overrides[require_admin] = lambda: user
    return TestClient(app)


def _roadmap(db, world, publish=True):
    org = world["org"]
    coach = _app(db, world["coach"])
    base = f"/admin/organizations/{org.id}/roadmap"
    r = coach.put(base, json={"start_date": START.isoformat(), "target_monthly_revenue_cents": 5_000_000, "aov_cents": 500_000})
    assert r.status_code == 200, r.text
    if publish:
        assert coach.post(f"{base}/publish").status_code == 200
    return coach, base


# ----- linking -----------------------------------------------------------------------------


def test_link_matches_email_case_insensitively(db, world):
    from app.services.client_org_link import linked_client_for_org, linked_org_for_client

    assert linked_org_for_client(db, world["client"]).id == world["org"].id
    assert linked_client_for_org(db, world["org"]).id == world["client"].id


def test_link_refuses_ambiguous_non_consulting_and_other_orgs(db, world):
    from app.models.client import Client
    from app.models.organization import Organization
    from app.models.user import User
    from app.models.user_organization import UserOrganization
    from app.services.client_org_link import linked_client_for_org, linked_org_for_client

    # Non-consulting org: no link.
    plain = Organization(id=uuid.uuid4(), name="plain", consulting_tier=None)
    db.add(plain)
    db.flush()
    u = User(id=uuid.uuid4(), org_id=plain.id, email="plain@example.test")
    c = Client(id=uuid.uuid4(), org_id=world["main"].id, email="plain@example.test")
    db.add_all([u, c])
    db.flush()
    assert linked_org_for_client(db, c) is None

    # A client in some other coach's pipeline never links, even with a matching email.
    other_pipeline = Client(id=uuid.uuid4(), org_id=plain.id, email=world["owner"].email)
    db.add(other_pipeline)
    db.flush()
    assert linked_org_for_client(db, other_pipeline) is None

    # Same email in two consulting orgs: ambiguous, links to neither.
    second = Organization(id=uuid.uuid4(), name="second", consulting_tier="consulting")
    db.add(second)
    db.flush()
    db.add(UserOrganization(id=uuid.uuid4(), user_id=world["owner"].id, org_id=second.id))
    db.flush()
    assert linked_org_for_client(db, world["client"]) is None
    assert linked_client_for_org(db, world["org"]) is None


# ----- program dates ------------------------------------------------------------------------


def test_pipeline_dates_move_the_org_and_its_roadmap(db, world):
    from app.services.client_org_link import push_client_program_to_org

    coach, base = _roadmap(db, world)
    client = world["client"]
    new_start, new_end = START, START + timedelta(days=120)
    client.program_start_date = datetime.combine(new_start, datetime.min.time())
    client.program_end_date = datetime.combine(new_end, datetime.min.time())
    db.flush()
    push_client_program_to_org(db, client)
    db.flush()
    db.refresh(world["org"])
    assert (world["org"].program_start_date, world["org"].program_end_date) == (new_start, new_end)
    v = coach.get(base).json()
    assert v["roadmap"]["end_date"] == new_end.isoformat()

    # Clearing the drawer's dates leaves a running roadmap alone.
    client.program_start_date = None
    client.program_end_date = None
    assert push_client_program_to_org(db, client) is None
    db.refresh(world["org"])
    assert world["org"].program_end_date == new_end


def test_roadmap_dates_move_the_pipeline_drawer(db, world):
    coach, base = _roadmap(db, world)
    new_end = START + timedelta(days=200)
    r = coach.put(base, json={"end_date": new_end.isoformat()})
    assert r.status_code == 200, r.text
    db.refresh(world["client"])
    c = world["client"]
    assert c.program_start_date.date() == START
    assert c.program_end_date.date() == new_end
    assert c.program_duration_days == (new_end - START).days


def test_client_update_endpoint_syncs_to_org(db, world):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.api import clients as clients_api
    from app.api.deps import get_current_user
    from app.db.session import get_db

    _roadmap(db, world)
    app = FastAPI()
    app.include_router(clients_api.router, prefix="/clients")
    user = world["coach"]
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    tc = TestClient(app)
    linked = tc.get(f"/clients/{world['client'].id}/linked-org").json()
    assert linked == {"linked": True, "org_id": str(world["org"].id), "org_name": world["org"].name}

    end = START + timedelta(days=150)
    r = tc.patch(
        f"/clients/{world['client'].id}",
        json={"program_start_date": f"{START.isoformat()}T00:00:00", "program_end_date": f"{end.isoformat()}T00:00:00"},
    )
    assert r.status_code == 200, r.text
    db.refresh(world["org"])
    assert world["org"].program_end_date == end


# ----- call takeaways -----------------------------------------------------------------------


def _insight(db, world, *, when, low_signal=False):
    from app.models.client_call_insight import ClientCallInsight
    from app.models.fathom_call_record import FathomCallRecord

    rec = FathomCallRecord(
        id=uuid.uuid4(), org_id=world["main"].id, client_id=world["client"].id,
        fathom_recording_id=uuid.uuid4().int % 10**12, meeting_at=when,
    )
    db.add(rec)
    db.flush()
    row = ClientCallInsight(
        id=uuid.uuid4(), org_id=world["main"].id, client_id=world["client"].id, fathom_call_record_id=rec.id,
        status="complete",
        insight_json={
            "low_signal": low_signal,
            "next_steps": [
                {"title": "Record the post-booking VSL", "detail": "Use the VSL SOP.", "priority": 1},
                {"title": "Batch 20 hooks", "detail": "", "priority": 2},
            ],
            "priorities": ["Fix show rate before adding leads"],
        },
    )
    db.add(row)
    db.flush()
    return row


def test_call_takeaways_become_drafts_the_client_cannot_see_until_approved(db, world):
    from app.services.roadmap_call_tasks import draft_tasks_from_call_insight

    coach, base = _roadmap(db, world)
    call_day = START + timedelta(days=9)
    row = _insight(db, world, when=datetime.combine(call_day, datetime.min.time(), tzinfo=timezone.utc) + timedelta(hours=15))
    assert draft_tasks_from_call_insight(db, row) == 3
    db.flush()
    assert draft_tasks_from_call_insight(db, row) == 0  # idempotent
    db.flush()

    week = (call_day - timedelta(days=call_day.weekday())).isoformat()
    v = coach.get(f"{base}?week={week}").json()
    drafts = [t for t in v["week"]["tasks"] if t["pending_approval"]]
    assert [t["title"] for t in drafts] == ["Record the post-booking VSL", "Batch 20 hooks", "Fix show rate before adding leads"]
    assert all(t["source"] == "call" and t["description"].startswith("From your call on") for t in drafts)
    wk_summary = next(w for w in v["weeks"] if w["week_start"] == week)
    assert wk_summary["drafts"] == 3
    planned = v["week"]["progress"]["tasks_total"]  # drafts don't count toward progress

    client = _app(db, world["owner"])
    from app.api import portal

    client.app.dependency_overrides[portal.require_consulting_org_id] = lambda: world["org"].id
    cv = client.get(f"/portal/roadmap?week={week}").json()
    assert not any(t["source"] == "call" for t in cv["week"]["tasks"])
    # The client can't touch a draft by id either.
    assert client.patch(f"/portal/roadmap/tasks/{drafts[0]['id']}", json={"completed": True}).status_code == 404

    # Approve one (with an edit), then the rest of the week.
    assert coach.patch(f"{base}/tasks/{drafts[0]['id']}", json={"approved": True, "title": "Record your VSL"}).status_code == 200
    cv = client.get(f"/portal/roadmap?week={week}").json()
    assert [t["title"] for t in cv["week"]["tasks"] if t["source"] == "call"] == ["Record your VSL"]
    assert coach.post(f"{base}/weeks/{week}/approve-drafts").json() == {"approved": 2}
    cv = client.get(f"/portal/roadmap?week={week}").json()
    assert len([t for t in cv["week"]["tasks"] if t["source"] == "call"]) == 3
    assert cv["week"]["progress"]["tasks_total"] == planned + 3


def test_no_drafts_outside_the_program_low_signal_or_unlinked(db, world):
    from app.services.roadmap_call_tasks import draft_tasks_from_call_insight

    _roadmap(db, world)
    before = datetime.combine(START - timedelta(days=30), datetime.min.time(), tzinfo=timezone.utc)
    assert draft_tasks_from_call_insight(db, _insight(db, world, when=before)) == 0
    inside = datetime.combine(START + timedelta(days=3), datetime.min.time(), tzinfo=timezone.utc)
    assert draft_tasks_from_call_insight(db, _insight(db, world, when=inside, low_signal=True)) == 0
    world["client"].email = "someone-else@example.test"
    db.flush()
    assert draft_tasks_from_call_insight(db, _insight(db, world, when=inside)) == 0


# ----- edge cases ---------------------------------------------------------------------------


def test_drafts_respect_the_weekly_task_cap(db, world):
    from app.models.client_roadmap import MAX_TASKS_PER_WEEK, ClientRoadmapTask
    from app.services.client_roadmap_view import get_roadmap
    from app.services.roadmap_call_tasks import draft_tasks_from_call_insight

    _roadmap(db, world)
    call_day = START + timedelta(days=9)
    week = call_day - timedelta(days=call_day.weekday())
    r = get_roadmap(db, world["org"].id, published_only=False)
    have = db.query(ClientRoadmapTask).filter(ClientRoadmapTask.roadmap_id == r.id, ClientRoadmapTask.week_start == week).count()
    for i in range(MAX_TASKS_PER_WEEK - 1 - have):
        db.add(ClientRoadmapTask(id=uuid.uuid4(), roadmap_id=r.id, org_id=r.org_id, week_start=week, title=f"t{i}", sort_order=i))
    db.flush()
    when = datetime.combine(call_day, datetime.min.time(), tzinfo=timezone.utc) + timedelta(hours=15)
    assert draft_tasks_from_call_insight(db, _insight(db, world, when=when)) == 1  # only one slot left
    db.flush()
    total = db.query(ClientRoadmapTask).filter(ClientRoadmapTask.roadmap_id == r.id, ClientRoadmapTask.week_start == week).count()
    assert total == MAX_TASKS_PER_WEEK


def test_client_cannot_delete_a_draft_and_coach_can(db, world):
    from app.api import portal
    from app.services.roadmap_call_tasks import draft_tasks_from_call_insight

    coach, base = _roadmap(db, world)
    call_day = START + timedelta(days=9)
    when = datetime.combine(call_day, datetime.min.time(), tzinfo=timezone.utc) + timedelta(hours=15)
    draft_tasks_from_call_insight(db, _insight(db, world, when=when))
    db.flush()
    week = (call_day - timedelta(days=call_day.weekday())).isoformat()
    draft = next(t for t in coach.get(f"{base}?week={week}").json()["week"]["tasks"] if t["pending_approval"])

    client = _app(db, world["owner"])
    client.app.dependency_overrides[portal.require_consulting_org_id] = lambda: world["org"].id
    assert client.delete(f"/portal/roadmap/tasks/{draft['id']}").status_code == 404
    assert coach.delete(f"{base}/tasks/{draft['id']}").status_code == 204
    left = [t for t in coach.get(f"{base}?week={week}").json()["week"]["tasks"] if t["id"] == draft["id"]]
    assert left == []


def test_approve_drafts_only_touches_that_week(db, world):
    from app.services.roadmap_call_tasks import draft_tasks_from_call_insight

    coach, base = _roadmap(db, world)
    days = (START + timedelta(days=9), START + timedelta(days=16))
    for d in days:
        when = datetime.combine(d, datetime.min.time(), tzinfo=timezone.utc) + timedelta(hours=15)
        draft_tasks_from_call_insight(db, _insight(db, world, when=when))
    db.flush()
    w1, w2 = ((d - timedelta(days=d.weekday())).isoformat() for d in days)
    assert coach.post(f"{base}/weeks/{w1}/approve-drafts").json() == {"approved": 3}
    assert coach.post(f"{base}/weeks/{w1}/approve-drafts").json() == {"approved": 0}
    still = [t for t in coach.get(f"{base}?week={w2}").json()["week"]["tasks"] if t["pending_approval"]]
    assert len(still) == 3


def test_dates_never_cross_into_a_pipeline_outside_sweep(db, world):
    from app.models.client import Client
    from app.services.client_org_link import push_client_program_to_org, push_org_program_to_client

    _roadmap(db, world)
    org = world["org"]
    before = (org.program_start_date, org.program_end_date)
    stranger = Client(id=uuid.uuid4(), org_id=org.id, email=world["owner"].email,
                      program_start_date=datetime(2020, 1, 1), program_end_date=datetime(2020, 6, 1))
    db.add(stranger)
    db.flush()
    assert push_client_program_to_org(db, stranger) is None
    db.refresh(org)
    assert (org.program_start_date, org.program_end_date) == before

    # An end before the start is ignored rather than written.
    c = world["client"]
    c.program_start_date = datetime.combine(START, datetime.min.time())
    c.program_end_date = datetime.combine(START - timedelta(days=1), datetime.min.time())
    assert push_client_program_to_org(db, c) is None

    # An org without dates leaves the drawer alone.
    org.program_start_date = None
    assert push_org_program_to_client(db, org) is None

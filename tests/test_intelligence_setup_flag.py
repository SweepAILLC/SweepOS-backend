"""New-org Intelligence setup modal gating, on real Postgres (rolled back).

The rule that protects production: an org row that predates the feature (column filled by the
migration's server default) never qualifies; an org created through the ORM after it ships does.
"""
import os
import uuid

import pytest
from sqlalchemy import text

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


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


def _user(db, org_id, role):
    from app.models.user import User, UserRole

    u = User(id=uuid.uuid4(), org_id=org_id, email=f"{uuid.uuid4().hex[:8]}@example.test", role=getattr(UserRole, role))
    db.add(u)
    db.flush()
    return u


def _new_org(db):
    from app.models.organization import Organization

    o = Organization(id=uuid.uuid4(), name=f"new-{uuid.uuid4().hex[:6]}")
    db.add(o)
    db.flush()
    return o


def _legacy_org(db):
    """Insert the way a pre-existing row looks: no value given, so the column default applies."""
    org_id = uuid.uuid4()
    db.execute(
        text("insert into organizations (id, name, created_at, updated_at) values (:id, :n, now(), now())"),
        {"id": org_id, "n": f"old-{uuid.uuid4().hex[:6]}"},
    )
    return org_id


def _api(db, user):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.api import auth
    from app.api.deps import get_current_user
    from app.db.session import get_db

    app = FastAPI()
    app.include_router(auth.router, prefix="/auth")
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


@pytest.fixture(autouse=True)
def _no_rate_limit(monkeypatch):
    monkeypatch.setattr("app.api.auth.check_sliding_window", lambda *a, **k: None)


def test_existing_org_never_sees_setup(db):
    org_id = _legacy_org(db)
    assert db.execute(text("select intelligence_setup_required from organizations where id=:i"), {"i": org_id}).scalar() is False
    owner = _user(db, org_id, "OWNER")
    me = _api(db, owner).get("/auth/me").json()
    assert me["intelligence_setup_pending"] is False


def test_new_org_owner_and_admin_see_setup_member_does_not(db):
    org = _new_org(db)
    assert org.intelligence_setup_required is True
    for role, expected in (("OWNER", True), ("ADMIN", True), ("MEMBER", False)):
        me = _api(db, _user(db, org.id, role)).get("/auth/me").json()
        assert me["intelligence_setup_pending"] is expected, role


def test_step_is_saved_and_completion_ends_it(db):
    org = _new_org(db)
    owner = _user(db, org.id, "OWNER")
    c = _api(db, owner)
    r = c.post("/auth/me/onboarding-forms", json={"form_id": "intelligence_setup_step", "step": 3})
    assert r.status_code == 200 and r.json()["onboarding_intelligence_step"] == 3
    assert c.post("/auth/me/onboarding-forms", json={"form_id": "intelligence_setup_step", "step": 9}).status_code == 400
    r = c.post("/auth/me/onboarding-forms", json={"form_id": "intelligence_setup"})
    assert r.json()["intelligence_setup_pending"] is False
    # Idempotent: finishing again keeps the first timestamp and stays off.
    first = db.execute(text("select onboarding_intelligence_completed_at from users where id=:i"), {"i": owner.id}).scalar()
    c.post("/auth/me/onboarding-forms", json={"form_id": "intelligence_setup"})
    again = db.execute(text("select onboarding_intelligence_completed_at from users where id=:i"), {"i": owner.id}).scalar()
    assert first == again


def test_org_creation_paths_flag_new_orgs():
    from app.models.organization import Organization

    col = Organization.__table__.c.intelligence_setup_required
    assert col.default.arg is True  # ORM default for every new org, whichever endpoint creates it
    assert str(col.server_default.arg) == "false"  # what pre-existing rows received


def test_owner_of_another_org_never_sees_setup_in_a_flagged_org(db):
    """Role must come from the user's own row in the selected org, not their home org."""
    home = _new_org(db)
    flagged = _new_org(db)
    owner_elsewhere = _user(db, home.id, "OWNER")
    owner_elsewhere.selected_org_id = flagged.id  # reached the flagged org without a row there
    me = _api(db, owner_elsewhere).get("/auth/me").json()
    assert me["intelligence_setup_pending"] is False


def test_system_owner_and_sudo_never_see_setup(db, monkeypatch):
    org = _new_org(db)
    owner = _user(db, org.id, "OWNER")
    monkeypatch.setattr("app.api.auth.user_is_system_owner", lambda *a, **k: True)
    assert _api(db, owner).get("/auth/me").json()["intelligence_setup_pending"] is False
    monkeypatch.setattr("app.api.auth.user_is_system_owner", lambda *a, **k: False)
    monkeypatch.setattr("app.api.auth.is_sudo_admin", lambda *a, **k: True)
    assert _api(db, owner).get("/auth/me").json()["intelligence_setup_pending"] is False
    monkeypatch.setattr("app.api.auth.is_sudo_admin", lambda *a, **k: False)
    assert _api(db, owner).get("/auth/me").json()["intelligence_setup_pending"] is True

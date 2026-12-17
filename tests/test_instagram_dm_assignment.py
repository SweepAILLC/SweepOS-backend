"""Conversation ownership: assignment permissions, the Assigned filter, and setter credit
frozen on the pipeline card at booking (owner at booking)."""
import uuid
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import instagram_inbox as I
from app.api.deps import get_current_user, get_db
from app.models.client import Client, LifecycleState
from app.models.user import User
from app.services import instagram_dm_assignment as A
from app.services.instagram_dm_ingest import ingest_messaging_event as ingest
from app.services.kpi_integration_sync import find_setter_claim_for_client
from tests.test_instagram_dm_ingest import IG, _encryption_key, _msg, _org, db, pg  # noqa: F401
from tests.test_instagram_dm_send_tags import LEAD, LEAD_2, _ms


# --- Pure rules --------------------------------------------------------------------------


def _card(state, setter=None):
    return Client(org_id=uuid.uuid4(), lifecycle_state=state, setter_user_id=setter)


def test_credit_follows_the_owner_while_the_lead_is_pre_booking():
    a, b = uuid.uuid4(), uuid.uuid4()
    for state in (None, LifecycleState.COLD_LEAD, LifecycleState.ENGAGED):
        card = _card(state, setter=a)
        assert A.sync_setter(card, b) is True and card.setter_user_id == b
        assert A.sync_setter(card, None) is True and card.setter_user_id is None


def test_credit_is_frozen_once_the_lead_books():
    a, b = uuid.uuid4(), uuid.uuid4()
    for state in (LifecycleState.BOOKED, LifecycleState.NO_SHOW, LifecycleState.DEAD, LifecycleState.ACTIVE):
        card = _card(state, setter=a)
        assert A.sync_setter(card, b) is False and card.setter_user_id == a
        assert A.sync_setter(card, None) is False and card.setter_user_id == a


def test_empty_credit_after_booking_is_filled_by_the_next_owner():
    b = uuid.uuid4()
    card = _card(LifecycleState.BOOKED)
    assert A.sync_setter(card, None) is False and card.setter_user_id is None
    assert A.sync_setter(card, b) is True and card.setter_user_id == b


@pytest.mark.parametrize(
    "owner,target,ok",
    [
        ("none", "me", True),  # claim an unassigned thread
        ("me", "me", True),
        ("me", "none", True),  # release my own
        ("none", "none", True),
        ("other", "me", False),  # take a teammate's thread
        ("other", "none", False),  # unassign a teammate
        ("none", "other", False),  # assign someone else
        ("me", "other", False),  # hand off without an admin
    ],
)
def test_member_permissions(owner, target, ok):
    me, other = uuid.uuid4(), uuid.uuid4()
    ids = {"none": None, "me": me, "other": other}
    kwargs = dict(current_owner=ids[owner], target=ids[target], actor_id=me)
    A.check_permission(is_admin=True, **kwargs)  # admins can do anything
    if ok:
        A.check_permission(is_admin=False, **kwargs)
    else:
        with pytest.raises(A.AssignmentError) as e:
            A.check_permission(is_admin=False, **kwargs)
        assert e.value.status_code == 403


# --- API -----------------------------------------------------------------------------------


def _user(db, org):
    u = User(id=uuid.uuid4(), org_id=org.id, email=f"rep-{uuid.uuid4().hex[:8]}@example.test")
    db.add(u)
    db.flush()
    return u


def _api(db, org, user, monkeypatch, *, admin):
    monkeypatch.setattr(I, "user_can_manage_org_integrations", lambda *_a, **_k: admin)
    app = FastAPI()
    app.include_router(I.router, prefix="/inbox")
    who = SimpleNamespace(org_id=org.id, selected_org_id=org.id, id=user.id, email=user.email)
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: who
    return TestClient(app)


def _threads(db, org, n=2):
    for i, lead in enumerate([LEAD, LEAD_2][:n]):
        ingest(db, org.id, IG, _msg(f"in{i}", f"hello {i}", sender=lead, ts=_ms(30 - i)))
    db.commit()


def _ids(c, **params):
    return {t["id"]: t for t in c.get("/inbox/threads", params=params).json()["items"]}


@pg
def test_admin_assigns_and_the_assigned_filter_narrows_the_list(monkeypatch, db):
    org = _org(db)
    admin, rep = _user(db, org), _user(db, org)
    _threads(db, org)
    c = _api(db, org, admin, monkeypatch, admin=True)
    every = _ids(c)
    assert len(every) == 2 and all(t["assignee_user_id"] is None for t in every.values())
    tid = next(iter(every))

    r = c.put(f"/inbox/threads/{tid}/assignee", json={"user_id": str(rep.id)})
    assert r.status_code == 200, r.text
    assert r.json()["assignee_user_id"] == str(rep.id)

    assert set(_ids(c, assignee=str(rep.id))) == {tid}
    assert tid not in _ids(c, assignee="unassigned") and len(_ids(c, assignee="unassigned")) == 1
    assert _ids(c, assignee="me") == {}
    assert len(_ids(c)) == 2  # every rep still sees every thread
    assert c.get("/inbox/threads", params={"assignee": "nobody"}).status_code == 422

    rep_c = _api(db, org, rep, monkeypatch, admin=False)
    assert set(_ids(rep_c, assignee="me")) == {tid}


@pg
def test_member_claims_unassigned_but_cannot_take_or_hand_off(monkeypatch, db):
    org = _org(db)
    a, b = _user(db, org), _user(db, org)
    _threads(db, org, n=1)
    ca = _api(db, org, a, monkeypatch, admin=False)
    tid = next(iter(_ids(ca)))
    assert ca.put(f"/inbox/threads/{tid}/assignee", json={"user_id": str(b.id)}).status_code == 403
    assert ca.put(f"/inbox/threads/{tid}/assignee", json={"user_id": str(a.id)}).status_code == 200

    cb = _api(db, org, b, monkeypatch, admin=False)
    r = cb.put(f"/inbox/threads/{tid}/assignee", json={"user_id": str(b.id)})
    assert r.status_code == 403 and "teammate" in r.json()["detail"]
    assert cb.put(f"/inbox/threads/{tid}/assignee", json={"user_id": None}).status_code == 403

    r = ca.put(f"/inbox/threads/{tid}/assignee", json={"user_id": None})
    assert r.status_code == 200 and r.json()["assignee_user_id"] is None


@pg
def test_only_org_members_can_be_assigned_and_threads_stay_org_scoped(monkeypatch, db):
    org, other_org = _org(db), _org(db, "17841400000000777")
    admin, outsider = _user(db, org), _user(db, other_org)
    _threads(db, org, n=1)
    c = _api(db, org, admin, monkeypatch, admin=True)
    tid = next(iter(_ids(c)))
    r = c.put(f"/inbox/threads/{tid}/assignee", json={"user_id": str(outsider.id)})
    assert r.status_code == 422
    assert c.put(f"/inbox/threads/{tid}/assignee", json={"user_id": str(uuid.uuid4())}).status_code == 422

    c_other = _api(db, other_org, outsider, monkeypatch, admin=True)
    assert c_other.put(f"/inbox/threads/{tid}/assignee", json={"user_id": str(outsider.id)}).status_code == 404


@pg
def test_setter_credit_is_the_owner_at_booking(monkeypatch, db):
    org = _org(db)
    a, b = _user(db, org), _user(db, org)
    _threads(db, org, n=1)
    c = _api(db, org, a, monkeypatch, admin=True)
    tid = next(iter(_ids(c)))

    assert c.get(f"/inbox/threads/{tid}").json()["attribution"] is None  # no card yet
    c.put(f"/inbox/threads/{tid}/assignee", json={"user_id": str(a.id)})
    assert c.put(f"/inbox/threads/{tid}/stage", json={"stage": "engaged_lead"}).status_code == 200
    detail = c.get(f"/inbox/threads/{tid}").json()
    assert detail["attribution"]["setter_user_id"] == str(a.id)

    # Handed off before booking: credit moves with the thread.
    c.put(f"/inbox/threads/{tid}/assignee", json={"user_id": str(b.id)})
    assert c.get(f"/inbox/threads/{tid}").json()["attribution"]["setter_user_id"] == str(b.id)

    # Books while B owns it; handing it back to A afterwards keeps B's credit.
    assert c.put(f"/inbox/threads/{tid}/stage", json={"stage": "booked"}).status_code == 200
    c.put(f"/inbox/threads/{tid}/assignee", json={"user_id": str(a.id)})
    detail = c.get(f"/inbox/threads/{tid}").json()
    assert detail["thread"]["assignee_user_id"] == str(a.id)
    assert detail["attribution"]["setter_user_id"] == str(b.id)

    client_id = uuid.UUID(detail["thread"]["client_id"])
    assert find_setter_claim_for_client(db, org.id, client_id) == b.id


@pg
def test_unowned_booking_is_credited_to_the_next_owner_and_closer_comes_from_the_card(monkeypatch, db):
    org = _org(db)
    a, closer = _user(db, org), _user(db, org)
    _threads(db, org, n=1)
    c = _api(db, org, a, monkeypatch, admin=True)
    tid = next(iter(_ids(c)))
    assert c.put(f"/inbox/threads/{tid}/stage", json={"stage": "booked"}).status_code == 200
    assert c.get(f"/inbox/threads/{tid}").json()["attribution"]["setter_user_id"] is None

    c.put(f"/inbox/threads/{tid}/assignee", json={"user_id": str(a.id)})
    detail = c.get(f"/inbox/threads/{tid}").json()
    assert detail["attribution"]["setter_user_id"] == str(a.id)

    card = db.query(Client).filter(Client.id == uuid.UUID(detail["thread"]["client_id"])).one()
    card.meta = {"post_sales": {"closer_user_id": str(closer.id)}}
    db.commit()
    assert c.get(f"/inbox/threads/{tid}").json()["attribution"]["closer_user_id"] == str(closer.id)


@pg
def test_close_survey_credits_the_dm_setter_and_the_closer_once_each(db):
    from app.models.sales_activity_event import SalesActivityEvent
    from app.schemas.close_survey import CloseSurveySubmitRequest
    from app.services.close_survey_service import submit_close_survey

    org = _org(db)
    setter, closer = _user(db, org), _user(db, org)
    lead = Client(org_id=org.id, first_name="Lead", lifecycle_state=LifecycleState.BOOKED, setter_user_id=setter.id)
    solo = Client(org_id=org.id, first_name="Solo", lifecycle_state=LifecycleState.BOOKED, setter_user_id=closer.id)
    db.add_all([lead, solo])
    db.flush()

    for card in (lead, solo):
        submit_close_survey(
            db, org, CloseSurveySubmitRequest(client_id=card.id, closed=True, closer_user_id=closer.id)
        )
    rows = db.query(SalesActivityEvent).filter(SalesActivityEvent.org_id == org.id).all()
    by_client = {}
    for r in rows:
        by_client.setdefault(r.client_id, []).append((r.rep_role, r.rep_user_id, r.is_closed))
    assert sorted(by_client[lead.id]) == [("closer", closer.id, True), ("setter", setter.id, True)]
    assert by_client[solo.id] == [("closer", closer.id, True)]  # set and closed it: credited once


@pg
def test_attribution_never_reads_a_card_from_another_org(monkeypatch, db):
    org, other = _org(db), _org(db)
    a = _user(db, org)
    _threads(db, org, n=1)
    c = _api(db, org, a, monkeypatch, admin=True)
    tid = next(iter(_ids(c)))
    assert c.put(f"/inbox/threads/{tid}/stage", json={"stage": "booked"}).status_code == 200
    card_id = uuid.UUID(c.get(f"/inbox/threads/{tid}").json()["thread"]["client_id"])
    # The card moved to another org (or a bad link): the thread shows no attribution.
    db.query(Client).filter(Client.id == card_id).update({Client.org_id: other.id})
    db.commit()
    assert c.get(f"/inbox/threads/{tid}").json()["attribution"] is None

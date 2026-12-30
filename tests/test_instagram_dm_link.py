"""Linking an Instagram conversation to a lead or client already on the Pipeline."""
import uuid
from datetime import date, datetime, timezone
from types import SimpleNamespace

from app.api.clients.crud import merge_clients
from app.models.client import Client, LifecycleState
from app.models.client_checkin import ClientCheckIn
from app.models.fathom_call_record import FathomCallRecord
from app.models.funnel import Funnel
from app.models.instagram_conversation import InstagramConversation
from app.models.manual_payment import ManualPayment
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.models.user import User
from app.schemas.client import MergeClientsRequest
from tests.test_instagram_dm_ingest import _encryption_key, _org, db, pg  # noqa: F401
from tests.test_instagram_dm_send_tags import LEAD_2, _client, _set_username, _thread


def _card(db, org, **kw):
    kw.setdefault("lifecycle_state", LifecycleState.BOOKED)
    card = Client(org_id=org.id, **kw)
    db.add(card)
    db.commit()
    return card


def _user(db, org):
    u = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex}@example.com", hashed_password="x")
    db.add(u)
    db.commit()
    return u


def _convs(db, org):
    return db.query(InstagramConversation).filter(InstagramConversation.org_id == org.id)


def _candidates(c, tid, **params):
    r = c.get(f"/inbox/threads/{tid}/link-candidates", params=params)
    assert r.status_code == 200, r.text
    return r.json()


def _put(c, tid, client_id, **kw):
    return c.put(f"/inbox/threads/{tid}/client", json={"client_id": client_id and str(client_id), **kw})


@pg
def test_suggestions_match_handle_email_and_name(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana.smith_coach")
    by_name = _card(db, org, first_name="Dana", last_name="Smith", email="d@example.com")
    by_email = _card(db, org, first_name="D", email="DanaSmith.Coach@example.com")
    by_handle = _card(db, org, first_name="Other", instagram=" @Dana.Smith_Coach")
    _card(db, org, first_name="Dana", email="nobody@example.com")  # a first name alone is not enough
    _card(db, org, first_name="Al", last_name="Li", email="al@example.com")
    got = _candidates(c, t["id"])
    assert [(x["id"], x["match"]) for x in got] == [
        (str(by_handle.id), "instagram"),
        (str(by_email.id), "email"),
        (str(by_name.id), "name"),
    ]
    assert got[2]["name"] == "Dana Smith" and got[2]["lifecycle_state"] == "booked"


@pg
def test_search_covers_name_email_and_handle_and_treats_wildcards_as_text(db):
    org = _org(db)
    c, t = _thread(db, org)
    a = _card(db, org, first_name="Maria", last_name="Lopez", email="ml@example.com")
    b = _card(db, org, first_name="Ben", email="ben@studio.test", instagram="benlifts")

    def ids(q):
        return {x["id"] for x in _candidates(c, t["id"], q=q)}

    assert ids("maria lop") == {str(a.id)}
    assert ids("STUDIO") == {str(b.id)}
    assert ids("@benlifts") == {str(b.id)}
    assert ids("%") == set() and ids("_") == set()
    # No handle on the thread and nothing typed: nothing to suggest.
    assert _candidates(c, t["id"]) == []


@pg
def test_link_fills_only_what_is_missing_and_unlink_undoes_it(db):
    org = _org(db)
    owner = _user(db, org)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    _convs(db, org).update({"assigned_rep_user_id": owner.id, "is_lead": False})
    card = _card(db, org, first_name="Dana", last_name="Smith", lifecycle_state=LifecycleState.ENGAGED)
    r = _put(c, t["id"], card.id)
    assert r.status_code == 200, r.text
    thread = r.json()["thread"]
    assert thread["client_name"] == "Dana Smith" and thread["stage"] == "engaged_lead" and thread["is_lead"]
    assert r.json()["cards_merged"] is False
    db.refresh(card)
    assert card.instagram == "dana_s" and card.setter_user_id == owner.id
    assert c.get("/inbox/threads").json()["items"][0]["client_name"] == "Dana Smith"
    assert c.get(f"/inbox/threads/{t['id']}").json()["thread"]["client_name"] == "Dana Smith"
    # The linked card is not offered again.
    assert _candidates(c, t["id"], q="dana") == []

    thread = _put(c, t["id"], None).json()["thread"]
    assert thread["client_id"] is None and thread["client_name"] is None and thread["stage"] is None
    db.refresh(card)
    # The wrong person is not found by handle again on the next stage change.
    assert card.instagram is None and card.setter_user_id is None
    assert c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "booked"}).json()["client_id"] != str(card.id)


@pg
def test_unlink_keeps_a_handle_and_credit_that_were_there_before(db):
    org = _org(db)
    setter = _user(db, org)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    card = _card(db, org, first_name="Dana", instagram="dana_s", setter_user_id=setter.id,
                 lifecycle_state=LifecycleState.ENGAGED)
    _put(c, t["id"], card.id)
    # An unowned conversation changing the stage does not clear the setter either.
    assert c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "engaged_lead"}).status_code == 200
    _put(c, t["id"], None)
    db.refresh(card)
    assert card.instagram == "dana_s" and card.setter_user_id == setter.id


@pg
def test_relink_leaves_the_old_card_unless_asked_to_combine(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    old_id = c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "engaged_lead"}).json()["client_id"]
    real = _card(db, org, first_name="Dana", last_name="Smith", email="z@example.com", notes="Booked by form")
    assert _put(c, t["id"], real.id).json()["cards_merged"] is False
    assert db.query(Client).filter(Client.id == uuid.UUID(old_id)).count() == 1


@pg
def test_combining_moves_everything_to_the_chosen_card(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    _, other = _thread(db, org, sender=LEAD_2, mid="o1", text="second account")
    old_id = uuid.UUID(c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "closed"}).json()["client_id"])
    assert _put(c, other["id"], old_id).status_code == 200
    old = db.query(Client).filter(Client.id == old_id).one()
    old.notes, old.email, old.offer_enrollment = "Asked about price", "a@example.com", {"name": "Offer"}
    db.add(ManualPayment(org_id=org.id, client_id=old_id, amount_cents=5000))
    db.commit()
    # The chosen card is newer than the conversation's own; it is still the one kept.
    real = _card(db, org, first_name="Dana", last_name="Smith", email="z@example.com", notes="Booked by form")
    r = _put(c, t["id"], real.id, merge_card_id=str(old_id))
    assert r.status_code == 200, r.text
    assert r.json()["cards_merged"] is True and r.json()["thread"]["client_id"] == str(real.id)
    db.expire_all()
    assert db.query(Client).filter(Client.org_id == org.id).count() == 1
    assert (real.first_name, real.last_name, real.instagram) == ("Dana", "Smith", "dana_s")
    # The primary email stays; the other card's address is kept beside it.
    assert real.email == "z@example.com" and real.emails == ["a@example.com"]
    assert real.notes == "Booked by form\nAsked about price"
    assert real.lifecycle_state == LifecycleState.ACTIVE and real.offer_enrollment == {"name": "Offer"}
    assert db.query(ManualPayment).filter(ManualPayment.client_id == real.id).count() == 1
    assert {x.client_id for x in _convs(db, org)} == {real.id}


@pg
def test_board_merge_keeps_the_conversation(db):
    org = _org(db)
    first = _card(db, org, first_name="Dana", email="z@example.com")
    c, t = _thread(db, org)
    second = uuid.UUID(c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "booked"}).json()["client_id"])
    user = SimpleNamespace(org_id=org.id, selected_org_id=org.id, id=None)
    merge_clients(MergeClientsRequest(client_ids=[str(second), str(first.id)]), db=db, current_user=user)
    db.expire_all()
    assert _convs(db, org).one().client_id == first.id
    assert db.query(Client).filter(Client.org_id == org.id).count() == 1


@pg
def test_client_threads_lists_linked_or_suggests(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "danasmith.fit")
    _, other = _thread(db, org, sender=LEAD_2, mid="o1", text="someone else")
    _set_username(db, other["id"], "random_person")
    card = _card(db, org, first_name="Dana", last_name="Smith")
    blank = _card(db, org)

    def threads(client):
        r = c.get(f"/inbox/clients/{client.id}/threads")
        assert r.status_code == 200, r.text
        return r.json()

    got = threads(card)
    assert got["linked"] == [] and [x["id"] for x in got["suggestions"]] == [t["id"]] and got["has_conversations"]
    assert threads(blank)["suggestions"] == [] and threads(blank)["has_conversations"]
    _put(c, t["id"], card.id)
    got = threads(card)
    assert [x["id"] for x in got["linked"]] == [t["id"]] and got["suggestions"] == []
    assert got["linked"][0]["last_message_preview"] == "hey there" and got["linked"][0]["message_count"] == 1


@pg
def test_other_orgs_cards_and_threads_are_out_of_reach(db):
    org, other = _org(db), _org(db, "17841400000000997")
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    foreign = _card(db, other, first_name="Dana", last_name="S", instagram="dana_s")
    assert _candidates(c, t["id"]) == [] and _candidates(c, t["id"], q="dana") == []
    assert _put(c, t["id"], foreign.id).status_code == 404
    assert c.get(f"/inbox/clients/{foreign.id}/threads").status_code == 404
    theirs = _client(db, other.id)
    assert theirs.get(f"/inbox/threads/{t['id']}/link-candidates").status_code == 404
    assert _put(theirs, t["id"], foreign.id).status_code == 404
    got = theirs.get(f"/inbox/clients/{foreign.id}/threads").json()
    assert got == {"linked": [], "more_linked": False, "suggestions": [], "has_conversations": False}


@pg
def test_combining_keeps_how_the_lead_came_in(db):
    org = _org(db)
    rep = _user(db, org)
    c, t = _thread(db, org)
    funnel = Funnel(org_id=org.id, name="Ads funnel")
    db.add(funnel)
    db.commit()
    opted = datetime(2026, 1, 5, 12, tzinfo=timezone.utc)
    old = _card(
        db, org, first_name="Dana", source_channel="paid", source_funnel_id=funnel.id, opted_in_at=opted,
        created_at=datetime(2026, 1, 5, 12), lifecycle_state=LifecycleState.ENGAGED,
        meta={"prospect": {"utm": {"utm_source": "ig"}, "quiz_answers": {"goal": "scale"}, "source": "Ad"},
              "ghl_contact_id": "g1", "post_sales": {"closer_name": "Kim", "lead_source": "Ad"}},
    )
    _put(c, t["id"], old.id)
    entry = OrgKpiDailyEntry(org_id=org.id, entry_date=date(2026, 1, 6), rep_user_id=rep.id,
                             setter_booked_client_ids=[str(old.id)])
    db.add(entry)
    real = _card(db, org, first_name="Dana", last_name="Smith", source_channel="organic",
                 meta={"prospect": {"source": "Calendar", "quiz_answers": {"budget": "5k"}},
                       "post_sales": {"closer_name": "Lee"}})
    r = _put(c, t["id"], real.id, merge_card_id=str(old.id))
    assert r.status_code == 200, r.text
    db.expire_all()
    assert (real.source_channel, real.source_funnel_id, real.opted_in_at) == ("paid", funnel.id, opted)
    assert real.created_at == datetime(2026, 1, 5, 12)
    assert real.meta["prospect"] == {
        "utm": {"utm_source": "ig"}, "quiz_answers": {"goal": "scale", "budget": "5k"}, "source": "Ad",
    }
    assert real.meta["ghl_contact_id"] == "g1"
    assert real.meta["post_sales"] == {"closer_name": "Lee", "lead_source": "Ad"}
    assert entry.setter_booked_client_ids == [str(real.id)]


@pg
def test_combining_a_paid_chat_card_keeps_the_day_it_came_in(db):
    org = _org(db)
    c, t = _thread(db, org)
    ad = _card(db, org, first_name="ad lead", source_channel="paid", created_at=datetime(2026, 2, 3, 9),
               lifecycle_state=LifecycleState.COLD_LEAD)
    _put(c, t["id"], ad.id)
    real = _card(db, org, first_name="Dana", source_channel="organic", created_at=datetime(2026, 1, 1))
    assert _put(c, t["id"], real.id, merge_card_id=str(ad.id)).json()["cards_merged"]
    db.expire_all()
    assert real.source_channel == "paid" and real.created_at == datetime(2026, 1, 1)
    assert real.opted_in_at == datetime(2026, 2, 3, 9, tzinfo=timezone.utc)


@pg
def test_combining_moves_calls(db):
    org = _org(db)
    c, t = _thread(db, org)
    old = _card(db, org, first_name="Dana")
    _put(c, t["id"], old.id)
    now = datetime(2026, 1, 1)
    db.add_all([
        FathomCallRecord(org_id=org.id, client_id=old.id, fathom_recording_id=987654321012),
        ClientCheckIn(org_id=org.id, client_id=old.id, event_id=uuid.uuid4().hex, provider="calcom",
                      start_time=now, title="Call", attendee_email="a@example.com"),
    ])
    db.commit()
    real = _card(db, org, first_name="Dana", last_name="Smith")
    assert _put(c, t["id"], real.id, merge_card_id=str(old.id)).status_code == 200
    db.expire_all()
    for model in (FathomCallRecord, ClientCheckIn):
        assert [x.client_id for x in db.query(model).filter(model.org_id == org.id)] == [real.id]


@pg
def test_combine_is_refused_when_the_conversation_moved(db):
    org = _org(db)
    c, t = _thread(db, org)
    seen, now_on, target = (_card(db, org, first_name=n) for n in ("Ana", "Carl", "Bea"))
    _put(c, t["id"], seen.id)
    _put(c, t["id"], now_on.id)
    r = _put(c, t["id"], target.id, merge_card_id=str(seen.id))
    assert r.status_code == 409, r.text
    db.expire_all()
    assert _convs(db, org).one().client_id == now_on.id
    assert db.query(Client).filter(Client.org_id == org.id).count() == 3
    assert _put(c, t["id"], now_on.id, merge_card_id=str(now_on.id)).status_code == 409


@pg
def test_moving_clears_what_the_wrong_link_put_on_the_first_card(db):
    org = _org(db)
    owner = _user(db, org)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    _convs(db, org).update({"assigned_rep_user_id": owner.id})
    wrong, right = (_card(db, org, first_name=n, lifecycle_state=LifecycleState.ENGAGED) for n in ("Ana", "Dana"))
    _put(c, t["id"], wrong.id)
    _put(c, t["id"], right.id)
    db.expire_all()
    assert (wrong.instagram, wrong.setter_user_id) == (None, None)
    assert (right.instagram, right.setter_user_id) == ("dana_s", owner.id)


@pg
def test_unlink_undoes_setter_credit_and_handle_separately(db):
    org = _org(db)
    owner = _user(db, org)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    _convs(db, org).update({"assigned_rep_user_id": owner.id})
    engaged = LifecycleState.ENGAGED
    had_handle = _card(db, org, first_name="A", instagram="dana_s", lifecycle_state=engaged)
    had_credit = _card(db, org, first_name="B", setter_user_id=owner.id, lifecycle_state=engaged)
    for card in (had_handle, had_credit):
        _put(c, t["id"], card.id)
        _put(c, t["id"], None)
    db.expire_all()
    assert (had_handle.instagram, had_handle.setter_user_id) == ("dana_s", None)
    assert (had_credit.instagram, had_credit.setter_user_id) == (None, owner.id)


@pg
def test_unlink_after_combining_takes_the_handle_back(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    old_id = c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "engaged_lead"}).json()["client_id"]
    real = _card(db, org, first_name="Dana", last_name="Smith")
    _put(c, t["id"], real.id, merge_card_id=old_id)
    db.refresh(real)
    assert real.instagram == "dana_s"
    _put(c, t["id"], None)
    db.refresh(real)
    assert real.instagram is None


@pg
def test_lead_off_never_deletes_a_card_the_chat_did_not_make(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    linked = _card(db, org, first_name="Dana", lifecycle_state=LifecycleState.COLD_LEAD)
    _put(c, t["id"], linked.id)
    body = c.put(f"/inbox/threads/{t['id']}/lead", json={"is_lead": False}).json()
    assert not body["card_removed"] and body["card_kept_reason"] == "it was linked by hand"
    db.refresh(linked)
    assert linked.instagram is None
    # Found by handle rather than linked: contact details are enough to keep it.
    linked.instagram, linked.email = "dana_s", "dana@example.com"
    db.commit()
    c.put(f"/inbox/threads/{t['id']}/lead", json={"is_lead": True})
    assert c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "engaged_lead"}).json()["client_id"] == str(linked.id)
    body = c.put(f"/inbox/threads/{t['id']}/lead", json={"is_lead": False}).json()
    assert body["card_kept_reason"] == "it has their contact details"

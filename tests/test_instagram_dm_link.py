"""Linking an Instagram conversation to a lead or client already on the Pipeline."""
import threading
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import OperationalError

from app.api.clients.crud import merge_clients, update_client
from app.api.deps import get_current_user
from app.models.client import Client, LifecycleState
from app.models.client_checkin import ClientCheckIn
from app.models.fathom_call_record import FathomCallRecord
from app.models.funnel import Funnel
from app.models.funnel_lead_notification import FunnelLeadNotification
from app.models.instagram_conversation import InstagramConversation
from app.models.manual_payment import ManualPayment
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.models.sales_activity_event import SalesActivityEvent
from app.models.sales_call_form import SalesCallForm
from app.models.sales_credit_change import SalesCreditChange
from app.models.user import User
from app.schemas.client import ClientUpdate, MergeClientsRequest
from app.services.instagram_dm_assignment import assign
from app.services.kpi_integration_sync import paid_leads_by_day
from tests.test_instagram_dm_ingest import PG_URL, _encryption_key, _org, db, pg  # noqa: F401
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
        FunnelLeadNotification(org_id=org.id, client_id=old.id),
        SalesActivityEvent(org_id=org.id, client_id=old.id, entry_date=now.date(), rep_role="closer"),
        SalesCallForm(org_id=org.id, client_id=old.id, outcome="no_close"),
        SalesCreditChange(org_id=org.id, client_id=old.id, close_day=now.date(), role="setter"),
        FathomCallRecord(org_id=org.id, client_id=old.id, fathom_recording_id=987654321012),
        ClientCheckIn(org_id=org.id, client_id=old.id, event_id=uuid.uuid4().hex, provider="calcom",
                      start_time=now, title="Call", attendee_email="a@example.com"),
    ])
    db.commit()
    real = _card(db, org, first_name="Dana", last_name="Smith")
    assert _put(c, t["id"], real.id, merge_card_id=str(old.id)).status_code == 200
    db.expire_all()
    for model in (
        FathomCallRecord, ClientCheckIn, FunnelLeadNotification, SalesActivityEvent, SalesCallForm, SalesCreditChange
    ):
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


def _user_ns(org):
    return SimpleNamespace(org_id=org.id, selected_org_id=org.id, id=None)


def _board_merge(db, org, *cards):
    merge_clients(MergeClientsRequest(client_ids=[str(x.id) for x in cards]), db=db, current_user=_user_ns(org))
    db.expire_all()
    return db.query(Client).filter(Client.org_id == org.id).one()


@pg
def test_merging_an_abandoned_form_never_hides_or_invents_an_opt_in(db):
    pending = {"prospect": {"opt_in_pending": True, "partial_pending": True, "source": "Form"}}
    submitted = {"prospect": {"source": "Form"}}
    day = date(2026, 3, 10)
    for abandoned_day in (5, 15):
        org = _org(db)
        funnel = Funnel(org_id=org.id, name="F")
        db.add(funnel)
        db.commit()
        real = _card(db, org, first_name="Dana", source_channel="paid", source_funnel_id=funnel.id, meta=submitted,
                     created_at=datetime(2026, 3, 10, 18), opted_in_at=datetime(2026, 3, 10, 18, tzinfo=timezone.utc))
        left = _card(db, org, first_name="Dana", source_channel="paid", source_funnel_id=funnel.id, meta=pending,
                     created_at=datetime(2026, 3, abandoned_day, 18))
        kept = _board_merge(db, org, real, left)
        assert "opt_in_pending" not in kept.meta["prospect"] and "partial_pending" not in kept.meta["prospect"]
        assert paid_leads_by_day(db, org.id, date(2026, 3, 1), date(2026, 3, 31)) == {day: 1}

    # Never submitted at all: still not an opt-in once folded into an organic card.
    org = _org(db)
    organic = _card(db, org, first_name="Dana", source_channel="organic", meta={"prospect": {"source": "Calendar"}},
                    created_at=datetime(2026, 3, 1))
    left = _card(db, org, first_name="Dana", source_channel="paid", meta=pending, created_at=datetime(2026, 3, 5))
    kept = _board_merge(db, org, organic, left)
    assert kept.meta["prospect"]["opt_in_pending"] is True and kept.opted_in_at is None
    assert not any(paid_leads_by_day(db, org.id, date(2026, 2, 1), date(2026, 3, 31)).values())


@pg
def test_combining_with_an_ad_chat_keeps_the_funnel(db):
    org = _org(db)
    c, t = _thread(db, org)
    funnel = Funnel(org_id=org.id, name="F")
    db.add(funnel)
    db.commit()
    ad = _card(db, org, first_name="dm", source_channel="paid", created_at=datetime(2026, 1, 1),
               lifecycle_state=LifecycleState.NO_CLOSE, meta={"no_close": {"at": "2026-01-02T00:00:00Z"}})
    _put(c, t["id"], ad.id)
    real = _card(db, org, first_name="Dana", source_channel="paid", source_funnel_id=funnel.id,
                 lifecycle_state=LifecycleState.ENGAGED,
                 opted_in_at=datetime(2026, 1, 5, tzinfo=timezone.utc), created_at=datetime(2026, 1, 5))
    assert _put(c, t["id"], real.id, merge_card_id=str(ad.id)).status_code == 200
    db.expire_all()
    assert real.source_funnel_id == funnel.id
    assert real.opted_in_at == datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert real.lifecycle_state == LifecycleState.NO_CLOSE and real.meta["no_close"]


@pg
def test_wrong_link_to_a_booked_card_gives_its_credit_back(db):
    org = _org(db)
    owner = _user(db, org)
    c, t = _thread(db, org)
    _convs(db, org).update({"assigned_rep_user_id": owner.id})
    wrong, client, right = (
        _card(db, org, first_name=n, lifecycle_state=s)
        for n, s in (("Ana", LifecycleState.BOOKED), ("Al", LifecycleState.ACTIVE), ("Dana", LifecycleState.ENGAGED))
    )
    for card in (wrong, client, right):
        _put(c, t["id"], card.id)
        db.refresh(card)
        assert card.setter_user_id == owner.id
    db.expire_all()
    assert wrong.setter_user_id is None and client.setter_user_id is None
    # Booked while linked: the credit was earned and stays.
    c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "booked"})
    _put(c, t["id"], None)
    db.refresh(right)
    assert right.setter_user_id == owner.id


@pg
def test_unlink_restores_the_setter_a_stage_change_replaced(db):
    org = _org(db)
    owner, first = _user(db, org), _user(db, org)
    c, t = _thread(db, org)
    _convs(db, org).update({"assigned_rep_user_id": owner.id})
    card = _card(db, org, first_name="Dana", setter_user_id=first.id, lifecycle_state=LifecycleState.COLD_LEAD)
    _put(c, t["id"], card.id)
    c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "engaged_lead"})
    db.refresh(card)
    assert card.setter_user_id == owner.id
    _put(c, t["id"], None)
    db.refresh(card)
    assert card.setter_user_id == first.id


@pg
def test_lead_off_keeps_a_card_a_person_made(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    for extra in ({"first_name": "Dana"}, {"first_name": "dana_s", "notes": "Met at the event"}):
        card = _card(db, org, instagram="@dana_s", lifecycle_state=LifecycleState.COLD_LEAD, **extra)
        c.put(f"/inbox/threads/{t['id']}/lead", json={"is_lead": True})
        got = c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "engaged_lead"}).json()
        assert got["client_id"] == str(card.id)
        body = c.put(f"/inbox/threads/{t['id']}/lead", json={"is_lead": False}).json()
        assert body["card_kept_reason"] == "someone added details to it"
        db.delete(card)
        db.commit()
    # The card the chat itself made still goes.
    c.put(f"/inbox/threads/{t['id']}/lead", json={"is_lead": True})
    c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "engaged_lead"})
    assert c.put(f"/inbox/threads/{t['id']}/lead", json={"is_lead": False}).json()["card_removed"]


@pg
def test_a_stale_profile_save_keeps_the_link_record(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    card = _card(db, org, first_name="Dana", meta={"a": 1})
    _put(c, t["id"], card.id)
    update_client(card.id, ClientUpdate(meta={"a": 2}), db=db, current_user=_user_ns(org))
    db.refresh(card)
    assert card.meta["a"] == 2 and t["id"] in card.meta["instagram_links"]
    _put(c, t["id"], None)
    db.refresh(card)
    assert card.instagram is None


@pg
def test_client_threads_says_when_there_are_more(db, monkeypatch):
    monkeypatch.setattr("app.api.instagram_inbox.MAX_CLIENT_THREADS", 1)
    org = _org(db)
    c, t = _thread(db, org)
    _, other = _thread(db, org, sender=LEAD_2, mid="o1", text="second account")
    card = _card(db, org, first_name="Dana")
    for thread, more in ((t, False), (other, True)):
        _put(c, thread["id"], card.id)
        body = c.get(f"/inbox/clients/{card.id}/threads").json()
        assert len(body["linked"]) == 1 and body["more_linked"] is more


@pg
def test_wrong_link_credit_is_undone_after_the_conversation_changes_owner(db):
    org = _org(db)
    a, b = _user(db, org), _user(db, org)
    c, t = _thread(db, org)
    for new_owner in (b.id, None):
        _convs(db, org).update({"assigned_rep_user_id": a.id})
        card = _card(db, org, first_name="Dana")
        _put(c, t["id"], card.id)
        _convs(db, org).update({"assigned_rep_user_id": new_owner})
        db.expire_all()
        assert card.setter_user_id == a.id
        _put(c, t["id"], None)
        db.refresh(card)
        assert card.setter_user_id is None


@pg
def test_reassigning_a_linked_conversation_is_undone_too(db):
    org = _org(db)
    first, a, b = _user(db, org), _user(db, org), _user(db, org)
    c, t = _thread(db, org)
    card = _card(db, org, first_name="Dana", setter_user_id=first.id, lifecycle_state=LifecycleState.ENGAGED)
    _put(c, t["id"], card.id)
    conv = _convs(db, org).one()
    for target in (a.id, b.id, None):
        assign(db, org.id, conv, target, actor_id=first.id, is_admin=True)
        assert card.setter_user_id == target
    _put(c, t["id"], None)
    db.refresh(card)
    assert card.setter_user_id == first.id


@pg
def test_combining_into_a_booked_card_can_give_the_credit_back(db):
    org = _org(db)
    owner = _user(db, org)
    c, t = _thread(db, org)
    _convs(db, org).update({"assigned_rep_user_id": owner.id})
    old = c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "engaged_lead"}).json()["client_id"]
    booked = _card(db, org, first_name="Dana")
    assert _put(c, t["id"], booked.id, merge_card_id=old).status_code == 200
    db.expire_all()
    assert booked.setter_user_id == owner.id
    _put(c, t["id"], None)
    db.refresh(booked)
    assert booked.setter_user_id is None


@pg
def test_combined_stage_keeps_its_protection_from_automation(db):
    from app.services.client_automation import apply_automatic_lifecycle_for_client

    org = _org(db)
    c, t = _thread(db, org)
    old = c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "booked"}).json()["client_id"]
    card = _card(db, org, first_name="Dana", lifecycle_state=LifecycleState.ENGAGED)
    _put(c, t["id"], card.id, merge_card_id=old)
    db.expire_all()
    apply_automatic_lifecycle_for_client(db, card)
    assert card.lifecycle_state == LifecycleState.BOOKED and card.meta["lifecycle_manual_stage"] == "booked"


@pg
def test_combining_a_card_found_by_handle_keeps_the_handle_they_gave(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    form = _card(db, org, first_name="Dana", instagram="@dana_s", lifecycle_state=LifecycleState.COLD_LEAD,
                 meta={"prospect": {"source": "Form"}})
    got = c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "engaged_lead"}).json()
    assert got["client_id"] == str(form.id)
    card = _card(db, org, first_name="Dana", email="d@example.com")
    _put(c, t["id"], card.id, merge_card_id=str(form.id))
    _put(c, t["id"], None)
    db.expire_all()
    assert card.instagram == "@dana_s"


@pg
def test_unlinking_one_of_two_conversations_keeps_the_shared_setter(db):
    org = _org(db)
    owner = _user(db, org)
    c, t = _thread(db, org)
    _, other = _thread(db, org, sender=LEAD_2, mid="o1", text="second account")
    _convs(db, org).update({"assigned_rep_user_id": owner.id})
    card = _card(db, org, first_name="Dana", lifecycle_state=LifecycleState.ENGAGED)
    for thread in (t, other):
        _put(c, thread["id"], card.id)
    _put(c, t["id"], None)
    db.refresh(card)
    assert card.setter_user_id == owner.id
    _put(c, other["id"], None)
    db.refresh(card)
    assert card.setter_user_id is None and "instagram_links" not in (card.meta or {})


@pg
def test_a_deadlock_is_a_conflict_and_an_outage_is_not(db, monkeypatch):
    org = _org(db)
    c, t = _thread(db, org)
    actor = SimpleNamespace(org_id=org.id, selected_org_id=org.id, id=uuid.uuid4())
    c.app.dependency_overrides[get_current_user] = lambda: actor
    monkeypatch.setattr("app.api.instagram_inbox.user_can_manage_org_integrations", lambda *a: True)
    monkeypatch.setattr(db, "rollback", lambda: None)

    def fail(code):
        def raises(*a, **k):
            raise OperationalError("x", {}, type("E", (Exception,), {"pgcode": code})())
        return raises

    for target, call in (
        ("instagram_dm_link.link", lambda: _put(c, t["id"], uuid.uuid4())),
        ("instagram_dm_pipeline.set_lead",
         lambda: c.put(f"/inbox/threads/{t['id']}/lead", json={"is_lead": False})),
        ("instagram_dm_pipeline.set_stage",
         lambda: c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "booked"})),
        ("instagram_dm_assignment.assign",
         lambda: c.put(f"/inbox/threads/{t['id']}/assignee", json={"user_id": None})),
    ):
        monkeypatch.setattr(f"app.services.{target}", fail("40P01"))
        assert call().status_code == 409
        monkeypatch.setattr(f"app.services.{target}", fail("57P01"))
        with pytest.raises(OperationalError):
            call()


@pg
def test_credit_follows_the_other_conversation_when_both_change_owner(db):
    org = _org(db)
    a, d, e = _user(db, org), _user(db, org), _user(db, org)
    c, t = _thread(db, org)
    _, other = _thread(db, org, sender=LEAD_2, mid="o1", text="second account")
    first, second = (_convs(db, org).filter_by(id=uuid.UUID(x["id"])).one() for x in (t, other))
    for unlink_first, left, leftover in ((other, t, d.id), (t, other, e.id)):
        first.assigned_rep_user_id, second.assigned_rep_user_id = a.id, None
        card = _card(db, org, first_name="Dana", lifecycle_state=LifecycleState.ENGAGED)
        for thread in (t, other):
            _put(c, thread["id"], card.id)
        assign(db, org.id, first, d.id, actor_id=a.id, is_admin=True)
        assign(db, org.id, second, e.id, actor_id=a.id, is_admin=True)
        _put(c, unlink_first["id"], None)
        db.refresh(card)
        assert card.setter_user_id == leftover
        _put(c, left["id"], None)
        db.refresh(card)
        assert card.setter_user_id is None and "instagram_credit" not in card.meta


@pg
def test_a_setter_picked_by_hand_is_what_undo_returns_to(db):
    org = _org(db)
    a, b, picked = _user(db, org), _user(db, org), _user(db, org)
    c, t = _thread(db, org)
    _convs(db, org).update({"assigned_rep_user_id": a.id})
    card = _card(db, org, first_name="Dana", lifecycle_state=LifecycleState.ENGAGED)
    _put(c, t["id"], card.id)
    card.setter_user_id = picked.id
    db.commit()
    assign(db, org.id, _convs(db, org).one(), b.id, actor_id=a.id, is_admin=True)
    _put(c, t["id"], None)
    db.refresh(card)
    assert card.setter_user_id == picked.id


@pg
@pytest.mark.parametrize("lapsed", [LifecycleState.NO_SHOW, LifecycleState.DEAD, LifecycleState.NO_CLOSE])
@pytest.mark.parametrize("then, kept", [
    ([], False),
    ([LifecycleState.DEAD], False),
    ([LifecycleState.DEAD, LifecycleState.NO_CLOSE], True),
    ([LifecycleState.BOOKED], True),
    ([LifecycleState.ACTIVE], True),
    ([LifecycleState.BOOKED, LifecycleState.NO_SHOW], True),
    ([LifecycleState.BOOKED, LifecycleState.NO_CLOSE], True),
    ([LifecycleState.BOOKED, LifecycleState.COLD_LEAD], False),
])
def test_a_lapsed_lead_that_books_again_while_linked_keeps_its_setter(db, lapsed, then, kept):
    org = _org(db)
    owner = _user(db, org)
    c, t = _thread(db, org)
    _convs(db, org).update({"assigned_rep_user_id": owner.id})
    card = _card(db, org, first_name="Dana", lifecycle_state=lapsed)
    _put(c, t["id"], card.id)
    db.refresh(card)
    assert card.setter_user_id == owner.id
    for stage in then:
        card.lifecycle_state = stage
        db.commit()
    _put(c, t["id"], None)
    db.refresh(card)
    assert card.setter_user_id == (owner.id if kept else None)


@pg
def test_an_already_booked_card_loses_the_credit_the_link_gave(db):
    org = _org(db)
    owner = _user(db, org)
    c, t = _thread(db, org)
    _convs(db, org).update({"assigned_rep_user_id": owner.id})
    card = _card(db, org, first_name="Dana", lifecycle_state=LifecycleState.BOOKED)
    _put(c, t["id"], card.id)
    card.lifecycle_state = LifecycleState.BOOKED
    db.commit()
    _put(c, t["id"], None)
    db.refresh(card)
    assert card.setter_user_id is None


@pg
@pytest.mark.parametrize("stage", [LifecycleState.ENGAGED, LifecycleState.NO_SHOW])
@pytest.mark.parametrize("kept_stage", ["cold_lead", "same"])
@pytest.mark.parametrize("kept_due", [40, None])
@pytest.mark.parametrize("active", [True, False])
def test_an_old_follow_up_date_does_not_expire_the_combined_card(db, stage, kept_stage, kept_due, active):
    from app.services.client_automation import update_expired_follow_ups

    org = _org(db)
    now = datetime.utcnow()
    keep = _card(
        db, org, first_name="Dana", created_at=now - timedelta(days=90),
        lifecycle_state=stage if kept_stage == "same" else LifecycleState.COLD_LEAD,
        meta={"follow_up_due_at": (now - timedelta(days=kept_due)).isoformat() + "Z"} if kept_due else None,
    )
    fresh = _card(
        db, org, first_name="Dana", lifecycle_state=stage, last_activity_at=now - timedelta(days=1) if active else None
    )
    _board_merge(db, org, keep, fresh)
    db.refresh(keep)
    assert keep.lifecycle_state == stage and update_expired_follow_ups(db, keep) is False


@pg
def test_a_later_follow_up_date_on_the_other_card_is_kept(db):
    org = _org(db)
    now = datetime.utcnow()
    later = (now + timedelta(days=30)).isoformat() + "Z"
    keep = _card(db, org, first_name="Dana", created_at=now - timedelta(days=9), lifecycle_state=LifecycleState.ENGAGED)
    other = _card(db, org, first_name="Dana", lifecycle_state=LifecycleState.COLD_LEAD, meta={"follow_up_due_at": later})
    _board_merge(db, org, keep, other)
    db.refresh(keep)
    assert keep.meta["follow_up_due_at"] == later


@pytest.fixture
def two_sessions():
    """Two real sessions on one org with cards A and B (same handle), a chat on A and one on no
    card. Everything is committed; only the rows created here are removed."""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from app.models.organization import Organization

    engine = create_engine(PG_URL)
    ids = SimpleNamespace(org=uuid.uuid4(), a=uuid.uuid4(), b=uuid.uuid4(), chat=uuid.uuid4(), second=uuid.uuid4())
    with Session(engine) as setup:
        setup.add(Organization(id=ids.org, name=f"race-{ids.org.hex[:6]}", timezone="UTC"))
        setup.flush()
        setup.add(Client(id=ids.a, org_id=ids.org, first_name="dana_s", instagram="dana_s"))
        setup.add(Client(id=ids.b, org_id=ids.org, first_name="Dana", last_name="Smith"))
        setup.flush()
        for i, linked in ((ids.chat, ids.a), (ids.second, None)):
            setup.add(InstagramConversation(
                id=i, org_id=ids.org, client_id=linked, ig_thread_id=i.hex, participant_username="dana_s",
                is_lead=True,
            ))
        setup.commit()
    one, two = Session(engine), Session(engine)

    def race(first, second):
        """Run first and hold its locks until second is waiting. Returns what second raised or returned."""
        out, commit = {}, one.commit
        one.commit = one.flush
        first(one)

        def run():
            try:
                out["got"] = second(two)
            except Exception as e:
                out["got"] = e

        worker = threading.Thread(target=run)
        worker.start()
        time.sleep(0.5)
        waited = worker.is_alive()
        commit()
        worker.join(timeout=10)
        assert waited and not worker.is_alive()
        two.rollback()
        return out["got"]

    try:
        yield SimpleNamespace(ids=ids, race=race, check=lambda: Session(engine))
    finally:
        one.close()
        two.close()
        with Session(engine) as own_rows:
            own_rows.query(InstagramConversation).filter_by(org_id=ids.org).delete()
            own_rows.query(Client).filter_by(org_id=ids.org).delete()
            own_rows.query(Organization).filter_by(id=ids.org).delete()
            own_rows.commit()
        engine.dispose()


@pg
def test_lead_off_waits_for_a_link_to_the_same_card(two_sessions):
    from app.services.instagram_dm_link import link
    from app.services.instagram_dm_pipeline import set_lead

    r, ids = two_sessions, two_sessions.ids
    change = r.race(
        lambda s: link(s, ids.org, s.get(InstagramConversation, ids.second), ids.a),
        lambda s: set_lead(s, ids.org, s.get(InstagramConversation, ids.chat), False),
    )
    assert change.card_kept_reason == "it was linked by hand"
    with r.check() as s:
        assert s.get(InstagramConversation, ids.second).client_id == ids.a


@pg
@pytest.mark.parametrize("combine", [False, True])
@pytest.mark.parametrize("change", ["stage", "assign", "link"])
def test_a_change_that_waited_for_a_moved_conversation_is_refused(two_sessions, change, combine):
    from app.services.instagram_dm_link import LinkError, link
    from app.services.instagram_dm_pipeline import set_stage

    r, ids = two_sessions, two_sessions.ids
    changes = {
        "stage": lambda s, conv: set_stage(s, ids.org, conv, "booked"),
        "assign": lambda s, conv: assign(s, ids.org, conv, None, actor_id=uuid.uuid4(), is_admin=True),
        "link": lambda s, conv: link(s, ids.org, conv, ids.b),
    }
    got = r.race(
        lambda s: link(s, ids.org, s.get(InstagramConversation, ids.chat), ids.b, merge_card_id=ids.a if combine else None),
        lambda s: changes[change](s, s.get(InstagramConversation, ids.chat)),
    )
    assert isinstance(got, LinkError) and got.status_code == 409
    with r.check() as s:
        cards = {c.id: c for c in s.query(Client).filter_by(org_id=ids.org)}
        assert set(cards) == ({ids.b} if combine else {ids.a, ids.b})
        assert all(c.lifecycle_state != LifecycleState.BOOKED for c in cards.values())
        assert s.get(InstagramConversation, ids.chat).client_id == ids.b


@pg
def test_board_merge_waits_for_a_link(two_sessions):
    from app.services.instagram_dm_link import link

    r, ids = two_sessions, two_sessions.ids
    user = SimpleNamespace(id=uuid.uuid4(), org_id=ids.org, selected_org_id=ids.org)
    r.race(
        lambda s: link(s, ids.org, s.get(InstagramConversation, ids.second), ids.b),
        lambda s: merge_clients(MergeClientsRequest(client_ids=[ids.a, ids.b]), s, user),
    )
    with r.check() as s:
        card = s.query(Client).filter_by(org_id=ids.org).one()
        assert {x.client_id for x in s.query(InstagramConversation).filter_by(org_id=ids.org)} == {card.id}
        assert str(ids.second) in card.meta["instagram_links"]


@pg
def test_a_profile_save_does_not_change_the_credit_record(db):
    org = _org(db)
    first, owner = _user(db, org), _user(db, org)
    c, t = _thread(db, org)
    card = _card(db, org, first_name="Dana", setter_user_id=first.id, lifecycle_state=LifecycleState.ENGAGED)
    _put(c, t["id"], card.id)
    assign(db, org.id, _convs(db, org).one(), owner.id, actor_id=first.id, is_admin=True)
    user = SimpleNamespace(org_id=org.id, selected_org_id=org.id, id=None)
    update_client(str(card.id), ClientUpdate(meta={"a": 1, "instagram_credit": [[None, None]]}), db=db, current_user=user)
    _put(c, t["id"], None)
    db.refresh(card)
    assert card.setter_user_id == first.id and card.meta == {"a": 1}


@pg
@pytest.mark.parametrize("chat", [LifecycleState.BOOKED, LifecycleState.NO_SHOW])
@pytest.mark.parametrize("card_stage", [LifecycleState.BOOKED, LifecycleState.ACTIVE, LifecycleState.NO_CLOSE])
def test_combining_a_chat_card_that_booked_keeps_its_setter_after_unlinking(db, chat, card_stage):
    org = _org(db)
    owner = _user(db, org)
    c, t = _thread(db, org)
    _convs(db, org).update({"assigned_rep_user_id": owner.id})
    made = uuid.UUID(c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "booked"}).json()["client_id"])
    db.get(Client, made).lifecycle_state = chat
    db.commit()
    card = _card(db, org, first_name="Dana", lifecycle_state=card_stage)
    c.put(f"/inbox/threads/{t['id']}/client", json={"client_id": str(card.id), "merge_card_id": str(made)})
    db.refresh(card)
    assert card.setter_user_id == owner.id and db.query(Client).filter_by(id=made).count() == 0
    _put(c, t["id"], None)
    db.refresh(card)
    assert card.setter_user_id == owner.id


@pg
@pytest.mark.parametrize("unlinked", [False, True])
def test_a_long_job_that_books_a_card_keeps_newer_meta(two_sessions, unlinked):
    from app.services.instagram_dm_link import link, undo_link

    ids = two_sessions.ids
    if unlinked:
        with two_sessions.check() as s:
            link(s, ids.org, s.get(InstagramConversation, ids.second), ids.b)
    with two_sessions.check() as job:
        card = job.get(Client, ids.b)
        with two_sessions.check() as s:
            conv = s.get(InstagramConversation, ids.second)
            if unlinked:
                undo_link(s, s.get(Client, ids.b), conv)
                conv.client_id = None
                s.commit()
            else:
                link(s, ids.org, conv, ids.b)
        card.lifecycle_state = LifecycleState.BOOKED
        job.commit()
        card.lifecycle_state = LifecycleState.BOOKED  # expired after the commit, and no change
        job.commit()
    with two_sessions.check() as s:
        links = (s.get(Client, ids.b).meta or {}).get("instagram_links")
        assert links is None if unlinked else links[str(ids.second)]["booked"] is True


@pg
@pytest.mark.parametrize("change", [{"meta": {"a": 1}}, {"lifecycle_state": "engaged"}])
def test_a_profile_save_keeps_a_link_made_meanwhile(two_sessions, change):
    from app.services.instagram_dm_link import link

    r, ids = two_sessions, two_sessions.ids
    user = SimpleNamespace(id=uuid.uuid4(), org_id=ids.org, selected_org_id=ids.org)

    def save(s):
        s.get(Client, ids.b)  # already read, as in a longer request
        update_client(str(ids.b), ClientUpdate(**change), db=s, current_user=user)

    r.race(lambda s: link(s, ids.org, s.get(InstagramConversation, ids.second), ids.b), save)
    with r.check() as s:
        meta = s.get(Client, ids.b).meta
        assert str(ids.second) in meta["instagram_links"]
        assert meta.get("a") == change.get("meta", {}).get("a")


@pg
def test_assign_checks_permission_on_the_owner_after_waiting(two_sessions):
    r, ids = two_sessions, two_sessions.ids
    me, other = uuid.uuid4(), uuid.uuid4()

    def taken(s):
        s.query(Client).filter_by(id=ids.a).with_for_update().one()
        s.query(InstagramConversation).filter_by(id=ids.chat).update({"assigned_rep_user_id": other})
        s.commit()

    from app.models.user import User

    with r.check() as s:
        s.add(User(id=other, org_id=ids.org, email=f"{other.hex}@example.com", hashed_password="x"))
        s.commit()
    try:
        got = r.race(
            taken,
            lambda s: assign(s, ids.org, s.get(InstagramConversation, ids.chat), me, actor_id=me, is_admin=False),
        )
        assert getattr(got, "status_code", None) == 403
    finally:
        with r.check() as s:
            s.query(InstagramConversation).filter_by(id=ids.chat).update({"assigned_rep_user_id": None})
            s.query(User).filter_by(id=other).delete()
            s.commit()


@pg
def test_a_conversation_deleted_meanwhile_is_not_found(db):
    from app.services.instagram_dm_link import LinkError, link

    org = _org(db)
    _thread(db, org)
    conv, card = _convs(db, org).one(), _card(db, org, first_name="Dana")
    gone = SimpleNamespace(id=uuid.uuid4(), client_id=None)
    with pytest.raises(LinkError) as e:
        link(db, org.id, gone, card.id)
    assert e.value.status_code == 404 and conv.client_id is None


@pg
@pytest.mark.parametrize("stage", [LifecycleState.DEAD, LifecycleState.ENGAGED, LifecycleState.COLD_LEAD])
@pytest.mark.parametrize("proof", [None, "calendar call", "call form", "no close mark", "payment"])
def test_combining_a_lapsed_chat_card_keeps_the_setter_only_if_the_lead_had_booked(db, stage, proof):
    from app.models.client_checkin import ClientCheckIn
    from app.models.manual_payment import ManualPayment
    from app.models.sales_call_form import SalesCallForm

    org = _org(db)
    owner = _user(db, org)
    c, t = _thread(db, org)
    _convs(db, org).update({"assigned_rep_user_id": owner.id})
    made = uuid.UUID(c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "engaged_lead"}).json()["client_id"])
    chat_card = db.get(Client, made)
    chat_card.lifecycle_state = stage
    if proof == "calendar call":
        db.add(ClientCheckIn(
            org_id=org.id, client_id=made, event_id="e1", provider="calcom", is_sales_call=True,
            start_time=datetime.now(timezone.utc), attendee_email="d@example.com",
        ))
    elif proof == "call form":
        db.add(SalesCallForm(org_id=org.id, client_id=made, outcome="not_closed"))
    elif proof == "no close mark":
        chat_card.meta = {**(chat_card.meta or {}), "no_close": {"source": "close_survey"}}
    elif proof == "payment":
        db.add(ManualPayment(org_id=org.id, client_id=made, amount_cents=100))
    db.commit()
    card = _card(db, org, first_name="Dana", lifecycle_state=LifecycleState.BOOKED)
    c.put(f"/inbox/threads/{t['id']}/client", json={"client_id": str(card.id), "merge_card_id": str(made)})
    db.refresh(card)
    assert card.setter_user_id == owner.id
    _put(c, t["id"], None)
    db.refresh(card)
    assert card.setter_user_id == (owner.id if proof else None)


@pg
@pytest.mark.parametrize("unlinked", [False, True])
def test_a_long_job_that_rewrites_meta_keeps_the_newest_link_records(two_sessions, unlinked):
    from sqlalchemy.orm.attributes import flag_modified

    from app.services.instagram_dm_link import link, undo_link

    ids = two_sessions.ids
    if unlinked:
        with two_sessions.check() as s:
            link(s, ids.org, s.get(InstagramConversation, ids.second), ids.b)
    with two_sessions.check() as job:
        card = job.get(Client, ids.b)
        meta = dict(card.meta or {})
        with two_sessions.check() as s:
            conv = s.get(InstagramConversation, ids.second)
            if unlinked:
                undo_link(s, s.get(Client, ids.b), conv)
                conv.client_id = None
                s.commit()
            else:
                link(s, ids.org, conv, ids.b)
        card.lifecycle_state = LifecycleState.ENGAGED
        card.meta = {**meta, "follow_up_due_at": "2027-01-01T00:00:00Z"}
        flag_modified(card, "meta")
        job.commit()
    with two_sessions.check() as s:
        meta = s.get(Client, ids.b).meta
        assert meta["follow_up_due_at"] == "2027-01-01T00:00:00Z"
        assert ("instagram_links" in meta) is not unlinked


@pg
def test_booking_a_card_does_not_hold_up_rows_that_point_at_it(two_sessions):
    from sqlalchemy import text

    from app.services.instagram_dm_link import link

    ids = two_sessions.ids
    with two_sessions.check() as s:
        link(s, ids.org, s.get(InstagramConversation, ids.second), ids.b)
    with two_sessions.check() as job, two_sessions.check() as other:
        job.get(Client, ids.b).lifecycle_state = LifecycleState.BOOKED
        job.flush()
        other.execute(text("set local lock_timeout = '500ms'"))
        # What the foreign key check of an inserted payment or call takes.
        other.execute(text("select 1 from clients where id = :i for key share"), {"i": ids.b})


@pg
def test_the_calendar_placeholder_is_never_offered_or_linked(db):
    org = _org(db)
    c, t = _thread(db, org)
    row = _card(db, org, first_name="Calendar", last_name="Events", email=f"calendar-events-{org.id}@internal.sweep.local")
    assert _candidates(c, t["id"], q="calendar") == []
    assert c.put(f"/inbox/threads/{t['id']}/client", json={"client_id": str(row.id)}).status_code == 404


# --- Lead off: one rule for which cards go ------------------------------------------------


def _lead(c, tid, on):
    r = c.put(f"/inbox/threads/{tid}/lead", json={"is_lead": on})
    assert r.status_code == 200, r.text
    return r.json()


def _stage(c, tid, stage="engaged_lead"):
    r = c.put(f"/inbox/threads/{tid}/stage", json={"stage": stage})
    assert r.status_code == 200, r.text
    return r.json()["client_id"]


def _lead_off(c, tid):
    """Turn Lead off, checking that the question asked first told the truth."""
    preview = c.get(f"/inbox/threads/{tid}/lead-off").json()
    body = _lead(c, tid, False)
    assert preview == {k: body[k] for k in ("card_kept_reason", "card_removed")}
    return body


@pg
def test_lead_off_keeps_the_card_a_chat_was_combined_into(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    made = _stage(c, t["id"])
    # Nothing on the real card but a name, so only the merge says that it must stay.
    real = _card(db, org, first_name="dana_s", lifecycle_state=LifecycleState.COLD_LEAD)
    assert _put(c, t["id"], real.id, merge_card_id=made).status_code == 200
    body = _lead_off(c, t["id"])
    assert not body["card_removed"] and body["card_kept_reason"] == "it was linked by hand"
    assert db.query(Client).filter(Client.org_id == org.id).one().id == real.id


@pg
@pytest.mark.parametrize("chat_card_first", [True, False])
def test_lead_off_keeps_a_chat_card_combined_on_the_board(db, chat_card_first):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    made = db.get(Client, uuid.UUID(_stage(c, t["id"])))
    other = _card(db, org, lifecycle_state=LifecycleState.COLD_LEAD)
    _board_merge(db, org, *((made, other) if chat_card_first else (other, made)))
    body = _lead_off(c, t["id"])
    assert not body["card_removed"] and body["card_kept_reason"] == "it was combined with another card"
    assert db.query(Client).filter(Client.org_id == org.id).count() == 1


@pg
def test_lead_off_keeps_a_card_another_conversation_is_on(db):
    org = _org(db)
    c, one = _thread(db, org)
    _, two = _thread(db, org, sender=LEAD_2, mid="in2", text="second account")
    for t in (one, two):
        _set_username(db, t["id"], "dana_s")
    card = _stage(c, one["id"])
    assert _stage(c, two["id"]) == card  # found by the same handle
    body = _lead_off(c, one["id"])
    assert body["card_kept_reason"] == "another conversation is on it"
    assert c.get(f"/inbox/threads/{two['id']}").json()["thread"]["client_id"] == card
    # The last conversation takes the card with it, although the other one made it.
    assert _lead_off(c, two["id"])["card_removed"]
    assert db.query(Client).filter(Client.org_id == org.id).count() == 0


@pg
def test_lead_off_removes_a_renamed_chat_card_but_not_one_with_details(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    for field, value, kept in (("last_name", "Smith", None), ("phone", "+15550100", "it has their contact details"),
                               ("estimated_mrr", 500, "someone added details to it")):
        card = db.get(Client, uuid.UUID(_stage(c, t["id"])))
        card.first_name = "Dana"
        setattr(card, field, value)
        db.commit()
        body = _lead_off(c, t["id"])
        assert body["card_kept_reason"] == kept and body["card_removed"] is (kept is None)
        db.query(Client).filter(Client.org_id == org.id).delete()
        db.commit()
        _lead(c, t["id"], True)


@pg
def test_relinking_a_chat_to_the_card_it_made_does_not_protect_it(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    made = _stage(c, t["id"])
    _put(c, t["id"], None)
    _put(c, t["id"], made)
    assert _lead_off(c, t["id"])["card_removed"]


@pg
def test_undoing_lead_off_puts_the_chat_back_on_its_card(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    card = _card(db, org, first_name="Dana", lifecycle_state=LifecycleState.COLD_LEAD)
    _put(c, t["id"], card.id)
    _lead_off(c, t["id"])
    thread = _put(c, t["id"], card.id).json()["thread"]
    assert thread["is_lead"] and thread["client_id"] == str(card.id)
    db.refresh(card)
    assert card.instagram == "dana_s"
    assert _lead_off(c, t["id"])["card_kept_reason"] == "it was linked by hand"


@pg
def test_lead_off_preview_changes_nothing_and_stays_in_the_org(db):
    org, other = _org(db), _org(db, ig_account=None)
    c, t = _thread(db, org)
    empty = {"card_kept_reason": None, "card_removed": False}
    assert c.get(f"/inbox/threads/{t['id']}/lead-off").json() == empty
    card = _stage(c, t["id"])
    assert c.get(f"/inbox/threads/{t['id']}/lead-off").json()["card_removed"]
    assert c.get(f"/inbox/threads/{t['id']}").json()["thread"]["client_id"] == card
    assert _client(db, other.id).get(f"/inbox/threads/{t['id']}/lead-off").status_code == 404


@pg
def test_lead_filter_combines_with_the_others(db):
    org = _org(db)
    c, one = _thread(db, org)
    _, two = _thread(db, org, sender=LEAD_2, mid="in2", text="friend here")
    _lead(c, two["id"], False)

    def ids(**params):
        return {t["id"] for t in c.get("/inbox/threads", params=params).json()["items"]}

    assert ids() == {one["id"], two["id"]}
    assert ids(lead=True) == {one["id"]}
    assert ids(lead=False) == ids(filter="not_leads") == {two["id"]}
    assert ids(filter="unread") == {one["id"]}
    assert ids(filter="unread", lead=False) == {two["id"]}
    assert ids(from_ads=True) == set()
    db.query(InstagramConversation).filter_by(org_id=org.id, id=uuid.UUID(one["id"])).update({"source_type": "ad"})
    db.commit()
    assert ids(from_ads=True, filter="awaiting_reply") == ids(filter="ads") == {one["id"]}


@pg
def test_a_stale_profile_save_keeps_a_combined_card_safe_from_lead_off(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    made = db.get(Client, uuid.UUID(_stage(c, t["id"])))
    before = dict(made.meta)
    other = _card(db, org, last_name="Doe", lifecycle_state=LifecycleState.COLD_LEAD)
    _board_merge(db, org, made, other)
    update_client(made.id, ClientUpdate(meta=before), db=db, current_user=_user_ns(org))
    assert _lead_off(c, t["id"])["card_kept_reason"] == "it was combined with another card"


@pg
def test_a_combined_chat_card_still_gives_its_handle_back(db):
    """Combining on the board does not hide that the chat made the card."""
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    made = db.get(Client, uuid.UUID(_stage(c, t["id"])))
    _board_merge(db, org, made, _card(db, org, lifecycle_state=LifecycleState.COLD_LEAD))
    real = _card(db, org, first_name="Jane", lifecycle_state=LifecycleState.COLD_LEAD)
    assert _put(c, t["id"], real.id, merge_card_id=str(made.id)).status_code == 200
    _put(c, t["id"], None)
    db.refresh(real)
    assert real.instagram is None


@pg
def test_lead_off_does_not_delete_a_card_it_was_not_allowed_to(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    card = _stage(c, t["id"])
    url = f"/inbox/threads/{t['id']}/lead"
    assert c.put(url, json={"is_lead": False, "allow_card_removal": False}).status_code == 409
    thread = c.get(f"/inbox/threads/{t['id']}").json()["thread"]
    assert thread["is_lead"] and thread["client_id"] == card
    assert c.put(url, json={"is_lead": False, "allow_card_removal": True}).json()["card_removed"]


@pg
def test_lead_off_keeps_a_card_with_a_program_or_a_close_survey(db):
    from app.models.sales_call_form import SalesCallForm

    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    card = db.get(Client, uuid.UUID(_stage(c, t["id"])))
    card.program_start_date = datetime(2027, 1, 1)
    db.commit()
    url = f"/inbox/threads/{t['id']}/lead-off"
    assert c.get(url).json()["card_kept_reason"] == "someone added details to it"
    db.add(SalesCallForm(org_id=org.id, client_id=card.id, outcome="no_close"))
    db.commit()
    assert c.get(url).json()["card_kept_reason"] == "they have a Close Survey"


@pg
def test_combining_in_a_card_a_chat_once_made_keeps_the_result(db):
    """The chat was taken off its card first, so no conversation is on either card."""
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    made = db.get(Client, uuid.UUID(_stage(c, t["id"])))
    _put(c, t["id"], None)
    db.refresh(made)
    assert made.meta["instagram_card_thread"] == t["id"]
    keep = _card(
        db, org, first_name="dana_s", instagram="dana_s", lifecycle_state=LifecycleState.COLD_LEAD,
        created_at=datetime(2020, 1, 1),
    )
    keep_id = keep.id
    assert _board_merge(db, org, keep, made).id == keep_id
    assert _stage(c, t["id"]) == str(keep_id)
    assert _lead_off(c, t["id"])["card_kept_reason"] == "it was combined with another card"


@pg
def test_lead_off_keeps_a_card_with_a_stripe_customer(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "dana_s")
    card = db.get(Client, uuid.UUID(_stage(c, t["id"])))
    card.stripe_customer_id = "cus_1"
    db.commit()
    url = f"/inbox/threads/{t['id']}/lead"
    off = c.put(url, json={"is_lead": False, "allow_card_removal": False})
    assert off.status_code == 200 and off.json()["card_kept_reason"] == "someone added details to it"

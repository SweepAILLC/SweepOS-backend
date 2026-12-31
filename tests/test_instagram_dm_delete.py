"""Deleting a conversation from the inbox: what goes, what stays out, and what brings it back."""
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from app.api import instagram_inbox as I
from app.models.client import Client, LifecycleState
from app.models.dm_copilot import InstagramConversationInsight
from app.models.dm_sales_signals import InstagramConversationSignal
from app.models.instagram_conversation import InstagramConversation
from app.models.instagram_dm_event import InstagramDmEvent
from app.services import instagram_dm_delete as D
from app.services import instagram_dm_reconcile as R
from app.services import instagram_dm_send as S
from app.services.instagram_dm_ingest import ingest_messaging_event as ingest
from app.services.instagram_dm_kpi_sync import compute_org_days
from app.services.sales_credit import dm_activity
from tests.test_instagram_dm_ingest import IG, _encryption_key, _msg, _org, db, pg  # noqa: F401
from tests.test_instagram_dm_reconcile import FakeMeta, _m, _wire
from tests.test_instagram_inbox import LEAD_A, LEAD_B, _client, _now_ms, _seed

BASE = "/instagram-dm/inbox"


@pytest.fixture()
def admin(monkeypatch):
    monkeypatch.setattr(I, "user_can_manage_org_integrations", lambda user, db: True)


def _conv(db, org, lead=LEAD_A):
    return (
        db.query(InstagramConversation)
        .filter(InstagramConversation.org_id == org.id, InstagramConversation.ig_thread_id == lead)
        .one()
    )


def _texts(db, org, conv):
    r = _client(db, org.id).get(f"{BASE}/threads/{conv.id}")
    assert r.status_code == 200
    return [m["text"] for m in r.json()["messages"]]


@pg
def test_deleting_removes_the_messages_and_everything_derived_from_them(db, admin):
    org = _org(db)
    _seed(db, org)
    conv = _conv(db, org)
    conv.participant_username, conv.tags, conv.pitched_at = "jane.doe", ["Hot"], datetime.now(timezone.utc)
    db.add(InstagramConversationInsight(org_id=org.id, conversation_id=conv.id, analysis_encrypted="x"))
    db.add(InstagramConversationSignal(org_id=org.id, conversation_id=conv.id))
    db.flush()
    c = _client(db, org.id)

    r = c.delete(f"{BASE}/threads/{conv.id}")
    assert r.status_code == 204 and r.content == b""

    for model in (InstagramDmEvent, InstagramConversationInsight, InstagramConversationSignal):
        assert db.query(model).filter(model.conversation_id == conv.id).count() == 0
    db.expire_all()
    conv = _conv(db, org)
    assert conv.participant_username is None and conv.tags is None and conv.referral is None
    assert conv.ad_id is None and conv.pitched_at is None and conv.last_message_at is None
    # The other conversations are untouched, and every way to reach this one says it is gone.
    listed = c.get(f"{BASE}/threads").json()
    assert listed["total"] == 2 and str(conv.id) not in [t["id"] for t in listed["items"]]
    assert c.get(f"{BASE}/threads", params={"q": "still open"}).json()["total"] == 0
    assert c.get(f"{BASE}/stats").json()["threads"] == 2
    assert c.get(f"{BASE}/tags").json() == {"tags": []}
    assert c.get(f"{BASE}/threads/{conv.id}").status_code == 404
    assert c.post(f"{BASE}/threads/{conv.id}/messages", json={"text": "hi"}).status_code == 404
    assert c.delete(f"{BASE}/threads/{conv.id}").status_code == 404


@pg
def test_only_admins_of_the_same_org_can_delete(db, monkeypatch):
    org, other = _org(db), _org(db, ig_account="17841400000000999")
    _seed(db, org)
    conv = _conv(db, org)
    monkeypatch.setattr(I, "user_can_manage_org_integrations", lambda user, db: False)
    assert _client(db, org.id).delete(f"{BASE}/threads/{conv.id}").status_code == 403
    monkeypatch.setattr(I, "user_can_manage_org_integrations", lambda user, db: True)
    assert _client(db, other.id).delete(f"{BASE}/threads/{conv.id}").status_code == 404
    assert _texts(db, org, conv) == ["is this still open?"]
    assert D.delete_conversation(db, other.id, conv.id, user_id=None) is False  # last: refusing rolls back


@pg
def test_a_replayed_message_stays_out_and_a_new_one_brings_the_chat_back(db, admin):
    org = _org(db)
    _seed(db, org)
    conv = _conv(db, org)
    old = _msg("a1", "is this still open?", sender=LEAD_A, ts=round(conv.last_message_at.timestamp() * 1000))
    assert D.delete_conversation(db, org.id, conv.id, user_id=None)

    assert ingest(db, org.id, IG, old) is None
    # Unsending an old message on Instagram leaves nothing behind either.
    ingest(db, org.id, IG, {**old, "message": {"mid": "a1", "is_deleted": True}})
    # Nor does the same message with the milliseconds the refresh had cut off.
    assert ingest(db, org.id, IG, {**old, "timestamp": old["timestamp"] + 900}) is None
    assert db.query(InstagramDmEvent).filter(InstagramDmEvent.conversation_id == conv.id).count() == 0
    assert _client(db, org.id).get(f"{BASE}/threads/{conv.id}").status_code == 404

    assert ingest(db, org.id, IG, _msg("a2", "hello again", sender=LEAD_A, ts=_now_ms(0))) is not None
    assert _texts(db, org, conv) == ["hello again"]
    ingest(db, org.id, IG, old)
    assert _texts(db, org, conv) == ["hello again"]
    # It can be deleted a second time.
    assert D.delete_conversation(db, org.id, conv.id, user_id=None)
    assert ingest(db, org.id, IG, _msg("a2", "hello again", sender=LEAD_A, ts=_now_ms(0.1))) is None


@pg
def test_a_new_message_unsent_before_it_arrives_never_shows(db):
    org = _org(db)
    _seed(db, org)
    conv = _conv(db, org)
    assert D.delete_conversation(db, org.id, conv.id, user_id=None)
    new = _msg("a2", "wrong person, sorry", sender=LEAD_A, ts=_now_ms(1))
    before = _client(db, org.id).get(f"{BASE}/stats").json()["inbound_messages"]
    ingest(db, org.id, IG, {**new, "message": {"mid": "a2", "is_deleted": True}})
    assert _client(db, org.id).get(f"{BASE}/stats").json()["inbound_messages"] == before
    ingest(db, org.id, IG, new)
    stored = db.query(InstagramDmEvent).filter_by(conversation_id=conv.id).all()
    assert [e.text_encrypted for e in stored] == [None]


@pg
def test_a_message_sweep_had_not_received_yet_still_arrives(db):
    """The webhook was late or lost: the person who deleted the chat never saw this message."""
    org = _org(db)
    _seed(db, org)
    conv = _conv(db, org)  # its newest message is 30 minutes old
    assert D.delete_conversation(db, org.id, conv.id, user_id=None)
    ingest(db, org.id, IG, _msg("a2", "anyone there?", sender=LEAD_A, ts=_now_ms(29.5)))
    assert _texts(db, org, conv) == ["anyone there?"]


@pg
def test_refresh_from_instagram_does_not_restore_a_deleted_conversation(monkeypatch, db):
    org = _org(db)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    at = now - timedelta(minutes=30)
    ingest(db, org.id, IG, _msg("m1", "hi", sender=LEAD_A, ts=int(at.timestamp() * 1000)))
    db.query(InstagramDmEvent).filter_by(org_id=org.id).update({"sent_by": S.SENT_BY_SWEEP_USER})
    conv = _conv(db, org)
    assert D.delete_conversation(db, org.id, conv.id, user_id=None)
    # A reply sent from Sweep: Instagram dates it slightly later than Sweep did.
    late = at + timedelta(seconds=20)
    fake = FakeMeta({"c1": (LEAD_A, "jane.doe", late, [_m("m1", "hi", LEAD_A, late)])})
    _wire(monkeypatch, fake)
    assert R.reconcile_org(db, org.id)["stored"] == 0
    assert fake.calls == [f"{IG}/conversations"]  # not even fetched, now or for its history

    # Something else touched the thread on Instagram: read, but nothing old is stored.
    fake.threads["c1"] = (LEAD_A, "jane.doe", now, fake.threads["c1"][3])
    assert R.reconcile_org(db, org.id)["stored"] == 0
    assert _conv(db, org).participant_username is None

    fake.threads["c1"] = (LEAD_A, "jane.doe", now, [_m("m2", "back again", LEAD_A, now), *fake.threads["c1"][3]])
    assert R.reconcile_org(db, org.id)["stored"] == 1
    assert _texts(db, org, conv) == ["back again"]
    assert _conv(db, org).participant_username == "jane.doe"


@pg
def test_card_owner_and_lead_switch_survive_a_delete(db, admin):
    org = _org(db)
    _seed(db, org)
    card = Client(org_id=org.id, first_name="Jane", instagram="jane.doe", lifecycle_state=LifecycleState.ENGAGED)
    db.add(card)
    db.flush()
    conv = _conv(db, org)
    conv.client_id, conv.is_lead = card.id, False
    db.flush()
    c = _client(db, org.id)
    assert len(c.get(f"{BASE}/clients/{card.id}/threads").json()["linked"]) == 1

    assert c.delete(f"{BASE}/threads/{conv.id}").status_code == 204
    assert db.query(Client).filter(Client.id == card.id).count() == 1
    assert c.get(f"{BASE}/clients/{card.id}/threads").json()["linked"] == []
    assert dm_activity(db, org.id, card.id) is None

    ingest(db, org.id, IG, _msg("a2", "hello again", sender=LEAD_A, ts=_now_ms(0)))
    linked = c.get(f"{BASE}/clients/{card.id}/threads").json()["linked"]
    assert [t["id"] for t in linked] == [str(conv.id)] and linked[0]["is_lead"] is False


@pg
def test_a_deleted_chat_leaves_the_kpis_and_does_not_return_as_a_new_conversation(db):
    org = _org(db)
    ingest(db, org.id, IG, _msg("b1", "how much?", sender=LEAD_B, ts=_now_ms(120)))
    conv = _conv(db, org, LEAD_B)
    conv.history_checked_at = datetime.now(timezone.utc)
    db.flush()
    today = datetime.now(timezone.utc).date()

    def new_conversations():
        days = compute_org_days(db, org.id, today - timedelta(days=2), today, timezone.utc)
        return sum(d["new_conversations"] for d in days.values())

    assert new_conversations() == 1
    assert D.delete_conversation(db, org.id, conv.id, user_id=None)
    assert new_conversations() == 0
    ingest(db, org.id, IG, _msg("b2", "still there?", sender=LEAD_B, ts=_now_ms(0)))
    assert new_conversations() == 0


@pg
def test_a_reply_in_flight_while_the_chat_is_deleted_says_so(monkeypatch, db):
    org = _org(db)
    # Instagram's clock is a little ahead, so the deleted part ends after the reply.
    ingest(db, org.id, IG, _msg("a1", "hi", sender=LEAD_A, ts=_now_ms(-0.1)))
    conv = _conv(db, org)
    monkeypatch.setattr(S, "_connection", lambda db, org_id: ("instagram_login", "tok", {}, IG))

    def post(*_args):
        assert D.delete_conversation(db, org.id, conv.id, user_id=None)
        return {"message_id": "out1"}

    monkeypatch.setattr(S, "_post_message", post)
    monkeypatch.setattr(db, "rollback", lambda: None)  # the fixture's outer transaction holds the setup
    with pytest.raises(S.SendError) as e:
        S.send_text(db, org.id, conv, "hey", user_id=uuid.uuid4())
    assert e.value.status_code == 409 and "was sent" in str(e.value)
    assert db.query(InstagramDmEvent).filter(InstagramDmEvent.conversation_id == conv.id).count() == 0


@pg
def test_a_copilot_run_in_flight_stores_nothing_once_the_chat_is_deleted(monkeypatch, db):
    from app.services import dm_copilot_thread as T
    from app.services import llm_client

    org = _org(db)
    ingest(db, org.id, IG, _msg("a1", "how much is it?", sender=LEAD_A, ts=_now_ms(5)))
    conv = _conv(db, org)

    def model(*_args, **_kwargs):
        assert D.delete_conversation(db, org.id, conv.id, user_id=None)
        return {"summary": "wants the price"}

    monkeypatch.setattr(llm_client, "llm_available", lambda: True)
    monkeypatch.setattr(llm_client, "chat_json", model)
    monkeypatch.setattr(T, "paused_reason", lambda db, conv: None)
    monkeypatch.setattr(T, "consume_daily_allowance", lambda org_id: True)
    with pytest.raises(T.CopilotUnavailable):
        T.analyze_thread(db, conv)
    assert db.query(InstagramConversationInsight).filter_by(conversation_id=conv.id).count() == 0


@pg
def test_the_name_of_a_deleted_chat_is_not_looked_up_again(monkeypatch, db):
    from app.services import instagram_dm_profiles as P
    from tests.test_instagram_dm_compliance import _connect_ig_login

    org = _org(db)
    ingest(db, org.id, IG, _msg("a1", "hi", sender=LEAD_A, ts=_now_ms(5)))
    ingest(db, org.id, IG, _msg("b1", "hi", sender=LEAD_B, ts=_now_ms(5)))
    _connect_ig_login(db, org)
    assert D.delete_conversation(db, org.id, _conv(db, org).id, user_id=None)
    asked = []
    monkeypatch.setattr(P, "_allowed", lambda org_id: True)
    monkeypatch.setattr(P, "_lookup", lambda *a, **k: asked.append(a))
    monkeypatch.setattr(P, "_lookup_via_conversations", lambda *a, **k: None)
    P.enrich_missing_usernames(db, org.id)
    assert LEAD_B in str(asked) and LEAD_A not in str(asked)


@pg
@pytest.mark.parametrize("expired", [False, True])
def test_a_transcription_in_flight_says_the_chat_was_deleted(monkeypatch, db, expired):
    from app.services import dm_sales_signal_service, instagram_transcript_service
    from app.services import instagram_dm_media as M

    org = _org(db)
    ingest(db, org.id, IG, _msg("a1", "hi", sender=LEAD_A, ts=_now_ms(5)))
    conv = _conv(db, org)
    event = db.query(InstagramDmEvent).filter_by(conversation_id=conv.id).one()

    def whisper(*_args, **_kwargs):
        assert D.delete_conversation(db, org.id, conv.id, user_id=None)
        if expired:
            db.expire(event)  # what a commit does after refreshing an expired link
        return "hello"

    monkeypatch.setattr(dm_sales_signal_service, "still_connected", lambda db, org_id: True)
    monkeypatch.setattr(M, "voice_index", lambda event: 0)
    monkeypatch.setattr(M, "fetch_attachment", lambda *a: (b"x", "audio/mp4"))
    monkeypatch.setattr(instagram_transcript_service, "_whisper_transcribe", whisper)
    with pytest.raises(M.MediaError) as e:
        M.transcribe_voice_note(db, org.id, event)
    assert e.value.status_code == 404

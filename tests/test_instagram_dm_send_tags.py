"""Manual replies (Meta reply windows, echo de-duplication), search, and tags that move pipeline cards."""
import time
import uuid
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import instagram_inbox as I
from app.api.deps import get_current_user, get_db
from app.models.client import Client, LifecycleState
from app.services import instagram_dm_send as S
from app.services import meta_graph_client as meta
from app.services.instagram_dm_ingest import ingest_messaging_event as ingest
from tests.test_instagram_dm_ingest import IG, _encryption_key, _events, _msg, _org, db, pg  # noqa: F401

LEAD = "990000000000201"
LEAD_2 = "990000000000202"


def _ms(minutes_ago: float) -> int:
    return int((time.time() - minutes_ago * 60) * 1000)


def _client(db, org_id):
    app = FastAPI()
    app.include_router(I.router, prefix="/inbox")
    user = SimpleNamespace(org_id=org_id, selected_org_id=org_id, id=None)
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


def _thread(db, org, *, minutes_ago=30, sender=LEAD, mid="in1", text="hey there"):
    ingest(db, org.id, IG, _msg(mid, text, sender=sender, ts=_ms(minutes_ago)))
    db.commit()
    c = _client(db, org.id)
    return c, next(t for t in c.get("/inbox/threads").json()["items"] if t["last_message_preview"] == text)


def _fake_send(monkeypatch, calls, *, fail=None):
    monkeypatch.setattr(I, "check_sliding_window", lambda *a, **k: None)

    def post(login_type, token, scope, account_id, params):
        calls.append(params)
        if fail:
            raise fail
        return {"recipient_id": LEAD, "message_id": f"sent_{len(calls)}"}

    monkeypatch.setattr(S, "_post_message", post)


@pg
def test_reply_inside_24_hours_is_stored_once_even_after_the_echo(monkeypatch, db):
    org = _org(db)
    c, t = _thread(db, org)
    calls = []
    _fake_send(monkeypatch, calls)
    assert t["reply_window"] == "open"
    r = c.post(f"/inbox/threads/{t['id']}/messages", json={"text": "  Thanks for reaching out!  "})
    assert r.status_code == 200, r.text
    assert r.json()["sent_by"] == "human_sweep" and r.json()["text"] == "Thanks for reaching out!"
    assert calls[0]["messaging_type"] == "RESPONSE" and "tag" not in calls[0]
    assert '"id": "%s"' % LEAD in calls[0]["recipient"]
    # Meta echoes the business's own message with the same id.
    ingest(db, org.id, IG, _msg("sent_1", "Thanks for reaching out!", sender=IG, recipient=LEAD, ts=_ms(0), is_echo=True))
    db.commit()
    out = [e for e in _events(db, org) if e.direction == "outbound"]
    assert len(out) == 1 and out[0].sent_by == "human_sweep"
    detail = c.get(f"/inbox/threads/{t['id']}").json()
    assert detail["thread"]["last_direction"] == "outbound" and not detail["thread"]["awaiting_reply"]


@pg
def test_echo_landing_first_is_marked_as_sent_from_sweep(monkeypatch, db):
    org = _org(db)
    c, t = _thread(db, org)
    calls = []
    _fake_send(monkeypatch, calls)
    ingest(db, org.id, IG, _msg("sent_1", "hi", sender=IG, recipient=LEAD, ts=_ms(0), is_echo=True))
    db.commit()
    assert c.post(f"/inbox/threads/{t['id']}/messages", json={"text": "hi"}).status_code == 200
    out = [e for e in _events(db, org) if e.direction == "outbound"]
    assert len(out) == 1 and out[0].sent_by == "human_sweep"


@pg
def test_reply_after_24_hours_uses_the_human_agent_tag(monkeypatch, db):
    org = _org(db)
    c, t = _thread(db, org, minutes_ago=2 * 24 * 60)
    calls = []
    _fake_send(monkeypatch, calls)
    assert t["reply_window"] == "human_agent"
    assert c.post(f"/inbox/threads/{t['id']}/messages", json={"text": "Following up"}).status_code == 200
    assert calls[0]["messaging_type"] == "MESSAGE_TAG" and calls[0]["tag"] == "HUMAN_AGENT"


@pg
def test_human_agent_refusal_explains_the_approval(monkeypatch, db):
    org = _org(db)
    c, t = _thread(db, org, minutes_ago=3 * 24 * 60)
    _fake_send(monkeypatch, [], fail=meta.MetaGraphError("not allowed"))
    r = c.post(f"/inbox/threads/{t['id']}/messages", json={"text": "Following up"})
    assert r.status_code == 409 and "Human Agent" in r.json()["detail"]
    assert not [e for e in _events(db, org) if e.direction == "outbound"]


@pg
def test_no_reply_after_7_days_and_no_blank_or_long_messages(monkeypatch, db):
    org = _org(db)
    c, t = _thread(db, org, minutes_ago=8 * 24 * 60)
    calls = []
    _fake_send(monkeypatch, calls)
    assert t["reply_window"] == "closed"
    r = c.post(f"/inbox/threads/{t['id']}/messages", json={"text": "hello"})
    assert r.status_code == 409 and "7 days" in r.json()["detail"]
    org2 = _org(db, "17841400000000999")
    c2, t2 = _thread(db, org2, sender=LEAD_2)
    assert c2.post(f"/inbox/threads/{t2['id']}/messages", json={"text": "   "}).status_code == 422
    assert c2.post(f"/inbox/threads/{t2['id']}/messages", json={"text": "x" * 1001}).status_code == 422
    assert calls == []


@pg
def test_cannot_send_or_tag_another_orgs_thread(monkeypatch, db):
    org = _org(db)
    other = _org(db, "17841400000000998")
    _, t = _thread(db, org)
    calls = []
    _fake_send(monkeypatch, calls)
    c = _client(db, other.id)
    assert c.post(f"/inbox/threads/{t['id']}/messages", json={"text": "hi"}).status_code == 404
    assert c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "booked"}).status_code == 404
    assert c.put(f"/inbox/threads/{t['id']}/tags", json={"tags": ["x"]}).status_code == 404
    assert calls == []


def _set_username(db, thread_id, username):
    from app.models.instagram_conversation import InstagramConversation

    db.query(InstagramConversation).filter(InstagramConversation.id == uuid.UUID(thread_id)).update(
        {"participant_username": username}
    )
    db.commit()


@pg
def test_stage_tag_creates_a_pipeline_card_and_follows_the_board(db):
    org = _org(db)
    c, t = _thread(db, org)
    _set_username(db, t["id"], "lead_one")
    r = c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "cold_lead"})
    assert r.status_code == 200 and r.json()["stage"] == "cold_lead"
    client = db.query(Client).filter(Client.org_id == org.id).one()
    assert client.instagram == "lead_one" and client.lifecycle_state == LifecycleState.COLD_LEAD
    assert str(client.id) == r.json()["client_id"]
    # Moving the card on the Pipeline board changes the thread's tag.
    client.lifecycle_state = LifecycleState.BOOKED
    db.commit()
    assert c.get(f"/inbox/threads/{t['id']}").json()["thread"]["stage"] == "booked"
    expected = {
        "engaged_lead": LifecycleState.ENGAGED,
        "no_show": LifecycleState.NO_SHOW,
        "no_close": LifecycleState.NO_CLOSE,
        "closed": LifecycleState.ACTIVE,
    }
    for stage, state in expected.items():
        assert c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": stage}).json()["stage"] == stage
        db.refresh(client)
        assert client.lifecycle_state == state
    assert db.query(Client).filter(Client.org_id == org.id).count() == 1
    # A card moved to Dead on the board has no stage tag (No Close is its own column now).
    client.lifecycle_state = LifecycleState.DEAD
    db.commit()
    assert c.get(f"/inbox/threads/{t['id']}").json()["thread"]["stage"] is None
    assert c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "vip"}).status_code == 422


@pg
def test_stage_tag_reuses_the_client_with_that_instagram_handle(db):
    org = _org(db)
    existing = Client(org_id=org.id, first_name="Dana", instagram="@Lead_One ", lifecycle_state=LifecycleState.ENGAGED)
    db.add(existing)
    db.commit()
    c, t = _thread(db, org)
    _set_username(db, t["id"], "lead_one")
    assert c.put(f"/inbox/threads/{t['id']}/stage", json={"stage": "booked"}).json()["client_id"] == str(existing.id)
    db.refresh(existing)
    assert existing.lifecycle_state == LifecycleState.BOOKED
    assert db.query(Client).filter(Client.org_id == org.id).count() == 1


@pg
def test_custom_tags_search_and_filters(db):
    org = _org(db)
    c, a = _thread(db, org, mid="a1", text="interested in the program")
    _, b = _thread(db, org, mid="b1", sender=LEAD_2, text="what does it cost")
    _set_username(db, a["id"], "alpha_lead")
    r = c.put(f"/inbox/threads/{a['id']}/tags", json={"tags": [" Hot ", "hot", "VIP", "", "x" * 40]})
    assert r.json()["tags"] == ["Hot", "VIP", "x" * 32]
    assert c.put(f"/inbox/threads/{b['id']}/tags", json={"tags": [str(i) for i in range(11)]}).status_code == 422
    c.put(f"/inbox/threads/{b['id']}/stage", json={"stage": "booked"})

    def ids(**params):
        return [t["id"] for t in c.get("/inbox/threads", params=params).json()["items"]]

    assert ids(q="alpha") == [a["id"]]
    assert ids(q="vip") == [a["id"]]
    assert ids(q="COST") == [b["id"]]
    assert ids(q="nothing-matches") == []
    assert ids(tag="Hot") == [a["id"]]
    assert ids(stage="booked") == [b["id"]]
    assert c.get("/inbox/threads", params={"stage": "vip"}).status_code == 422
    assert c.get("/inbox/tags").json()["tags"] == ["Hot", "VIP", "x" * 32]


@pg
def test_several_stages_and_tags_combine(db):
    org = _org(db)
    c, a = _thread(db, org, mid="a1", text="hi")
    _, b = _thread(db, org, mid="b1", sender=LEAD_2, text="hey")
    c.put(f"/inbox/threads/{a['id']}/stage", json={"stage": "booked"})
    c.put(f"/inbox/threads/{a['id']}/tags", json={"tags": ["Hot"]})
    c.put(f"/inbox/threads/{b['id']}/stage", json={"stage": "engaged_lead"})
    c.put(f"/inbox/threads/{b['id']}/tags", json={"tags": ["Cold"]})

    def ids(params):
        r = c.get("/inbox/threads", params=params)
        assert r.status_code == 200, r.text
        return sorted(t["id"] for t in r.json()["items"])

    both = sorted([a["id"], b["id"]])
    # Any of several stages; a repeated stage is harmless.
    assert ids([("stage", "booked"), ("stage", "engaged_lead"), ("stage", "booked")]) == both
    # Stages and tags together: in one of the stages AND with one of the tags.
    assert ids([("stage", "booked"), ("stage", "engaged_lead"), ("tag", "Hot")]) == [a["id"]]
    assert ids([("stage", "engaged_lead"), ("tag", "Hot")]) == []
    assert ids([("tag", "Hot"), ("tag", "Cold")]) == both
    # Empty values are ignored; one bad stage in the list is refused.
    assert ids([("stage", "")]) == both
    assert c.get("/inbox/threads", params=[("stage", "booked"), ("stage", "nope")]).status_code == 422

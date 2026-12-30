"""Refreshing Instagram DMs from Meta's Conversations API: missed messages, no duplicates, throttles."""
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import instagram_inbox as I
from app.api.deps import get_current_user, get_db
from app.models.instagram_conversation import InstagramConversation
from app.models.instagram_dm_event import InstagramDmEvent
from app.services import instagram_dm_reconcile as R
from app.services import instagram_dm_send as S
from app.services import instagram_login_client as ig_login
from app.services.instagram_dm_ingest import ingest_messaging_event as ingest
from app.services.meta_graph_client import MetaGraphError
from tests.test_instagram_dm_ingest import IG, _encryption_key, _msg, _org, db, pg  # noqa: F401

LEAD = "990000000000401"
LEAD_2 = "990000000000402"


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S+0000")


class FakeMeta:
    """Conversations API stand-in. Records every GET path."""

    def __init__(self, threads):
        self.threads = threads  # {conv_id: (lead_id, username, updated, [messages newest first])}
        self.calls = []
        self.throttle_threads = False

    def get(self, path, params):
        self.calls.append(path)
        if path.endswith("/conversations"):
            return {
                "data": [
                    {
                        "id": cid,
                        "updated_time": _iso(updated),
                        "participants": {"data": [{"id": IG, "username": "coach"}, {"id": lead, "username": name}]},
                    }
                    for cid, (lead, name, updated, _msgs) in self.threads.items()
                ]
            }
        if self.throttle_threads:
            raise ig_login.InstagramLoginError("Instagram rate limit reached", status_code=429)
        return {"messages": {"data": self.threads[path][3]}, "id": path}


def _wire(monkeypatch, fake):
    monkeypatch.setattr(S, "_connection", lambda db, org_id: ("instagram_login", "tok", {}, IG))
    monkeypatch.setattr(ig_login, "_get", fake.get)


def _m(mid, text, sender, at):
    return {"id": mid, "created_time": _iso(at), "from": {"id": sender}, "message": text}


def _events(db, org):
    return db.query(InstagramDmEvent).filter(InstagramDmEvent.org_id == org.id).all()


@pg
def test_refresh_stores_what_the_webhook_missed_without_duplicates(monkeypatch, db):
    org = _org(db)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    # The webhook delivered the lead's first message, then missed our reply and their answer.
    ingest(db, org.id, IG, _msg("m1", "hi", sender=LEAD, ts=int((now - timedelta(minutes=30)).timestamp() * 1000)))
    db.commit()
    fake = FakeMeta({
        "c1": (LEAD, "lead_one", now, [
            _m("m3", "sounds good", LEAD, now),
            _m("m2", "hey! want details?", IG, now - timedelta(minutes=20)),
            _m("m1", "hi", LEAD, now - timedelta(minutes=30)),
        ]),
    })
    _wire(monkeypatch, fake)
    out = R.reconcile_org(db, org.id)
    assert out == {"checked": 1, "fetched": 1, "stored": 2, "unread": 0}
    events = sorted(_events(db, org), key=lambda e: e.sent_at)
    assert [e.direction for e in events] == ["inbound", "outbound", "inbound"]
    conv = db.query(InstagramConversation).filter(InstagramConversation.org_id == org.id).one()
    assert conv.participant_username == "lead_one"
    assert R._aware(conv.last_inbound_at) == now

    # Running again: the thread is up to date, so only the list is fetched.
    fake.calls.clear()
    assert R.reconcile_org(db, org.id) == {"checked": 1, "fetched": 0, "stored": 0, "unread": 0}
    assert fake.calls == [f"{IG}/conversations"]
    assert len(_events(db, org)) == 3


@pg
def test_refresh_creates_a_thread_the_webhook_never_saw(monkeypatch, db):
    org = _org(db)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    fake = FakeMeta({"c2": (LEAD_2, "new_lead", now, [_m("n1", "is this open?", LEAD_2, now)])})
    _wire(monkeypatch, fake)
    assert R.reconcile_org(db, org.id)["stored"] == 1
    conv = db.query(InstagramConversation).filter(InstagramConversation.org_id == org.id).one()
    assert conv.ig_thread_id == LEAD_2 and conv.participant_username == "new_lead" and conv.is_lead


@pg
def test_a_throttle_stops_the_run_without_failing_it(monkeypatch, db):
    org = _org(db)
    now = datetime.now(timezone.utc)
    fake = FakeMeta({"c1": (LEAD, "a", now, []), "c2": (LEAD_2, "b", now, [])})
    fake.throttle_threads = True
    _wire(monkeypatch, fake)
    assert R.reconcile_org(db, org.id) == {"checked": 1, "fetched": 0, "stored": 0, "unread": 1}
    assert len([c for c in fake.calls if not c.endswith("/conversations")]) == 1


def _fb(code):
    return MetaGraphError("x", raw={"error": {"code": code}})


@pytest.mark.parametrize("error,refused", [
    (ig_login.InstagramLoginError("x", status_code=400, raw={"error": {"code": 100}}), True),
    (ig_login.InstagramLoginError("x", status_code=403), True),
    (_fb(100), True), (_fb(230), True),
    (ig_login.InstagramLoginError("x", status_code=500), False),
    (ig_login.InstagramLoginError("x", status_code=400, raw={"error": {"code": 190}}), False),
    (ig_login.InstagramLoginError("timed out"), False),
    (MetaGraphError("timed out"), False), (_fb(2), False), (_fb(190), False),
])
def test_a_thread_meta_refuses_is_told_from_a_failed_read(error, refused):
    assert R._refused(error) is refused


@pg
@pytest.mark.parametrize("error,unread,asked_again", [
    (_fb(100), 0, False), (_fb(2), 1, True),
    (ig_login.InstagramLoginError("Instagram rate limit reached", status_code=429), 1, True),
])
def test_history_reads_that_failed_are_reported_as_unread(monkeypatch, db, error, unread, asked_again):
    org = _org(db)
    ingest(db, org.id, IG, _msg("m1", "hi", sender=LEAD, ts=int(datetime.now(timezone.utc).timestamp() * 1000)))
    db.commit()

    def get(_path, params):
        if "user_id" in params:
            raise error
        return {"data": []}

    monkeypatch.setattr(S, "_connection", lambda db, org_id: ("instagram_login", "tok", {}, IG))
    monkeypatch.setattr(ig_login, "_get", get)
    assert R.reconcile_org(db, org.id)["unread"] == unread
    checked = db.query(InstagramConversation.history_checked_at).filter(InstagramConversation.org_id == org.id).scalar()
    assert (checked is None) is asked_again


def test_graph_messages_become_webhook_events():
    at = datetime(2026, 12, 14, 6, 25, 59, tzinfo=timezone.utc)
    out = R.to_messaging_event(
        {"id": "mid1", "created_time": "2026-12-14T06:25:59+0000", "from": {"id": IG}, "message": "",
         "attachments": {"data": [{"image_data": {"url": "https://cdn.example/x.jpg"}}]}},
        IG, LEAD,
    )
    assert out["sender"]["id"] == IG and out["recipient"]["id"] == LEAD
    assert out["timestamp"] == int(at.timestamp() * 1000)
    assert out["message"]["is_echo"] and out["message"]["attachments"][0]["type"] == "image"
    assert "text" not in out["message"]
    assert R.to_messaging_event({"id": "x"}, IG, LEAD) is None


@pg
def test_refresh_endpoint_calls_meta_at_most_every_couple_of_minutes(monkeypatch, db):
    org = _org(db)
    fake = FakeMeta({})
    _wire(monkeypatch, fake)
    app = FastAPI()
    app.include_router(I.router, prefix="/inbox")
    user = SimpleNamespace(org_id=org.id, selected_org_id=org.id, id=uuid.uuid4())
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    c = TestClient(app)
    first = c.post("/inbox/refresh")
    assert first.status_code == 200 and first.json() == {"refreshed": True, "stored": 0}
    second = c.post("/inbox/refresh")
    assert second.status_code == 200 and second.json()["refreshed"] is False
    assert len(fake.calls) == 1


def test_graph_shares_stories_link_cards_and_unsupported_are_kept():
    from app.services.instagram_dm_ingest import _attachments, _message_type

    def conv(extra):
        msg = {"id": "m", "created_time": "2026-12-14T06:25:59+0000", "from": {"id": LEAD}, **extra}
        return R.to_messaging_event(msg, IG, LEAD)["message"]

    m = conv({"shares": {"data": [{"link": "https://www.instagram.com/reel/abc/"}]}})
    assert _message_type(m) == "share" and _attachments(m) == [{"type": "share", "url": "https://www.instagram.com/reel/abc/"}]

    story = "https://lookaside.fbsbx.com/ig_messaging_cdn/?asset_id=1"
    m = conv({"message": "fire", "story": {"reply_to": {"link": story, "id": "1"}}})
    assert _message_type(m) == "story_reply" and _attachments(m) == [{"type": "story", "url": story}]

    m = conv({"story": {"mention": {"link": story, "id": "2"}}})
    assert _message_type(m) == "story_mention"

    m = conv({"attachments": {"data": [{"generic_template": {
        "title": "Book", "cta": [{"title": "Go", "url": "https://cal.com/x", "type": "web_url"}]}}]}})
    assert _message_type(m) == "template"
    assert _attachments(m) == [{"type": "template", "title": "Book", "link": "https://cal.com/x"}]

    assert _message_type(conv({"is_unsupported": True})) == "unsupported"

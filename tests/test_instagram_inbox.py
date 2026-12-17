"""Instagram Conversations inbox API: org scoping, thread list and filters, thread detail, stats."""
import time
import uuid
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import instagram_inbox as I
from app.api.deps import get_current_user, get_db
from tests.test_instagram_dm_ingest import IG, _encryption_key, _msg, _org, db, pg  # noqa: F401  (fixtures)

LEAD_A = "990000000000101"
LEAD_B = "990000000000102"
LEAD_C = "990000000000103"


def _now_ms(minutes_ago: float = 0) -> int:
    return int((time.time() - minutes_ago * 60) * 1000)


def _client(db, org_id):
    app = FastAPI()
    app.include_router(I.router, prefix="/instagram-dm/inbox")
    user = SimpleNamespace(org_id=org_id, selected_org_id=org_id, id=uuid.uuid4())
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


def _seed(db, org):
    """A: lead waiting 30 min (ad). B: answered after 15 min. C: lead waiting 30 hours (window missed)."""
    from app.services.instagram_dm_ingest import ingest_messaging_event as ingest

    ingest(db, org.id, IG, _msg("a1", "is this still open?", sender=LEAD_A, ts=_now_ms(30),
                                referral={"source": "ADS", "type": "OPEN_THREAD", "ad_id": "ad_123"}))
    ingest(db, org.id, IG, _msg("b1", "how much is coaching?", sender=LEAD_B, ts=_now_ms(120)))
    ingest(db, org.id, IG, _msg("b2", "happy to explain", sender=IG, recipient=LEAD_B, ts=_now_ms(105), is_echo=True))
    ingest(db, org.id, IG, _msg("c1", "hello?", sender=LEAD_C, ts=_now_ms(30 * 60)))


@pg
def test_thread_list_is_newest_first_with_preview_and_reply_state(db):
    org = _org(db)
    _seed(db, org)
    r = _client(db, org.id).get("/instagram-dm/inbox/threads")
    assert r.status_code == 200
    body = r.json()
    assert body["total"] == 3
    a, b, c = body["items"]
    assert a["source_type"] == "ad" and a["ad_id"] == "ad_123"
    assert a["awaiting_reply"] and a["window_open"] and a["last_message_preview"] == "is this still open?"
    assert not b["awaiting_reply"] and b["last_direction"] == "outbound" and b["message_count"] == 2
    assert c["awaiting_reply"] and not c["window_open"]


@pg
def test_filters_narrow_the_list(db):
    org = _org(db)
    _seed(db, org)
    c = _client(db, org.id)
    waiting = c.get("/instagram-dm/inbox/threads", params={"filter": "awaiting_reply"}).json()
    assert waiting["total"] == 2 and all(t["awaiting_reply"] for t in waiting["items"])
    ads = c.get("/instagram-dm/inbox/threads", params={"filter": "ads"}).json()
    assert ads["total"] == 1 and ads["items"][0]["ad_id"] == "ad_123"
    assert c.get("/instagram-dm/inbox/threads", params={"filter": "nope"}).status_code == 422
    page = c.get("/instagram-dm/inbox/threads", params={"limit": 1, "offset": 1}).json()
    assert page["total"] == 3 and len(page["items"]) == 1


@pg
def test_thread_detail_reads_oldest_first_with_decrypted_text(db):
    org = _org(db)
    _seed(db, org)
    c = _client(db, org.id)
    b = next(t for t in c.get("/instagram-dm/inbox/threads").json()["items"] if t["last_direction"] == "outbound")
    r = c.get(f"/instagram-dm/inbox/threads/{b['id']}")
    assert r.status_code == 200
    msgs = r.json()["messages"]
    assert [m["text"] for m in msgs] == ["how much is coaching?", "happy to explain"]
    assert [m["direction"] for m in msgs] == ["inbound", "outbound"]


@pg
def test_another_org_cannot_list_or_open_the_threads(db):
    org = _org(db)
    other = _org(db, ig_account="17841400000000999")
    _seed(db, org)
    thread_id = _client(db, org.id).get("/instagram-dm/inbox/threads").json()["items"][0]["id"]
    c = _client(db, other.id)
    assert c.get("/instagram-dm/inbox/threads").json()["total"] == 0
    assert c.get(f"/instagram-dm/inbox/threads/{thread_id}").status_code == 404
    assert c.get("/instagram-dm/inbox/stats").json()["threads"] == 0


@pg
def test_stats_count_what_is_waiting_and_how_fast_replies_go(db):
    org = _org(db)
    _seed(db, org)
    s = _client(db, org.id).get("/instagram-dm/inbox/stats", params={"days": 30}).json()
    assert s["threads"] == 3
    assert s["inbound_messages"] == 3
    assert s["awaiting_reply"] == 2
    assert s["missed_windows"] == 1
    assert s["window_closing_soon"] == 0
    assert s["ad_threads"] == 1 and s["ad_threads_awaiting_reply"] == 1
    assert s["median_first_reply_minutes"] == pytest.approx(15.0, abs=0.1)


@pg
def test_empty_inbox_has_zero_stats_and_no_median(db):
    org = _org(db)
    c = _client(db, org.id)
    assert c.get("/instagram-dm/inbox/threads").json() == {"items": [], "total": 0, "limit": 50, "offset": 0}
    s = c.get("/instagram-dm/inbox/stats").json()
    assert s["threads"] == 0 and s["median_first_reply_minutes"] is None


@pg
def test_several_tag_filters_show_threads_with_any_of_them(db):
    from app.models.instagram_conversation import InstagramConversation

    org = _org(db)
    _seed(db, org)
    convs = {c.ig_thread_id: c for c in db.query(InstagramConversation).filter(InstagramConversation.org_id == org.id)}
    convs[LEAD_A].tags = ["Hot", "Pitched"]
    convs[LEAD_B].tags = ["Cold"]
    db.commit()
    c = _client(db, org.id)

    ids = {lead: str(conv.id) for lead, conv in convs.items()}

    def names(params):
        return sorted(t["id"] for t in c.get("/instagram-dm/inbox/threads", params=params).json()["items"])

    assert names({"tag": "Hot"}) == [ids[LEAD_A]]
    assert names([("tag", "Pitched"), ("tag", "Cold")]) == sorted([ids[LEAD_A], ids[LEAD_B]])
    assert names([("tag", "Nope")]) == []
    assert c.get("/instagram-dm/inbox/threads", params=[("tag", "x")] * 21).status_code == 422
    assert c.get("/instagram-dm/inbox/threads", params={"tag": "x" * 40}).status_code == 422
    # Another org's tags never match.
    other = _org(db, "17841400000000999")
    assert _client(db, other.id).get("/instagram-dm/inbox/threads", params={"tag": "Hot"}).json()["total"] == 0

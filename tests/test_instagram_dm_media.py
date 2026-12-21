"""DM attachments: stored encrypted on ingest, streamed through the backend, refreshed when Meta's link expires."""
import time

import pytest

from app.api import instagram_inbox as I
from app.services import instagram_dm_media as M
from app.services.instagram_dm_ingest import ingest_messaging_event as ingest
from tests.test_instagram_dm_ingest import IG, _encryption_key, _events, _msg, _org, db, pg  # noqa: F401
from tests.test_instagram_dm_send_tags import _client

LEAD = "990000000000301"
CDN = "https://lookaside.fbsbx.com/ig_messaging_cdn/?asset_id=1&signature=abc"


@pytest.fixture(autouse=True)
def _background_uses_the_test_session(request, monkeypatch):
    # The repair runs after the response in its own session; in tests, the test transaction's.
    if "db" in request.fixturenames:
        db = request.getfixturevalue("db")
        monkeypatch.setattr(I, "_background_session", lambda: db)


def _media_msg(mid, attachments, **extra):
    m = _msg(mid, None, sender=LEAD, ts=int((time.time() - 60) * 1000), **extra)
    m["message"].pop("text")
    m["message"]["attachments"] = attachments
    return m


def _open(db, org):
    c = _client(db, org.id)
    t = c.get("/inbox/threads").json()["items"][0]
    return c, t, c.get(f"/inbox/threads/{t['id']}").json()["messages"]


@pg
def test_voice_note_is_stored_encrypted_and_listed_without_its_link(monkeypatch, db):
    org = _org(db)
    ingest(db, org.id, IG, _media_msg("v1", [{"type": "audio", "payload": {"url": CDN}}]))
    db.commit()
    ev = _events(db, org)[0]
    assert ev.message_type == "audio"
    assert "lookaside" not in ev.attachments_encrypted  # encrypted at rest
    c, t, msgs = _open(db, org)
    assert t["last_message_type"] == "audio"
    assert msgs[0]["attachments"] == [{"index": 0, "type": "audio", "title": None, "link": None, "has_media": True}]
    assert "lookaside" not in str(msgs)

    monkeypatch.setattr(I, "check_sliding_window", lambda *a, **k: None)
    monkeypatch.setattr(M, "download", lambda url: (b"OggS", "audio/mp4"))
    r = c.get(f"/inbox/threads/{t['id']}/messages/{msgs[0]['id']}/media/0")
    assert r.status_code == 200 and r.content == b"OggS"
    assert r.headers["content-type"] == "audio/mp4" and r.headers["cache-control"] == "private, max-age=300"
    assert c.get(f"/inbox/threads/{t['id']}/messages/{msgs[0]['id']}/media/1").status_code == 404


@pg
def test_mixed_attachments_story_reply_and_share(db):
    org = _org(db)
    ingest(db, org.id, IG, _media_msg("p1", [
        {"type": "image", "payload": {"url": CDN}},
        {"type": "share", "payload": {"url": CDN, "title": "Our new program"}},
        {"type": "weird_new_type", "payload": {"url": "http://not-https.example/x"}},
    ]))
    db.commit()
    _, _, msgs = _open(db, org)
    assert [(a["type"], a["title"]) for a in msgs[0]["attachments"]] == [
        ("image", None), ("share", "Our new program"), ("file", None)]
    assert msgs[0]["message_type"] == "image"


@pg
def test_expired_link_is_refreshed_from_the_graph_api(monkeypatch, db):
    org = _org(db)
    ingest(db, org.id, IG, _media_msg("i1", [{"type": "image", "payload": {"url": CDN}}]))
    db.commit()
    c, t, msgs = _open(db, org)
    fresh = "https://scontent-lax3-1.cdninstagram.com/v/fresh.jpg"
    calls = []

    def download(url):
        calls.append(url)
        if url == CDN:
            raise M.MediaExpired()
        return b"\xff\xd8", "image/jpeg"

    monkeypatch.setattr(I, "check_sliding_window", lambda *a, **k: None)
    monkeypatch.setattr(M, "download", download)
    monkeypatch.setattr(M, "fresh_urls", lambda lt, tok, mid: [fresh] if mid == "i1" else [])
    r = c.get(f"/inbox/threads/{t['id']}/messages/{msgs[0]['id']}/media/0")
    assert r.status_code == 200 and calls == [CDN, fresh]
    db.expire_all()
    assert M.read_attachments(_events(db, org)[0])[0]["url"] == fresh

    monkeypatch.setattr(M, "fresh_urls", lambda *a: [])

    def expired(url):
        raise M.MediaExpired()

    monkeypatch.setattr(M, "download", expired)
    assert c.get(f"/inbox/threads/{t['id']}/messages/{msgs[0]['id']}/media/0").status_code == 410


def _legacy(db, org, mid):
    from app.models.instagram_dm_event import InstagramDmEvent

    ingest(db, org.id, IG, _media_msg(mid, [{"type": "image", "payload": {"url": CDN}}]))
    db.query(InstagramDmEvent).filter(InstagramDmEvent.org_id == org.id).update(
        {"attachments_encrypted": None, "message_type": "media"})
    db.commit()


@pg
def test_media_saved_before_links_were_kept_is_filled_in_when_the_thread_opens(monkeypatch, db):
    from app.services import instagram_dm_profiles as P

    org = _org(db)
    _legacy(db, org, "old1")
    monkeypatch.setattr(P, "_allowed", lambda org_id: True)
    monkeypatch.setattr(M, "graph_items", lambda lt, tok, mid: [{"type": "image", "url": CDN}])
    _open(db, org)  # filled in after the response
    c, t, msgs = _open(db, org)
    assert msgs[0]["attachments"] == [{"index": 0, "type": "image", "title": None, "link": None, "has_media": True}]
    assert msgs[0]["message_type"] == "image"
    monkeypatch.setattr(I, "check_sliding_window", lambda *a, **k: None)
    monkeypatch.setattr(M, "download", lambda url: (b"img", "image/png"))
    assert c.get(f"/inbox/threads/{t['id']}/messages/{msgs[0]['id']}/media/0").status_code == 200


@pg
def test_unreadable_legacy_media_is_not_asked_for_again(monkeypatch, db):
    from app.services import instagram_dm_profiles as P

    org = _org(db)
    _legacy(db, org, "old2")
    calls = []
    monkeypatch.setattr(P, "_allowed", lambda org_id: True)
    monkeypatch.setattr(M, "graph_items", lambda *a: calls.append(1) or None)
    _open(db, org)
    _, t, msgs = _open(db, org)
    assert msgs[0]["message_type"] == "unavailable" and msgs[0]["attachments"] == []
    _open(db, org)
    assert calls == [1]


@pg
def test_link_cards_show_title_and_link_but_never_fetch_it(db):
    org = _org(db)
    ingest(db, org.id, IG, _media_msg("t1", [{"type": "template", "payload": {"generic": {"elements": [
        {"title": "Book a call", "buttons": [{"type": "web_url", "url": "https://cal.com/coach", "title": "Book"}]}
    ]}}}]))
    db.commit()
    _, _, msgs = _open(db, org)
    assert msgs[0]["message_type"] == "template"
    assert msgs[0]["attachments"] == [{"index": 0, "type": "template", "title": "Book a call", "link": "https://cal.com/coach", "has_media": False}]


def test_graph_generic_template_and_media_kinds(monkeypatch):
    data = {"attachments": {"data": [
        {"generic_template": {"title": "Offer", "cta": [{"title": "Go", "url": "https://example.com/o", "type": "web_url"}]}},
        {"image_data": {"url": "https://scontent.cdninstagram.com/a.jpg"}},
        {"audio_data": {"url": "https://cdn.fbsbx.com/v.mp4"}},
    ]}}
    monkeypatch.setattr(M.ig_login, "_get", lambda path, params: data)
    assert M.graph_items("instagram_login", "tok", "mid") == [
        {"type": "template", "title": "Offer", "link": "https://example.com/o"},
        {"type": "image", "url": "https://scontent.cdninstagram.com/a.jpg"},
        {"type": "audio", "url": "https://cdn.fbsbx.com/v.mp4"},
    ]


@pg
def test_other_orgs_blocked_and_svg_is_a_download(monkeypatch, db):
    org = _org(db)
    other = _org(db, "17841400000000777")
    ingest(db, org.id, IG, _media_msg("f1", [{"type": "file", "payload": {"url": CDN}}]))
    db.commit()
    c, t, msgs = _open(db, org)
    monkeypatch.setattr(I, "check_sliding_window", lambda *a, **k: None)
    monkeypatch.setattr(M, "download", lambda url: (b"<svg onload=alert(1)>", "image/svg+xml"))
    url = f"/inbox/threads/{t['id']}/messages/{msgs[0]['id']}/media/0"
    r = c.get(url)
    assert r.headers["content-type"] == "application/octet-stream"
    assert r.headers["content-disposition"].startswith("attachment")
    assert _client(db, other.id).get(url).status_code == 404


@pytest.mark.parametrize("url,ok", [
    (CDN, True),
    ("https://scontent.cdninstagram.com/a.jpg", True),
    ("https://video.xx.fbcdn.net/v.mp4", True),
    ("http://lookaside.fbsbx.com/x", False),
    ("https://evil.com/lookaside.fbsbx.com", False),
    ("https://lookaside.fbsbx.com.evil.com/x", False),
    ("https://user:pw@lookaside.fbsbx.com/x", False),
    ("https://lookaside.fbsbx.com:8443/x", False),
    ("https://169.254.169.254/latest", False),
    ("https://fbcdn.net.attacker.io/x", False),
])
def test_only_meta_cdn_hosts_are_fetched(url, ok):
    assert M.allowed_url(url) is ok


class _Resp:
    def __init__(self, status, headers):
        self.status_code = status
        self.headers = headers

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def iter_bytes(self):
        yield b""


def test_redirect_off_meta_is_refused(monkeypatch):
    monkeypatch.setattr(M.httpx, "stream", lambda *a, **k: _Resp(302, {"location": "https://attacker.example/steal"}))
    with pytest.raises(M.MediaError) as e:
        M.download(CDN)
    assert e.value.status_code == 422


def test_oversized_file_is_refused(monkeypatch):
    headers = {"content-length": str(M.MAX_BYTES + 1), "content-type": "video/mp4"}
    monkeypatch.setattr(M.httpx, "stream", lambda *a, **k: _Resp(200, headers))
    with pytest.raises(M.MediaError) as e:
        M.download(CDN)
    assert e.value.status_code == 413



def test_a_trickling_attachment_is_cut_off(monkeypatch):
    class Trickle(_Resp):
        def iter_bytes(self):
            while True:
                yield b"x"

    clock = iter(range(0, 10**6, 5))
    monkeypatch.setattr(M.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(M.httpx, "stream", lambda *a, **k: Trickle(200, {"content-type": "image/jpeg"}))
    with pytest.raises(M.MediaError) as e:
        M.download(CDN)
    assert e.value.status_code == 504

def _voice(db, org, mid="vn1"):
    ingest(db, org.id, IG, _media_msg(mid, [{"type": "audio", "payload": {"url": CDN}}]))
    db.commit()
    return _open(db, org)


@pg
def test_voice_note_is_transcribed_once_logged_and_searchable(monkeypatch, db):
    from app.services import instagram_transcript_service as T

    org = _org(db)
    c, t, msgs = _voice(db, org)
    assert msgs[0]["transcript"] is None
    calls = []
    monkeypatch.setattr(I, "check_sliding_window", lambda *a, **k: None)
    monkeypatch.setattr(M, "download", lambda url: (b"\x00\x00\x00 ftypM4A", "audio/mp4"))

    def whisper(body, filename, org_id, *, feature):
        calls.append((filename, org_id, feature))
        return "can we hop on a call thursday"

    monkeypatch.setattr(T, "_whisper_transcribe", whisper)
    url = f"/inbox/threads/{t['id']}/messages/{msgs[0]['id']}/transcript"
    assert c.post(url).json() == {"transcript": "can we hop on a call thursday"}
    assert c.post(url).json() == {"transcript": "can we hop on a call thursday"}
    assert calls == [("voice-note.m4a", org.id, "instagram_dm_voice_transcript")]
    ev = _events(db, org)[0]
    assert "thursday" not in ev.transcript_encrypted  # encrypted at rest
    assert c.get(f"/inbox/threads/{t['id']}").json()["messages"][0]["transcript"] == "can we hop on a call thursday"
    assert [x["id"] for x in c.get("/inbox/threads", params={"q": "Thursday"}).json()["items"]] == [t["id"]]


@pg
def test_no_transcription_after_instagram_is_disconnected(monkeypatch, db):
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.services import instagram_transcript_service as T

    org = _org(db)
    c, t, msgs = _voice(db, org, "vn9")
    monkeypatch.setattr(I, "check_sliding_window", lambda *a, **k: None)
    monkeypatch.setattr(M, "download", lambda url: (b"\x00\x00\x00 ftypM4A", "audio/mp4"))
    calls = []
    monkeypatch.setattr(T, "_whisper_transcribe", lambda *a, **k: calls.append(1) or "hi")
    db.query(OAuthToken).filter(OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).delete()
    db.commit()
    url = f"/inbox/threads/{t['id']}/messages/{msgs[0]['id']}/transcript"
    assert c.post(url).status_code == 409
    assert calls == []  # the CDN link still works, but no audio goes to Whisper


@pg
def test_transcribe_refuses_non_voice_and_other_orgs(monkeypatch, db):
    org = _org(db)
    other = _org(db, "17841400000000666")
    ingest(db, org.id, IG, _media_msg("im1", [{"type": "image", "payload": {"url": CDN}}]))
    db.commit()
    c, t, msgs = _open(db, org)
    monkeypatch.setattr(I, "check_sliding_window", lambda *a, **k: None)
    url = f"/inbox/threads/{t['id']}/messages/{msgs[0]['id']}/transcript"
    assert c.post(url).status_code == 422
    assert _client(db, other.id).post(url).status_code == 404


@pg
def test_whisper_not_configured_is_a_clear_503(monkeypatch, db):
    from app.core.config import settings

    org = _org(db)
    c, t, msgs = _voice(db, org, "vn2")
    monkeypatch.setattr(I, "check_sliding_window", lambda *a, **k: None)
    monkeypatch.setattr(M, "download", lambda url: (b"x", "audio/mp4"))
    monkeypatch.setattr(settings, "OPENAI_API_KEY", None)
    r = c.post(f"/inbox/threads/{t['id']}/messages/{msgs[0]['id']}/transcript")
    assert r.status_code == 503
    assert _events(db, org)[0].transcript_encrypted is None


@pg
def test_deleted_voice_note_loses_link_and_transcript(db):
    from app.core.encryption import encrypt_token

    org = _org(db)
    _voice(db, org, "vn3")
    ev = _events(db, org)[0]
    ev.transcript_encrypted = encrypt_token("secret plans")
    db.commit()
    gone = _msg("vn3", None, sender=LEAD, ts=int(time.time() * 1000), is_deleted=True)
    gone["message"].pop("text")
    ingest(db, org.id, IG, gone)
    db.commit()
    db.expire_all()
    ev = _events(db, org)[0]
    assert ev.message_type == "deleted"
    assert ev.attachments_encrypted is None and ev.transcript_encrypted is None


@pg
def test_shared_reel_is_a_link_to_instagram_not_a_file(monkeypatch, db):
    org = _org(db)
    ingest(db, org.id, IG, _media_msg("r1", [{"type": "ig_reel", "payload": {
        "url": "https://www.instagram.com/reel/AbC123/", "title": "Morning routine", "reel_video_id": "1789"}}]))
    db.commit()
    c, t, msgs = _open(db, org)
    assert msgs[0]["attachments"] == [{"index": 0, "type": "ig_reel", "title": "Morning routine",
                                       "link": "https://www.instagram.com/reel/AbC123/", "has_media": False}]
    monkeypatch.setattr(I, "check_sliding_window", lambda *a, **k: None)
    assert c.get(f"/inbox/threads/{t['id']}/messages/{msgs[0]['id']}/media/0").status_code == 422


def test_only_instagram_pages_become_links():
    assert M._normalize({"type": "share", "url": "https://evil.com/x"}) == {"type": "share"}
    assert M._normalize({"type": "share", "url": "https://instagram.com.evil.com/x"}) == {"type": "share"}
    assert M._normalize({"type": "share", "url": CDN}) == {"type": "share", "url": CDN}


def _blank(db, org, mid):
    """A message the history import stored empty (shares, stories and link cards were not asked for)."""
    from app.models.instagram_dm_event import InstagramDmEvent

    ingest(db, org.id, IG, _media_msg(mid, [{"type": "image", "payload": {"url": CDN}}]))
    db.query(InstagramDmEvent).filter(InstagramDmEvent.org_id == org.id).update(
        {"attachments_encrypted": None, "message_type": "unknown"})
    db.commit()


@pg
def test_a_blank_history_message_becomes_the_shared_reel_it_was(monkeypatch, db):
    from app.services import instagram_dm_profiles as P

    org = _org(db)
    _blank(db, org, "h1")
    monkeypatch.setattr(P, "_allowed", lambda org_id: True)
    monkeypatch.setattr(M.meta, "_get", lambda path, params: {
        "shares": {"data": [{"link": "https://www.instagram.com/reel/abc/"}]}})
    _, _, msgs = _open(db, org)
    assert msgs[0]["message_type"] == "unknown"  # the open itself never waits on Meta
    _, _, msgs = _open(db, org)
    assert msgs[0]["message_type"] == "share"
    assert msgs[0]["attachments"] == [
        {"index": 0, "type": "share", "title": None, "link": "https://www.instagram.com/reel/abc/", "has_media": False}]


@pg
def test_a_blank_history_message_meta_will_not_share_is_marked_and_not_asked_again(monkeypatch, db):
    from app.services import instagram_dm_profiles as P

    org = _org(db)
    _blank(db, org, "h2")
    calls = []
    monkeypatch.setattr(P, "_allowed", lambda org_id: True)
    monkeypatch.setattr(M.meta, "_get", lambda path, params: calls.append(1) or {"is_unsupported": True})
    _open(db, org)
    c, t, msgs = _open(db, org)
    assert msgs[0]["message_type"] == "unsupported" and msgs[0]["attachments"] == []
    _open(db, org)
    assert calls == [1]


@pg
def test_messages_with_text_are_never_looked_up(monkeypatch, db):
    from app.models.instagram_dm_event import InstagramDmEvent

    org = _org(db)
    ingest(db, org.id, IG, _msg("t9", "hello", sender=LEAD, ts=int((time.time() - 60) * 1000)))
    db.query(InstagramDmEvent).filter(InstagramDmEvent.org_id == org.id).update({"message_type": "unknown"})
    db.commit()
    assert not M.needs_backfill(_events(db, org)[0])


def test_graph_shares_stories_and_unsupported(monkeypatch):
    story = "https://lookaside.fbsbx.com/ig_messaging_cdn/?asset_id=9"
    monkeypatch.setattr(M.ig_login, "_get", lambda path, params: {
        "shares": {"data": [{"link": "https://www.instagram.com/p/xyz/"}, {"link": "https://evil.example/p"}]},
        "story": {"reply_to": {"link": story, "id": "1"}},
    })
    assert M.graph_items("instagram_login", "tok", "mid") == [
        {"type": "share", "link": "https://www.instagram.com/p/xyz/"},
        {"type": "story", "url": story},
    ]
    monkeypatch.setattr(M.ig_login, "_get", lambda path, params: {"story": {"mention": {"link": "not a url"}}})
    assert M.graph_items("instagram_login", "tok", "mid") == [{"type": "story_mention"}]
    monkeypatch.setattr(M.ig_login, "_get", lambda path, params: {"is_unsupported": True})
    assert M.graph_items("instagram_login", "tok", "mid") == [{"type": "unsupported"}]


@pg
def test_threads_open_with_the_newest_page_and_load_older_on_request(db):
    org = _org(db)
    base = int((time.time() - 3600) * 1000)
    for i in range(7):
        ingest(db, org.id, IG, _msg(f"pg{i}", f"m{i}", sender=LEAD, ts=base + i * 1000))
    db.commit()
    c = _client(db, org.id)
    t = c.get("/inbox/threads").json()["items"][0]
    first = c.get(f"/inbox/threads/{t['id']}?limit=3").json()
    assert [m["text"] for m in first["messages"]] == ["m4", "m5", "m6"] and first["has_more"]
    assert first["thread"]["message_count"] == 7
    older = c.get(f"/inbox/threads/{t['id']}?limit=3&before={first['messages'][0]['id']}").json()
    assert [m["text"] for m in older["messages"]] == ["m1", "m2", "m3"] and older["has_more"]
    assert older["thread"]["last_message_preview"] == first["thread"]["last_message_preview"]
    last = c.get(f"/inbox/threads/{t['id']}?limit=3&before={older['messages'][0]['id']}").json()
    assert [m["text"] for m in last["messages"]] == ["m0"] and not last["has_more"]

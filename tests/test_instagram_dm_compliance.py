"""Meta platform rules for the Instagram DM webhook and Graph clients.

Each test names the rule it checks (Meta webhook and rate-limit docs, read 2026-12-11):
answer fast and durably, tolerate repeats and reordering, read `standby` under the
Handover Protocol, honour deletes and edits, keep DM text encrypted, verify signatures
over the raw (escaped-unicode) body, back off on throttling, keep tokens out of URLs.
"""
import hashlib
import hmac
import json
import time

import httpx
import pytest
from datetime import datetime, timedelta

from app.api import instagram_dm_webhooks as W
from app.core.config import settings
from app.services import instagram_login_client as igl
from app.services import meta_graph_client as meta
from tests.test_instagram_dm_ingest import (  # noqa: F401  (fixtures)
    IG,
    LEAD,
    SECRET,
    _client,
    _encryption_key,
    _events,
    _msg,
    _org,
    _post,
    _sign,
    db,
    pg,
)


def _inbox_rows(db, org):
    from app.models.inbound_webhook_event import InboundWebhookEvent

    return db.query(InboundWebhookEvent).filter(InboundWebhookEvent.org_id == org.id).all()


# ----- delivery: durable, idempotent, order-independent ---------------------------------------


@pg
def test_redelivered_entry_is_one_inbox_row_and_no_duplicate_messages(monkeypatch, db):
    org = _org(db)
    body = {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m1"), _msg("m2", ts=1765400060000)]}]}
    assert _post(monkeypatch, db, body).json()["queued"] == 1
    assert _post(monkeypatch, db, body).json()["queued"] == 0
    assert [e.raw_ig_message_id for e in _events(db, org)] == ["m1", "m2"]
    (row,) = _inbox_rows(db, org)
    assert row.status == "done" and row.payload == {"purged": True}


@pg
def test_inbox_row_never_holds_plaintext_message_text(monkeypatch, db):
    org = _org(db)
    monkeypatch.setattr(W, "_process_rows", lambda ids: None)  # look before it is ingested
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m1", "my phone is 555 0100")]}]})
    (row,) = _inbox_rows(db, org)
    assert "555" not in json.dumps(row.payload) and set(row.payload) == {"ig_business_id", "enc"}


@pg
def test_worker_flush_ingests_a_row_left_pending(monkeypatch, db):
    from app.services.inbound_webhook_inbox import flush_due_inbound_webhooks

    org = _org(db)
    monkeypatch.setattr(W, "_process_rows", lambda ids: None)  # e.g. the process died after the 200
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m1")]}]})
    assert _events(db, org) == []
    assert flush_due_inbound_webhooks(db) >= 1
    assert [e.raw_ig_message_id for e in _events(db, org)] == ["m1"]
    (row,) = _inbox_rows(db, org)
    assert row.status == "done" and row.payload == {"purged": True}


@pg
def test_out_of_order_delivery_keeps_the_latest_times(monkeypatch, db):
    from app.models.instagram_conversation import InstagramConversation

    org = _org(db)
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m2", "second", ts=1765400600000)]}]})
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m1", "first", ts=1765400000000)]}]})
    (c,) = db.query(InstagramConversation).filter(InstagramConversation.org_id == org.id).all()
    assert int(c.last_message_at.timestamp() * 1000) == 1765400600000
    assert int(c.first_message_at.timestamp() * 1000) == 1765400000000


@pg
def test_business_echo_arriving_before_the_lead_message_files_under_the_lead(monkeypatch, db):
    org = _org(db)
    echo = _msg("m2", "hey!", sender=IG, recipient=LEAD, ts=1765400060000, is_echo=True)
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [echo, _msg("m1")]}]})
    evs = _events(db, org)
    assert [e.direction for e in evs] == ["inbound", "outbound"]
    assert len({e.conversation_id for e in evs}) == 1


@pg
def test_large_batch_is_recorded_quickly_as_one_row(monkeypatch, db):
    """Meta's 5-second deadline: recording a 1,000-message delivery must be far below it."""
    org = _org(db)
    items = [_msg(f"bulk{i}", ts=1765400000000 + i) for i in range(1000)]
    monkeypatch.setattr(W, "SessionLocal", lambda: db)
    t0 = time.monotonic()
    row_ids, unresolved = W._record_entries([{"id": IG, "messaging": items}])
    assert time.monotonic() - t0 < 2.0
    assert len(row_ids) == 1 and unresolved == 0
    assert len(_inbox_rows(db, org)) == 1


@pg
def test_recording_failure_returns_500_so_meta_retries(monkeypatch, db):
    _org(db)
    from app.services import inbound_webhook_inbox as inbox

    def boom(*a, **k):
        raise RuntimeError("db down")

    monkeypatch.setattr(inbox, "record_inbound_event", boom)
    r = _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m1")]}]})
    assert r.status_code == 500


def test_oversized_body_is_refused_before_reading_or_db(monkeypatch):
    monkeypatch.setattr(settings, "META_APP_SECRET", SECRET)
    monkeypatch.setattr(W, "SessionLocal", lambda: pytest.fail("no DB for an oversized body"))
    r = _client().post(
        "/webhooks/instagram-dm",
        content=b"{}",
        headers={"content-length": str(W._MAX_WEBHOOK_BODY_BYTES + 1), "x-hub-signature-256": "sha256=0"},
    )
    assert r.status_code == 413


# ----- Handover Protocol, deletes and edits ----------------------------------------------------


@pg
def test_standby_events_are_ingested_when_another_app_is_primary(monkeypatch, db):
    org = _org(db)
    r = _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "standby": [_msg("s1", "price?")]}]})
    assert r.json()["queued"] == 1
    assert [e.raw_ig_message_id for e in _events(db, org)] == ["s1"]


@pg
def test_a_deleted_message_loses_its_stored_text(monkeypatch, db):
    org = _org(db)
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m1", "oops my email")]}]})
    deleted = {"sender": {"id": LEAD}, "recipient": {"id": IG}, "timestamp": 1765400100000,
               "message": {"mid": "m1", "is_deleted": True}}
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [deleted]}]})
    (e,) = _events(db, org)
    assert e.text_encrypted is None and e.message_type == "deleted"


@pg
def test_a_delete_that_arrives_before_its_message_still_wins(monkeypatch, db):
    from app.api import instagram_inbox as I
    from tests.test_instagram_inbox import _client as inbox_client

    org = _org(db)
    deleted = {"sender": {"id": LEAD}, "recipient": {"id": IG}, "timestamp": 1765400100000,
               "message": {"mid": "m1", "is_deleted": True}}
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [deleted]}]})
    # Until a real message lands, the inbox does not show a ghost thread.
    assert inbox_client(db, org.id).get("/instagram-dm/inbox/threads").json()["total"] == 0
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m1", "my address is 1 Main St")]}]})
    (e,) = _events(db, org)
    assert e.text_encrypted is None and e.message_type == "deleted"
    assert I  # module imported for the inbox client


@pg
def test_an_edited_message_keeps_only_the_latest_text(monkeypatch, db):
    from app.core.encryption import decrypt_token

    org = _org(db)
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m1", "tmrw 3pm")]}]})
    edit = {"sender": {"id": LEAD}, "recipient": {"id": IG}, "timestamp": 1765400100000,
            "message_edit": {"mid": "m1", "text": "tmrw 4pm", "num_edit": 1}}
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [edit]}]})
    (e,) = _events(db, org)
    assert decrypt_token(e.text_encrypted) == "tmrw 4pm"


# ----- signature over the raw, escaped-unicode body -------------------------------------------


@pg
def test_signature_is_checked_on_the_escaped_unicode_body_meta_sends(monkeypatch, db):
    from app.core.encryption import decrypt_token

    org = _org(db)
    body = json.dumps({"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("u1", "café äöå 👋")]}]})
    assert "\\u00e9" in body  # what Meta sends: escaped, lowercase hex
    raw = body.encode()
    monkeypatch.setattr(settings, "META_APP_SECRET", SECRET)
    monkeypatch.setattr(W, "SessionLocal", lambda: db)
    r = _client().post("/webhooks/instagram-dm", content=raw, headers={"x-hub-signature-256": _sign(raw)})
    assert r.status_code == 200
    (e,) = _events(db, org)
    assert decrypt_token(e.text_encrypted) == "café äöå 👋"
    # A signature over the decoded bytes must not pass.
    unescaped = json.dumps(json.loads(body), ensure_ascii=False).encode()
    bad = _client().post("/webhooks/instagram-dm", content=raw, headers={"x-hub-signature-256": _sign(unescaped)})
    assert bad.status_code == 401


# ----- Graph clients: throttling, tokens, scopes ----------------------------------------------


class _Recorder:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, url, **kw):
        self.calls.append((url, kw))
        return self.responses.pop(0)


def _resp(status, body, headers=None):
    content = body if isinstance(body, bytes) else json.dumps(body).encode()
    return httpx.Response(status, content=content, headers=headers or {}, request=httpx.Request("GET", "https://x"))


def test_business_use_case_limit_stops_at_once_with_meta_wait_estimate(monkeypatch):
    usage = json.dumps({"1": [{"call_count": 100, "estimated_time_to_regain_access": 7}]})
    rec = _Recorder([_resp(400, {"error": {"code": 80002, "message": "too many"}}, {"x-business-use-case-usage": usage})])
    monkeypatch.setattr(meta.httpx, "get", rec)
    monkeypatch.setattr(meta.time, "sleep", lambda s: pytest.fail("must not sleep on a BUC limit"))
    with pytest.raises(meta.MetaRateLimitError) as ei:
        meta._get("me", {"access_token": "tok"})
    assert ei.value.retry_after_seconds == 420 and len(rec.calls) == 1


def test_app_throttle_stops_at_once_and_pauses_every_connection(monkeypatch):
    rec = _Recorder([_resp(400, {"error": {"code": 4}})])
    monkeypatch.setattr(meta.httpx, "get", rec)
    monkeypatch.setattr(meta.time, "sleep", lambda s: pytest.fail("must not retry into an app throttle"))
    with pytest.raises(meta.MetaRateLimitError):
        meta._get("me", {"access_token": "tok"})
    assert len(rec.calls) == 1
    # Code 4 is app-wide: another connection is held back too, without calling Meta.
    with pytest.raises(meta.MetaRateLimitError):
        meta._get("me", {"access_token": "other-token"})
    assert len(rec.calls) == 1


def test_bare_429_still_retries_once(monkeypatch):
    rec = _Recorder([_resp(429, {}), _resp(200, {"id": "1"})])
    slept = []
    monkeypatch.setattr(meta.httpx, "get", rec)
    monkeypatch.setattr(meta.time, "sleep", slept.append)
    assert meta._get("me", {"access_token": "tok"}) == {"id": "1"}
    assert len(rec.calls) == 2 and slept and max(slept) <= 5


def test_non_json_error_page_is_a_clean_error(monkeypatch):
    monkeypatch.setattr(meta.httpx, "get", _Recorder([_resp(502, b"<html>Bad Gateway</html>")]))
    with pytest.raises(meta.MetaGraphError) as ei:
        meta._get("me", {"access_token": "tok"})
    assert "502" in str(ei.value)


def test_token_goes_in_header_with_appsecret_proof_never_in_the_url(monkeypatch):
    monkeypatch.setattr(settings, "META_APP_SECRET", "s3cret")
    rec = _Recorder([_resp(200, {"id": "1"})])
    monkeypatch.setattr(meta.httpx, "get", rec)
    meta._get("me", {"access_token": "tok123", "fields": "id"})
    url, kw = rec.calls[0]
    assert "tok123" not in url and "tok123" not in json.dumps(kw["params"])
    assert kw["headers"]["Authorization"] == "Bearer tok123"
    assert kw["params"]["appsecret_proof"] == hmac.new(b"s3cret", b"tok123", hashlib.sha256).hexdigest()


def test_instagram_login_client_keeps_tokens_out_of_urls_and_stops_on_buc(monkeypatch):
    calls = []

    def fake(method, url, **kw):
        calls.append((method, url, kw))
        return _resp(400, {"error": {"code": 80002}})

    monkeypatch.setattr(igl.httpx, "request", fake)
    monkeypatch.setattr(igl.time, "sleep", lambda s: pytest.fail("no sleep on BUC"))
    with pytest.raises(igl.InstagramLoginError):
        igl.get_profile("tok999")
    _, url, kw = calls[0]
    assert "tok999" not in url and "tok999" not in json.dumps(kw.get("params") or {})
    assert kw["headers"]["Authorization"] == "Bearer tok999"


def test_oauth_asks_only_for_permissions_the_product_uses(monkeypatch):
    from urllib.parse import parse_qs, urlparse

    monkeypatch.setattr(settings, "META_APP_ID", "1")
    monkeypatch.setattr(settings, "META_APP_SECRET", "s")
    monkeypatch.setattr(settings, "META_IG_LOGIN_CONFIG_ID", None)  # scoped fallback
    url = meta.build_oauth_dialog_url(redirect_uri="https://x/cb", state="st")
    scopes = set(parse_qs(urlparse(url).query)["scope"][0].split(","))
    assert "instagram_manage_messages" in scopes
    for unused in ("ads_management", "catalog_management", "pages_messaging", "instagram_content_publishing",
                   "instagram_shopping_tag_products", "instagram_branded_content_brand"):
        assert unused not in scopes


def test_webhook_subscription_asks_for_messages_referrals_and_standby_only(monkeypatch):
    rec = _Recorder([_resp(200, {"success": True})])
    monkeypatch.setattr(meta.httpx, "post", rec)
    meta.subscribe_page_to_messaging("page1", "ptok")
    _, kw = rec.calls[0]
    assert kw["data"]["subscribed_fields"] == "messages,messaging_referral,standby"


# --- Lead usernames (Instagram User Profile API) -----------------------------------


def _post_signed_with(monkeypatch, db, body_obj, secret):
    import hashlib
    import hmac as _hmac
    import json as _json

    from tests.test_instagram_dm_ingest import SECRET, _client

    monkeypatch.setattr(settings, "META_APP_SECRET", SECRET)
    monkeypatch.setattr(settings, "INSTAGRAM_APP_SECRET", "ig_secret")
    monkeypatch.setattr(W, "SessionLocal", lambda: db)
    body = _json.dumps(body_obj).encode()
    sig = "sha256=" + _hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return _client().post("/webhooks/instagram-dm", content=body, headers={"x-hub-signature-256": sig})


@pg
def test_same_message_through_both_routes_is_stored_once(monkeypatch, db):
    """An account subscribed through Facebook Login and Instagram Login gets each message twice,
    with differently encoded ids. Only the route the org connected through is kept."""
    from app.services import instagram_dm_profiles as P
    from tests.test_instagram_dm_ingest import SECRET

    monkeypatch.setattr(P, "enrich_missing_usernames", lambda *a, **k: 0)
    org = _org(db)
    _connect_ig_login(db, org)
    fb_copy = {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("new_ig_dm_item_m1", "hi")]}]}
    ig_copy = {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("ig_dm_item_m1", "hi")]}]}
    assert _post_signed_with(monkeypatch, db, fb_copy, SECRET).json()["queued"] == 0
    assert _post_signed_with(monkeypatch, db, ig_copy, "ig_secret").json()["queued"] == 1
    assert [e.raw_ig_message_id for e in _events(db, org)] == ["ig_dm_item_m1"]


def test_signature_source_names_the_route(monkeypatch):
    import hashlib
    import hmac as _hmac

    monkeypatch.setattr(settings, "META_APP_SECRET", "m")
    monkeypatch.setattr(settings, "INSTAGRAM_APP_SECRET", "i")
    body = b"{}"
    sig = lambda k: "sha256=" + _hmac.new(k.encode(), body, hashlib.sha256).hexdigest()
    assert meta.webhook_signature_source(body, sig("m")) == "facebook"
    assert meta.webhook_signature_source(body, sig("i")) == "instagram"
    assert meta.webhook_signature_source(body, sig("x")) is None
    monkeypatch.setattr(settings, "INSTAGRAM_APP_SECRET", "m")
    assert meta.webhook_signature_source(body, sig("m")) == "any"


def _connect_ig_login(db, org):
    from app.core.encryption import encrypt_token
    from app.models.oauth_token import OAuthProvider, OAuthToken

    db.query(OAuthToken).filter(OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).delete()
    db.add(OAuthToken(org_id=org.id, provider=OAuthProvider.INSTAGRAM_DM, account_id=IG,
                      access_token=encrypt_token("tok"), scope="username:biz|login_type:instagram_login|subscribed:1"))
    db.flush()


@pg
def test_new_thread_gets_the_lead_username_once(monkeypatch, db):
    from app.services import instagram_dm_profiles as P

    org = _org(db)
    _connect_ig_login(db, org)
    monkeypatch.setattr(settings, "INSTAGRAM_APP_SECRET", None)  # one secret: either route accepted
    calls = []
    monkeypatch.setattr(P, "_allowed", lambda org_id: True)
    monkeypatch.setattr(P, "_lookup", lambda lt, igsid, tok: calls.append((lt, igsid)) or "lead_one")
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m1", "hi")]}]})
    (c,) = db.query(P.InstagramConversation).filter_by(org_id=org.id).all()
    assert c.participant_username == "lead_one" and calls == [("instagram_login", LEAD)]
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m2", "again")]}]})
    assert len(calls) == 1  # named threads are not looked up again


@pg
def test_failed_lookup_keeps_the_message_and_waits_a_day(monkeypatch, db):
    from app.services import instagram_dm_profiles as P

    org = _org(db)
    _connect_ig_login(db, org)
    monkeypatch.setattr(settings, "INSTAGRAM_APP_SECRET", None)
    calls = []

    def boom(lt, igsid, tok):
        calls.append(igsid)
        raise RuntimeError("graph down")

    monkeypatch.setattr(P, "_allowed", lambda org_id: True)
    monkeypatch.setattr(P, "_lookup", boom)
    monkeypatch.setattr(P, "_lookup_via_conversations", lambda *a: calls.append("conversations") or None)
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m1", "hi")]}]})
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m2", "hi")]}]})
    assert len(_events(db, org)) == 2 and calls == [LEAD, "conversations"]
    (c,) = db.query(P.InstagramConversation).filter_by(org_id=org.id).all()
    assert c.participant_username is None and c.profile_checked_at is not None


@pg
def test_rate_limit_stops_lookups(monkeypatch, db):
    from app.services import instagram_dm_profiles as P

    org = _org(db)
    _connect_ig_login(db, org)
    monkeypatch.setattr(settings, "INSTAGRAM_APP_SECRET", None)
    monkeypatch.setattr(P, "_allowed", lambda org_id: False)
    monkeypatch.setattr(P, "_lookup", lambda *a: pytest.fail("looked up while rate limited"))
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m1", "hi")]}]})
    (c,) = db.query(P.InstagramConversation).filter_by(org_id=org.id).all()
    assert c.participant_username is None and c.profile_checked_at is None


@pg
def test_thread_only_the_business_wrote_in_is_named_from_conversations(monkeypatch, db):
    """Meta refuses the profile lookup without the lead's consent; the Conversations API still names them."""
    from app.services import instagram_dm_profiles as P

    org = _org(db)
    _connect_ig_login(db, org)
    monkeypatch.setattr(settings, "INSTAGRAM_APP_SECRET", None)

    def refused(lt, igsid, tok):
        raise RuntimeError("User consent is required to access user profile")

    seen = []

    def get(path, params):
        seen.append((path, params["user_id"], params["fields"]))
        return {"data": [{"participants": {"data": [{"id": IG, "username": "biz"}, {"id": LEAD, "username": "lead_two"}]}}]}

    monkeypatch.setattr(P, "_allowed", lambda org_id: True)
    monkeypatch.setattr(P, "_lookup", refused)
    import app.services.instagram_login_client as ig_login

    monkeypatch.setattr(ig_login, "_get", get)
    echo = _msg("o1", "link", sender=IG, recipient=LEAD, is_echo=True)
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [echo]}]})
    (c,) = db.query(P.InstagramConversation).filter_by(org_id=org.id).all()
    assert c.participant_username == "lead_two"
    assert seen == [(f"{ig_login._graph_version()}/{IG}/conversations", LEAD, "participants")]


def test_lookup_uses_the_api_matching_the_connection(monkeypatch):
    from app.services import instagram_dm_profiles as P
    from app.services import instagram_login_client as ig_login
    from app.services import meta_graph_client as meta

    seen = []
    monkeypatch.setattr(ig_login, "_get", lambda path, params: seen.append(("ig", path, params["fields"])) or {"username": "a"})
    monkeypatch.setattr(meta, "_get", lambda path, params: seen.append(("fb", path, params["fields"])) or {"name": "B"})
    assert P._lookup("instagram_login", "s1", "t") == "a"
    assert P._lookup("facebook_login_for_business", "s2", "t") == "B"
    assert seen == [("ig", "s1", "name,username"), ("fb", "s2", "name,username")]


def _ig_token(db, org, *, expires_in_days, login_type="instagram_login", age_days=30):
    from app.core.encryption import encrypt_token
    from app.models.oauth_token import OAuthProvider, OAuthToken

    now = datetime.utcnow()
    db.query(OAuthToken).filter(OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).delete()
    row = OAuthToken(org_id=org.id, provider=OAuthProvider.INSTAGRAM_DM, account_id=IG,
                     access_token=encrypt_token("old"), scope=f"username:biz|login_type:{login_type}|subscribed:1",
                     expires_at=now + timedelta(days=expires_in_days), created_at=now - timedelta(days=age_days))
    db.add(row)
    db.flush()
    return row


@pg
def test_token_due_soon_is_refreshed_for_another_60_days(monkeypatch, db):
    from app.core.encryption import decrypt_token
    from app.services import instagram_dm_token_refresh as R
    import app.services.instagram_login_client as ig_login

    org = _org(db)
    row = _ig_token(db, org, expires_in_days=10)
    seen = []
    monkeypatch.setattr(ig_login, "refresh_long_lived_token",
                        lambda t: seen.append(t) or {"access_token": "new", "expires_in": 60 * 86400})
    assert R.refresh_expiring_tokens(db) == 1
    assert seen == ["old"] and decrypt_token(row.access_token) == "new"
    assert row.expires_at > datetime.utcnow() + timedelta(days=59)


@pg
def test_token_without_expiry_is_refreshed_to_learn_it(monkeypatch, db):
    from app.services import instagram_dm_token_refresh as R
    import app.services.instagram_login_client as ig_login

    org = _org(db)
    row = _ig_token(db, org, expires_in_days=0)
    row.expires_at = None
    db.flush()
    monkeypatch.setattr(ig_login, "refresh_long_lived_token", lambda t: {"access_token": "new", "expires_in": 60 * 86400})
    assert R.refresh_expiring_tokens(db) == 1 and row.expires_at is not None


@pg
def test_tokens_not_due_expired_or_page_login_are_left_alone(monkeypatch, db):
    from app.services import instagram_dm_token_refresh as R
    import app.services.instagram_login_client as ig_login

    monkeypatch.setattr(ig_login, "refresh_long_lived_token", lambda t: pytest.fail("refreshed"))
    for kwargs in ({"expires_in_days": 40}, {"expires_in_days": -1}, {"expires_in_days": 5, "login_type": "facebook_login"}):
        org = _org(db)
        _ig_token(db, org, **kwargs)
        assert R.refresh_expiring_tokens(db) == 0


@pg
def test_failed_refresh_keeps_the_token_and_retries_later(monkeypatch, db):
    from app.core.encryption import decrypt_token
    from app.services import instagram_dm_token_refresh as R
    import app.services.instagram_login_client as ig_login

    org = _org(db)
    _ig_token(db, org, expires_in_days=3)
    calls = []

    def boom(t):
        calls.append(t)
        raise ig_login.InstagramLoginError("Meta down")

    monkeypatch.setattr(ig_login, "refresh_long_lived_token", boom)
    # Raised before the row is touched, then rolled back: the stored token stays as it was.
    assert R.refresh_expiring_tokens(db) == 0 and calls == ["old"]


def _signed_request(payload, secret=SECRET):
    import base64

    enc = lambda b: base64.urlsafe_b64encode(b).decode().rstrip("=")
    body = enc(json.dumps(payload).encode())
    sig = enc(hmac.new(secret.encode(), body.encode(), hashlib.sha256).digest())
    return f"{sig}.{body}"


def test_signed_request_is_checked_against_the_app_secret(monkeypatch):
    monkeypatch.setattr(settings, "META_APP_SECRET", SECRET)
    monkeypatch.setattr(settings, "INSTAGRAM_APP_SECRET", None)
    good = {"algorithm": "HMAC-SHA256", "issued_at": 1765400000, "user_id": IG}
    assert W.parse_signed_request(_signed_request(good))["user_id"] == IG
    assert W.parse_signed_request(_signed_request(good, secret="wrong")) is None
    assert W.parse_signed_request(_signed_request({**good, "algorithm": "none"})) is None
    assert W.parse_signed_request("garbage") is None and W.parse_signed_request("") is None


@pg
def test_deauthorize_removes_only_that_accounts_connection(monkeypatch, db):
    from app.models.oauth_token import OAuthProvider, OAuthToken

    monkeypatch.setattr(settings, "META_APP_SECRET", SECRET)
    monkeypatch.setattr(W, "SessionLocal", lambda: db)
    org, other = _org(db), _org(db, "OTHER")
    c = _client()
    assert c.post("/webhooks/instagram-dm/deauthorize", data={"signed_request": "bad.sig"}).status_code == 400
    r = c.post("/webhooks/instagram-dm/deauthorize",
               data={"signed_request": _signed_request({"algorithm": "HMAC-SHA256", "user_id": IG})})
    assert r.status_code == 200
    q = lambda o: db.query(OAuthToken).filter_by(org_id=o.id, provider=OAuthProvider.INSTAGRAM_DM).count()
    assert q(org) == 0 and q(other) == 1


@pg
def test_data_deletion_removes_messages_threads_and_connection_and_returns_a_status_url(monkeypatch, db):
    from app.models.instagram_conversation import InstagramConversation
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org, other = _org(db), _org(db, "OTHER")
    _post(monkeypatch, db, {"object": "instagram", "entry": [
        {"id": IG, "messaging": [_msg("m1", "hello")]},
        {"id": "OTHER", "messaging": [_msg("o1", "keep me", recipient="OTHER")]},
    ]})
    assert len(_events(db, org)) == 1 and len(_events(db, other)) == 1
    monkeypatch.setattr(settings, "BACKEND_PUBLIC_URL", "https://api.example.test")
    r = _client().post("/webhooks/instagram-dm/data-deletion",
                       data={"signed_request": _signed_request({"algorithm": "HMAC-SHA256", "issued_at": 1765400000, "user_id": IG})})
    assert r.status_code == 200
    body = r.json()
    assert body["url"].startswith("https://api.example.test/webhooks/instagram-dm/data-deletion/status?code=")
    assert body["confirmation_code"] and body["confirmation_code"] in body["url"]
    assert _events(db, org) == [] and db.query(InstagramConversation).filter_by(org_id=org.id).count() == 0
    assert db.query(OAuthToken).filter_by(org_id=org.id, provider=OAuthProvider.INSTAGRAM_DM).count() == 0
    assert len(_events(db, other)) == 1  # another account's data is untouched
    s = _client().get("/webhooks/instagram-dm/data-deletion/status", params={"code": body["confirmation_code"]})
    assert s.status_code == 200 and s.json()["status"] == "completed"
    assert _client().get("/webhooks/instagram-dm/data-deletion/status", params={"code": "nope"}).status_code == 404


@pg
def test_data_deletion_after_deauthorize_still_deletes_the_messages(monkeypatch, db):
    """Meta sends deauthorize first; the deletion request arrives after the connection is gone."""
    from app.models.instagram_conversation import InstagramConversation

    org, other = _org(db), _org(db, "OTHER")
    _post(monkeypatch, db, {"object": "instagram", "entry": [
        {"id": IG, "messaging": [_msg("m1", "hello")]},
        {"id": "OTHER", "messaging": [_msg("o1", "keep me", recipient="OTHER")]},
    ]})
    signed = _signed_request({"algorithm": "HMAC-SHA256", "issued_at": 1765400000, "user_id": IG})
    assert _client().post("/webhooks/instagram-dm/deauthorize", data={"signed_request": signed}).status_code == 200
    assert len(_events(db, org)) == 1  # removing the app alone keeps the history
    r = _client().post("/webhooks/instagram-dm/data-deletion", data={"signed_request": signed})
    assert r.status_code == 200
    assert _events(db, org) == [] and db.query(InstagramConversation).filter_by(org_id=org.id).count() == 0
    assert len(_events(db, other)) == 1


@pg
def test_data_deletion_after_the_coach_disconnected_still_deletes_the_messages(monkeypatch, db):
    from app.api import instagram_dm as api
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org(db)
    _post(monkeypatch, db, {"object": "instagram", "entry": [{"id": IG, "messaging": [_msg("m1", "hello")]}]})
    token = db.query(OAuthToken).filter_by(org_id=org.id, provider=OAuthProvider.INSTAGRAM_DM).one()
    monkeypatch.setattr(api.meta, "unsubscribe_page", lambda *a, **k: None)
    monkeypatch.setattr(api.ig_login, "unsubscribe_from_webhooks", lambda *a, **k: None)
    user = type("U", (), {"id": None, "org_id": org.id, "selected_org_id": org.id})()
    api.disconnect_instagram_dm(db=db, current_user=user)
    assert db.query(OAuthToken).filter_by(id=token.id).count() == 0
    signed = _signed_request({"algorithm": "HMAC-SHA256", "issued_at": 1765400000, "user_id": IG})
    assert _client().post("/webhooks/instagram-dm/data-deletion", data={"signed_request": signed}).status_code == 200
    assert _events(db, org) == []


def test_a_throttled_connection_stops_calling_meta_until_access_returns(monkeypatch):
    from app.services import meta_rate_guard as guard

    usage = json.dumps({"1": [{"call_count": 100, "estimated_time_to_regain_access": 3}]})
    rec = _Recorder([_resp(400, {"error": {"code": 80002}}, {"x-business-use-case-usage": usage}),
                     _resp(200, {"id": "ok"})])
    monkeypatch.setattr(igl.httpx, "request", lambda method, url, **kw: rec(url, **kw))
    with pytest.raises(igl.InstagramLoginError):
        igl._get("me", {"access_token": "tok-a"})
    # Same connection: refused locally, Meta is not called again.
    with pytest.raises(igl.InstagramLoginError, match="rate limit"):
        igl._get("me/media", {"access_token": "tok-a"})
    assert len(rec.calls) == 1
    assert 150 < guard.blocked_for(guard.account_key("tok-a")) <= 180
    # Another org's connection is unaffected.
    assert igl._get("me", {"access_token": "tok-b"}) == {"id": "ok"}


def test_usage_near_the_cap_pauses_the_connection_before_meta_has_to(monkeypatch):
    from app.services import meta_rate_guard as guard

    guard.record_response(guard.account_key("t"), {"x-business-use-case-usage": json.dumps({"1": [{"call_count": 96}]})}, None)
    assert guard.blocked_for(guard.account_key("t")) > 0
    guard.record_response(guard.account_key("u"), {"x-app-usage": json.dumps({"call_count": 50})}, None)
    assert guard.blocked_for(guard.account_key("u")) == 0


def test_repeated_throttles_without_an_estimate_back_off_longer(monkeypatch):
    from app.services import meta_rate_guard as guard

    k = guard.account_key("t")
    assert guard._next_backoff(k) == 300 and guard._next_backoff(k) == 600
    for _ in range(5):
        last = guard._next_backoff(k)
    assert last == guard.MAX_COOLDOWN_SEC


def test_conversations_calls_are_paced_per_account(monkeypatch):
    from app.services import meta_rate_guard as guard

    clock = {"t": 1000.0}
    monkeypatch.setattr(guard.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(guard.time, "sleep", lambda s: clock.__setitem__("t", clock["t"] + s))
    k = guard.account_key("t")
    assert guard.pace_conversations(k)
    start = clock["t"]
    assert guard.pace_conversations(k)
    assert clock["t"] - start >= guard.CONVERSATIONS_MIN_INTERVAL_SEC - 1e-9
    assert guard.pace_conversations(guard.account_key("other"))  # other accounts do not wait


@pg
def test_profile_lookups_stop_when_meta_throttles_and_retry_later(monkeypatch, db):
    from app.services import instagram_dm_profiles as P

    org = _org(db)
    _connect_ig_login(db, org)
    for i in range(3):
        db.add(P.InstagramConversation(org_id=org.id, ig_thread_id=f"c{i}", ig_participant_id=f"lead{i}"))
    db.flush()
    calls = []

    def throttled(lt, igsid, tok):
        calls.append(igsid)
        raise igl.InstagramLoginError("Instagram rate limit reached for this account", status_code=429)

    monkeypatch.setattr(P, "_allowed", lambda org_id: True)
    monkeypatch.setattr(P, "_lookup", throttled)
    monkeypatch.setattr(P, "_lookup_via_conversations", lambda *a: pytest.fail("must not keep calling Meta"))
    assert P.enrich_missing_usernames(db, org.id) == 0
    assert len(calls) == 1
    # No thread was marked as checked, so the next pass tries them again.
    rows = db.query(P.InstagramConversation).filter_by(org_id=org.id).all()
    assert all(r.profile_checked_at is None for r in rows)

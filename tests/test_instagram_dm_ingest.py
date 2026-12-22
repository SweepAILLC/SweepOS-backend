"""Instagram DM ingest and webhook: signature, org routing, idempotency, referral, encryption.

Signature and handshake are unit tests; ingest and the webhook run on Postgres
(TEST_POSTGRES_URL) inside a rolled-back transaction.
"""
import hashlib
import hmac
import json
import os
import uuid

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import instagram_dm_webhooks as W
from app.core.config import settings
from app.services import meta_graph_client as meta

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")
IG = "17841400000000001"  # the connected business account
LEAD = "990000000000001"
SECRET = "test-app-secret"


@pytest.fixture(autouse=True)
def _encryption_key(monkeypatch):
    """A throwaway Fernet key, so message text is really encrypted in these tests."""
    from cryptography.fernet import Fernet

    from app.core import encryption_v2

    key = Fernet.generate_key().decode()
    monkeypatch.setenv("ENCRYPTION_KEY", key)
    monkeypatch.setattr(settings, "ENCRYPTION_KEY", key, raising=False)
    monkeypatch.setattr(encryption_v2, "_key_manager", None)


def _sign(body: bytes, secret: str = SECRET) -> str:
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


# ----- signature ----------------------------------------------------------------------------


def test_signature_accepts_only_a_matching_hmac(monkeypatch):
    monkeypatch.setattr(settings, "META_APP_SECRET", SECRET)
    body = b'{"object":"instagram"}'
    assert meta.verify_webhook_signature(body, _sign(body))
    assert not meta.verify_webhook_signature(body, _sign(body, "other"))
    assert not meta.verify_webhook_signature(body + b" ", _sign(body))
    assert not meta.verify_webhook_signature(body, None)
    assert not meta.verify_webhook_signature(body, "sha1=abc")


def test_without_app_secret_every_delivery_is_rejected_in_any_environment(monkeypatch):
    monkeypatch.setattr(settings, "META_APP_SECRET", None)
    for env in ("production", "development", ""):
        monkeypatch.setattr(settings, "ENVIRONMENT", env)
        assert not meta.verify_webhook_signature(b"{}", None)
        assert not meta.verify_webhook_signature(b"{}", "sha256=" + "0" * 64)


def _client():
    app = FastAPI()
    app.include_router(W.router, prefix="/webhooks")
    return TestClient(app)


def test_handshake_needs_the_verify_token(monkeypatch):
    monkeypatch.setattr(settings, "META_WEBHOOK_VERIFY_TOKEN", "tok")
    c = _client()
    ok = c.get("/webhooks/instagram-dm", params={"hub.mode": "subscribe", "hub.verify_token": "tok", "hub.challenge": "42"})
    assert ok.status_code == 200 and ok.text == "42"
    bad = c.get("/webhooks/instagram-dm", params={"hub.mode": "subscribe", "hub.verify_token": "no", "hub.challenge": "42"})
    assert bad.status_code == 403
    monkeypatch.setattr(settings, "META_WEBHOOK_VERIFY_TOKEN", None)
    unset = c.get("/webhooks/instagram-dm", params={"hub.mode": "subscribe", "hub.verify_token": "", "hub.challenge": "42"})
    assert unset.status_code == 403


def test_bad_signature_is_rejected_before_any_db_work(monkeypatch):
    monkeypatch.setattr(settings, "META_APP_SECRET", SECRET)

    def no_db():
        raise AssertionError("db touched")

    monkeypatch.setattr(W, "SessionLocal", no_db)
    body = json.dumps({"object": "instagram", "entry": []}).encode()
    r = _client().post("/webhooks/instagram-dm", content=body, headers={"x-hub-signature-256": _sign(body, "wrong")})
    assert r.status_code == 401


# ----- Postgres -----------------------------------------------------------------------------


@pytest.fixture()
def db(monkeypatch):
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    monkeypatch.setattr(session, "commit", session.flush)
    monkeypatch.setattr(session, "close", lambda: None)
    try:
        yield session
    finally:
        Session.close(session)
        outer.rollback()
        conn.close()
        engine.dispose()


def _org(db, ig_account=IG):
    from app.core.encryption import encrypt_token
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.models.organization import Organization

    o = Organization(id=uuid.uuid4(), name=f"dm-{uuid.uuid4().hex[:6]}", timezone="UTC")
    db.add(o)
    db.flush()
    if ig_account:
        db.add(OAuthToken(org_id=o.id, provider=OAuthProvider.INSTAGRAM_DM, account_id=ig_account,
                          access_token=encrypt_token("page-token")))
        db.flush()
    return o


def _msg(mid, text="hi", *, sender=LEAD, recipient=IG, ts=1765400000000, **extra):
    message = {"mid": mid, "text": text, **extra}
    return {"sender": {"id": sender}, "recipient": {"id": recipient}, "timestamp": ts, "message": message}


def _convos(db, org):
    from app.models.instagram_conversation import InstagramConversation

    return db.query(InstagramConversation).filter(InstagramConversation.org_id == org.id).all()


def _events(db, org):
    from app.models.instagram_dm_event import InstagramDmEvent

    return db.query(InstagramDmEvent).filter(InstagramDmEvent.org_id == org.id).order_by(InstagramDmEvent.sent_at).all()


@pg
def test_inbound_message_creates_thread_and_encrypted_event(db):
    from app.core.encryption import decrypt_token
    from app.services.instagram_dm_ingest import ingest_messaging_event

    org = _org(db)
    ev = ingest_messaging_event(db, org.id, IG, _msg("m1", "how much is coaching?"))
    assert ev is not None and ev.direction == "inbound" and ev.sent_by == "lead"
    assert ev.text_encrypted and "coaching" not in ev.text_encrypted
    assert decrypt_token(ev.text_encrypted) == "how much is coaching?"
    (c,) = _convos(db, org)
    assert c.ig_thread_id == LEAD and c.source_type == "dm" and c.last_inbound_at == c.first_message_at


@pg
def test_replayed_message_is_a_no_op_and_keeps_the_rest(db):
    from app.services.instagram_dm_ingest import ingest_messaging_event

    org = _org(db)
    assert ingest_messaging_event(db, org.id, IG, _msg("m1")) is not None
    assert ingest_messaging_event(db, org.id, IG, _msg("m1")) is None
    assert ingest_messaging_event(db, org.id, IG, _msg("m2", ts=1765400060000)) is not None
    assert [e.raw_ig_message_id for e in _events(db, org)] == ["m1", "m2"]
    assert len(_convos(db, org)) == 1


@pg
def test_business_reply_is_outbound_and_does_not_open_the_reply_window(db):
    from app.services.instagram_dm_ingest import ingest_messaging_event

    org = _org(db)
    ingest_messaging_event(db, org.id, IG, _msg("m1", ts=1765400000000))
    ev = ingest_messaging_event(db, org.id, IG, _msg("m2", "sure", sender=IG, recipient=LEAD, ts=1765400900000, is_echo=True))
    assert ev.direction == "outbound" and ev.sent_by == "business"
    (c,) = _convos(db, org)
    assert c.last_message_at > c.last_inbound_at


@pg
def test_click_to_dm_ad_is_recorded_and_first_touch_wins(db):
    from app.services.instagram_dm_ingest import ingest_messaging_event

    org = _org(db)
    ad = {"source": "ADS", "type": "OPEN_THREAD", "ad_id": "120200000000001",
          "ads_context_data": {"ad_title": "Free audit", "photo_url": "https://x"}}
    ingest_messaging_event(db, org.id, IG, _msg("m1", referral=ad))
    ingest_messaging_event(db, org.id, IG, _msg("m2", ts=1765400060000, referral={"source": "SHORTLINK", "ref": "bio"}))
    (c,) = _convos(db, org)
    assert c.source_type == "ad" and c.ad_id == "120200000000001"
    assert c.referral == {"source": "ADS", "type": "OPEN_THREAD", "ad_id": "120200000000001", "ad_title": "Free audit"}


@pg
def test_link_referral_before_the_first_message_sets_the_source(db):
    from app.services.instagram_dm_ingest import ingest_messaging_event

    org = _org(db)
    ref_event = {"sender": {"id": LEAD}, "recipient": {"id": IG}, "timestamp": 1765400000000,
                 "referral": {"source": "SHORTLINK", "type": "OPEN_THREAD", "ref": "vsl-page"}}
    assert ingest_messaging_event(db, org.id, IG, ref_event) is None
    ingest_messaging_event(db, org.id, IG, _msg("m1", ts=1765400030000))
    (c,) = _convos(db, org)
    assert c.source_type == "link" and c.referral_ref == "vsl-page"
    assert c.last_inbound_at is not None


@pg
def test_story_reply_deleted_and_non_message_items(db):
    from app.services.instagram_dm_ingest import ingest_messaging_event

    org = _org(db)
    ev = ingest_messaging_event(db, org.id, IG, _msg("m1", "fire", reply_to={"story": {"id": "s1"}}))
    assert ev.message_type == "story_reply"
    assert _convos(db, org)[0].source_type == "story"
    assert ingest_messaging_event(db, org.id, IG, _msg("m2", is_deleted=True)) is None
    read = {"sender": {"id": LEAD}, "recipient": {"id": IG}, "timestamp": 1, "read": {"mid": "m1"}}
    assert ingest_messaging_event(db, org.id, IG, read) is None
    assert ingest_messaging_event(db, org.id, IG, {"sender": {}, "recipient": {"id": IG}}) is None
    # The delete of an unseen message leaves only a text-less tombstone.
    evs = sorted(_events(db, org), key=lambda e: e.raw_ig_message_id)
    assert [(e.raw_ig_message_id, e.message_type) for e in evs] == [("m1", "story_reply"), ("m2", "deleted")]
    assert evs[1].text_encrypted is None


@pg
def test_same_lead_in_two_orgs_stays_separate(db):
    from app.services.instagram_dm_ingest import ingest_messaging_event

    a, b = _org(db, "IG_A"), _org(db, "IG_B")
    ingest_messaging_event(db, a.id, "IG_A", _msg("m1", recipient="IG_A"))
    ingest_messaging_event(db, b.id, "IG_B", _msg("m1", recipient="IG_B"))
    assert len(_convos(db, a)) == 1 and len(_convos(db, b)) == 1
    assert len(_events(db, a)) == 1 and len(_events(db, b)) == 1


def _post(monkeypatch, db, body_obj):
    monkeypatch.setattr(settings, "META_APP_SECRET", SECRET)
    monkeypatch.setattr(W, "SessionLocal", lambda: db)
    body = json.dumps(body_obj).encode()
    return _client().post("/webhooks/instagram-dm", content=body, headers={"x-hub-signature-256": _sign(body)})


@pg
def test_webhook_routes_by_account_and_drops_unknown_or_shared_accounts(monkeypatch, db):
    org = _org(db)
    _org(db, "SHARED")
    _org(db, "SHARED")
    r = _post(monkeypatch, db, {"object": "instagram", "entry": [
        {"id": IG, "messaging": [_msg("m1"), _msg("m1"), _msg("m2", ts=1765400060000)]},
        {"id": "UNKNOWN", "messaging": [_msg("x1", recipient="UNKNOWN")]},
        {"id": "SHARED", "messaging": [_msg("y1", recipient="SHARED")]},
    ]})
    assert r.status_code == 200
    assert r.json() == {"ok": True, "queued": 1, "unresolved_org": 2}
    assert [e.raw_ig_message_id for e in _events(db, org)] == ["m1", "m2"]


@pg
def test_one_bad_item_does_not_lose_the_rest_of_the_delivery(monkeypatch, db):
    from app.services import instagram_dm_ingest as ingest

    org = _org(db)
    real = ingest.ingest_messaging_event

    def flaky(db_, org_id, ig, item):
        if item.get("message", {}).get("mid") == "boom":
            raise RuntimeError("bad item")
        return real(db_, org_id, ig, item)

    monkeypatch.setattr(W, "ingest_messaging_event", flaky)
    # The processor commits the good items before raising; here commit is a flush, so keep
    # the inbox's rollback from undoing the test transaction (in prod it undoes nothing saved).
    monkeypatch.setattr(db, "rollback", lambda: None)
    r = _post(monkeypatch, db, {"object": "instagram", "entry": [
        {"id": IG, "messaging": [_msg("m1"), _msg("boom"), _msg("m2", ts=1765400060000)]}]})
    assert r.status_code == 200 and r.json()["queued"] == 1
    assert [e.raw_ig_message_id for e in _events(db, org)] == ["m1", "m2"]
    # The failed item keeps the inbox row pending, so the worker retries it.
    from app.models.inbound_webhook_event import InboundWebhookEvent

    (row,) = db.query(InboundWebhookEvent).filter(InboundWebhookEvent.org_id == org.id).all()
    assert row.status == "pending" and row.attempts == 1 and row.next_attempt_at is not None


@pg
def test_other_objects_are_ignored(monkeypatch, db):
    r = _post(monkeypatch, db, {"object": "page", "entry": [{"id": IG, "messaging": [_msg("m1")]}]})
    assert r.status_code == 200 and r.json().get("skipped") is True


# ----- connect safety -----------------------------------------------------------------------


def test_raw_org_id_state_is_refused_and_signed_state_round_trips():
    from app.api import instagram_dm as api
    from app.services.meta_ads_client import sign_state

    org_id = uuid.uuid4()
    assert api._org_from_state(str(org_id)) is None
    assert api._org_from_state(sign_state(org_id)) == org_id
    forged = sign_state(org_id).split(".")[0] + "." + "0" * 32
    assert api._org_from_state(forged) is None
    r = api.instagram_dm_callback(db=None, code="c", state=str(org_id), error=None, error_description=None)
    assert r.status_code == 303 and "missing_state_or_code" in r.headers["location"]


@pg
def test_an_account_owned_by_another_org_is_refused(db):
    from app.api import instagram_dm as api

    a = _org(db, "IG_A")
    b = _org(db, None)
    assert api._owned_by_other_org(db, b.id, "IG_A")
    assert not api._owned_by_other_org(db, a.id, "IG_A")
    assert not api._owned_by_other_org(db, b.id, "IG_NEW")


@pg
def test_a_message_meta_will_not_share_is_still_kept_in_the_thread(db):
    from app.services.instagram_dm_ingest import ingest_messaging_event

    org = _org(db)
    m = _msg("u1", None, sender="990000000000401")
    m["message"].pop("text", None)
    m["message"]["is_unsupported"] = True
    ingest_messaging_event(db, org.id, IG, m)
    db.commit()
    assert [e.message_type for e in _events(db, org)] == ["unsupported"]


@pg
def test_a_voice_note_the_history_import_stored_empty_is_filled_in_by_the_webhook(db):
    from app.models.instagram_dm_event import InstagramDmEvent
    from app.services.instagram_dm_ingest import ingest_messaging_event

    org = _org(db)
    blank = _msg("v9", None, sender="990000000000401")
    blank["message"].pop("text", None)
    blank["message"]["is_unsupported"] = True  # how the Graph API returns a voice note
    ingest_messaging_event(db, org.id, IG, blank)
    db.commit()
    live = _msg("v9", None, sender="990000000000401")
    live["message"].pop("text", None)
    live["message"]["attachments"] = [{"type": "audio", "payload": {"url": "https://lookaside.fbsbx.com/ig_messaging_cdn/?asset_id=7"}}]
    assert ingest_messaging_event(db, org.id, IG, live) is None  # still a duplicate: no double count
    db.commit()
    ev = _events(db, org)[0]
    assert ev.message_type == "audio" and ev.attachments_encrypted
    assert db.query(InstagramDmEvent).filter(InstagramDmEvent.org_id == org.id).count() == 1


@pg
def test_a_stored_message_with_content_is_never_overwritten(db):
    from app.services.instagram_dm_ingest import ingest_messaging_event

    org = _org(db)
    ingest_messaging_event(db, org.id, IG, _msg("k1", "original"))
    db.commit()
    other = _msg("k1", None)
    other["message"].pop("text", None)
    other["message"]["attachments"] = [{"type": "image", "payload": {"url": "https://lookaside.fbsbx.com/x"}}]
    ingest_messaging_event(db, org.id, IG, other)
    db.commit()
    ev = _events(db, org)[0]
    assert ev.message_type == "text" and ev.attachments_encrypted is None


@pg
def test_thread_records_the_account_it_came_in_on(db):
    from app.services.instagram_dm_ingest import ingest_messaging_event

    org = _org(db)
    ingest_messaging_event(db, org.id, IG, _msg("acct-1"))
    (convo,) = _convos(db, org)
    assert convo.ig_account_id == IG

    # A thread stored before the column existed takes the account on its next message.
    convo.ig_account_id = None
    db.flush()
    ingest_messaging_event(db, org.id, IG, _msg("acct-2", ts=1765400001000))
    db.refresh(convo)
    assert convo.ig_account_id == IG


@pg
def test_reconnect_claims_unrecorded_threads_only_for_the_same_account(db):
    from app.api.instagram_dm_webhooks import claim_unrecorded_threads, record_disconnect
    from app.services.instagram_dm_ingest import ingest_messaging_event

    org = _org(db, ig_account=None)
    ingest_messaging_event(db, org.id, IG, _msg("legacy-1"))
    (convo,) = _convos(db, org)
    convo.ig_account_id = None  # as migration 153 leaves a disconnected org's threads
    db.flush()
    record_disconnect(db, org.id, IG)
    db.flush()

    assert claim_unrecorded_threads(db, org.id, "17841400000000099") == 0  # a different account
    db.refresh(convo)
    assert convo.ig_account_id is None
    assert claim_unrecorded_threads(db, org.id, IG) == 1  # the same account again
    db.refresh(convo)
    assert convo.ig_account_id == IG

"""Facebook Login for Business connect flow for the Instagram inbox: dialog, callback,
webhook-subscription status, resubscribe and disconnect. Meta is mocked."""
import uuid
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse

import pytest

from app.api import instagram_dm as api
from app.core.config import settings
from app.services import meta_graph_client as meta
from app.services.meta_ads_client import sign_state
from tests.test_instagram_dm_ingest import _encryption_key, _org, db, pg  # noqa: F401  (fixtures)


@pytest.fixture
def fake_meta(monkeypatch):
    calls = {"subscribe": 0, "unsubscribe": 0}
    state = {"subscribe_ok": True}

    def subscribe(page_id, page_token):
        calls["subscribe"] += 1
        if not state["subscribe_ok"]:
            raise meta.MetaGraphError("refused")
        return {"success": True}

    def unsubscribe(page_id, page_token):
        calls["unsubscribe"] += 1
        return {"success": True}

    monkeypatch.setattr(meta, "exchange_code_for_user_token", lambda code, redirect_uri: "short")
    monkeypatch.setattr(meta, "exchange_long_lived_user_token", lambda t: "long")
    monkeypatch.setattr(meta, "list_pages_with_tokens", lambda t: [
        {"id": "page_no_ig", "access_token": "pt0"},
        {"id": "page1", "access_token": "pt1"},
    ])
    monkeypatch.setattr(meta, "get_instagram_business_account",
                        lambda pid, tok: {"id": "IG_CONNECT_1", "username": "coachco"} if pid == "page1" else None)
    monkeypatch.setattr(meta, "subscribe_page_to_messaging", subscribe)
    monkeypatch.setattr(meta, "unsubscribe_page", unsubscribe)
    monkeypatch.setattr(api, "_rate_limit_graph_call", lambda org_id: None)
    return SimpleNamespace(calls=calls, state=state)


def _user(org):
    return SimpleNamespace(org_id=org.id, selected_org_id=org.id, id=uuid.uuid4())


def _callback(db, org):
    return api.instagram_dm_callback(db=db, code="c", state=sign_state(org.id), error=None, error_description=None)


def test_dialog_uses_the_login_configuration_when_set(monkeypatch):
    monkeypatch.setattr(settings, "META_APP_ID", "111")
    monkeypatch.setattr(settings, "META_APP_SECRET", "s")
    monkeypatch.setattr(settings, "META_IG_LOGIN_CONFIG_ID", "1623894048920407")
    q = parse_qs(urlparse(meta.build_oauth_dialog_url(redirect_uri="https://b/cb", state="st")).query)
    assert q["config_id"] == ["1623894048920407"] and "scope" not in q
    assert q["state"] == ["st"] and q["response_type"] == ["code"]
    monkeypatch.setattr(settings, "META_IG_LOGIN_CONFIG_ID", None)
    q = parse_qs(urlparse(meta.build_oauth_dialog_url(redirect_uri="https://b/cb", state="st")).query)
    assert "config_id" not in q and "instagram_manage_messages" in q["scope"][0]


@pg
def test_callback_connects_the_page_with_instagram_and_subscribes_it(db, fake_meta):
    from app.core.encryption import decrypt_token

    org = _org(db, None)
    r = _callback(db, org)
    assert r.status_code == 303 and "instagram_dm=connected" in r.headers["location"]
    tok = api._get_dm_token(db, org.id)
    assert tok.account_id == "IG_CONNECT_1" and decrypt_token(tok.access_token) == "pt1"
    assert "pt1" not in tok.access_token
    st = api.instagram_dm_status(db=db, current_user=_user(org))
    assert st.connected and st.page_id == "page1" and st.ig_username == "coachco"
    assert st.login_type == "facebook_login_for_business" and st.webhook_subscribed is True


@pg
def test_reconnecting_a_page_clears_the_expiry_of_the_rejected_token(db, fake_meta):
    from datetime import datetime

    from app.services import auto_eod

    org = _org(db, None)
    _callback(db, org)
    api._get_dm_token(db, org.id).expires_at = datetime(2026, 1, 1)  # Meta stopped accepting it
    db.commit()
    assert auto_eod.auto_tracked_since(db, org.id) is None
    _callback(db, org)
    assert api._get_dm_token(db, org.id).expires_at is None
    assert auto_eod.auto_tracked_since(db, org.id) is not None


@pg
def test_failed_subscription_is_visible_and_resubscribe_fixes_it(db, fake_meta):
    org = _org(db, None)
    fake_meta.state["subscribe_ok"] = False
    _callback(db, org)
    assert api.instagram_dm_status(db=db, current_user=_user(org)).webhook_subscribed is False
    with pytest.raises(api.HTTPException) as ei:
        api.resubscribe_instagram_dm(db=db, current_user=_user(org))
    assert ei.value.status_code == 502
    fake_meta.state["subscribe_ok"] = True
    st = api.resubscribe_instagram_dm(db=db, current_user=_user(org))
    assert st.webhook_subscribed is True and fake_meta.calls["subscribe"] == 3


@pg
def test_callback_refuses_an_account_another_org_holds(db, fake_meta):
    _org(db, "IG_CONNECT_1")
    org = _org(db, None)
    r = _callback(db, org)
    assert "account_connected_to_another_org" in r.headers["location"]
    assert api._get_dm_token(db, org.id) is None and fake_meta.calls["subscribe"] == 0


@pg
def test_callback_with_a_forged_state_connects_nothing(db, fake_meta):
    org = _org(db, None)
    r = api.instagram_dm_callback(db=db, code="c", state=str(org.id), error=None, error_description=None)
    assert "missing_state_or_code" in r.headers["location"]
    assert api._get_dm_token(db, org.id) is None


@pg
def test_meta_error_on_the_dialog_is_passed_to_the_frontend_without_connecting(db, fake_meta):
    org = _org(db, None)
    r = api.instagram_dm_callback(db=db, code=None, state=sign_state(org.id), error="access_denied",
                                  error_description="user cancelled")
    assert "instagram_dm=error" in r.headers["location"] and "access_denied" in r.headers["location"]
    assert api._get_dm_token(db, org.id) is None


@pg
def test_disconnect_unsubscribes_the_page_and_forgets_the_token(db, fake_meta):
    org = _org(db, None)
    _callback(db, org)
    assert api.disconnect_instagram_dm(db=db, current_user=_user(org)) == {"ok": True, "connected": False}
    assert fake_meta.calls["unsubscribe"] == 1 and api._get_dm_token(db, org.id) is None


@pg
def test_resubscribe_without_a_facebook_connection_is_404(db, fake_meta):
    org = _org(db, None)
    with pytest.raises(api.HTTPException) as ei:
        api.resubscribe_instagram_dm(db=db, current_user=_user(org))
    assert ei.value.status_code == 404


# --- Instagram Login (no Facebook Page) -------------------------------------------

from app.services import instagram_login_client as ig_login  # noqa: E402


@pytest.fixture
def fake_ig_login(monkeypatch):
    calls = {"subscribe": 0, "unsubscribe": 0}
    state = {"subscribe_ok": True}

    def subscribe(uid, tok):
        calls["subscribe"] += 1
        if not state["subscribe_ok"]:
            raise ig_login.InstagramLoginError("refused")
        return {"success": True}

    def unsubscribe(uid, tok):
        calls["unsubscribe"] += 1
        return {"success": True}

    monkeypatch.setattr(settings, "INSTAGRAM_APP_ID", "ig_app")
    monkeypatch.setattr(settings, "INSTAGRAM_APP_SECRET", "ig_secret")
    monkeypatch.setattr(ig_login, "exchange_code_for_token", lambda code, redirect_uri: {"access_token": "short"})
    monkeypatch.setattr(ig_login, "exchange_long_lived_token", lambda t: {"access_token": "long_ig", "expires_in": 5184000})
    monkeypatch.setattr(ig_login, "get_profile", lambda t: {"user_id": "IG_LOGIN_1", "username": "kai"})
    monkeypatch.setattr(ig_login, "subscribe_to_webhooks", subscribe)
    monkeypatch.setattr(ig_login, "unsubscribe_from_webhooks", unsubscribe)
    monkeypatch.setattr(api, "_rate_limit_graph_call", lambda org_id: None)
    return SimpleNamespace(calls=calls, state=state)


def _ig_callback(db, org):
    return api.instagram_login_callback(db=db, code="c", state=sign_state(org.id), error=None, error_description=None)


@pg
def test_instagram_login_connects_without_a_page_and_subscribes_the_account(db, fake_ig_login):
    from app.core.encryption import decrypt_token

    org = _org(db, None)
    r = _ig_callback(db, org)
    assert "instagram_dm=connected" in r.headers["location"]
    tok = api._get_dm_token(db, org.id)
    assert tok.account_id == "IG_LOGIN_1" and decrypt_token(tok.access_token) == "long_ig"
    st = api.instagram_dm_status(db=db, current_user=_user(org))
    assert st.login_type == "instagram_login" and st.webhook_subscribed is True
    assert st.ig_username == "kai" and st.instagram_login_available is True


@pg
def test_instagram_login_failed_subscription_shows_and_resubscribe_fixes_it(db, fake_ig_login):
    org = _org(db, None)
    fake_ig_login.state["subscribe_ok"] = False
    _ig_callback(db, org)
    assert api.instagram_dm_status(db=db, current_user=_user(org)).webhook_subscribed is False
    fake_ig_login.state["subscribe_ok"] = True
    assert api.resubscribe_instagram_dm(db=db, current_user=_user(org)).webhook_subscribed is True


@pg
def test_instagram_login_disconnect_unsubscribes_the_account(db, fake_ig_login):
    org = _org(db, None)
    _ig_callback(db, org)
    api.disconnect_instagram_dm(db=db, current_user=_user(org))
    assert fake_ig_login.calls["unsubscribe"] == 1 and api._get_dm_token(db, org.id) is None


def test_instagram_login_connect_needs_the_instagram_app_credentials(monkeypatch):
    monkeypatch.setattr(settings, "INSTAGRAM_APP_ID", None)
    monkeypatch.setattr(settings, "INSTAGRAM_APP_SECRET", None)
    with pytest.raises(api.HTTPException) as ei:
        api.connect_instagram_login(current_user=SimpleNamespace(org_id=uuid.uuid4(), selected_org_id=None))
    assert ei.value.status_code == 503


def test_webhook_signed_with_the_instagram_app_secret_is_accepted(monkeypatch):
    import hashlib
    import hmac as _hmac

    monkeypatch.setattr(settings, "META_APP_SECRET", "meta_secret")
    monkeypatch.setattr(settings, "INSTAGRAM_APP_SECRET", "ig_secret")
    body = b'{"object":"instagram"}'
    for secret in ("meta_secret", "ig_secret"):
        sig = "sha256=" + _hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
        assert meta.verify_webhook_signature(body, sig)
    bad = "sha256=" + _hmac.new(b"other", body, hashlib.sha256).hexdigest()
    assert not meta.verify_webhook_signature(body, bad)

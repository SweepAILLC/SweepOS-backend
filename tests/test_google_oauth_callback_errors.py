"""Google sign-in callback: a failed call to Google sends the user back to /login
with a message instead of answering with a bare 500."""

from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import auth_google
from app.db.session import get_db

_RealAsyncClient = httpx.AsyncClient


class _NoQueryDb:
    """Fails loudly if the callback queries the database on an error path."""

    def query(self, *a, **k):  # pragma: no cover - only hit on regression
        raise AssertionError("database queried on Google error path")

    def execute(self, *a, **k):  # pragma: no cover - only hit on regression
        raise AssertionError("database queried on Google error path")


def _client_with_transport(monkeypatch, handler):
    transport = httpx.MockTransport(handler)

    def factory(*args, **kwargs):
        kwargs["transport"] = transport
        return _RealAsyncClient(*args, **kwargs)

    monkeypatch.setattr(auth_google.httpx, "AsyncClient", factory)
    monkeypatch.setattr(auth_google, "_require_google_config", lambda: None)
    monkeypatch.setattr(auth_google, "_google_client_id", lambda: "cid")
    monkeypatch.setattr(auth_google, "_google_client_secret", lambda: "secret")
    state = auth_google._sign_state({"mode": "login"})

    app = FastAPI()
    app.include_router(auth_google.router, prefix="/auth")
    app.dependency_overrides[get_db] = lambda: _NoQueryDb()
    return TestClient(app), state


def _login_error(resp):
    assert resp.status_code == 302, resp.text
    loc = urlparse(resp.headers["location"])
    assert loc.path == "/login"
    return parse_qs(loc.query).get("google_error", [""])[0]


@pytest.mark.parametrize(
    "exc",
    [
        httpx.ConnectTimeout("timed out"),
        httpx.ConnectError("no route"),
        httpx.ReadTimeout("slow"),
    ],
)
def test_network_failure_on_token_exchange_redirects_to_login(monkeypatch, exc):
    def handler(request):
        raise exc

    client, state = _client_with_transport(monkeypatch, handler)
    resp = client.get(f"/auth/google/callback?code=abc&state={state}", follow_redirects=False)
    assert _login_error(resp) == auth_google.GOOGLE_UNREACHABLE_DETAIL


def test_network_failure_on_userinfo_redirects_to_login(monkeypatch):
    def handler(request):
        if request.url.host == "oauth2.googleapis.com":
            return httpx.Response(200, json={"access_token": "t"})
        raise httpx.ConnectError("no route")

    client, state = _client_with_transport(monkeypatch, handler)
    resp = client.get(f"/auth/google/callback?code=abc&state={state}", follow_redirects=False)
    assert _login_error(resp) == auth_google.GOOGLE_UNREACHABLE_DETAIL


def test_non_json_reply_redirects_to_login(monkeypatch):
    def handler(request):
        return httpx.Response(200, content=b"<html>proxy error</html>")

    client, state = _client_with_transport(monkeypatch, handler)
    resp = client.get(f"/auth/google/callback?code=abc&state={state}", follow_redirects=False)
    assert _login_error(resp) == auth_google.GOOGLE_UNREACHABLE_DETAIL


def test_rejected_code_still_reports_exchange_failure(monkeypatch):
    def handler(request):
        return httpx.Response(400, json={"error": "invalid_grant"})

    client, state = _client_with_transport(monkeypatch, handler)
    resp = client.get(f"/auth/google/callback?code=abc&state={state}", follow_redirects=False)
    assert _login_error(resp) == "Failed to exchange Google authorization code"

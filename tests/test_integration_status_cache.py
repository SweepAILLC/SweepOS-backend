"""Brevo / Cal.com status: verified result is cached briefly per (org, token).

Terminal fires these on every load; each used to call the provider live while holding
a DB transaction. The cache must never outlive a reconnect (token change) and a Cal.com
401 (which deletes the token row) must never be cached.
"""
import uuid
from types import SimpleNamespace

import httpx
import pytest

from app.api import integrations as integ


class _Resp:
    def __init__(self, status, body=None):
        self.status_code = status
        self._body = body or {}
        self.text = ""

    def json(self):
        return self._body


class _Query:
    def __init__(self, token):
        self._token = token

    def filter(self, *a, **k):
        return self

    def first(self):
        return self._token


class _BrevoDB:
    def __init__(self, token):
        self.token = token
        self.commits = 0

    def query(self, *a, **k):
        return _Query(self.token)

    def commit(self):
        self.commits += 1


class _CalDB:
    def __init__(self, token):
        self.token = token
        self.commits = 0

    def execute(self, *a, **k):
        t = self.token
        return SimpleNamespace(first=lambda: (t.id, t.access_token, t.expires_at) if t else None)

    def commit(self):
        self.commits += 1


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    integ._status_cache.clear()
    monkeypatch.setattr(integ, "decrypt_token", lambda enc, audit_context=None: "plain")
    yield
    integ._status_cache.clear()


def _user(org):
    return SimpleNamespace(id=uuid.uuid4(), org_id=org, selected_org_id=org)


def _token(enc="enc-1"):
    return SimpleNamespace(id=uuid.uuid4(), access_token=enc, expires_at=None, scope="api_key")


def test_brevo_ok_is_cached_and_db_released_before_http(monkeypatch):
    calls = []
    db = _BrevoDB(_token())

    def fake_get(url, headers=None, timeout=None):
        calls.append(url)
        assert db.commits == 1  # transaction ended before the network call
        return _Resp(200, {"email": "a@b.co", "firstName": "A"})

    monkeypatch.setattr(integ.httpx, "get", fake_get)
    org = uuid.uuid4()
    first = integ.get_brevo_status(db=db, current_user=_user(org))
    second = integ.get_brevo_status(db=db, current_user=_user(org))
    assert first.connected and second.connected
    assert first.account_email == "a@b.co"
    assert len(calls) == 1


def test_brevo_reconnect_misses_cache(monkeypatch):
    calls = []
    monkeypatch.setattr(
        integ.httpx, "get",
        lambda url, headers=None, timeout=None: calls.append(url) or _Resp(200, {"email": "x@y.co"}),
    )
    org = uuid.uuid4()
    integ.get_brevo_status(db=_BrevoDB(_token("enc-1")), current_user=_user(org))
    integ.get_brevo_status(db=_BrevoDB(_token("enc-2")), current_user=_user(org))
    assert len(calls) == 2


def test_brevo_cache_is_per_org(monkeypatch):
    calls = []
    monkeypatch.setattr(
        integ.httpx, "get",
        lambda url, headers=None, timeout=None: calls.append(url) or _Resp(200, {}),
    )
    tok = _token()
    integ.get_brevo_status(db=_BrevoDB(tok), current_user=_user(uuid.uuid4()))
    integ.get_brevo_status(db=_BrevoDB(tok), current_user=_user(uuid.uuid4()))
    assert len(calls) == 2


def test_brevo_cache_expires(monkeypatch):
    calls = []
    monkeypatch.setattr(
        integ.httpx, "get",
        lambda url, headers=None, timeout=None: calls.append(url) or _Resp(200, {}),
    )
    now = [1000.0]
    monkeypatch.setattr(integ._time, "monotonic", lambda: now[0])
    org, tok = uuid.uuid4(), _token()
    integ.get_brevo_status(db=_BrevoDB(tok), current_user=_user(org))
    now[0] += integ._STATUS_TTL_OK + 1
    integ.get_brevo_status(db=_BrevoDB(tok), current_user=_user(org))
    assert len(calls) == 2


def test_brevo_network_error_still_reports_connected(monkeypatch):
    def boom(url, headers=None, timeout=None):
        raise httpx.ConnectError("down")

    monkeypatch.setattr(integ.httpx, "get", boom)
    res = integ.get_brevo_status(db=_BrevoDB(_token()), current_user=_user(uuid.uuid4()))
    assert res.connected is True
    assert "network error" in res.message


def test_calcom_401_deletes_row_and_is_not_cached(monkeypatch):
    calls, deleted = [], []
    monkeypatch.setattr(
        integ.httpx, "get",
        lambda url, headers=None, timeout=None: calls.append(url) or _Resp(401),
    )
    monkeypatch.setattr(
        integ, "_delete_calendar_oauth_token_row",
        lambda db, token_id, prefix, reason: deleted.append(token_id),
    )
    org, tok = uuid.uuid4(), _token()
    r1 = integ.get_calcom_status(db=_CalDB(tok), current_user=_user(org))
    r2 = integ.get_calcom_status(db=_CalDB(tok), current_user=_user(org))
    assert r1.connected is False and r2.connected is False
    assert len(calls) == 2 and len(deleted) == 2

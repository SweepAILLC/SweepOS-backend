"""Whop payments list: created_after filter and readable errors.

Whop API version 2026-09-02-1 refuses updated_after with a 400, which turned every
incremental Whop sync into an unhandled 500. These pin the replacement behavior.
"""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import uuid

import httpx
import pytest

from app.services import whop_client, whop_sync


class _FakeClient:
    """Stands in for httpx.Client and records the last request's params."""

    def __init__(self, response: httpx.Response, seen: dict):
        self._response = response
        self._seen = seen

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def get(self, url, headers=None, params=None):
        self._seen["params"] = dict(params or {})
        return self._response


def _patch_client(monkeypatch, status: int, body: dict) -> dict:
    seen: dict = {}
    req = httpx.Request("GET", f"{whop_client.WHOP_API_BASE}/payments")
    resp = httpx.Response(status, json=body, request=req)
    monkeypatch.setattr(whop_client.httpx, "Client", lambda timeout=None: _FakeClient(resp, seen))
    return seen


def test_naive_created_after_sent_as_utc_z(monkeypatch):
    seen = _patch_client(monkeypatch, 200, {"data": [], "page_info": {}})
    whop_client.list_payments_page(
        "key", "biz_x", created_after=datetime(2026, 11, 29, 16, 43, 28, 123456)
    )
    assert seen["params"]["created_after"] == "2026-11-29T16:43:28Z"
    assert "updated_after" not in seen["params"]


def test_aware_created_after_converted_to_utc(monkeypatch):
    seen = _patch_client(monkeypatch, 200, {"data": [], "page_info": {}})
    tz = timezone(timedelta(hours=-6))
    whop_client.list_payments_page("key", "biz_x", created_after=datetime(2026, 11, 29, 10, 0, tzinfo=tz))
    assert seen["params"]["created_after"] == "2026-11-29T16:00:00Z"


def test_api_refusal_raises_value_error_with_whop_message(monkeypatch):
    _patch_client(
        monkeypatch, 400, {"error": {"type": "bad_request", "message": "updated_after is not supported"}}
    )
    with pytest.raises(ValueError, match="updated_after is not supported"):
        whop_client.list_payments_page("key", "biz_x")


class _FakeQuery:
    def __init__(self, token):
        self._token = token

    def filter(self, *a, **k):
        return self

    def first(self):
        return self._token


class _FakeDb:
    def __init__(self, token):
        self._token = token
        self.commits = 0

    def query(self, *a):
        return _FakeQuery(self._token)

    def commit(self):
        self.commits += 1

    def flush(self):
        pass


def test_sync_returns_error_and_keeps_last_sync_on_api_failure(monkeypatch):
    last = datetime(2026, 12, 1, 0, 0, 0)
    token = SimpleNamespace(account_id="biz_x", access_token="enc", last_sync_at=last)
    db = _FakeDb(token)
    monkeypatch.setattr(whop_sync, "decrypt_token", lambda v: "key")

    def boom(*a, **k):
        raise ValueError("Whop payments list failed (400): nope")

    monkeypatch.setattr(whop_client, "list_payments_page", boom)

    out = whop_sync.sync_whop_incremental(db, org_id=uuid.uuid4())

    assert out == {"error": "Whop payments list failed (400): nope"}
    assert token.last_sync_at == last

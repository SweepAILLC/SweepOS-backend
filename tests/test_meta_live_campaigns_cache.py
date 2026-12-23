"""Ads funnel-mappings: Meta's live campaign list is cached per (org, ad account).

Success is kept 5 min and failure 1 min, so a Meta outage does not make every Ads
visit wait out the Graph timeout. The DB transaction ends before the network call.
"""
import uuid
from types import SimpleNamespace

import pytest

from app.api import meta_ads


class _DB:
    def __init__(self):
        self.commits = 0

    def commit(self):
        self.commits += 1


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    meta_ads._live_campaigns_cache.clear()
    monkeypatch.setattr(meta_ads, "decrypt_token", lambda enc: "plain")
    yield
    meta_ads._live_campaigns_cache.clear()


def _tok(acct="act_1"):
    return SimpleNamespace(account_id=acct, access_token="enc")


def test_success_cached_and_db_released_first(monkeypatch):
    calls, db = [], _DB()

    def fake(*, ad_account_id, token):
        assert db.commits == 1
        calls.append(ad_account_id)
        return [{"id": "c1", "name": "One"}]

    monkeypatch.setattr(meta_ads.mac, "list_campaigns", fake)
    org = uuid.uuid4()
    assert meta_ads._live_campaigns_cached(db, org, _tok()) == [{"id": "c1", "name": "One"}]
    assert meta_ads._live_campaigns_cached(db, org, _tok()) == [{"id": "c1", "name": "One"}]
    assert calls == ["act_1"]


def test_failure_cached_briefly_then_retried(monkeypatch):
    calls = []

    def boom(*, ad_account_id, token):
        calls.append(1)
        raise RuntimeError("graph down")

    monkeypatch.setattr(meta_ads.mac, "list_campaigns", boom)
    now = [100.0]
    monkeypatch.setattr("time.monotonic", lambda: now[0])
    org = uuid.uuid4()
    assert meta_ads._live_campaigns_cached(_DB(), org, _tok()) == []
    assert meta_ads._live_campaigns_cached(_DB(), org, _tok()) == []
    assert len(calls) == 1
    now[0] += meta_ads._LIVE_CAMPAIGNS_ERR_TTL + 1
    meta_ads._live_campaigns_cached(_DB(), org, _tok())
    assert len(calls) == 2


def test_cache_is_per_org_and_account(monkeypatch):
    calls = []
    monkeypatch.setattr(
        meta_ads.mac, "list_campaigns", lambda *, ad_account_id, token: calls.append(1) or []
    )
    org = uuid.uuid4()
    meta_ads._live_campaigns_cached(_DB(), org, _tok("act_1"))
    meta_ads._live_campaigns_cached(_DB(), org, _tok("act_2"))
    meta_ads._live_campaigns_cached(_DB(), uuid.uuid4(), _tok("act_1"))
    assert len(calls) == 3

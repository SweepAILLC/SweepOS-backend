"""GET /marketing-intel/ads/funnel-mappings picker list, against a real Postgres.

Synced campaign rows for the connected account (stored with or without the act_
prefix) plus campaigns only Meta's live list knows; rows Meta deleted or archived
are left out; another org's rows never appear; funnel names survive the commit the
live lookup makes.
"""
import os
import uuid
from types import SimpleNamespace

import pytest

from app.api import meta_ads

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


@pytest.fixture()
def db():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    try:
        yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


def _org(db):
    from app.models.organization import Organization

    o = Organization(id=uuid.uuid4(), name=f"fm-{uuid.uuid4().hex[:6]}", timezone="UTC")
    db.add(o)
    db.flush()
    return o


def _account(db, org, acct_id):
    from app.models.meta_ad_account import MetaAdAccount

    a = MetaAdAccount(org_id=org.id, meta_ad_account_id=acct_id)
    db.add(a)
    db.flush()
    return a


def _campaign(db, org, acct, cid, name, effective=None, status=None, funnel=None):
    from app.models.meta_campaign import MetaCampaign

    db.add(
        MetaCampaign(
            org_id=org.id,
            ad_account_id=acct.id,
            meta_campaign_id=cid,
            name=name,
            effective_status=effective,
            status=status,
            funnel_id=funnel.id if funnel else None,
        )
    )


def test_picker_lists_synced_and_live_campaigns(db, monkeypatch):
    from app.models.funnel import Funnel

    org, other = _org(db), _org(db)
    acct = _account(db, org, "act_1")
    funnel = Funnel(org_id=org.id, name="VSL funnel")
    db.add(funnel)
    db.flush()
    _campaign(db, org, acct, "c1", "Linked", effective="ACTIVE", funnel=funnel)
    _campaign(db, org, acct, "c2", "Archived", effective="ARCHIVED")
    _campaign(db, org, acct, "c3", "Deleted, no effective status", status="DELETED")
    _campaign(db, org, acct, "c5", "Paused, no effective status", status="PAUSED")
    other_acct = _account(db, other, "act_1")
    _campaign(db, other, other_acct, "x1", "Other org", effective="ACTIVE")
    db.flush()

    monkeypatch.setattr(meta_ads, "_require_content_studio", lambda db, user: None)
    # Stored token account has no act_ prefix; synced rows do.
    monkeypatch.setattr(
        meta_ads.mac,
        "get_meta_ads_token",
        lambda db, org_id: SimpleNamespace(account_id="1", access_token="enc"),
    )
    monkeypatch.setattr(meta_ads, "decrypt_token", lambda enc: "plain")
    monkeypatch.setattr(
        meta_ads.mac,
        "list_campaigns",
        lambda *, ad_account_id, token: [{"id": "c1", "name": "Linked"}, {"id": "c9", "name": "Live only"}],
    )
    meta_ads._live_campaigns_cache.clear()
    user = SimpleNamespace(org_id=org.id, selected_org_id=org.id)

    out = meta_ads.list_funnel_meta_mappings(db=db, current_user=user)

    ids = [c["id"] for c in out["campaigns"]]
    assert sorted(ids) == ["c1", "c5", "c9"]
    assert len(ids) == len(set(ids))
    assert {c["id"]: c["funnel_id"] for c in out["campaigns"]}["c1"] == str(funnel.id)
    assert out["funnels"] == [
        {
            "funnel_id": str(funnel.id),
            "funnel_name": "VSL funnel",
            "linked_campaigns": [
                {"id": out["funnels"][0]["linked_campaigns"][0]["id"], "meta_campaign_id": "c1", "name": "Linked"}
            ],
        }
    ]
    meta_ads._live_campaigns_cache.clear()


def test_no_token_lists_no_campaigns(db, monkeypatch):
    org = _org(db)
    monkeypatch.setattr(meta_ads, "_require_content_studio", lambda db, user: None)
    monkeypatch.setattr(meta_ads.mac, "get_meta_ads_token", lambda db, org_id: None)
    out = meta_ads.list_funnel_meta_mappings(
        db=db, current_user=SimpleNamespace(org_id=org.id, selected_org_id=org.id)
    )
    assert out == {"funnels": [], "campaigns": []}

"""Organic Instagram data comes from the Instagram Login connection when it granted
insights, and from Composio otherwise."""

import uuid

import pytest

from app.services import instagram_login_client as igl
from app.services import instagram_organic_source as organic
from app.services.composio_client import ComposioAuthError, ComposioToolError
from tests.test_instagram_dm_ingest import IG, _encryption_key, db, pg  # noqa: F401  (fixtures)

LOGIN_SCOPE = "username:coach|login_type:instagram_login|subscribed:1|insights:1"


def _org_with(db, *, login_scope=None, composio=False):
    from app.core.encryption import encrypt_token
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.models.organization import Organization

    o = Organization(id=uuid.uuid4(), name=f"org-{uuid.uuid4().hex[:6]}", timezone="UTC")
    db.add(o)
    db.flush()
    if login_scope is not None:
        db.add(OAuthToken(org_id=o.id, provider=OAuthProvider.INSTAGRAM_DM, account_id=IG,
                          access_token=encrypt_token("ig-login-token"), scope=login_scope))
    if composio:
        db.add(OAuthToken(org_id=o.id, provider=OAuthProvider.INSTAGRAM, account_id="ca_123",
                          access_token=encrypt_token("composio"), scope="username:coach"))
    db.flush()
    return o


def test_insights_grant_needs_instagram_login_and_the_marker():
    assert organic.has_insights_grant(LOGIN_SCOPE)
    assert not organic.has_insights_grant("username:c|login_type:instagram_login|subscribed:1")
    assert not organic.has_insights_grant("login_type:facebook_login_for_business|page_id:1|insights:1")
    assert not organic.has_insights_grant(None)


def test_granted_insights_reads_the_code_exchange_permissions():
    from app.api.instagram_dm import _granted_insights

    assert _granted_insights({"permissions": ["instagram_business_basic", "instagram_business_manage_insights"]})
    assert _granted_insights({"permissions": "instagram_business_basic,instagram_business_manage_insights"})
    assert not _granted_insights({"permissions": ["instagram_business_basic"]})
    assert not _granted_insights({})


@pg
def test_source_prefers_instagram_login_and_falls_back_to_composio(db):
    both = _org_with(db, login_scope=LOGIN_SCOPE, composio=True)
    no_insights = _org_with(db, login_scope="username:c|login_type:instagram_login|subscribed:1", composio=True)
    login_only = _org_with(db, login_scope=LOGIN_SCOPE)
    neither = _org_with(db)
    assert organic.source_name(db, both.id) == "instagram_login"
    assert organic.source_name(db, no_insights.id) == "composio"
    assert organic.source_name(db, login_only.id) == "instagram_login"
    assert organic.source_name(db, neither.id) is None


@pg
def test_calls_go_to_graph_instagram_with_the_login_token(monkeypatch, db):
    org = _org_with(db, login_scope=LOGIN_SCOPE, composio=True)
    calls = []

    def fake_get(path, params):
        calls.append((path, dict(params)))
        if path == "me":
            return {"user_id": IG, "id": "app-scoped-1", "username": "coach", "followers_count": 1500}
        if path == "me/media":
            return {"data": [{"id": "111", "media_type": "VIDEO"}], "paging": {"cursors": {"after": "c2"}}}
        return {"data": [{"name": "reach", "values": [{"value": 10}]}]}

    monkeypatch.setattr(igl, "_get", fake_get)
    monkeypatch.setattr(organic.cc, "execute", lambda *a, **k: pytest.fail("Composio must not be called"))

    info = organic.execute(db, org.id, "INSTAGRAM_GET_USER_INFO", {"ig_user_id": "me"})
    assert info["id"] == IG  # the professional-account id, not the app-scoped one
    assert info["followers_count"] == 1500
    organic.execute(db, org.id, "INSTAGRAM_GET_IG_USER_MEDIA", {"ig_user_id": "me", "limit": 25, "after": "c1"})
    organic.execute(db, org.id, "INSTAGRAM_GET_IG_MEDIA_INSIGHTS", {"ig_media_id": "111", "metric": ["reach", "views"]})
    organic.execute(db, org.id, "INSTAGRAM_GET_USER_INSIGHTS",
                    {"metric": ["reach"], "period": "day", "since": 1, "until": 2, "metric_type": "total_value"})
    assert [c[0] for c in calls] == ["me", "me/media", "111/insights", "me/insights"]
    assert ("111/insights", {"metric": "reach,views", "access_token": "ig-login-token"}) in calls
    media = calls[1][1]
    assert media["after"] == "c1" and media["limit"] == 25 and media["access_token"] == "ig-login-token"
    user_ins = calls[3][1]
    assert user_ins["metric"] == "reach" and user_ins["metric_type"] == "total_value"
    with pytest.raises(ComposioToolError):
        organic.execute(db, org.id, "INSTAGRAM_GET_IG_MEDIA_INSIGHTS", {"ig_media_id": "../me"})


@pg
def test_orgs_without_the_insights_grant_still_use_composio(monkeypatch, db):
    org = _org_with(db, composio=True)
    seen = []
    monkeypatch.setattr(organic.cc, "execute", lambda _db, org_id, slug, args: seen.append(slug) or {"id": "1"})
    monkeypatch.setattr(igl, "_get", lambda *a, **k: pytest.fail("Instagram Login must not be called"))
    organic.execute(db, org.id, "INSTAGRAM_GET_USER_INFO", {"ig_user_id": "me"})
    assert seen == ["INSTAGRAM_GET_USER_INFO"]


@pg
def test_expired_login_token_reads_as_needs_reconnect(monkeypatch, db):
    org = _org_with(db, login_scope=LOGIN_SCOPE)

    def expired(path, params):
        raise igl.InstagramLoginError("expired", raw={"error": {"code": 190}}, status_code=400)

    monkeypatch.setattr(igl, "_get", expired)
    with pytest.raises(ComposioAuthError):
        organic.execute(db, org.id, "INSTAGRAM_GET_USER_INFO", {})


@pg
def test_sync_through_instagram_login_keeps_the_dm_account_id(monkeypatch, db):
    from app.models.instagram_media import InstagramMedia
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.services import instagram_sync_service as sync

    org = _org_with(db, login_scope=LOGIN_SCOPE)

    def fake_get(path, params):
        if path == "me":
            return {"user_id": IG, "username": "coach", "followers_count": 2000}
        if path == "me/media":
            return {"data": [{"id": "555", "media_type": "IMAGE", "media_product_type": "FEED",
                              "timestamp": "2026-12-01T10:00:00+0000", "like_count": 4, "comments_count": 1,
                              "permalink": "https://www.instagram.com/p/x/"}]}
        return {"data": []}

    monkeypatch.setattr(igl, "_get", fake_get)
    monkeypatch.setattr(sync.cc, "execute", lambda *a, **k: pytest.fail("Composio must not be called"))
    sync.sync_instagram_for_org(db, org.id, full=True)
    assert db.query(InstagramMedia).filter_by(org_id=org.id).count() == 1
    tok = db.query(OAuthToken).filter_by(org_id=org.id, provider=OAuthProvider.INSTAGRAM_DM).one()
    assert tok.account_id == IG and tok.last_sync_at is not None


@pg
def test_data_deletion_also_removes_organic_posts_read_through_the_connection(db):
    from datetime import datetime

    from app.api.instagram_dm_webhooks import delete_account_data
    from app.models.instagram_media import InstagramMedia

    org = _org_with(db, login_scope=LOGIN_SCOPE)
    other = _org_with(db, composio=True)
    for o in (org, other):
        db.add(InstagramMedia(org_id=o.id, ig_media_id=f"m-{o.id.hex[:6]}", posted_at=datetime(2026, 12, 1)))
    db.flush()
    delete_account_data(db, IG)
    assert db.query(InstagramMedia).filter_by(org_id=org.id).count() == 0
    assert db.query(InstagramMedia).filter_by(org_id=other.id).count() == 1


def _media_get(throttle_insights=False, n=3):
    def fake_get(path, params):
        if path == "me":
            return {"user_id": IG, "username": "coach", "followers_count": 2000}
        if path == "me/media":
            return {"data": [{"id": str(700 + i), "media_type": "IMAGE", "media_product_type": "FEED",
                              "timestamp": "2026-11-01T10:00:00+0000", "like_count": 1, "comments_count": 0}
                             for i in range(n)]}
        if path.endswith("/insights") and path != "me/insights" and throttle_insights:
            fake_get.insight_calls += 1
            raise igl.InstagramLoginError("Instagram rate limit reached for this account; try again later.")
        return {"data": []}

    fake_get.insight_calls = 0
    return fake_get


@pg
def test_meta_throttle_stops_the_sync_and_keeps_what_was_fetched(monkeypatch, db):
    from app.models.instagram_media import InstagramMedia
    from app.services import instagram_sync_service as sync

    org = _org_with(db, login_scope=LOGIN_SCOPE)
    fake = _media_get(throttle_insights=True, n=3)
    monkeypatch.setattr(igl, "_get", fake)
    monkeypatch.setattr(sync.time, "sleep", lambda s: None)
    out = sync.sync_instagram_for_org(db, org.id, full=True)
    assert fake.insight_calls == 1  # one throttled call, no core-metric retry, no further posts
    assert out["budget_exhausted"] is True
    assert db.query(InstagramMedia).filter_by(org_id=org.id).count() >= 1


@pg
def test_unreadable_login_token_asks_for_reconnect_instead_of_using_composio(monkeypatch, db):
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org_with(db, login_scope=LOGIN_SCOPE, composio=True)
    tok = db.query(OAuthToken).filter_by(org_id=org.id, provider=OAuthProvider.INSTAGRAM_DM).one()
    tok.access_token = "not-a-valid-ciphertext"
    db.flush()
    monkeypatch.setattr(organic.cc, "execute", lambda *a, **k: pytest.fail("must not mix in Composio"))
    with pytest.raises(ComposioAuthError):
        organic.execute(db, org.id, "INSTAGRAM_GET_USER_INFO", {})


@pg
def test_a_second_sync_for_the_same_org_is_skipped_while_one_runs(monkeypatch, db):
    from sqlalchemy import create_engine, text

    from app.services import instagram_sync_service as sync
    from tests.test_instagram_dm_ingest import PG_URL

    org = _org_with(db, login_scope=LOGIN_SCOPE)
    other = create_engine(PG_URL)
    with other.connect() as holder:
        assert holder.execute(text("select pg_try_advisory_lock(:k)"), {"k": sync._sync_lock_key(org.id)}).scalar()
        monkeypatch.setattr(sync, "_sync_instagram_for_org", lambda *a, **k: pytest.fail("must not run"))
        assert sync.sync_instagram_for_org(db, org.id) == {"skipped": True, "reason": "sync_already_running"}
        holder.execute(text("select pg_advisory_unlock(:k)"), {"k": sync._sync_lock_key(org.id)})
    other.dispose()
    ran = []
    monkeypatch.setattr(sync, "_sync_instagram_for_org", lambda *a, **k: ran.append(1) or {"ok": True})
    assert sync.sync_instagram_for_org(db, org.id) == {"ok": True} and ran == [1]
    # The lock is released after the run: a later sync runs too.
    assert sync.sync_instagram_for_org(db, org.id) == {"ok": True} and ran == [1, 1]


@pg
def test_worker_picks_one_source_per_org(monkeypatch, db):
    from app.services import instagram_sync_service as sync

    login_org = _org_with(db, login_scope=LOGIN_SCOPE, composio=True)
    composio_org = _org_with(db, composio=True)
    no_grant = _org_with(db, login_scope="username:c|login_type:instagram_login|subscribed:1")
    seen = []
    monkeypatch.setattr(sync, "sync_instagram_for_org", lambda _db, org_id, full=False: seen.append(org_id) or {})
    monkeypatch.setattr(sync.cc, "composio_configured", lambda _db, org_id: True)
    monkeypatch.setattr(sync.integration_health, "should_attempt", lambda *a, **k: True)
    monkeypatch.setattr(sync.integration_health, "record_success", lambda *a, **k: None)
    sync.sync_instagram_all_orgs(db)
    mine = [o for o in seen if o in {login_org.id, composio_org.id, no_grant.id}]
    assert sorted(map(str, mine)) == sorted([str(login_org.id), str(composio_org.id)])  # once each


@pg
def test_status_reports_instagram_login_source_and_expiry(monkeypatch, db):
    from datetime import datetime, timedelta

    from app.api import instagram as api
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org_with(db, login_scope=LOGIN_SCOPE, composio=True)
    user = type("U", (), {"org_id": org.id, "selected_org_id": org.id})()
    monkeypatch.setattr(api, "_require_content_studio", lambda *a, **k: None)
    out = api.instagram_status(db=db, current_user=user)
    assert out.connected and out.source == "instagram_login" and out.username == "coach" and not out.needs_reconnect
    tok = db.query(OAuthToken).filter_by(org_id=org.id, provider=OAuthProvider.INSTAGRAM_DM).one()
    tok.expires_at = datetime.utcnow() - timedelta(days=1)
    db.flush()
    assert api.instagram_status(db=db, current_user=user).needs_reconnect is True


@pg
def test_worker_run_stops_starting_orgs_past_its_time_budget(monkeypatch, db):
    from app.services import instagram_sync_service as sync

    for _ in range(3):
        _org_with(db, login_scope=LOGIN_SCOPE)
    clock = iter(range(0, 100000, 10000))  # every check is far past the budget after the first
    monkeypatch.setattr(sync.time, "monotonic", lambda: next(clock))
    ran = []
    monkeypatch.setattr(sync, "sync_instagram_for_org", lambda _db, org_id, full=False: ran.append(org_id) or {})
    out = sync.sync_instagram_all_orgs(db)
    assert out["deferred"] >= 2 and len(ran) <= 1


def test_a_trickling_reel_download_is_cut_off(monkeypatch):
    from app.services import instagram_transcript_service as its

    class Resp:
        headers = {}

        def raise_for_status(self):
            pass

        def iter_bytes(self):
            while True:
                yield b"x"

    class Ctx:
        def __enter__(self):
            return Resp()

        def __exit__(self, *a):
            return False

    clock = iter(range(0, 10**6, 10))
    monkeypatch.setattr(its.httpx, "stream", lambda *a, **k: Ctx())
    monkeypatch.setattr(its.time, "monotonic", lambda: next(clock))
    with pytest.raises(its.TranscriptUnavailableError):
        its._download_media("https://cdn.example.test/reel.mp4")


def test_transcription_pass_stops_at_its_budget_and_leaves_the_rest(monkeypatch):
    from app.services import instagram_transcript_service as its

    its.start_transcribe_pass(budget_sec=0)
    monkeypatch.setattr(its.time, "monotonic", lambda: 10**9)
    assert its._out_of_time() is True
    its._pass_deadline.set(None)
    assert its._out_of_time() is False


@pg
def test_a_metric_meta_refuses_is_dropped_once_and_remembered(monkeypatch, db):
    org = _org_with(db, login_scope=LOGIN_SCOPE)
    organic._UNSUPPORTED_MEDIA_METRICS.clear()
    calls = []

    def fake_get(path, params):
        calls.append(params["metric"])
        if "reposts" in params["metric"].split(","):
            raise igl.InstagramLoginError(
                "Instagram Graph API error: Instagram Insights Media API endpoint does not support the metrics: reposts. Please refer"
            )
        return {"data": [{"name": "reach", "values": [{"value": 3}]}]}

    monkeypatch.setattr(igl, "_get", fake_get)
    args = {"ig_media_id": "123", "metric": ["views", "reach", "reposts"]}
    organic.execute(db, org.id, "INSTAGRAM_GET_IG_MEDIA_INSIGHTS", args)
    organic.execute(db, org.id, "INSTAGRAM_GET_IG_MEDIA_INSIGHTS", args)
    assert calls == ["views,reach,reposts", "views,reach", "views,reach"]
    organic._UNSUPPORTED_MEDIA_METRICS.clear()

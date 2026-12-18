"""Content volume → organic clients (app/services/content_attribution.py).

Pure maths always runs; the end-to-end part runs when TEST_POSTGRES_URL is set and
rolls back everything it writes.
"""
import os
import uuid
from datetime import date, datetime, timedelta

import pytest

from app.services import content_attribution as ca


# ----- pure maths --------------------------------------------------------------------


def test_target_prefers_coach_then_history_then_starter():
    assert ca.resolve_target(coach_target=5, completed_week_posts=[1, 1, 1, 1], weeks_since_first_post=10) == {
        "posts_per_week": 5.0,
        "source": "coach",
    }
    assert ca.resolve_target(coach_target=None, completed_week_posts=[2, 4, 4, 6], weeks_since_first_post=8) == {
        "posts_per_week": 4.0,
        "source": "history",
    }
    # New business: too little history, so a starter target instead of a median of nothing.
    assert ca.resolve_target(coach_target=None, completed_week_posts=[7, 7], weeks_since_first_post=2)["source"] == "starter"
    assert ca.resolve_target(coach_target=None, completed_week_posts=[], weeks_since_first_post=0) == {
        "posts_per_week": float(ca.STARTER_POSTS_PER_WEEK),
        "source": "starter",
    }
    # A posting gap doesn't drag the usual pace down: only weeks with posts count.
    assert ca.resolve_target(coach_target=None, completed_week_posts=[12, 10, 14, 0, 0, 0, 0, 0], weeks_since_first_post=8) == {
        "posts_per_week": 12.0,
        "source": "history",
    }
    # Posted once, then nothing: the starter target, not a target of zero.
    assert ca.resolve_target(coach_target=None, completed_week_posts=[0, 0, 0, 0, 0], weeks_since_first_post=5)["source"] == "starter"


def test_consistency_and_streak():
    c = ca.consistency([3, 1, 4, 3, 5], 3)
    assert c == {"weeks": 5, "weeks_on_target": 4, "pct": 80.0, "streak_weeks": 3}
    assert ca.consistency([], 3)["pct"] is None


def test_on_vs_off_target_needs_enough_weeks_each_side():
    # Alternating on/off weeks; clients land the week after each on-target week.
    posts = [5, 0, 5, 0, 5, 0, 5, 0, 5, 0, 5]
    clients = [0, 2, 0, 2, 0, 2, 0, 2, 0, 2, 0]
    r = ca.on_vs_off_target(posts, clients, 3)
    assert r is not None
    assert r["on_target_weeks"] >= ca.MIN_GROUP_WEEKS and r["off_target_weeks"] >= ca.MIN_GROUP_WEEKS
    assert ca.on_vs_off_target([5, 5, 5, 5, 5, 5, 5, 5], [1] * 8, 3) is None  # never off target


def test_best_lag_finds_the_delay_and_respects_minimums():
    posts = [0, 6, 0, 0, 6, 0, 0, 6, 0, 0, 6, 0, 0, 6, 0]
    clients = [0, 0, 0, 2, 0, 0, 2, 0, 0, 2, 0, 0, 2, 0, 0]  # 2 weeks after each burst
    r = ca.best_lag([float(p) for p in posts], clients)
    assert r["lag_weeks"] == 2 and r["strength"] == "strong"
    assert ca.best_lag([float(p) for p in posts], [0] * 14 + [1]) is None  # too few clients
    assert ca.best_lag([1.0, 2.0, 3.0], [2, 2, 2]) is None  # too few weeks


def test_strength_bands():
    assert [ca.strength(x) for x in (None, -0.5, 0.1, 0.3, 0.5, 0.9)] == ["none", "none", "none", "weak", "moderate", "strong"]


# ----- end to end ----------------------------------------------------------------------

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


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

    o = Organization(id=uuid.uuid4(), name=f"ca-test-{uuid.uuid4().hex[:6]}", timezone="UTC")
    db.add(o)
    db.flush()
    return o


def _post(db, org, when, views, settled=True, product="REELS", saved=None, eng=None):
    from app.models.instagram_media import InstagramMedia

    db.add(
        InstagramMedia(
            org_id=org.id,
            ig_media_id=uuid.uuid4().hex[:16],
            posted_at=when,
            views=views,
            reach=views // 2,
            saved=saved,
            engagement_rate_pct=eng,
            metrics_settled=settled,
            media_product_type=product,
        )
    )


def _client_paid(db, org, when, cents, channel="organic"):
    from app.models.client import Client
    from app.models.stripe_payment import StripePayment

    c = Client(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test", source_channel=channel)
    db.add(c)
    db.flush()
    db.add(StripePayment(org_id=org.id, stripe_id=f"ch_{uuid.uuid4().hex[:10]}", client_id=c.id, amount_cents=cents, status="succeeded", created_at=when))
    return c


TODAY = date(2026, 6, 17)  # a Wednesday
MON = TODAY - timedelta(days=TODAY.weekday())


def _at(d: date, hour=12):
    return datetime.combine(d, datetime.min.time()) + timedelta(hours=hour)


@pg
def test_weekly_series_counts_organic_only_and_new_client_cash(db):
    from app.models.stripe_payment import StripePayment

    org = _org(db)
    last_week = MON - timedelta(weeks=1)
    _post(db, org, _at(last_week), 1000, saved=30, eng=4.0)
    _post(db, org, _at(last_week + timedelta(days=2)), 500, saved=12, eng=6.0)
    _post(db, org, _at(last_week + timedelta(days=3)), 999, product="STORY", saved=99, eng=50.0)  # excluded
    _post(db, org, _at(MON), 200, settled=False)
    c = _client_paid(db, org, _at(last_week + timedelta(days=1)), 300_000)
    _client_paid(db, org, _at(last_week + timedelta(days=1)), 900_000, channel="paid")  # not organic
    # A second payment inside 30 days counts toward new-client cash; one after does not.
    db.add(StripePayment(org_id=org.id, stripe_id=f"ch_{uuid.uuid4().hex[:10]}", client_id=c.id, amount_cents=100_000, status="succeeded", created_at=_at(last_week + timedelta(days=10))))
    db.add(StripePayment(org_id=org.id, stripe_id=f"ch_{uuid.uuid4().hex[:10]}", client_id=c.id, amount_cents=50_000, status="succeeded", created_at=_at(last_week + timedelta(days=40))))
    db.flush()

    v = ca.build_content_attribution(db, org.id, days=28, today=TODAY)
    weeks = {w["week_start"]: w for w in v["weeks"]}
    lw = weeks[last_week]
    assert (lw["posts"], lw["views"], lw["organic_clients"]) == (2, 1500, 1)
    assert lw["new_client_cash_cents"] == 400_000
    # Saves sum and engagement rate is the median of the week's rated posts (the story stays out).
    assert (lw["reach"], lw["saved"], lw["engagement_rate_pct"]) == (750, 42, 5.0)
    assert lw["provisional"] is False
    cur = weeks[MON]
    assert cur["in_progress"] and cur["provisional"] and cur["posts"] == 1
    assert cur["saved"] == 0 and cur["engagement_rate_pct"] is None  # no rated posts that week
    assert v["totals"]["organic_clients"] == 1
    assert v["totals"]["posts_per_client"] == 3.0
    # Posting started last week: a new account, so the starter target applies.
    assert v["target"]["source"] == "starter"
    assert v["lag"]["posts"] is None  # not enough data yet


@pg
def test_consistency_ignores_weeks_before_first_post_and_reads_survey(db):
    from app.models.onboarding_survey_response import OnboardingSurveyResponse

    org = _org(db)
    for k in range(1, 7):  # six full weeks, 3 posts each
        for d in range(3):
            _post(db, org, _at(MON - timedelta(weeks=k) + timedelta(days=d)), 100)
    db.add(OnboardingSurveyResponse(org_id=org.id, started_following_date=TODAY - timedelta(days=40), submitted_at=_at(TODAY - timedelta(days=10)), content_contribution="Your reel on pricing"))
    db.add(OnboardingSurveyResponse(org_id=org.id, started_following_date=TODAY - timedelta(days=20), submitted_at=_at(TODAY - timedelta(days=10))))
    db.flush()

    v = ca.build_content_attribution(db, org.id, days=180, today=TODAY)
    assert v["target"] == {"posts_per_week": 3.0, "source": "history"}
    # Only the six weeks since the first post are scored, all on target.
    assert v["consistency"]["weeks"] == 6
    assert v["consistency"]["pct"] == 100.0 and v["consistency"]["streak_weeks"] == 6
    s = v["survey"]
    assert s["responses"] == 2 and s["named_content"] == 1
    assert s["median_days_following_before_buying"] == 20
    assert s["quotes"] == ["Your reel on pricing"]

    coach = ca.build_content_attribution(db, org.id, days=180, today=TODAY, coach_posts_per_week=4)
    assert coach["target"]["source"] == "coach" and coach["consistency"]["pct"] == 0.0


@pg
def test_other_orgs_data_is_not_counted(db):
    a, b = _org(db), _org(db)
    _post(db, b, _at(MON - timedelta(weeks=1)), 5000)
    _client_paid(db, b, _at(MON - timedelta(weeks=1)), 100_000)
    db.flush()
    v = ca.build_content_attribution(db, a.id, days=28, today=TODAY)
    assert v["totals"]["posts"] == 0 and v["totals"]["organic_clients"] == 0
    assert v["first_post_date"] is None


@pg
def test_instagram_posts_tick_kpi_content_posted_without_clearing_manual(db):
    from app.models.org_kpi_daily_entry import OrgKpiDailyEntry

    org = _org(db)
    today = datetime.utcnow().date()
    d1, d2, d3 = today - timedelta(days=2), today - timedelta(days=3), today - timedelta(days=5)
    _post(db, org, _at(d1), 10)
    _post(db, org, _at(d2), 10)
    db.add(OrgKpiDailyEntry(org_id=org.id, entry_date=d2, content_posted=False, calls_booked=2))
    db.add(OrgKpiDailyEntry(org_id=org.id, entry_date=d3, content_posted=True))  # manual, no post
    db.flush()

    assert ca.mark_kpi_content_posted(db, org.id) == 2
    db.flush()
    rows = {r.entry_date: r for r in db.query(OrgKpiDailyEntry).filter(OrgKpiDailyEntry.org_id == org.id)}
    assert rows[d1].content_posted is True  # created
    assert rows[d2].content_posted is True and rows[d2].calls_booked == 2  # updated, rest kept
    assert rows[d3].content_posted is True  # manual tick left alone
    assert ca.mark_kpi_content_posted(db, org.id) == 0  # idempotent


# ----- access control ---------------------------------------------------------------------


def _ig_app(db, user):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.api import instagram as api
    from app.api.deps import get_current_user
    from app.db.session import get_db

    app = FastAPI()
    app.include_router(api.router, prefix="/instagram")
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


@pg
def test_endpoint_requires_marketing_intel_and_reads_only_the_callers_org(db, monkeypatch):
    from types import SimpleNamespace

    from app.api import instagram as api

    a, b = _org(db), _org(db)
    _post(db, b, datetime.utcnow() - timedelta(days=7), 777)  # endpoints use the real today
    db.flush()
    user = SimpleNamespace(id=uuid.uuid4(), org_id=a.id, selected_org_id=a.id)

    monkeypatch.setattr(api, "check_tab_access", lambda *a_, **k: False)
    assert _ig_app(db, user).get("/instagram/content-attribution").status_code == 403

    monkeypatch.setattr(api, "check_tab_access", lambda *a_, **k: True)
    r = _ig_app(db, user).get("/instagram/content-attribution?days=28")
    assert r.status_code == 200, r.text
    assert r.json()["totals"]["posts"] == 0  # org b's post is not visible to org a
    # Out-of-range windows are rejected, not clamped silently.
    assert _ig_app(db, user).get("/instagram/content-attribution?days=7").status_code == 422
    assert _ig_app(db, user).get("/instagram/content-attribution?days=9999").status_code == 422

    # Switching to org b (multi-org user) reads org b.
    user.selected_org_id = b.id
    assert _ig_app(db, user).get("/instagram/content-attribution?days=28").json()["totals"]["posts"] == 1


@pg
def test_mcp_tool_is_gated_and_scoped(db, monkeypatch):
    import json

    from app.mcp import extra_tools as et

    a = _org(db)
    _post(db, a, datetime.utcnow() - timedelta(days=7), 50)
    db.flush()
    monkeypatch.setattr(et, "_gate_content_studio", lambda *a_, **k: {"content": [{"type": "text", "text": '{"error":"locked"}'}]})
    denied = et.run_extra_tool("get_content_to_client", {}, a.id, db)
    assert "locked" in denied["content"][0]["text"]

    monkeypatch.setattr(et, "_gate_content_studio", lambda *a_, **k: None)
    ok = et.run_extra_tool("get_content_to_client", {"days": 5}, a.id, db)  # clamped to 28
    payload = json.loads(ok["content"][0]["text"])
    assert payload["window"]["days"] == 28 and payload["totals"]["posts"] == 1


def test_rate_cache_drops_expired_entries(monkeypatch):
    import time

    ca._rate_cache.clear()
    ca._rate_cache[("old-org", date(2026, 1, 1))] = (time.monotonic() - ca._RATE_CACHE_TTL_SEC - 1, {})
    monkeypatch.setattr(ca, "_weekly_posts", lambda *a, **k: ({}, None))
    monkeypatch.setattr(ca, "_conversions", lambda *a, **k: ({}, set()))
    monkeypatch.setattr(ca, "content_data_available", lambda *a, **k: {"posts": False, "stories": False, "stories_since": None})
    import app.services.date_window as dw

    monkeypatch.setattr(dw, "org_tz", lambda *a, **k: __import__("zoneinfo").ZoneInfo("UTC"))
    ca.content_rates_from_history(None, uuid.uuid4(), date(2026, 6, 1))
    assert ("old-org", date(2026, 1, 1)) not in ca._rate_cache
    assert len(ca._rate_cache) == 1
    ca._rate_cache.clear()


@pg
def test_explicit_date_range_sets_the_weeks_and_live_week(db):
    org = _org(db)
    old_week = MON - timedelta(weeks=8)
    _post(db, org, _at(old_week), 400)
    _post(db, org, _at(MON - timedelta(weeks=1)), 900)  # after the range ends
    db.flush()

    # A past 7-day range reaches back to 28 days so the weekly analysis has weeks; the
    # window ends on the range's end, and no week is "in progress" because today is later.
    end = old_week + timedelta(days=6)
    v = ca.build_content_attribution(db, org.id, today=TODAY, start_date=old_week, end_date=end)
    assert v["window"]["end"] == end and v["window"]["days"] == 28
    assert v["totals"]["posts"] == 1 and v["totals"]["views"] == 400
    assert not any(w["in_progress"] for w in v["weeks"])

    # All time (no start) runs from the first post to the end date.
    v = ca.build_content_attribution(db, org.id, today=TODAY, start_date=None, end_date=TODAY)
    assert v["window"]["start"] == old_week and v["totals"]["posts"] == 2
    assert v["weeks"][-1]["in_progress"]


@pg
def test_performance_explicit_window_and_previous_period(db):
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.services.date_window import EPOCH
    from app.services.instagram_performance import build_instagram_performance

    org = _org(db)
    db.add(OAuthToken(org_id=org.id, provider=OAuthProvider.INSTAGRAM, access_token="x", scope=""))
    _post(db, org, _at(date(2026, 3, 5)), 100)   # in range
    _post(db, org, _at(date(2026, 2, 26)), 40)   # previous 10 days
    _post(db, org, _at(date(2026, 3, 11)), 999)  # after range
    db.flush()

    win = (datetime(2026, 3, 1), datetime(2026, 3, 11))  # 1–10 March inclusive
    p = build_instagram_performance(db, org.id, window=win)
    s = p["summary"]
    assert (s["posts"], s["views"], s["prev_views"]) == (1, 100, 40)
    assert p["days"] == 10 and p["range_start"] == "2026-03-01" and p["range_end"] == "2026-03-10"
    assert s["prev_range_start"] == "2026-02-19" and s["comparison_label"] == "vs prior 10 days"

    cmp = build_instagram_performance(db, org.id, window=win, compare_window=(datetime(2026, 3, 11), datetime(2026, 3, 12)))
    assert cmp["summary"]["prev_views"] == 999

    allp = build_instagram_performance(db, org.id, window=(EPOCH, datetime(2026, 3, 12)))
    assert allp["summary"]["posts"] == 3 and allp["summary"]["prev_range_start"] is None
    assert allp["summary"]["comparison_label"] is None and allp["range_start"] == "2026-02-26"


@pg
def test_endpoints_accept_start_and_end(db, monkeypatch):
    from types import SimpleNamespace

    from app.api import instagram as api

    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org(db)
    db.add(OAuthToken(org_id=org.id, provider=OAuthProvider.INSTAGRAM, access_token="x", scope=""))
    _post(db, org, datetime.utcnow() - timedelta(days=3), 321)
    db.flush()
    user = SimpleNamespace(id=uuid.uuid4(), org_id=org.id, selected_org_id=org.id)
    monkeypatch.setattr(api, "check_tab_access", lambda *a_, **k: True)
    c = _ig_app(db, user)
    today = date.today().isoformat()
    week_ago = (date.today() - timedelta(days=6)).isoformat()
    r = c.get(f"/instagram/content-attribution?start={week_ago}&end={today}")
    assert r.status_code == 200, r.text
    assert r.json()["totals"]["views"] == 321
    assert c.get(f"/instagram/content-attribution?start={today}&end={week_ago}").status_code == 400
    assert c.get("/instagram/content-attribution?end=nope").status_code == 400
    perf = c.get(f"/instagram/performance?start={week_ago}&end={today}").json()
    assert (perf["range_start"], perf["range_end"]) == (week_ago, today)


def test_history_rates_are_per_org_and_split_story_window(monkeypatch):
    """Posts over 180 days, stories only over their capture span; one organic client is
    enough (flagged low_sample); views per client add post and story views."""
    from datetime import datetime as _dt

    ca._rate_cache.clear()
    today = date(2026, 6, 1)
    c1, c2, c3 = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    monkeypatch.setattr(ca, "_weekly_posts", lambda *a, **k: ({date(2026, 3, 2): {"posts": 12, "views": 6000}}, None))
    monkeypatch.setattr(ca, "_weekly_stories", lambda *a, **k: {date(2026, 5, 25): {"stories": 20, "story_views": 1000}})
    # Three organic clients; only one converts after story capture began (May 20).
    monkeypatch.setattr(
        ca, "_conversions",
        lambda *a, **k: ({c1: date(2026, 3, 5), c2: date(2026, 4, 1), c3: date(2026, 5, 28)}, set()),
    )
    monkeypatch.setattr(
        ca, "content_data_available",
        lambda *a, **k: {"posts": True, "stories": True, "stories_since": _dt(2026, 5, 20, 9)},
    )
    import app.services.date_window as dw

    monkeypatch.setattr(dw, "org_tz", lambda *a, **k: __import__("zoneinfo").ZoneInfo("UTC"))
    h = ca.content_rates_from_history(None, uuid.uuid4(), today)
    assert h["postsPerClient"] == 4.0  # 12 posts / 3 organic clients
    assert h["storiesPerClient"] == 20.0  # 20 stories / 1 client since capture
    assert h["viewsPerClient"] == 2000 + 1000  # post views per client + story views per client
    assert h["low_sample"] is True and h["organicPct"] == 100.0

    r = ca.resolve_content_rates({}, h)
    assert r["sources"]["storiesPerClient"] == "history" and r["rates"]["postsPerClient"] == 4.0
    # Without stories the org gets no stories rate, even from the coach.
    r = ca.resolve_content_rates({"storiesPerClient": 9}, {**h, "available": {"posts": True, "stories": False}})
    assert "storiesPerClient" not in r["rates"] and r["sources"]["storiesPerClient"] == "no_data"
    ca._rate_cache.clear()


def test_story_rates_flag_their_own_small_sample(monkeypatch):
    """Twelve organic clients in 180 days but only one since story capture began: the
    stories rate is an early estimate even though the post rate is not."""
    from datetime import datetime as _dt

    ca._rate_cache.clear()
    today = date(2026, 6, 1)
    clients = {uuid.uuid4(): date(2026, 3, 1) + timedelta(days=i) for i in range(11)}
    clients[uuid.uuid4()] = date(2026, 5, 29)
    monkeypatch.setattr(ca, "_weekly_posts", lambda *a, **k: ({date(2026, 3, 2): {"posts": 24, "views": 12000}}, None))
    seen = {}

    def weekly_stories(_db, _org, _tz, since, _today):
        seen["since"] = since
        return {date(2026, 5, 25): {"stories": 40, "story_views": 6000}}

    monkeypatch.setattr(ca, "_weekly_stories", weekly_stories)
    monkeypatch.setattr(ca, "_conversions", lambda *a, **k: (clients, set()))
    monkeypatch.setattr(
        ca, "content_data_available",
        lambda *a, **k: {"posts": True, "stories": True, "stories_since": _dt(2026, 5, 27, 9)},
    )
    import app.services.date_window as dw

    monkeypatch.setattr(dw, "org_tz", lambda *a, **k: __import__("zoneinfo").ZoneInfo("UTC"))
    h = ca.content_rates_from_history(None, uuid.uuid4(), today)
    assert h["low_sample"] is False and h["story_low_sample"] is True
    assert h["story_organic_clients"] == 1 and h["views_include_stories"] is True
    # Stories are read from the capture day itself (a Wednesday), not its Monday.
    assert seen["since"] == date(2026, 5, 27)

    # No organic client since capture: no story views per client, so views are posts-only.
    clients.pop(next(k for k, d in clients.items() if d == date(2026, 5, 29)))
    ca._rate_cache.clear()
    h = ca.content_rates_from_history(None, uuid.uuid4(), today)
    assert h["storiesPerClient"] is None and h["views_include_stories"] is False
    assert h["story_low_sample"] is False
    r = ca.resolve_content_rates({}, h)
    assert ca.views_basis(r, h) == "posts"
    assert ca.views_basis(ca.resolve_content_rates({"viewsPerClient": 900}, h), h) == "posts_and_stories"
    no_stories = {**h, "available": {"posts": True, "stories": False}}
    assert ca.views_basis(ca.resolve_content_rates({}, no_stories), no_stories) == "posts"
    ca._rate_cache.clear()

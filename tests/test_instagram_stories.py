"""Organic > Stories: live stories are captured with their insights, grouped into
sequences, and reported with tap-forward rate (CTR) and reply rate (opt-ins)."""

from datetime import datetime, timedelta

from app.models.instagram_story import InstagramStory
from app.services import instagram_organic_source as organic
from app.services import instagram_story_service as svc
from app.services.composio_client import ComposioToolError
from tests.test_instagram_dm_ingest import _encryption_key, db, pg  # noqa: F401  (fixtures)
from tests.test_instagram_organic_source import LOGIN_SCOPE, _org_with

T0 = datetime(2026, 12, 10, 15, 0, 0)


def _story(i, minutes, **kw):
    return InstagramStory(ig_media_id=str(1000 + i), posted_at=T0 + timedelta(minutes=minutes), **kw)


def test_parse_navigation_reads_the_action_breakdown():
    data = {
        "data": [
            {
                "name": "navigation",
                "total_value": {
                    "value": 60,
                    "breakdowns": [
                        {
                            "dimension_keys": ["story_navigation_action_type"],
                            "results": [
                                {"dimension_values": ["tap_forward"], "value": 40},
                                {"dimension_values": ["TAP_EXIT"], "value": 12},
                                {"dimension_values": ["swipe_forward"], "value": 5},
                                {"dimension_values": ["tap_back"], "value": 3},
                            ],
                        }
                    ],
                },
            }
        ]
    }
    assert svc.parse_navigation(data) == {"tap_forward": 40, "tap_exit": 12, "swipe_forward": 5, "tap_back": 3}


def test_frames_within_the_gap_form_one_sequence():
    a, b, c = _story(1, 0), _story(2, 30), _story(3, 30 + 60 * svc.SEQUENCE_GAP_HOURS + 1)
    seqs = svc.group_sequences([c, a, b])
    assert [[s.ig_media_id for s in seq] for seq in seqs] == [["1001", "1002"], ["1003"]]


def test_sequence_rates_skip_the_last_frame_for_ctr_and_use_first_frame_reach_for_replies():
    frames = [
        _story(1, 0, views=200, reach=150, replies=6, nav_tap_forward=120),
        _story(2, 5, views=130, reach=110, replies=3, nav_tap_forward=90),
        # Last frame: its forward taps leave the sequence and are not counted.
        _story(3, 10, views=100, reach=90, replies=None, nav_tap_forward=95),
    ]
    t = svc._sequence_totals(frames)
    assert t["tap_forward_rate"] == round(100 * (120 + 90) / (200 + 130), 1)
    assert t["replies"] == 9
    assert t["reply_rate"] == 6.0  # 9 / 150
    assert svc._sequence_totals([frames[0]])["tap_forward_rate"] is None


@pg
def test_capture_saves_live_stories_and_report_groups_them(db, monkeypatch):
    org = _org_with(db, login_scope=LOGIN_SCOPE)
    calls = []

    def fake_execute(_db, org_id, slug, args):
        calls.append(slug)
        if slug == "INSTAGRAM_GET_IG_USER_STORIES":
            return {
                "data": [
                    {"id": "901", "media_type": "IMAGE", "media_url": "https://cdn/x.jpg",
                     "timestamp": "2026-12-10T15:00:00+0000"},
                    {"id": "902", "media_type": "VIDEO", "thumbnail_url": "https://cdn/y.jpg",
                     "timestamp": "2026-12-10T15:04:00+0000"},
                ]
            }
        if args.get("breakdown"):
            return {"data": [{"name": "navigation", "total_value": {"breakdowns": [{"results": [
                {"dimension_values": ["tap_forward"], "value": 50}]}]}}]}
        if args["ig_media_id"] == "902":
            # Meta refuses any metric under 5; only views comes back one by one.
            if args["metric"] != ["views"]:
                raise ComposioToolError("(#10) Not enough viewers for the media to show insights")
            return {"data": [{"name": "views", "values": [{"value": 80}]}]}
        return {"data": [{"name": m, "values": [{"value": v}]} for m, v in
                         (("views", 100), ("reach", 90), ("replies", 9), ("shares", 1))]}

    monkeypatch.setattr(organic, "execute", fake_execute)
    assert svc.capture_stories_for_org(db, org.id) == {"listed": 2, "refreshed": 2}

    rows = {s.ig_media_id: s for s in db.query(InstagramStory).filter(InstagramStory.org_id == org.id)}
    assert rows["901"].views == 100 and rows["901"].replies == 9 and rows["901"].nav_tap_forward == 50
    assert rows["901"].insights_status == "ok" and rows["901"].thumbnail_url == "https://cdn/x.jpg"
    assert rows["901"].posted_at == datetime(2026, 12, 10, 15, 0)
    assert rows["902"].views == 80 and rows["902"].replies is None and rows["902"].insights_status == "partial"

    # A second pass within the refresh interval lists again but re-reads no insights.
    calls.clear()
    assert svc.capture_stories_for_org(db, org.id)["refreshed"] == 0
    assert calls == ["INSTAGRAM_GET_IG_USER_STORIES"]

    report = svc.build_story_report(db, org.id, window=(datetime(2026, 12, 10), datetime(2026, 12, 11)))
    assert report["summary"]["sequences"] == 1 and report["summary"]["frames"] == 2
    seq = report["sequences"][0]
    assert seq["tap_forward_rate"] == 50.0  # 50 forward taps / 100 views on the first frame
    assert seq["reply_rate"] == 10.0  # 9 replies / 90 first-frame reach
    assert [f["id"] for f in seq["frame_list"]] == ["901", "902"]

    # Another org sees none of these stories.
    other = _org_with(db, login_scope=LOGIN_SCOPE)
    empty = svc.build_story_report(db, other.id, window=(datetime(2026, 12, 10), datetime(2026, 12, 11)))
    assert empty["sequences"] == [] and empty["summary"]["reply_rate"] is None


@pg
def test_capture_survives_a_stories_list_error(db, monkeypatch):
    org = _org_with(db, login_scope=LOGIN_SCOPE)

    def boom(*_a, **_k):
        raise ComposioToolError("Unsupported")

    monkeypatch.setattr(organic, "execute", boom)
    out = svc.capture_stories_for_org(db, org.id)
    assert out["listed"] == 0 and "error" in out


@pg
def test_story_attribution_counts_weeks_since_capture_and_links_clients(db, monkeypatch):
    from datetime import date

    from app.services import content_attribution as ca

    org = _org_with(db, login_scope=LOGIN_SCOPE)
    # Capture began Mon 2026-11-02; two frames that week, one the next.
    for i, (day, views, replies) in enumerate([(2, 100, 3), (3, 50, 1), (10, 80, 0)]):
        s = InstagramStory(org_id=org.id, ig_media_id=f"77{i}", posted_at=datetime(2026, 11, day, 15),
                           views=views, replies=replies, insights_status="ok")
        db.add(s)
        db.flush()
        s.created_at = datetime(2026, 11, 2, 12)
    db.flush()
    monkeypatch.setattr(
        ca, "_organic_clients_and_cash",
        lambda _db, _org, _s, _e: ({date(2026, 11, 9): 2}, {date(2026, 11, 9): 50000}),
    )

    out = svc.build_story_attribution(db, org.id, start_date=date(2026, 10, 1), end_date=date(2026, 11, 22),
                                      today=date(2026, 12, 17))
    weeks = {w["week_start"]: w for w in out["weeks"]}
    assert weeks[date(2026, 10, 26)]["before_capture"] is True
    assert weeks[date(2026, 11, 2)]["stories"] == 2
    assert weeks[date(2026, 11, 2)]["story_views"] == 150 and weeks[date(2026, 11, 2)]["story_replies"] == 4
    assert weeks[date(2026, 11, 9)]["organic_clients"] == 2
    assert out["totals"]["stories"] == 3 and out["totals"]["story_views"] == 230
    assert out["totals"]["stories_per_client"] == 1.5
    assert out["capturing_since"] == date(2026, 11, 2)
    # Three measured weeks: too few to claim a link.
    assert out["lag"]["stories"] is None and out["lag"]["weeks_measured"] == 3


def test_story_refresh_is_hourly_then_every_pass_in_its_last_hour():
    now = datetime(2026, 12, 17, 12, 0)
    row = InstagramStory(posted_at=now - timedelta(hours=10), insights_at=None)
    assert svc.refresh_due(row, now)  # never read
    row.insights_at = now - timedelta(minutes=30)
    assert not svc.refresh_due(row, now)  # mid-life: hourly
    row.insights_at = now - timedelta(minutes=56)
    assert svc.refresh_due(row, now)
    # In its last 75 minutes a story is re-read every pass (>= 10 min apart).
    row.posted_at = now - timedelta(hours=23, minutes=20)
    row.insights_at = now - timedelta(minutes=15)
    assert svc.refresh_due(row, now)
    row.insights_at = now - timedelta(minutes=5)
    assert not svc.refresh_due(row, now)


@pg
def test_fresh_org_syncs_at_once_on_a_new_post_else_reads_stories(db, monkeypatch):
    from app.models.instagram_media import InstagramMedia
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.services import instagram_sync_service as sync

    org = _org_with(db, login_scope=LOGIN_SCOPE)
    tok = db.query(OAuthToken).filter_by(org_id=org.id, provider=OAuthProvider.INSTAGRAM_DM).one()
    tok.last_sync_at = datetime.utcnow()  # daily sync not due
    db.add(InstagramMedia(org_id=org.id, ig_media_id="old1", posted_at=datetime(2026, 12, 10, 9)))
    db.flush()
    listed = [{"id": "old1", "timestamp": "2026-12-10T09:00:00+0000"}]
    monkeypatch.setattr(sync, "fetch_media_page", lambda *a, **k: (listed, None))
    # Other orgs in the database: keep their Composio checks offline.
    monkeypatch.setattr(sync.cc, "composio_configured", lambda *a, **k: False)
    synced, captured = [], []
    monkeypatch.setattr(sync, "sync_instagram_for_org", lambda _db, org_id, full=False: synced.append(org_id) or {})
    import app.services.instagram_story_service as story_svc

    monkeypatch.setattr(story_svc, "capture_stories_for_org", lambda _db, org_id: captured.append(org_id) or {"listed": 1})

    # Nothing new: stories only.
    out = sync.sync_instagram_all_orgs(db)
    assert org.id not in synced and org.id in captured and out["new_post_syncs"] == 0

    # An older post the sync never stored does not trigger a sync.
    listed.append({"id": "older", "timestamp": "2026-12-01T09:00:00+0000"})
    captured.clear()
    sync.sync_instagram_all_orgs(db)
    assert org.id not in synced and org.id in captured

    # A new post: the org syncs at once (that sync reads stories itself).
    listed.insert(0, {"id": "new1", "timestamp": "2026-12-17T08:00:00+0000"})
    captured.clear()
    out = sync.sync_instagram_all_orgs(db)
    assert synced.count(org.id) == 1 and org.id not in captured and out["new_post_syncs"] >= 1


@pg
def test_all_orgs_job_skips_while_another_pass_runs(db, monkeypatch):
    from sqlalchemy import create_engine, text

    from app.services import instagram_sync_service as sync

    import app.db.session as session_mod

    other = create_engine(db.get_bind().engine.url)
    monkeypatch.setattr(session_mod, "SessionLocal", lambda: db)
    monkeypatch.setattr(db, "close", lambda: None)
    monkeypatch.setattr(sync, "sync_instagram_all_orgs", lambda _db: {"ran": True})
    with other.connect() as holder:
        holder.execute(text("select pg_advisory_lock(:k)"), {"k": sync._ALL_ORGS_LOCK_KEY})
        assert sync.sync_instagram_all_orgs_job() == {"skipped": True, "reason": "job_already_running"}
        holder.execute(text("select pg_advisory_unlock(:k)"), {"k": sync._ALL_ORGS_LOCK_KEY})
    other.dispose()
    assert sync.sync_instagram_all_orgs_job() == {"ran": True}
    assert sync.sync_instagram_all_orgs_job() == {"ran": True}  # lock released after each pass


def test_story_attribution_keeps_withheld_replies_unknown_and_skips_the_partial_week(db, monkeypatch):
    """Meta withholds reply counts under 5: those frames are unknown, not zero replies, and
    the reply correlation is not drawn from them. The week capture began mid-week is shown
    but left out of the correlation."""
    from datetime import date

    from app.services import content_attribution as ca

    org = _org_with(db, login_scope=LOGIN_SCOPE)
    # Capture began Wed 2026-11-04. Replies: one read (6), two withheld (None).
    for i, (day, replies) in enumerate([(4, 6), (5, None), (11, None)]):
        s = InstagramStory(org_id=org.id, ig_media_id=f"88{i}", posted_at=datetime(2026, 11, day, 15),
                           views=100, replies=replies, insights_status="ok")
        db.add(s)
        db.flush()
        s.created_at = datetime(2026, 11, 4, 12)
    db.flush()
    monkeypatch.setattr(ca, "_organic_clients_and_cash", lambda *a: ({}, {}))

    out = svc.build_story_attribution(db, org.id, start_date=date(2026, 10, 1), end_date=date(2026, 11, 22),
                                      today=date(2026, 12, 17))
    weeks = {w["week_start"]: w for w in out["weeks"]}
    first = weeks[date(2026, 11, 2)]
    assert first["partial_capture"] is True and first["before_capture"] is False
    assert first["story_replies"] == 6 and first["story_replies_unknown"] == 1
    assert weeks[date(2026, 11, 9)]["partial_capture"] is False
    assert out["totals"]["story_replies"] == 6 and out["totals"]["story_replies_unknown"] == 2
    # Two full weeks measured (9th, 16th), not three: the partial week is out.
    assert out["lag"]["weeks_measured"] == 2
    assert out["lag"]["story_replies"] is None and out["lag"]["story_replies_withheld"] is True


@pg
def test_fresh_story_capture_waits_for_a_running_sync_of_that_org(db, monkeypatch):
    from sqlalchemy import create_engine, text

    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.services import instagram_sync_service as sync
    import app.services.instagram_story_service as story_svc

    org = _org_with(db, login_scope=LOGIN_SCOPE)
    tok = db.query(OAuthToken).filter_by(org_id=org.id, provider=OAuthProvider.INSTAGRAM_DM).one()
    tok.last_sync_at = datetime.utcnow()
    db.flush()
    monkeypatch.setattr(sync, "has_new_posts", lambda *a, **k: False)
    monkeypatch.setattr(sync.cc, "composio_configured", lambda *a, **k: False)
    captured = []
    monkeypatch.setattr(story_svc, "capture_stories_for_org", lambda _db, org_id: captured.append(org_id) or {"listed": 1})

    other = create_engine(db.get_bind().engine.url)
    with other.connect() as holder:
        holder.execute(text("select pg_advisory_lock(:k)"), {"k": sync._sync_lock_key(org.id)})
        sync.sync_instagram_all_orgs(db)
        assert org.id not in captured  # a manual sync holds the org: no colliding capture
        holder.execute(text("select pg_advisory_unlock(:k)"), {"k": sync._sync_lock_key(org.id)})
    other.dispose()
    sync.sync_instagram_all_orgs(db)
    assert org.id in captured


def test_fresh_orgs_rotate_so_none_is_always_cut_off(db, monkeypatch):
    """Story reads don't move last_sync_at, so the up-to-date orgs rotate each pass: when the
    time budget runs out, a different org is skipped each time."""
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.services import instagram_sync_service as sync
    import app.services.instagram_story_service as story_svc

    orgs = [_org_with(db, login_scope=LOGIN_SCOPE) for _ in range(3)]
    for o in orgs:
        db.query(OAuthToken).filter_by(org_id=o.id, provider=OAuthProvider.INSTAGRAM_DM).one().last_sync_at = datetime.utcnow()
    db.flush()
    ids = {o.id for o in orgs}
    monkeypatch.setattr(sync, "has_new_posts", lambda *a, **k: False)
    monkeypatch.setattr(sync.cc, "composio_configured", lambda *a, **k: False)
    order = []
    monkeypatch.setattr(story_svc, "capture_stories_for_org",
                        lambda _db, org_id: (order.append(org_id) if org_id in ids else None) or {})
    firsts = set()
    clock = [0.0]
    monkeypatch.setattr(sync.time, "time", lambda: clock[0])
    for p in range(12):  # twelve 15-minute passes
        clock[0] = p * 900.0
        order.clear()
        sync.sync_instagram_all_orgs(db)
        firsts.add(order[0])
    assert firsts == ids

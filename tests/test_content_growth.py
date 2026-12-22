"""Organic gallery, per-post growth evidence, the Jev growth read and new-post transcription
(content_growth.py, content_growth_jev.py, instagram_transcript_service.auto_transcribe_new_posts).

Pure parts always run; the end-to-end part runs when TEST_POSTGRES_URL is set and rolls
back everything it writes.
"""
import os
import uuid
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from app.services import content_growth as cg
from app.services import content_growth_jev as cgj
from app.services.typesafe_client import JevAnswer, JevResult

# ----- pure ---------------------------------------------------------------------------------


def test_tier_size_is_a_fifth_at_least_five_never_over_half():
    assert cg.tier_size(0) == 0 and cg.tier_size(1) == 0
    assert cg.tier_size(3) == 1
    assert cg.tier_size(10) == 5
    assert cg.tier_size(40) == 8
    assert cg.tier_size(100) == 20


def test_follower_gain_and_typical_gain():
    d0 = date(2026, 11, 1)
    followers = {d0 + timedelta(days=i): 1000 + 5 * i for i in range(20)}
    day = d0 + timedelta(days=5)
    assert cg.follower_gain(followers, day) == 5 * (cg.FOLLOW_WINDOW_DAYS + 1)
    assert cg.follower_gain(followers, d0) is None  # no snapshot the day before
    assert cg.typical_gain(followers) == 20.0
    assert cg.typical_gain({d0: 1, d0 + timedelta(days=4): 2}) is None  # too few spans


def test_rule_read_follower_spike():
    assert cg.rule_read({"follower_gain": 5, "typical_follower_gain": 4})["drove_growth"] is False
    assert cg.rule_read({})["drove_growth"] is False
    spike = cg.rule_read({"follower_gain": 60, "typical_follower_gain": 20})
    assert spike["drove_growth"] is True and spike["source"] == "rules"
    # Big absolute gain but normal for the account: not a spike.
    assert cg.rule_read({"follower_gain": 30, "typical_follower_gain": 25})["drove_growth"] is False
    # Under the floor even with no baseline.
    assert cg.rule_read({"follower_gain": 4, "typical_follower_gain": None})["drove_growth"] is False


# ----- Jev read ----------------------------------------------------------------------------

EV = {
    "follower_gain": 40,
    "typical_follower_gain": 12.0,
    "organic_clients_after": 2,
    "other_posts_in_window": 5,
    "client_window_complete": True,
    "typical_views": 900,
    "typical_reach": 700,
}


def _post(**kw):
    d = dict(
        id=uuid.uuid4(), org_id=uuid.uuid4(), transcript="Stop chasing leads. Here is the system I use.",
        caption="Comment SYSTEM", posted_at=datetime(2026, 11, 2, 15), format_bucket="reel", media_type="VIDEO",
        views=4000, reach=3000, saved=50, shares=20, comments=12, likes=300, meta={},
    )
    d.update(kw)
    return SimpleNamespace(**d)


def _result(p=0.9, conf=0.8, role="sales"):
    return JevResult(
        answers={"contributed": JevAnswer("noul", p, conf, {}), "role": JevAnswer("choice", role, 0.7, {})},
        model="jev-1.13.0",
        input_tokens=200,
    )


def test_state_has_post_and_evidence_and_needs_a_transcript():
    state = cgj.build_state(_post(), EV)
    assert "Stop chasing leads" in state and "Comment SYSTEM" in state
    assert "onboarding survey" not in state and "3 days after posting: 40" in state
    assert "within 14 days after: 2" in state and "not over yet" not in state
    assert cgj.build_state(_post(transcript=""), EV) == ""
    assert "not over yet" in cgj.build_state(_post(), {**EV, "client_window_complete": False})


def test_off_sends_nothing():
    with patch.object(cgj, "mode", return_value="off"), patch("app.services.typesafe_client.ask") as ask:
        assert cgj.refresh_post(None, _post(), EV, rule_decision=True) is False
    ask.assert_not_called()


def test_worker_asks_once_per_state_and_read_uses_the_answer():
    p = _post()
    with patch.object(cgj, "mode", return_value="on"), patch("app.services.typesafe_client.ask", return_value=_result()) as ask:
        assert cgj.refresh_post(None, p, EV, rule_decision=False) is True
        assert cgj.refresh_post(None, p, EV, rule_decision=False) is False  # unchanged state
        assert ask.call_count == 1
        kw = ask.call_args.kwargs
        assert kw["feature"] == "content_growth" and kw["question_set_version"] == "content-growth-v1"
        assert set(ask.call_args.args[1]) == {"contributed", "role"}
        cgj.refresh_post(None, p, {**EV, "organic_clients_after": 3}, rule_decision=True)  # new evidence
        assert ask.call_count == 2
    assert cgj.stored_read(p) == {"drove_growth": True, "probability": 0.9, "role": "sales"}


def test_unchanged_post_is_rechecked_weekly_not_every_pass():
    p = _post()
    now = datetime(2026, 12, 1)
    assert cgj.due(p, now) is True  # never asked
    with patch.object(cgj, "mode", return_value="on"), patch("app.services.typesafe_client.ask", return_value=_result()):
        cgj.refresh_post(None, p, EV, rule_decision=False)
        p.meta[cgj.META_CACHE_KEY]["at"] = (now - timedelta(days=2)).isoformat()
        assert cgj.due(p, now) is False
        assert cgj.due(p, now + timedelta(days=6)) is True
        assert cgj.refresh_post(None, p, EV, rule_decision=False) is False  # same state: no ask
    assert cgj.due(p, datetime.utcnow() + timedelta(days=1)) is False  # the check was recorded


def test_low_confidence_means_no_jev_decision():
    p = _post()
    with patch.object(cgj, "mode", return_value="on"), patch("app.services.typesafe_client.ask", return_value=_result(p=0.6, conf=0.2)):
        cgj.refresh_post(None, p, EV, rule_decision=False)
    assert cgj.stored_read(p) is None
    assert cgj.stored_read(_post(meta=None)) is None


def test_shadow_records_next_to_the_rule():
    db = MagicMock()
    p = _post()
    with patch.object(cgj, "mode", return_value="shadow"), \
            patch("app.services.typesafe_client.ask", return_value=_result(p=0.1, conf=0.8)):
        assert cgj.refresh_post(db, p, EV, rule_decision=True) is True
    row = db.add.call_args[0][0]
    assert row.feature == "content_growth" and row.subject_type == "instagram_media"
    assert row.llm_json == {"rule_decision": True}
    assert row.jev_json["decision"] is False and "state" not in row.jev_json


def test_growth_read_prefers_confident_jev_only_in_mode_on():
    p = _post()
    with patch.object(cgj, "mode", return_value="on"), patch("app.services.typesafe_client.ask", return_value=_result(p=0.05, conf=0.9, role="none")):
        cgj.refresh_post(None, p, EV, rule_decision=True)
    ev = {p.id: EV}
    with patch.object(cgj, "mode", return_value="shadow"):
        assert cg.growth_reads(None, p.org_id, [p], ev)[p.id]["source"] == "rules"
    with patch.object(cgj, "mode", return_value="on"):
        read = cg.growth_reads(None, p.org_id, [p], ev)[p.id]
    assert read["source"] == "jev" and read["drove_growth"] is False and read["role"] == "none"
    assert read["evidence"] == EV and read["reasons"]  # rule reasons stay visible next to Jev's call


# ----- end to end --------------------------------------------------------------------------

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

    o = Organization(id=uuid.uuid4(), name=f"cg-test-{uuid.uuid4().hex[:6]}", timezone="UTC")
    db.add(o)
    db.flush()
    return o


def _follower_spike(db, org, day):
    """Follower snapshots around `day` showing +100 in the 3 days after it (no snapshots
    elsewhere, so no other post gets a gain)."""
    from app.models.instagram_account_snapshot import InstagramAccountSnapshot

    db.add(InstagramAccountSnapshot(org_id=org.id, snapshot_date=day - timedelta(days=1), followers_count=1000))
    db.add(InstagramAccountSnapshot(org_id=org.id, snapshot_date=day + timedelta(days=cg.FOLLOW_WINDOW_DAYS), followers_count=1100))
    db.flush()


def _media(db, org, when, eng, *, views=2000, media_type="VIDEO", product="REELS", transcript=None, url="https://cdn.example.test/v.mp4"):
    from app.models.instagram_media import InstagramMedia

    m = InstagramMedia(
        id=uuid.uuid4(), org_id=org.id, ig_media_id=uuid.uuid4().hex[:16], posted_at=when, views=views,
        reach=views, likes=int(views * eng / 100), engagement_rate_pct=eng, metrics_settled=True,
        media_type=media_type, media_product_type=product, format_bucket="reel", media_url=url,
        transcript=transcript, transcript_status="ok" if transcript else "unavailable",
    )
    db.add(m)
    return m


@pg
def test_gallery_lists_every_post_with_tiers_and_growth(db):
    org = _org(db)
    now = datetime.utcnow()
    posts = [_media(db, org, now - timedelta(days=2 + i), eng=1.0 + i, transcript="hi" if i % 3 == 0 else None) for i in range(12)]
    story = _media(db, org, now - timedelta(days=1), eng=50.0, product="STORY")
    db.flush()
    _follower_spike(db, org, posts[0].posted_at.date())

    out = cg.build_gallery(db, org.id, days=30, limit=100)
    ids = [i["id"] for i in out["items"]]
    assert out["total"] == 12 and str(story.id) not in ids  # every post, stories excluded
    assert out["counts"]["top"] == 5 and out["counts"]["under"] == 5
    assert ids == [str(p.id) for p in posts]  # newest first
    by_id = {i["id"]: i for i in out["items"]}
    assert by_id[str(posts[11].id)]["tier"] == "top" and by_id[str(posts[11].id)]["rank"] == 1
    assert by_id[str(posts[0].id)]["tier"] == "under"
    assert by_id[str(posts[0].id)]["growth"]["drove_growth"] is True  # follower spike after it
    assert out["counts"]["growth"] == 1 and out["counts"]["transcribed"] == 4
    assert by_id[str(posts[0].id)]["transcript"] == "hi"  # page transcripts load for the copy button
    assert by_id[str(posts[1].id)]["transcript"] is None

    best = cg.build_gallery(db, org.id, days=30, sort="best", tier="top", limit=3)
    assert [i["rank"] for i in best["items"]] == [1, 2, 3] and best["total"] == 5
    assert cg.build_gallery(db, org.id, days=30, tier="growth")["total"] == 1
    page2 = cg.build_gallery(db, org.id, days=30, offset=10, limit=10)
    assert len(page2["items"]) == 2


@pg
def test_new_videos_are_transcribed_once_and_old_ones_wait(db):
    from app.services import instagram_transcript_service as its

    org = _org(db)
    now = datetime.utcnow()
    fresh = _media(db, org, now - timedelta(days=1), eng=2.0)
    _media(db, org, now - timedelta(days=30), eng=2.0)  # old: on demand only
    _media(db, org, now - timedelta(days=2), eng=2.0, media_type="IMAGE", product="FEED")  # nothing to hear
    db.flush()

    tried = []

    def fake(db_, org_id, media_id):
        tried.append(media_id)
        row = db_.get(type(fresh), media_id)
        row.transcribed_at = datetime.utcnow()
        row.transcript, row.transcript_status = "new reel", "ok"
        db_.flush()
        return row

    started = datetime.utcnow()
    with patch.object(its, "transcribe_media", side_effect=fake):
        assert its.auto_transcribe_new_posts(db, org.id) == 1
        assert its.auto_transcribe_new_posts(db, org.id) == 0  # tried once
    assert tried == [fresh.id]
    # The sync queues a Messaging Matrix refresh only for real new transcripts.
    assert its.new_transcripts_since(db, org.id, started) == 1
    assert its.new_transcripts_since(db, org.id, datetime.utcnow() + timedelta(minutes=1)) == 0


@pg
def test_matrix_angle_detail_shows_which_posts_drove_growth(db):
    from app.models.messaging_angle import SOURCE_INSTAGRAM, MessagingAngle, MessagingAngleSource
    from app.services import messaging_matrix_service as mm

    org = _org(db)
    now = datetime.utcnow()
    named = _media(db, org, now - timedelta(days=20), eng=3.0, transcript="a")
    plain = _media(db, org, now - timedelta(days=21), eng=3.0, transcript="b")
    angle = MessagingAngle(id=uuid.uuid4(), org_id=org.id, name="Lead systems", status="active")
    db.add(angle)
    db.flush()
    for m in (named, plain):
        db.add(MessagingAngleSource(org_id=org.id, angle_id=angle.id, source_type=SOURCE_INSTAGRAM, source_id=m.id, item_score=50.0))
    db.flush()
    _follower_spike(db, org, named.posted_at.date())

    out = mm.angle_detail(db, org.id, angle.id)
    flags = {s["source_id"]: s["drove_growth"] for s in out["sources"]}
    assert flags == {str(named.id): True, str(plain.id): False}
    assert out["growth_posts"] == 1


@pg
def test_worker_pass_asks_due_posts_once(db):
    org = _org(db)
    now = datetime.utcnow()
    settled = _media(db, org, now - timedelta(days=10), eng=3.0, transcript="Here is how I got 40 clients")
    _media(db, org, now - timedelta(days=2), eng=3.0, transcript="too new to judge")
    _media(db, org, now - timedelta(days=12), eng=3.0)  # no transcript
    db.flush()
    with patch.object(cgj, "mode", return_value="on"), patch("app.services.typesafe_client.ask", return_value=_result()) as ask, \
            patch.object(db, "commit", db.flush):
        assert cgj.refresh_content_growth_all_orgs(db) >= 1
        mine = [c for c in ask.call_args_list if c.kwargs["org_id"] == org.id]
        assert len(mine) == 1 and "40 clients" in mine[0].args[0]
        assert "typical post in the 90 days before" in mine[0].args[0]
        before = ask.call_count
        cgj.refresh_content_growth_all_orgs(db)
        assert ask.call_count == before  # not due again for a week
    assert cgj.stored_read(settled)["drove_growth"] is True

"""Scheduled Messaging Matrix refresh (messaging_matrix_service.queue_scheduled_refreshes)."""
import os
import uuid
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest

from app.services import messaging_matrix_service as mm

A, B, C = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()


@pytest.fixture(autouse=True)
def no_redis():
    mm._local_daily.clear()
    mm._local_status.clear()
    with patch.object(mm, "_redis", return_value=None):
        yield
    mm._local_daily.clear()
    mm._local_status.clear()


def _run(now, *, orgs=(A, B, C), access=(A, B), interval=86400):
    with patch.object(mm, "orgs_with_matrix_content", return_value=list(orgs)), \
            patch.object(mm, "org_has_matrix_access", side_effect=lambda db, o: o in access), \
            patch("app.long_jobs.schedule_background_work") as sched, \
            patch("app.core.config.settings.MESSAGING_MATRIX_REFRESH_INTERVAL_SEC", interval):
        n = mm.queue_scheduled_refreshes(MagicMock(), now=now)
    return n, [c.args[2] for c in sched.call_args_list]


def test_queues_each_org_with_access_once_a_day():
    t0 = datetime(2026, 12, 8, 4)
    n, queued = _run(t0)
    assert n == 2 and set(queued) == {str(A), str(B)}  # C has no matrix access
    assert mm.get_refresh_status(A)["state"] == "queued"
    mm._local_status.clear()  # the runs finished
    assert _run(t0 + timedelta(hours=1))[0] == 0  # hourly check: not due yet
    assert _run(t0 + timedelta(hours=24))[0] == 2  # next day


def test_skips_an_org_already_refreshing_without_using_its_slot():
    t0 = datetime(2026, 12, 8, 4)
    mm.mark_queued(A)  # someone pressed Refresh
    n, queued = _run(t0, access=(A,))
    assert n == 0 and queued == []
    mm._local_status.clear()
    assert _run(t0 + timedelta(hours=1), access=(A,))[0] == 1  # picked up next hour


def test_cap_spreads_orgs_over_later_hours():
    t0 = datetime(2026, 12, 8, 4)
    orgs = [uuid.uuid4() for _ in range(5)]
    with patch("app.core.config.settings.MESSAGING_MATRIX_REFRESH_MAX_PER_CHECK", 2):
        first = _run(t0, orgs=orgs, access=orgs)[1]
        mm._local_status.clear()
        second = _run(t0 + timedelta(hours=1), orgs=orgs, access=orgs)[1]
        mm._local_status.clear()
        third = _run(t0 + timedelta(hours=2), orgs=orgs, access=orgs)[1]
    assert len(first) == 2 and len(second) == 2 and len(third) == 1
    assert len(set(first + second + third)) == 5  # each org once


def test_interval_zero_turns_it_off():
    assert _run(datetime(2026, 12, 8), interval=0) == (0, [])


def test_one_org_failing_does_not_stop_the_rest():
    with patch.object(mm, "orgs_with_matrix_content", return_value=[A, B]), \
            patch.object(mm, "org_has_matrix_access", side_effect=[RuntimeError("db"), True]), \
            patch("app.long_jobs.schedule_background_work") as sched:
        assert mm.queue_scheduled_refreshes(MagicMock(), now=datetime(2026, 12, 8)) == 1
    assert sched.call_args.args[2] == str(B)


def test_redis_claim_is_shared_across_workers():
    r = MagicMock()
    r.set.side_effect = [True, False]
    with patch.object(mm, "_redis", return_value=r):
        now = datetime(2026, 12, 8)
        assert mm._claim_scheduled(A, 86400, now) is True
        assert mm._claim_scheduled(A, 86400, now) is False  # another worker got it
    first = r.set.call_args_list[0]
    assert first.args[0] == f"mm:scheduled:{A}" and first.kwargs["nx"] is True


# ----- org scan (Postgres) -------------------------------------------------------------------

PG_URL = os.environ.get("TEST_POSTGRES_URL")


@pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")
def test_org_scan_finds_transcribed_posts_and_ads():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from app.models.instagram_media import InstagramMedia
    from app.models.organization import Organization

    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    db = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    try:
        orgs = [Organization(id=uuid.uuid4(), name=f"mm-sched-{i}", timezone="UTC") for i in range(3)]
        db.add_all(orgs)
        db.flush()
        now = datetime.utcnow()
        db.add(InstagramMedia(org_id=orgs[0].id, ig_media_id="a1", posted_at=now - timedelta(days=3),
                              transcript="hi", transcript_status="ok"))
        db.add(InstagramMedia(org_id=orgs[1].id, ig_media_id="b1", posted_at=now - timedelta(days=3)))  # no transcript
        db.add(InstagramMedia(org_id=orgs[2].id, ig_media_id="c1", posted_at=now - timedelta(days=400),
                              transcript="old", transcript_status="ok"))  # outside the window
        db.flush()
        found = set(mm.orgs_with_matrix_content(db))
        assert orgs[0].id in found and orgs[1].id not in found and orgs[2].id not in found
    finally:
        db.close()
        outer.rollback()
        conn.close()
        engine.dispose()


# ----- LLM client token limit ----------------------------------------------------------------


def test_openai_requests_use_max_completion_tokens():
    """GPT-5 models reject max_tokens with a 400; that broke matrix tagging, the content
    angle map and call library scoring in prod."""
    from app.services import llm_client

    sent = {}

    def fake_post(fn, timeout):
        # _post_with_retries returns the decoded JSON body.
        client = MagicMock()
        fn(client)
        sent.update(client.post.call_args.kwargs["json"])
        return {"choices": [{"message": {"content": '{"ok": true}'}, "finish_reason": "stop"}], "usage": {}}

    with patch.object(llm_client, "_post_with_retries", side_effect=fake_post):
        parsed, _ = llm_client._openai_chat_json("k", "sys", "user", 0.2, 30.0, model="gpt-5.4-mini", max_tokens=500)
    assert parsed == {"ok": True}
    assert sent["max_completion_tokens"] == 500 and "max_tokens" not in sent
    sent.clear()
    with patch.object(llm_client, "_post_with_retries", side_effect=fake_post):
        llm_client._openai_chat_json("k", "sys", "user", 0.2, 30.0, model="gpt-5.4-mini")
    assert "max_completion_tokens" not in sent and "max_tokens" not in sent

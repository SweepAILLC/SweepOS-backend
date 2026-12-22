"""DM sales signals mining job: which threads are due, what one mining stores, the caps,
and the hourly queue. The LLM, the caps and the lock are faked; nothing leaves the test."""
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from app.services import dm_sales_signal_prompt as P
from app.services import dm_sales_signal_service as S
from tests.test_instagram_dm_ingest import IG, _encryption_key, _org, db, pg  # noqa: F401  (fixtures)

NOW = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)


def test_fair_share(monkeypatch):
    monkeypatch.setattr(S.settings, "DM_SIGNALS_MAX_THREADS_PER_HOUR", 120)
    assert S.fair_share(0) == 0
    assert S.fair_share(1) == 120
    assert S.fair_share(7) == 17  # rounded down: 7 x 17 <= 120
    assert S.fair_share(500) == 1


@pytest.fixture
def fakes(monkeypatch):
    """Enabled, a model that answers from `fakes.answer`, in-memory caps and lock."""
    from app.services import dm_copilot_thread as copilot
    from app.services import llm_client

    class F:
        answer = None
        calls = []
        counters = {}
        caps = {}
        fail = False

    F.fail = False

    def chat_json(system, user, **kw):
        F.calls.append({"system": system, "user": user, **kw})
        if F.fail:
            raise TimeoutError("slow")
        return F.answer

    def take(key, cap, window):
        F.counters[key] = F.counters.get(key, 0) + 1
        limit = F.caps.get(key.split(":")[0])
        return limit is None or F.counters[key] <= limit

    monkeypatch.setattr(S.settings, "DM_SIGNALS_ENABLED", True)
    monkeypatch.setattr(S.settings, "DM_SIGNALS_SETTLE_HOURS", 6)
    monkeypatch.setattr(S.settings, "DM_STALL_HOURS", 24)
    monkeypatch.setattr(llm_client, "llm_available", lambda: True)
    monkeypatch.setattr(llm_client, "chat_json", chat_json)
    monkeypatch.setattr(S, "_take", take)
    monkeypatch.setattr(copilot, "_redis", lambda: None)
    F.calls = []
    F.counters = {}
    F.caps = {}
    return F


def _thread(db, org, events, *, is_lead=True, client_id=None, username="sam.fit", account=None):
    """events: (direction, hours_ago, text). The thread came in on `account`, by default the
    Instagram account the org has connected."""
    from app.core.encryption import encrypt_token
    from app.models.instagram_conversation import InstagramConversation
    from app.models.instagram_dm_event import InstagramDmEvent
    from app.models.oauth_token import OAuthProvider, OAuthToken

    if account is None:
        token = db.query(OAuthToken).filter(
            OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM
        ).first()
        account = token.account_id if token else None

    times = [NOW - timedelta(hours=h) for _, h, _ in events]
    inbound = [t for (d, _, _), t in zip(events, times) if d == "inbound"]
    conv = InstagramConversation(org_id=org.id, ig_thread_id=f"ms-{uuid.uuid4().hex[:8]}", is_lead=is_lead,
                                 client_id=client_id, participant_username=username, ig_account_id=account,
                                 last_message_at=max(times), last_inbound_at=max(inbound) if inbound else None)
    db.add(conv)
    db.flush()
    for (direction, _, body), t in zip(events, times):
        db.add(InstagramDmEvent(org_id=org.id, conversation_id=conv.id, direction=direction,
                                sent_by="lead" if direction == "inbound" else "business", sent_at=t,
                                text_encrypted=encrypt_token(body), raw_ig_message_id=f"m-{uuid.uuid4().hex}"))
    db.flush()
    return conv


STALLED = [
    ("outbound", 60, "hey, what are you working on?"),
    ("inbound", 55, "Does this work if I only have 2k followers?"),
    ("outbound", 30, "here's the VSL link, tell me what you think"),
]
ANSWER = {
    "questions": [{"label": "Does it work with a small following?", "quote": "only have 2k followers",
                   "evidence": "m2", "confidence": 0.9}],
    "objections": [],
    "stall": {"description": "We sent the VSL link and asked for thoughts", "stall_point": "after we send the VSL link"},
    "confidence": 0.9,
}


@pg
def test_candidate_threads_rules(db, fakes):
    org = _org(db)
    due = _thread(db, org, STALLED)
    _thread(db, org, [("inbound", 50, "hi"), ("outbound", 2, "hey!")])  # not settled
    _thread(db, org, STALLED, is_lead=False)
    _thread(db, org, [("outbound", 50, "cold opener")])  # lead never wrote
    other = _org(db, ig_account="17841400000000002")
    _thread(db, other, STALLED)
    assert S.candidate_threads(db, org.id, now=NOW) == [due.id]


@pg
def test_mined_threads_come_back_only_when_something_changed(db, fakes):
    from app.models.dm_sales_signals import InstagramConversationSignal
    from app.services import dm_copilot_thread as copilot

    org = _org(db)
    conv = _thread(db, org, [("inbound", 20, "can I pay monthly?"), ("outbound", 10, "yes!")])
    newest = copilot.newest_event_id(db, conv)
    row = InstagramConversationSignal(org_id=org.id, conversation_id=conv.id, last_event_id=newest,
                                      prompt_version=P.PROMPT_VERSION, mined_at=NOW - timedelta(hours=3))
    db.add(row)
    db.flush()
    assert S.candidate_threads(db, org.id, now=NOW) == []  # unchanged
    # Crossing the 24 h stall line brings it back once.
    later = NOW + timedelta(hours=15)
    assert S.candidate_threads(db, org.id, now=later) == [conv.id]
    row.mined_at = later
    db.flush()
    assert S.candidate_threads(db, org.id, now=later + timedelta(hours=1)) == []
    # A new prompt version brings it back.
    row.prompt_version = "v0.9"
    db.flush()
    assert S.candidate_threads(db, org.id, now=later + timedelta(hours=1)) == [conv.id]


@pg
def test_mine_thread_stores_encrypted_signals_with_copilot_context(db, fakes):
    from app.models.dm_copilot import InstagramConversationInsight
    from app.services import dm_copilot_thread as copilot

    org = _org(db)
    conv = _thread(db, org, STALLED)
    newest = copilot.newest_event_id(db, conv)
    db.add(InstagramConversationInsight(
        org_id=org.id, conversation_id=conv.id, last_event_id=newest,
        analysis_encrypted=copilot._encrypt({"summary": ["Wants clients from IG", "Asked about small accounts"]}),
        stage_flags={"unaware": True, "problem": True, "solution": False, "product": False}))
    db.flush()
    fakes.answer = ANSWER

    row = S.mine_thread(db, conv, now=NOW)
    call = fakes.calls[0]
    assert call["feature"] == P.FEATURE and call["prompt_version"] == P.PROMPT_VERSION and call["org_id"] == org.id
    assert "Wants clients from IG Asked about small accounts" in call["user"]
    assert "<state>stalled</state>" in call["user"]
    assert row.last_event_id == newest and row.prompt_version == P.PROMPT_VERSION
    assert row.stalled_stage == "problem"  # furthest met copilot stage
    assert row.stall_point_key and len(row.stall_point_key) == 24
    assert "followers" not in (row.signals_encrypted or "")  # encrypted at rest
    data = S.read_signals(row)
    assert data["questions"][0]["label"] == "Does it work with a small following?"
    assert data["stall"]["stall_point_label"] == "after we send the VSL link"
    assert row.tokens_in > 0 and row.tokens_out > 0
    assert row.theme_keys == [data["questions"][0]["key"]]  # the DM theme was written


@pg
def test_stale_copilot_summary_is_ignored_and_stage_falls_back_to_card(db, fakes):
    from app.models.client import Client, LifecycleState
    from app.models.dm_copilot import InstagramConversationInsight
    from app.services import dm_copilot_thread as copilot

    org = _org(db)
    client = Client(org_id=org.id, first_name="L", last_name="X", lifecycle_state=LifecycleState.ENGAGED)
    db.add(client)
    db.flush()
    conv = _thread(db, org, STALLED, client_id=client.id)
    db.add(InstagramConversationInsight(org_id=org.id, conversation_id=conv.id, last_event_id=uuid.uuid4(),
                                        analysis_encrypted=copilot._encrypt({"summary": ["OLD SUMMARY"]}),
                                        stage_flags={"unaware": True}))
    db.flush()
    fakes.answer = ANSWER
    row = S.mine_thread(db, conv, now=NOW)
    assert "OLD SUMMARY" not in fakes.calls[0]["user"]
    assert row.stalled_stage == "engaged_lead"


@pg
def test_not_stalled_thread_stores_no_stall(db, fakes):
    org = _org(db)
    conv = _thread(db, org, [("outbound", 30, "hey"), ("inbound", 10, "Does this work if I only have 2k followers?")])
    fakes.answer = ANSWER
    row = S.mine_thread(db, conv, now=NOW)
    assert row.stall_point_key is None and row.stalled_stage is None
    assert S.read_signals(row)["stall"] is None


@pg
def test_mine_org_respects_flag_caps_and_failures(db, fakes, monkeypatch):
    org = _org(db)
    for _ in range(3):
        _thread(db, org, STALLED)
    fakes.answer = ANSWER

    monkeypatch.setattr(S.settings, "DM_SIGNALS_ENABLED", False)
    assert S.mine_org(db, org.id, limit=10, now=NOW) == {"mined": 0, "skipped": 0, "failed": 0}
    monkeypatch.setattr(S.settings, "DM_SIGNALS_ENABLED", True)

    fakes.caps = {"dm_signals_hour": 1}
    assert S.mine_org(db, org.id, limit=10, now=NOW)["mined"] == 1  # global hour spent after one

    fakes.counters, fakes.caps = {}, {"dm_signals_day": 1}
    out = S.mine_org(db, org.id, limit=10, now=NOW)
    assert out["mined"] == 1 and out["skipped"] == 1  # second hits the daily cap and stops

    fakes.counters, fakes.caps, fakes.fail = {}, {}, True
    out = S.mine_org(db, org.id, limit=10, now=NOW)
    assert out["mined"] == 0 and out["skipped"] == 1
    assert S.candidate_threads(db, org.id, now=NOW) == []  # a failure waits before the retry
    assert len(S.candidate_threads(db, org.id, now=NOW + S.RETRY_AFTER + timedelta(minutes=1))) == 1


@pg
def test_queue_hourly(db, fakes, monkeypatch):
    import app.long_jobs as long_jobs

    a = _org(db)
    b = _org(db, ig_account="17841400000000002")
    queued = []
    monkeypatch.setattr(long_jobs, "schedule_background_work", lambda fn, bt, *args, **kw: queued.append(args))
    monkeypatch.setattr(S.settings, "DM_SIGNALS_MAX_THREADS_PER_HOUR", 10)
    monkeypatch.setattr(S, "orgs_with_threads", lambda db, now=None: [a.id, b.id])
    assert S.queue_hourly(db, now=NOW) == 2
    assert sorted(queued) == sorted([(str(a.id), 5), (str(b.id), 5)])

    monkeypatch.setattr(S.settings, "DM_SIGNALS_ENABLED", False)
    assert S.queue_hourly(db, now=NOW) == 0


@pg
def test_revived_thread_keeps_where_and_when_it_stalled(db, fakes):
    from app.core.encryption import encrypt_token
    from app.models.instagram_dm_event import InstagramDmEvent

    org = _org(db)
    conv = _thread(db, org, STALLED)
    fakes.answer = ANSWER
    row = S.mine_thread(db, conv, now=NOW)
    key, stalled_at = row.stall_point_key, row.stalled_at
    assert key and stalled_at == NOW - timedelta(hours=30)

    # The lead comes back; the next mining sees no stall.
    db.add(InstagramDmEvent(org_id=org.id, conversation_id=conv.id, direction="inbound", sent_by="lead",
                            sent_at=NOW - timedelta(hours=1), text_encrypted=encrypt_token("ok watched it, price?"),
                            raw_ig_message_id=f"m-{uuid.uuid4().hex}"))
    conv.last_inbound_at = conv.last_message_at = NOW - timedelta(hours=1)
    db.flush()
    fakes.answer = {**ANSWER, "stall": None}
    row = S.mine_thread(db, conv, now=NOW)
    assert row.stall_point_key == key and row.stalled_at == stalled_at
    assert S.read_signals(row)["stall"] is None


def _mined_with_theme(db, org, fakes):
    conv = _thread(db, org, STALLED)
    fakes.answer = ANSWER
    S.mine_thread(db, conv, now=NOW)
    from app.services.dm_stall_points import recount, sync_new_points

    sync_new_points(db, org.id, now=NOW)
    recount(db, org.id, now=NOW)
    return conv


def _dm_counts(db, org):
    from app.models.dm_sales_signals import InstagramConversationSignal, OrgDmStallPoint
    from app.models.org_sales_content_theme import OrgSalesContentTheme

    return (
        db.query(InstagramConversationSignal).filter_by(org_id=org.id).count(),
        db.query(OrgSalesContentTheme).filter_by(org_id=org.id, source="dm").count(),
        db.query(OrgDmStallPoint).filter_by(org_id=org.id).count(),
    )


@pg
def test_turning_lead_off_forgets_the_thread(db, fakes):
    from app.services.instagram_dm_pipeline import set_lead

    org = _org(db)
    conv = _mined_with_theme(db, org, fakes)
    assert _dm_counts(db, org) == (1, 1, 1)
    set_lead(db, org.id, conv, False)
    assert _dm_counts(db, org) == (0, 0, 0)
    assert S.forget_thread(db, conv) is False  # nothing left


@pg
def test_meta_data_deletion_purges_dm_signals_only(db, fakes):
    from app.api.instagram_dm_webhooks import delete_account_data
    from app.models.org_sales_content_theme import OrgSalesContentTheme

    org = _org(db)
    _mined_with_theme(db, org, fakes)
    db.add(OrgSalesContentTheme(org_id=org.id, theme_key="call1", source="check_in", label="from a call",
                                occurrence_count=1, distinct_client_count=1, contributing_client_ids=[], sample_quotes=[],
                                first_seen_at=NOW, last_seen_at=NOW))
    db.flush()
    delete_account_data(db, IG)
    assert _dm_counts(db, org) == (0, 0, 0)
    assert db.query(OrgSalesContentTheme).filter_by(org_id=org.id, source="check_in").count() == 1


@pg
def test_only_connected_orgs_are_mined(db, fakes):
    from app.models.oauth_token import OAuthProvider, OAuthToken

    connected = _org(db)
    gone = _org(db, ig_account="17841400000000002")
    _thread(db, connected, STALLED)
    _thread(db, gone, STALLED)
    db.query(OAuthToken).filter(OAuthToken.org_id == gone.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).delete()
    db.flush()
    orgs = S.orgs_with_threads(db, now=NOW)
    assert connected.id in orgs and gone.id not in orgs


@pg
def test_disconnect_stops_a_queued_or_running_pass(db, fakes, monkeypatch):
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org(db)
    for _ in range(3):
        _thread(db, org, STALLED)
    fakes.answer = ANSWER
    real = S.mine_thread
    calls = []

    def mine_then_disconnect(db_, conv, **kw):
        calls.append(conv.id)
        out = real(db_, conv, **kw)
        # The org disconnects Instagram while the pass is running.
        db_.query(OAuthToken).filter(
            OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM
        ).delete()
        db_.flush()
        return out

    monkeypatch.setattr(S, "mine_thread", mine_then_disconnect)
    out = S.mine_org(db, org.id, limit=10, now=NOW)
    assert out["mined"] == 1 and len(calls) == 1  # nothing more goes to the model

    # A pass queued before the disconnect mines nothing at all.
    calls.clear()
    assert S.mine_org(db, org.id, limit=10, now=NOW) == {"mined": 0, "skipped": 0, "failed": 0}
    assert calls == []


@pg
def test_disconnect_between_the_check_and_the_model_call_sends_nothing(db, fakes, monkeypatch):
    org = _org(db)
    _thread(db, org, STALLED)
    _thread(db, org, STALLED)
    fakes.answer = ANSWER
    # mine_org's check passes; mine_thread's re-check after its commit finds the token gone.
    monkeypatch.setattr(S, "connected_account", lambda db_, org_id: None)
    out = S.mine_org(db, org.id, limit=10, now=NOW)
    assert out == {"mined": 0, "skipped": 1, "failed": 0}
    assert fakes.calls == []  # nothing went to the model


@pg
def test_disconnected_org_job_skips_the_stall_point_regroup(db, fakes, monkeypatch):
    import app.services.dm_stall_points as SP

    org = _org(db)
    built = []
    monkeypatch.setattr(SP, "build_org", lambda db_, org_id, **kw: built.append(org_id))
    monkeypatch.setattr(S, "mine_org", lambda db_, org_id, **kw: {"mined": 0, "skipped": 0, "failed": 0})
    monkeypatch.setattr("app.db.session.SessionLocal", lambda: db)
    monkeypatch.setattr(db, "close", lambda: None)

    S.mine_org_job(str(org.id))
    assert built == [org.id]  # connected: stall points regroup as before

    from app.models.oauth_token import OAuthProvider, OAuthToken

    db.query(OAuthToken).filter(OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).delete()
    db.flush()
    S.mine_org_job(str(org.id))
    assert built == [org.id]  # disconnected: no regroup call to the model


@pg
def test_booked_lead_silence_is_not_a_stall(db, fakes):
    from app.models.client import Client, LifecycleState

    org = _org(db)
    client = Client(org_id=org.id, first_name="L", last_name="X", lifecycle_state=LifecycleState.BOOKED)
    db.add(client)
    db.flush()
    conv = _thread(db, org, STALLED, client_id=client.id)
    fakes.answer = ANSWER
    row = S.mine_thread(db, conv, now=NOW)
    assert row.stall_point_key is None and row.stalled_at is None


@pg
def test_lead_turned_off_during_mining_writes_nothing(db, fakes):
    from app.models.dm_sales_signals import InstagramConversationSignal
    from app.models.org_sales_content_theme import OrgSalesContentTheme

    org = _org(db)
    conv = _thread(db, org, STALLED)

    def answer_then_toggle(system, user, **kw):
        conv.is_lead = False  # the coach flips the toggle while the model is thinking
        db.flush()
        return ANSWER

    from app.services import llm_client
    llm_client.chat_json = answer_then_toggle  # restored by monkeypatch in the fixture
    with pytest.raises(S.MiningSkipped, match="not a lead"):
        S.mine_thread(db, conv, now=NOW)
    assert db.query(InstagramConversationSignal).filter_by(conversation_id=conv.id).count() == 0
    assert db.query(OrgSalesContentTheme).filter_by(org_id=org.id, source="dm").count() == 0


@pg
def test_failing_thread_is_retried_a_few_times_then_waits(db, fakes):
    org = _org(db)
    conv = _thread(db, org, STALLED)
    fakes.fail = True
    t = NOW
    for attempt in range(1, S.MAX_FAILURES + 1):
        assert S.candidate_threads(db, org.id, now=t) == [conv.id], attempt
        with pytest.raises(S.MiningSkipped):
            S.mine_thread(db, conv, now=t)
        row = S.get_row(db, conv)
        assert row.failure_count == attempt and S.read_signals(row) is None
        assert S.candidate_threads(db, org.id, now=t + timedelta(hours=1)) == []  # not every hour
        t += S.RETRY_AFTER + timedelta(minutes=1)
    assert S.candidate_threads(db, org.id, now=t + timedelta(days=2)) == []  # gave up until a new message
    fakes.fail = False
    fakes.answer = ANSWER
    row = S.mine_thread(db, conv, now=t)
    assert row.failure_count == 0 and S.read_signals(row)["questions"]


@pg
def test_budget_errors_skip_without_counting_a_failure(db, fakes):
    from app.core.llm_exceptions import LLMBudgetExceededError
    from app.services import llm_client

    org = _org(db)
    conv = _thread(db, org, STALLED)

    def over_budget(system, user, **kw):
        raise LLMBudgetExceededError("over")

    llm_client.chat_json = over_budget  # restored by the fixture's monkeypatch
    with pytest.raises(S.MiningSkipped, match="budget"):
        S.mine_thread(db, conv, now=NOW)
    assert S.get_row(db, conv) is None
    assert S.candidate_threads(db, org.id, now=NOW) == [conv.id]


@pg
def test_booked_lead_is_not_remined_at_the_stall_line(db, fakes):
    from app.models.client import Client, LifecycleState

    org = _org(db)
    client = Client(org_id=org.id, first_name="L", last_name="X", lifecycle_state=LifecycleState.BOOKED)
    db.add(client)
    db.flush()
    conv = _thread(db, org, [("inbound", 40, "booked!"), ("outbound", 20, "see you thursday")], client_id=client.id)
    fakes.answer = {**ANSWER, "stall": None}
    S.mine_thread(db, conv, now=NOW - timedelta(hours=12))  # mined once it settled
    assert S.candidate_threads(db, org.id, now=NOW) == []  # 24 h line crossed, but it is booked


@pg
def test_one_mining_pass_per_org_at_a_time(db):
    org = _org(db)
    with S.org_mining_lock(db, org.id) as first:
        with S.org_mining_lock(db, org.id) as second:
            assert first is True and second is False
    with S.org_mining_lock(db, org.id) as again:
        assert again is True


@pg
def test_error_after_the_model_call_counts_as_a_failure(db, fakes, monkeypatch):
    org = _org(db)
    conv = _thread(db, org, STALLED)
    fakes.answer = ANSWER

    def broken_store(*a, **kw):
        raise RuntimeError("db hiccup")

    monkeypatch.setattr(S, "store", broken_store)
    monkeypatch.setattr(db, "rollback", lambda: None)  # the test session's rollback would drop the fixtures
    out = S.mine_org(db, org.id, limit=5, now=NOW)
    assert out["failed"] == 1
    assert S.get_row(db, conv).failure_count == 1
    assert S.candidate_threads(db, org.id, now=NOW + timedelta(hours=1)) == []


def _dm_theme_count(db, org):
    from app.models.org_sales_content_theme import OrgSalesContentTheme

    return db.query(OrgSalesContentTheme).filter_by(org_id=org.id, source="dm").count()


def _lead_mid(db, conv):
    from app.models.instagram_dm_event import InstagramDmEvent

    return (db.query(InstagramDmEvent.raw_ig_message_id)
            .filter_by(conversation_id=conv.id, direction="inbound").first()[0])


@pg
def test_unsent_message_takes_its_quotes_back(db, fakes):
    from app.services.instagram_dm_ingest import _wipe_deleted

    org = _org(db)
    conv = _thread(db, org, STALLED)
    fakes.answer = ANSWER
    S.mine_thread(db, conv, now=NOW)
    assert _dm_theme_count(db, org) == 1
    _wipe_deleted(db, org.id, _lead_mid(db, conv), participant_id="x", outbound=False, sent_at=NOW)
    assert S.get_row(db, conv) is None and _dm_theme_count(db, org) == 0
    assert S.candidate_threads(db, org.id, now=NOW) == [conv.id]  # re-mined from what is left


@pg
def test_edited_message_takes_its_quotes_back(db, fakes):
    from app.services.instagram_dm_ingest import _apply_edit

    org = _org(db)
    conv = _thread(db, org, STALLED)
    fakes.answer = ANSWER
    S.mine_thread(db, conv, now=NOW)
    _apply_edit(db, org.id, _lead_mid(db, conv), "never mind")
    assert S.get_row(db, conv) is None and _dm_theme_count(db, org) == 0


@pg
def test_pass_stops_at_its_time_budget(db, fakes, monkeypatch):
    org = _org(db)
    _thread(db, org, STALLED)
    fakes.answer = ANSWER
    monkeypatch.setattr(S, "PASS_BUDGET_SEC", -1)
    assert S.mine_org(db, org.id, limit=5, now=NOW) == {"mined": 0, "skipped": 0, "failed": 0}


@pg
def test_job_timeout_is_not_blamed_on_the_thread(db, fakes, monkeypatch):
    class JobTimeoutException(Exception):
        pass

    org = _org(db)
    conv = _thread(db, org, STALLED)
    fakes.answer = ANSWER

    def slow_store(*a, **kw):
        raise JobTimeoutException("1800s")

    monkeypatch.setattr(S, "store", slow_store)
    with pytest.raises(JobTimeoutException):
        S.mine_org(db, org.id, limit=5, now=NOW)
    assert S.get_row(db, conv) is None


def _api(db, user):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.api import auth, instagram_dm
    from app.api.deps import get_current_user, get_db

    app = FastAPI()
    app.include_router(auth.router, prefix="/auth")
    app.include_router(instagram_dm.router, prefix="/instagram-dm")
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


@pg
def test_rest_reads_are_org_scoped_and_keep_the_default_shape(db, fakes):
    from app.models.user import User
    from app.services import dm_stall_points as SP

    org = _org(db)
    other = _org(db, ig_account="17841400000000002")
    for o in (org, other):
        for _ in range(3):
            fakes.answer = ANSWER
            S.mine_thread(db, _thread(db, o, STALLED), now=datetime.now(timezone.utc))
        SP.sync_new_points(db, o.id)
        SP.recount(db, o.id)
    user = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test")
    db.add(user)
    db.flush()
    api = _api(db, user)

    calls = api.get("/auth/me/sales-content-themes").json()["themes"]
    assert all("source" not in t for t in calls)  # default: calls only, old shape
    dm = api.get("/auth/me/sales-content-themes?source=dm").json()["themes"]
    assert len(dm) == 1 and dm[0]["source"] == "dm" and dm[0]["distinct_client_count"] == 3
    assert api.get("/auth/me/sales-content-themes?source=bogus").status_code == 422

    points = api.get("/instagram-dm/stall-points").json()["stall_points"]
    assert len(points) == 1 and points[0]["reached_count"] == 3 and points[0]["enough_data"] is True
    assert api.get("/instagram-dm/stall-points?limit=0").status_code == 422
    assert api.get("/instagram-dm/stall-points?limit=51").status_code == 422


@pg
def test_unsend_during_the_model_call_drops_the_stale_result(db, fakes, monkeypatch):
    from app.services import llm_client

    monkeypatch.setattr(db, "rollback", lambda: None)  # the test session's rollback would drop the fixtures
    from app.services.instagram_dm_ingest import _wipe_deleted

    org = _org(db)
    conv = _thread(db, org, STALLED)
    mid = _lead_mid(db, conv)

    def answer_after_unsend(system, user, **kw):
        _wipe_deleted(db, org.id, mid, participant_id="x", outbound=False, sent_at=NOW)
        return ANSWER

    llm_client.chat_json = answer_after_unsend  # restored by the fixture's monkeypatch
    with pytest.raises(S.MiningSkipped, match="changed"):
        S.mine_thread(db, conv, now=NOW)
    assert S.get_row(db, conv) is None and _dm_theme_count(db, org) == 0
    assert S.candidate_threads(db, org.id, now=NOW) == [conv.id]


@pg
def test_follow_up_before_the_reply_still_counts_as_a_comeback(db, fakes):
    from app.core.encryption import encrypt_token
    from app.models.instagram_dm_event import InstagramDmEvent
    from app.services import dm_stall_points as SP

    org = _org(db)
    conv = _thread(db, org, STALLED)  # our VSL link went out 30 h ago
    fakes.answer = ANSWER
    first = S.mine_thread(db, conv, now=NOW)
    key, stalled_at = first.stall_point_key, first.stalled_at

    def add(direction, at, body):
        db.add(InstagramDmEvent(org_id=org.id, conversation_id=conv.id, direction=direction,
                                sent_by="lead" if direction == "inbound" else "business", sent_at=at,
                                text_encrypted=encrypt_token(body), raw_ig_message_id=f"m-{uuid.uuid4().hex}"))
        conv.last_message_at = at
        if direction == "inbound":
            conv.last_inbound_at = at
        db.flush()

    later = NOW + timedelta(hours=12)
    add("outbound", NOW - timedelta(hours=2), "just checking you saw this?")  # the nudge
    fakes.answer = {**ANSWER, "stall": None}
    row = S.mine_thread(db, conv, now=later)  # mined after the nudge, before any reply
    assert (row.stall_point_key, row.stalled_at) == (key, stalled_at)
    add("inbound", NOW + timedelta(hours=4), "yes! what does it cost?")
    S.mine_thread(db, conv, now=later + timedelta(hours=12))
    SP.sync_new_points(db, org.id, now=later)
    SP.recount(db, org.id, now=later)
    [point] = SP.list_points_payload(db, org.id)
    assert (point["reached_count"], point["stalled_count"], point["revived_count"]) == (1, 0, 1)


@pg
def test_stalled_again_without_a_usable_stall_point_stops_counting_the_old_one(db, fakes):
    """Latest stall per thread: a new stall the model could not name (low confidence) leaves
    the thread out of the older point instead of counting it there as revived."""
    org = _org(db)
    conv = _thread(db, org, STALLED)
    fakes.answer = ANSWER
    row = S.mine_thread(db, conv, now=NOW)
    assert row.stall_point_key
    later = NOW + timedelta(hours=40)
    row = S.store(db, conv, {"questions": [], "objections": [], "stall": None, "confidence": 0.4},
                  newest=row.last_event_id, stage="offer", tokens=(1, 1), now=later,
                  stalled_at=later - timedelta(hours=25))
    assert row.stall_point_key is None and row.stalled_at == later - timedelta(hours=25)
    assert "last_stall" not in S.read_signals(row)


@pg
def test_unreadable_signals_drop_the_theme_samples_on_forget(db, fakes):
    from app.models.org_sales_content_theme import OrgSalesContentTheme

    org = _org(db)
    a = _mined_with_theme(db, org, fakes)
    b = _thread(db, org, STALLED, username="other.lead")
    S.mine_thread(db, b, now=NOW)
    theme = db.query(OrgSalesContentTheme).filter_by(org_id=org.id, source="dm").first()
    assert theme.sample_quotes and theme.occurrence_count == 2
    row = S.get_row(db, a)
    row.signals_encrypted = "not-a-fernet-token"  # e.g. the key was rotated
    db.flush()
    assert S.forget_thread(db, a) is True
    db.refresh(theme)
    assert theme.occurrence_count == 1 and theme.sample_quotes == []


@pg
def test_card_name_is_redacted_from_stored_quotes(db, fakes):
    from app.models.client import Client, LifecycleState
    from app.models.org_sales_content_theme import OrgSalesContentTheme

    org = _org(db)
    client = Client(org_id=org.id, first_name="Sarahbeth", last_name="Quillon", lifecycle_state=LifecycleState.ENGAGED)
    db.add(client)
    db.flush()
    conv = _thread(db, org, [
        ("outbound", 60, "hey, what are you working on?"),
        ("inbound", 55, "I'm Sarahbeth Quillon, does this work with 2k followers?"),
        ("outbound", 30, "here's the VSL link, tell me what you think"),
    ], client_id=client.id)
    fakes.answer = {**ANSWER, "questions": [{
        "label": "Does it work with a small following?", "quote": "I'm Sarahbeth Quillon, does this work with 2k followers?",
        "evidence": "m2", "confidence": 0.9}]}
    row = S.mine_thread(db, conv, now=NOW)
    quote = S.read_signals(row)["questions"][0]["quote"]
    assert "Sarahbeth" not in quote and "Quillon" not in quote and "[name]" in quote
    theme = db.query(OrgSalesContentTheme).filter_by(org_id=org.id, source="dm").one()
    assert all("Sarahbeth" not in q and "Quillon" not in q for q in theme.sample_quotes)


def test_zero_caps_stop_mining_instead_of_removing_the_cap(monkeypatch):
    monkeypatch.setattr(S.settings, "DM_SIGNALS_MAX_THREADS_PER_HOUR", 0)
    monkeypatch.setattr(S.settings, "DM_SIGNALS_MAX_THREADS_PER_DAY_PER_ORG", 0)
    monkeypatch.setattr(S, "_take", lambda *a: True)
    assert S.take_hourly_allowance() is False
    assert S.take_daily_allowance(uuid.uuid4()) is False
    assert S.fair_share(3) == 0


@pg
def test_re_mine_over_unreadable_signals_keeps_only_the_new_quote(db, fakes):
    from app.models.org_sales_content_theme import OrgSalesContentTheme

    org = _org(db)
    conv = _mined_with_theme(db, org, fakes)
    theme = db.query(OrgSalesContentTheme).filter_by(org_id=org.id, source="dm").one()
    theme.sample_quotes = list(theme.sample_quotes) + ["an old quote from this thread"]
    row = S.get_row(db, conv)
    row.signals_encrypted = "not-a-fernet-token"
    db.flush()
    S.store(db, conv, {**S.prompt.empty_signals(), "questions": [{
        "key": theme.theme_key, "label": theme.label, "quote": "only have 2k followers",
        "message_id": str(uuid.uuid4()), "confidence": 0.9}], "confidence": 0.9},
        newest=row.last_event_id, stage=None, tokens=(1, 1), now=NOW)
    db.refresh(theme)
    assert theme.sample_quotes == ["only have 2k followers"]


@pg
def test_new_instagram_account_mines_only_its_own_threads(db, fakes):
    """The owner's rule: reconnecting with a different Instagram account never analyses the
    old account's threads again, only threads that come in on the new account."""
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org(db)
    old = _thread(db, org, STALLED)  # came in on the first account
    token = db.query(OAuthToken).filter(
        OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM
    ).one()
    token.account_id = "17841400000000099"  # reconnected with another account
    db.flush()
    assert S.candidate_threads(db, org.id, now=NOW) == []
    assert org.id not in S.orgs_with_threads(db, now=NOW)

    new = _thread(db, org, STALLED)  # arrives on the new account
    assert S.candidate_threads(db, org.id, now=NOW) == [new.id]
    assert org.id in S.orgs_with_threads(db, now=NOW)
    assert old.id not in S.candidate_threads(db, org.id, now=NOW)


@pg
def test_account_switch_during_a_pass_sends_nothing_for_the_old_thread(db, fakes):
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org(db)
    conv = _thread(db, org, STALLED)
    fakes.answer = ANSWER
    db.query(OAuthToken).filter(
        OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM
    ).update({"account_id": "17841400000000099"}, synchronize_session=False)
    db.flush()
    with pytest.raises(S.MiningSkipped, match="other account"):
        S.mine_thread(db, conv, now=NOW)
    assert fakes.calls == []


@pg
def test_threads_without_a_recorded_account_are_not_mined(db, fakes):
    org = _org(db)
    from app.models.instagram_conversation import InstagramConversation

    _thread(db, org, STALLED)

    db.query(InstagramConversation).filter(InstagramConversation.org_id == org.id).update(
        {"ig_account_id": None}, synchronize_session=False
    )
    db.flush()
    assert S.candidate_threads(db, org.id, now=NOW) == []


def _dm_outputs(db, org, *, dm=True):
    """A stored Content Studio bundle and a Matrix Recreate draft, written from DM text or not."""
    from app.models.content_studio_generation import ContentStudioGeneration
    from app.models.messaging_angle import MessagingAngle

    db.add(ContentStudioGeneration(org_id=org.id, batch_id=uuid.uuid4(),
                                   ideas_json={"version": 12, "dm_grounded": dm, "stages": []}))
    angle = MessagingAngle(org_id=org.id, name=f"angle {uuid.uuid4().hex[:6]}", status="active",
                           organic_samples=0, paid_samples=0,
                           last_draft={"channel": "organic", "hooks": ["h"], "uses_dm": dm})
    db.add(angle)
    db.flush()
    return angle


def _bundles(db, org):
    from app.models.content_studio_generation import ContentStudioGeneration

    return db.query(ContentStudioGeneration).filter_by(org_id=org.id).count()


@pg
def test_disconnect_drops_output_written_from_dms(db, fakes):
    from app.api.instagram_dm_webhooks import record_disconnect

    org = _org(db)
    angle = _dm_outputs(db, org, dm=True)
    record_disconnect(db, org.id, IG)
    db.flush()
    db.refresh(angle)
    assert _bundles(db, org) == 0 and angle.last_draft is None


@pg
def test_disconnect_keeps_output_written_from_calls_only(db, fakes):
    from app.api.instagram_dm_webhooks import record_disconnect

    org = _org(db)
    angle = _dm_outputs(db, org, dm=False)
    record_disconnect(db, org.id, IG)
    db.flush()
    db.refresh(angle)
    assert _bundles(db, org) == 1 and angle.last_draft is not None


@pg
def test_meta_data_deletion_drops_output_written_from_dms(db, fakes):
    from app.api.instagram_dm_webhooks import delete_account_data

    org = _org(db)
    _mined_with_theme(db, org, fakes)
    angle = _dm_outputs(db, org, dm=True)
    delete_account_data(db, IG)
    db.refresh(angle)
    assert _bundles(db, org) == 0 and angle.last_draft is None


@pg
def test_connecting_another_account_purges_what_the_old_one_produced(db, fakes):
    from app.api.instagram_dm_webhooks import claim_unrecorded_threads
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org(db)
    _mined_with_theme(db, org, fakes)
    _dm_outputs(db, org, dm=True)
    new_account = "17841400000000077"
    db.query(OAuthToken).filter(OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).update(
        {"account_id": new_account}, synchronize_session=False
    )
    claim_unrecorded_threads(db, org.id, new_account)
    db.flush()
    assert _dm_counts(db, org) == (0, 0, 0)
    assert _bundles(db, org) == 0


@pg
def test_reconnecting_the_same_account_keeps_its_signals(db, fakes):
    from app.api.instagram_dm_webhooks import claim_unrecorded_threads

    org = _org(db)
    _mined_with_theme(db, org, fakes)
    claim_unrecorded_threads(db, org.id, IG)
    db.flush()
    assert _dm_counts(db, org) == (1, 1, 1)


@pg
def test_in_place_account_switch_records_the_old_accounts_disconnect(db, fakes):
    from app.api.instagram_dm import _record_account_switch
    from app.api.instagram_dm_webhooks import _disconnected_org_ids

    org = _org(db)
    _record_account_switch(db, org.id, IG, IG)
    assert org.id not in _disconnected_org_ids(db, IG)
    _record_account_switch(db, org.id, IG, "17841400000000077")
    assert org.id in _disconnected_org_ids(db, IG)


@pg
def test_account_switch_during_the_model_call_writes_nothing(db, fakes, monkeypatch):
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org(db)
    conv = _thread(db, org, STALLED)
    real = fakes.answer = ANSWER

    def switch_then_answer(*a, **k):
        db.query(OAuthToken).filter(OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).update(
            {"account_id": "17841400000000077"}, synchronize_session=False
        )
        db.flush()
        return real

    from app.services import llm_client

    llm_client.chat_json = switch_then_answer  # restored by the fixture's monkeypatch
    with pytest.raises(S.MiningSkipped):
        S.mine_thread(db, conv, now=NOW)
    assert _dm_counts(db, org)[:2] == (0, 0)


@pg
def test_meta_deletion_for_an_old_account_leaves_the_new_accounts_inbox(db, fakes):
    from app.api.instagram_dm import _record_account_switch
    from app.api.instagram_dm_webhooks import delete_account_data
    from app.models.instagram_conversation import InstagramConversation
    from app.models.dm_sales_signals import InstagramConversationSignal
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org(db)
    old_thread = _thread(db, org, STALLED, username="old.lead")
    new_account = "17841400000000077"
    _record_account_switch(db, org.id, IG, new_account)
    db.query(OAuthToken).filter(OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).update(
        {"account_id": new_account}, synchronize_session=False
    )
    new_thread = _thread(db, org, STALLED, username="new.lead", account=new_account)
    S.mine_thread(db, new_thread, now=NOW)
    db.flush()
    assert delete_account_data(db, IG) == 1
    ids = {c.id for c in db.query(InstagramConversation).filter_by(org_id=org.id)}
    assert ids == {new_thread.id} and old_thread.id not in ids
    assert db.query(InstagramConversationSignal).filter_by(conversation_id=new_thread.id).count() == 1
    assert db.query(OAuthToken).filter_by(org_id=org.id).count() == 1  # the new connection stays


@pg
def test_meta_deletion_for_an_old_account_while_disconnected_keeps_the_later_inbox(db, fakes):
    from app.api.instagram_dm_webhooks import delete_account_data, record_disconnect
    from app.models.instagram_conversation import InstagramConversation
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org(db)
    old_thread = _thread(db, org, STALLED, username="old.lead")
    new_account = "17841400000000077"
    record_disconnect(db, org.id, IG)
    later = _thread(db, org, STALLED, username="new.lead", account=new_account)
    record_disconnect(db, org.id, new_account)
    db.query(OAuthToken).filter(OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).delete()
    db.flush()
    delete_account_data(db, IG)
    ids = {c.id for c in db.query(InstagramConversation).filter_by(org_id=org.id)}
    assert ids == {later.id} and old_thread.id not in ids


@pg
def test_reauthorising_the_same_account_keeps_its_dm_output(db, fakes):
    from app.api.instagram_dm_webhooks import claim_unrecorded_threads

    org = _org(db)
    _thread(db, org, STALLED, username="older.lead", account="17841400000000077")  # from a past account
    _mined_with_theme(db, org, fakes)
    _dm_outputs(db, org, dm=True)
    claim_unrecorded_threads(db, org.id, IG)
    db.flush()
    assert _bundles(db, org) == 1


@pg
def test_meta_deletion_of_the_connected_account_drops_its_output_beside_older_threads(db, fakes):
    from app.api.instagram_dm_webhooks import delete_account_data

    org = _org(db)
    older = _thread(db, org, STALLED, username="older.lead", account="17841400000000077")
    _mined_with_theme(db, org, fakes)
    angle = _dm_outputs(db, org, dm=True)
    delete_account_data(db, IG)
    db.refresh(angle)
    assert _bundles(db, org) == 0 and angle.last_draft is None
    from app.models.instagram_conversation import InstagramConversation

    assert {c.id for c in db.query(InstagramConversation).filter_by(org_id=org.id)} == {older.id}


@pg
def test_forgetting_a_mined_thread_drops_dm_written_output(db, fakes):
    from app.models.messaging_angle import MessagingAngle

    org = _org(db)
    conv = _mined_with_theme(db, org, fakes)
    angle = _dm_outputs(db, org, dm=True)  # e.g. evidence holds a short phrase of the lead's words
    calls_only = MessagingAngle(org_id=org.id, name="calls only", status="active", organic_samples=0,
                                paid_samples=0, last_draft={"uses_dm": False, "hooks": ["h"]})
    db.add(calls_only)
    db.flush()
    assert S.forget_thread(db, conv)  # the coach marked it not a lead, or a message was unsent
    db.refresh(angle)
    db.refresh(calls_only)
    assert _bundles(db, org) == 0 and angle.last_draft is None
    assert calls_only.last_draft is not None


@pg
def test_forgetting_an_unmined_thread_keeps_dm_output(db, fakes):
    org = _org(db)
    conv = _thread(db, org, STALLED)
    angle = _dm_outputs(db, org, dm=True)
    assert not S.forget_thread(db, conv)
    db.refresh(angle)
    assert _bundles(db, org) == 1 and angle.last_draft is not None


@pg
def test_reauthorising_the_same_account_claims_unrecorded_threads_and_keeps_signals(db, fakes):
    from app.api.instagram_dm_webhooks import claim_unrecorded_threads

    org = _org(db)
    conv = _mined_with_theme(db, org, fakes)
    conv.ig_account_id = None  # stored by older code during the deploy
    db.flush()
    claim_unrecorded_threads(db, org.id, IG, same_account=True)
    db.flush()
    db.refresh(conv)
    assert conv.ig_account_id == IG and _dm_counts(db, org)[0] == 1


@pg
def test_reauthorising_leaves_an_earlier_accounts_unrecorded_threads_alone(db, fakes):
    from datetime import datetime as dt
    from app.api.instagram_dm_webhooks import claim_unrecorded_threads

    org = _org(db)
    old = _thread(db, org, STALLED, username="from.account.a", account=None)
    old.ig_account_id = None
    old.created_at = dt(2020, 1, 1)  # before this connection began: an earlier account's history
    db.flush()
    claim_unrecorded_threads(db, org.id, IG, same_account=True)
    db.flush()
    db.refresh(old)
    assert old.ig_account_id is None
    assert old.id not in S.candidate_threads(db, org.id, now=NOW)

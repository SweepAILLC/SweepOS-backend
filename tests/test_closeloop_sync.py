"""Closeloop sync: day-by-day stats → org KPI rows (mapping, ownership, backfill)."""
import uuid
from datetime import date, datetime, timedelta
from types import SimpleNamespace

import pytest

from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.services import closeloop_sync as cs
from app.services.closeloop_client import CloseloopApiError
from app.services.kpi_org_totals import fold_org_daily_totals

ORG = uuid.uuid4()
TODAY = date(2026, 11, 30)


def _stats(leads=0, convos=0, invited=0, booked=0, **extra):
    base = dict(total_leads=leads, ai_active=0, handed_off=0, invited=invited, booked=booked,
                showed_up=0, conversations=convos, lead_quality=None)
    base.update(extra)
    return base


class _Query:
    def __init__(self, rows):
        self.rows = rows

    def filter(self, *_):
        return self

    def all(self):
        return [r for r in self.rows if r.rep_user_id is None]


class _FakeDb:
    def __init__(self, rows=()):
        self.rows = list(rows)
        self.commits = 0
        self.rolled_back = False

    def query(self, _model):
        return _Query(self.rows)

    def add(self, row):
        self.rows.append(row)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rolled_back = True


def _org_row(day, **fields):
    row = OrgKpiDailyEntry(org_id=ORG, entry_date=day)
    for k, v in fields.items():
        setattr(row, k, v)
    return row


@pytest.fixture
def token(monkeypatch):
    tok = SimpleNamespace(org_id=ORG, last_sync_at=datetime(2026, 11, 29), access_token="enc")
    monkeypatch.setattr(cs, "get_closeloop_token", lambda db, org_id: tok)
    monkeypatch.setattr(cs, "token_subdomain", lambda row: "knight")
    return tok


def _run(db, by_day, **kw):
    def fetch(sub, day):
        assert sub == "knight"
        val = by_day.get(day, _stats())
        if isinstance(val, Exception):
            raise val
        return val

    def fetch_range(sub, start, end):
        leads = sum(
            v["total_leads"] for d, v in by_day.items() if isinstance(v, dict) and start <= d <= end
        )
        return _stats(leads=leads)

    return cs.sync_closeloop_for_org(
        db, ORG, fetch=fetch, fetch_range=fetch_range, today=TODAY, sleep=lambda s: None, **kw
    )


def test_mapping_nulls_unmapped_owned_fields():
    vals = cs.kpi_values_from_stats(_stats(leads=4, convos=2, invited=1, booked=3, ai_active=7))
    assert vals["respondents"] == 4
    assert vals["conversations_nurtured"] == 2
    assert vals["calls_pitched"] == 1
    assert vals["followups_sent"] == 7
    assert vals["inbound_bookings"] == 3
    for f in ("new_conversations", "inbound_icp_leads", "outbound_bookings"):
        assert vals[f] is None
    for f in ("outreach_sent", "inboxes_checked", "offers_made"):
        assert f not in vals  # manual: never touched by the sync


def test_refresh_writes_active_days_and_creates_rows(token):
    db = _FakeDb()
    out = _run(db, {TODAY: _stats(leads=4, booked=1), TODAY - timedelta(days=2): _stats(convos=2)})
    assert out["backfill"] is False and out["days_fetched"] == cs.REFRESH_DAYS
    assert out["days_written"] == 2 and out["rows_created"] == 2
    by_day = {r.entry_date: r for r in db.rows}
    assert by_day[TODAY].respondents == 4 and by_day[TODAY].inbound_bookings == 1
    assert by_day[TODAY].dm_source == "closeloop"
    assert by_day[TODAY - timedelta(days=2)].conversations_nurtured == 2
    assert token.last_sync_at > datetime(2026, 11, 29)


def test_eod_history_without_closeloop_activity_is_untouched(token):
    old = _org_row(TODAY - timedelta(days=5), respondents=7, outreach_sent=40, calls_booked=2)
    db = _FakeDb([old])
    _run(db, {})
    assert (old.respondents, old.outreach_sent, old.dm_source) == (7, 40, None)


def test_closeloop_owned_day_that_drops_to_zero_is_corrected(token):
    owned = _org_row(TODAY - timedelta(days=3), respondents=5, dm_source="closeloop", calls_booked=2)
    db = _FakeDb([owned])
    _run(db, {})
    assert owned.respondents == 0 and owned.dm_source == "closeloop"
    assert owned.calls_booked == 2  # calendar field untouched


def test_existing_eod_row_with_activity_is_taken_over(token):
    row = _org_row(TODAY, respondents=9, new_conversations=6, outreach_sent=30, offers_made=1, calls_booked=3)
    db = _FakeDb([row])
    _run(db, {TODAY: _stats(leads=4)})
    assert row.respondents == 4 and row.new_conversations is None
    assert row.outreach_sent == 30  # outbound kept
    assert row.offers_made == 1 and row.calls_booked == 3


def test_snapshot_fold_appends_setter_eod_to_synced_day(token):
    row = _org_row(TODAY)
    setter = _org_row(TODAY, rep_user_id=uuid.uuid4(), respondents=11, new_conversations=3, outbound_bookings=2)
    db = _FakeDb([row])
    _run(db, {TODAY: _stats(leads=4, booked=1)})
    [day] = fold_org_daily_totals([row, setter])
    assert day.respondents == 15 and day.new_conversations == 3
    assert (day.inbound_bookings or 0) + (day.outbound_bookings or 0) == 3


def test_first_sync_backfills_and_stops_after_empty_run(token):
    token.last_sync_at = None
    active_day = TODAY - timedelta(days=80)
    db = _FakeDb()
    out = _run(db, {TODAY: _stats(leads=1), active_day: _stats(leads=2)})
    assert out["backfill"] is True
    # The 79-day gap after today is crossed (a range probe finds day 80), then the walk
    # stops 60 empty days after the oldest active day, well short of 365.
    assert out["days_fetched"] == 80 + cs.BACKFILL_EMPTY_STOP + 1
    assert {r.entry_date for r in db.rows} == {TODAY, active_day}


def test_dashboard_down_raises_and_keeps_last_sync(token):
    before = token.last_sync_at
    db = _FakeDb()
    err = CloseloopApiError("HTTP 503", status_code=503)
    with pytest.raises(CloseloopApiError):
        _run(db, {TODAY - timedelta(days=i): err for i in range(cs.REFRESH_DAYS)})
    assert token.last_sync_at == before and db.rolled_back and not db.rows


def test_single_day_failure_is_skipped(token):
    db = _FakeDb()
    out = _run(db, {TODAY: CloseloopApiError("timeout"), TODAY - timedelta(days=1): _stats(leads=3)})
    assert out["days_failed"] == 1 and out["days_written"] == 1


def test_not_connected(monkeypatch):
    monkeypatch.setattr(cs, "get_closeloop_token", lambda db, org_id: None)
    with pytest.raises(cs.CloseloopNotConnectedError):
        cs.sync_closeloop_for_org(_FakeDb(), ORG, today=TODAY)


class _TokDb:
    def __init__(self, toks):
        self.toks = toks

    def query(self, _m):
        return SimpleNamespace(filter=lambda *a: SimpleNamespace(all=lambda: list(self.toks)))

    def rollback(self):
        pass


@pytest.fixture
def free_lock(monkeypatch):
    from contextlib import contextmanager

    @contextmanager
    def _lock(org_id):
        yield True

    monkeypatch.setattr(cs, "_org_lock", _lock)
    monkeypatch.setattr(cs, "_redis", lambda: None)


def test_all_orgs_skips_fresh_tokens_and_runs_never_synced_first(monkeypatch, free_lock):
    fresh = SimpleNamespace(org_id=uuid.uuid4(), last_sync_at=datetime.utcnow())
    stale = SimpleNamespace(org_id=uuid.uuid4(), last_sync_at=datetime.utcnow() - timedelta(hours=2))
    never = SimpleNamespace(org_id=uuid.uuid4(), last_sync_at=None)
    synced = []

    def fake(db, org_id, window_days=None):
        synced.append(org_id)
        return {}

    monkeypatch.setattr(cs, "sync_closeloop_for_org", fake)
    out = cs.sync_closeloop_all_orgs(_TokDb([fresh, stale, never]))
    assert out["synced"] == 2 and out["skipped_fresh"] == 1 and out["failed"] == 0
    assert synced == [never.org_id, stale.org_id]


def test_rate_limit_stops_the_run_without_moving_last_sync(token):
    before = token.last_sync_at
    db = _FakeDb()
    by_day = {TODAY: _stats(leads=2), TODAY - timedelta(days=1): CloseloopApiError("429", status_code=429)}
    with pytest.raises(cs.CloseloopRateLimitedError):
        _run(db, by_day)
    assert token.last_sync_at == before
    assert [r.entry_date for r in db.rows] == [TODAY] and db.commits == 1


def test_rate_limit_stops_the_sweep(monkeypatch, free_lock):
    toks = [SimpleNamespace(org_id=uuid.uuid4(), last_sync_at=None) for _ in range(3)]
    calls = []

    def fake(db, org_id, window_days=None):
        calls.append(org_id)
        raise cs.CloseloopRateLimitedError("429", status_code=429)

    monkeypatch.setattr(cs, "sync_closeloop_for_org", fake)
    out = cs.sync_closeloop_all_orgs(_TokDb(toks))
    assert len(calls) == 1 and out["rate_limited"] and out["deferred"] == 2


def test_sweep_stops_starting_orgs_past_the_budget(monkeypatch, free_lock):
    toks = [SimpleNamespace(org_id=uuid.uuid4(), last_sync_at=None) for _ in range(3)]
    ticks = iter([0, 0, cs.SWEEP_BUDGET_SEC + 1, cs.SWEEP_BUDGET_SEC + 2])
    monkeypatch.setattr(cs, "sync_closeloop_for_org", lambda db, org_id, window_days=None: {})
    out = cs.sync_closeloop_all_orgs(_TokDb(toks), clock=lambda: next(ticks))
    assert out["synced"] == 1 and out["deferred"] == 2


def test_org_already_running_is_skipped(monkeypatch):
    from contextlib import contextmanager

    @contextmanager
    def _held(org_id):
        yield False

    monkeypatch.setattr(cs, "_org_lock", _held)
    monkeypatch.setattr(cs, "sync_closeloop_for_org", lambda *a, **k: pytest.fail("ran while locked"))
    tok = SimpleNamespace(org_id=uuid.uuid4(), last_sync_at=None)
    out = cs.sync_closeloop_all_orgs(_TokDb([tok]))
    assert out["busy"] == 1 and out["synced"] == 0


class _FakeRedis:
    def __init__(self):
        self.keys = {}

    def exists(self, k):
        return k in self.keys

    def set(self, k, v, ex=None):
        self.keys[k] = (v, ex)


def test_quick_window_between_full_refreshes(monkeypatch):
    from contextlib import contextmanager

    @contextmanager
    def _lock(org_id):
        yield True

    r = _FakeRedis()
    monkeypatch.setattr(cs, "_org_lock", _lock)
    monkeypatch.setattr(cs, "_redis", lambda: r)
    windows = []
    monkeypatch.setattr(
        cs, "sync_closeloop_for_org", lambda db, org_id, window_days=None: windows.append(window_days) or {}
    )
    cs.run_org_sync(None, ORG)
    cs.run_org_sync(None, ORG)
    cs.run_org_sync(None, ORG, force_full=True)
    assert windows == [None, cs.QUICK_REFRESH_DAYS, None]
    assert r.keys[cs._full_refresh_key(ORG)][1] == 21600


def test_quick_window_fetches_only_recent_days(token):
    db = _FakeDb()
    out = _run(db, {TODAY - timedelta(days=10): _stats(leads=5)}, window_days=cs.QUICK_REFRESH_DAYS)
    assert out["days_fetched"] == cs.QUICK_REFRESH_DAYS and not db.rows

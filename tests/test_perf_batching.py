"""Batched / memoized read paths return exactly what the per-row paths they replaced return.

Covers the admin-portal performance pass: processor-payment range checks (Stripe churn),
pipeline board tag chips, KPI live-field writes, the finances payment-row memo, and the
calendar re-sync "only bump updated_at on a real change" rule.

Postgres-backed tests run when TEST_POSTGRES_URL is set; everything is rolled back.
"""
import os
import uuid
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

PG_URL = os.environ.get("TEST_POSTGRES_URL")
needs_pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


@pytest.fixture()
def db():
    if not PG_URL:
        pytest.skip("TEST_POSTGRES_URL not set")
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=True)
    try:
        yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


def _org(db):
    from app.models.organization import Organization

    org = Organization(id=uuid.uuid4(), name=f"perf-{uuid.uuid4().hex[:6]}")
    db.add(org)
    db.flush()
    return org


def _client(db, org, lifecycle="active"):
    from app.models.client import Client, LifecycleState

    c = Client(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test",
               lifecycle_state=LifecycleState(lifecycle))
    db.add(c)
    db.flush()
    return c


# ----- processor payments in range (Stripe summary + churn) ---------------------------------


@needs_pg
def test_paid_in_range_matches_per_client_query_at_every_boundary(db):
    from app.api.stripe import (
        _has_processor_payment_in_range,
        _paid_in_range,
        _processor_paid_max_by_client,
        _processor_paid_times_by_client,
    )
    from app.models.stripe_payment import StripePayment
    from app.models.whop_payment import WhopPayment

    org, other = _org(db), _org(db)
    a, b, c = _client(db, org), _client(db, org), _client(db, org)
    t0 = datetime(2026, 1, 1, 12, 0, 0)

    def stripe(cl, days, status="succeeded", o=org):
        db.add(StripePayment(id=uuid.uuid4(), org_id=o.id, client_id=cl.id, stripe_id=f"ch_{uuid.uuid4().hex}",
                             amount_cents=100, status=status, created_at=t0 + timedelta(days=days)))

    def whop(cl, days, status="paid"):
        db.add(WhopPayment(id=uuid.uuid4(), org_id=org.id, client_id=cl.id, whop_id=f"pay_{uuid.uuid4().hex}",
                           amount_cents=100, status=status, created_at=t0 + timedelta(days=days)))

    stripe(a, 0)
    stripe(a, 30)
    stripe(a, 45, status="failed")  # never counts
    whop(b, 10)
    whop(b, 20, status="refunded")  # never counts
    stripe(c, 5, o=other)  # another org's payment must not leak in
    db.flush()

    times = _processor_paid_times_by_client(db, org.id)
    probes = [0, 1, 5, 10, 15, 20, 29, 30, 31, 45, 60]
    for cl in (a, b, c):
        for i, lo in enumerate(probes):
            for hi in probes[i:]:
                after, until = t0 + timedelta(days=lo), t0 + timedelta(days=hi)
                want = _has_processor_payment_in_range(db, org.id, cl.id, after, until)
                assert _paid_in_range(times, cl.id, after, until) == want, (cl.email, lo, hi)
                latest = _processor_paid_max_by_client(db, org.id, until).get(cl.id)
                assert (latest is not None and latest > after) == want, (cl.email, lo, hi)
    assert c.id not in times


# ----- pipeline board chips -----------------------------------------------------------------


def _checkin(db, org, cl, start, *, sales=False, cancelled=False, closed=None):
    from app.models.client_checkin import ClientCheckIn

    db.add(ClientCheckIn(
        id=uuid.uuid4(), org_id=org.id, client_id=cl.id, event_id=uuid.uuid4().hex, provider="calcom",
        start_time=start, attendee_email=cl.email, is_sales_call=sales, cancelled=cancelled, sale_closed=closed,
    ))


def _insight(db, org, cl, computed_at, tags):
    from app.models.client_call_insight import ClientCallInsight
    from app.models.fathom_call_record import FathomCallRecord

    rec = FathomCallRecord(id=uuid.uuid4(), org_id=org.id, client_id=cl.id,
                           fathom_recording_id=uuid.uuid4().int % 10**12, meeting_at=computed_at)
    db.add(rec)
    db.flush()
    db.add(ClientCallInsight(id=uuid.uuid4(), org_id=org.id, client_id=cl.id, fathom_call_record_id=rec.id,
                             status="complete", computed_at=computed_at, insight_json={"opportunity_tags": tags}))


@needs_pg
def test_batch_pipeline_snapshots_match_per_client_queries(db):
    from app.services.call_insight_service import _batch_lead_pipeline_snapshots, _lead_pipeline_snapshot

    org, other = _org(db), _org(db)
    now = datetime.now(timezone.utc)
    empty = _client(db, org, "cold_lead")
    past_only = _client(db, org, "booked")
    _checkin(db, org, past_only, now - timedelta(days=3), sales=False)
    busy = _client(db, org, "qualified")
    _checkin(db, org, busy, now - timedelta(days=9), sales=True, closed=True)
    _checkin(db, org, busy, now - timedelta(days=2), sales=True, closed=None)  # latest sales call: open deal
    _checkin(db, org, busy, now - timedelta(days=1), sales=True, cancelled=True)  # cancelled: ignored
    _checkin(db, org, busy, now + timedelta(days=1), cancelled=True)  # cancelled upcoming: ignored
    _checkin(db, org, busy, now + timedelta(days=4), sales=False)
    _checkin(db, org, busy, now + timedelta(days=2), sales=True)  # earliest upcoming wins
    _checkin(db, other, busy, now + timedelta(hours=1), sales=True)  # another org's row: ignored
    db.flush()

    ids = [empty.id, past_only.id, busy.id, uuid.uuid4()]  # unknown id: empty snapshot, like per-client
    batch = _batch_lead_pipeline_snapshots(db, org.id, ids)
    for cid in ids:
        assert batch[cid] == _lead_pipeline_snapshot(db, org.id, cid), cid
    assert batch[busy.id]["open_sales_deal"] is True
    assert batch[busy.id]["next_is_sales_call"] is True


@needs_pg
def test_board_tags_batch_matches_unbatched_and_only_reads_six_latest_insights(db):
    from app.services import call_insight_service as svc

    org = _org(db)
    now = datetime.now(timezone.utc)
    recent_win = _client(db, org, "active")
    _insight(db, org, recent_win, now - timedelta(days=1), ["testimonial"])
    old_win = _client(db, org, "active")
    _insight(db, org, old_win, now - timedelta(days=30), ["testimonial"])  # 7th newest: outside the window
    for d in range(6):
        _insight(db, org, old_win, now - timedelta(days=d), [])
    not_eligible = _client(db, org, "cold_lead")  # lifecycle can't show a testimonial chip
    _insight(db, org, not_eligible, now, ["testimonial"])
    db.flush()

    ids = [recent_win.id, old_win.id, not_eligible.id]
    batch = svc.get_call_insight_tags_batch(db, org.id, ids)
    fallback = svc._batch_fallback_opportunity_tags(db, org.id, ids)
    for c in (recent_win, old_win, not_eligible):
        want = svc._resolve_client_board_tags(db, org.id, c, stored_tags=[], fallback_tags=fallback.get(c.id) or [])
        assert batch[str(c.id)]["tags"] == want, c.lifecycle_state
    assert svc._client_should_show_testimonial_chip(db, org.id, recent_win) is True
    assert svc._client_should_show_testimonial_chip(db, org.id, old_win) is False
    assert svc.get_call_insight_tags_batch(db, org.id, []) == {}


@needs_pg
def test_board_tags_query_count_does_not_grow_with_clients(db):
    from sqlalchemy import event

    from app.services.call_insight_service import get_call_insight_tags_batch

    org = _org(db)
    now = datetime.now(timezone.utc)

    def count_for(n):
        ids = []
        for _ in range(n):
            c = _client(db, org, "active")
            _checkin(db, org, c, now + timedelta(days=1), sales=True)
            _insight(db, org, c, now, ["upsell"])
            ids.append(c.id)
        db.flush()
        seen = []

        def listener(*_a, **_k):
            seen.append(1)

        event.listen(db.bind, "before_cursor_execute", listener)
        try:
            get_call_insight_tags_batch(db, org.id, ids)
        finally:
            event.remove(db.bind, "before_cursor_execute", listener)
        return len(seen)

    assert count_for(2) == count_for(25)


# ----- KPI live fields ----------------------------------------------------------------------


def test_apply_live_values_writes_only_on_change():
    from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
    from app.services.kpi_integration_sync import _apply_live_values

    stamp = datetime(2026, 1, 1)
    row = OrgKpiDailyEntry(id=uuid.uuid4(), org_id=uuid.uuid4(), entry_date=date(2026, 1, 1),
                           calls_booked=3, updated_at=stamp)
    assert _apply_live_values(row, {"calls_booked": 3}) is False
    assert row.updated_at == stamp
    assert _apply_live_values(row, {}) is False
    assert _apply_live_values(row, {"calls_booked": 4}) is True
    assert row.calls_booked == 4 and row.updated_at > stamp

    fresh = OrgKpiDailyEntry(org_id=uuid.uuid4(), entry_date=date(2026, 1, 1))
    assert _apply_live_values(fresh, {}) is True  # a new row always gets stamped
    assert fresh.updated_at is not None


@needs_pg
def test_kpi_range_refresh_is_idempotent(db):
    from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
    from app.services.kpi_integration_sync import refresh_kpi_live_fields_for_range

    org = _org(db)
    cl = _client(db, org, "booked")
    today = datetime.now(timezone.utc).date()
    call_at = datetime.combine(today - timedelta(days=2), datetime.min.time(), tzinfo=timezone.utc) + timedelta(hours=15)
    _checkin(db, org, cl, call_at, sales=True, closed=True)
    db.flush()
    start, end = today - timedelta(days=6), today

    def stamps():
        return {(r.entry_date, r.rep_user_id): r.updated_at
                for r in db.query(OrgKpiDailyEntry).filter(OrgKpiDailyEntry.org_id == org.id)}

    refresh_kpi_live_fields_for_range(db, org.id, start, end)
    db.flush()
    before = stamps()
    refresh_kpi_live_fields_for_range(db, org.id, start, end)
    assert not db.dirty  # nothing changed, nothing to write
    db.flush()
    assert stamps() == before


# ----- finances memo ------------------------------------------------------------------------


def test_finances_memo_only_caches_inside_the_block():
    from app.api.finances import _MEMO_KEY, _memo, payment_rows_memo

    calls = []

    def load():
        calls.append(1)
        return [len(calls)]

    db = SimpleNamespace(info={})
    assert _memo(db, ("k",), load) == [1]
    assert _memo(db, ("k",), load) == [2]  # off outside the block: always fresh
    assert _memo(None, ("k",), load) == [3]  # no session: still works

    with payment_rows_memo(db):
        assert _memo(db, ("k",), load) == [4]
        assert _memo(db, ("k",), load) == [4]
        assert _memo(db, ("other",), load) == [5]
        with payment_rows_memo(db):  # nested block shares, and doesn't clear the outer one
            assert _memo(db, ("k",), load) == [4]
        assert _memo(db, ("k",), load) == [4]
    assert _MEMO_KEY not in db.info
    assert _memo(db, ("k",), load) == [6]


def test_finances_memo_cleared_even_when_the_block_raises():
    from app.api.finances import _MEMO_KEY, payment_rows_memo

    db = SimpleNamespace(info={})
    with pytest.raises(RuntimeError):
        with payment_rows_memo(db):
            raise RuntimeError("boom")
    assert _MEMO_KEY not in db.info


@needs_pg
@pytest.mark.parametrize("scope", ["all", "mtd", "30d"])
def test_finances_summary_same_with_and_without_memo(db, scope):
    from app.api import finances
    from app.models.manual_payment import ManualPayment
    from app.models.stripe_payment import StripePayment
    from app.models.whop_payment import WhopPayment

    org = _org(db)
    a, b = _client(db, org), _client(db, org)
    now = datetime.utcnow()
    for days, cl, cents in ((3, a, 50_000), (40, a, 25_000), (10, b, 12_345), (70, None, 9_999)):
        db.add(StripePayment(id=uuid.uuid4(), org_id=org.id, client_id=cl.id if cl else None,
                             stripe_id=f"ch_{uuid.uuid4().hex}", amount_cents=cents, status="succeeded",
                             created_at=now - timedelta(days=days)))
    db.add(WhopPayment(id=uuid.uuid4(), org_id=org.id, client_id=b.id, whop_id="pay_x", amount_cents=7_000,
                       status="PAID", created_at=now - timedelta(days=5)))  # mixed case still counts
    db.add(WhopPayment(id=uuid.uuid4(), org_id=org.id, client_id=b.id, whop_id="pay_y", amount_cents=1_000,
                       status="refunded", created_at=now - timedelta(days=6)))
    db.add(ManualPayment(id=uuid.uuid4(), org_id=org.id, client_id=a.id, amount_cents=3_000, currency="usd",
                         payment_date=now - timedelta(days=2)))
    db.flush()

    user = SimpleNamespace(org_id=org.id, selected_org_id=org.id)
    args = dict(db=db, current_user=user, range_days=30, scope=scope, start=None, end=None,
                compare_start=None, compare_end=None)
    plain = finances._finances_summary(**args)
    with finances.payment_rows_memo(db):
        memoed = finances._finances_summary(**args)
    assert memoed == plain


# ----- calendar re-sync ---------------------------------------------------------------------


@needs_pg
def test_reassigning_equal_values_does_not_mark_checkin_modified(db):
    """checkin_sync bumps updated_at only when db.is_modified(); re-writing the values a booking
    already has (aware datetimes, raw payload, flags) must not count as a change."""
    from app.models.client_checkin import ClientCheckIn

    org = _org(db)
    cl = _client(db, org, "booked")
    start = datetime(2026, 3, 1, 15, 0, tzinfo=timezone.utc)
    ci = ClientCheckIn(id=uuid.uuid4(), org_id=org.id, client_id=cl.id, event_id="evt-1", provider="calcom",
                       start_time=start, end_time=start + timedelta(minutes=30), attendee_email=cl.email,
                       title="Strategy call", raw_event_data='{"uid": "evt-1"}')
    db.add(ci)
    db.flush()
    db.expire(ci)
    _ = ci.start_time  # reload from the DB like a real sync does

    ci.start_time = datetime(2026, 3, 1, 15, 0, tzinfo=timezone.utc)
    ci.end_time = start + timedelta(minutes=30)
    ci.title = "Strategy call"
    ci.raw_event_data = '{"uid": "evt-1"}'
    ci.cancelled = False
    assert not db.is_modified(ci)

    ci.title = "Renamed"
    assert db.is_modified(ci)

"""Cash attributed to reps and their commission payout (Sales Dashboard)."""
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import sales_commissions as api
from app.api.deps import get_current_user, get_db
from app.models.client import Client
from app.models.manual_payment import ManualPayment
from app.models.organization import Organization
from app.models.rep_commission_rate import ALL_HISTORY, RepCommissionRate
from app.models.sales_activity_event import SalesActivityEvent
from app.models.stripe_payment import StripePayment
from app.models.user import User
from app.models.whop_payment import WhopPayment
from app.services import sales_commissions as sc
from tests.test_instagram_dm_ingest import db, pg  # noqa: F401

A, B, C = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
D = date


# --- Pure rules ------------------------------------------------------------------------------


@pytest.mark.parametrize("raw,ok", [(0, "0.00"), (10, "10.00"), ("12.5", "12.50"), (99.99, "99.99"), ("100", "100.00")])
def test_parse_pct_accepts_0_to_100_with_two_decimals(raw, ok):
    assert sc.parse_pct(raw) == Decimal(ok)


@pytest.mark.parametrize("raw", [-1, 100.01, "abc", "1.234", None, True, "NaN", "Infinity", ""])
def test_parse_pct_rejects_everything_else(raw):
    with pytest.raises(sc.CommissionError) as e:
        sc.parse_pct(raw)
    assert e.value.status_code == 422


def _rate(user, day, setter, closer):
    return RepCommissionRate(user_id=user, effective_from=day, setter_pct=Decimal(setter), closer_pct=Decimal(closer))


def test_rate_book_uses_the_rate_in_force_on_the_payment_day():
    book = sc.RateBook([_rate(A, D(2026, 3, 1), 5, 15), _rate(A, ALL_HISTORY, 2, 10)])
    assert book.pct(A, D(2026, 2, 28), "closer") == Decimal(10)
    assert book.pct(A, D(2026, 3, 1), "closer") == Decimal(15)
    assert book.pct(A, D(2026, 3, 1), "setter") == Decimal(5)
    assert book.pct(B, D(2026, 3, 1), "closer") == 0  # no rate yet
    assert book.changed_between(A, D(2026, 2, 1), D(2026, 3, 31)) is True
    assert book.changed_between(A, D(2026, 3, 1), D(2026, 3, 31)) is False


def test_rate_set_later_does_not_apply_before_it_starts():
    book = sc.RateBook([_rate(A, D(2026, 5, 1), 0, 10)])
    assert book.at(A, D(2026, 4, 30)) is None


def _pay(client, day, cents, pid=None, source="manual"):
    return sc.Payment(source, pid or uuid.uuid4().hex, client, day, cents)


def test_installments_pay_the_reps_of_the_deal_they_belong_to():
    cl = uuid.uuid4()
    closes = {cl: [sc.Close(D(2026, 1, 10), closer=A, setter=B)]}
    book = sc.RateBook([_rate(A, ALL_HISTORY, 0, 10), _rate(B, ALL_HISTORY, 5, 0)])
    lines, unattributed = sc.attribute(
        [_pay(cl, D(2026, 1, 9), 100), _pay(cl, D(2026, 1, 10), 1000), _pay(cl, D(2026, 2, 10), 1000)], closes, book
    )
    assert unattributed == 100  # before the first close
    assert sorted((ln.role, ln.payment.cents, ln.payout) for ln in lines) == [
        ("closer", 1000, Decimal(100)),
        ("closer", 1000, Decimal(100)),
        ("setter", 1000, Decimal(50)),
        ("setter", 1000, Decimal(50)),
    ]


def test_an_upsell_by_another_rep_moves_later_credit_forward():
    cl = uuid.uuid4()
    closes = {cl: [sc.Close(D(2026, 1, 1), A, None), sc.Close(D(2026, 3, 1), C, None)]}
    lines, _ = sc.attribute([_pay(cl, D(2026, 2, 1), 500), _pay(cl, D(2026, 3, 1), 700)], closes, sc.RateBook([]))
    assert [(ln.rep_user_id, ln.payment.cents) for ln in lines] == [(A, 500), (C, 700)]


def test_setter_who_also_closed_is_paid_once_at_the_closer_rate():
    cl = uuid.uuid4()
    closes = {cl: [sc.Close(D(2026, 1, 1), A, A)]}
    book = sc.RateBook([_rate(A, ALL_HISTORY, 5, 10)])
    lines, _ = sc.attribute([_pay(cl, D(2026, 1, 2), 1000)], closes, book)
    assert [(ln.role, ln.payout) for ln in lines] == [("closer", Decimal(100))]


def test_setter_only_close_still_credits_the_setter():
    cl = uuid.uuid4()
    lines, unattributed = sc.attribute(
        [_pay(cl, D(2026, 1, 2), 1000)], {cl: [sc.Close(D(2026, 1, 1), None, B)]}, sc.RateBook([])
    )
    assert unattributed == 0 and [(ln.rep_user_id, ln.role) for ln in lines] == [(B, "setter")]


def test_payment_from_a_client_nobody_closed_is_unattributed():
    lines, unattributed = sc.attribute([_pay(uuid.uuid4(), D(2026, 1, 2), 999)], {}, sc.RateBook([]))
    assert lines == [] and unattributed == 999


def test_rounding_is_half_up():
    assert sc.to_cents(Decimal("0.5") * 3) == 2
    assert sc.to_cents(Decimal("2.5")) == 3
    assert sc.to_cents(Decimal("2.49")) == 2


# --- Database + API --------------------------------------------------------------------------


def _org(db, tz="UTC"):
    o = Organization(id=uuid.uuid4(), name=f"sc-{uuid.uuid4().hex[:6]}", timezone=tz)
    db.add(o)
    db.flush()
    return o


def _user(db, org, name):
    u = User(id=uuid.uuid4(), org_id=org.id, email=f"{name}-{uuid.uuid4().hex[:6]}@example.test")
    db.add(u)
    db.flush()
    return u


def _client(db, org, first="Pat"):
    c = Client(id=uuid.uuid4(), org_id=org.id, first_name=first, last_name="Lee", email=f"{uuid.uuid4().hex[:8]}@example.test")
    db.add(c)
    db.flush()
    return c


def _close(db, org, client, day, closer=None, setter=None, closed=True):
    for rep, role in ((closer, "closer"), (setter, "setter")):
        if rep is not None:
            db.add(SalesActivityEvent(org_id=org.id, entry_date=day, rep_user_id=rep.id, rep_role=role,
                                      client_id=client.id, is_closed=closed))
    db.flush()


def _stripe(db, org, client, at, cents, status="succeeded", sid=None):
    db.add(StripePayment(org_id=org.id, client_id=client.id, amount_cents=cents, status=status,
                         stripe_id=sid or f"pi_{uuid.uuid4().hex[:10]}", created_at=at, updated_at=at))
    db.flush()


def _whop(db, org, client, at, cents, status="paid"):
    db.add(WhopPayment(org_id=org.id, client_id=client.id, amount_cents=cents, status=status,
                       whop_id=f"pay_{uuid.uuid4().hex[:10]}", created_at=at, updated_at=at))
    db.flush()


def _manual(db, org, client, at, cents, superseded=False, source="manual"):
    db.add(ManualPayment(org_id=org.id, client_id=client.id, amount_cents=cents, payment_date=at, source=source,
                         superseded_at=(at if superseded else None)))
    db.flush()


def _api(db, org, user, monkeypatch, *, admin, tab=True):
    monkeypatch.setattr(api, "user_can_manage_org_integrations", lambda *_a, **_k: admin)
    monkeypatch.setattr(api, "check_tab_access", lambda *_a, **_k: tab)
    app = FastAPI()
    app.include_router(api.router, prefix="/sc")
    who = SimpleNamespace(org_id=org.id, selected_org_id=org.id, id=user.id, email=user.email)
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: who
    return TestClient(app)


def _utc(y, m, d, h=12):
    return datetime(y, m, d, h)


def _reps(body):
    return {r["rep_name"].split("-")[0]: r for r in body["reps"]}


@pg
def test_payment_sources_follow_finance_rules(db):
    org = _org(db)
    closer = _user(db, org, "closer")
    cl = _client(db, org)
    _close(db, org, cl, D(2026, 1, 1), closer=closer)
    _stripe(db, org, cl, _utc(2026, 1, 5), 1000)
    _stripe(db, org, cl, _utc(2026, 1, 6), 5000, status="refunded")
    _stripe(db, org, cl, _utc(2026, 1, 6), 7000, status="failed")
    _whop(db, org, cl, _utc(2026, 1, 7), 2000, status="PAID")
    _whop(db, org, cl, _utc(2026, 1, 7), 9000, status="refunded")
    _manual(db, org, cl, datetime(2026, 1, 8, 12, tzinfo=timezone.utc), 3000)
    _manual(db, org, cl, datetime(2026, 1, 8, 12, tzinfo=timezone.utc), 4000, superseded=True)
    lo, hi = datetime(2026, 1, 1), datetime(2026, 2, 1)
    got = sorted((p.source, p.cents) for p in sc.load_payments(db, org.id, lo, hi, timezone.utc))
    assert got == [("manual", 3000), ("stripe", 1000), ("whop", 2000)]


@pg
def test_payments_are_bucketed_by_the_orgs_local_day(db):
    from zoneinfo import ZoneInfo

    from app.services.date_window import window_from_dates

    org = _org(db, tz="America/New_York")
    cl = _client(db, org)
    tz = ZoneInfo("America/New_York")
    # 03:00 UTC Feb 1 is 22:00 Jan 31 in New York: inside a January window, outside February.
    _manual(db, org, cl, datetime(2026, 2, 1, 3, tzinfo=timezone.utc), 500)
    jan = window_from_dates(D(2026, 1, 1), D(2026, 1, 31), tz)
    feb = window_from_dates(D(2026, 2, 1), D(2026, 2, 28), tz)
    assert [(p.day, p.cents) for p in sc.load_payments(db, org.id, *jan, tz)] == [(D(2026, 1, 31), 500)]
    assert sc.load_payments(db, org.id, *feb, tz) == []


def _seed_team(db):
    org = _org(db)
    closer, setter, member = _user(db, org, "closer"), _user(db, org, "setter"), _user(db, org, "member")
    cl1, cl2, cl3 = _client(db, org, "One"), _client(db, org, "Two"), _client(db, org, "Three")
    _close(db, org, cl1, D(2026, 1, 3), closer=closer, setter=setter)
    _close(db, org, cl2, D(2026, 1, 4), closer=closer)
    _manual(db, org, cl1, datetime(2026, 1, 3, 15, tzinfo=timezone.utc), 300_000)  # day of close
    _stripe(db, org, cl1, _utc(2026, 2, 3), 100_000)  # installment, February
    _manual(db, org, cl2, datetime(2026, 1, 20, 15, tzinfo=timezone.utc), 50_000)
    _manual(db, org, cl3, datetime(2026, 1, 21, 15, tzinfo=timezone.utc), 12_345)  # nobody closed
    # A different org's money and reps never show up.
    other = _org(db)
    o_rep, o_cl = _user(db, other, "intruder"), _client(db, other)
    _close(db, other, o_cl, D(2026, 1, 1), closer=o_rep)
    _manual(db, other, o_cl, datetime(2026, 1, 5, tzinfo=timezone.utc), 999_999)
    db.add(RepCommissionRate(org_id=org.id, user_id=closer.id, setter_pct=0, closer_pct=10, effective_from=ALL_HISTORY))
    db.add(RepCommissionRate(org_id=org.id, user_id=setter.id, setter_pct=Decimal("2.5"), closer_pct=0, effective_from=ALL_HISTORY))
    db.flush()
    return org, closer, setter, member


@pg
def test_admin_sees_every_rep_payout_and_unattributed_cash(monkeypatch, db):
    org, closer, setter, member = _seed_team(db)
    c = _api(db, org, closer, monkeypatch, admin=True)
    body = c.get("/sc", params={"start": "2026-01-01", "end": "2026-01-31"}).json()
    reps = _reps(body)
    assert set(reps) == {"closer", "setter"}  # intruder from the other org is absent
    assert reps["closer"]["closer_cash_cents"] == 350_000 and reps["closer"]["payout_cents"] == 35_000
    assert reps["closer"]["closer_clients"] == 2
    assert reps["setter"]["setter_cash_cents"] == 300_000 and reps["setter"]["payout_cents"] == 7_500
    assert body["totals"]["attributed_cash_cents"] == 350_000  # each payment once
    assert body["totals"]["unattributed_cash_cents"] == 12_345
    assert body["totals"]["payout_cents"] == 42_500
    assert body["can_edit"] is True

    feb = _reps(c.get("/sc", params={"start": "2026-02-01", "end": "2026-02-28"}).json())
    assert feb["closer"]["payout_cents"] == 10_000 and feb["setter"]["payout_cents"] == 2_500


@pg
def test_member_sees_only_their_own_row(monkeypatch, db):
    org, closer, setter, member = _seed_team(db)
    c = _api(db, org, setter, monkeypatch, admin=False)
    body = c.get("/sc", params={"start": "2026-01-01", "end": "2026-01-31"}).json()
    assert [r["rep_user_id"] for r in body["reps"]] == [str(setter.id)]
    assert body["totals"]["unattributed_cash_cents"] is None and body["totals"]["attributed_cash_cents"] is None
    assert body["totals"]["payout_cents"] == 7_500 and body["can_edit"] is False

    m = _api(db, org, member, monkeypatch, admin=False).get("/sc", params={"end": "2026-01-31"}).json()
    assert [(r["rep_user_id"], r["payout_cents"]) for r in m["reps"]] == [(str(member.id), 0)]


@pg
def test_lines_explain_a_reps_numbers_and_are_private(monkeypatch, db):
    org, closer, setter, member = _seed_team(db)
    c = _api(db, org, setter, monkeypatch, admin=False)
    mine = c.get("/sc/lines", params={"rep_user_id": str(setter.id), "start": "2026-01-01", "end": "2026-02-28"}).json()
    got = [(ln["day"], ln["role"], ln["cash_cents"], ln["pct"], ln["payout_cents"], ln["client_name"]) for ln in mine["lines"]]
    assert got == [
        ("2026-02-03", "setter", 100_000, 2.5, 2_500, "One Lee"),
        ("2026-01-03", "setter", 300_000, 2.5, 7_500, "One Lee"),
    ]
    assert c.get("/sc/lines", params={"rep_user_id": str(closer.id), "end": "2026-02-28"}).status_code == 403
    assert c.get(f"/sc/rates/{closer.id}").status_code == 403
    assert c.get(f"/sc/rates/{setter.id}").json()["history"] == [
        {"effective_from": None, "setter_pct": 2.5, "closer_pct": 0.0}
    ]


@pg
def test_rate_changes_apply_from_their_day_and_keep_past_payouts(monkeypatch, db):
    org, closer, setter, member = _seed_team(db)
    c = _api(db, org, closer, monkeypatch, admin=True)
    jan = {"start": "2026-01-01", "end": "2026-01-31"}
    r = c.put(f"/sc/rates/{closer.id}", json={"setter_pct": 0, "closer_pct": 20, "effective_from": "2026-02-01"})
    assert r.status_code == 200, r.text
    assert [h["effective_from"] for h in r.json()["history"]] == ["2026-02-01", None]
    assert _reps(c.get("/sc", params=jan).json())["closer"]["payout_cents"] == 35_000  # January unchanged
    feb = _reps(c.get("/sc", params={"start": "2026-02-01", "end": "2026-02-28"}).json())["closer"]
    assert feb["payout_cents"] == 20_000 and feb["closer_pct"] == 20.0 and feb["rate_from"] == "2026-02-01"
    span = _reps(c.get("/sc", params={"start": "2026-01-01", "end": "2026-02-28"}).json())["closer"]
    assert span["payout_cents"] == 55_000 and span["rate_changed_in_range"] is True

    # Same-day saves update the row instead of stacking duplicates.
    c.put(f"/sc/rates/{closer.id}", json={"setter_pct": 1, "closer_pct": 21, "effective_from": "2026-02-01"})
    rows = db.query(RepCommissionRate).filter_by(org_id=org.id, user_id=closer.id, effective_from=D(2026, 2, 1)).all()
    assert len(rows) == 1 and rows[0].closer_pct == Decimal("21.00")


@pg
def test_first_rate_covers_history_and_later_ones_start_today(monkeypatch, db):
    org, closer, setter, member = _seed_team(db)
    c = _api(db, org, closer, monkeypatch, admin=True)
    first = c.put(f"/sc/rates/{member.id}", json={"setter_pct": 3, "closer_pct": 8}).json()["history"]
    assert first == [{"effective_from": None, "setter_pct": 3.0, "closer_pct": 8.0}]
    second = c.put(f"/sc/rates/{member.id}", json={"setter_pct": 4, "closer_pct": 9}).json()["history"]
    today = datetime.now(timezone.utc).date().isoformat()
    assert [h["effective_from"] for h in second] == [today, None]
    back = c.put(f"/sc/rates/{member.id}", json={"setter_pct": 5, "closer_pct": 10, "all_history": True}).json()["history"]
    assert back[-1] == {"effective_from": None, "setter_pct": 5.0, "closer_pct": 10.0}


@pg
def test_only_admins_change_rates_and_only_for_org_members(monkeypatch, db):
    org, closer, setter, member = _seed_team(db)
    member_api = _api(db, org, member, monkeypatch, admin=False)
    assert member_api.put(f"/sc/rates/{member.id}", json={"setter_pct": 50, "closer_pct": 50}).status_code == 403

    admin = _api(db, org, closer, monkeypatch, admin=True)
    outsider = _user(db, _org(db), "outsider")
    assert admin.put(f"/sc/rates/{outsider.id}", json={"setter_pct": 1, "closer_pct": 1}).status_code == 422
    assert admin.put(f"/sc/rates/{setter.id}", json={"setter_pct": 101, "closer_pct": 1}).status_code == 422
    assert admin.put(f"/sc/rates/{setter.id}", json={"setter_pct": "1.234", "closer_pct": 1}).status_code == 422
    assert admin.put(f"/sc/rates/{setter.id}", json={"setter_pct": "1" * 5000, "closer_pct": 1}).status_code == 422
    far = (date.today() + timedelta(days=4000)).isoformat()
    r = admin.put(f"/sc/rates/{setter.id}", json={"setter_pct": 1, "closer_pct": 1, "effective_from": far})
    assert r.status_code == 422
    assert db.query(RepCommissionRate).filter_by(org_id=org.id, user_id=setter.id).count() == 1  # nothing written


@pg
def test_sales_data_tab_gate_and_bad_dates(monkeypatch, db):
    org, closer, setter, member = _seed_team(db)
    off = _api(db, org, closer, monkeypatch, admin=True, tab=False)
    assert off.get("/sc").status_code == 403
    assert off.put(f"/sc/rates/{setter.id}", json={"setter_pct": 1, "closer_pct": 1}).status_code == 403
    on = _api(db, org, closer, monkeypatch, admin=True)
    assert on.get("/sc", params={"start": "2026-02-01", "end": "2026-01-01"}).status_code == 400
    assert on.get("/sc", params={"end": "not-a-date"}).status_code == 400
    assert on.get("/sc").status_code == 200  # default window


@pg
def test_open_close_events_do_not_attribute_cash(monkeypatch, db):
    org = _org(db)
    rep, cl = _user(db, org, "rep"), _client(db, org)
    _close(db, org, cl, D(2026, 1, 1), closer=rep, closed=False)  # no-close / no-show outcome
    _manual(db, org, cl, datetime(2026, 1, 2, tzinfo=timezone.utc), 1000)
    body = _api(db, org, rep, monkeypatch, admin=True).get("/sc", params={"start": "2026-01-01", "end": "2026-01-31"}).json()
    assert body["totals"]["unattributed_cash_cents"] == 1000 and _reps(body)["rep"]["cash_cents"] == 0


@pg
def test_concurrent_saves_for_the_same_day_leave_one_row():
    """Two admins saving at once: ON CONFLICT keeps exactly one row and no request errors."""
    import threading

    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from tests.test_instagram_dm_ingest import PG_URL

    engine = create_engine(PG_URL, pool_size=10)
    with Session(engine) as s:
        org = Organization(id=uuid.uuid4(), name=f"sc-race-{uuid.uuid4().hex[:6]}", timezone="UTC")
        s.add(org)
        s.flush()
        rep = User(id=uuid.uuid4(), org_id=org.id, email=f"race-{uuid.uuid4().hex[:6]}@example.test")
        s.add(rep)
        s.commit()
        org_id, rep_id = org.id, rep.id
    errors, barrier = [], threading.Barrier(8)

    def save(i):
        with Session(engine) as s:
            try:
                barrier.wait()
                sc.set_rate(s, org_id, rep_id, setter_pct=i, closer_pct=i, effective_from=D(2026, 6, 1),
                            all_history=False, actor_id=rep_id, today=D(2026, 6, 1))
            except Exception as e:  # pragma: no cover - the assertion below reports it
                errors.append(e)

    threads = [threading.Thread(target=save, args=(i,)) for i in range(8)]
    try:
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        with Session(engine) as s:
            rows = s.query(RepCommissionRate).filter_by(org_id=org_id, user_id=rep_id).all()
            assert errors == [] and len(rows) == 1 and rows[0].closer_pct in {Decimal(i) for i in range(8)}
    finally:
        with Session(engine) as s:
            s.query(RepCommissionRate).filter_by(org_id=org_id).delete()
            s.query(User).filter_by(id=rep_id).delete()
            s.query(Organization).filter_by(id=org_id).delete()
            s.commit()
        engine.dispose()


def test_a_close_with_no_reps_left_is_unattributed():
    cl = uuid.uuid4()
    lines, unattributed = sc.attribute([_pay(cl, D(2026, 1, 2), 400)], {cl: [sc.Close(D(2026, 1, 1), None, None)]}, sc.RateBook([]))
    assert lines == [] and unattributed == 400


@pg
def test_deleted_reps_and_zero_amounts_are_skipped(monkeypatch, db):
    org = _org(db)
    rep, cl = _user(db, org, "rep"), _client(db, org)
    # A close whose rep was deleted (rep_user_id SET NULL) credits nobody.
    db.add(SalesActivityEvent(org_id=org.id, entry_date=D(2026, 1, 1), rep_user_id=None, rep_role="closer",
                              client_id=cl.id, is_closed=True))
    db.flush()
    _stripe(db, org, cl, _utc(2026, 1, 2), 0)
    _manual(db, org, cl, datetime(2026, 1, 3, tzinfo=timezone.utc), 800)
    body = _api(db, org, rep, monkeypatch, admin=True).get("/sc", params={"start": "2026-01-01", "end": "2026-01-31"}).json()
    assert body["totals"]["unattributed_cash_cents"] == 800 and body["reps"] == []

    ghost = User(id=uuid.uuid4(), org_id=org.id, email="ghost@example.test")  # never saved
    body = _api(db, org, ghost, monkeypatch, admin=False).get("/sc", params={"end": "2026-01-31"}).json()
    assert body["reps"] == []


@pg
def test_auto_detected_payment_already_covered_by_a_real_charge_is_not_paid_twice(db):
    org = _org(db)
    cl, other = _client(db, org), _client(db, org)
    auto = "call_library_auto"
    # Stand-in + its real Stripe charge the same day (webhook never superseded it): count once.
    _manual(db, org, cl, datetime(2026, 1, 10, 16, tzinfo=timezone.utc), 70_000, source=auto)
    _stripe(db, org, cl, _utc(2026, 1, 10, 17), 70_000)
    # Stand-in at month end, real charge 3 days later in February: still matched.
    _manual(db, org, cl, datetime(2026, 1, 30, tzinfo=timezone.utc), 50_000, source=auto)
    _stripe(db, org, cl, _utc(2026, 2, 2), 48_000)  # within 15%
    # One real charge covers one stand-in only; the second stand-in stays.
    _manual(db, org, other, datetime(2026, 1, 5, tzinfo=timezone.utc), 10_000, source=auto)
    _manual(db, org, other, datetime(2026, 1, 6, tzinfo=timezone.utc), 10_000, source=auto)
    _whop(db, org, other, _utc(2026, 1, 7), 10_000)
    # Different amount: not the same money, both count. Plain manual rows are never dropped.
    _manual(db, org, other, datetime(2026, 1, 20, tzinfo=timezone.utc), 99_000, source=auto)
    _manual(db, org, other, datetime(2026, 1, 21, tzinfo=timezone.utc), 10_000)
    got = sorted(
        (p.source, p.cents, p.day.isoformat())
        for p in sc.load_payments(db, org.id, datetime(2026, 1, 1), datetime(2026, 2, 1), timezone.utc)
    )
    assert got == [
        ("manual", 10_000, "2026-01-06"),
        ("manual", 10_000, "2026-01-21"),
        ("manual", 99_000, "2026-01-20"),
        ("stripe", 70_000, "2026-01-10"),
        ("whop", 10_000, "2026-01-07"),
    ]


# --- Rep profiles (Rep Management tab) ---------------------------------------------------------


def _sales_call(db, org, *, salesperson, closer=None, closed=False, when=None, score=70):
    from app.models.call_library_report import CallLibraryReport
    from app.models.fathom_call_record import FathomCallRecord

    when = when or datetime(2026, 1, 15, 15, tzinfo=timezone.utc)
    rec = FathomCallRecord(org_id=org.id, fathom_recording_id=int(uuid.uuid4().int % 10**9), meeting_at=when,
                           closer_user_id=closer.id if closer else None)
    db.add(rec)
    db.flush()
    db.add(CallLibraryReport(
        org_id=org.id, fathom_call_record_id=rec.id, status="complete", deal_closed=closed, call_score=score,
        report_json={
            "analysis_kind": "sales",
            "call_context": {"salesperson": salesperson},
            "discovery_audit": {"discovery_score": 60},
            "pitching_audit": {"pitch_score": 70},
            "objection_handling_audit": {"objection_score": 50, "objections": [
                {"objection_label": "too_expensive", "surface_quote": "pricey"}]},
            "weaknesses": [{"title": "Missed Emotional Probing"}],
        },
    ))
    db.flush()


@pg
def test_profiles_join_cash_and_closer_scorecards(monkeypatch, db):
    org, closer, setter, member = _seed_team(db)
    _sales_call(db, org, salesperson="Whoever", closer=closer, closed=True)  # linked by closer user id
    _sales_call(db, org, salesperson="Whoever", closer=closer)
    handle = member.email.split("@")[0]  # e.g. "member-ab12cd"
    _sales_call(db, org, salesperson=handle.replace("-", " ").title())  # name-matched to member
    _sales_call(db, org, salesperson="Freelance Fred")  # nobody in the org
    _sales_call(db, org, salesperson="")  # unassigned: never listed

    body = _api(db, org, closer, monkeypatch, admin=True).get(
        "/sc/profiles", params={"start": "2026-01-01", "end": "2026-01-31"}).json()
    by = {p["rep_user_id"]: p for p in body["profiles"]}
    assert set(by) == {str(closer.id), str(setter.id), str(member.id)}
    c = by[str(closer.id)]
    assert c["roles"] == ["closer"] and c["commission"]["payout_cents"] == 35_000
    assert c["scorecard"]["sales_calls"] == 2 and c["scorecard"]["close_rate"] == 0.5
    assert c["scorecard"]["objections_raised"] == 1  # only the call that didn't close
    s = by[str(setter.id)]
    assert s["roles"] == ["setter"] and s["scorecard"] is None
    m = by[str(member.id)]
    assert m["roles"] == ["closer"] and m["scorecard"]["sales_calls"] == 1 and m["commission"]["payout_cents"] == 0
    assert [u["name"] for u in body["unmatched_closers"]] == ["Freelance Fred"]
    assert body["profiles"][0]["rep_user_id"] == str(closer.id)  # biggest payout first


@pg
def test_member_gets_only_their_own_profile(monkeypatch, db):
    org, closer, setter, member = _seed_team(db)
    _sales_call(db, org, salesperson="x", closer=closer)
    _sales_call(db, org, salesperson="Freelance Fred")
    body = _api(db, org, setter, monkeypatch, admin=False).get("/sc/profiles", params={"end": "2026-01-31"}).json()
    assert [p["rep_user_id"] for p in body["profiles"]] == [str(setter.id)]
    assert body["unmatched_closers"] == [] and body["can_edit"] is False
    assert body["totals"]["unattributed_cash_cents"] is None
    assert _api(db, org, setter, monkeypatch, admin=False, tab=False).get("/sc/profiles").status_code == 403


def test_name_matching_needs_exactly_one_member():
    m = lambda i, name, email: SimpleNamespace(id=i, name=name, email=email)  # noqa: E731
    members = [m("1", "kailouiebadua", "kailouiebadua@x.test"), m("2", "sam", "sam@x.test"), m("3", "sam", "sam@y.test")]
    card = lambda name, uid=None, calls=1: {"name": name, "rep_user_id": uid, "unassigned": False, "sales_calls": calls}  # noqa: E731
    matched, unmatched = sc._match_scorecards(
        [card("Kai Louie-Badua"), card("Sam"), card("Ghost", uid="9"), card("Kai", uid="1", calls=5),
         card("kailouiebadua", calls=2)],
        members,
    )
    assert matched["1"]["sales_calls"] == 5  # the bigger card wins; the others stay visible as unmatched
    assert sorted(c["name"] for c in unmatched) == ["Ghost", "Kai Louie-Badua", "Sam", "kailouiebadua"]

"""Cash attributed to reps, and the commission it earns (Sales Dashboard).

Who: each client's closed `sales_activity_events` say who closed it and who set it, and when.
What: every payment collected in the window (Stripe succeeded, Whop paid, manual not
superseded) from those clients. A payment on org-local day d is credited to the closer and
setter of the client's latest close on or before d, so payment-plan installments keep paying
the reps of the deal they belong to, and a later upsell by someone else moves credit forward.
Payments before a client's first logged close are "unattributed".

Rates: `rep_commission_rates` history; the rate for a payment is the row with the latest
effective_from on or before the payment day. Payout is rounded half-up to the cent per rep
and role, never per payment, so many small installments don't drift.

See docs/features/SALES_COMMISSIONS_PRD.md.
"""
from __future__ import annotations

import bisect
import logging
import re
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Dict, Iterable, List, Optional, Tuple

from sqlalchemy import func
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.models.manual_payment import ManualPayment
from app.models.rep_commission_rate import ALL_HISTORY, RepCommissionRate
from app.models.sales_activity_event import SalesActivityEvent
from app.models.stripe_payment import StripePayment
from app.models.whop_payment import WhopPayment

logger = logging.getLogger(__name__)

LINES_LIMIT = 500
_CHUNK = 5000
_CENT = Decimal("0.01")
_HUNDRED = Decimal(100)


class CommissionError(Exception):
    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


# --- Rates -----------------------------------------------------------------------------------


def parse_pct(value) -> Decimal:
    """0–100 with at most two decimals; anything else is a 422."""
    if isinstance(value, bool) or value is None:
        raise CommissionError(422, "Rates must be numbers between 0 and 100.")
    try:
        d = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise CommissionError(422, "Rates must be numbers between 0 and 100.")
    if not d.is_finite() or d < 0 or d > 100:
        raise CommissionError(422, "Rates must be numbers between 0 and 100.")
    if d != d.quantize(_CENT):
        raise CommissionError(422, "Rates can have at most two decimal places.")
    return d.quantize(_CENT)


@dataclass(frozen=True)
class Rate:
    effective_from: date
    setter_pct: Decimal
    closer_pct: Decimal


class RateBook:
    """Every rate row for an org, answering "which rate applied on day d?"."""

    def __init__(self, rows: Iterable[RepCommissionRate]):
        self._by_user: Dict[uuid.UUID, List[Rate]] = {}
        for r in rows:
            self._by_user.setdefault(r.user_id, []).append(
                Rate(r.effective_from, Decimal(r.setter_pct or 0), Decimal(r.closer_pct or 0))
            )
        for lst in self._by_user.values():
            lst.sort(key=lambda x: x.effective_from)
        self._days = {uid: [x.effective_from for x in lst] for uid, lst in self._by_user.items()}

    @classmethod
    def load(cls, db: Session, org_id: uuid.UUID) -> "RateBook":
        return cls(db.query(RepCommissionRate).filter(RepCommissionRate.org_id == org_id).all())

    def users(self) -> List[uuid.UUID]:
        return list(self._by_user)

    def at(self, user_id: uuid.UUID, day: date) -> Optional[Rate]:
        lst = self._by_user.get(user_id)
        if not lst:
            return None
        i = bisect.bisect_right(self._days[user_id], day) - 1
        return lst[i] if i >= 0 else None

    def pct(self, user_id: uuid.UUID, day: date, role: str) -> Decimal:
        r = self.at(user_id, day)
        if r is None:
            return Decimal(0)
        return r.closer_pct if role == "closer" else r.setter_pct

    def changed_between(self, user_id: uuid.UUID, start: Optional[date], end: date) -> bool:
        """True when a new rate took effect inside (start, end]."""
        lo = start or ALL_HISTORY
        return any(lo < d <= end for d in self._days.get(user_id, []))

    def history(self, user_id: uuid.UUID) -> List[Rate]:
        return list(self._by_user.get(user_id, []))


def set_rate(
    db: Session,
    org_id: uuid.UUID,
    user_id: uuid.UUID,
    *,
    setter_pct,
    closer_pct,
    effective_from: Optional[date],
    all_history: bool,
    actor_id: uuid.UUID,
    today: date,
) -> RepCommissionRate:
    """Insert or update the rate row for (rep, effective day). Atomic under concurrent saves.

    Day defaults: a rep's first rate covers all history (so last month's payout works the
    moment rates are entered); later changes start today so past payouts don't move.
    """
    s_pct, c_pct = parse_pct(setter_pct), parse_pct(closer_pct)
    if all_history:
        day = ALL_HISTORY
    elif effective_from is not None:
        if effective_from < ALL_HISTORY or (effective_from - today).days > 3660:
            raise CommissionError(422, "Pick an effective date within the next 10 years.")
        day = effective_from
    else:
        has_any = (
            db.query(RepCommissionRate.id)
            .filter(RepCommissionRate.org_id == org_id, RepCommissionRate.user_id == user_id)
            .first()
            is not None
        )
        day = today if has_any else ALL_HISTORY

    now = datetime.now(timezone.utc)
    stmt = (
        pg_insert(RepCommissionRate.__table__)
        .values(
            id=uuid.uuid4(),
            org_id=org_id,
            user_id=user_id,
            setter_pct=s_pct,
            closer_pct=c_pct,
            effective_from=day,
            created_by_user_id=actor_id,
            created_at=now,
            updated_at=now,
        )
        .on_conflict_do_update(
            constraint="uq_rep_commission_rates_org_user_from",
            set_={
                "setter_pct": s_pct,
                "closer_pct": c_pct,
                "created_by_user_id": actor_id,
                "updated_at": now,
            },
        )
    )
    db.execute(stmt)
    db.commit()
    logger.info(
        "commission rate set org=%s rep=%s from=%s setter=%s closer=%s by=%s",
        org_id, user_id, day, s_pct, c_pct, actor_id,
    )
    return (
        db.query(RepCommissionRate)
        .filter(
            RepCommissionRate.org_id == org_id,
            RepCommissionRate.user_id == user_id,
            RepCommissionRate.effective_from == day,
        )
        .populate_existing()
        .one()
    )


# --- Payments ----------------------------------------------------------------------------------


@dataclass(frozen=True)
class Payment:
    source: str  # stripe | whop | manual
    payment_id: str
    client_id: uuid.UUID
    day: date  # org-local
    cents: int


def _local_day(ts: datetime, tz) -> date:
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(tz).date()


def _real_payments(
    db: Session, org_id: uuid.UUID, lo: datetime, hi: datetime, tz, client_ids: Optional[List[uuid.UUID]] = None
) -> List[Payment]:
    """Processor cash: Stripe succeeded with a stripe_id (unique; refunds flip the row to
    `refunded`, so they drop out) and Whop paid statuses. Optionally only some clients."""
    from app.services.whop_sync import WHOP_PAID_STATUSES, stored_or_raw_amount_cents

    out: List[Payment] = []
    chunks = [None] if client_ids is None else [client_ids[i : i + _CHUNK] for i in range(0, len(client_ids), _CHUNK)]
    for chunk in chunks:
        q = db.query(
            StripePayment.id, StripePayment.client_id, StripePayment.created_at, StripePayment.amount_cents
        ).filter(
            StripePayment.org_id == org_id,
            StripePayment.status == "succeeded",
            StripePayment.client_id.isnot(None),
            StripePayment.stripe_id.isnot(None),
            StripePayment.stripe_id != "",
            StripePayment.created_at >= lo,
            StripePayment.created_at < hi,
        )
        if chunk is not None:
            q = q.filter(StripePayment.client_id.in_(chunk))
        for pid, cid, ts, cents in q:
            if cents:
                out.append(Payment("stripe", str(pid), cid, _local_day(ts, tz), int(cents)))

        wq = db.query(WhopPayment).filter(
            WhopPayment.org_id == org_id,
            WhopPayment.client_id.isnot(None),
            func.lower(WhopPayment.status).in_(sorted(WHOP_PAID_STATUSES)),
            WhopPayment.created_at >= lo,
            WhopPayment.created_at < hi,
        )
        if chunk is not None:
            wq = wq.filter(WhopPayment.client_id.in_(chunk))
        for row in wq:
            cents = stored_or_raw_amount_cents(row)
            if cents and row.created_at is not None:
                out.append(Payment("whop", str(row.id), row.client_id, _local_day(row.created_at, tz), int(cents)))
    return out


# Same matching rule the payment webhooks use to supersede an auto-detected row.
_AUTO_SOURCE = "call_library_auto"
_AUTO_MATCH_DAYS = 7
_AUTO_MATCH_TOLERANCE_PCT = 15.0


def _drop_auto_rows_covered_by_real_cash(
    db: Session, org_id: uuid.UUID, auto: List[Payment], lo: datetime, hi: datetime, tz
) -> List[Payment]:
    """A Call Library auto-detected payment is a stand-in until the real charge lands; the
    Stripe/Whop webhook marks it superseded. When that didn't happen (e.g. the charge was
    linked to the client later), the stand-in would pay commission twice. Drop any stand-in
    that a real payment for the same client covers (same rule as the webhook), each real
    payment covering at most one stand-in. Real payments up to a week outside the window
    count, so a stand-in and its charge on either side of a month boundary still match."""
    from app.services.client_automation import _amount_and_date_match

    if not auto:
        return auto
    pad = timedelta(days=_AUTO_MATCH_DAYS + 1)
    real = _real_payments(db, org_id, lo - pad, hi + pad, tz, sorted({p.client_id for p in auto}))
    by_client: Dict[uuid.UUID, List[Payment]] = {}
    for r in real:
        by_client.setdefault(r.client_id, []).append(r)
    kept: List[Payment] = []
    for a in sorted(auto, key=lambda p: (p.day, p.payment_id)):
        pool = by_client.get(a.client_id, [])
        a_at = datetime.combine(a.day, datetime.min.time())
        hit = next(
            (
                r
                for r in pool
                if _amount_and_date_match(
                    a.cents, a_at, r.cents, datetime.combine(r.day, datetime.min.time()),
                    window_days=_AUTO_MATCH_DAYS, tolerance_pct=_AUTO_MATCH_TOLERANCE_PCT,
                )
            ),
            None,
        )
        if hit is None:
            kept.append(a)
        else:
            pool.remove(hit)
            logger.info("commissions: auto payment %s covered by %s %s, not counted", a.payment_id, hit.source, hit.payment_id)
    return kept


def load_payments(db: Session, org_id: uuid.UUID, lo: datetime, hi: datetime, tz) -> List[Payment]:
    """Client-linked cash in the naive-UTC window [lo, hi), one query per source.

    Same rules as Finances / KPI cash (processor cash above; manual rows not superseded), plus
    one guard: an auto-detected stand-in that a real charge already covers is not counted.
    """
    out = _real_payments(db, org_id, lo, hi, tz)

    lo_tz, hi_tz = lo.replace(tzinfo=timezone.utc), hi.replace(tzinfo=timezone.utc)
    paid_at = func.coalesce(ManualPayment.payment_date, ManualPayment.created_at)
    auto: List[Payment] = []
    for pid, cid, ts, cents, source in db.query(
        ManualPayment.id, ManualPayment.client_id, paid_at, ManualPayment.amount_cents, ManualPayment.source
    ).filter(
        ManualPayment.org_id == org_id,
        ManualPayment.superseded_at.is_(None),
        paid_at >= lo_tz,
        paid_at < hi_tz,
    ):
        if cents and ts is not None:
            p = Payment("manual", str(pid), cid, _local_day(ts, tz), int(cents))
            (auto if source == _AUTO_SOURCE else out).append(p)
    return out + _drop_auto_rows_covered_by_real_cash(db, org_id, auto, lo, hi, tz)


# --- Attribution -------------------------------------------------------------------------------


# Stand-in rep id for the AI setter (SWEEP Setter / Closeloop) inside attribution. Never stored
# and never returned: setter rows carry ai_setter=True with no rep. It earns cash, never commission.
AI_SETTER = uuid.UUID("00000000-0000-0000-0000-0000000000a1")


@dataclass(frozen=True)
class Close:
    day: date
    closer: Optional[uuid.UUID]
    setter: Optional[uuid.UUID]


def load_closes(
    db: Session, org_id: uuid.UUID, client_ids: Iterable[uuid.UUID], end: date
) -> Dict[uuid.UUID, List[Close]]:
    """Per client, its closes on or before `end`, oldest first. Rows logged the same day for
    the same client are one close; the latest closer / setter row of that day wins."""
    ids = list({c for c in client_ids if c is not None})
    by_client_day: Dict[Tuple[uuid.UUID, date], Dict[str, Tuple[datetime, Optional[uuid.UUID]]]] = {}
    for i in range(0, len(ids), _CHUNK):
        for cid, day, role, rep, created, ai in db.query(
            SalesActivityEvent.client_id,
            SalesActivityEvent.entry_date,
            SalesActivityEvent.rep_role,
            SalesActivityEvent.rep_user_id,
            SalesActivityEvent.created_at,
            SalesActivityEvent.ai_setter,
        ).filter(
            SalesActivityEvent.org_id == org_id,
            SalesActivityEvent.is_closed.is_(True),
            SalesActivityEvent.client_id.in_(ids[i : i + _CHUNK]),
            SalesActivityEvent.entry_date <= end,
        ):
            slot = by_client_day.setdefault((cid, day), {})
            key = "closer" if role == "closer" else "setter"
            prev = slot.get(key)
            stamp = created or datetime.min
            if prev is None or stamp >= prev[0]:
                slot[key] = (stamp, AI_SETTER if (ai and key == "setter") else rep)
    out: Dict[uuid.UUID, List[Close]] = {}
    for (cid, day), slot in by_client_day.items():
        closer = slot.get("closer", (None, None))[1]
        setter = slot.get("setter", (None, None))[1]
        if closer is None and setter is None:
            continue
        out.setdefault(cid, []).append(Close(day, closer, setter))
    for lst in out.values():
        lst.sort(key=lambda c: c.day)
    return out


@dataclass(frozen=True)
class Line:
    payment: Payment
    rep_user_id: uuid.UUID
    role: str  # closer | setter
    close_day: date
    pct: Decimal

    @property
    def payout(self) -> Decimal:
        return Decimal(self.payment.cents) * self.pct / _HUNDRED


def attribute(
    payments: List[Payment], closes: Dict[uuid.UUID, List[Close]], rates: RateBook
) -> Tuple[List[Line], int]:
    """Credit each payment to its deal's reps. Returns (lines, unattributed cents)."""
    lines: List[Line] = []
    unattributed = 0
    days_by_client = {cid: [c.day for c in lst] for cid, lst in closes.items()}
    for p in payments:
        deal_list = closes.get(p.client_id) or []
        i = bisect.bisect_right(days_by_client.get(p.client_id, []), p.day) - 1
        if i < 0:
            unattributed += p.cents
            continue
        deal = deal_list[i]
        credited = False
        if deal.closer is not None:
            lines.append(Line(p, deal.closer, "closer", deal.day, rates.pct(deal.closer, p.day, "closer")))
            credited = True
        if deal.setter == AI_SETTER:
            # Set by the AI setter: the cash counts as attributed, nobody earns a setter cut.
            lines.append(Line(p, AI_SETTER, "setter", deal.day, Decimal(0)))
            credited = True
        elif deal.setter is not None and deal.setter != deal.closer:
            lines.append(Line(p, deal.setter, "setter", deal.day, rates.pct(deal.setter, p.day, "setter")))
            credited = True
        if not credited:
            unattributed += p.cents
    return lines, unattributed


def to_cents(d: Decimal) -> int:
    return int(d.quantize(Decimal(1), rounding=ROUND_HALF_UP))


def credited_lines(
    db: Session, org_id: uuid.UUID, *, lo: datetime, hi: datetime, end: date, tz
) -> Tuple[List[Line], int, RateBook]:
    payments = load_payments(db, org_id, lo, hi, tz)
    closes = load_closes(db, org_id, (p.client_id for p in payments), end)
    rates = RateBook.load(db, org_id)
    lines, unattributed = attribute(payments, closes, rates)
    return lines, unattributed, rates


def summarize(
    db: Session,
    org_id: uuid.UUID,
    *,
    start: Optional[date],
    end: date,
    lo: datetime,
    hi: datetime,
    tz,
    viewer_id: uuid.UUID,
    is_admin: bool,
    extra_rep_ids: Iterable[uuid.UUID] = (),
) -> dict:
    """Per-rep cash, rates and payout. `extra_rep_ids` adds reps with no cash or rate yet
    (e.g. closers who only have calls), admins only."""
    from app.models.user import User
    from app.services.org_members import user_display_name

    lines, unattributed, rates = credited_lines(db, org_id, lo=lo, hi=hi, end=end, tz=tz)

    acc: Dict[uuid.UUID, dict] = {}

    def bucket(uid: uuid.UUID) -> dict:
        return acc.setdefault(
            uid,
            {
                "closer_cash": 0,
                "setter_cash": 0,
                "closer_pay": Decimal(0),
                "setter_pay": Decimal(0),
                "closer_clients": set(),
                "setter_clients": set(),
            },
        )

    ai_cash = 0
    ai_clients: set = set()
    for ln in lines:
        if ln.rep_user_id == AI_SETTER:
            ai_cash += ln.payment.cents
            ai_clients.add(ln.payment.client_id)
            continue
        b = bucket(ln.rep_user_id)
        b[f"{ln.role}_cash"] += ln.payment.cents
        b[f"{ln.role}_pay"] += ln.payout
        b[f"{ln.role}_clients"].add(ln.payment.client_id)

    if is_admin:
        # Reps with no cash this period still show, so admins can set rates before a first sale.
        rep_ids = set(acc) | set(rates.users())
        rep_ids |= {
            rid
            for (rid,) in db.query(SalesActivityEvent.rep_user_id)
            .filter(SalesActivityEvent.org_id == org_id, SalesActivityEvent.rep_user_id.isnot(None))
            .distinct()
        }
        rep_ids |= set(extra_rep_ids)
    else:
        rep_ids = {viewer_id}

    users = {u.id: u for u in db.query(User).filter(User.id.in_(rep_ids)).all()} if rep_ids else {}
    reps = []
    for uid in rep_ids:
        if uid not in users:
            continue  # deleted user
        b = acc.get(uid) or bucket(uid)
        current = rates.at(uid, end)
        closer_payout, setter_payout = to_cents(b["closer_pay"]), to_cents(b["setter_pay"])
        reps.append(
            {
                "rep_user_id": str(uid),
                "rep_name": user_display_name(users[uid]),
                "rep_email": users[uid].email,
                "closer_cash_cents": b["closer_cash"],
                "setter_cash_cents": b["setter_cash"],
                "cash_cents": b["closer_cash"] + b["setter_cash"],
                "closer_clients": len(b["closer_clients"]),
                "setter_clients": len(b["setter_clients"]),
                "closer_pct": float(current.closer_pct) if current else None,
                "setter_pct": float(current.setter_pct) if current else None,
                "rate_from": (
                    None
                    if current is None or current.effective_from == ALL_HISTORY
                    else current.effective_from.isoformat()
                ),
                "rate_changed_in_range": rates.changed_between(uid, start, end),
                "closer_payout_cents": closer_payout,
                "setter_payout_cents": setter_payout,
                "payout_cents": closer_payout + setter_payout,
            }
        )
    reps.sort(key=lambda x: (-x["cash_cents"], x["rep_name"].lower()))

    # Each payment once, even when a closer and a setter both earn on it.
    attributed = sum({(ln.payment.source, ln.payment.payment_id): ln.payment.cents for ln in lines}.values())
    totals = {
        "closer_cash_cents": sum(r["closer_cash_cents"] for r in reps),
        "setter_cash_cents": sum(r["setter_cash_cents"] for r in reps),
        "payout_cents": sum(r["payout_cents"] for r in reps),
        "attributed_cash_cents": attributed if is_admin else None,
        "unattributed_cash_cents": unattributed if is_admin else None,
        # Cash from leads the AI setter booked (no setter commission on it).
        "ai_set_cash_cents": ai_cash if is_admin else None,
        "ai_set_clients": len(ai_clients) if is_admin else None,
    }
    return {
        "range_start": start.isoformat() if start else None,
        "range_end": end.isoformat(),
        "currency": "usd",
        "can_edit": is_admin,
        "totals": totals,
        "reps": reps,
    }


def lines_for_rep(
    db: Session,
    org_id: uuid.UUID,
    rep_user_id: uuid.UUID,
    *,
    lo: datetime,
    hi: datetime,
    end: date,
    tz,
) -> dict:
    from app.models.client import Client

    lines, _, _ = credited_lines(db, org_id, lo=lo, hi=hi, end=end, tz=tz)
    mine = [ln for ln in lines if ln.rep_user_id == rep_user_id]
    mine.sort(key=lambda ln: (ln.payment.day, ln.payment.payment_id), reverse=True)
    total = len(mine)
    mine = mine[:LINES_LIMIT]
    cids = list({ln.payment.client_id for ln in mine})
    names: Dict[uuid.UUID, str] = {}
    for i in range(0, len(cids), _CHUNK):
        for cid, first, last, email in db.query(Client.id, Client.first_name, Client.last_name, Client.email).filter(
            Client.org_id == org_id, Client.id.in_(cids[i : i + _CHUNK])
        ):
            names[cid] = " ".join(p for p in (first, last) if p).strip() or (email or "Client")
    return {
        "rep_user_id": str(rep_user_id),
        "total": total,
        "truncated": total > len(mine),
        "lines": [
            {
                "payment_id": ln.payment.payment_id,
                "source": ln.payment.source,
                "client_id": str(ln.payment.client_id),
                "client_name": names.get(ln.payment.client_id, "Client"),
                "day": ln.payment.day.isoformat(),
                "close_day": ln.close_day.isoformat(),
                "role": ln.role,
                "cash_cents": ln.payment.cents,
                "pct": float(ln.pct),
                "payout_cents": to_cents(ln.payout),
            }
            for ln in mine
        ],
    }


# --- Rep profiles (Rep Management tab) ---------------------------------------------------------


def _norm_name(value: Optional[str]) -> str:
    return re.sub(r"[^a-z0-9]", "", (value or "").lower())


def _match_scorecards(cards: List[dict], members) -> Tuple[Dict[str, dict], List[dict]]:
    """Scorecard per org member. A card is linked by the call's closer user id, else by the
    audit's salesperson name when it equals exactly one member's name or email handle
    ("Kai Louie-Badua" ~ kailouiebadua@...). Returns ({user_id: card}, unmatched cards)."""
    member_ids = {m.id for m in members}
    by_name: Dict[str, set] = {}
    for m in members:
        for key in {_norm_name(m.name), _norm_name((m.email or "").split("@")[0])}:
            if key:
                by_name.setdefault(key, set()).add(m.id)
    matched: Dict[str, dict] = {}
    unmatched: List[dict] = []
    for card in cards:
        uid = card.get("rep_user_id")
        if not uid and not card.get("unassigned"):
            hits = by_name.get(_norm_name(card.get("name")), set())
            uid = next(iter(hits)) if len(hits) == 1 else None
        if uid and uid in member_ids:
            prev = matched.get(uid)
            # A rep with both linked and name-only calls: keep the bigger card, never drop calls silently.
            if prev is None or card["sales_calls"] > prev["sales_calls"]:
                if prev is not None:
                    unmatched.append(prev)
                matched[uid] = card
            else:
                unmatched.append(card)
        else:
            unmatched.append(card)
    return matched, unmatched


def _ai_connected(db: Session, org_id: uuid.UUID) -> bool:
    from app.services.sales_credit import ai_setter_connected

    return ai_setter_connected(db, org_id)


def rep_profiles(
    db: Session,
    org_id: uuid.UUID,
    *,
    start: Optional[date],
    end: date,
    lo: datetime,
    hi: datetime,
    tz,
    viewer_id: uuid.UUID,
    is_admin: bool,
) -> dict:
    """One profile per rep: cash attributed + payout (always) and closer scorecard (when the
    rep closed calls in the range). Admins get every rep plus closers on calls that couldn't
    be tied to a member; members get only their own profile."""
    from app.services.org_members import list_org_member_options
    from app.services.sales_dashboard_service import build_sales_dashboard

    members = list_org_member_options(db, org_id)
    dash = build_sales_dashboard(db, org_id, window=(lo, hi))
    cards, unmatched = _match_scorecards(dash.get("reps") or [], members)

    money = summarize(
        db, org_id, start=start, end=end, lo=lo, hi=hi, tz=tz,
        viewer_id=viewer_id, is_admin=is_admin,
        extra_rep_ids=[uuid.UUID(uid) for uid in cards],
    )
    profiles = []
    for row in money["reps"]:
        card = cards.get(row["rep_user_id"])
        roles = []
        if card is not None or row["closer_clients"]:
            roles.append("closer")
        if row["setter_clients"]:
            roles.append("setter")
        profiles.append(
            {
                "rep_user_id": row["rep_user_id"],
                "name": row["rep_name"],
                "email": row["rep_email"],
                "roles": roles,
                "commission": row,
                "scorecard": card,
            }
        )
    profiles.sort(key=lambda p: (-p["commission"]["payout_cents"], -p["commission"]["cash_cents"],
                                 -((p["scorecard"] or {}).get("sales_calls") or 0), p["name"].lower()))
    return {
        "range_start": money["range_start"],
        "range_end": money["range_end"],
        "currency": money["currency"],
        "can_edit": is_admin,
        "totals": money["totals"],
        "profiles": profiles,
        # The org runs an AI setter (SWEEP Setter / Closeloop): admins see what it set.
        "ai_setter_connected": _ai_connected(db, org_id) if is_admin else False,
        # Closers named on calls but not tied to a member (admins only).
        "unmatched_closers": [c for c in unmatched if not c.get("unassigned")] if is_admin else [],
    }

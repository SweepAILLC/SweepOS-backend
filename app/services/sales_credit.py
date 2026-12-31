"""Who set and who closed a deal: the setter rule at close time, and an admin's "Fix credit".

Setter rule (used by the Close Survey and Call Library auto-close when they log a close):
1. A rep who claimed the booking on their end-of-day form.
2. Else whoever owned the lead's Instagram conversation when it booked (Client.setter_user_id,
   stamped by app.services.instagram_dm_assignment).
3. Else the AI setter, when the org runs one (SWEEP Setter or a Closeloop connection) and no
   teammate worked the thread from Sweep: the lead's replies came only from the business
   account, which is where the AI setter sends from. Meta doesn't say which app sent a
   business message, so replies typed in the Instagram app look the same as the AI's; an
   admin fixes those cases here.
4. Else nobody.

The AI setter earns setter credit (the cash shows as "set by AI") but no commission.

Fix credit: an admin moves a close's closer and/or setter. Every row of that close (same
client, same day) is updated in one transaction under a row lock, and each change is written
to sales_credit_changes. The by-rep KPI dashboard reads the same rows, so it moves too.
"""
from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import date, datetime
from typing import Dict, List, Optional, Tuple

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.models.client import Client
from app.models.instagram_conversation import InstagramConversation
from app.models.instagram_dm_event import InstagramDmEvent
from app.models.oauth_token import OAuthProvider, OAuthToken
from app.models.sales_activity_event import SalesActivityEvent
from app.models.sales_credit_change import SalesCreditChange
from app.models.sweep_setter_account import SweepSetterAccount, SweepSetterStatus

logger = logging.getLogger(__name__)

NOTE_MAX = 500
HISTORY_LIMIT = 20
AI_NAME = "SWEEP Setter (AI)"
UNSET = object()


class CreditError(Exception):
    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


@dataclass(frozen=True)
class SetterCredit:
    user_id: Optional[uuid.UUID]
    ai: bool
    reason: str


def ai_setter_connected(db: Session, org_id: uuid.UUID) -> bool:
    """The org runs an AI setter: a live SWEEP Setter account or a Closeloop connection."""
    live = (
        db.query(SweepSetterAccount.id)
        .filter(SweepSetterAccount.org_id == org_id, SweepSetterAccount.status == SweepSetterStatus.LIVE)
        .first()
    )
    if live is not None:
        return True
    return (
        db.query(OAuthToken.id)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.CLOSELOOP)
        .first()
        is not None
    )


def dm_activity(db: Session, org_id: uuid.UUID, client_id: uuid.UUID) -> Optional[dict]:
    """The lead's Instagram thread(s) in the SWEEP Setter inbox: who owned it and who replied."""
    convos = (
        db.query(InstagramConversation)
        .filter(
            InstagramConversation.org_id == org_id,
            InstagramConversation.client_id == client_id,
            InstagramConversation.last_message_at.isnot(None),  # not deleted in Sweep
        )
        .all()
    )
    if not convos:
        return None
    ids = [c.id for c in convos]
    lead = business = 0
    team: Dict[uuid.UUID, int] = {}
    for direction, sent_by, rep, n in (
        db.query(
            InstagramDmEvent.direction,
            InstagramDmEvent.sent_by,
            InstagramDmEvent.rep_user_id,
            func.count(InstagramDmEvent.id),
        )
        .filter(InstagramDmEvent.org_id == org_id, InstagramDmEvent.conversation_id.in_(ids))
        .group_by(InstagramDmEvent.direction, InstagramDmEvent.sent_by, InstagramDmEvent.rep_user_id)
    ):
        if direction == "inbound":
            lead += n
        elif sent_by == "human_sweep" and rep is not None:
            team[rep] = team.get(rep, 0) + n
        else:
            business += n
    main = max(convos, key=lambda c: c.last_message_at.timestamp() if c.last_message_at else 0.0)
    return {
        "username": main.participant_username,
        "owner_user_id": main.assigned_rep_user_id,
        "first_message_at": min((c.first_message_at for c in convos if c.first_message_at), default=None),
        "pitched_at": min((c.pitched_at for c in convos if c.pitched_at), default=None),
        "lead_messages": lead,
        # Replies sent from the business account outside Sweep: the AI setter or the Instagram app.
        "business_messages": business,
        "team_messages": team,
    }


def resolve_setter(
    db: Session, org_id: uuid.UUID, client_id: uuid.UUID, *, activity: object = UNSET
) -> SetterCredit:
    from app.services.kpi_integration_sync import find_setter_claim_for_client

    booked_by = db.query(Client.setter_user_id).filter(Client.id == client_id, Client.org_id == org_id).scalar()
    claim = find_setter_claim_for_client(db, org_id, client_id)
    if claim is not None:
        if claim == booked_by:
            return SetterCredit(claim, False, "Owned the lead's Instagram conversation when it booked.")
        return SetterCredit(claim, False, "Claimed the booking on their end-of-day form.")
    act = dm_activity(db, org_id, client_id) if activity is UNSET else activity
    if act and act["business_messages"] and not act["team_messages"] and ai_setter_connected(db, org_id):
        return SetterCredit(
            None,
            True,
            "SWEEP Setter (AI) ran the Instagram conversation: nobody on the team owned it or replied from Sweep.",
        )
    return SetterCredit(None, False, "No end-of-day claim, conversation owner or AI setter conversation found.")


def setter_event_kwargs(credit: SetterCredit, closer_id: Optional[uuid.UUID]) -> Optional[dict]:
    """Fields for the setter SalesActivityEvent written next to a closer row, or None for no row.
    One person who both set and closed the lead gets the close once, as closer."""
    if credit.ai:
        return {"rep_user_id": None, "ai_setter": True}
    if credit.user_id is not None and credit.user_id != closer_id:
        return {"rep_user_id": credit.user_id, "ai_setter": False}
    return None


# --- Fix credit -----------------------------------------------------------------------------------


def _group(db: Session, org_id: uuid.UUID, client_id: uuid.UUID, close_day: date, *, lock: bool = False):
    q = db.query(SalesActivityEvent).filter(
        SalesActivityEvent.org_id == org_id,
        SalesActivityEvent.client_id == client_id,
        SalesActivityEvent.entry_date == close_day,
        SalesActivityEvent.is_closed.is_(True),
    )
    if lock:
        q = q.with_for_update()
    return sorted(q.all(), key=lambda r: (r.created_at or datetime.min, str(r.id)))


def _current(rows) -> Tuple[Optional[uuid.UUID], Tuple[Optional[uuid.UUID], bool]]:
    """(closer, (setter, setter_is_ai)) as attribution reads them: the latest row of each role."""
    closer: Optional[uuid.UUID] = None
    setter: Tuple[Optional[uuid.UUID], bool] = (None, False)
    for r in rows:
        if r.rep_role == "closer":
            closer = r.rep_user_id
        else:
            setter = (None, True) if r.ai_setter else (r.rep_user_id, False)
    return closer, setter


def _person(uid: Optional[uuid.UUID], names: Dict[str, str]) -> Optional[dict]:
    if uid is None:
        return None
    return {"user_id": str(uid), "name": names.get(str(uid), "Former teammate")}


def get_credit(db: Session, org_id: uuid.UUID, client_id: uuid.UUID, close_day: date) -> dict:
    from app.services.org_members import list_org_member_options

    rows = _group(db, org_id, client_id, close_day)
    if not rows:
        raise CreditError(404, "No closed deal for this client on that day.")
    client = db.query(Client).filter(Client.id == client_id, Client.org_id == org_id).first()
    members = list_org_member_options(db, org_id)
    names = {m.id: m.name for m in members}
    closer, (setter, setter_ai) = _current(rows)
    act = dm_activity(db, org_id, client_id)
    suggestion = resolve_setter(db, org_id, client_id, activity=act)
    history = (
        db.query(SalesCreditChange)
        .filter(
            SalesCreditChange.org_id == org_id,
            SalesCreditChange.client_id == client_id,
            SalesCreditChange.close_day == close_day,
        )
        .order_by(SalesCreditChange.created_at.desc())
        .limit(HISTORY_LIMIT)
        .all()
    )

    def who(uid: Optional[uuid.UUID], ai: bool) -> str:
        if ai:
            return AI_NAME
        return names.get(str(uid), "Former teammate") if uid else "Nobody"

    name = ""
    if client is not None:
        name = " ".join(p for p in (client.first_name, client.last_name) if p).strip() or (client.email or "")
    return {
        "client_id": str(client_id),
        "client_name": name or "Client",
        "close_day": close_day.isoformat(),
        "closer": _person(closer, names),
        "setter": {"ai": True, "user_id": None, "name": AI_NAME} if setter_ai else _person(setter, names),
        "suggested_setter": {
            "ai": suggestion.ai,
            "user_id": str(suggestion.user_id) if suggestion.user_id else None,
            "name": who(suggestion.user_id, suggestion.ai) if (suggestion.ai or suggestion.user_id) else None,
            "reason": suggestion.reason,
        },
        "ai_setter_connected": ai_setter_connected(db, org_id),
        "dm": (
            {
                "username": act["username"],
                "owner": _person(act["owner_user_id"], names),
                "booked_by": _person(client.setter_user_id if client else None, names),
                "first_message_at": act["first_message_at"].isoformat() if act["first_message_at"] else None,
                "pitched_at": act["pitched_at"].isoformat() if act["pitched_at"] else None,
                "lead_messages": act["lead_messages"],
                "business_messages": act["business_messages"],
                "team_messages": sorted(
                    ({**_person(uid, names), "count": n} for uid, n in act["team_messages"].items()),
                    key=lambda t: -t["count"],
                ),
            }
            if act
            else None
        ),
        "members": [{"user_id": m.id, "name": m.name} for m in members],
        "history": [
            {
                "role": h.role,
                "from": who(h.from_user_id, h.from_ai),
                "to": who(h.to_user_id, h.to_ai),
                "by": names.get(str(h.changed_by_user_id), "Former teammate") if h.changed_by_user_id else None,
                "note": h.note,
                "at": h.created_at.isoformat() if h.created_at else None,
            }
            for h in history
        ],
    }


def fix_credit(
    db: Session,
    org_id: uuid.UUID,
    client_id: uuid.UUID,
    close_day: date,
    *,
    actor_id: uuid.UUID,
    closer: object = UNSET,  # uuid | None (nobody) | UNSET (leave as is)
    setter: object = UNSET,  # uuid | "ai" | None (nobody) | UNSET (leave as is)
    note: Optional[str] = None,
) -> dict:
    from app.services.org_members import list_org_member_options

    member_ids = {m.id for m in list_org_member_options(db, org_id)}
    for uid in (closer, setter):
        if isinstance(uid, uuid.UUID) and str(uid) not in member_ids:
            raise CreditError(422, "Pick someone on your team.")
    if setter == "ai" and not ai_setter_connected(db, org_id):
        raise CreditError(422, "This organization doesn't run an AI setter.")
    note = (note or "").strip()[:NOTE_MAX] or None

    # Row lock on this close for the rest of the request: two admins fixing the same deal at once
    # apply one after the other. Errors and no-op saves return without writing; the request's
    # session ends right after and releases the lock.
    rows = _group(db, org_id, client_id, close_day, lock=True)
    if not rows:
        raise CreditError(404, "No closed deal for this client on that day.")
    cur_closer, (cur_setter, cur_ai) = _current(rows)
    new_closer = cur_closer if closer is UNSET else closer
    if setter is UNSET:
        new_setter, new_ai = cur_setter, cur_ai
    elif setter == "ai":
        new_setter, new_ai = None, True
    else:
        new_setter, new_ai = setter, False
    if new_setter is not None and new_setter == new_closer:
        raise CreditError(
            422, "That person is the closer. Someone who set and closed a deal is credited once, as closer."
        )

    base = next((r for r in reversed(rows) if r.rep_role == "closer"), rows[-1])
    changes: List[SalesCreditChange] = []

    def log(role: str, f_uid, f_ai: bool, t_uid, t_ai: bool) -> None:
        changes.append(
            SalesCreditChange(
                org_id=org_id, client_id=client_id, close_day=close_day, role=role,
                from_user_id=f_uid, from_ai=f_ai, to_user_id=t_uid, to_ai=t_ai,
                note=note, changed_by_user_id=actor_id,
            )
        )

    def new_row(role: str, uid: Optional[uuid.UUID], ai: bool) -> SalesActivityEvent:
        return SalesActivityEvent(
            org_id=org_id, entry_date=close_day, rep_user_id=uid, rep_role=role, client_id=client_id,
            cash_collected_cents=base.cash_collected_cents, is_closed=True, source="credit_fix", ai_setter=ai,
        )

    if new_closer != cur_closer:
        closer_rows = [r for r in rows if r.rep_role == "closer"]
        for r in closer_rows:
            r.rep_user_id = new_closer
        if not closer_rows and new_closer is not None:
            db.add(new_row("closer", new_closer, False))
        log("closer", cur_closer, False, new_closer, False)

    if (new_setter, new_ai) != (cur_setter, cur_ai):
        setter_rows = [r for r in rows if r.rep_role != "closer"]
        if new_setter is None and not new_ai:
            for r in setter_rows:
                db.delete(r)
        elif setter_rows:
            for r in setter_rows:
                r.rep_user_id, r.ai_setter = new_setter, new_ai
        else:
            db.add(new_row("setter", new_setter, new_ai))
        log("setter", cur_setter, cur_ai, new_setter, new_ai)

    if not changes:
        return get_credit(db, org_id, client_id, close_day)
    db.add_all(changes)
    db.commit()
    logger.info(
        "sales_credit fix org=%s client=%s day=%s roles=%s by=%s",
        org_id, client_id, close_day, ",".join(c.role for c in changes), actor_id,
    )
    return get_credit(db, org_id, client_id, close_day)


def call_credits(db: Session, org_id: uuid.UUID, rows) -> Dict[str, dict]:
    """Closer and setter for each Call Library row (CallLibraryReport with its Fathom record
    loaded), keyed by report id. Three queries for the whole page, never one per row.

    Closer: the closer credited on the deal this call closed (a close logged from the call,
    including any Fix credit), else the call's host, else the org member whose name or email
    handle equals the audit's salesperson name (only when exactly one member does).
    Setter: the setter credited on the client's latest close (the AI setter included), else
    whoever owned the lead's Instagram conversation when it booked, else nobody.
    Each person carries `basis` (deal | host | audit | dm_owner) so the UI can say where it came from.
    """
    from app.services.org_members import list_org_member_options
    from app.services.sales_commissions import AI_SETTER, _norm_name, load_closes
    from app.services.sales_dashboard_service import salesperson_of

    client_of: Dict[str, Optional[uuid.UUID]] = {}
    host_of: Dict[str, Optional[uuid.UUID]] = {}
    spoken_of: Dict[str, str] = {}
    for row in rows:
        rec = getattr(row, "fathom_call_record", None)
        client_of[str(row.id)] = rec.client_id if rec is not None else None
        host_of[str(row.id)] = rec.closer_user_id if rec is not None else None
        report = row.report_json if isinstance(getattr(row, "report_json", None), dict) else {}
        spoken_of[str(row.id)] = _norm_name(salesperson_of(report))
    if not client_of:
        return {}

    # A close logged from the call: its client and day (the latest, if it was logged twice).
    # The close's client wins over the Fathom record's, which may be missing or stale.
    linked: Dict[str, Tuple[uuid.UUID, date]] = {}
    for rid, cid, day in (
        db.query(
            SalesActivityEvent.call_library_report_id,
            SalesActivityEvent.client_id,
            SalesActivityEvent.entry_date,
        )
        .filter(
            SalesActivityEvent.org_id == org_id,
            SalesActivityEvent.is_closed.is_(True),
            SalesActivityEvent.call_library_report_id.in_([row.id for row in rows]),
            SalesActivityEvent.client_id.isnot(None),
        )
        .all()
    ):
        key = str(rid)
        if key not in linked or day > linked[key][1]:
            linked[key] = (cid, day)
    for key, (cid, _day) in linked.items():
        client_of[key] = cid

    client_ids = {c for c in client_of.values() if c is not None}
    closes = load_closes(db, org_id, client_ids, date.max) if client_ids else {}
    owners: Dict[uuid.UUID, Optional[uuid.UUID]] = (
        dict(
            db.query(Client.id, Client.setter_user_id)
            .filter(Client.org_id == org_id, Client.id.in_(client_ids))
            .all()
        )
        if client_ids
        else {}
    )
    members = list_org_member_options(db, org_id)
    names = {m.id: m.name for m in members}
    by_name: Dict[str, set] = {}
    for m in members:
        for key in {_norm_name(m.name), _norm_name((m.email or "").split("@")[0])}:
            if key:
                by_name.setdefault(key, set()).add(m.id)

    def named(rid: str) -> Optional[uuid.UUID]:
        hits = by_name.get(spoken_of.get(rid) or "", set())
        return uuid.UUID(next(iter(hits))) if len(hits) == 1 else None

    def person(uid: Optional[uuid.UUID], basis: str) -> Optional[dict]:
        if uid is None:
            return None
        if uid == AI_SETTER:
            return {"user_id": None, "name": AI_NAME, "ai": True, "basis": basis}
        return {"user_id": str(uid), "name": names.get(str(uid), "Former teammate"), "ai": False, "basis": basis}

    out: Dict[str, dict] = {}
    for rid, cid in client_of.items():
        mine = closes.get(cid, []) if cid is not None else []
        day = linked[rid][1] if rid in linked else None
        deal = next((c for c in mine if c.day == day), None)
        if deal is not None and deal.closer is not None:
            closer = person(deal.closer, "deal")
        elif host_of[rid] is not None:
            closer = person(host_of[rid], "host")
        else:
            closer = person(named(rid), "audit")
        source = deal or (mine[-1] if mine else None)
        if source is not None and source.setter is not None:
            setter = person(source.setter, "deal")
        else:
            setter = person(owners.get(cid), "dm_owner") if cid is not None else None
        out[rid] = {"closer": closer, "setter": setter}
    return out

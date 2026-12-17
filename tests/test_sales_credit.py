"""Setter rule (EOD claim, DM owner, AI setter) and the admin "Fix credit" control."""
import uuid
from datetime import date as D
from datetime import datetime, timezone

from app.models.instagram_conversation import InstagramConversation
from app.models.instagram_dm_event import InstagramDmEvent
from app.models.rep_commission_rate import ALL_HISTORY, RepCommissionRate
from app.models.sales_activity_event import SalesActivityEvent
from app.models.sales_credit_change import SalesCreditChange
from app.models.sweep_setter_account import SweepSetterAccount, SweepSetterStatus
from app.services import sales_commissions as sc
from app.services import sales_credit as cr
from tests.test_instagram_dm_ingest import db, pg  # noqa: F401
from tests.test_sales_commissions import _api, _client, _close, _manual, _org, _user

DAY = D(2026, 1, 3)


def _thread(db, org, client, *, owner=None, business=0, team=None, lead=2):
    convo = InstagramConversation(
        org_id=org.id, ig_thread_id=uuid.uuid4().hex, client_id=client.id, participant_username="lead_1",
        assigned_rep_user_id=owner.id if owner else None,
        first_message_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        last_message_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
    )
    db.add(convo)
    db.flush()

    def msg(direction, sent_by, rep=None):
        db.add(InstagramDmEvent(
            org_id=org.id, conversation_id=convo.id, direction=direction, sent_by=sent_by,
            sent_at=datetime(2026, 1, 1, tzinfo=timezone.utc), rep_user_id=rep.id if rep else None,
            raw_ig_message_id=uuid.uuid4().hex,
        ))

    for _ in range(lead):
        msg("inbound", "lead")
    for _ in range(business):
        msg("outbound", "business")
    for rep, n in (team or {}).items():
        for _ in range(n):
            msg("outbound", "human_sweep", rep)
    db.flush()
    return convo


def _ai_live(db, org):
    db.add(SweepSetterAccount(org_id=org.id, status=SweepSetterStatus.LIVE, slug=f"s{uuid.uuid4().hex[:8]}"))
    db.flush()


def _rows(db, client):
    return {
        (r.rep_role, r.rep_user_id, r.ai_setter)
        for r in db.query(SalesActivityEvent).filter(SalesActivityEvent.client_id == client.id)
    }


# --- setter rule -----------------------------------------------------------------------------------


@pg
def test_ai_setter_gets_credit_only_when_it_ran_the_thread(db):
    org = _org(db)
    rep = _user(db, org, "rep")
    alone, worked, quiet = _client(db, org, "Alone"), _client(db, org, "Worked"), _client(db, org, "Quiet")
    _thread(db, org, alone, business=4)
    _thread(db, org, worked, business=4, team={rep: 1})
    _thread(db, org, quiet, business=0)

    # No AI setter connected: nobody.
    none = cr.resolve_setter(db, org.id, alone.id)
    assert none.user_id is None and not none.ai

    _ai_live(db, org)
    assert cr.resolve_setter(db, org.id, alone.id).ai
    # A teammate replied from Sweep: not the AI's booking.
    assert not cr.resolve_setter(db, org.id, worked.id).ai
    # Nothing sent from the business account: nothing for the AI to have done.
    assert not cr.resolve_setter(db, org.id, quiet.id).ai
    # No Instagram thread at all.
    assert not cr.resolve_setter(db, org.id, _client(db, org, "Walkin").id).ai


@pg
def test_dm_owner_at_booking_beats_the_ai(db):
    org = _org(db)
    owner = _user(db, org, "owner")
    lead = _client(db, org)
    lead.setter_user_id = owner.id
    _thread(db, org, lead, owner=owner, business=3)
    _ai_live(db, org)
    credit = cr.resolve_setter(db, org.id, lead.id)
    assert credit.user_id == owner.id and not credit.ai and "Instagram" in credit.reason


@pg
def test_end_of_day_claim_reason(db, monkeypatch):
    org = _org(db)
    rep = _user(db, org, "rep")
    lead = _client(db, org)
    monkeypatch.setattr("app.services.kpi_integration_sync.find_setter_claim_for_client", lambda *_a: rep.id)
    credit = cr.resolve_setter(db, org.id, lead.id)
    assert credit.user_id == rep.id and "end-of-day" in credit.reason


def test_setter_event_kwargs():
    a, b = uuid.uuid4(), uuid.uuid4()
    assert cr.setter_event_kwargs(cr.SetterCredit(None, True, ""), a) == {"rep_user_id": None, "ai_setter": True}
    assert cr.setter_event_kwargs(cr.SetterCredit(b, False, ""), a) == {"rep_user_id": b, "ai_setter": False}
    assert cr.setter_event_kwargs(cr.SetterCredit(a, False, ""), a) is None  # set and closed: closer only
    assert cr.setter_event_kwargs(cr.SetterCredit(None, False, ""), a) is None


@pg
def test_closeloop_connection_counts_as_an_ai_setter(db):
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org(db)
    assert not cr.ai_setter_connected(db, org.id)
    db.add(OAuthToken(org_id=org.id, provider=OAuthProvider.CLOSELOOP, access_token="enc", account_id="x"))
    db.flush()
    assert cr.ai_setter_connected(db, org.id)


# --- attribution with an AI setter ------------------------------------------------------------------


@pg
def test_ai_set_cash_is_attributed_but_pays_no_setter_commission(monkeypatch, db):
    org = _org(db)
    closer = _user(db, org, "closer")
    lead = _client(db, org)
    _close(db, org, lead, DAY, closer=closer)
    db.add(SalesActivityEvent(org_id=org.id, entry_date=DAY, rep_role="setter", client_id=lead.id,
                              is_closed=True, ai_setter=True))
    ai_only = _client(db, org, "AiOnly")
    db.add(SalesActivityEvent(org_id=org.id, entry_date=DAY, rep_role="setter", client_id=ai_only.id,
                              is_closed=True, ai_setter=True))
    db.add(RepCommissionRate(org_id=org.id, user_id=closer.id, setter_pct=5, closer_pct=10, effective_from=ALL_HISTORY))
    _manual(db, org, lead, datetime(2026, 1, 10, 15, tzinfo=timezone.utc), 100_000)
    _manual(db, org, ai_only, datetime(2026, 1, 11, 15, tzinfo=timezone.utc), 20_000)

    body = _api(db, org, closer, monkeypatch, admin=True).get(
        "/sc", params={"start": "2026-01-01", "end": "2026-01-31"}).json()
    t = body["totals"]
    assert t["ai_set_cash_cents"] == 120_000 and t["ai_set_clients"] == 2
    assert t["attributed_cash_cents"] == 120_000 and t["unattributed_cash_cents"] == 0
    assert t["payout_cents"] == 10_000  # closer 10% only; the AI earns nothing
    assert [r["rep_user_id"] for r in body["reps"]] == [str(closer.id)]  # the AI is never a rep row
    assert str(sc.AI_SETTER) not in str(body)

    member = _api(db, org, closer, monkeypatch, admin=False).get("/sc", params={"end": "2026-01-31"}).json()
    assert member["totals"]["ai_set_cash_cents"] is None


# --- fix credit -------------------------------------------------------------------------------------


def _team(db):
    org = _org(db)
    ana, ben, cat = _user(db, org, "ana"), _user(db, org, "ben"), _user(db, org, "cat")
    lead = _client(db, org)
    _close(db, org, lead, DAY, closer=ana, setter=ben)
    db.add(RepCommissionRate(org_id=org.id, user_id=ana.id, setter_pct=5, closer_pct=10, effective_from=ALL_HISTORY))
    db.add(RepCommissionRate(org_id=org.id, user_id=cat.id, setter_pct=5, closer_pct=10, effective_from=ALL_HISTORY))
    _manual(db, org, lead, datetime(2026, 1, 10, 15, tzinfo=timezone.utc), 100_000)
    return org, ana, ben, cat, lead


@pg
def test_fix_moves_closer_and_setter_and_logs_each_change(monkeypatch, db):
    org, ana, ben, cat, lead = _team(db)
    c = _api(db, org, ana, monkeypatch, admin=True)
    params = {"client_id": str(lead.id), "close_day": "2026-01-03"}

    before = c.get("/sc/credit", params=params).json()
    assert before["closer"]["user_id"] == str(ana.id) and before["setter"]["user_id"] == str(ben.id)
    assert before["dm"] is None and before["ai_setter_connected"] is False
    assert {m["user_id"] for m in before["members"]} >= {str(ana.id), str(ben.id), str(cat.id)}

    after = c.put("/sc/credit", params=params, json={"closer": str(cat.id), "setter": "none", "note": " typo "}).json()
    assert after["closer"]["user_id"] == str(cat.id) and after["setter"] is None
    assert _rows(db, lead) == {("closer", cat.id, False)}
    hist = {h["role"]: h for h in after["history"]}
    assert hist["closer"]["from"].startswith("ana") and hist["closer"]["to"].startswith("cat")
    assert hist["setter"]["to"] == "Nobody" and hist["setter"]["note"] == "typo"
    assert db.query(SalesCreditChange).filter(SalesCreditChange.client_id == lead.id).count() == 2

    # Commission follows: cat now earns the closer cut on the January payment, ana nothing.
    reps = {r["rep_user_id"]: r for r in c.get("/sc", params={"start": "2026-01-01", "end": "2026-01-31"}).json()["reps"]}
    assert reps[str(cat.id)]["payout_cents"] == 10_000 and reps[str(ana.id)]["payout_cents"] == 0

    # Adding a setter back inserts a row with the close's cash; saving the same thing again changes nothing.
    c.put("/sc/credit", params=params, json={"setter": str(ben.id)})
    assert ("setter", ben.id, False) in _rows(db, lead)
    c.put("/sc/credit", params=params, json={"setter": str(ben.id)})
    assert db.query(SalesCreditChange).filter(SalesCreditChange.client_id == lead.id).count() == 3


@pg
def test_fix_to_ai_setter_and_back(monkeypatch, db):
    org, ana, ben, cat, lead = _team(db)
    _thread(db, org, lead, business=5)
    c = _api(db, org, ana, monkeypatch, admin=True)
    params = {"client_id": str(lead.id), "close_day": "2026-01-03"}
    assert c.put("/sc/credit", params=params, json={"setter": "ai"}).status_code == 422  # no AI setter yet

    _ai_live(db, org)
    got = c.get("/sc/credit", params=params).json()
    assert got["suggested_setter"]["ai"] is True and got["dm"]["business_messages"] == 5
    assert got["dm"]["username"] == "lead_1" and got["dm"]["team_messages"] == []

    after = c.put("/sc/credit", params=params, json={"setter": "ai"}).json()
    assert after["setter"] == {"ai": True, "user_id": None, "name": "SWEEP Setter (AI)"}
    assert ("setter", None, True) in _rows(db, lead)
    assert after["history"][0]["to"] == "SWEEP Setter (AI)"

    back = c.put("/sc/credit", params=params, json={"setter": str(cat.id)}).json()
    assert back["setter"]["user_id"] == str(cat.id) and ("setter", cat.id, False) in _rows(db, lead)


@pg
def test_fix_shows_team_replies_and_owner(monkeypatch, db):
    org, ana, ben, cat, lead = _team(db)
    lead.setter_user_id = ben.id
    _thread(db, org, lead, owner=ben, business=1, team={ben: 3, cat: 1})
    got = _api(db, org, ana, monkeypatch, admin=True).get(
        "/sc/credit", params={"client_id": str(lead.id), "close_day": "2026-01-03"}).json()
    assert got["dm"]["owner"]["user_id"] == str(ben.id) and got["dm"]["booked_by"]["user_id"] == str(ben.id)
    assert [(t["user_id"], t["count"]) for t in got["dm"]["team_messages"]] == [(str(ben.id), 3), (str(cat.id), 1)]
    assert got["suggested_setter"]["user_id"] == str(ben.id)


@pg
def test_fix_rules_and_permissions(monkeypatch, db):
    org, ana, ben, cat, lead = _team(db)
    params = {"client_id": str(lead.id), "close_day": "2026-01-03"}
    admin = _api(db, org, ana, monkeypatch, admin=True)
    # Same person can't be closer and setter.
    r = admin.put("/sc/credit", params=params, json={"setter": str(ana.id)})
    assert r.status_code == 422 and "credited once" in r.json()["detail"]
    # Someone from another org.
    other = _org(db)
    stranger = _user(db, other, "stranger")
    assert admin.put("/sc/credit", params=params, json={"closer": str(stranger.id)}).status_code == 422
    # The closer can't be the AI; garbage ids are refused.
    assert admin.put("/sc/credit", params=params, json={"closer": "ai"}).status_code == 422
    assert admin.put("/sc/credit", params=params, json={"closer": "x" * 36}).status_code == 422
    assert admin.put("/sc/credit", params=params, json={"closer": "-" * 36}).status_code == 422
    assert admin.put("/sc/credit", params=params, json={"note": "n" * 501}).status_code == 422
    # A day with no close.
    assert admin.get("/sc/credit", params={**params, "close_day": "2026-01-04"}).status_code == 404
    assert admin.put("/sc/credit", params={**params, "close_day": "2026-01-04"}, json={"setter": "none"}).status_code == 404
    # Another org's admin can't see or touch this close.
    assert _api(db, other, stranger, monkeypatch, admin=True).get("/sc/credit", params=params).status_code == 404
    # Members and orgs without Sales Data.
    assert _api(db, org, ben, monkeypatch, admin=False).get("/sc/credit", params=params).status_code == 403
    assert _api(db, org, ben, monkeypatch, admin=False).put("/sc/credit", params=params, json={}).status_code == 403
    assert _api(db, org, ana, monkeypatch, admin=True, tab=False).get("/sc/credit", params=params).status_code == 403
    assert _rows(db, lead) == {("closer", ana.id, False), ("setter", ben.id, False)}  # nothing changed


@pg
def test_fix_fills_a_missing_closer_and_clears_it(monkeypatch, db):
    org = _org(db)
    ana, ben = _user(db, org, "ana"), _user(db, org, "ben")
    lead = _client(db, org)
    _close(db, org, lead, DAY, setter=ben)  # a close logged with only a setter
    c = _api(db, org, ana, monkeypatch, admin=True)
    params = {"client_id": str(lead.id), "close_day": "2026-01-03"}
    assert c.put("/sc/credit", params=params, json={"closer": str(ana.id)}).json()["closer"]["user_id"] == str(ana.id)
    assert ("closer", ana.id, False) in _rows(db, lead)
    assert c.put("/sc/credit", params=params, json={"closer": "none"}).json()["closer"] is None


# --- Call Library: who closed and who set each call ------------------------------------------------


def _call(db, org, client, host, closed=False):
    from app.models.call_library_report import CallLibraryReport
    from app.models.fathom_call_record import FathomCallRecord

    rec = FathomCallRecord(org_id=org.id, client_id=client.id if client else None,
                           fathom_recording_id=int(uuid.uuid4().int % 10**9),
                           meeting_at=datetime(2026, 1, 3, 15, tzinfo=timezone.utc),
                           closer_user_id=host.id if host else None)
    db.add(rec)
    db.flush()
    row = CallLibraryReport(org_id=org.id, fathom_call_record_id=rec.id, status="complete", deal_closed=closed)
    db.add(row)
    db.flush()
    return row


@pg
def test_call_library_shows_closer_and_setter(db):
    from app.services.call_library_service import get_call_library_for_org

    org = _org(db)
    host, closer, owner, setter = (_user(db, org, n) for n in ("host", "closer", "owner", "setter"))
    won, lost, lead, ai_lead = (_client(db, org, n) for n in ("Won", "Lost", "Lead", "Ai"))
    lead.setter_user_id = owner.id
    lost.setter_user_id = owner.id

    # Closed from the call, then an admin moved the closer: the deal's credit wins over the host.
    won_call = _call(db, org, won, host, closed=True)
    db.add_all([
        SalesActivityEvent(org_id=org.id, entry_date=DAY, rep_user_id=closer.id, rep_role="closer",
                           client_id=won.id, is_closed=True, call_library_report_id=won_call.id),
        SalesActivityEvent(org_id=org.id, entry_date=DAY, rep_user_id=setter.id, rep_role="setter",
                           client_id=won.id, is_closed=True, call_library_report_id=won_call.id),
    ])
    # Not closed: the host closed it, the DM owner set it.
    lost_call = _call(db, org, lost, host)
    # Not closed, but the lead closed later on another call: that close's setter (here the AI).
    ai_call = _call(db, org, ai_lead, host)
    db.add(SalesActivityEvent(org_id=org.id, entry_date=D(2026, 2, 1), rep_user_id=None, rep_role="setter",
                              ai_setter=True, client_id=ai_lead.id, is_closed=True))
    # No client and no host: nobody.
    bare = _call(db, org, None, None)
    db.flush()

    items = {i["id"]: i for i in get_call_library_for_org(db, org.id)["items"]}
    w = items[str(won_call.id)]
    assert (w["closer"]["user_id"], w["closer"]["basis"]) == (str(closer.id), "deal")
    assert (w["setter"]["user_id"], w["setter"]["basis"]) == (str(setter.id), "deal")
    lo = items[str(lost_call.id)]
    assert (lo["closer"]["user_id"], lo["closer"]["basis"]) == (str(host.id), "host")
    assert (lo["setter"]["user_id"], lo["setter"]["basis"]) == (str(owner.id), "dm_owner")
    a = items[str(ai_call.id)]
    assert a["setter"] == {"user_id": None, "name": cr.AI_NAME, "ai": True, "basis": "deal"}
    b = items[str(bare.id)]
    assert b["closer"] is None and b["setter"] is None


@pg
def test_call_library_list_survives_a_credit_failure(db, monkeypatch):
    from app.services.call_library_service import get_call_library_for_org

    org = _org(db)
    row = _call(db, org, _client(db, org), _user(db, org, "host"))

    def boom(*a, **k):
        raise RuntimeError("x")

    monkeypatch.setattr(cr, "call_credits", boom)
    items = get_call_library_for_org(db, org.id)["items"]
    assert [(i["id"], i["closer"], i["setter"]) for i in items] == [(str(row.id), None, None)]


@pg
def test_call_library_reps_edge_cases(db):
    from app.services.call_library_service import get_call_library_for_org

    org = _org(db)
    host, closer, gone = _user(db, org, "host"), _user(db, org, "closer"), _user(db, org, "gone")
    lead = _client(db, org, "Lead")

    # The close names a client the Fathom record doesn't have, and was logged twice: the
    # latest day wins and its client is used.
    call = _call(db, org, None, host, closed=True)
    for day, rep in ((D(2026, 1, 3), host), (D(2026, 1, 5), closer)):
        db.add(SalesActivityEvent(org_id=org.id, entry_date=day, rep_user_id=rep.id, rep_role="closer",
                                  client_id=lead.id, is_closed=True, call_library_report_id=call.id))
    # A close with only a setter: the closer falls back to the host.
    setter_only = _call(db, org, _client(db, org, "S"), host, closed=True)
    cid = setter_only.fathom_call_record.client_id
    db.add(SalesActivityEvent(org_id=org.id, entry_date=DAY, rep_user_id=closer.id, rep_role="setter",
                              client_id=cid, is_closed=True, call_library_report_id=setter_only.id))
    # A host no longer in the org reads as a former teammate.
    other_org = _org(db)
    gone.org_id = other_org.id
    gone_call = _call(db, org, None, gone)
    # A non-sales call (check-in) shows nobody even with a host.
    checkin = _call(db, org, lead, host)
    checkin.analysis_kind = "glance"
    db.flush()

    items = {i["id"]: i for i in get_call_library_for_org(db, org.id)["items"]}
    assert items[str(call.id)]["closer"]["user_id"] == str(closer.id)
    s = items[str(setter_only.id)]
    assert (s["closer"]["user_id"], s["closer"]["basis"]) == (str(host.id), "host")
    assert (s["setter"]["user_id"], s["setter"]["basis"]) == (str(closer.id), "deal")
    assert items[str(gone_call.id)]["closer"]["name"] == "Former teammate"
    assert items[str(checkin.id)]["closer"] is None and items[str(checkin.id)]["setter"] is None
    assert cr.call_credits(db, org.id, []) == {}


@pg
def test_call_library_closer_from_the_audit_salesperson_name(db):
    """No deal and no host: the audit's salesperson name picks the closer, only when it
    equals exactly one member's name or email handle."""
    from app.services.call_library_service import get_call_library_for_org

    org = _org(db)
    ana = _user(db, org, "ana")
    ana.email = "ana.rep-smith@example.test"
    twin1, twin2 = _user(db, org, "t1"), _user(db, org, "t2")
    twin1.email, twin2.email = "samsame@a.example.test", "sam.same@b.example.test"
    db.flush()

    def audited(name):
        row = _call(db, org, None, None)
        row.report_json = {"analysis_kind": "sales", "call_context": {"salesperson": name}}
        return row

    by_name = audited("Ana Rep Smith")
    by_handle = audited("ANA.REP-SMITH")
    ambiguous = audited("Sam Same")
    generic = audited("Salesperson")
    stranger = audited("Nobody Here")
    db.flush()

    items = {i["id"]: i for i in get_call_library_for_org(db, org.id)["items"]}
    for row in (by_name, by_handle):
        c = items[str(row.id)]["closer"]
        assert (c["user_id"], c["basis"]) == (str(ana.id), "audit")
    for row in (ambiguous, generic, stranger):
        assert items[str(row.id)]["closer"] is None

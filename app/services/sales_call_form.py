"""Fill the closer form for a sales call from the AI's analysis of it.

Two AI reads of the same Fathom call arrive in order, and each fills what it knows best:

1. The Call Library sales report (call_library_service): outcome from deal_outcome, the
   objections with quotes and whether each was handled, the stage the call stalled in,
   cash collected and the closer.
2. The call insight (call_insight_service), which runs right after: the deal context's
   one-sentence real blocker (why_not_closed) becomes the stall point, plus the situation
   and the next move. When the report read the call as not closed, the insight may refine
   that to "decision pending". Either may arrive first; the report pulls in an insight that
   is already there, and only the report creates a form, so forms match analyzed sales calls.

A Close Survey confirms the form of the call it was filed for: the client's latest sales
check-in. Often the survey comes before the recording is analyzed; then it creates a form
with no recording yet, and the report adopts it when that call is analyzed. Once confirmed
(source "close_survey") the AI never changes the outcome, though it still adds context.

Nothing here writes payments or moves pipeline cards: the auto-close and no-close paths
already do that. The form is the record dashboards read. Every caller wraps these calls
so a failure never breaks report generation or the survey.
"""
from __future__ import annotations

import logging
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from sqlalchemy import exists, or_
from sqlalchemy.orm import Session

from app.models.client_checkin import ClientCheckIn
from app.models.fathom_call_record import FathomCallRecord
from app.models.sales_call_form import SalesCallForm

logger = logging.getLogger(__name__)

OUTCOMES = ("closed", "verbal_yes", "pending_decision", "not_closed", "no_show")
OUTCOME_LABELS = {
    "closed": "Closed",
    "verbal_yes": "Agreed, not paid yet",
    "pending_decision": "Decision pending",
    "not_closed": "Didn't close",
    "no_show": "No-show",
}
# deal_context.objections[].category -> the dashboard's objection labels.
_INSIGHT_CATEGORY_LABEL = {
    "price": "too_expensive",
    "time": "bad_timing",
    "timing": "bad_timing",
    "partner_or_spouse": "need_partner",
    "fit": "wont_work",
    "trust": "wont_work",
    "self_doubt": "think_about_it",
    "other": "other",
}
_MAX_OBJECTIONS = 5
_SAME_CALL = timedelta(hours=12)
_SURVEY_SLACK = timedelta(hours=36)
_UNMATCHED_CALL = timedelta(hours=2)


def _utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _clip(value: Any, n: int) -> Optional[str]:
    s = str(value or "").strip()
    return s[:n] if s else None


def _report_outcome(report: Dict[str, Any], deal_closed: bool) -> str:
    deal = report.get("deal_outcome") if isinstance(report.get("deal_outcome"), dict) else {}
    if deal_closed or bool(deal.get("cash_collected_on_call")):
        return "closed"
    if bool(deal.get("verbally_agreed_not_paid")):
        return "verbal_yes"
    return "not_closed"


def _report_objections(report: Dict[str, Any]) -> List[Dict[str, Any]]:
    from app.services.sales_dashboard_service import infer_objection_label

    oa = report.get("objection_handling_audit")
    items = oa.get("objections") if isinstance(oa, dict) else None
    out: List[Dict[str, Any]] = []
    for o in items if isinstance(items, list) else []:
        if not isinstance(o, dict):
            continue
        label = infer_objection_label(o.get("objection_label"), o.get("surface_quote"), o.get("quote"), o.get("summary"))
        out.append(
            {
                "label": label,
                "quote": _clip(o.get("surface_quote") or o.get("quote"), 240),
                "handled_well": bool(o.get("handled_well")),
                "summary": _clip(o.get("summary"), 240),
            }
        )
    # Unhandled objections first: they are the ones that cost the deal.
    out.sort(key=lambda o: o["handled_well"])
    return out[:_MAX_OBJECTIONS]


def _stall_stage(report: Dict[str, Any]) -> Optional[str]:
    from app.services.sales_dashboard_service import _score

    scores = [
        (s, k)
        for s, k in (
            (_score(report.get("discovery_audit"), "discovery_score"), "discovery"),
            (_score(report.get("pitching_audit"), "pitch_score"), "pitch"),
            (_score(report.get("objection_handling_audit"), "objection_score"), "objections"),
        )
        if s is not None
    ]
    return min(scores)[1] if scores else None


def _report_stall_point(objections: List[Dict[str, Any]], report: Dict[str, Any]) -> Optional[str]:
    """Fallback stall point until the call insight's why_not_closed arrives."""
    for o in objections:
        if not o["handled_well"] and (o.get("summary") or o.get("quote")):
            return _clip(o.get("summary") or o.get("quote"), 400)
    for w in report.get("weaknesses") or []:
        if isinstance(w, dict) and (w.get("title") or w.get("detail")):
            return _clip(w.get("detail") or w.get("title"), 400)
        if isinstance(w, str) and w.strip():
            return _clip(w, 400)
    return None


def _matching_check_in(db: Session, org_id: uuid.UUID, client_id: Optional[uuid.UUID], when: Optional[datetime]):
    if not client_id or when is None:
        return None
    return (
        db.query(ClientCheckIn)
        .filter(
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.client_id == client_id,
            ClientCheckIn.is_sales_call.is_(True),
            ClientCheckIn.start_time >= when - _SAME_CALL,
            ClientCheckIn.start_time <= when + _SAME_CALL,
        )
        .order_by(ClientCheckIn.start_time.desc())
        .first()
    )


def _form_for_record(db: Session, org_id: uuid.UUID, record_id: uuid.UUID, *, lock: bool = False):
    q = db.query(SalesCallForm).filter(
        SalesCallForm.org_id == org_id, SalesCallForm.fathom_call_record_id == record_id
    )
    return (q.with_for_update() if lock and _is_postgres(db) else q).first()


def _is_postgres(db: Session) -> bool:
    try:
        return db.get_bind().dialect.name == "postgresql"
    except Exception:
        return False


def _waiting_survey_form(db: Session, org_id: uuid.UUID, client_id, when: Optional[datetime], ci):
    """A Close Survey form for this call that has no recording yet."""
    if not client_id:
        # The recording wasn't matched to a client (e.g. joined with another email): adopt a
        # waiting form only if exactly one survey's calendar call starts within 2h of it.
        if when is None:
            return None
        hits = (
            db.query(SalesCallForm)
            .join(ClientCheckIn, ClientCheckIn.id == SalesCallForm.check_in_id)
            .filter(
                SalesCallForm.org_id == org_id,
                ClientCheckIn.org_id == org_id,
                SalesCallForm.fathom_call_record_id.is_(None),
                ClientCheckIn.start_time >= when - _UNMATCHED_CALL,
                ClientCheckIn.start_time <= when + _UNMATCHED_CALL,
            )
            .limit(2)
            .all()
        )
        return hits[0] if len(hits) == 1 else None
    q = db.query(SalesCallForm).filter(
        SalesCallForm.org_id == org_id,
        SalesCallForm.client_id == client_id,
        SalesCallForm.fathom_call_record_id.is_(None),
    )
    if ci is not None:
        hit = q.filter(SalesCallForm.check_in_id == ci.id).first()
        if hit is not None:
            return hit
    if when is None:
        return None
    # A survey with no calendar call to anchor it: within a day and a half of this call.
    return (
        q.filter(
            SalesCallForm.check_in_id.is_(None),
            SalesCallForm.call_at >= when - _SURVEY_SLACK,
            SalesCallForm.call_at <= when + _SURVEY_SLACK,
        )
        .order_by(SalesCallForm.call_at.desc())
        .first()
    )


def _get_or_new(db: Session, org_id: uuid.UUID, rec: FathomCallRecord) -> SalesCallForm:
    form = _form_for_record(db, org_id, rec.id, lock=True)
    when = _utc(rec.meeting_at)
    ci = _matching_check_in(db, org_id, rec.client_id, when)
    if form is None:
        form = _waiting_survey_form(db, org_id, rec.client_id, when, ci)
        if form is not None:
            form.fathom_call_record_id = rec.id
    if form is None:
        if _is_postgres(db):
            # The report and the insight can finish at once: let the unique key pick one row.
            from sqlalchemy.dialects.postgresql import insert as pg_insert

            db.execute(
                pg_insert(SalesCallForm.__table__)
                .values(
                    id=uuid.uuid4(), org_id=org_id, fathom_call_record_id=rec.id,
                    outcome="not_closed", source="ai",
                    created_at=datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc),
                )
                .on_conflict_do_nothing(index_elements=["fathom_call_record_id"])
            )
            form = _form_for_record(db, org_id, rec.id, lock=True)
        else:
            form = SalesCallForm(id=uuid.uuid4(), org_id=org_id, fathom_call_record_id=rec.id, outcome="not_closed", source="ai")
            db.add(form)
    form.client_id = rec.client_id or form.client_id
    form.call_at = when or form.call_at
    if ci is not None and form.check_in_id is None:
        form.check_in_id = ci.id
    if ci is not None and form.closer_user_id is None and ci.host_user_id:
        form.closer_user_id = ci.host_user_id
    if rec.closer_user_id and form.source != "close_survey":
        form.closer_user_id = rec.closer_user_id
    return form


def fill_from_call_library_report(
    db: Session,
    org_id: uuid.UUID,
    fathom_call_record_id: uuid.UUID,
    call_library_report_id: uuid.UUID,
    report_json: Dict[str, Any],
    *,
    deal_closed: bool = False,
) -> Optional[SalesCallForm]:
    """Fill (or refresh) the form from a completed sales report. Flushes; caller commits."""
    if not isinstance(report_json, dict) or report_json.get("low_signal"):
        return None
    rec = (
        db.query(FathomCallRecord)
        .filter(FathomCallRecord.id == fathom_call_record_id, FathomCallRecord.org_id == org_id)
        .first()
    )
    if rec is None:
        return None

    form = _get_or_new(db, org_id, rec)
    form.call_library_report_id = call_library_report_id
    objections = _report_objections(report_json)
    form.objections = objections or form.objections
    unhandled = [o for o in objections if not o["handled_well"]]
    form.primary_objection = (unhandled or objections)[0]["label"] if objections else form.primary_objection

    deal = report_json.get("deal_outcome") if isinstance(report_json.get("deal_outcome"), dict) else {}
    form.confidence = _clip(deal.get("confidence"), 8) or form.confidence
    if bool(deal.get("cash_collected_on_call")):
        try:
            amount = float(deal.get("amount")) if deal.get("amount") is not None else None
        except (TypeError, ValueError):
            amount = None
        form.cash_collected_cents = int(round(amount * 100)) if amount and amount > 0 else form.cash_collected_cents

    if form.source != "close_survey":
        form.outcome = _report_outcome(report_json, deal_closed)
    if form.outcome == "closed":
        form.stall_stage = None
        form.stall_point = None
    else:
        form.stall_stage = _stall_stage(report_json)
        form.stall_point = form.stall_point or _report_stall_point(objections, report_json)
    ctx = report_json.get("call_context") if isinstance(report_json.get("call_context"), dict) else {}
    form.situation = form.situation or _clip(ctx.get("background"), 600)
    db.flush()

    # The call insight may have finished first: add its deal context now.
    from app.models.client_call_insight import ClientCallInsight

    ins = (
        db.query(ClientCallInsight.insight_json)
        .filter(
            ClientCallInsight.org_id == org_id,
            ClientCallInsight.fathom_call_record_id == rec.id,
            ClientCallInsight.status == "complete",
        )
        .first()
    )
    if ins and isinstance(ins[0], dict):
        enrich_from_call_insight(db, org_id, rec.id, ins[0])
    return form


def enrich_from_call_insight(
    db: Session,
    org_id: uuid.UUID,
    fathom_call_record_id: uuid.UUID,
    insight_json: Dict[str, Any],
) -> Optional[SalesCallForm]:
    """Add the call insight's deal context: real blocker, situation, next move. Flushes."""
    dc = insight_json.get("deal_context") if isinstance(insight_json, dict) else None
    if not isinstance(dc, dict) or dc.get("call_type") not in ("sales_call", "sales_follow_up"):
        return None
    # Only the sales report creates a form (it decides the call is a sales call); the
    # report pulls in an insight that finished first.
    form = _form_for_record(db, org_id, fathom_call_record_id, lock=True)
    if form is None:
        return None

    if (
        form.source != "close_survey"
        and form.outcome == "not_closed"
        and str(dc.get("outcome") or "") == "pending_decision"
    ):
        # A concrete decision date was set on the call: more precise than "didn't close".
        form.outcome = "pending_decision"

    if form.outcome != "closed":
        form.stall_point = _clip(dc.get("why_not_closed"), 400) or form.stall_point
    form.situation = _clip(dc.get("situation"), 600) or form.situation
    form.next_move = _clip(dc.get("next_move"), 400) or form.next_move

    if not form.objections:
        objs = []
        for o in dc.get("objections") or []:
            if not isinstance(o, dict) or not o.get("objection"):
                continue
            objs.append(
                {
                    "label": _INSIGHT_CATEGORY_LABEL.get(str(o.get("category") or "other"), "other"),
                    "quote": _clip(o.get("quote"), 240),
                    "handled_well": bool(o.get("resolved")),
                    "summary": _clip(o.get("objection"), 240),
                }
            )
        objs.sort(key=lambda o: o["handled_well"])
        if objs:
            form.objections = objs[:_MAX_OBJECTIONS]
            unhandled = [o for o in objs if not o["handled_well"]]
            form.primary_objection = (unhandled or objs)[0]["label"]
    db.flush()
    return form


_SURVEY_OUTCOME = {"yes": "closed", "no": "not_closed", "no_show": "no_show"}


def confirm_from_close_survey(
    db: Session,
    org_id: uuid.UUID,
    client_id: uuid.UUID,
    *,
    deal_outcome: str,
    entry_day: date,
    closer_user_id: Optional[uuid.UUID] = None,
    now: Optional[datetime] = None,
) -> Optional[SalesCallForm]:
    """A closer's survey confirms the form of the call it is about: the client's latest
    sales check-in that has started (the call the survey already stamps). When that call's
    recording isn't analyzed yet, a form waits for it. From then on the closer's outcome wins."""
    now = _utc(now) or datetime.now(timezone.utc)
    # A backdated survey is about the call on or before its entry day (a local date, so allow
    # the rest of that day in any US timezone), never a newer one.
    day_end = datetime.combine(entry_day + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc) + timedelta(hours=12)
    ci = (
        db.query(ClientCheckIn)
        .filter(
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.client_id == client_id,
            ClientCheckIn.is_sales_call.is_(True),
            ClientCheckIn.cancelled.isnot(True),
            ClientCheckIn.start_time <= min(now + timedelta(hours=1), day_end),
        )
        .order_by(ClientCheckIn.start_time.desc())
        .first()
    )
    q = db.query(SalesCallForm).filter(SalesCallForm.org_id == org_id, SalesCallForm.client_id == client_id)
    form = None
    if ci is not None:
        start = _utc(ci.start_time)
        form = q.filter(SalesCallForm.check_in_id == ci.id).first() or (
            q.filter(SalesCallForm.call_at >= start - _SAME_CALL, SalesCallForm.call_at <= start + _SAME_CALL)
            .order_by(SalesCallForm.call_at.desc())
            .first()
        )
        anchor = start
    else:
        # No calendar call: the entry day (a local date) is the only anchor.
        anchor = datetime.combine(entry_day, datetime.min.time(), tzinfo=timezone.utc) + timedelta(hours=12)
        form = (
            q.filter(SalesCallForm.call_at >= anchor - _SURVEY_SLACK, SalesCallForm.call_at <= anchor + _SURVEY_SLACK)
            .order_by(SalesCallForm.call_at.desc())
            .first()
        )
    if form is None:
        form = SalesCallForm(
            id=uuid.uuid4(), org_id=org_id, client_id=client_id, fathom_call_record_id=None,
            check_in_id=ci.id if ci is not None else None, call_at=anchor, outcome="not_closed",
        )
        if ci is not None and ci.host_user_id:
            form.closer_user_id = ci.host_user_id
        db.add(form)
    form.source = "close_survey"
    form.outcome = _SURVEY_OUTCOME.get(deal_outcome, form.outcome)
    if form.outcome == "closed":
        form.stall_stage = None
        form.stall_point = None
    if closer_user_id:
        form.closer_user_id = closer_user_id
    db.flush()
    return form


_STAGE_LABELS = {"discovery": "Discovery", "pitch": "Pitch", "objections": "Objection handling"}
_OPEN_OUTCOMES = ("not_closed", "pending_decision", "verbal_yes")
_RECENT_STALLS = 12


def closer_form_summary(
    db: Session,
    org_id: uuid.UUID,
    lo: Optional[datetime],
    hi: Optional[datetime],
    *,
    closer_user_id: Optional[str] = None,
    empty: bool = False,
) -> Dict[str, Any]:
    """Roll up the window's closer forms for the Sales Dashboard.

    Outcomes, how many the AI filled vs a closer confirmed, where unclosed calls stalled
    (by stage), and the most recent stall points with their objection and next move.
    """
    from app.models.client import Client
    from app.services.sales_dashboard_service import OBJECTION_LABELS

    q = db.query(SalesCallForm).filter(SalesCallForm.org_id == org_id)
    if lo is not None:
        q = q.filter(SalesCallForm.call_at >= _utc(lo))
    if hi is not None:
        q = q.filter(SalesCallForm.call_at < _utc(hi))
    if closer_user_id:
        q = q.filter(SalesCallForm.closer_user_id == uuid.UUID(str(closer_user_id)))
    forms = [] if empty else q.order_by(SalesCallForm.call_at.desc()).all()

    outcomes = {k: 0 for k in OUTCOMES}
    by_stage: Dict[str, int] = {}
    confirmed = 0
    for f in forms:
        outcomes[f.outcome] = outcomes.get(f.outcome, 0) + 1
        if f.source == "close_survey":
            confirmed += 1
        if f.outcome in _OPEN_OUTCOMES and f.stall_stage:
            by_stage[f.stall_stage] = by_stage.get(f.stall_stage, 0) + 1

    open_forms = [f for f in forms if f.outcome in _OPEN_OUTCOMES and f.stall_point][:_RECENT_STALLS]
    names: Dict[uuid.UUID, str] = {}
    client_ids = [f.client_id for f in open_forms if f.client_id]
    if client_ids:
        for c in db.query(Client.id, Client.first_name, Client.last_name).filter(
            Client.org_id == org_id, Client.id.in_(client_ids)
        ):
            first = (c.first_name or "").strip()
            last = (c.last_name or "").strip()
            names[c.id] = f"{first} {last[:1]}.".strip() if last else (first or "Lead")

    return {
        "total": len(forms),
        "ai_filled": len(forms) - confirmed,
        "confirmed": confirmed,
        "outcomes": [
            {"outcome": k, "label": OUTCOME_LABELS[k], "count": outcomes.get(k, 0)} for k in OUTCOMES
        ],
        "stall_stages": sorted(
            (
                {"stage": k, "label": _STAGE_LABELS.get(k, k), "count": v}
                for k, v in by_stage.items()
            ),
            key=lambda s: -s["count"],
        ),
        "recent_stalls": [
            {
                "form_id": str(f.id),
                "client_id": str(f.client_id) if f.client_id else None,
                "client_name": names.get(f.client_id) if f.client_id else None,
                "call_at": _utc(f.call_at).isoformat() if f.call_at else None,
                "outcome": f.outcome,
                "outcome_label": OUTCOME_LABELS.get(f.outcome, f.outcome),
                "stall_point": f.stall_point,
                "stall_stage": _STAGE_LABELS.get(f.stall_stage) if f.stall_stage else None,
                "objection": OBJECTION_LABELS.get(f.primary_objection) if f.primary_objection else None,
                "next_move": f.next_move,
                "confirmed": f.source == "close_survey",
            }
            for f in open_forms
        ],
    }


def backfill_sales_call_forms(db: Session, org_id: uuid.UUID, *, limit: int = 500) -> int:
    """Fill forms for one org's already-analyzed sales calls that have none yet, newest
    first, from their stored report and call insight. No LLM calls. Commits per call so a
    bad row only skips itself. Returns the number of forms written."""
    from app.models.call_library_report import CallLibraryReport
    from app.models.client_call_insight import ClientCallInsight
    from app.services.sales_dashboard_service import is_sales_report

    have = {
        r[0]
        for r in db.query(SalesCallForm.fathom_call_record_id).filter(SalesCallForm.org_id == org_id)
    }
    rows = (
        db.query(CallLibraryReport, FathomCallRecord.meeting_at)
        .join(FathomCallRecord, FathomCallRecord.id == CallLibraryReport.fathom_call_record_id)
        .filter(
            CallLibraryReport.org_id == org_id,
            FathomCallRecord.org_id == org_id,
            CallLibraryReport.status == "complete",
            or_(CallLibraryReport.analysis_kind.is_(None), CallLibraryReport.analysis_kind != "glance"),
            ~exists().where(SalesCallForm.fathom_call_record_id == CallLibraryReport.fathom_call_record_id),
        )
        .order_by(FathomCallRecord.meeting_at.desc().nullslast())
        .limit(limit * 2)
        .all()
    )
    written = 0
    for row, _ in rows:
        if written >= limit:
            break
        if row.fathom_call_record_id in have or not isinstance(row.report_json, dict):
            continue
        if not is_sales_report(row.report_json, getattr(row, "analysis_kind", None)):
            continue
        try:
            form = fill_from_call_library_report(
                db, org_id, row.fathom_call_record_id, row.id, row.report_json,
                deal_closed=bool(row.deal_closed),
            )
            if form is None:
                db.rollback()
                continue
            ins = (
                db.query(ClientCallInsight.insight_json)
                .filter(
                    ClientCallInsight.org_id == org_id,
                    ClientCallInsight.fathom_call_record_id == row.fathom_call_record_id,
                    ClientCallInsight.status == "complete",
                )
                .first()
            )
            if ins and isinstance(ins[0], dict):
                enrich_from_call_insight(db, org_id, row.fathom_call_record_id, ins[0])
            db.commit()
            written += 1
        except Exception as e:
            db.rollback()
            logger.warning("sales_call_form backfill skipped record=%s: %s", row.fathom_call_record_id, e)
    return written

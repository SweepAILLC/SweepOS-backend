"""Orchestrate Call Library report generation and persistence."""
from __future__ import annotations

import hashlib
import logging
import time
import uuid
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from sqlalchemy import desc, func, text
from sqlalchemy.orm import Session, joinedload

if TYPE_CHECKING:
    from fastapi import BackgroundTasks

from app.models.call_library_report import CallLibraryReport
from app.models.fathom_call_record import FathomCallRecord
from app.core.config import settings
from app.services.call_library_ai import generate_call_library_report, generate_glance_call_report
from app.services.call_library_sales_gate import resolve_call_library_analysis_kind
from app.services.fathom_call_labels import (
    derive_call_library_title,
    primary_external_attendee_label,
)

logger = logging.getLogger(__name__)


def row_has_substantive_report(row: CallLibraryReport) -> bool:
    """True when the persisted row has real analysis (column or JSON)."""
    from app.services.call_library_ai import is_substantive_call_library_report

    if row.call_score is not None:
        return True
    return is_substantive_call_library_report(row.report_json)


def _restore_substantive_report_after_failure(
    db: Session,
    existing: Optional[CallLibraryReport],
    failure_reason: str,
    fathom_record_id: uuid.UUID,
) -> bool:
    """Keep a good report visible if a retry fails — do not wipe to empty failed state."""
    if not existing or not row_has_substantive_report(existing):
        return False
    existing.status = "complete"
    existing.failure_reason = None
    existing.updated_at = datetime.now(timezone.utc)
    db.commit()
    logger.warning(
        "call_library preserved substantive report after %s record=%s",
        failure_reason,
        fathom_record_id,
    )
    return True

# ORM includes call_title_override; DB may lag migrations — add column once per process if missing.
_call_title_override_column_ensured = False
_call_media_columns_ensured = False
_call_deal_columns_ensured = False
_fathom_meeting_title_column_ensured = False
_call_analysis_kind_column_ensured = False


def _ensure_call_title_override_column(db: Session) -> None:
    """Idempotent ADD COLUMN for deploys where alembic 039 has not been applied yet."""
    global _call_title_override_column_ensured
    if _call_title_override_column_ensured:
        return
    if getattr(settings, "DISABLE_RUNTIME_SCHEMA_ENSURE", False):
        _call_title_override_column_ensured = True
        return
    try:
        db.execute(
            text(
                "ALTER TABLE call_library_reports ADD COLUMN IF NOT EXISTS call_title_override TEXT"
            )
        )
        db.commit()
        _call_title_override_column_ensured = True
    except Exception as e:
        db.rollback()
        _call_title_override_column_ensured = True
        logger.warning("call_library: ensure call_title_override column failed: %s", e)


def _ensure_call_media_columns(db: Session) -> None:
    """Idempotent ADD COLUMN for share/video URLs on call_library_reports."""
    global _call_media_columns_ensured
    if _call_media_columns_ensured:
        return
    try:
        db.execute(text("ALTER TABLE call_library_reports ADD COLUMN IF NOT EXISTS share_url TEXT"))
        db.execute(text("ALTER TABLE call_library_reports ADD COLUMN IF NOT EXISTS video_url TEXT"))
        db.commit()
        _call_media_columns_ensured = True
    except Exception as e:
        db.rollback()
        logger.warning("call_library: ensure media columns failed: %s", e)
        _call_media_columns_ensured = True


def _ensure_call_deal_columns(db: Session) -> None:
    """Idempotent ADD COLUMN for the deal outcome fields surfaced next to call_score."""
    global _call_deal_columns_ensured
    if _call_deal_columns_ensured:
        return
    try:
        db.execute(
            text(
                "ALTER TABLE call_library_reports "
                "ADD COLUMN IF NOT EXISTS deal_closed BOOLEAN NOT NULL DEFAULT false"
            )
        )
        db.execute(
            text(
                "ALTER TABLE call_library_reports ADD COLUMN IF NOT EXISTS deal_value_cents BIGINT"
            )
        )
        db.execute(
            text(
                "ALTER TABLE call_library_reports ADD COLUMN IF NOT EXISTS deal_currency VARCHAR(8)"
            )
        )
        db.execute(
            text(
                "ALTER TABLE call_library_reports ADD COLUMN IF NOT EXISTS deal_billing VARCHAR(32)"
            )
        )
        db.commit()
        _call_deal_columns_ensured = True
    except Exception as e:
        db.rollback()
        logger.warning("call_library: ensure deal columns failed: %s", e)
        _call_deal_columns_ensured = True


def _ensure_fathom_meeting_title_column(db: Session) -> None:
    """Idempotent ADD COLUMN for meeting_title on fathom_call_records."""
    global _fathom_meeting_title_column_ensured
    if _fathom_meeting_title_column_ensured:
        return
    try:
        db.execute(text("ALTER TABLE fathom_call_records ADD COLUMN IF NOT EXISTS meeting_title TEXT"))
        db.commit()
        _fathom_meeting_title_column_ensured = True
    except Exception as e:
        db.rollback()
        logger.warning("call_library: ensure meeting_title column failed: %s", e)
        _fathom_meeting_title_column_ensured = True


def _ensure_call_analysis_kind_column(db: Session) -> None:
    """Idempotent ADD COLUMN for analysis_kind on call_library_reports."""
    global _call_analysis_kind_column_ensured
    if _call_analysis_kind_column_ensured:
        return
    if getattr(settings, "DISABLE_RUNTIME_SCHEMA_ENSURE", False):
        _call_analysis_kind_column_ensured = True
        return
    try:
        db.execute(
            text(
                "ALTER TABLE call_library_reports "
                "ADD COLUMN IF NOT EXISTS analysis_kind VARCHAR(16)"
            )
        )
        db.commit()
        _call_analysis_kind_column_ensured = True
    except Exception as e:
        db.rollback()
        logger.warning("call_library: ensure analysis_kind column failed: %s", e)
        _call_analysis_kind_column_ensured = True


def _stored_analysis_kind(row: CallLibraryReport) -> Optional[str]:
    """Return persisted analysis_kind when known; None for legacy rows."""
    kind = getattr(row, "analysis_kind", None)
    if isinstance(kind, str) and kind.strip():
        return kind.strip().lower()
    report = row.report_json if isinstance(row.report_json, dict) else None
    if report:
        rk = report.get("analysis_kind")
        if isinstance(rk, str) and rk.strip():
            return rk.strip().lower()
    return None


def _coerce_deal_outcome(report_json: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Pull the persisted columns out of an LLM report's deal_outcome block.

    `deal_closed` now means cash was actually confirmed collected ON the call —
    schema v2's `cash_collected_on_call`, not the old ambiguous `closed` (which a
    verbal agreement to pay later could also satisfy). Old report rows already
    persisted their `deal_closed` value at generation time under the old field;
    this function only runs for newly generated reports, so it never re-derives
    anything for historical rows.
    """
    fallback = {
        "closed": False,
        "value_cents": None,
        "currency": None,
        "billing": None,
    }
    if not isinstance(report_json, dict):
        return fallback
    raw = report_json.get("deal_outcome")
    if not isinstance(raw, dict):
        return fallback

    # New schema (v2) field, falling back to the old key so a report generated
    # mid-deploy (old prompt, already in flight) doesn't silently lose its outcome.
    closed = bool(raw.get("cash_collected_on_call", raw.get("closed")))
    if not closed:
        return fallback

    amount = raw.get("amount")
    value_cents: Optional[int] = None
    try:
        if amount is not None and amount != "":
            amt = float(amount)
            if amt > 0:
                value_cents = int(round(amt * 100))
    except (TypeError, ValueError):
        value_cents = None

    currency_raw = str(raw.get("currency") or "USD").upper().strip()
    currency = currency_raw if 2 <= len(currency_raw) <= 8 and currency_raw.isalpha() else "USD"

    billing_raw = str(raw.get("billing") or "").lower().strip()
    billing = billing_raw if billing_raw in {"one_time", "recurring_monthly", "recurring_annual"} else None

    return {
        "closed": True,
        "value_cents": value_cents,
        "currency": currency,
        "billing": billing,
    }


def _hash_call_inputs(summary: str, transcript: str) -> str:
    """Stable hash for skipping identical LLM work."""
    payload = f"{summary}\n---\n{transcript}".encode("utf-8", errors="ignore")
    return hashlib.sha256(payload).hexdigest()


def _derive_call_title(rec: FathomCallRecord, db: Session, org_id: uuid.UUID) -> str:
    """Build display title from Fathom meeting metadata (not linked CRM client)."""
    attendees = rec.attendees_json if isinstance(rec.attendees_json, list) else None
    meeting_title = getattr(rec, "meeting_title", None)
    return derive_call_library_title(
        meeting_title=meeting_title,
        attendees_json=attendees,
        meeting_at=rec.meeting_at,
        recording_id=int(rec.fathom_recording_id) if rec.fathom_recording_id is not None else None,
    )


def ensure_pending_call_library_report(
    db: Session,
    org_id: uuid.UUID,
    fathom_record_id: uuid.UUID,
) -> Optional[CallLibraryReport]:
    """Create or refresh a pending library row so the UI can show 'Analyzing…' immediately."""
    _ensure_call_title_override_column(db)
    _ensure_call_media_columns(db)
    _ensure_call_analysis_kind_column(db)
    _ensure_call_deal_columns(db)
    _ensure_fathom_meeting_title_column(db)
    rec = (
        db.query(FathomCallRecord)
        .filter(
            FathomCallRecord.id == fathom_record_id,
            FathomCallRecord.org_id == org_id,
        )
        .first()
    )
    if not rec:
        return None

    row = (
        db.query(CallLibraryReport)
        .filter(CallLibraryReport.fathom_call_record_id == fathom_record_id)
        .first()
    )
    call_title = _derive_call_title(rec, db, org_id)
    if not row:
        row = CallLibraryReport(
            id=uuid.uuid4(),
            org_id=org_id,
            fathom_call_record_id=fathom_record_id,
            status="pending",
            call_title=call_title,
        )
        db.add(row)
    elif row.status == "complete":
        # Already analyzed — leave the finished report untouched.
        return row
    else:
        was_pending = row.status == "pending"
        row.status = "pending"
        row.failure_reason = None
        row.call_title = call_title or row.call_title
        # Do not bump updated_at when already pending — otherwise bulk re-ingest
        # resets the stuck-pending drain timer forever.
        if not was_pending:
            row.updated_at = datetime.now(timezone.utc)

    if row.status == "pending" and row.updated_at is None:
        row.updated_at = datetime.now(timezone.utc)

    row.recording_url = (rec.recording_url or "")[:2000] or None
    try:
        row.share_url = (getattr(rec, "share_url", None) or "")[:2000] or None
        row.video_url = (getattr(rec, "video_url", None) or "")[:2000] or None
    except Exception:
        pass
    row.attendees_json = rec.attendees_json
    if not row.updated_at:
        row.updated_at = datetime.now(timezone.utc)
    db.commit()
    db.refresh(row)
    return row


def filter_fathom_records_needing_library_analysis(
    db: Session,
    org_id: uuid.UUID,
    record_ids: List[uuid.UUID],
) -> List[uuid.UUID]:
    """Drop rows that already have a complete report, are in-flight, or permanently failed."""
    if not record_ids:
        return []
    from datetime import timedelta

    complete_ids = {
        r[0]
        for r in db.query(CallLibraryReport.fathom_call_record_id)
        .filter(
            CallLibraryReport.org_id == org_id,
            CallLibraryReport.fathom_call_record_id.in_(record_ids),
            CallLibraryReport.status == "complete",
        )
        .all()
        if r[0] is not None
    }
    # Pending rows touched in the last 5 minutes already have a job in flight.
    recent_pending_cutoff = datetime.now(timezone.utc) - timedelta(minutes=5)
    pending_recent_ids = {
        r[0]
        for r in db.query(CallLibraryReport.fathom_call_record_id)
        .filter(
            CallLibraryReport.org_id == org_id,
            CallLibraryReport.fathom_call_record_id.in_(record_ids),
            CallLibraryReport.status == "pending",
            CallLibraryReport.updated_at >= recent_pending_cutoff,
        )
        .all()
        if r[0] is not None
    }
    permanent_failed_ids = {
        r[0]
        for r in db.query(CallLibraryReport.fathom_call_record_id)
        .filter(
            CallLibraryReport.org_id == org_id,
            CallLibraryReport.fathom_call_record_id.in_(record_ids),
            CallLibraryReport.status == "failed",
            CallLibraryReport.failure_reason == "analysis_failed",
        )
        .all()
        if r[0] is not None
    }
    max_attempts = _max_analysis_attempts()
    exhausted_ids = {
        r[0]
        for r in db.query(CallLibraryReport.fathom_call_record_id)
        .filter(
            CallLibraryReport.org_id == org_id,
            CallLibraryReport.fathom_call_record_id.in_(record_ids),
            CallLibraryReport.attempt_count >= max_attempts,
        )
        .all()
        if r[0] is not None
    }
    skip = complete_ids | pending_recent_ids | permanent_failed_ids | exhausted_ids
    return [rid for rid in record_ids if rid not in skip]


def generate_and_persist_report(
    db: Session,
    org_id: uuid.UUID,
    fathom_record_id: uuid.UUID,
    *,
    force_regenerate: bool = False,
) -> str:
    """
    Generate the AI call library report for a fathom record and persist it.
    Returns status: 'ok' | 'skipped' | 'failed'.
    """
    _ensure_call_title_override_column(db)
    _ensure_call_media_columns(db)
    _ensure_call_deal_columns(db)
    _ensure_fathom_meeting_title_column(db)
    _ensure_call_analysis_kind_column(db)
    existing = (
        db.query(CallLibraryReport)
        .filter(CallLibraryReport.fathom_call_record_id == fathom_record_id)
        .first()
    )
    rec = (
        db.query(FathomCallRecord)
        .filter(
            FathomCallRecord.id == fathom_record_id,
            FathomCallRecord.org_id == org_id,
        )
        .first()
    )
    if not rec:
        logger.info("call_library skipped: no record org=%s record=%s", org_id, fathom_record_id)
        if existing and existing.status == "pending":
            existing.status = "failed"
            existing.failure_reason = "orphan_fathom_record"
            existing.updated_at = datetime.now(timezone.utc)
            db.commit()
        return "skipped"

    if existing and not force_regenerate:
        attempts = int(getattr(existing, "attempt_count", 0) or 0)
        if (
            existing.failure_reason == "analysis_failed"
            or attempts >= _max_analysis_attempts()
        ):
            if existing.status != "failed" or existing.failure_reason != "analysis_failed":
                existing.status = "failed"
                existing.failure_reason = "analysis_failed"
                existing.updated_at = datetime.now(timezone.utc)
                db.commit()
            logger.info(
                "call_library skipped: analysis_failed attempts=%s record=%s",
                attempts,
                fathom_record_id,
            )
            return "failed"

    transcript = rec.transcript_snippet or ""
    summary = rec.summary_text or ""
    call_title = _derive_call_title(rec, db, org_id)
    input_hash = _hash_call_inputs(summary, transcript)
    if existing and existing.status == "complete" and not force_regenerate:
        # Never re-analyze completed reports on normal queue/sync paths.
        # Sales vs glance routing applies only to new/pending generations
        # (and explicit force_regenerate Refresh).
        if row_has_substantive_report(existing):
            if isinstance(existing.report_json, dict):
                rep = dict(existing.report_json)
                if not rep.get("_input_hash"):
                    rep["_input_hash"] = input_hash
                    existing.report_json = rep
            if call_title and existing.call_title != call_title:
                existing.call_title = call_title
            existing.updated_at = datetime.now(timezone.utc)
            db.commit()
            return "skipped"
        logger.info(
            "call_library skip degraded complete (use Refresh to retry) record=%s",
            fathom_record_id,
        )
        existing.updated_at = datetime.now(timezone.utc)
        db.commit()
        return "skipped"

    # Resolve sales vs glance only when we are about to generate (future/pending).
    analysis_kind, is_sales_flag = resolve_call_library_analysis_kind(db, org_id, rec)
    logger.info(
        "call_library analysis_kind=%s sales_flag=%s record=%s",
        analysis_kind,
        is_sales_flag,
        fathom_record_id,
    )

    if not transcript and not summary:
        # Content can be briefly absent during a Fathom re-ingest/enrichment window.
        # Never clobber an already-complete report with no_content — keep the good
        # report and let a later run refresh it once content is back.
        if existing and existing.status == "complete":
            logger.info(
                "call_library skip no_content: preserving complete report record=%s",
                fathom_record_id,
            )
            return "skipped"
        _upsert_report(
            db,
            org_id,
            fathom_record_id,
            rec,
            "pending",
            None,
            "no_content",
            call_title=call_title,
            call_score=None,
            analysis_kind=analysis_kind,
        )
        logger.info("call_library deferred: no_content record=%s", fathom_record_id)
        return "deferred"

    try:
        if analysis_kind == "glance":
            report_json = generate_glance_call_report(
                transcript=transcript,
                summary=summary,
                org_id=org_id,
            )
        else:
            from app.services.resource_documents import get_document_content
            from app.services.call_library_ai import (
                DISCOVERY_AUDIT_SOP,
                PITCHING_SOP,
                OBJECTION_HANDLING_SOP,
            )

            discovery_sop = get_document_content(
                db, org_id, "discovery-audit-sop", fallback=DISCOVERY_AUDIT_SOP
            )
            pitching_sop = get_document_content(
                db, org_id, "pitching-sop", fallback=PITCHING_SOP
            )
            objection_sop = get_document_content(
                db, org_id, "objection-handling-sop", fallback=OBJECTION_HANDLING_SOP
            )
            from app.services.call_library_jev import run_sales_report

            client = None
            if getattr(rec, "client_id", None):
                from app.models.client import Client

                client = db.query(Client).filter(Client.id == rec.client_id, Client.org_id == org_id).first()
            report_json = run_sales_report(
                transcript=transcript,
                summary=summary,
                org_id=org_id,
                discovery_audit_sop=discovery_sop,
                pitching_sop=pitching_sop,
                objection_handling_sop=objection_sop,
                rec=rec,
                client=client,
                db=db,
                subject_id=fathom_record_id,
            )
    except RuntimeError as e:
        if "llm_budget" in str(e).lower() or "llm_slot" in str(e).lower():
            _upsert_report(
                db,
                org_id,
                fathom_record_id,
                rec,
                "pending",
                None,
                "budget_deferred",
                call_title=call_title,
                call_score=None,
                analysis_kind=analysis_kind,
            )
            from app.services.call_library_queue import schedule_budget_retry

            schedule_budget_retry(str(org_id), str(fathom_record_id))
            logger.info("call_library budget deferred record=%s", fathom_record_id)
            return "deferred"
        report_json = None
    except Exception as e:
        logger.warning("call_library LLM error record=%s: %s", fathom_record_id, e)
        report_json = None

    if isinstance(report_json, dict):
        report_json["_input_hash"] = input_hash
        report_json["analysis_kind"] = analysis_kind

    if not report_json:
        if _restore_substantive_report_after_failure(
            db, existing, "llm_failed", fathom_record_id
        ):
            return "skipped"
        if existing and existing.status == "complete":
            logger.info(
                "call_library preserve complete after LLM miss record=%s",
                fathom_record_id,
            )
            return "skipped"
        _upsert_report(
            db,
            org_id,
            fathom_record_id,
            rec,
            "failed",
            None,
            "llm_failed",
            call_title=call_title,
            call_score=None,
            analysis_kind=analysis_kind,
        )
        logger.warning("call_library AI failed record=%s", fathom_record_id)
        return "failed"

    from app.services.call_library_ai import is_substantive_call_library_report

    if not is_substantive_call_library_report(report_json):
        if _restore_substantive_report_after_failure(
            db, existing, "llm_empty", fathom_record_id
        ):
            return "skipped"
        if existing and existing.status == "complete":
            logger.warning(
                "call_library rejected empty template; kept complete record=%s",
                fathom_record_id,
            )
            return "skipped"
        _upsert_report(
            db,
            org_id,
            fathom_record_id,
            rec,
            "failed",
            None,
            "llm_empty",
            call_title=call_title,
            call_score=None,
            analysis_kind=analysis_kind,
        )
        logger.warning("call_library empty template rejected record=%s", fathom_record_id)
        return "failed"

    cs = report_json.get("call_score")
    try:
        call_score_f = float(cs) if cs is not None else None
        if call_score_f is not None:
            call_score_f = max(0.0, min(100.0, call_score_f))
    except (TypeError, ValueError):
        call_score_f = None

    library_row = _upsert_report(
        db,
        org_id,
        fathom_record_id,
        rec,
        "complete",
        report_json,
        None,
        call_title=call_title,
        call_score=call_score_f,
        analysis_kind=analysis_kind,
    )
    logger.info(
        "call_library complete kind=%s record=%s",
        analysis_kind,
        fathom_record_id,
    )

    if analysis_kind == "sales":
        try:
            from app.services.org_sales_theme_service import (
                record_from_completed_call_library_report,
            )

            record_from_completed_call_library_report(db, library_row, rec.client_id)
        except Exception as e:
            logger.warning(
                "org_sales_theme record_from_completed_call_library_report skipped: %s", e
            )

    if analysis_kind == "sales":
        try:
            from app.services.call_library_auto_close import (
                attempt_auto_close_from_call_library_report,
            )

            outcome = attempt_auto_close_from_call_library_report(
                db, org_id, fathom_record_id, library_row.id, report_json,
            )
            logger.info("call_library auto-close outcome=%s record=%s", outcome, fathom_record_id)
        except Exception as auto_close_err:
            logger.warning(
                "call_library auto-close failed record=%s: %s", fathom_record_id, auto_close_err
            )
            try:
                from app.services.integration_side_effects import emit_automation_failure_discord

                emit_automation_failure_discord(
                    org_id=org_id,
                    where="call_library_auto_close.attempt_auto_close_from_call_library_report",
                    error=auto_close_err,
                    client_id=rec.client_id,
                )
            except Exception:
                pass

    # Refresh AI call insights for the primary client now that the call is fully processed.
    if rec.client_id and rec.sentiment_status == "complete":
        try:
            from app.services.call_insight_service import run_call_insight_for_fathom_record

            run_call_insight_for_fathom_record(
                db, org_id, fathom_record_id, bypass_cooldown=True
            )
        except Exception:
            logger.exception("call_insight refresh after library failed record=%s", fathom_record_id)

    return "ok"


def _max_analysis_attempts() -> int:
    return int(getattr(settings, "CALL_LIBRARY_MAX_ANALYSIS_ATTEMPTS", 3) or 3)


def _upsert_report(
    db: Session,
    org_id: uuid.UUID,
    fathom_record_id: uuid.UUID,
    rec: FathomCallRecord,
    status: str,
    report_json: Optional[Dict[str, Any]],
    failure_reason: Optional[str],
    call_title: Optional[str] = None,
    *,
    call_score: Optional[float] = None,
    analysis_kind: Optional[str] = None,
) -> CallLibraryReport:
    row = (
        db.query(CallLibraryReport)
        .filter(CallLibraryReport.fathom_call_record_id == fathom_record_id)
        .first()
    )
    if not row:
        row = CallLibraryReport(
            id=uuid.uuid4(),
            org_id=org_id,
            fathom_call_record_id=fathom_record_id,
            attempt_count=0,
        )
        db.add(row)

    if status == "failed":
        try:
            current = int(getattr(row, "attempt_count", 0) or 0)
        except (TypeError, ValueError):
            current = 0
        row.attempt_count = current + 1
        if row.attempt_count >= _max_analysis_attempts():
            failure_reason = "analysis_failed"
    elif status == "complete":
        row.attempt_count = 0

    row.status = status
    row.report_json = report_json
    row.failure_reason = failure_reason
    row.call_title = call_title or row.call_title
    row.call_score = call_score
    if analysis_kind:
        try:
            row.analysis_kind = analysis_kind
        except Exception:
            pass
    elif isinstance(report_json, dict) and report_json.get("analysis_kind"):
        try:
            row.analysis_kind = str(report_json.get("analysis_kind"))
        except Exception:
            pass
    row.recording_url = (rec.recording_url or "")[:2000] or None
    try:
        row.share_url = (getattr(rec, "share_url", None) or "")[:2000] or None
        row.video_url = (getattr(rec, "video_url", None) or "")[:2000] or None
    except Exception:
        pass

    # Hoist the closed-deal metric out of the LLM report so the list view can
    # filter / sort on it without re-parsing report_json. Reset on failed runs
    # so a previously closed deal does not stick around with stale data.
    deal = _coerce_deal_outcome(report_json) if status == "complete" else {
        "closed": False,
        "value_cents": None,
        "currency": None,
        "billing": None,
    }
    try:
        row.deal_closed = bool(deal["closed"])
        row.deal_value_cents = deal["value_cents"]
        row.deal_currency = deal["currency"] if deal["closed"] else None
        row.deal_billing = deal["billing"]
    except Exception as e:
        # Schema may still be migrating in older deploys; log and continue.
        logger.warning("call_library: persist deal_outcome failed: %s", e)

    row.attendees_json = rec.attendees_json
    row.computed_at = datetime.now(timezone.utc)
    row.updated_at = datetime.now(timezone.utc)
    db.commit()
    db.refresh(row)
    return row


def run_call_library_report_background(org_id_str: str, fathom_record_id_str: str) -> None:
    """Thread-safe background entry point for FastAPI BackgroundTasks / RQ."""
    from app.db.session import SessionLocal, engine

    max_attempts = 3
    for attempt in range(1, max_attempts + 1):
        db = SessionLocal()
        try:
            oid = uuid.UUID(org_id_str)
            rid = uuid.UUID(fathom_record_id_str)
            status = generate_and_persist_report(db, oid, rid)
            logger.info(
                "call_library background done record=%s status=%s", fathom_record_id_str, status
            )
            return
        except Exception as e:
            db.rollback()
            err = str(e).lower()
            retryable = "ssl" in err or "eof" in err or "decryption" in err or "connection" in err
            if retryable and attempt < max_attempts:
                logger.warning(
                    "call_library DB retry record=%s attempt=%s/%s: %s",
                    fathom_record_id_str,
                    attempt,
                    max_attempts,
                    e,
                )
                try:
                    engine.dispose()
                except Exception:
                    pass
                time.sleep(min(2.0 * attempt, 6.0))
                continue
            logger.exception(
                "call_library background failed record=%s: %s", fathom_record_id_str, e
            )
            return
        finally:
            db.close()


def get_call_library_for_org(
    db: Session,
    org_id: uuid.UUID,
    limit: int = 25,
    offset: int = 0,
) -> Dict[str, Any]:
    """Return paginated call library items for the org."""
    _ensure_call_title_override_column(db)
    _ensure_call_media_columns(db)
    _ensure_call_deal_columns(db)
    _ensure_fathom_meeting_title_column(db)
    _ensure_call_analysis_kind_column(db)
    from app.models.fathom_call_record import FathomCallRecord

    total = (
        db.query(func.count(CallLibraryReport.id))
        .filter(CallLibraryReport.org_id == org_id)
        .scalar()
        or 0
    )
    rows = (
        db.query(CallLibraryReport)
        .options(joinedload(CallLibraryReport.fathom_call_record))
        .outerjoin(
            FathomCallRecord,
            CallLibraryReport.fathom_call_record_id == FathomCallRecord.id,
        )
        .filter(CallLibraryReport.org_id == org_id)
        .order_by(
            desc(FathomCallRecord.meeting_at),
            desc(CallLibraryReport.created_at),
        )
        .offset(offset)
        .limit(limit)
        .all()
    )

    from app.services.sales_credit import call_credits

    # A savepoint, so a failed lookup rolls back only itself and never breaks the list.
    savepoint = db.begin_nested()
    try:
        credits = call_credits(db, org_id, rows)
        savepoint.commit()
    except Exception:
        logger.exception("call_library credits failed org=%s", org_id)
        savepoint.rollback()
        credits = {}

    items: List[Dict[str, Any]] = []
    for row in rows:
        fathom_rec = row.fathom_call_record

        attendees = row.attendees_json if row.attendees_json is not None else (
            fathom_rec.attendees_json if fathom_rec else None
        )
        client_name = primary_external_attendee_label(
            attendees if isinstance(attendees, list) else None
        )

        recording_url = row.recording_url or (fathom_rec.recording_url if fathom_rec else None)
        share_url = getattr(row, "share_url", None) or (getattr(fathom_rec, "share_url", None) if fathom_rec else None)
        video_url = getattr(row, "video_url", None) or (getattr(fathom_rec, "video_url", None) if fathom_rec else None)

        fathom_meeting_title = getattr(fathom_rec, "meeting_title", None) if fathom_rec else None
        derived_title = derive_call_library_title(
            meeting_title=fathom_meeting_title,
            attendees_json=attendees if isinstance(attendees, list) else None,
            meeting_at=fathom_rec.meeting_at if fathom_rec else None,
            recording_id=int(fathom_rec.fathom_recording_id) if fathom_rec and fathom_rec.fathom_recording_id is not None else None,
        )
        display_title = (getattr(row, "call_title_override", None) or "").strip() or derived_title

        status = row.status
        if status != "complete" and row_has_substantive_report(row):
            status = "complete"

        analysis_kind = _stored_analysis_kind(row)
        if analysis_kind is None and isinstance(row.report_json, dict):
            # Legacy full audits without a stored kind still render as sales.
            if (
                row.report_json.get("glance")
                or row.report_json.get("fathom_summary")
                or row.report_json.get("ai_summary")
            ):
                analysis_kind = "glance"
            elif row_has_substantive_report(row):
                analysis_kind = "sales"

        items.append(
            {
                "id": str(row.id),
                "fathom_recording_id": int(fathom_rec.fathom_recording_id) if fathom_rec else None,
                "call_title": display_title,
                "meeting_at": fathom_rec.meeting_at.isoformat() if fathom_rec and fathom_rec.meeting_at else None,
                "status": status,
                "failure_reason": row.failure_reason,
                "client_name": client_name,
                "analysis_kind": analysis_kind,
                "call_score": row.call_score,
                "deal_closed": bool(getattr(row, "deal_closed", False) or False),
                "deal_value_cents": getattr(row, "deal_value_cents", None),
                "deal_currency": getattr(row, "deal_currency", None),
                "deal_billing": getattr(row, "deal_billing", None),
                "recording_url": recording_url,
                "share_url": share_url,
                "video_url": video_url,
                "attendees": attendees,
                "report": row.report_json,
                "computed_at": row.computed_at.isoformat() if row.computed_at else None,
                # Who closed and who set this call (see sales_credit.call_credits); none for
                # check-ins and other non-sales calls.
                "closer": None if analysis_kind == "glance" else (credits.get(str(row.id)) or {}).get("closer"),
                "setter": None if analysis_kind == "glance" else (credits.get(str(row.id)) or {}).get("setter"),
            }
        )

    return {"items": items, "total": total}


def delete_call_library_report(
    db: Session,
    org_id: uuid.UUID,
    report_id: uuid.UUID,
) -> bool:
    """Delete a single call library report. Returns True if a row was removed."""
    row = (
        db.query(CallLibraryReport)
        .filter(CallLibraryReport.id == report_id, CallLibraryReport.org_id == org_id)
        .first()
    )
    if not row:
        return False
    db.delete(row)
    db.commit()
    logger.info("call_library report deleted org=%s report=%s", org_id, report_id)
    return True


def update_call_library_title(
    db: Session,
    org_id: uuid.UUID,
    report_id: uuid.UUID,
    title: str,
) -> Optional[CallLibraryReport]:
    """Set user-visible title override (empty string clears override)."""
    _ensure_call_title_override_column(db)
    row = (
        db.query(CallLibraryReport)
        .filter(CallLibraryReport.id == report_id, CallLibraryReport.org_id == org_id)
        .first()
    )
    if not row:
        return None
    t = (title or "").strip()
    row.call_title_override = t[:500] if t else None
    row.updated_at = datetime.now(timezone.utc)
    db.commit()
    db.refresh(row)
    return row


def requeue_llm_failed_reports(
    db: Session,
    org_id: uuid.UUID,
    background_tasks: "BackgroundTasks",
) -> int:
    """
    Re-run report generation for explicitly failed rows and degraded empty templates.

    Does not touch healthy complete reports or in-flight pending rows (those are
    handled by the worker drain). Capped per call so Refresh cannot storm the LLM.
    """
    from app.core.config import settings

    _ensure_call_title_override_column(db)
    max_requeue = int(getattr(settings, "CALL_LIBRARY_MAX_REQUEUE_PER_REFRESH", 10) or 10)
    rows = (
        db.query(CallLibraryReport)
        .filter(
            CallLibraryReport.org_id == org_id,
            CallLibraryReport.status.in_(("failed", "complete")),
        )
        .order_by(CallLibraryReport.updated_at.asc())
        .all()
    )
    ids: List[uuid.UUID] = []
    for row in rows:
        if len(ids) >= max_requeue:
            break
        if row.status == "complete":
            if row_has_substantive_report(row):
                continue
        elif row.status == "failed":
            if row.failure_reason not in ("llm_failed", "budget_deferred", "llm_empty"):
                continue
        else:
            continue
        row.status = "pending"
        row.failure_reason = None
        row.updated_at = datetime.now(timezone.utc)
        if row.fathom_call_record_id:
            ids.append(row.fathom_call_record_id)
    if not ids:
        return 0
    db.commit()
    from app.services.call_library_queue import schedule_call_library_reports

    schedule_call_library_reports(org_id, ids, background_tasks)
    return len(ids)


def requeue_stuck_pending_reports(
    db: Session,
    org_id: uuid.UUID,
    background_tasks: "BackgroundTasks",
) -> int:
    from app.services.call_library_queue import requeue_stuck_pending_reports as _requeue

    return _requeue(db, org_id, background_tasks)

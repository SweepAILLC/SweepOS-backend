"""Orchestrate call insight generation, persistence, and rollup summary."""
from __future__ import annotations

import hashlib
import json
import logging
from collections import defaultdict
import uuid
from datetime import datetime, timezone, date, timedelta
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy import desc, func, nullslast
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.client import Client
from app.models.client_call_insight import ClientCallInsight, ClientInsightSummary
from app.models.client_checkin import ClientCheckIn
from app.models.fathom_call_record import FathomCallRecord
from sqlalchemy.orm.attributes import flag_modified

from app.services.call_insight_ai import compute_call_insight_json, headline_from_insight, validate_and_normalize_insight_json
from app.services.offer_ladder import resolve_org_offer_ladder
from app.services.roi_signal_validation import (
    EXPANSION_ROI_LIFECYCLES,
    TESTIMONIAL_ELIGIBLE_LIFECYCLES,
    apply_roi_validation,
    client_has_expansion_win_basis,
    merge_client_roi_meta,
    insight_win_texts,
    normalize_display_tags_for_client,
    offer_outcome_terms,
    quote_in_transcript,
    evaluate_testimonial_bar,
    upsell_referral_testimonial_gate_bypass,
    _insight_wins_are_substantial,
)
from app.services.user_ai_profile_context import resolve_org_sales_lens
from app.services.call_insight_context import assemble_context_pack, is_thin_transcript
from app.services.call_insight_correlation import link_fathom_to_checkin
from app.services.health_score_cache_service import resolve_health_score

logger = logging.getLogger(__name__)


def check_org_insight_throttle(org_id: uuid.UUID) -> bool:
    """Return True if allowed, False if over hourly cap. Redis-shared when REDIS_URL is set."""
    max_h = int(getattr(settings, "CALL_INSIGHT_ORG_MAX_PER_HOUR", 40) or 40)
    from app.core.rate_limit import sliding_window_try_acquire

    return sliding_window_try_acquire(f"call_insight_hour:{org_id}", max_h, 3600)


def hash_context_pack(pack: Dict[str, Any]) -> str:
    canonical = json.dumps(pack, sort_keys=True, default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _lifecycle_str(client: Client) -> str:
    ls = client.lifecycle_state
    if hasattr(ls, "value"):
        return str(ls.value)
    return str(ls)


def parse_lead_follow_up_due_iso(s: str) -> Optional[datetime]:
    """Parse LLM due_date_iso to UTC datetime for client.meta.follow_up_due_at."""
    s = (s or "").strip()
    if not s:
        return None
    try:
        if s.endswith("Z"):
            s = s.replace("Z", "+00:00")
        if "T" not in s and len(s) >= 10:
            d = date.fromisoformat(s[:10])
            return datetime(d.year, d.month, d.day, 23, 59, 59, tzinfo=timezone.utc)
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = dt.astimezone(timezone.utc)
        return dt
    except (ValueError, TypeError):
        return None


def apply_lead_follow_up_from_insight(client: Client, insight_json: Dict[str, Any]) -> None:
    """
    Persist follow-up due date from call-insight lead_follow_up (LLM structured field).

    Only pre-payment pipeline stages (cold_lead, engaged, booked, no_show): when confirmed_on_call
    and due_date_iso parse, set meta.follow_up_due_at;
    """
    if _lifecycle_str(client) not in ("cold_lead", "engaged", "booked", "no_show"):
        return
    lf = insight_json.get("lead_follow_up")
    if not isinstance(lf, dict):
        return
    meta: Dict[str, Any] = dict(client.meta) if isinstance(client.meta, dict) else {}
    if bool(lf.get("confirmed_on_call")) and lf.get("due_date_iso"):
        parsed = parse_lead_follow_up_due_iso(str(lf.get("due_date_iso")))
        if parsed:
            meta["follow_up_due_at"] = parsed.isoformat().replace("+00:00", "Z")
        else:
            meta.pop("follow_up_due_at", None)
    else:
        meta.pop("follow_up_due_at", None)
    client.meta = meta
    flag_modified(client, "meta")


def _pipeline_snapshot_from(last_sales: Any, next_ci: Any) -> Dict[str, Any]:
    has_past_sales_call = last_sales is not None
    last_sales_dict: Optional[Dict[str, Any]] = None
    open_sales_deal = False
    if last_sales:
        sc = getattr(last_sales, "sale_closed", None)
        open_sales_deal = sc is not True
        last_sales_dict = {
            "start_time": last_sales.start_time.isoformat() if last_sales.start_time else None,
            "sale_closed": sc,
            "event_id": str(last_sales.event_id) if last_sales.event_id else None,
        }
    return {
        "has_past_sales_call": has_past_sales_call,
        "last_sales_call": last_sales_dict,
        "open_sales_deal": bool(open_sales_deal),
        "has_upcoming_check_in": next_ci is not None,
        "next_start_time_iso": next_ci.start_time.isoformat() if next_ci and next_ci.start_time else None,
        "next_is_sales_call": bool(getattr(next_ci, "is_sales_call", False)) if next_ci else False,
    }


def _batch_lead_pipeline_snapshots(
    db: Session, org_id: uuid.UUID, client_ids: List[uuid.UUID]
) -> Dict[uuid.UUID, Dict[str, Any]]:
    """_lead_pipeline_snapshot for many clients from one narrow check-in query."""
    now = datetime.now(timezone.utc)
    rows = (
        db.query(
            ClientCheckIn.client_id,
            ClientCheckIn.start_time,
            ClientCheckIn.is_sales_call,
            ClientCheckIn.sale_closed,
            ClientCheckIn.event_id,
        )
        .filter(
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.client_id.in_(client_ids),
            ClientCheckIn.cancelled.is_(False),
        )
        .all()
    )
    last: Dict[uuid.UUID, Any] = {}
    nxt: Dict[uuid.UUID, Any] = {}
    for r in rows:
        if r.start_time is None:
            continue
        if r.start_time < now:
            if r.is_sales_call is True and (r.client_id not in last or r.start_time > last[r.client_id].start_time):
                last[r.client_id] = r
        elif r.start_time > now and (r.client_id not in nxt or r.start_time < nxt[r.client_id].start_time):
            nxt[r.client_id] = r
    return {cid: _pipeline_snapshot_from(last.get(cid), nxt.get(cid)) for cid in client_ids}


def _lead_pipeline_snapshot(db: Session, org_id: uuid.UUID, client_id: uuid.UUID) -> Dict[str, Any]:
    """
    Calendar + sales pipeline facts for call-insight LLM and ROI gating (cold/warm leads).
    """
    now = datetime.now(timezone.utc)
    last_sales = (
        db.query(ClientCheckIn)
        .filter(
            ClientCheckIn.client_id == client_id,
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.is_sales_call.is_(True),
            ClientCheckIn.start_time < now,
            ClientCheckIn.cancelled.is_(False),
        )
        .order_by(desc(ClientCheckIn.start_time))
        .first()
    )
    has_past_sales_call = last_sales is not None
    last_sales_dict: Optional[Dict[str, Any]] = None
    open_sales_deal = False
    if last_sales:
        sc = getattr(last_sales, "sale_closed", None)
        open_sales_deal = sc is not True
        last_sales_dict = {
            "start_time": last_sales.start_time.isoformat() if last_sales.start_time else None,
            "sale_closed": sc,
            "event_id": str(last_sales.event_id) if last_sales.event_id else None,
        }

    next_ci = (
        db.query(ClientCheckIn)
        .filter(
            ClientCheckIn.client_id == client_id,
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.cancelled.is_(False),
            ClientCheckIn.start_time > now,
        )
        .order_by(ClientCheckIn.start_time.asc())
        .first()
    )
    has_upcoming = next_ci is not None
    next_iso = next_ci.start_time.isoformat() if next_ci and next_ci.start_time else None
    next_is_sales = bool(getattr(next_ci, "is_sales_call", False)) if next_ci else False

    return {
        "has_past_sales_call": has_past_sales_call,
        "last_sales_call": last_sales_dict,
        "open_sales_deal": bool(open_sales_deal),
        "has_upcoming_check_in": has_upcoming,
        "next_start_time_iso": next_iso,
        "next_is_sales_call": next_is_sales,
    }


def _opportunity_tags_from_insight_row(row: ClientCallInsight) -> List[str]:
    ij = row.insight_json
    if not isinstance(ij, dict):
        return []
    raw = ij.get("opportunity_tags") or []
    return [str(t).lower().strip() for t in raw if str(t).strip()]


def _fallback_opportunity_tags_from_insights(
    db: Session, org_id: uuid.UUID, client_id: uuid.UUID, *, lookback: int = 16
) -> List[str]:
    """Most recent complete insight rows with non-empty server-validated opportunity_tags."""
    rows = (
        db.query(ClientCallInsight)
        .filter(
            ClientCallInsight.org_id == org_id,
            ClientCallInsight.client_id == client_id,
            ClientCallInsight.status == "complete",
        )
        .order_by(desc(ClientCallInsight.computed_at))
        .limit(lookback)
        .all()
    )
    for r in rows:
        tags = _opportunity_tags_from_insight_row(r)
        if tags:
            return tags
    return []


def _client_should_show_testimonial_chip(
    db: Session, org_id: uuid.UUID, client: Client, recent_insights: Optional[List[ClientCallInsight]] = None
) -> bool:
    """Board chip when roi_state or latest insight documents a concrete win.

    recent_insights: the client's 6 latest complete insights, when the caller batch-loaded them."""
    ls_lc = _lifecycle_str(client).lower().strip()
    if ls_lc not in TESTIMONIAL_ELIGIBLE_LIFECYCLES:
        return False
    if client_has_expansion_win_basis(client):
        return True
    rows = recent_insights if recent_insights is not None else (
        db.query(ClientCallInsight)
        .filter(
            ClientCallInsight.org_id == org_id,
            ClientCallInsight.client_id == client.id,
            ClientCallInsight.status == "complete",
        )
        .order_by(desc(ClientCallInsight.computed_at))
        .limit(6)
        .all()
    )
    for r in rows:
        tags = _opportunity_tags_from_insight_row(r)
        if "testimonial" in tags:
            return True
        ij = r.insight_json if isinstance(r.insight_json, dict) else {}
        if _insight_wins_are_substantial(ij):
            return True
    return False


def _resolve_client_board_tags(
    db: Session,
    org_id: uuid.UUID,
    client: Client,
    *,
    stored_tags: Optional[List[str]] = None,
    fallback_tags: Optional[List[str]] = None,
    pipe: Optional[Dict[str, Any]] = None,
    recent_insights: Optional[List[ClientCallInsight]] = None,
    offer_terms: Optional[set] = None,
    core_offer: Optional[Dict[str, Any]] = None,
) -> List[str]:
    """
    Kanban/drawer tag chips: merge persisted summary, latest insight tags, and win-based testimonial.

    The testimonial chip is decided last by the testimonial bar (repeated sizeable wins, at least
    half tied to the core offer's promise; see roi_signal_validation.evaluate_testimonial_bar).
    With JEV_TESTIMONIAL_MODE=on, a confident cached Jev read decides instead (testimonial_jev.py).
    offer_terms / core_offer: the org's offer outcome words and core offer, when the caller
    already resolved them.
    """
    stored = [str(t).lower().strip() for t in (stored_tags or []) if str(t).strip()]
    fb = [str(t).lower().strip() for t in (fallback_tags or []) if str(t).strip()]
    merged = list(dict.fromkeys(stored + fb))
    if _client_should_show_testimonial_chip(db, org_id, client, recent_insights) and "testimonial" not in merged:
        merged.insert(0, "testimonial")
    if pipe is None:
        pipe = _lead_pipeline_snapshot(db, org_id, client.id)
    bypass = upsell_referral_testimonial_gate_bypass(client)
    win_basis = client_has_expansion_win_basis(client)
    tags = normalize_display_tags_for_client(
        _lifecycle_str(client),
        pipe,
        merged,
        testimonial_gate_bypass=bypass,
        has_expansion_win_basis=win_basis,
    )
    if _lifecycle_str(client).lower().strip() in TESTIMONIAL_ELIGIBLE_LIFECYCLES:
        if offer_terms is None:
            ladder = resolve_org_offer_ladder(db, org_id)
            offer_terms = offer_outcome_terms(ladder)
            core_offer = ladder.get("core_offer") if isinstance(ladder, dict) else None
        rows = recent_insights if recent_insights is not None else _recent_complete_insights(db, org_id, client.id)
        wins = _client_win_texts(client, rows)
        from app.services import testimonial_jev

        worthy = testimonial_jev.cached_decision(client, core_offer, wins)
        if worthy is None:
            worthy = bool(evaluate_testimonial_bar(wins, offer_terms)["worthy"])
        tags = [t for t in tags if t != "testimonial"]
        if worthy:
            tags.insert(0, "testimonial")
        lifecycle = _lifecycle_str(client).lower().strip()
        if lifecycle in EXPANSION_ROI_LIFECYCLES:
            # JEV_ACCOUNT_SIGNALS_MODE=on: upsell/referral follow a confident cached Jev read across
            # the client's recent calls; otherwise the rules above stand (account_signal_jev.py).
            try:
                from app.services import account_signal_jev

                decisions = account_signal_jev.cached_signals(client, lifecycle, [r.insight_json for r in rows])
                tags = account_signal_jev.apply_to_tags(tags, decisions)
            except Exception:
                logger.exception("account_signal_jev board read failed for %s; rule tags kept", client.id)
    from app.services.no_close import NO_CLOSE_TAG, shows_no_close_tag

    if shows_no_close_tag(client) and NO_CLOSE_TAG not in tags:
        tags.insert(0, NO_CLOSE_TAG)
    return tags


def _recent_complete_insights(db: Session, org_id: uuid.UUID, client_id: uuid.UUID, limit: int = 6) -> List[ClientCallInsight]:
    return (
        db.query(ClientCallInsight)
        .filter(
            ClientCallInsight.org_id == org_id,
            ClientCallInsight.client_id == client_id,
            ClientCallInsight.status == "complete",
        )
        .order_by(desc(ClientCallInsight.computed_at))
        .limit(limit)
        .all()
    )


def _client_win_texts(client: Client, rows: List[ClientCallInsight]) -> List[str]:
    """Win statements from the client's recent call insights plus the best testimonial quote on record."""
    texts: List[str] = []
    for r in rows or []:
        texts.extend(insight_win_texts(r.insight_json))
    roi = (client.meta or {}).get("roi_state") if isinstance(client.meta, dict) else None
    if isinstance(roi, dict) and str(roi.get("testimonial_best_quote") or "").strip():
        texts.append(str(roi["testimonial_best_quote"]).strip())
    return texts


def _batch_fallback_opportunity_tags(
    db: Session, org_id: uuid.UUID, client_ids: List[uuid.UUID]
) -> Dict[uuid.UUID, List[str]]:
    """First non-empty opportunity_tags per client from recent complete insights (global time order)."""
    if not client_ids:
        return {}
    cap = min(4000, max(400, len(client_ids) * 48))
    rows = (
        db.query(ClientCallInsight)
        .filter(
            ClientCallInsight.org_id == org_id,
            ClientCallInsight.client_id.in_(client_ids),
            ClientCallInsight.status == "complete",
        )
        .order_by(desc(ClientCallInsight.computed_at))
        .limit(cap)
        .all()
    )
    by_cid: Dict[uuid.UUID, List[ClientCallInsight]] = defaultdict(list)
    for r in rows:
        lst = by_cid[r.client_id]
        if len(lst) < 20:
            lst.append(r)
    out: Dict[uuid.UUID, List[str]] = {}
    for cid in client_ids:
        for r in by_cid.get(cid, []):
            tags = _opportunity_tags_from_insight_row(r)
            if tags:
                out[cid] = tags
                break
    return out


def run_call_insight_for_fathom_record(
    db: Session,
    org_id: uuid.UUID,
    fathom_call_record_id: uuid.UUID,
    *,
    bypass_cooldown: bool = False,
) -> Tuple[str, Optional[Dict[str, Any]]]:
    """
    Returns (status, detail) where status is ok|skipped|failed.
    """
    rec = (
        db.query(FathomCallRecord)
        .filter(
            FathomCallRecord.id == fathom_call_record_id,
            FathomCallRecord.org_id == org_id,
        )
        .first()
    )
    if not rec or not rec.client_id:
        logger.info(
            "call_insight skipped no_record_or_client org=%s record=%s",
            org_id,
            fathom_call_record_id,
        )
        return "skipped", {"reason": "no_record_or_client"}

    if rec.sentiment_status != "complete":
        logger.info(
            "call_insight skipped sentiment_not_complete org=%s record=%s",
            org_id,
            fathom_call_record_id,
        )
        return "skipped", {"reason": "sentiment_not_complete"}

    client = db.query(Client).filter(Client.id == rec.client_id, Client.org_id == org_id).first()
    if not client:
        logger.info(
            "call_insight skipped client_not_found org=%s record=%s",
            org_id,
            fathom_call_record_id,
        )
        return "skipped", {"reason": "client_not_found"}

    existing = (
        db.query(ClientCallInsight)
        .filter(ClientCallInsight.fathom_call_record_id == fathom_call_record_id)
        .first()
    )
    if existing and existing.status == "complete" and existing.insight_json:
        return "skipped", {"reason": "already_computed"}

    check_in_id = link_fathom_to_checkin(db, org_id, rec.client_id, rec.meeting_at)

    health = resolve_health_score(
        db, rec.client_id, org_id, brevo_email_stats=None, use_ai=False, persist_cache=False
    )
    if not health:
        return "skipped", {"reason": "no_health"}

    pack = assemble_context_pack(db, client, rec, check_in_id, health)
    pack["pipeline"] = _lead_pipeline_snapshot(db, org_id, rec.client_id)
    input_hash = hash_context_pack(pack)

    if existing and existing.input_hash == input_hash and existing.status == "complete":
        logger.debug("call_insight skipped same_hash record=%s", fathom_call_record_id)
        return "skipped", {"reason": "same_hash"}

    if is_thin_transcript(pack):
        row = existing or ClientCallInsight(
            id=uuid.uuid4(),
            org_id=org_id,
            client_id=rec.client_id,
            fathom_call_record_id=fathom_call_record_id,
            check_in_id=check_in_id,
        )
        row.status = "skipped"
        row.failure_reason = "thin_transcript"
        row.computed_at = datetime.now(timezone.utc)
        row.input_hash = input_hash
        row.lifecycle_at_compute = _lifecycle_str(client)
        row.check_in_id = check_in_id
        if not existing:
            db.add(row)
        db.commit()
        logger.info(
            "call_insight skipped thin_transcript org=%s record=%s",
            org_id,
            fathom_call_record_id,
        )
        return "skipped", {"reason": "thin_transcript"}

    # Per-org hourly cap (before LLM). POST refresh may bypass (bypass_cooldown=True).
    if not bypass_cooldown and not check_org_insight_throttle(org_id):
        logger.warning(
            "call_insight org throttle skip org_id=%s record=%s",
            org_id,
            fathom_call_record_id,
        )
        row = existing or ClientCallInsight(
            id=uuid.uuid4(),
            org_id=org_id,
            client_id=rec.client_id,
            fathom_call_record_id=fathom_call_record_id,
            check_in_id=check_in_id,
        )
        row.status = "skipped"
        row.failure_reason = "org_throttle"
        row.computed_at = datetime.now(timezone.utc)
        row.input_hash = input_hash
        row.lifecycle_at_compute = _lifecycle_str(client)
        row.check_in_id = check_in_id
        row.insight_json = None
        if not existing:
            db.add(row)
        db.commit()
        return "skipped", {"reason": "org_throttle"}

    org_offer_ladder = resolve_org_offer_ladder(db, org_id)
    org_sales_lens = resolve_org_sales_lens(db, org_id)
    from app.services.call_insight_jev import run_call_insight

    insight_json = run_call_insight(
        context_pack=pack,
        lifecycle=_lifecycle_str(client),
        org_id=org_id,
        offer_ladder=org_offer_ladder,
        sales_lens=org_sales_lens,
        attendees=rec.attendees_json if isinstance(rec.attendees_json, list) else None,
        db=db,
        subject_id=fathom_call_record_id,
    )
    if not insight_json:
        row = existing or ClientCallInsight(
            id=uuid.uuid4(),
            org_id=org_id,
            client_id=rec.client_id,
            fathom_call_record_id=fathom_call_record_id,
            check_in_id=check_in_id,
        )
        row.status = "failed"
        row.failure_reason = "llm_unavailable_or_failed"
        row.computed_at = datetime.now(timezone.utc)
        row.input_hash = input_hash
        row.lifecycle_at_compute = _lifecycle_str(client)
        row.model = getattr(settings, "HEALTH_SCORE_LLM_MODEL", None)
        if not existing:
            db.add(row)
        db.commit()
        logger.warning(
            "call_insight failed llm org=%s record=%s",
            org_id,
            fathom_call_record_id,
        )
        return "failed", {"reason": "llm"}

    insight_json = validate_and_normalize_insight_json(insight_json)

    trans_text = str((pack.get("call_text") or {}).get("transcript") or "")
    _drop_unverified_deal_context_quotes(insight_json, trans_text)
    prior_roi: Dict[str, Any] = {}
    if isinstance(client.meta, dict):
        pr = client.meta.get("roi_state")
        if isinstance(pr, dict):
            prior_roi = pr
    meeting_iso = rec.meeting_at.isoformat() if rec.meeting_at else None
    pipeline = pack.get("pipeline") if isinstance(pack.get("pipeline"), dict) else {}
    gate_bypass = upsell_referral_testimonial_gate_bypass(client)
    insight_json, roi_delta = apply_roi_validation(
        insight_json,
        trans_text,
        _lifecycle_str(client),
        prior_roi,
        meeting_iso,
        pipeline,
        testimonial_gate_bypass=gate_bypass,
        engagement=pack.get("engagement") if isinstance(pack.get("engagement"), dict) else None,
    )
    merge_client_roi_meta(client, roi_delta)
    try:
        flag_modified(client, "meta")
    except Exception:
        pass

    row = existing or ClientCallInsight(
        id=uuid.uuid4(),
        org_id=org_id,
        client_id=rec.client_id,
        fathom_call_record_id=fathom_call_record_id,
        check_in_id=check_in_id,
    )
    row.insight_json = insight_json
    row.status = "complete"
    row.failure_reason = None
    row.computed_at = datetime.now(timezone.utc)
    row.input_hash = input_hash
    row.lifecycle_at_compute = _lifecycle_str(client)
    row.model = getattr(settings, "HEALTH_SCORE_LLM_MODEL", None)
    if not existing:
        db.add(row)

    _upsert_summary(db, org_id, client, rec, insight_json, health)
    db.commit()
    logger.info(
        "call_insight complete org=%s record=%s insight_id=%s",
        org_id,
        fathom_call_record_id,
        row.id,
    )

    # A sales call that ended without a sale: "no close" tag + move the lead to Engaged.
    try:
        from app.services.no_close import mark_from_call_insight

        if mark_from_call_insight(
            db, client, insight_json, call_id=str(fathom_call_record_id), meeting_at=rec.meeting_at
        ):
            db.commit()
            try:
                from app.services.health_score_cache_service import invalidate_health_score_cache

                invalidate_health_score_cache(db, client.id, org_id)
            except Exception:
                pass
    except Exception as e:
        db.rollback()
        logger.warning("no_close mark skipped record=%s: %s", fathom_call_record_id, e)

    # Sweep's own consulting clients: the call's takeaways become draft tasks on the
    # roadmap of the org they run (the coach approves before the client sees them).
    try:
        from app.services.roadmap_call_tasks import draft_tasks_from_call_insight

        sp = db.begin_nested()
        try:
            if draft_tasks_from_call_insight(db, row):
                sp.commit()
                db.commit()
            else:
                sp.rollback()
        except Exception:
            sp.rollback()
            raise
    except Exception as e:
        logger.warning("roadmap call takeaways skipped insight=%s: %s", row.id, e)

    try:
        from app.services.org_sales_theme_service import record_from_completed_insight

        record_from_completed_insight(db, row)
    except Exception as e:
        logger.warning("org_sales_theme record_from_completed_insight skipped: %s", e)

    try:
        from app.services.content_angle_map import maybe_queue_fathom_refresh

        maybe_queue_fathom_refresh(org_id)
    except Exception as e:
        logger.warning("content_angle_map fathom refresh skipped: %s", e)

    # Enqueue win_combined_ask automation jobs (worker handles draft+send asynchronously
    # so the call-insight handler stays fast and survives API restarts).
    try:
        from app.services.automation_engine import on_call_insight_processed

        on_call_insight_processed(
            db,
            org_id=org_id,
            client_id=rec.client_id,
            insight_id=row.id,
        )
        db.commit()
    except Exception as e:
        logger.warning("automation_engine on_call_insight_processed failed: %s", e)
        db.rollback()

    # Native fulfillment VSL (consulting→DFY / DFY→retainer) on win signals.
    try:
        from app.services.vsl_fulfillment import on_call_insight_win

        delivered = on_call_insight_win(
            db,
            org_id=org_id,
            client_id=rec.client_id,
            insight_id=row.id,
        )
        if delivered is not None:
            db.commit()
    except Exception as e:
        logger.warning("vsl_fulfillment on_call_insight_win failed: %s", e)
        try:
            db.rollback()
        except Exception:
            pass

    try:
        from app.services.client_ai_recommendations_service import (
            merge_call_insight_actions_for_fathom_record,
            merge_prospect_voice_from_insight_into_client,
        )

        c2 = db.query(Client).filter(Client.id == client.id).first()
        if c2:
            merge_call_insight_actions_for_fathom_record(
                db,
                c2,
                fathom_call_record_id,
                insight_json.get("next_steps") or [],
            )
            merge_prospect_voice_from_insight_into_client(c2, insight_json.get("prospect_voice"))
            apply_lead_follow_up_from_insight(c2, insight_json)
            db.commit()
    except Exception as e:
        logger.exception("post_call_insight_merge failed client=%s: %s", client.id, e)
        db.rollback()

    return "ok", {"insight_id": str(row.id)}


def _upsert_summary(
    db: Session,
    org_id: uuid.UUID,
    client: Client,
    fathom_rec: FathomCallRecord,
    insight: Dict[str, Any],
    health: Dict[str, Any],
) -> None:
    summ = db.query(ClientInsightSummary).filter(ClientInsightSummary.client_id == client.id).first()
    if not summ:
        summ = ClientInsightSummary(client_id=client.id, org_id=org_id, tags=[])
        db.add(summ)

    low = bool(insight.get("low_signal"))
    tags = [] if low else list(dict.fromkeys(insight.get("opportunity_tags") or []))
    summ.headline = headline_from_insight(insight)
    summ.tags = tags[:12]
    summ.last_call_at = fathom_rec.meeting_at or fathom_rec.updated_at
    summ.last_insight_at = datetime.now(timezone.utc)
    summ.last_lifecycle_state = _lifecycle_str(client)
    summ.last_health_grade = str(health.get("grade") or "")[:8]
    try:
        summ.last_health_score = float(health.get("score")) if health.get("score") is not None else None
    except (TypeError, ValueError):
        summ.last_health_score = None


def run_call_insight_background(org_id_str: str, fathom_record_id_str: str) -> None:
    """New DB session for thread/BackgroundTasks."""
    from app.db.session import SessionLocal

    db = SessionLocal()
    try:
        oid = uuid.UUID(org_id_str)
        rid = uuid.UUID(fathom_record_id_str)
        status, detail = run_call_insight_for_fathom_record(db, oid, rid, bypass_cooldown=False)
        logger.info(
            "call_insight background done record=%s status=%s detail=%s",
            fathom_record_id_str,
            status,
            detail,
        )
    except Exception as e:
        logger.exception("call_insight background failed: %s", e)
    finally:
        db.close()


def refresh_latest_call_insight_background(
    org_id_str: str,
    client_id_str: str,
    *,
    force: bool = False,
) -> None:
    """New DB session for thread/RQ after check-in sync.

    force=False (default): only analyzes the latest call when it has no complete
    insight yet (new call); never re-runs an existing one.
    force=True: deletes and re-runs regardless (manual user refresh).
    """
    from app.db.session import SessionLocal

    db = SessionLocal()
    try:
        oid = uuid.UUID(org_id_str)
        cid = uuid.UUID(str(client_id_str))
        status, detail = refresh_latest_call_insight(db, oid, cid, force=force)
        logger.info(
            "refresh_latest_call_insight background done client=%s status=%s detail=%s force=%s",
            client_id_str,
            status,
            detail,
            force,
        )
    except Exception as e:
        logger.exception("refresh_latest_call_insight background failed: %s", e)
    finally:
        db.close()


def refresh_latest_call_insight(
    db: Session,
    org_id: uuid.UUID,
    client_id: uuid.UUID,
    *,
    force: bool = False,
) -> Tuple[str, Optional[Dict[str, Any]]]:
    """Run the LLM for the latest Fathom recording.

    force=False (calendar sync, lifecycle hooks): analyzes the latest call only when it has
    no complete insight yet. Existing insights are never re-run automatically, so prompt
    changes and deploys do not trigger re-analysis of past calls.
    force=True (manual Re-analyze button): deletes and re-runs.
    """
    rec = (
        db.query(FathomCallRecord)
        .filter(
            FathomCallRecord.org_id == org_id,
            FathomCallRecord.client_id == client_id,
            FathomCallRecord.sentiment_status == "complete",
        )
        .order_by(nullslast(desc(FathomCallRecord.meeting_at)), desc(FathomCallRecord.created_at))
        .first()
    )
    if not rec:
        return "skipped", {"reason": "no_fathom_recording"}

    if not force:
        existing = (
            db.query(ClientCallInsight)
            .filter(ClientCallInsight.fathom_call_record_id == rec.id)
            .first()
        )
        if existing and existing.status == "complete" and existing.insight_json:
            return "skipped", {"reason": "already_computed"}
        return run_call_insight_for_fathom_record(db, org_id, rec.id)

    db.query(ClientCallInsight).filter(ClientCallInsight.fathom_call_record_id == rec.id).delete()
    db.commit()
    return run_call_insight_for_fathom_record(db, org_id, rec.id, bypass_cooldown=True)


def _drop_unverified_deal_context_quotes(insight_json: Dict[str, Any], transcript: str) -> None:
    """Blank objection quotes the transcript does not contain (keeps the objection itself)."""
    dc = insight_json.get("deal_context")
    if not isinstance(dc, dict):
        return
    for obj in dc.get("objections") or []:
        if isinstance(obj, dict) and obj.get("quote") and not quote_in_transcript(obj["quote"], transcript):
            obj["quote"] = ""


_SALES_CALL_TYPES = ("sales_call", "sales_follow_up")
_DEAL_LIST_CAP = 3


def _deal_context_has_content(dc: Dict[str, Any]) -> bool:
    return bool(
        str(dc.get("situation") or "").strip()
        or dc.get("objections")
        or dc.get("struggles")
        or dc.get("decision_drivers")
    )


def _build_deal_brief(
    rows: List[ClientCallInsight], pipeline: Optional[Dict[str, Any]]
) -> Optional[Dict[str, Any]]:
    """
    Compact hand-off brief from per-call deal_context (rows newest-first).
    Situation/struggles/drivers come from the latest sales call (what they said when deciding);
    why_not_closed and next_move come from the newest call (where they stand today).
    """
    entries: List[Tuple[Dict[str, Any], Optional[str]]] = []
    for r in rows:
        if r.status != "complete" or not isinstance(r.insight_json, dict):
            continue
        dc = r.insight_json.get("deal_context")
        if not isinstance(dc, dict) or not _deal_context_has_content(dc):
            continue
        fj = r.fathom_call_record
        entries.append((dc, fj.meeting_at.isoformat() if fj and fj.meeting_at else None))

    last_sales = (pipeline or {}).get("last_sales_call") if isinstance(pipeline, dict) else None
    calendar_sales_at = (last_sales or {}).get("start_time") if isinstance(last_sales, dict) else None
    if not entries and not calendar_sales_at:
        return None

    sales_entries = [e for e in entries if e[0].get("call_type") in _SALES_CALL_TYPES]
    primary, primary_at = (sales_entries or entries or [({}, None)])[0]
    ordered = [primary] + [dc for dc, _ in entries if dc is not primary]

    def first_str(key: str, sources: List[Dict[str, Any]]) -> str:
        for dc in sources:
            v = str(dc.get(key) or "").strip()
            if v:
                return v
        return ""

    def first_list(key: str) -> List[Any]:
        for dc in ordered:
            v = dc.get(key) or []
            if v:
                return list(v)[:_DEAL_LIST_CAP]
        return []

    newest = [dc for dc, _ in entries]
    handoff = {"success_definition": "", "watch_outs": []}
    for dc in newest:
        h = dc.get("csm_handoff") if isinstance(dc.get("csm_handoff"), dict) else {}
        if not handoff["success_definition"]:
            handoff["success_definition"] = str(h.get("success_definition") or "").strip()
        if not handoff["watch_outs"] and h.get("watch_outs"):
            handoff["watch_outs"] = list(h["watch_outs"])[:_DEAL_LIST_CAP]

    # Calendar check-in and Fathom recording of the same call differ by minutes — dedupe by day,
    # preferring the calendar time (listed first).
    by_day: Dict[str, str] = {}
    for d in [calendar_sales_at, *[mat for _, mat in sales_entries]]:
        if d and d[:10] not in by_day:
            by_day[d[:10]] = d
    sales_call_dates = sorted(by_day.values(), reverse=True)

    return {
        "outcome": str((newest[0] if newest else primary).get("outcome") or "not_applicable"),
        "source_meeting_at": primary_at or "",
        "sales_call_at": sales_call_dates[0] if sales_call_dates else "",
        "sales_call_count": len(sales_call_dates),
        "sale_closed": (last_sales or {}).get("sale_closed") if isinstance(last_sales, dict) else None,
        "situation": first_str("situation", ordered),
        "struggles": first_list("struggles"),
        "objections": first_list("objections"),
        "decision_drivers": first_list("decision_drivers"),
        "why_not_closed": first_str("why_not_closed", newest),
        "next_move": first_str("next_move", newest),
        "csm_handoff": handoff,
    }


def _build_call_insights_rollup(
    db: Session,
    client: Client,
    rows: List[ClientCallInsight],
    pipeline: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Aggregate priorities, suggestions, clips, wins across completed insights (no per-call drill-down in UI)."""
    open_priorities: List[str] = []
    open_suggestions: List[Dict[str, str]] = []
    clips: List[Dict[str, Any]] = []
    wins: List[str] = []
    stories: List[str] = []
    roi_testimonials: List[Dict[str, Any]] = []
    seen_roi_q: set = set()
    latest_upsell: Optional[Dict[str, Any]] = None
    latest_referral: Optional[Dict[str, Any]] = None
    latest_revive_playbook: Optional[Dict[str, Any]] = None
    seen_p: set = set()
    seen_s: set = set()
    # Single narrative paragraph: always from the most recent complete insight (rows are newest-first).
    latest_synthesis = ""
    # Latest sales-framework critique (only set when the operator has a sales lens
    # configured AND the most recent call had sales-relevant content).
    latest_framework_review: Dict[str, Any] = {}

    for r in rows:
        if r.status != "complete" or not r.insight_json or not isinstance(r.insight_json, dict):
            continue
        ij = r.insight_json
        if not latest_synthesis:
            s = str(ij.get("client_state_synthesis") or "").strip()
            if s:
                latest_synthesis = s[:2500]
        if not latest_framework_review:
            fr = str(ij.get("framework_review") or "").strip()
            if fr:
                fj_for_fr = r.fathom_call_record
                latest_framework_review = {
                    "summary": fr[:1200],
                    "meeting_at": fj_for_fr.meeting_at.isoformat() if fj_for_fr and fj_for_fr.meeting_at else "",
                }
        fj = r.fathom_call_record
        mat = fj.meeting_at.isoformat() if fj and fj.meeting_at else None
        for p in ij.get("priorities") or []:
            ps = str(p).strip()[:500]
            if ps and ps not in seen_p:
                seen_p.add(ps)
                open_priorities.append(ps)
        for ns in ij.get("next_steps") or []:
            if not isinstance(ns, dict):
                continue
            t = str(ns.get("title") or "").strip()
            d = str(ns.get("detail") or "").strip()
            sig = (t[:120], d[:120])
            if sig in seen_s:
                continue
            seen_s.add(sig)
            open_suggestions.append(
                {
                    "title": t[:300],
                    "detail": d[:1200],
                    "meeting_at": mat or "",
                }
            )
        for c in (ij.get("clips") or [])[:10]:
            if isinstance(c, dict):
                cc = dict(c)
                cc["meeting_at"] = mat
                clips.append(cc)
        for w in ij.get("wins") or []:
            ws = str(w).strip()
            if ws and ws not in wins:
                wins.append(ws[:400])
        for st in ij.get("testimonial_stories") or []:
            ss = str(st).strip()
            if ss and ss not in stories:
                stories.append(ss[:600])

        rs = ij.get("roi_signals")
        if isinstance(rs, dict):
            for m in (rs.get("testimonial_moments") or [])[:5]:
                if not isinstance(m, dict):
                    continue
                qk = str(m.get("quote") or "").strip()[:200]
                if qk and qk not in seen_roi_q:
                    seen_roi_q.add(qk)
                    mm = dict(m)
                    mm["meeting_at"] = mat
                    mm["fathom_call_record_id"] = str(r.fathom_call_record_id) if r.fathom_call_record_id else None
                    roi_testimonials.append(mm)
            up = rs.get("upsell")
            if isinstance(up, dict) and up.get("active") and not latest_upsell:
                latest_upsell = {
                    "rationale": str(up.get("rationale") or "")[:800],
                    "meeting_at": mat or "",
                }
            ref = rs.get("referral")
            if isinstance(ref, dict) and ref.get("active") and not latest_referral:
                latest_referral = {
                    "variant": ref.get("variant"),
                    "rationale": str(ref.get("rationale") or "")[:800],
                    "meeting_at": mat or "",
                }
            rp = rs.get("revive_playbook")
            if isinstance(rp, dict) and str(rp.get("rationale") or "").strip() and not latest_revive_playbook:
                latest_revive_playbook = {
                    "rationale": str(rp.get("rationale") or "")[:1200],
                    "offer_angles": [str(x)[:300] for x in (rp.get("offer_angles") or [])[:8] if str(x).strip()],
                    "outreach_hooks": [str(x)[:300] for x in (rp.get("outreach_hooks") or [])[:8] if str(x).strip()],
                    "meeting_at": mat or "",
                }

    prof: Dict[str, Any] = {}
    if isinstance(client.meta, dict):
        raw = client.meta.get("prospect_voice_profile")
        if isinstance(raw, dict):
            prof = raw

    out = {
        "client_state_synthesis": latest_synthesis,
        "accumulated_priorities": open_priorities[:25],
        "accumulated_call_suggestions": open_suggestions[:40],
        "accumulated_clips": clips[:35],
        "accumulated_wins": wins[:20],
        "accumulated_testimonial_stories": stories[:15],
        "accumulated_roi_testimonials": roi_testimonials[:12],
        "latest_upsell_signal": latest_upsell,
        "latest_referral_signal": latest_referral,
        "latest_revive_playbook": latest_revive_playbook,
        "latest_framework_review": latest_framework_review or None,
        "deal_brief": _build_deal_brief(rows, pipeline),
        "prospect_voice_profile": prof,
        "org_validated_theme_keys": [],
    }
    try:
        from app.services.org_sales_theme_service import enrich_clips_org_validation, list_validated_theme_keys

        oid = client.org_id
        enrich_clips_org_validation(db, oid, out["accumulated_clips"])
        out["org_validated_theme_keys"] = list_validated_theme_keys(db, oid)
    except Exception:
        pass
    return out


def get_client_insights_response(db: Session, org_id: uuid.UUID, client_id: uuid.UUID, limit: int = 25) -> Dict[str, Any]:
    """Shape for GET /clients/{id}/call-insights."""
    client = db.query(Client).filter(Client.id == client_id, Client.org_id == org_id).first()
    if not client:
        return {}

    pipeline = _lead_pipeline_snapshot(db, org_id, client_id)

    summ = db.query(ClientInsightSummary).filter(ClientInsightSummary.client_id == client_id).first()
    summary_out = None
    if summ:
        raw_tags: List[str] = []
        if summ.tags:
            raw_tags = [str(t).lower().strip() for t in summ.tags if str(t).strip()]
        fb_tags = _fallback_opportunity_tags_from_insights(db, org_id, client_id)
        tags = _resolve_client_board_tags(
            db,
            org_id,
            client,
            stored_tags=raw_tags,
            fallback_tags=fb_tags,
        )
        summary_out = {
            "headline": summ.headline,
            "tags": tags,
            "last_call_at": summ.last_call_at.isoformat() if summ.last_call_at else None,
            "last_insight_at": summ.last_insight_at.isoformat() if summ.last_insight_at else None,
        }

    rows = (
        db.query(ClientCallInsight)
        .filter(ClientCallInsight.client_id == client_id, ClientCallInsight.org_id == org_id)
        .order_by(desc(ClientCallInsight.computed_at))
        .limit(limit)
        .all()
    )

    insights = []
    for r in rows:
        fj = r.fathom_call_record
        insights.append(
            {
                "id": str(r.id),
                "fathom_call_record_id": str(r.fathom_call_record_id),
                "fathom_recording_id": int(fj.fathom_recording_id) if fj else None,
                "meeting_at": fj.meeting_at.isoformat() if fj and fj.meeting_at else None,
                "status": r.status,
                "computed_at": r.computed_at.isoformat() if r.computed_at else None,
                "insight": r.insight_json,
                "failure_reason": r.failure_reason,
            }
        )

    rollup = _build_call_insights_rollup(db, client, rows, pipeline=pipeline)

    roi_state_out: Optional[Dict[str, Any]] = None
    if isinstance(client.meta, dict):
        rs = client.meta.get("roi_state")
        if isinstance(rs, dict):
            roi_state_out = dict(rs)

    offer_suggestion: Optional[Dict[str, Any]] = None
    try:
        from app.services.offer_ladder import match_offer_for_client, resolve_org_offer_ladder

        ladder = resolve_org_offer_ladder(db, org_id)
        if ladder:
            tags_for_match: List[str] = []
            if summary_out and isinstance(summary_out.get("tags"), list):
                tags_for_match = [str(t) for t in summary_out["tags"]]
            prospect_voice = None
            if isinstance(client.meta, dict):
                pv = client.meta.get("prospect_voice_profile")
                if isinstance(pv, dict):
                    prospect_voice = pv
            offer_suggestion = match_offer_for_client(
                ladder,
                lifecycle=_lifecycle_str(client),
                roi_tags=tags_for_match,
                headline=str((summary_out or {}).get("headline") or ""),
                prospect_voice=prospect_voice,
                has_testimonial_trigger=client_has_expansion_win_basis(client),
            )
    except Exception:
        offer_suggestion = None

    return {
        "client_id": str(client_id),
        "summary": summary_out,
        "insights": insights,
        "rollup": rollup,
        "roi_state": roi_state_out,
        "pipeline": pipeline,
        "offer_suggestion": offer_suggestion,
    }


def get_call_insight_tags_batch(db: Session, org_id: uuid.UUID, client_ids: List[uuid.UUID]) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    if not client_ids:
        return out
    rows = (
        db.query(ClientInsightSummary)
        .filter(
            ClientInsightSummary.org_id == org_id,
            ClientInsightSummary.client_id.in_(client_ids),
        )
        .all()
    )
    summ_by_cid = {r.client_id: r for r in rows}
    clients = (
        db.query(Client)
        .filter(Client.org_id == org_id, Client.id.in_(client_ids))
        .all()
    )
    client_by_id = {c.id: c for c in clients}
    fallback_map = _batch_fallback_opportunity_tags(db, org_id, client_ids)
    pipes = _batch_lead_pipeline_snapshots(db, org_id, client_ids)
    ladder = resolve_org_offer_ladder(db, org_id)
    offer_terms = offer_outcome_terms(ladder)
    core_offer = ladder.get("core_offer") if isinstance(ladder, dict) else None
    # 6 latest complete insights per client, one query (testimonial chip check).
    ranked = (
        db.query(
            ClientCallInsight.id.label("iid"),
            func.row_number()
            .over(partition_by=ClientCallInsight.client_id, order_by=desc(ClientCallInsight.computed_at))
            .label("rn"),
        )
        .filter(
            ClientCallInsight.org_id == org_id,
            ClientCallInsight.client_id.in_(client_ids),
            ClientCallInsight.status == "complete",
        )
        .subquery()
    )
    recent_rows = (
        db.query(ClientCallInsight, ranked.c.rn)
        .join(ranked, ranked.c.iid == ClientCallInsight.id)
        .filter(ranked.c.rn <= 6)
        .all()
    )
    recent_by_cid: Dict[uuid.UUID, List[ClientCallInsight]] = {cid: [] for cid in client_ids}
    for row, rn in sorted(recent_rows, key=lambda t: t[1]):
        recent_by_cid.setdefault(row.client_id, []).append(row)
    for cid in client_ids:
        c = client_by_id.get(cid)
        if not c:
            continue
        summ = summ_by_cid.get(cid)
        stored_tags: List[str] = []
        if summ and summ.tags:
            stored_tags = [str(t).lower().strip() for t in summ.tags if str(t).strip()]
        fb_tags = fallback_map.get(cid) or []
        tags = _resolve_client_board_tags(
            db,
            org_id,
            c,
            stored_tags=stored_tags,
            fallback_tags=fb_tags,
            pipe=pipes.get(cid),
            recent_insights=recent_by_cid.get(cid, []),
            offer_terms=offer_terms,
            core_offer=core_offer,
        )
        headline = (summ.headline or "")[:120] if summ else ""
        out[str(cid)] = {"tags": tags, "headline": headline}
    return out


def _merge_recommendation_actions(keep_actions: Any, remove_actions: Any) -> List[Dict[str, Any]]:
    """Union AI checklist actions by id; if either row marked completed, keep completed."""
    ka = keep_actions if isinstance(keep_actions, list) else []
    ra = remove_actions if isinstance(remove_actions, list) else []
    by_id: Dict[str, Dict[str, Any]] = {}
    for a in ka:
        if isinstance(a, dict) and a.get("id") is not None:
            by_id[str(a["id"])] = dict(a)
    for a in ra:
        if not isinstance(a, dict) or a.get("id") is None:
            continue
        k = str(a["id"])
        if k not in by_id:
            by_id[k] = dict(a)
        else:
            ex = by_id[k]
            if a.get("completed") and not ex.get("completed"):
                ex["completed"] = True
                ex["completed_at"] = a.get("completed_at") or ex.get("completed_at")
    return list(by_id.values())


def reconcile_call_insights_for_client_merge(
    db: Session,
    org_id: uuid.UUID,
    keep_id: uuid.UUID,
    remove_ids: List[uuid.UUID],
) -> None:
    """
    Move per-call insights and merge 1:1 tables before merged client rows are deleted.
    Avoids PK collisions on client_ai_recommendation_states / client_insight_summaries / health cache
    and prevents CASCADE from dropping ClientCallInsight rows for the merged-away profile.
    """
    if not remove_ids:
        return
    from app.models.client_ai_recommendation_state import ClientAIRecommendationState
    from app.models.client_health_score_cache import ClientHealthScoreCache

    keep_fathom_ids = {
        row[0]
        for row in db.query(ClientCallInsight.fathom_call_record_id)
        .filter(
            ClientCallInsight.org_id == org_id,
            ClientCallInsight.client_id == keep_id,
        )
        .all()
        if row[0] is not None
    }
    if keep_fathom_ids:
        db.query(ClientCallInsight).filter(
            ClientCallInsight.org_id == org_id,
            ClientCallInsight.client_id.in_(remove_ids),
            ClientCallInsight.fathom_call_record_id.in_(keep_fathom_ids),
        ).delete(synchronize_session=False)

    db.query(ClientCallInsight).filter(
        ClientCallInsight.org_id == org_id,
        ClientCallInsight.client_id.in_(remove_ids),
    ).update({ClientCallInsight.client_id: keep_id}, synchronize_session=False)

    keep_summ = db.query(ClientInsightSummary).filter(ClientInsightSummary.client_id == keep_id).first()
    for rid in remove_ids:
        r_summ = db.query(ClientInsightSummary).filter(ClientInsightSummary.client_id == rid).first()
        if not r_summ:
            continue
        if keep_summ is None:
            r_summ.client_id = keep_id
            keep_summ = r_summ
        else:
            kt = list(keep_summ.tags) if isinstance(keep_summ.tags, list) else []
            rt = list(r_summ.tags) if isinstance(r_summ.tags, list) else []
            tag_union: List[str] = []
            seen_l = set()
            for t in kt + rt:
                s = str(t).strip()
                if not s:
                    continue
                sl = s.lower()
                if sl in seen_l:
                    continue
                seen_l.add(sl)
                tag_union.append(s)
            keep_summ.tags = tag_union[:12]
            kh, rh = (keep_summ.headline or "").strip(), (r_summ.headline or "").strip()
            if not kh and rh:
                keep_summ.headline = r_summ.headline
            elif rh and len(rh) > len(kh):
                keep_summ.headline = r_summ.headline
            for attr in ("last_call_at", "last_insight_at"):
                a, b = getattr(keep_summ, attr), getattr(r_summ, attr)
                if b is not None and (a is None or b > a):
                    setattr(keep_summ, attr, b)
            if not (keep_summ.last_lifecycle_state or "").strip() and (r_summ.last_lifecycle_state or "").strip():
                keep_summ.last_lifecycle_state = r_summ.last_lifecycle_state
            if not (keep_summ.last_health_grade or "").strip() and (r_summ.last_health_grade or "").strip():
                keep_summ.last_health_grade = r_summ.last_health_grade
            if keep_summ.last_health_score is None and r_summ.last_health_score is not None:
                keep_summ.last_health_score = r_summ.last_health_score
            db.delete(r_summ)
    db.flush()

    keep_rec = db.query(ClientAIRecommendationState).filter(
        ClientAIRecommendationState.org_id == org_id,
        ClientAIRecommendationState.client_id == keep_id,
    ).first()
    for rid in remove_ids:
        r_rec = db.query(ClientAIRecommendationState).filter(
            ClientAIRecommendationState.org_id == org_id,
            ClientAIRecommendationState.client_id == rid,
        ).first()
        if not r_rec:
            continue
        if keep_rec is None:
            r_rec.client_id = keep_id
            keep_rec = r_rec
        else:
            merged = _merge_recommendation_actions(keep_rec.actions, r_rec.actions)
            keep_rec.actions = merged
            if not (keep_rec.headline or "").strip() and (r_rec.headline or "").strip():
                keep_rec.headline = r_rec.headline
            db.delete(r_rec)
        flag_modified(keep_rec, "actions")
    db.flush()

    db.query(ClientHealthScoreCache).filter(ClientHealthScoreCache.client_id.in_(remove_ids)).delete(
        synchronize_session=False
    )


def refresh_insight_summary_from_latest_stored_insight(
    db: Session,
    org_id: uuid.UUID,
    client_id: uuid.UUID,
) -> None:
    """Rebuild board headline/tags from the newest stored complete insight (no LLM, no Fathom re-ingest)."""
    client = db.query(Client).filter(Client.id == client_id, Client.org_id == org_id).first()
    if not client:
        return
    row = (
        db.query(ClientCallInsight)
        .filter(
            ClientCallInsight.org_id == org_id,
            ClientCallInsight.client_id == client_id,
            ClientCallInsight.status == "complete",
        )
        .order_by(desc(ClientCallInsight.computed_at))
        .first()
    )
    if not row or not row.insight_json or not isinstance(row.insight_json, dict):
        return
    fj = db.query(FathomCallRecord).filter(FathomCallRecord.id == row.fathom_call_record_id).first()
    if not fj:
        return
    from app.models.client_health_score_cache import ClientHealthScoreCache

    cache_row = db.query(ClientHealthScoreCache).filter(ClientHealthScoreCache.client_id == client_id).first()
    health: Dict[str, Any] = {
        "grade": (cache_row.grade if cache_row else "") or "",
        "score": float(cache_row.score) if cache_row and cache_row.score is not None else None,
    }
    _upsert_summary(db, org_id, client, fj, row.insight_json, health)


def reconcile_call_insights_for_dead_lifecycle(
    db: Session, org_id: uuid.UUID, client: Client
) -> None:
    """
    When a client enters Dead (kanban or automation): stamp revive on the board summary,
    re-validate the latest stored insight for dead lifecycle, and reset the win-back checklist.
    """
    from app.services.client_ai_recommendations_service import reset_recommendation_state_for_lifecycle

    reset_recommendation_state_for_lifecycle(db, client)

    summ = db.query(ClientInsightSummary).filter(ClientInsightSummary.client_id == client.id).first()
    if summ is None:
        summ = ClientInsightSummary(client_id=client.id, org_id=org_id, tags=[], headline="")
        db.add(summ)
    tags = [str(t).lower().strip() for t in (summ.tags or []) if str(t).strip()]
    if "revive" not in tags:
        tags.append("revive")
    summ.tags = list(dict.fromkeys(tags))[:12]
    summ.last_lifecycle_state = _lifecycle_str(client)

    row = (
        db.query(ClientCallInsight)
        .filter(
            ClientCallInsight.org_id == org_id,
            ClientCallInsight.client_id == client.id,
            ClientCallInsight.status == "complete",
        )
        .order_by(desc(ClientCallInsight.computed_at))
        .first()
    )
    if not row or not row.insight_json or not isinstance(row.insight_json, dict):
        db.flush()
        return

    fj = None
    if row.fathom_call_record_id:
        try:
            fj = db.query(FathomCallRecord).filter(FathomCallRecord.id == row.fathom_call_record_id).first()
        except Exception as fathom_err:
            from sqlalchemy.exc import ProgrammingError

            if isinstance(fathom_err, ProgrammingError) or "does not exist" in str(fathom_err).lower():
                refresh_insight_summary_from_latest_stored_insight(db, org_id, client.id)
                db.flush()
                return
            raise
    if not fj:
        refresh_insight_summary_from_latest_stored_insight(db, org_id, client.id)
        db.flush()
        return

    transcript = str(fj.transcript_text or "")
    meeting_at_iso = fj.meeting_at.isoformat() if fj.meeting_at else None
    ij = dict(row.insight_json)
    pipe = _lead_pipeline_snapshot(db, org_id, client.id)
    prior_roi = (client.meta or {}).get("roi_state") if isinstance(client.meta, dict) else {}
    from app.services.call_insight_context import build_client_engagement_snapshot

    engagement = build_client_engagement_snapshot(db, org_id, client, prior_roi_state=prior_roi)
    ij, roi_delta = apply_roi_validation(
        ij,
        transcript,
        _lifecycle_str(client),
        prior_roi,
        meeting_at_iso,
        pipe,
        testimonial_gate_bypass=upsell_referral_testimonial_gate_bypass(client),
        engagement=engagement,
    )
    if roi_delta:
        merge_client_roi_meta(client, roi_delta)
        flag_modified(client, "meta")
    row.insight_json = ij
    flag_modified(row, "insight_json")

    from app.models.client_health_score_cache import ClientHealthScoreCache

    cache_row = db.query(ClientHealthScoreCache).filter(ClientHealthScoreCache.client_id == client.id).first()
    health: Dict[str, Any] = {
        "grade": (cache_row.grade if cache_row else "") or "",
        "score": float(cache_row.score) if cache_row and cache_row.score is not None else None,
    }
    _upsert_summary(db, org_id, client, fj, ij, health)
    db.flush()


def on_client_became_dead(db: Session, org_id: uuid.UUID, client: Client) -> bool:
    """Sync reconcile + optional background LLM refresh when Fathom data exists."""
    reconcile_call_insights_for_dead_lifecycle(db, org_id, client)
    try:
        has_fathom = (
            db.query(FathomCallRecord.id)
            .filter(
                FathomCallRecord.org_id == org_id,
                FathomCallRecord.client_id == client.id,
                FathomCallRecord.sentiment_status == "complete",
            )
            .limit(1)
            .first()
            is not None
        )
    except Exception as exc:
        from sqlalchemy.exc import ProgrammingError

        if isinstance(exc, ProgrammingError) or "does not exist" in str(exc).lower():
            return False
        raise
    return has_fathom

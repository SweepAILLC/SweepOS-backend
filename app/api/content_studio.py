"""Content Studio: playbook, auto-drafted content bundle from sales signals, transcript analysis."""

from __future__ import annotations

import logging
import threading
import uuid
from typing import Any, Dict

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, status
from sqlalchemy.orm import Session

from app.api.deps import get_current_user, check_tab_access, get_db
from app.long_jobs import schedule_background_work
from app.core.rate_limit import check_sliding_window
from app.models.content_studio_transcript_analysis import ContentStudioTranscriptAnalysis
from app.models.user import User
from app.schemas.content_studio import (
    BootstrapResponse,
    CompletePatchBody,
    CompletePatchResponse,
    ContentStudioBundleOut,
    KnowledgeOut,
    KnowledgePutBody,
    ConceptEvidenceOut,
    PriorityReferenceOut,
    ReanalyzeResponse,
    SalesPlaybookOut,
    StageConceptOut,
    StageOut,
    TranscriptAnalyzeBody,
    TranscriptAnalyzeResponse,
    TranscriptListItem,
    TranscriptListResponse,
)
from app.services import content_studio_service as css
from app.services.content_studio_bundle import (
    BUNDLE_VERSION,
    STAGE_SET,
    compute_signals_fingerprint,
    default_bundle_placeholder,
    draft_content_studio_bundle_llm,
)
from app.services.content_studio_fathom_context import (
    build_sales_playbook_for_studio,
    collect_fathom_sales_signals,
)
from app.services.llm_client import llm_available
from app.models.client import Client
from app.services.health_score_cache_service import invalidate_health_score_cache

logger = logging.getLogger(__name__)
router = APIRouter()

_bundle_regen_locks: Dict[str, threading.Lock] = {}
_bundle_regen_meta_lock = threading.Lock()


def _require_content_studio_tab(
    db: Session,
    current_user: User,
) -> None:
    if not check_tab_access("content_studio", current_user, db):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Marketing Intel is not enabled for your organization.",
        )


def _org_id(user: User) -> uuid.UUID:
    raw = getattr(user, "selected_org_id", None) or user.org_id
    return raw if isinstance(raw, uuid.UUID) else uuid.UUID(str(raw))


def _user_orm(db: Session, user: User) -> User:
    from app.services.org_intelligence_profile import resolve_org_intelligence_user_row

    try:
        return resolve_org_intelligence_user_row(db, user)
    except ValueError:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found")


def _parse_bundle_dict(raw: Dict[str, Any]) -> ContentStudioBundleOut:
    """Walk the v3 bundle shape: top-level `stages` of TOF/MOF/BOF, each with bulleted concepts."""
    stages_out: list[StageOut] = []
    for stage_raw in raw.get("stages") or []:
        if not isinstance(stage_raw, dict):
            continue
        sid = str(stage_raw.get("id") or "").upper().strip()
        if sid not in STAGE_SET:
            continue
        concepts_out: list[StageConceptOut] = []
        for concept in stage_raw.get("concepts") or []:
            if not isinstance(concept, dict):
                continue
            cid = str(concept.get("id") or "").strip()
            if not cid:
                continue
            fmt = str(concept.get("format") or "short").lower().strip()
            if fmt not in ("long", "short"):
                fmt = "short"
            bullets = [
                str(b).strip()
                for b in (concept.get("bullets") or [])
                if isinstance(b, (str, int, float)) and str(b).strip()
            ]
            priority_ref_raw = concept.get("priority_reference")
            priority_ref = None
            if isinstance(priority_ref_raw, dict) and priority_ref_raw.get("permalink"):
                try:
                    priority_ref = PriorityReferenceOut(
                        rank=int(priority_ref_raw.get("rank") or 0),
                        selection_count=priority_ref_raw.get("selection_count"),
                        permalink=str(priority_ref_raw.get("permalink")),
                    )
                except (TypeError, ValueError):
                    priority_ref = None
            evidence = []
            for ev in (concept.get("evidence") or [])[:4]:
                if not isinstance(ev, dict) or ev.get("source") not in ("call", "dm") or not ev.get("label"):
                    continue
                try:
                    evidence.append(
                        ConceptEvidenceOut(
                            source=ev["source"],
                            kind=str(ev.get("kind") or "theme")[:40],
                            label=str(ev["label"])[:160],
                            quote=str(ev["quote"])[:280] if ev.get("quote") else None,
                            count=int(ev.get("count") or 0),
                            conversation_id=str(ev["conversation_id"]) if ev.get("conversation_id") else None,
                        )
                    )
                except (TypeError, ValueError):
                    continue
            concepts_out.append(
                StageConceptOut(
                    id=cid,
                    format=fmt,  # type: ignore[arg-type]
                    title=str(concept.get("title") or ""),
                    hook=str(concept.get("hook") or ""),
                    bullets=bullets,
                    why_for_icp=str(concept.get("why_for_icp") or ""),
                    funnel_path_to_sale=str(concept.get("funnel_path_to_sale") or ""),
                    priority_reference=priority_ref,
                    evidence=evidence,
                )
            )
        stages_out.append(
            StageOut(
                id=sid,  # type: ignore[arg-type]
                title=str(stage_raw.get("title") or ""),
                intro=str(stage_raw.get("intro") or stage_raw.get("body") or ""),
                concepts=concepts_out,
            )
        )

    src = raw.get("source")
    if src not in ("llm", "default", "fathom"):
        src = "llm"
    return ContentStudioBundleOut(
        version=int(raw.get("version") or BUNDLE_VERSION),
        signals_fingerprint=str(raw.get("signals_fingerprint") or ""),
        batch_id=str(raw.get("batch_id") or ""),
        generated_at=raw.get("generated_at") if isinstance(raw.get("generated_at"), str) else None,
        source=src,  # type: ignore[arg-type]
        stages=stages_out,
    )


# Automatic (bootstrap-triggered) regen fires once the user has worked through this much of
# any single stage's concepts, not on every signals change — regenerating on every fingerprint
# diff burned an LLM call per bootstrap whenever Fathom/Instagram signals shifted, even when the
# user hadn't touched most of the current batch yet. Manual "Reanalyze" (rate-limited, explicit
# user action) is unaffected and always regenerates on demand.
STAGE_DEPLETION_THRESHOLD = 0.7


def _bundle_is_valid(gen_row: Any) -> bool:
    """Whether gen_row holds a usable, current-version v3 bundle at all."""
    if not gen_row or not gen_row.ideas_json:
        return False
    raw = gen_row.ideas_json
    if not isinstance(raw, dict):
        return False
    return int(raw.get("version") or 0) >= BUNDLE_VERSION


def _stage_depletion_trigger(gen_row: Any, completed_ids: list[str]) -> bool:
    """True once the user has completed >= STAGE_DEPLETION_THRESHOLD of any stage's concepts
    in the current bundle — i.e. they're close to running out of ideas in that section."""
    if not _bundle_is_valid(gen_row):
        return False
    stages = gen_row.ideas_json.get("stages")
    if not isinstance(stages, list):
        return False
    done = set(completed_ids)
    for stage in stages:
        if not isinstance(stage, dict):
            continue
        concept_ids = [
            str(c["id"]) for c in (stage.get("concepts") or []) if isinstance(c, dict) and c.get("id")
        ]
        if not concept_ids:
            continue
        done_count = sum(1 for cid in concept_ids if cid in done)
        if done_count / len(concept_ids) >= STAGE_DEPLETION_THRESHOLD:
            return True
    return False


def _get_org_regen_lock(org_id: uuid.UUID) -> threading.Lock:
    key = str(org_id)
    with _bundle_regen_meta_lock:
        if key not in _bundle_regen_locks:
            _bundle_regen_locks[key] = threading.Lock()
        return _bundle_regen_locks[key]


def _regenerate_bundle_outside_session(
    org_id: uuid.UUID,
    user_id: uuid.UUID,
    fingerprint: str,
) -> None:
    """Run LLM bundle generation with its own short-lived DB session so we don't hold connections."""
    from app.db.session import SessionLocal
    from app.services.user_ai_profile_context import extract_ai_profile_for_llm

    db2 = SessionLocal()
    try:
        signals = collect_fathom_sales_signals(db2, org_id)
        urow = db2.query(User).filter(User.id == user_id).first()
        bundle: Dict[str, Any] | None = None
        if llm_available() and urow:
            try:
                bundle = draft_content_studio_bundle_llm(db2, org_id, urow, signals, fingerprint)
            except Exception:
                logger.exception("Content studio bundle LLM failed for org %s", org_id)
                bundle = None
        if not bundle:
            existing_row = css.get_latest_generation_row(db2, org_id)
            existing_raw = existing_row.ideas_json if existing_row else None
            existing_source = existing_raw.get("source") if isinstance(existing_raw, dict) else None
            if existing_source == "llm":
                logger.warning(
                    "Content studio bundle regen fell back to placeholder for org %s; "
                    "keeping existing LLM-drafted bundle instead of overwriting it",
                    org_id,
                )
                return
            bundle = default_bundle_placeholder(fingerprint)
        if bundle.get("dm_grounded"):
            from app.services.dm_sales_signal_service import dm_output_still_allowed

            dm_quotes = [
                q for t in (signals.get("dm_themes") or []) if isinstance(t, dict)
                for q in (t.get("sample_quotes") or [])
            ]
            if not dm_output_still_allowed(db2, org_id, signals.get("dm_account"), dm_quotes):
                # Instagram was disconnected or switched, or a quoted thread was forgotten,
                # during the model call: drop this draft; the next visit regenerates.
                logger.info("content studio: dropped DM-grounded bundle after disconnect org=%s", org_id)
                return
        bid = uuid.UUID(str(bundle["batch_id"]))
        css.upsert_generation(db2, org_id, urow.id if urow else user_id, bid, bundle)
        if urow:
            from types import SimpleNamespace

            auth_proxy = SimpleNamespace(
                id=urow.id,
                email=urow.email,
                org_id=org_id,
                selected_org_id=org_id,
            )
            css.set_user_content_studio_batch_and_completions(
                db2, urow, str(bid), [], auth_user=auth_proxy
            )
    except Exception:
        logger.exception("Content studio bundle regen failed for org %s", org_id)
    finally:
        db2.close()


@router.get("/bootstrap", response_model=BootstrapResponse)
def get_bootstrap(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    _require_content_studio_tab(db, current_user)
    org_id = _org_id(current_user)
    knowledge_dict = css.load_knowledge_grouped(db, org_id)
    knowledge = KnowledgeOut(**knowledge_dict)
    # One pass over the org's call signals, shared by the playbook and the fingerprint (was two).
    signals = collect_fathom_sales_signals(db, org_id)
    sp_source, sp_paragraphs = build_sales_playbook_for_studio(db, org_id, use_llm_synthesis=False, signals=signals)
    sales_playbook = SalesPlaybookOut(source=sp_source, paragraphs=sp_paragraphs)

    fingerprint = compute_signals_fingerprint(db, org_id, signals=signals)
    gen_row = css.get_latest_generation_row(db, org_id)
    urow = _user_orm(db, current_user)

    prof = urow.ai_profile if isinstance(urow.ai_profile, dict) else {}
    bid_prof, completed = css.content_studio_state_from_profile(prof)

    # Regenerate in the background only when the stored bundle is unusable (missing/old
    # version) or the user is close to running out of ideas in some stage — not on every
    # signals change, so the current batch persists across bootstraps and we don't spend an
    # LLM call per visit. Do not block the request; return the last known bundle (if any) so
    # the UI can keep rendering while a fresh draft is generated.
    if not _bundle_is_valid(gen_row) or _stage_depletion_trigger(gen_row, completed):
        lock = _get_org_regen_lock(org_id)
        if lock.acquire(blocking=False):
            try:
                schedule_background_work(
                    _regenerate_bundle_outside_session,
                    None,
                    org_id,
                    urow.id,
                    fingerprint,
                )
            finally:
                lock.release()
        # Do not wait on the lock here; another request already kicked off regen.
        # We intentionally keep using gen_row from before so callers see the previous bundle.

    content_bundle: ContentStudioBundleOut | None = None
    if gen_row and isinstance(gen_row.ideas_json, dict) and int(gen_row.ideas_json.get("version") or 0) >= BUNDLE_VERSION:
        content_bundle = _parse_bundle_dict(gen_row.ideas_json)

    row_batch = str(gen_row.batch_id) if gen_row else None

    return BootstrapResponse(
        knowledge=knowledge,
        sales_playbook=sales_playbook,
        content_bundle=content_bundle,
        completed_idea_ids=completed,
        batch_id=bid_prof or row_batch,
    )


@router.post("/reanalyze", response_model=ReanalyzeResponse)
def post_content_studio_reanalyze(
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """
    Rate-limited: requeue any stuck/failed call-insight + call-library reports from
    calls already ingested via the Fathom webhook, invalidate client health caches
    (Intelligence / board), and regenerate the Content Studio bundle (all sections +
    voice/marketing) from fresh signals.

    Does not pull historical meetings from Fathom's API — that bulk sync was removed
    (expensive and prone to overloading the worker); real-time webhook ingestion is
    the only ingestion path now.
    """
    _require_content_studio_tab(db, current_user)
    org_id = _org_id(current_user)
    check_sliding_window(
        f"cs_reanalyze_{org_id}_{current_user.id}",
        max_requests=3,
        window_seconds=3600,
        endpoint_name="content_studio_reanalyze",
    )
    urow = _user_orm(db, current_user)

    from app.services.call_library_queue import requeue_stuck_pending_reports

    requeued = requeue_stuck_pending_reports(db, org_id, background_tasks)
    result = {"requeued_call_library_reports": requeued}

    cids = [row[0] for row in db.query(Client.id).filter(Client.org_id == org_id).all()]
    for cid in cids:
        try:
            invalidate_health_score_cache(db, cid, org_id, do_commit=False)
        except Exception:
            logger.exception("content_studio reanalyze: invalidate health cache for client %s", cid)
    try:
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("content_studio reanalyze: commit after health invalidation")

    fingerprint = compute_signals_fingerprint(db, org_id)
    lock = _get_org_regen_lock(org_id)
    if lock.acquire(blocking=False):
        try:
            t = threading.Thread(
                target=_regenerate_bundle_outside_session,
                args=(org_id, urow.id, fingerprint),
                daemon=True,
            )
            t.start()
        finally:
            lock.release()

    return ReanalyzeResponse(
        fathom_sync=result,
        bundle_regenerating=True,
        health_clients_invalidated=len(cids),
    )


@router.put("/knowledge", response_model=KnowledgeOut)
def put_knowledge(
    body: KnowledgePutBody,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    _require_content_studio_tab(db, current_user)
    org_id = _org_id(current_user)
    css.replace_knowledge(
        db,
        org_id,
        body.objections,
        body.closing,
        body.reframes,
    )
    return KnowledgeOut(**css.load_knowledge_grouped(db, org_id))


@router.patch("/ideas/complete", response_model=CompletePatchResponse)
def patch_ideas_complete(
    body: CompletePatchBody,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    _require_content_studio_tab(db, current_user)
    org_id = _org_id(current_user)
    urow = _user_orm(db, current_user)
    gen_row = css.get_latest_generation_row(db, org_id)
    if not gen_row:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Content bundle not loaded yet.",
        )
    valid = css.valid_idea_ids_from_ideas_json(gen_row.ideas_json)
    filtered = [x for x in body.completed_idea_ids if x in valid]
    batch_id = str(gen_row.batch_id)
    updated_at = css.set_user_content_studio_batch_and_completions(
        db, urow, batch_id, filtered, auth_user=current_user
    )

    return CompletePatchResponse(
        completed_idea_ids=filtered,
        batch_id=batch_id,
        updated_at=updated_at,
    )


@router.post("/transcripts/analyze", response_model=TranscriptAnalyzeResponse)
def post_transcript_analyze(
    body: TranscriptAnalyzeBody,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    _require_content_studio_tab(db, current_user)
    check_sliding_window(
        f"cs_analyze_{current_user.id}_{_org_id(current_user)}",
        max_requests=8,
        window_seconds=300,
        endpoint_name="content_studio_transcript_analyze",
    )
    if not llm_available():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="AI analysis is not configured (missing LLM API key).",
        )
    org_id = _org_id(current_user)
    urow = _user_orm(db, current_user)
    try:
        analysis = css.analyze_transcript_llm(
            db,
            org_id,
            body.transcript,
            body.purpose,
            body.mixed_note,
            urow,
        )
    except RuntimeError as e:
        if "budget" in str(e).lower():
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="AI usage limit reached. Try again later.",
            ) from e
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(e)[:200]) from e
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"Analysis failed: {str(e)[:200]}",
        ) from e

    if not isinstance(analysis, dict):
        analysis = {"summary": "Unable to parse structured analysis.", "raw": str(analysis)[:2000]}

    rid = css.persist_transcript_analysis(
        db,
        org_id,
        urow.id,
        body.transcript,
        body.purpose,
        body.mixed_note,
        analysis,
    )
    return TranscriptAnalyzeResponse(id=str(rid), purpose=body.purpose, analysis=analysis)


@router.get("/transcripts", response_model=TranscriptListResponse)
def list_transcripts(
    limit: int = 20,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    _require_content_studio_tab(db, current_user)
    org_id = _org_id(current_user)
    lim = max(1, min(limit, 50))
    rows = (
        db.query(ContentStudioTranscriptAnalysis)
        .filter(ContentStudioTranscriptAnalysis.org_id == org_id)
        .order_by(ContentStudioTranscriptAnalysis.created_at.desc())
        .limit(lim)
        .all()
    )
    items: list[TranscriptListItem] = []
    for r in rows:
        aj = r.analysis_json if isinstance(r.analysis_json, dict) else {}
        summ = aj.get("summary") if isinstance(aj.get("summary"), str) else None
        items.append(
            TranscriptListItem(
                id=str(r.id),
                purpose=r.purpose,
                mixed_note=r.mixed_note,
                created_at=r.created_at.isoformat() if r.created_at else None,
                summary=(summ or "")[:400] or None,
            )
        )
    return TranscriptListResponse(items=items)

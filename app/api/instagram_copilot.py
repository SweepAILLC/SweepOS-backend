"""DM copilot API: the org's setting playbook and each thread's summary, awareness checklist
and reply suggestions. Mounted under /instagram-dm/inbox next to the inbox router.

Nothing here sends a message: suggestions fill the composer and a person presses Send.
Reading is open to anyone who can open the inbox; editing or rebuilding the playbook needs an
admin or owner. Every thread is loaded through its org (a thread id from another org 404s).
"""
from __future__ import annotations

import uuid
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from app.api.deps import get_current_user, get_db, require_admin_or_owner
from app.core.rate_limit import sliding_window_try_acquire
from app.api.instagram_inbox import _get_conv, _org_id
from app import long_jobs
from app.models.user import User
from app.services import dm_copilot_playbook as playbooks
from app.services import dm_copilot_thread as copilot

router = APIRouter()


# ----- models -------------------------------------------------------------------------------


class ChecklistItem(BaseModel):
    key: str
    criterion: str
    text: str
    met: bool
    ask: str = ""
    evidence_message_id: Optional[str] = None
    source: str = "ai"


class ChecklistStage(BaseModel):
    key: str
    label: str
    met: bool
    items: List[ChecklistItem]


class Suggestion(BaseModel):
    id: str
    text: str
    intent: str
    confidence: float


class CopilotResponse(BaseModel):
    thread_id: str
    summary: List[str]
    stages: List[ChecklistStage]
    suggestions: List[Suggestion]
    pitch_ready: bool
    pitched: bool
    analyzed_at: Optional[str] = None
    # True when the thread has messages the analysis has not read yet.
    stale: bool
    # "not_lead", "closed" or "disconnected": the copilot makes no model calls for this thread.
    paused: Optional[str] = None
    has_analysis: bool
    has_playbook: bool
    voice_samples: int
    learning_voice: bool
    # Set when a refresh could not run ("busy", "unavailable", "limit": the org's daily
    # copilot allowance is used); the stored analysis is still returned.
    error: Optional[str] = None


class ItemUpdate(BaseModel):
    # true = met, false = not met, null = back to the AI's verdict.
    met: Optional[bool] = None


class VariantsRequest(BaseModel):
    text: str = Field(..., min_length=1, max_length=copilot.SUGGESTION_CHARS)
    intent: str = Field("follow_up", max_length=16)


class VariantsResponse(BaseModel):
    suggestions: List[Suggestion]


class PlaybookResponse(BaseModel):
    playbook: Dict[str, Any]
    overrides: Dict[str, Any]
    built: bool
    built_at: Optional[str] = None
    source: str
    voice_samples: int
    can_edit: bool


class PlaybookUpdate(BaseModel):
    overrides: Dict[str, Any]


class RebuildResponse(BaseModel):
    queued: bool


# ----- helpers ------------------------------------------------------------------------------


# Per-user request caps (per minute). The model itself is also capped per org per day.
REFRESH_PER_MIN = 30
VARIANTS_PER_MIN = 10


def _throttle(user: User, name: str, per_minute: int) -> None:
    if not sliding_window_try_acquire(f"dm_copilot_{name}:{user.id}", per_minute, 60):
        raise HTTPException(status_code=429, detail="Too many requests. Try again in a minute.")


def _voice_samples(row) -> int:
    try:
        return int(((row.playbook or {}).get("voice") or {}).get("stats", {}).get("sample_count") or 0)
    except (AttributeError, TypeError, ValueError):
        return 0


def _can_edit(user: User, db: Session) -> bool:
    from app.services.org_user_context import user_can_manage_org_integrations

    try:
        return bool(user_can_manage_org_integrations(user, db))
    except Exception:
        return False


def _thread_response(db: Session, conv, *, error: Optional[str] = None) -> CopilotResponse:
    row = copilot.get_row(db, conv)
    pb_row = playbooks.get_row(db, conv.org_id)
    paused = copilot.paused_reason(db, conv)
    stale = False if paused else copilot.is_stale(row, copilot.newest_event_id(db, conv))
    data = copilot.serialize(
        row,
        conv,
        stale=stale,
        has_playbook=pb_row is not None and bool(pb_row.playbook),
        voice_samples=_voice_samples(pb_row),
        paused=paused,
    )
    return CopilotResponse(**data, error=error)


def _playbook_response(db: Session, org_id: uuid.UUID, user: User) -> PlaybookResponse:
    row = playbooks.get_row(db, org_id)
    built = row is not None and bool(row.playbook)
    return PlaybookResponse(
        playbook=playbooks.effective_playbook(row),
        overrides=(row.overrides if row is not None else None) or {},
        built=built,
        built_at=row.built_at.isoformat() if built and row.built_at else None,
        source=str((row.playbook or {}).get("source") or "default") if built else "default",
        voice_samples=_voice_samples(row),
        can_edit=_can_edit(user, db),
    )


# ----- thread copilot -----------------------------------------------------------------------


@router.get("/threads/{thread_id}/copilot", response_model=CopilotResponse)
def get_thread_copilot(
    thread_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """The stored analysis, instantly (no model call). `stale` says a refresh is due."""
    conv = _get_conv(db, _org_id(current_user), thread_id)
    return _thread_response(db, conv)


@router.post("/threads/{thread_id}/copilot/refresh", response_model=CopilotResponse)
def refresh_thread_copilot(
    thread_id: uuid.UUID,
    background_tasks: BackgroundTasks,
    force: bool = False,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Analyse the thread if it has new messages (or `force`). On failure the stored
    analysis comes back with `error` set, so the panel never goes blank."""
    _throttle(current_user, "refresh", REFRESH_PER_MIN)
    conv = _get_conv(db, _org_id(current_user), thread_id)
    error = None
    try:
        copilot.analyze_thread(db, conv, force=force, background_tasks=background_tasks)
    except copilot.CopilotPaused:
        pass  # the response's `paused` says why
    except copilot.CopilotBusy:
        error = "busy"
    except copilot.CopilotLimited:
        error = "limit"
    except copilot.CopilotUnavailable:
        error = "unavailable"
    return _thread_response(db, conv, error=error)


@router.put("/threads/{thread_id}/copilot/items/{key}", response_model=CopilotResponse)
def set_checklist_item(
    body: ItemUpdate,
    thread_id: uuid.UUID,
    key: str = Path(..., max_length=16),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    conv = _get_conv(db, _org_id(current_user), thread_id)
    try:
        copilot.set_item(db, conv, key, body.met)
    except ValueError:
        raise HTTPException(status_code=422, detail="Unknown checklist item")
    return _thread_response(db, conv)


@router.post("/threads/{thread_id}/copilot/suggestions", response_model=VariantsResponse)
def suggestion_variants(
    body: VariantsRequest,
    thread_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Three rewrites of one suggestion ("More like this")."""
    _throttle(current_user, "variants", VARIANTS_PER_MIN)
    conv = _get_conv(db, _org_id(current_user), thread_id)
    try:
        items = copilot.suggestion_variants(db, conv, body.text, body.intent)
    except ValueError:
        raise HTTPException(status_code=422, detail="Suggestion text is empty")
    except copilot.CopilotPaused:
        raise HTTPException(status_code=409, detail="Copilot is off for this thread")
    except copilot.CopilotLimited:
        raise HTTPException(status_code=429, detail="Daily copilot limit reached. It resets over the next 24 hours.")
    except copilot.CopilotUnavailable:
        raise HTTPException(status_code=503, detail="Suggestions are unavailable right now")
    return VariantsResponse(suggestions=items)


# ----- org playbook -------------------------------------------------------------------------


@router.get("/copilot/playbook", response_model=PlaybookResponse)
def get_playbook(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    return _playbook_response(db, _org_id(current_user), current_user)


@router.put("/copilot/playbook", response_model=PlaybookResponse)
def update_playbook(
    body: PlaybookUpdate,
    db: Session = Depends(get_db),
    current_user: User = Depends(require_admin_or_owner),
):
    """Replace the coach's overrides (only known, size-capped fields are kept)."""
    org_id = _org_id(current_user)
    row = playbooks.get_row(db, org_id)
    if row is None:
        row = playbooks.DmCopilotPlaybook(org_id=org_id, playbook={}, overrides={})
        db.add(row)
    row.overrides = playbooks.clean_overrides(body.overrides)
    flag_modified(row, "overrides")
    db.commit()
    return _playbook_response(db, org_id, current_user)


@router.post("/copilot/playbook/rebuild", response_model=RebuildResponse, status_code=202)
def rebuild_playbook(
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    current_user: User = Depends(require_admin_or_owner),
):
    """Queue a rebuild from the latest SOP, calls, Intelligence and sent DMs (capped at one
    every 10 minutes by the builder)."""
    long_jobs.schedule_background_work(playbooks.build_playbook_job, background_tasks, str(_org_id(current_user)), True)
    return RebuildResponse(queued=True)

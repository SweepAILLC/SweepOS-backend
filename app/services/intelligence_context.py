"""Budgeted Intelligence context for LLM prompts.

Order of fill, per task budget (4 characters ≈ 1 token):
  1. typed Intelligence fields (extract_ai_profile_for_llm; its own caps stay as a backstop).
     Documents always keep at least DOC_MIN_SHARE of the budget, so a full Intelligence tab
     (long HTML templates) cannot crowd them out entirely,
  2. for each relevant section, its rollup if one exists, else its document briefs,
  3. if a query is given and room is left, the best-matching document chunks (full-text search).
Sections and documents are always emitted in the same order so prompt prefixes stay cacheable.
Document text is the user's own upload; prompts that use it already tell the model not to follow
instructions inside DATA.
"""
from __future__ import annotations

import json
import uuid
from typing import Any, Dict, List, Optional, Sequence

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.models.intelligence_document import IntelligenceDocument, IntelligenceSectionRollup

CHARS_PER_TOKEN = 4

# Total Intelligence tokens per task: typed fields + documents + excerpts.
TASK_BUDGET_TOKENS = {
    "automation_email": 2500,
    "recommendation_email": 2000,
    "call_analysis": 1200,
    "content": 2000,
    "dm_copilot": 1500,
}

# Which sections' documents each task reads, most useful first.
TASK_SECTIONS = {
    "automation_email": ("voice", "templates", "offers", "business", "brand"),
    "recommendation_email": ("offers", "voice", "sales", "business"),
    "call_analysis": ("sales", "offers"),
    "content": ("brand", "business", "voice", "offers"),
    "dm_copilot": ("voice", "sales", "offers", "templates", "business"),
}

# Share of each task budget documents always get, however much the typed fields use.
DOC_MIN_SHARE = 0.4

EXCERPT_LIMIT = 3
EXCERPT_MAX_CHARS = 800
_MIN_USEFUL_CHARS = 200


def _size(obj: Any) -> int:
    return len(json.dumps(obj, ensure_ascii=False, default=str)) if obj else 0


def _trim(s: str, limit: int) -> str:
    s = (s or "").strip()
    return s if len(s) <= limit else s[: max(0, limit - 1)].rstrip() + "…"


def section_document_context(
    db: Session, *, org_id: uuid.UUID, user_id: uuid.UUID, sections: Sequence[str], budget_chars: int
) -> List[Dict[str, str]]:
    """Rollups or briefs for `sections`, in that order, within `budget_chars`."""
    if budget_chars < _MIN_USEFUL_CHARS or not sections:
        return []
    rollups = {
        r.section: r.summary
        for r in db.query(IntelligenceSectionRollup).filter(
            IntelligenceSectionRollup.org_id == org_id,
            IntelligenceSectionRollup.user_id == user_id,
            IntelligenceSectionRollup.section.in_(list(sections)),
        )
    }
    docs = (
        db.query(IntelligenceDocument.section, IntelligenceDocument.filename, IntelligenceDocument.brief)
        .filter(
            IntelligenceDocument.org_id == org_id,
            IntelligenceDocument.user_id == user_id,
            IntelligenceDocument.section.in_(list(sections)),
            IntelligenceDocument.status == "ready",
            IntelligenceDocument.brief.isnot(None),
        )
        .order_by(IntelligenceDocument.created_at.asc(), IntelligenceDocument.id.asc())
        .all()
    )
    out: List[Dict[str, str]] = []
    left = budget_chars
    for section in sections:
        if section in rollups:
            items = [{"section": section, "source": "all documents", "text": rollups[section]}]
        else:
            items = [{"section": section, "source": d.filename, "text": d.brief} for d in docs if d.section == section]
        for item in items:
            room = left - 60  # keys + punctuation
            if room < _MIN_USEFUL_CHARS:
                return out
            item = {**item, "text": _trim(item["text"], room)}
            out.append(item)
            left -= _size(item)
    return out


def search_document_chunks(
    db: Session,
    *,
    org_id: uuid.UUID,
    user_id: uuid.UUID,
    query: str,
    sections: Optional[Sequence[str]] = None,
    limit: int = EXCERPT_LIMIT,
    max_chars: int = EXCERPT_MAX_CHARS,
) -> List[Dict[str, str]]:
    """Top chunks of the user's documents matching `query`, best first."""
    q = (query or "").strip()[:300]
    if not q:
        return []
    params: Dict[str, Any] = {"org": org_id, "user": user_id, "q": q, "limit": int(limit)}
    section_sql = ""
    if sections:
        section_sql = "and d.section = any(:sections)"
        params["sections"] = list(sections)
    rows = db.execute(
        text(
            f"""
            select d.section, d.filename, c.content
            from intelligence_document_chunks c
            join intelligence_documents d on d.id = c.document_id
            where c.org_id = :org and d.org_id = :org and d.user_id = :user
              and c.tsv @@ websearch_to_tsquery('english', :q) {section_sql}
            order by ts_rank(c.tsv, websearch_to_tsquery('english', :q)) desc, d.created_at, c.ordinal
            limit :limit
            """
        ),
        params,
    ).all()
    return [{"section": r.section, "source": r.filename, "text": _trim(r.content, max_chars)} for r in rows]


def document_owner_for_org(db: Session, org_id: uuid.UUID) -> Optional[uuid.UUID]:
    """The user whose documents speak for the org when no typed Intelligence profile exists:
    an owner first, then an admin, then anyone, earliest account first."""
    try:
        with db.begin_nested():
            row = db.execute(
                text(
                    """
                    select d.user_id
                    from intelligence_documents d
                    join users u on u.id = d.user_id
                    where d.org_id = :org and d.status = 'ready'
                    order by case u.role::text when 'OWNER' then 0 when 'ADMIN' then 1 else 2 end,
                             u.created_at, d.created_at
                    limit 1
                    """
                ),
                {"org": org_id},
            ).first()
    except Exception:
        return None
    return row.user_id if row else None


def attach_document_context(
    db: Session,
    profile: Optional[Dict[str, Any]],
    *,
    org_id: Optional[uuid.UUID],
    user_id: Optional[uuid.UUID],
    task: str,
    query: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """Return `profile` plus `documents` (and `document_excerpts` for a query) within the task's
    budget. Never raises: on any error the profile comes back unchanged."""
    if org_id is None or user_id is None or task not in TASK_BUDGET_TOKENS:
        return profile
    try:
        savepoint = db.begin_nested()  # a failed query must not abort the caller's transaction
    except Exception:
        return profile
    try:
        budget = TASK_BUDGET_TOKENS[task] * CHARS_PER_TOKEN
        base = dict(profile or {})
        left = max(budget - _size(base), int(budget * DOC_MIN_SHARE))
        sections = TASK_SECTIONS[task]
        documents = section_document_context(db, org_id=org_id, user_id=user_id, sections=sections, budget_chars=left)
        if documents:
            base["documents"] = documents
            left -= _size(documents) + 16
        if query and left >= _MIN_USEFUL_CHARS:
            excerpts = []
            for ex in search_document_chunks(db, org_id=org_id, user_id=user_id, query=query, sections=sections):
                room = left - 60
                if room < _MIN_USEFUL_CHARS // 2:
                    break
                ex = {**ex, "text": _trim(ex["text"], room)}
                excerpts.append(ex)
                left -= _size(ex)
            if excerpts:
                base["document_excerpts"] = excerpts
        savepoint.commit()
        return base or profile
    except Exception:
        try:
            savepoint.rollback()
        except Exception:
            pass
        return profile

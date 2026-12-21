"""DM sales signals into org_sales_content_themes (source="dm").

Each mined thread adds its questions and objections to the org's DM themes, once per thread:
occurrence_count and distinct_client_count count threads (contributing_client_ids holds
conversation ids for this source). A re-mine adds only what is new and takes back what the
thread no longer says; deleting a thread takes all of it back. A theme no thread supports any
more is removed. Existing sources (check_in, sales_call) are never touched.

Merging: the prompt already reuses the org's labels; on top of that a new label whose word
set nearly matches an existing DM theme of the same kind joins that theme.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Tuple

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.dm_sales_signals import InstagramConversationSignal
from app.models.org_sales_content_theme import OrgSalesContentTheme
from app.services.org_sales_theme_normalize import _word_core

logger = logging.getLogger(__name__)

SOURCE = "dm"
NEAR_DUPLICATE_JACCARD = 0.75


def _contributions(signals: Optional[Dict[str, Any]]) -> Dict[str, Dict[str, str]]:
    """key -> {label, kind, quote} for one thread's signals (first occurrence wins)."""
    out: Dict[str, Dict[str, str]] = {}
    for kind, field in (("question", "questions"), ("objection", "objections")):
        for it in (signals or {}).get(field) or []:
            if not isinstance(it, dict) or not it.get("key"):
                continue
            out.setdefault(str(it["key"]), {"label": str(it.get("label") or ""), "kind": kind,
                                            "quote": str(it.get("quote") or "")})
    return out


def written_quotes(signals: Optional[Dict[str, Any]]) -> Dict[str, str]:
    """Theme key -> the sample quote this thread put there, as recorded at store time (keys
    are the themes it joined, including near-duplicate merges). Older rows fall back to
    their own keys and quotes."""
    recorded = (signals or {}).get("theme_quotes")
    if isinstance(recorded, dict):
        return {str(k): str(v or "") for k, v in recorded.items()}
    return {k: v["quote"] for k, v in _contributions(signals).items()}


def _words(label: str) -> set:
    return set(_word_core(label).split())


def _near_duplicate(label: str, kind: str, rows: Iterable[OrgSalesContentTheme]) -> Optional[str]:
    mine = _words(label)
    if not mine:
        return None
    best: Tuple[float, Optional[str]] = (0.0, None)
    for r in rows:
        if r.kind != kind:
            continue
        theirs = _words(r.label or "")
        if not theirs:
            continue
        score = len(mine & theirs) / len(mine | theirs)
        if score > best[0]:
            best = (score, r.theme_key)
    return best[1] if best[0] >= NEAR_DUPLICATE_JACCARD else None


def _org_rows(db: Session, org_id: uuid.UUID) -> Dict[str, OrgSalesContentTheme]:
    rows = (
        db.query(OrgSalesContentTheme)
        .filter(OrgSalesContentTheme.org_id == org_id, OrgSalesContentTheme.source == SOURCE)
        .order_by(OrgSalesContentTheme.theme_key)
        .with_for_update()  # read-modify-write of ids and counts: a parallel store or forget waits
        .all()
    )
    return {r.theme_key: r for r in rows}


def _get_or_create(db: Session, org_id: uuid.UUID, key: str, label: str, kind: str, now: datetime) -> OrgSalesContentTheme:
    db.execute(
        pg_insert(OrgSalesContentTheme)
        .values(id=uuid.uuid4(), org_id=org_id, theme_key=key, source=SOURCE, kind=kind, label=label[:220] or None,
                occurrence_count=0, distinct_client_count=0, closed_won_count=0, contributing_client_ids=[],
                sample_quotes=[], first_seen_at=now, last_seen_at=now)
        .on_conflict_do_nothing(constraint="uq_org_sales_content_theme_org_key_source")
    )
    return (
        db.query(OrgSalesContentTheme)
        .filter(OrgSalesContentTheme.org_id == org_id, OrgSalesContentTheme.theme_key == key,
                OrgSalesContentTheme.source == SOURCE)
        .with_for_update()
        .one()
    )


def _add(row: OrgSalesContentTheme, conv_id: str, quote: str, prev_written: str, now: datetime) -> str:
    """Count the thread once and keep its one sample quote current. Returns the quote this
    thread now owns in sample_quotes ("" when none), so it can be taken back exactly."""
    max_ids = int(getattr(settings, "ORG_SALES_THEME_MAX_CONTRIBUTING_CLIENTS", 500) or 500)
    max_samples = int(getattr(settings, "ORG_SALES_THEME_MAX_SAMPLE_QUOTES", 8) or 8)
    ids = [str(x) for x in (row.contributing_client_ids or []) if x]
    row.last_seen_at = now
    if conv_id not in ids:
        if len(ids) >= max_ids:
            return ""  # full: counts stay tied to the ids we can take back
        ids.append(conv_id)
        row.contributing_client_ids = ids
        row.occurrence_count = int(row.occurrence_count or 0) + 1
        row.distinct_client_count = len(set(ids))
    samples = [str(s) for s in (row.sample_quotes or []) if s]
    if prev_written and prev_written != quote:
        samples = [s for s in samples if s != prev_written]  # the thread now says something else
    written = ""
    if quote and quote in samples:
        written = quote if prev_written == quote else ""
    elif quote and len(samples) < max_samples:
        samples.append(quote)
        written = quote
    row.sample_quotes = samples
    return written


def _unreadable(row: InstagramConversationSignal, previous: Optional[Dict[str, Any]]) -> bool:
    """The thread's stored signals exist but cannot be read (e.g. a rotated key): we no longer
    know which sample quote is its own."""
    return previous is None and bool(row.signals_encrypted) and bool(row.theme_keys)


def _take_back(db: Session, row: OrgSalesContentTheme, conv_id: str, quote: str, *, clear_samples: bool = False) -> None:
    ids = [str(x) for x in (row.contributing_client_ids or []) if x]
    if clear_samples:
        row.sample_quotes = []  # the thread's own quote is unknown: drop them all, never keep it
    if conv_id not in ids:
        return
    ids.remove(conv_id)
    row.contributing_client_ids = ids
    row.occurrence_count = max(0, int(row.occurrence_count or 0) - 1)
    row.distinct_client_count = len(set(ids))
    row.sample_quotes = [s for s in (row.sample_quotes or []) if s and s != quote]
    if row.occurrence_count <= 0:
        db.delete(row)


def apply(
    db: Session,
    row: InstagramConversationSignal,
    *,
    current: Optional[Dict[str, Any]],
    previous: Optional[Dict[str, Any]] = None,
    now: datetime,
) -> List[str]:
    """Bring the org's DM themes in line with this thread's current signals. Returns the
    theme keys the thread now contributes to (also stored on the row). Caller commits."""
    conv_id = str(row.conversation_id)
    prev_quotes = written_quotes(previous)
    before = set(row.theme_keys or [])
    existing = _org_rows(db, row.org_id)
    if _unreadable(row, previous):
        for key in before:
            if key in existing:
                existing[key].sample_quotes = []
    after: Dict[str, Dict[str, str]] = {}
    for key, item in _contributions(current).items():
        target = key
        if key not in existing and key not in before:
            target = _near_duplicate(item["label"], item["kind"], existing.values()) or key
        after.setdefault(target, item)

    for key in before - set(after):
        theme = existing.get(key)
        if theme is not None:
            _take_back(db, theme, conv_id, prev_quotes.get(key, ""))
    written: Dict[str, str] = {}
    for key, item in after.items():
        theme = existing.get(key) or _get_or_create(db, row.org_id, key, item["label"], item["kind"], now)
        existing[key] = theme
        written[key] = _add(theme, conv_id, item["quote"], prev_quotes.get(key, ""), now)

    row.theme_keys = sorted(after)
    db.flush()
    return written


def take_back_thread(db: Session, row: InstagramConversationSignal, previous: Optional[Dict[str, Any]]) -> None:
    """A deleted thread or a disconnected account: remove everything it contributed."""
    conv_id = str(row.conversation_id)
    quotes = written_quotes(previous)
    unknown = _unreadable(row, previous)
    existing = _org_rows(db, row.org_id)
    for key in row.theme_keys or []:
        theme = existing.get(key)
        if theme is not None:
            _take_back(db, theme, conv_id, quotes.get(key, ""), clear_samples=unknown)
    row.theme_keys = []
    db.flush()

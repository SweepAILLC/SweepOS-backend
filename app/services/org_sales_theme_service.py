"""Persist and query org-level recurring objection / circumstance themes from call insights."""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from sqlalchemy import and_, or_, text
from sqlalchemy.orm import Session

from app.db.runtime_schema import ensure_columns, ensure_index
from app.core.config import settings
from app.models.call_library_report import CallLibraryReport
from app.models.client_call_insight import ClientCallInsight
from app.models.org_sales_content_theme import OrgSalesContentTheme
from app.services.org_sales_theme_normalize import (
    theme_key_and_label_from_clip,
    theme_key_and_label_from_phrase,
)

logger = logging.getLogger(__name__)

_TABLES_ENSURED = False


def _quote_for_theme_key(ij: Dict[str, Any], theme_key: str) -> str:
    for c in ij.get("clips") or []:
        if not isinstance(c, dict):
            continue
        parsed = theme_key_and_label_from_clip(c)
        if parsed and parsed[0] == theme_key:
            return str(c.get("quote") or "").strip()[:400]
    return ""


def _avoid_phrase_for_key(ij: Dict[str, Any], theme_key: str) -> str:
    pv = ij.get("prospect_voice")
    if not isinstance(pv, dict):
        return ""
    for ap in pv.get("avoid_phrasing") or []:
        parsed = theme_key_and_label_from_phrase(str(ap))
        if parsed and parsed[0] == theme_key:
            return str(ap).strip()[:400]
    return ""


def ensure_org_sales_content_themes_table(db: Session) -> None:
    global _TABLES_ENSURED
    if _TABLES_ENSURED:
        return
    try:
        db.execute(
            text(
                """
            CREATE TABLE IF NOT EXISTS org_sales_content_themes (
                id UUID PRIMARY KEY,
                org_id UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
                theme_key VARCHAR(32) NOT NULL,
                source VARCHAR(16) NOT NULL DEFAULT 'check_in',
                kind VARCHAR(16),
                label VARCHAR(220),
                occurrence_count INTEGER NOT NULL DEFAULT 0,
                distinct_client_count INTEGER NOT NULL DEFAULT 0,
                closed_won_count INTEGER NOT NULL DEFAULT 0,
                contributing_client_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
                sample_quotes JSONB NOT NULL DEFAULT '[]'::jsonb,
                first_seen_at TIMESTAMPTZ NOT NULL,
                last_seen_at TIMESTAMPTZ NOT NULL,
                CONSTRAINT uq_org_sales_content_theme_org_key_source UNIQUE (org_id, theme_key, source)
            )
            """
            )
        )
        # Pre-existing deployments created the table before source/closed_won_count existed —
        # add them idempotently and swap the old (org_id, theme_key) constraint for the new
        # source-aware one so sales_call and check_in rows for the same theme_key don't collide.
        # Catalog-checked so an existing table takes no ACCESS EXCLUSIVE lock.
        if not ensure_columns(
            db,
            "org_sales_content_themes",
            [
                ("source", "VARCHAR(16) NOT NULL DEFAULT 'check_in'"),
                ("closed_won_count", "INTEGER NOT NULL DEFAULT 0"),
                ("kind", "VARCHAR(16)"),
            ],
        ):
            raise RuntimeError("org_sales_content_themes columns missing (schema guard failed)")
        db.execute(
            text(
                """
            DO $$
            BEGIN
                IF EXISTS (
                    SELECT 1 FROM pg_constraint WHERE conname = 'uq_org_sales_content_theme_org_key'
                ) THEN
                    ALTER TABLE org_sales_content_themes
                    DROP CONSTRAINT uq_org_sales_content_theme_org_key;
                END IF;
            END $$;
            """
            )
        )
        # Postgres has no "ADD CONSTRAINT IF NOT EXISTS" — CREATE TABLE already added this
        # constraint on a fresh install, so guard the ALTER path with a catalog check.
        db.execute(
            text(
                """
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_constraint WHERE conname = 'uq_org_sales_content_theme_org_key_source'
                ) THEN
                    ALTER TABLE org_sales_content_themes
                    ADD CONSTRAINT uq_org_sales_content_theme_org_key_source
                    UNIQUE (org_id, theme_key, source);
                END IF;
            END $$;
            """
            )
        )
        # Catalog-checked: CREATE INDEX IF NOT EXISTS takes a SHARE lock before checking.
        for name, ddl in (
            (
                "ix_org_sales_content_themes_org_id",
                "CREATE INDEX IF NOT EXISTS ix_org_sales_content_themes_org_id ON org_sales_content_themes (org_id)",
            ),
            (
                "ix_org_sales_content_themes_org_last_seen",
                "CREATE INDEX IF NOT EXISTS ix_org_sales_content_themes_org_last_seen ON org_sales_content_themes (org_id, last_seen_at)",
            ),
        ):
            if not ensure_index(db, name, ddl):
                raise RuntimeError(f"index {name} missing (schema guard failed)")
        db.commit()
    except Exception as e:
        db.rollback()
        logger.warning("ensure_org_sales_content_themes_table: %s", e)
        raise
    _TABLES_ENSURED = True


def record_from_completed_insight(db: Session, row: ClientCallInsight) -> None:
    """Upsert theme rows from a completed ClientCallInsight (idempotent per insight contribution)."""
    if row.status != "complete" or not row.insight_json or not isinstance(row.insight_json, dict):
        return
    ensure_org_sales_content_themes_table(db)

    org_id = row.org_id
    client_id_str = str(row.client_id)
    ij = row.insight_json

    contributions: List[tuple[str, str, str]] = []

    for c in ij.get("clips") or []:
        if not isinstance(c, dict):
            continue
        kind = str(c.get("kind") or "").lower()
        if kind not in ("objection", "question", "other"):
            continue
        parsed = theme_key_and_label_from_clip(c)
        if parsed:
            contributions.append((parsed[0], parsed[1], kind))

    pv = ij.get("prospect_voice")
    if isinstance(pv, dict):
        for ap in pv.get("avoid_phrasing") or []:
            parsed = theme_key_and_label_from_phrase(str(ap))
            if parsed:
                # avoid_phrasing has no clip kind of its own — it's always objection-flavored
                # pushback by construction (words the prospect reacted coolly to).
                contributions.append((parsed[0], parsed[1], "objection"))

    if not contributions:
        return

    now = datetime.now(timezone.utc)
    max_clients = int(getattr(settings, "ORG_SALES_THEME_MAX_CONTRIBUTING_CLIENTS", 500) or 500)
    max_samples = int(getattr(settings, "ORG_SALES_THEME_MAX_SAMPLE_QUOTES", 8) or 8)

    seen_keys: Set[str] = set()
    for theme_key, label, kind in contributions:
        if theme_key in seen_keys:
            continue
        seen_keys.add(theme_key)

        existing = (
            db.query(OrgSalesContentTheme)
            .filter(
                OrgSalesContentTheme.org_id == org_id,
                OrgSalesContentTheme.theme_key == theme_key,
                OrgSalesContentTheme.source == "check_in",
            )
            .first()
        )
        if not existing:
            existing = OrgSalesContentTheme(
                id=uuid.uuid4(),
                org_id=org_id,
                theme_key=theme_key,
                source="check_in",
                kind=kind,
                label=label[:220] if label else None,
                occurrence_count=0,
                distinct_client_count=0,
                contributing_client_ids=[],
                sample_quotes=[],
                first_seen_at=now,
                last_seen_at=now,
            )
            db.add(existing)
            db.flush()

        existing.occurrence_count = int(existing.occurrence_count or 0) + 1
        existing.last_seen_at = now
        if label and (not existing.label or len(label) > len(existing.label or "")):
            existing.label = label[:220]

        ids: List[str] = list(existing.contributing_client_ids or [])
        if not isinstance(ids, list):
            ids = []
        ids = [str(x) for x in ids if x]
        if client_id_str not in ids and len(ids) < max_clients:
            ids.append(client_id_str)
        existing.contributing_client_ids = ids
        existing.distinct_client_count = len(set(ids))

        samples: List[str] = list(existing.sample_quotes or [])
        if not isinstance(samples, list):
            samples = []
        samples = [str(s) for s in samples if s]
        qsnippet = _quote_for_theme_key(ij, theme_key) or _avoid_phrase_for_key(ij, theme_key) or (label or "")[:400]
        if qsnippet and qsnippet not in samples and len(samples) < max_samples:
            samples.append(qsnippet)
        existing.sample_quotes = samples

    try:
        db.commit()
    except Exception as e:
        db.rollback()
        logger.warning("org_sales_content_themes commit failed: %s", e)


def record_from_completed_call_library_report(
    db: Session, row: CallLibraryReport, client_id: Optional[uuid.UUID]
) -> None:
    """Upsert win-weighted theme rows from a completed sales CallLibraryReport.

    Parallel to record_from_completed_insight but sourced from real prospect-facing sales
    calls (report_json.objection_handling_audit.objections[]) rather than post-sale check-ins —
    tagged source="sales_call" so the two pools stay distinguishable (see
    OrgSalesContentTheme.source). No client attribution is possible without a matched client,
    so rows with no client_id are skipped entirely (can't contribute to distinct_client_count).
    """
    if row.status != "complete" or not client_id or not isinstance(row.report_json, dict):
        return
    ensure_org_sales_content_themes_table(db)

    oha = row.report_json.get("objection_handling_audit")
    objections = oha.get("objections") if isinstance(oha, dict) else None
    if not isinstance(objections, list):
        objections = []
    questions = row.report_json.get("prospect_questions")
    if not isinstance(questions, list):
        questions = []
    if not objections and not questions:
        return

    org_id = row.org_id
    client_id_str = str(client_id)
    deal_closed = bool(getattr(row, "deal_closed", False))
    now = datetime.now(timezone.utc)
    max_clients = int(getattr(settings, "ORG_SALES_THEME_MAX_CONTRIBUTING_CLIENTS", 500) or 500)
    max_samples = int(getattr(settings, "ORG_SALES_THEME_MAX_SAMPLE_QUOTES", 8) or 8)

    # (theme_key, label, kind, quote, prefer_quote)
    contributions: List[Tuple[str, str, str, str, bool]] = []

    if objections:
        # JEV_OBJECTIONS_MODE=on: objections Jev places in a category share one "cat:<category>"
        # theme; the rest keep the word-hash key (objection_jev.py).
        from app.services.objection_jev import themes_for_report

        jev_themes = themes_for_report(db, row, client_id)
        dict_items = [item for item in objections if isinstance(item, dict)]
        for idx, item in enumerate(dict_items):
            parsed = (jev_themes[idx] if idx < len(jev_themes) else None) or theme_key_and_label_from_clip(
                {
                    "quote": item.get("quote") or item.get("surface_quote"),
                    "label": item.get("objection_label"),
                    "rationale": item.get("summary"),
                }
            )
            if not parsed:
                continue
            quote = str(item.get("quote") or item.get("surface_quote") or parsed[1] or "")
            # Prefer the quote from an occurrence the LLM marked handled_well: that's the
            # proven-to-convert framing, not just evidence the objection exists.
            contributions.append((parsed[0], parsed[1], "objection", quote, bool(item.get("handled_well"))))

    # Questions the prospect asked (prompt v2.1+). Keyed on the short neutral question, under
    # a "q:" prefix so a question never merges with an objection that hashes the same.
    for item in questions:
        if not isinstance(item, dict):
            continue
        parsed = theme_key_and_label_from_phrase(str(item.get("question") or ""))
        if not parsed or len(parsed[1]) < 8:
            continue
        quote = str(item.get("quote") or parsed[1])
        contributions.append(("q:" + parsed[0], parsed[1], "question", quote, False))

    seen_keys: Set[str] = set()
    for theme_key, label, kind, quote, prefer_quote in contributions:
        if theme_key in seen_keys:
            continue
        seen_keys.add(theme_key)

        existing = (
            db.query(OrgSalesContentTheme)
            .filter(
                OrgSalesContentTheme.org_id == org_id,
                OrgSalesContentTheme.theme_key == theme_key,
                OrgSalesContentTheme.source == "sales_call",
            )
            .first()
        )
        if not existing:
            existing = OrgSalesContentTheme(
                id=uuid.uuid4(),
                org_id=org_id,
                theme_key=theme_key,
                source="sales_call",
                kind=kind,
                label=label[:220] if label else None,
                occurrence_count=0,
                distinct_client_count=0,
                closed_won_count=0,
                contributing_client_ids=[],
                sample_quotes=[],
                first_seen_at=now,
                last_seen_at=now,
            )
            db.add(existing)
            db.flush()

        existing.occurrence_count = int(existing.occurrence_count or 0) + 1
        existing.last_seen_at = now
        if deal_closed:
            existing.closed_won_count = int(existing.closed_won_count or 0) + 1
        if kind == "objection" and label and (not existing.label or len(label) > len(existing.label or "")):
            existing.label = label[:220]

        ids: List[str] = list(existing.contributing_client_ids or [])
        if not isinstance(ids, list):
            ids = []
        ids = [str(x) for x in ids if x]
        if client_id_str not in ids and len(ids) < max_clients:
            ids.append(client_id_str)
        existing.contributing_client_ids = ids
        existing.distinct_client_count = len(set(ids))

        samples: List[str] = list(existing.sample_quotes or [])
        if not isinstance(samples, list):
            samples = []
        samples = [str(s) for s in samples if s]
        qsnippet = quote[:400]
        if qsnippet and prefer_quote:
            samples = [qsnippet] + [s for s in samples if s != qsnippet]
        elif qsnippet and qsnippet not in samples and len(samples) < max_samples:
            samples.append(qsnippet)
        existing.sample_quotes = samples[:max_samples]

    try:
        db.commit()
    except Exception as e:
        db.rollback()
        logger.warning("org_sales_content_themes (call_library) commit failed: %s", e)


def _is_validated_row(row: OrgSalesContentTheme, cutoff: datetime) -> bool:
    if row.last_seen_at < cutoff:
        return False
    min_c = int(getattr(settings, "ORG_SALES_THEME_MIN_DISTINCT_CLIENTS", 3) or 3)
    min_o = int(getattr(settings, "ORG_SALES_THEME_MIN_OCCURRENCES", 3) or 3)
    if row.distinct_client_count < min_c or row.occurrence_count < min_o:
        return False
    if getattr(row, "source", "check_in") == "sales_call" and getattr(row, "kind", None) != "question":
        # An objection pattern that never appears on a won deal isn't "proven," just common.
        # A question is worth answering in content whether or not the deal closed.
        return int(getattr(row, "closed_won_count", 0) or 0) >= 1
    return True


# Public names for theme pools: "calls" is the check-in pool every existing reader uses.
THEME_SOURCES = {"calls": ("check_in",), "dm": ("dm",), "all": ("check_in", "dm")}


def list_validated_theme_keys(
    db: Session, org_id: uuid.UUID, *, kind: Optional[str] = None, sources: Sequence[str] = ("check_in",)
) -> List[str]:
    """Theme keys that meet org thresholds within lookback window (check_in pool only).

    `kind` optionally narrows to "objection" | "question" | "other"; default (None) returns
    all kinds, matching the pre-issue-6 behavior for existing callers.
    """
    ensure_org_sales_content_themes_table(db)
    days = int(getattr(settings, "ORG_SALES_THEME_LOOKBACK_DAYS", 120) or 120)
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    filters = [
        OrgSalesContentTheme.org_id == org_id,
        OrgSalesContentTheme.source.in_(list(sources) or ["check_in"]),
        OrgSalesContentTheme.last_seen_at >= cutoff,
    ]
    if kind:
        filters.append(OrgSalesContentTheme.kind == kind)
    rows = db.query(OrgSalesContentTheme).filter(*filters).all()
    return [r.theme_key for r in rows if _is_validated_row(r, cutoff)]


def list_validated_themes_payload(
    db: Session,
    org_id: uuid.UUID,
    *,
    kind: Optional[str] = None,
    detail: bool = False,
    sources: Sequence[str] = ("check_in",),
) -> List[Dict[str, Any]]:
    """Themes with labels and samples for prompts / UI (check_in pool only).

    `kind` optionally narrows to "objection" | "question" | "other"; default (None) returns
    all kinds, matching the pre-issue-6 behavior for existing callers.

    `detail=True` adds kind, closed_won_count and first/last seen dates for the Sales Dashboard.
    LLM prompt callers leave it off so their prompts do not grow.

    While Instagram is disconnected, DM themes carry no quotes: only labels and counts stay in
    use until the org reconnects.
    """
    ensure_org_sales_content_themes_table(db)
    days = int(getattr(settings, "ORG_SALES_THEME_LOOKBACK_DAYS", 120) or 120)
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    dm_cutoff = cutoff
    dm_quotes = False
    if "dm" in sources:
        from app.services.dm_sales_signal_service import learning_clock, still_connected

        dm_quotes = still_connected(db, org_id)
        dm_cutoff = learning_clock(db, org_id) - timedelta(days=days)  # a disconnect freezes DM themes
    filters = [
        OrgSalesContentTheme.org_id == org_id,
        OrgSalesContentTheme.source.in_(list(sources) or ["check_in"]),
        or_(
            OrgSalesContentTheme.last_seen_at >= cutoff,
            and_(OrgSalesContentTheme.source == "dm", OrgSalesContentTheme.last_seen_at >= dm_cutoff),
        ),
    ]
    if kind:
        filters.append(OrgSalesContentTheme.kind == kind)
    rows = (
        db.query(OrgSalesContentTheme)
        .filter(*filters)
        .order_by(OrgSalesContentTheme.distinct_client_count.desc(), OrgSalesContentTheme.occurrence_count.desc())
        .limit(80)
        .all()
    )
    out: List[Dict[str, Any]] = []
    for r in rows:
        if not _is_validated_row(r, dm_cutoff if r.source == "dm" else cutoff):
            continue
        item: Dict[str, Any] = {
            "theme_key": r.theme_key,
            "label": r.label or "",
            "distinct_client_count": r.distinct_client_count,
            "occurrence_count": r.occurrence_count,
            "sample_quotes": (r.sample_quotes or [])[:5] if r.source != "dm" or dm_quotes else [],
        }
        if tuple(sources) != ("check_in",):
            # Only when DM themes may be mixed in; default shape unchanged. With both pools the
            # same theme_key can appear once per source: key on (theme_key, source).
            item["source"] = r.source
        if detail:
            item["kind"] = r.kind
            item["closed_won_count"] = int(r.closed_won_count or 0)
            item["first_seen_at"] = r.first_seen_at.isoformat() if r.first_seen_at else None
            item["last_seen_at"] = r.last_seen_at.isoformat() if r.last_seen_at else None
        out.append(item)
    return out[:40]


def list_validated_win_themes_payload(db: Session, org_id: uuid.UUID) -> List[Dict[str, Any]]:
    """Win-weighted objection themes from real sales calls (source="sales_call") that hit a
    closed deal at least once — the "proven to convert, not just common" tier. See issue 3/4
    in docs/prd/content-generation-signal-upgrades/ISSUES.md."""
    ensure_org_sales_content_themes_table(db)
    days = int(getattr(settings, "ORG_SALES_THEME_LOOKBACK_DAYS", 120) or 120)
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    rows = (
        db.query(OrgSalesContentTheme)
        .filter(
            OrgSalesContentTheme.org_id == org_id,
            OrgSalesContentTheme.source == "sales_call",
            OrgSalesContentTheme.last_seen_at >= cutoff,
        )
        .order_by(OrgSalesContentTheme.closed_won_count.desc(), OrgSalesContentTheme.occurrence_count.desc())
        .limit(80)
        .all()
    )
    out: List[Dict[str, Any]] = []
    for r in rows:
        if not _is_validated_row(r, cutoff):
            continue
        out.append(
            {
                "theme_key": r.theme_key,
                "label": r.label or "",
                "distinct_client_count": r.distinct_client_count,
                "occurrence_count": r.occurrence_count,
                "closed_won_count": r.closed_won_count,
                "sample_quotes": (r.sample_quotes or [])[:5],
            }
        )
    return out[:40]


def enrich_clips_org_validation(db: Session, org_id: uuid.UUID, clips: List[Dict[str, Any]]) -> None:
    """Mutate clips in place: theme_key, org_validated_pattern."""
    validated = set(list_validated_theme_keys(db, org_id))
    for c in clips:
        if not isinstance(c, dict):
            continue
        parsed = theme_key_and_label_from_clip(c)
        if not parsed:
            c["theme_key"] = None
            c["org_validated_pattern"] = False
            continue
        key, _ = parsed
        c["theme_key"] = key
        kind = str(c.get("kind") or "").lower()
        c["org_validated_pattern"] = kind == "objection" and key in validated

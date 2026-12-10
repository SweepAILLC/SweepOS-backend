"""Global platform resource documents (SOPs + AI skills) with built-in defaults.

The system-owner (Sweep Internal) catalog is the single source of truth. Every
org SOP library reads that catalog. Writes always persist to Sweep Internal,
regardless of which org is selected in the JWT.
"""
from __future__ import annotations

import hashlib
import logging
import re
import uuid
from pathlib import Path
import json
from typing import Any, Dict, List, Optional, Union
from urllib.parse import urlparse

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.services.sop_categories import (
    ensure_sop_categories_table,
    locked_category_slugs,
    valid_category_slugs,
)

_log = logging.getLogger(__name__)

_DATA_DIR = Path(__file__).resolve().parent.parent / "data" / "resources"

# Sweep Internal — canonical store for platform SOPs / AI skills shown to every org.
GLOBAL_RESOURCE_ORG_ID = uuid.UUID("00000000-0000-0000-0000-000000000001")

BUILTIN_DOCS: List[Dict[str, Any]] = [
    # --- AI Skills (editable by owners) ---
    {
        "resource_id": "sweep",
        "category": "AI Skill",
        "title": "/sweep",
        "description": (
            "One Claude skill: type /sweep + a prompt. Routes SweepOS MCP for Marketing Intel, "
            "Instagram performance, SOP library / org docs (strategic consulting KB), Terminal, "
            "KPIs, sales diagnostics, and client email — no TokScript."
        ),
        "file_name": "sweep.md",
        "powered_by": "SweepOS remote MCP (Marketing Intel + Instagram + SOP library + Terminal/KPI)",
    },

    # --- SOPs (also editable by owners) ---
    {
        "resource_id": "understanding-the-business-model",
        "category": "SOP",
        "title": "Understanding the Business Model",
        "description": (
            "Watch this training to understand the Sweep methodology and how the online coaching and "
            "service model works in todays market."
        ),
        "file_name": "understanding-the-business-model.md",
        "sop_category": "foundations",
        "video_url": "https://youtu.be/xOpcWwIxHLA?si=Fyzn5N3zmgwpKDwy",
        "powered_by": None,
    },

    {
        "resource_id": "building-an-offer-sop",
        "category": "SOP",
        "title": "Building an Offer",
        "description": (
            "A system for creating an offer your market can't ignore — and can't replicate. Covers "
            "market positioning, the value equation, offer stacking, pricing, guarantees."
        ),
        "file_name": "building-an-offer-sop.md",
        "sop_category": "foundations",
        "powered_by": None,
    },

    {
        "resource_id": "defining-your-icp",
        "category": "SOP",
        "title": "Defining Your ICP",
        "description": "Identifying your target audience for more effective conversion based marketing",
        "file_name": "defining-your-icp.md",
        "sop_category": "foundations",
        "powered_by": None,
    },

    {
        "resource_id": "market-research",
        "category": "SOP",
        "title": "Market Research",
        "description": (
            "Use this SOP to validate your offer, and use an existing audience or potential customer "
            "base to stress test deliverables and positioning"
        ),
        "file_name": "market-research.md",
        "sop_category": "foundations",
        "powered_by": None,
    },

    {
        "resource_id": "your-content-funnel",
        "category": "SOP",
        "title": "Your Content Funnel",
        "description": (
            "This SOP is designed to help you understand how intentionally created content guides "
            "viewers down a buying journey and when engineered correctly, guarantees conversions "
            "regardless of follower count or vanity metrics"
        ),
        "file_name": "your-content-funnel.md",
        "sop_category": "marketing",
        "video_url": "https://youtu.be/JVsqiaojoP8?si=DcLfpTnKVTjTDFex",
        "powered_by": None,
    },

    {
        "resource_id": "short-form-content-strategy",
        "category": "SOP",
        "title": "Short Form Content Strategy",
        "description": (
            "The SOP for understanding and ideating intentional short form content that nurtures "
            "viewers into quality buyers"
        ),
        "file_name": "short-form-content-strategy.md",
        "sop_category": "marketing",
        "video_url": "https://youtu.be/K8FbAqW8ztc?si=fKyUCS_PnR5y8yE3",
        "powered_by": None,
    },

    {
        "resource_id": "building-your-personal-branding",
        "category": "SOP",
        "title": "Building Your Personal Brand",
        "description": (
            "Use this SOP to understand the science behind engineering a personal brand and what it "
            "means to create intentional associations through content"
        ),
        "file_name": "building-your-personal-branding.md",
        "sop_category": "marketing",
        "video_url": "https://youtu.be/flVNUBoKNws?si=Oq4nn7aSXewECQv9",
        "powered_by": None,
    },

    {
        "resource_id": "content-ideation-sop",
        "category": "SOP",
        "title": "Hook & Video Concept Ideation SOP",
        "description": (
            "The universal 3-layer funnel framework (hook → amplifier/filter → CTA) plus 13 "
            "niche-agnostic hook types and a weekly ideation workflow."
        ),
        "file_name": "content-ideation-sop.md",
        "sop_category": "marketing",
        "video_url": "https://www.figma.com/board/ZbC5T74AXROKCjuWvhS03A/SOP-Board?t=KZ9gXath09nOMPqN-6",
        "powered_by": (
            "Used as context for Marketing Intel — personalized by your Intelligence profile (offer, ICP, USP)."
        ),
    },

    {
        "resource_id": "content-execution",
        "category": "SOP",
        "title": "Content Execution",
        "description": (
            "Use this SOP to understand how to execute both your long form and short form content "
            "strategies for the most optimal results using formats that work"
        ),
        "file_name": "content-execution.md",
        "sop_category": "marketing",
        "video_url": "https://youtu.be/nKsojKARvKg?si=hFD8sd6FT5c-L9oY",
        "powered_by": None,
    },

    {
        "resource_id": "building-brand-associations",
        "category": "SOP",
        "title": "Building Brand Associations",
        "description": (
            "Use this SOP to understand what it means to build intentional associations and create a "
            "presence that actually means something in your market"
        ),
        "file_name": "building-brand-associations.md",
        "sop_category": "marketing",
        "video_url": "https://www.figma.com/board/ZbC5T74AXROKCjuWvhS03A/SOP-Board?t=KZ9gXath09nOMPqN-1",
        "powered_by": None,
    },

    {
        "resource_id": "messaging-and-storytelling",
        "category": "SOP",
        "title": "Messaging and Storytelling",
        "description": (
            "Integrating congruent messaging and storytelling that allows you to align yourself with "
            "the values of your dream follower and ICP while maintaining true to your personal brand"
        ),
        "file_name": "messaging-and-storytelling.md",
        "sop_category": "marketing",
        "video_url": "https://www.figma.com/board/ZbC5T74AXROKCjuWvhS03A/SOP-Board?t=KZ9gXath09nOMPqN-1",
        "powered_by": None,
    },

    {
        "resource_id": "results-based-marketing",
        "category": "SOP",
        "title": "Results Based Marketing",
        "description": (
            "How to turn results and testimonials as social proof and credibility of the "
            "effectiveness of your offer"
        ),
        "file_name": "results-based-marketing.md",
        "sop_category": "marketing",
        "powered_by": None,
    },

    {
        "resource_id": "setting-framework",
        "category": "SOP",
        "title": "Setting Framework",
        "description": (
            "Follow this SOP as a general guideline and framework to map out effective and high "
            "converting appointment setting conversations"
        ),
        "file_name": "setting-framework.md",
        "sop_category": "sales",
        "video_url": "https://www.figma.com/board/ZbC5T74AXROKCjuWvhS03A/SOP-Board?t=KZ9gXath09nOMPqN-6",
        "powered_by": None,
    },

    {
        "resource_id": "discovery-audit-sop",
        "category": "SOP",
        "title": "Sales Discovery SOP",
        "description": (
            "A scoring framework for evaluating the discovery portion of a sales call. Quantifies "
            "pain identification, daily-life grounding, tangible and intangible goals, and "
            "rapport/trust/authority."
        ),
        "file_name": "discovery-audit-sop.md",
        "sop_category": "sales",
        "video_url": "https://www.figma.com/board/ZbC5T74AXROKCjuWvhS03A/SOP-Board?t=KZ9gXath09nOMPqN-6",
        "powered_by": (
            "Used as context for Call Library — every synced call is scored against these 5 discovery dimensions."
        ),
    },

    {
        "resource_id": "pitching-sop",
        "category": "SOP",
        "title": "Sales Pitching SOP",
        "description": (
            "How to position deliverables as the natural solution to the prospect's pains — weaving "
            "discovery into the pitch, bridging goals, and framing the offer as inevitable."
        ),
        "file_name": "pitching-sop.md",
        "sop_category": "sales",
        "powered_by": "Used as context for Call Library — audits pitch quality on every synced call.",
    },

    {
        "resource_id": "objection-handling-sop",
        "category": "SOP",
        "title": "Objection Handling SOP",
        "description": (
            "Decision-tree framework for handling objections. All objections are fear or logistics — "
            "handle fear first. Includes paths for think-about-it, price, timing, proof, and partner."
        ),
        "file_name": "objection-handling-sop.md",
        "sop_category": "sales",
        "video_url": "https://www.figma.com/board/ZbC5T74AXROKCjuWvhS03A/SOP-Board?t=KZ9gXath09nOMPqN-6",
        "powered_by": "Used as context for Call Library — audits objection handling on every synced call.",
    },

    {
        "resource_id": "sales-basics",
        "category": "SOP",
        "title": "Sales Basics",
        "description": (
            "The 3 concepts every salesperson must understand when looking to optimize their offer "
            "for higher close rates on sales calls"
        ),
        "file_name": "sales-basics.md",
        "sop_category": "sales",
        "video_url": "https://youtu.be/eqQcG83bx2w?si=FpFTizB2nB7Pd6zm",
        "powered_by": None,
    },

    {
        "resource_id": "how-to-create-a-vsl",
        "category": "SOP",
        "title": "How To Create a VSL",
        "description": (
            "Reference this to see how to create effective pre and post booking VSLs as sales assets. "
            "My post-booking VSL is embedded"
        ),
        "file_name": "how-to-create-a-vsl.md",
        "sop_category": "marketing",
        "video_url": "https://youtu.be/RP6ocQ5-140",
        "powered_by": None,
    },

    {
        "resource_id": "fulfillment-systems",
        "category": "SOP",
        "title": "Fulfillment Systems",
        "description": (
            "Implement these critical systems in your fulfillment to guarantee higher client LTV and "
            "customer referral rate"
        ),
        "file_name": "fulfillment-systems.md",
        "sop_category": "fulfillment",
        "video_url": "https://youtu.be/bOViWezHetE?si=a_CziPSOg9c64yLr",
        "powered_by": None,
    },

    {
        "resource_id": "5-critical-sales-automations",
        "category": "SOP",
        "title": "5 Critical Sales Automations",
        "description": (
            "Watch this video to understand the 5 main sales operations that I have automated and "
            "allows you to scale a sales team with little to no head count"
        ),
        "file_name": "5-critical-sales-automations.md",
        "sop_category": "operations",
        "video_url": "https://youtu.be/3zDHPBiOX7g?si=B_A_di20GnAYMUwk",
        "powered_by": None,
    },

    {
        "resource_id": "the-pre-selling-funnel",
        "category": "SOP",
        "title": "The Pre-Selling Funnel",
        "description": (
            "Implement this mechanism to increase show-up rate and close rate by nurturing leads "
            "before the call even starts"
        ),
        "file_name": "the-pre-selling-funnel.md",
        "sop_category": "operations",
        "video_url": "https://youtu.be/AWhu43OY33k?si=6i8K8ycOynKwDshJ",
        "powered_by": None,
    },

]

_BUILTIN_IDS = {s["resource_id"] for s in BUILTIN_DOCS}


def ensure_resource_documents_table(db: Session) -> None:
    db.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS resource_documents (
                id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                org_id      UUID NOT NULL,
                resource_id TEXT NOT NULL,
                category    TEXT NOT NULL DEFAULT 'SOP',
                sop_category TEXT,
                title       TEXT NOT NULL,
                description TEXT NOT NULL DEFAULT '',
                content     TEXT NOT NULL DEFAULT '',
                powered_by  TEXT,
                video_url   TEXT,
                sort_order  INTEGER,
                is_custom   BOOLEAN NOT NULL DEFAULT false,
                updated_by  UUID,
                updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                UNIQUE (org_id, resource_id)
            )
            """
        )
    )
    # Older installs may have created the table before category existed.
    db.execute(text("ALTER TABLE resource_documents ADD COLUMN IF NOT EXISTS category TEXT NOT NULL DEFAULT 'SOP'"))
    db.execute(text("ALTER TABLE resource_documents ADD COLUMN IF NOT EXISTS sop_category TEXT"))
    db.execute(text("ALTER TABLE resource_documents ADD COLUMN IF NOT EXISTS video_url TEXT"))
    db.execute(text("ALTER TABLE resource_documents ADD COLUMN IF NOT EXISTS sort_order INTEGER"))
    # Deleted docs keep a tombstone row: a built-in needs one to stay hidden (its default
    # would show again), and a custom one must not be re-promoted from an older org copy.
    db.execute(
        text("ALTER TABLE resource_documents ADD COLUMN IF NOT EXISTS is_deleted BOOLEAN NOT NULL DEFAULT false")
    )
    db.commit()
    ensure_sop_categories_table(db)
    _promote_docs_to_global_catalog(db)


def _catalog_org_id(_org_id: Optional[uuid.UUID] = None) -> uuid.UUID:
    """Platform SOPs always live on Sweep Internal, not the caller's selected org."""
    return GLOBAL_RESOURCE_ORG_ID


def _promote_docs_to_global_catalog(db: Session) -> None:
    """Copy owner-created / edited docs onto Sweep Internal when that slug is missing there."""
    try:
        db.execute(
            text(
                """
                INSERT INTO resource_documents (
                    org_id, resource_id, category, sop_category, title, description, content,
                    powered_by, video_url, sort_order, is_custom, updated_by, updated_at
                )
                SELECT
                    CAST(:global_org_id AS uuid),
                    src.resource_id,
                    src.category,
                    src.sop_category,
                    src.title,
                    src.description,
                    src.content,
                    src.powered_by,
                    src.video_url,
                    src.sort_order,
                    src.is_custom,
                    src.updated_by,
                    src.updated_at
                FROM (
                    SELECT DISTINCT ON (resource_id)
                        resource_id, category, sop_category, title, description, content,
                        powered_by, video_url, sort_order, is_custom, updated_by, updated_at
                    FROM resource_documents
                    WHERE org_id <> CAST(:global_org_id AS uuid)
                      AND NOT is_deleted
                    ORDER BY resource_id, updated_at DESC NULLS LAST
                ) src
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM resource_documents g
                    WHERE g.org_id = CAST(:global_org_id AS uuid)
                      AND g.resource_id = src.resource_id
                )
                ON CONFLICT (org_id, resource_id) DO NOTHING
                """
            ),
            {"global_org_id": str(GLOBAL_RESOURCE_ORG_ID)},
        )
        db.commit()
    except Exception as e:
        _log.warning("resource_documents global catalog promote failed: %s", e)
        db.rollback()


def _slugify(title: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")
    return slug[:80] or "sop"


def _load_default_content(file_name: str) -> str:
    path = _DATA_DIR / file_name
    try:
        if path.is_file():
            return path.read_text(encoding="utf-8")
    except OSError as e:
        _log.warning("Failed to read default resource doc %s: %s", file_name, e)
    return ""


def _default_for(resource_id: str) -> Optional[Dict[str, Any]]:
    for doc in BUILTIN_DOCS:
        if doc["resource_id"] == resource_id:
            return doc
    return None


def normalize_video_url(raw: Optional[str]) -> Optional[str]:
    """Accept only absolute HTTP(S) URLs for resource embeds (video / Figma / Fathom / …)."""
    value = (raw or "").strip()
    if not value:
        return None
    parsed = urlparse(value)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError("invalid_video_url")
    return value[:2048]


def parse_video_urls(stored: Optional[str]) -> List[str]:
    """Expand a stored video_url field into a list (single URL or JSON array)."""
    if not stored:
        return []
    value = stored.strip()
    if not value:
        return []
    if value.startswith("["):
        try:
            parsed = json.loads(value)
            if isinstance(parsed, list):
                out: List[str] = []
                for item in parsed:
                    if isinstance(item, str) and item.strip():
                        out.append(item.strip()[:2048])
                return out
        except json.JSONDecodeError:
            pass
    if "\n" in value:
        return [line.strip()[:2048] for line in value.splitlines() if line.strip()]
    return [value[:2048]]


def normalize_video_urls_storage(
    raw: Optional[Union[str, List[Any]]],
) -> Optional[str]:
    """
    Persist one or many embed URLs in video_url TEXT.
    - Single URL → plain string (back-compat)
    - Multiple → JSON array string
    """
    urls: List[str] = []
    if raw is None:
        return None
    if isinstance(raw, list):
        for item in raw:
            if item is None:
                continue
            u = normalize_video_url(str(item))
            if u and u not in urls:
                urls.append(u)
    else:
        text = str(raw).strip()
        if not text:
            return None
        if text.startswith("["):
            try:
                parsed = json.loads(text)
                if isinstance(parsed, list):
                    return normalize_video_urls_storage(parsed)
            except json.JSONDecodeError:
                pass
        if "\n" in text:
            return normalize_video_urls_storage(
                [line.strip() for line in text.splitlines() if line.strip()]
            )
        return normalize_video_url(text)
    if not urls:
        return None
    if len(urls) == 1:
        return urls[0]
    return json.dumps(urls)


def normalize_sop_category(
    db: Session, raw: Optional[str], category: str, *, strict: bool = True
) -> Optional[str]:
    """Validate a SOP category slug against the owner-managed category list.

    With ``strict=False`` an unknown slug (e.g. a built-in whose category the owner deleted)
    becomes ``None`` instead of raising.
    """
    if (category or "").strip().lower() != "sop":
        return None
    value = (raw or "").strip().lower()
    if not value:
        return None
    if value not in valid_category_slugs(db):
        if strict:
            raise ValueError("invalid_sop_category")
        return None
    return value


def _live_category(slug: Optional[str], valid: set) -> Optional[str]:
    return slug if slug and slug in valid else None


def _row_to_dict(row) -> Dict[str, Any]:
    urls = parse_video_urls(row[7])
    return {
        "resource_id": row[0],
        "category": row[1],
        "sop_category": row[2],
        "title": row[3],
        "description": row[4] or "",
        "content": row[5] or "",
        "powered_by": row[6],
        "video_url": urls[0] if urls else None,
        "video_urls": urls,
        "is_custom": bool(row[8]),
        "updated_at": row[9].isoformat() if row[9] else None,
        "sort_order": row[10] if len(row) > 10 else None,
        "is_deleted": bool(row[11]) if len(row) > 11 else False,
    }


def list_docs(db: Session, org_id: uuid.UUID) -> List[Dict[str, Any]]:
    """Return the global platform catalog: built-ins (with Sweep Internal overrides) + custom docs."""
    org_str = str(_catalog_org_id(org_id))
    valid_cats = valid_category_slugs(db)
    rows: Dict[str, Any] = {}
    try:
        result = db.execute(
            text(
                """
                SELECT resource_id, category, sop_category, title, description, content, powered_by, video_url, is_custom, updated_at, sort_order, is_deleted
                FROM resource_documents
                WHERE org_id = :org_id
                ORDER BY updated_at DESC
                """
            ),
            {"org_id": org_str},
        ).fetchall()
        for r in result:
            rows[r[0]] = _row_to_dict(r)
    except Exception as e:
        _log.warning("resource_documents list failed: %s", e)

    out: List[Dict[str, Any]] = []
    builtin_index: Dict[str, int] = {}
    for idx, builtin in enumerate(BUILTIN_DOCS):
        rid = builtin["resource_id"]
        builtin_index[rid] = idx
        if rid in rows:
            doc = rows.pop(rid)
            if doc.get("is_deleted"):
                continue
            if not doc.get("sop_category"):
                doc["sop_category"] = builtin.get("sop_category")
            if not doc.get("video_url"):
                doc["video_url"] = builtin.get("video_url")
            if not doc.get("video_urls"):
                vu = doc.get("video_url") or builtin.get("video_url")
                doc["video_urls"] = [vu] if vu else []
            doc["sop_category"] = _live_category(doc.get("sop_category"), valid_cats)
            doc["is_builtin"] = True
            out.append(doc)
        else:
            vu = builtin.get("video_url")
            out.append(
                {
                    "resource_id": rid,
                    "category": builtin.get("category") or "SOP",
                    "sop_category": _live_category(builtin.get("sop_category"), valid_cats),
                    "title": builtin["title"],
                    "description": builtin["description"],
                    "content": "",
                    "powered_by": builtin.get("powered_by"),
                    "video_url": vu,
                    "video_urls": [vu] if vu else [],
                    "is_custom": False,
                    "is_builtin": True,
                    "updated_at": None,
                    "sort_order": None,
                }
            )

    for rid, doc in rows.items():
        if doc.get("is_custom") and not doc.get("is_deleted"):
            doc["sop_category"] = _live_category(doc.get("sop_category"), valid_cats)
            doc["is_builtin"] = False
            out.append(doc)

    def _sort_key(doc: Dict[str, Any]) -> tuple:
        so = doc.get("sort_order")
        rid = doc.get("resource_id") or ""
        if so is not None:
            try:
                return (0, int(so), rid)
            except (TypeError, ValueError):
                pass
        # Unordered: keep built-in catalog order, then customs by title.
        if rid in builtin_index:
            return (1, builtin_index[rid], rid)
        return (2, 0, (doc.get("title") or "").lower())

    out.sort(key=_sort_key)
    return out


def list_docs_for_org(db: Session, org_id: uuid.UUID) -> List[Dict[str, Any]]:
    """list_docs minus SOPs in categories the system owner locked for this org."""
    locked = locked_category_slugs(db, org_id)
    docs = list_docs(db, org_id)
    return [d for d in docs if d.get("sop_category") not in locked] if locked else docs


def get_doc_for_org(db: Session, org_id: uuid.UUID, resource_id: str) -> Optional[Dict[str, Any]]:
    """get_doc, but None (as if missing) when the doc's category is locked for this org."""
    doc = get_doc(db, org_id, resource_id)
    if doc and doc.get("sop_category") and doc["sop_category"] in locked_category_slugs(db, org_id):
        return None
    return doc


def get_doc(
    db: Session, org_id: uuid.UUID, resource_id: str, *, include_deleted: bool = False
) -> Optional[Dict[str, Any]]:
    """One platform doc, or None. A deleted doc is None unless include_deleted (then a
    deleted built-in comes back with its default content, for internal LLM context)."""
    org_str = str(_catalog_org_id(org_id))
    try:
        row = db.execute(
            text(
                """
                SELECT resource_id, category, sop_category, title, description, content, powered_by, video_url, is_custom, updated_at, sort_order, is_deleted
                FROM resource_documents
                WHERE org_id = :org_id AND resource_id = :resource_id
                """
            ),
            {"org_id": org_str, "resource_id": resource_id},
        ).fetchone()
    except Exception as e:
        _log.warning("resource_documents get failed: %s", e)
        row = None

    valid_cats = valid_category_slugs(db)
    if row:
        doc = _row_to_dict(row)
        if doc.get("is_deleted") and not include_deleted:
            return None
        builtin = _default_for(resource_id)
        if builtin and not doc.get("sop_category"):
            doc["sop_category"] = builtin.get("sop_category")
        doc["sop_category"] = _live_category(doc.get("sop_category"), valid_cats)
        if builtin and not doc.get("video_url"):
            doc["video_url"] = builtin.get("video_url")
        if builtin and not doc.get("video_urls"):
            vu = doc.get("video_url") or builtin.get("video_url")
            doc["video_urls"] = [vu] if vu else []
        if builtin and not (doc.get("content") or "").strip():
            doc["content"] = _load_default_content(builtin["file_name"])
        doc["is_builtin"] = builtin is not None
        return doc

    builtin = _default_for(resource_id)
    if not builtin:
        return None

    vu = builtin.get("video_url")
    return {
        "resource_id": resource_id,
        "category": builtin.get("category") or "SOP",
        "sop_category": _live_category(builtin.get("sop_category"), valid_cats),
        "title": builtin["title"],
        "description": builtin["description"],
        "content": _load_default_content(builtin["file_name"]),
        "powered_by": builtin.get("powered_by"),
        "video_url": vu,
        "video_urls": [vu] if vu else [],
        "is_custom": False,
        "is_builtin": True,
        "updated_at": None,
        "sort_order": None,
    }


def get_document_content(db: Session, org_id: uuid.UUID, resource_id: str, *, fallback: str = "") -> str:
    """Return doc markdown for LLM context — DB override, then default file, then fallback.

    A built-in the owner deleted from the library still feeds the features built on it
    (Marketing Intel, Content Studio, Call Library) with its default text.
    """
    doc = get_doc(db, org_id, resource_id, include_deleted=True)
    if doc and (doc.get("content") or "").strip():
        return str(doc["content"]).strip()
    return fallback.strip()


def ensure_doc_content(doc: Dict[str, Any]) -> Dict[str, Any]:
    """Fill builtin markdown from disk when the list payload has empty content."""
    if (doc.get("content") or "").strip():
        return doc
    builtin = _default_for(str(doc.get("resource_id") or ""))
    if not builtin:
        return doc
    out = dict(doc)
    out["content"] = _load_default_content(builtin["file_name"])
    return out


def search_resource_docs(
    db: Session,
    org_id: uuid.UUID,
    *,
    query: str,
    category: Optional[str] = None,
    sop_category: Optional[str] = None,
    limit: int = 8,
    include_content: bool = True,
) -> Dict[str, Any]:
    """
    Rank SOP / resource docs for consulting questions.
    Searches title, description, resource_id, sop_category, and body text.
    """
    q = (query or "").strip().lower()
    if not q:
        return {
            "query": query,
            "count": 0,
            "matches": [],
            "hint": "Provide a query (e.g. 'offer building', 'ICP', 'objection handling').",
        }
    tokens = [t for t in re.split(r"\s+", q) if t]
    docs = list_docs_for_org(db, org_id)
    cat = (category or "").strip().lower()
    sop_cat = (sop_category or "").strip().lower()
    if cat:
        docs = [d for d in docs if str(d.get("category") or "").strip().lower() == cat]
    if sop_cat:
        docs = [d for d in docs if str(d.get("sop_category") or "").strip().lower() == sop_cat]

    scored: List[tuple] = []
    for raw in docs:
        # Skip the /sweep skill itself when browsing the knowledge base
        if str(raw.get("resource_id") or "") == "sweep":
            continue
        doc = ensure_doc_content(raw)
        title = str(doc.get("title") or "")
        desc = str(doc.get("description") or "")
        rid = str(doc.get("resource_id") or "")
        sc = str(doc.get("sop_category") or "")
        body = str(doc.get("content") or "")
        hay_meta = f"{title} {desc} {rid} {sc}".lower()
        hay_body = body.lower()
        score = 0
        for tok in tokens:
            if tok in title.lower():
                score += 12
            if tok in rid.lower().replace("-", " ") or tok in rid.lower():
                score += 8
            if tok in desc.lower():
                score += 5
            if tok in sc.lower():
                score += 4
            if tok in hay_body:
                score += 2
            if tok in hay_meta:
                score += 1
        # Phrase bonus
        if q in hay_meta:
            score += 10
        if q in hay_body:
            score += 4
        if score <= 0:
            continue
        excerpt = ""
        if body:
            idx = hay_body.find(tokens[0]) if tokens else -1
            if idx < 0:
                excerpt = body[:320].strip()
            else:
                start = max(0, idx - 80)
                excerpt = body[start : start + 360].strip()
                if start > 0:
                    excerpt = "…" + excerpt
                if start + 360 < len(body):
                    excerpt = excerpt + "…"
        item: Dict[str, Any] = {
            "resource_id": rid,
            "category": doc.get("category"),
            "sop_category": doc.get("sop_category"),
            "title": title,
            "description": desc,
            "score": score,
            "excerpt": excerpt,
            "is_custom": doc.get("is_custom"),
            "is_builtin": doc.get("is_builtin"),
        }
        if include_content:
            # Cap per-doc body for MCP payload limits
            content = body
            if len(content) > 18_000:
                content = content[:18_000] + "\n\n…[truncated for MCP]"
            item["content"] = content
        scored.append((score, item))

    scored.sort(key=lambda x: (-x[0], str(x[1].get("title") or "").lower()))
    lim = max(1, min(int(limit or 8), 25))
    matches = [item for _, item in scored[:lim]]
    return {
        "org_id": str(org_id),
        "query": query,
        "count": len(matches),
        "matches": matches,
        "usage": (
            "Consulting knowledge base hits from the global SOP library (system-owner catalog). "
            "Prefer higher score matches. For full doc after a thin excerpt, call get_resource_doc. "
            "Pair with live Marketing Intel / Instagram / Terminal data for pattern reports; "
            "use these SOPs for strategic frameworks (offer, ICP, funnel, sales, fulfillment)."
        ),
    }


def sop_content_fingerprint(db: Session, org_id: uuid.UUID, resource_ids: List[str]) -> str:
    parts = [get_document_content(db, org_id, rid) for rid in resource_ids]
    raw = "\n---\n".join(parts)
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def upsert_doc(
    db: Session,
    org_id: uuid.UUID,
    resource_id: str,
    *,
    category: str,
    sop_category: Optional[str],
    title: str,
    description: str,
    content: str,
    powered_by: Optional[str],
    video_url: Optional[Union[str, List[Any]]],
    user_id: uuid.UUID,
    is_custom: bool = False,
) -> Dict[str, Any]:
    org_str = str(_catalog_org_id(org_id))
    db.execute(
        text(
            """
            INSERT INTO resource_documents
                (org_id, resource_id, category, sop_category, title, description, content, powered_by, video_url, is_custom, updated_by, updated_at)
            VALUES
                (:org_id, :resource_id, :category, :sop_category, :title, :description, :content, :powered_by, :video_url, :is_custom, :user_id, now())
            ON CONFLICT (org_id, resource_id)
            DO UPDATE SET
                category = EXCLUDED.category,
                sop_category = EXCLUDED.sop_category,
                title = EXCLUDED.title,
                description = EXCLUDED.description,
                content = EXCLUDED.content,
                powered_by = EXCLUDED.powered_by,
                video_url = EXCLUDED.video_url,
                updated_by = EXCLUDED.updated_by,
                updated_at = now(),
                is_deleted = false
            """
        ),
        {
            "org_id": org_str,
            "resource_id": resource_id,
            "category": (category or "SOP")[:32],
            "sop_category": normalize_sop_category(db, sop_category, category),
            "title": title[:240],
            "description": description[:800],
            "content": content,
            "powered_by": (powered_by or None),
            "video_url": normalize_video_urls_storage(video_url),
            "is_custom": is_custom,
            "user_id": str(user_id),
        },
    )
    db.commit()
    doc = get_doc(db, org_id, resource_id)
    return doc or {}


def _next_sort_order(db: Session, org_id: uuid.UUID) -> int:
    org_str = str(_catalog_org_id(org_id))
    try:
        row = db.execute(
            text(
                """
                SELECT COALESCE(MAX(sort_order), -1) + 1
                FROM resource_documents
                WHERE org_id = :org_id
                """
            ),
            {"org_id": org_str},
        ).fetchone()
        return int(row[0]) if row and row[0] is not None else 0
    except Exception:
        return 0


def reorder_docs(
    db: Session,
    org_id: uuid.UUID,
    resource_ids: List[str],
    *,
    user_id: uuid.UUID,
) -> List[Dict[str, Any]]:
    """Persist display order for the given resource IDs (system-owner managed, global catalog)."""
    org_id = _catalog_org_id(org_id)
    org_str = str(org_id)
    cleaned: List[str] = []
    seen = set()
    for raw in resource_ids:
        rid = str(raw or "").strip()
        if not rid or rid in seen:
            continue
        seen.add(rid)
        cleaned.append(rid)

    if not cleaned:
        raise ValueError("empty_reorder")

    for rid in cleaned:
        existing = get_doc(db, org_id, rid)
        if not existing:
            raise ValueError(f"unknown_resource:{rid}")

    for index, rid in enumerate(cleaned):
        builtin = _default_for(rid)
        existing_row = db.execute(
            text(
                """
                SELECT resource_id FROM resource_documents
                WHERE org_id = :org_id AND resource_id = :resource_id
                """
            ),
            {"org_id": org_str, "resource_id": rid},
        ).fetchone()

        if existing_row:
            db.execute(
                text(
                    """
                    UPDATE resource_documents
                    SET sort_order = :sort_order, updated_by = :user_id, updated_at = now()
                    WHERE org_id = :org_id AND resource_id = :resource_id
                    """
                ),
                {
                    "org_id": org_str,
                    "resource_id": rid,
                    "sort_order": index,
                    "user_id": str(user_id),
                },
            )
            continue

        # Built-in with no override row yet — create a lightweight order stub with default content.
        if not builtin:
            raise ValueError(f"unknown_resource:{rid}")
        db.execute(
            text(
                """
                INSERT INTO resource_documents
                    (org_id, resource_id, category, sop_category, title, description, content, powered_by, video_url, sort_order, is_custom, updated_by, updated_at)
                VALUES
                    (:org_id, :resource_id, :category, :sop_category, :title, :description, :content, :powered_by, :video_url, :sort_order, false, :user_id, now())
                """
            ),
            {
                "org_id": org_str,
                "resource_id": rid,
                "category": (builtin.get("category") or "SOP")[:32],
                "sop_category": normalize_sop_category(
                    db, builtin.get("sop_category"), builtin.get("category") or "SOP", strict=False
                ),
                "title": str(builtin["title"])[:240],
                "description": str(builtin.get("description") or "")[:800],
                "content": _load_default_content(builtin["file_name"]),
                "powered_by": builtin.get("powered_by"),
                "video_url": normalize_video_url(builtin.get("video_url")),
                "sort_order": index,
                "user_id": str(user_id),
            },
        )

    db.commit()
    return list_docs(db, org_id)


def create_doc(
    db: Session,
    org_id: uuid.UUID,
    *,
    category: str,
    sop_category: Optional[str],
    title: str,
    description: str,
    content: str,
    powered_by: Optional[str],
    video_url: Optional[Union[str, List[Any]]],
    user_id: uuid.UUID,
    resource_id: Optional[str] = None,
) -> Dict[str, Any]:
    org_id = _catalog_org_id(org_id)
    base_id = resource_id or _slugify(title)
    if base_id in _BUILTIN_IDS:
        base_id = f"{base_id}-custom"
    candidate = base_id
    n = 1
    while get_sop(db, org_id, candidate) is not None:
        candidate = f"{base_id}-{n}"
        n += 1
        if n > 100:
            candidate = f"{base_id}-{uuid.uuid4().hex[:8]}"
            break

    doc = upsert_doc(
        db,
        org_id,
        candidate,
        category=category,
        sop_category=sop_category,
        title=title,
        description=description,
        content=content,
        powered_by=powered_by,
        video_url=video_url,
        user_id=user_id,
        is_custom=True,
    )
    # Append new custom docs to the end of the library order.
    try:
        next_order = _next_sort_order(db, org_id)
        db.execute(
            text(
                """
                UPDATE resource_documents
                SET sort_order = :sort_order
                WHERE org_id = :org_id AND resource_id = :resource_id
                """
            ),
            {"org_id": str(org_id), "resource_id": candidate, "sort_order": next_order},
        )
        db.commit()
    except Exception as e:
        _log.warning("resource_documents sort_order assign failed: %s", e)
    return get_doc(db, org_id, candidate) or doc


def reset_doc(db: Session, org_id: uuid.UUID, resource_id: str) -> bool:
    """Drop a built-in's override row so it shows its default again (also undeletes it)."""
    if resource_id not in _BUILTIN_IDS:
        return False
    db.execute(
        text("DELETE FROM resource_documents WHERE org_id = :org_id AND resource_id = :resource_id"),
        {"org_id": str(_catalog_org_id(org_id)), "resource_id": resource_id},
    )
    db.commit()
    return True


def delete_doc(
    db: Session,
    org_id: uuid.UUID,
    resource_id: str,
    *,
    user_id: Optional[uuid.UUID] = None,
) -> bool:
    """Remove a doc from the library for every org. Built-ins and custom docs alike.

    The row stays as a tombstone (is_deleted, content kept) so a built-in's default does
    not reappear and an older copy in another org is not promoted back. Saving a doc with
    the same resource_id again, or reset_doc on a built-in, brings it back.
    Returns False when no visible doc has that resource_id.
    """
    if get_doc(db, org_id, resource_id) is None:
        return False
    org_str = str(_catalog_org_id(org_id))
    params = {
        "org_id": org_str,
        "resource_id": resource_id,
        "user_id": str(user_id) if user_id else None,
    }
    updated = db.execute(
        text(
            """
            UPDATE resource_documents
            SET is_deleted = true, updated_by = :user_id, updated_at = now()
            WHERE org_id = :org_id AND resource_id = :resource_id
            """
        ),
        params,
    )
    if updated.rowcount == 0:
        # A built-in that was never edited has no row yet: write a tombstone for it.
        builtin = _default_for(resource_id)
        if builtin is None:
            db.rollback()
            return False
        db.execute(
            text(
                """
                INSERT INTO resource_documents
                    (org_id, resource_id, category, title, description, content, is_custom,
                     is_deleted, updated_by, updated_at)
                VALUES
                    (:org_id, :resource_id, :category, :title, '', '', false, true, :user_id, now())
                ON CONFLICT (org_id, resource_id) DO UPDATE
                SET is_deleted = true, updated_by = EXCLUDED.updated_by, updated_at = now()
                """
            ),
            {
                **params,
                "category": (builtin.get("category") or "SOP")[:32],
                "title": str(builtin["title"])[:240],
            },
        )
    db.commit()
    return True


# Backwards-compatible aliases (older code paths)
list_sops = list_docs
get_sop = get_doc
get_sop_content = get_document_content
upsert_sop = upsert_doc
create_sop = create_doc
delete_sop = delete_doc
reset_sop = reset_doc


"""
MCP write tools for the platform SOP library (system owners only).

The SOP library is one global catalog stored on Sweep Internal and shown to every org
(see app/services/resource_documents.py). These tools create, edit and delete entries in
it, the same changes the owner makes in Resources: title, description, markdown body,
embed links and SOP category.

Gating: the owner_ prefix keeps them out of tools/list for anyone who is not a system
owner and out of owner_query_organization; each handler checks the caller again, since a
hidden tool can still be called by name. They are write tools, so the server rate limits
and audits every call (app/mcp/server.py, _run_write_tool).
"""
from __future__ import annotations

import hashlib
import logging
import re
import uuid
from datetime import datetime
from urllib.parse import urlparse
from typing import Any, Dict, List, Optional

from sqlalchemy.orm import Session

from app.mcp.safety import clean_text

logger = logging.getLogger(__name__)

MAX_TITLE = 240
MAX_DESCRIPTION = 800
MAX_CONTENT = 200_000
MAX_LINKS = 10
DOC_CATEGORIES = ("SOP", "AI Skill")

_LINKS_SCHEMA = {
    "type": "array",
    "items": {"type": "string"},
    "maxItems": MAX_LINKS,
    "description": (
        "Embed links shown above the document, in order: https URLs on YouTube, Loom, Vimeo, "
        "Figma / FigJam or Fathom (other hosts are refused)."
    ),
}
_SOP_CATEGORY_SCHEMA = {
    "type": "string",
    "description": (
        "SOP category slug, e.g. foundations, marketing, sales, operations, fulfillment. The "
        "list is owner-managed: an unknown slug is refused with the valid ones. Empty string "
        "clears it. Ignored for AI Skill docs."
    ),
}

SOP_TOOLS: List[Dict[str, Any]] = [
    {
        "name": "owner_create_sop",
        "description": (
            "System owner only. Add a document to the platform SOP library that every org sees: "
            "title, description, markdown body, embed links and SOP category. Returns the new "
            "resource_id. Call only when the user asked to add this SOP."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "title": {"type": "string", "description": f"Title (max {MAX_TITLE} characters)"},
                "description": {
                    "type": "string",
                    "description": f"Short summary shown on the library card (max {MAX_DESCRIPTION})",
                },
                "content": {"type": "string", "description": "The SOP document itself, in markdown"},
                "sop_category": _SOP_CATEGORY_SCHEMA,
                "links": _LINKS_SCHEMA,
                "category": {
                    "type": "string",
                    "enum": list(DOC_CATEGORIES),
                    "default": "SOP",
                    "description": "Library section. Almost always SOP.",
                },
            },
            "required": ["title", "content"],
        },
    },
    {
        "name": "owner_update_sop",
        "description": (
            "System owner only. Edit one document in the platform SOP library (every org sees "
            "the change). Pass resource_id (from list_resource_docs / search_resource_docs) and "
            "only the fields to change; the rest stay as they are. links replaces the whole "
            "list ([] removes all). Call only when the user asked for this edit."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "resource_id": {"type": "string", "description": "Document slug, e.g. defining-your-icp"},
                "title": {"type": "string"},
                "description": {"type": "string"},
                "content": {"type": "string", "description": "New markdown body (replaces the old one)"},
                "sop_category": _SOP_CATEGORY_SCHEMA,
                "links": _LINKS_SCHEMA,
            },
            "required": ["resource_id"],
        },
    },
    {
        "name": "owner_delete_sop",
        "description": (
            "System owner only. Remove a document from the platform SOP library for every org, "
            "built-in SOPs included. Pass expected_title, the document's current title, as a "
            "check that resource_id points at the SOP the user means. Call only when the user "
            "asked to delete it."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "resource_id": {"type": "string", "description": "Document slug"},
                "expected_title": {"type": "string", "description": "The document's current title"},
            },
            "required": ["resource_id", "expected_title"],
        },
    },
]

SOP_TOOL_NAMES = frozenset(t["name"] for t in SOP_TOOLS)
SOP_WRITE_TOOLS = frozenset(SOP_TOOL_NAMES)
SOP_DESTRUCTIVE_TOOLS = frozenset({"owner_delete_sop"})


class _Invalid(ValueError):
    """Bad tool input; the message goes back to the agent."""


def _result(payload: Any) -> dict:
    from app.mcp.budget import dumps

    return {"content": [{"type": "text", "text": dumps(payload)}]}


def _err(code: str, message: str) -> dict:
    out = _result({"error": code, "message": message})
    out["isError"] = True
    return out


def _text(value: Any, field: str, cap: int, *, required: bool = False) -> str:
    if value is None:
        value = ""
    if not isinstance(value, str):
        raise _Invalid(f"{field} must be a string")
    out = clean_text(value).strip()
    if required and not out:
        raise _Invalid(f"{field} is required")
    if len(out) > cap:
        raise _Invalid(f"{field} is {len(out)} characters; the limit is {cap}")
    return out


# Links become iframes in every org's SOP library, so an agent may only embed from the
# hosts the library is built for. (Owners can still add other links in the app.)
EMBED_HOSTS = (
    "youtube.com", "youtu.be", "vimeo.com", "loom.com", "figma.com", "fathom.video",
)

# Markdown link targets and raw HTML that would run script when the SOP is rendered.
_UNSAFE_CONTENT = re.compile(
    r"\]\(\s*(?:javascript|data|vbscript|file):"
    r"|<\s*(?:script|iframe|object|embed|svg|math|form|meta|base|link|style)\b"
    r"|<[^>]*\bon[a-z]+\s*=",
    re.IGNORECASE,
)


def _allowed_embed(url: str) -> bool:
    host = (urlparse(url).hostname or "").lower()
    return any(host == h or host.endswith("." + h) for h in EMBED_HOSTS)


def _safe_content(value: str, field: str) -> str:
    if _UNSAFE_CONTENT.search(value):
        raise _Invalid(
            f"{field} contains a script link or active HTML (javascript:/data: links, <script>, "
            "<iframe>, on…= handlers). Remove it; plain markdown and http(s) links are fine."
        )
    return value


def _links(value: Any) -> List[str]:
    from app.services.resource_documents import normalize_video_url

    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        raise _Invalid("links must be a list of URLs")
    out: List[str] = []
    for raw in value:
        raw = clean_text(raw).strip()
        if not raw:
            continue
        try:
            url = normalize_video_url(raw)
        except ValueError:
            raise _Invalid(f"links: {raw[:200]!r} is not an http(s) URL")
        if url and (urlparse(url).scheme != "https" or not _allowed_embed(url)):
            raise _Invalid(
                f"links: {raw[:200]!r} is not an https link on an embed host "
                f"({', '.join(EMBED_HOSTS)})"
            )
        if url and url not in out:
            out.append(url)
    if len(out) > MAX_LINKS:
        raise _Invalid(f"links has {len(out)} URLs; the limit is {MAX_LINKS}")
    return out


def _sop_category(db: Session, value: Any) -> Optional[str]:
    from app.services.sop_categories import valid_category_slugs

    slug = _text(value, "sop_category", 80).lower()
    if not slug:
        return None
    valid = valid_category_slugs(db)
    if slug not in valid:
        raise _Invalid(f"unknown sop_category {slug!r}; valid: {', '.join(sorted(valid))}")
    return slug


def _summary(doc: Dict[str, Any]) -> Dict[str, Any]:
    content = str(doc.get("content") or "")
    return {
        "resource_id": doc.get("resource_id"),
        "category": doc.get("category"),
        "sop_category": doc.get("sop_category"),
        "title": doc.get("title"),
        "description": doc.get("description"),
        "links": doc.get("video_urls") or [],
        "content_chars": len(content),
        "is_builtin": bool(doc.get("is_builtin")),
        "updated_at": doc.get("updated_at"),
    }


def _note_before(doc: Optional[Dict[str, Any]]) -> None:
    """Record what the write replaced in the audit log (body as a hash, not the text)."""
    from app.mcp.intelligence_tools import _note_before as note

    if not doc:
        return
    before = _summary(doc)
    before["content_sha256"] = hashlib.sha256(str(doc.get("content") or "").encode()).hexdigest()
    note(before)


def _catalog_org() -> uuid.UUID:
    from app.services.resource_documents import GLOBAL_RESOURCE_ORG_ID

    return GLOBAL_RESOURCE_ORG_ID


def _create(db: Session, user_id: uuid.UUID, args: dict) -> dict:
    from app.services.resource_documents import create_doc

    category = str(args.get("category") or "SOP").strip() or "SOP"
    if category not in DOC_CATEGORIES:
        raise _Invalid(f"category must be one of: {', '.join(DOC_CATEGORIES)}")
    title = _text(args.get("title"), "title", MAX_TITLE, required=True)
    content = _safe_content(_text(args.get("content"), "content", MAX_CONTENT, required=True), "content")
    doc = create_doc(
        db,
        _catalog_org(),
        category=category,
        sop_category=_sop_category(db, args.get("sop_category")) if category == "SOP" else None,
        title=title,
        description=_safe_content(_text(args.get("description"), "description", MAX_DESCRIPTION), "description"),
        content=content,
        powered_by=None,
        video_url=_links(args.get("links")) if args.get("links") is not None else None,
        user_id=user_id,
    )
    return {"created": True, "doc": _summary(doc)}


def _update(db: Session, user_id: uuid.UUID, args: dict) -> dict:
    from app.services.resource_documents import BUILTIN_DOCS, get_doc, upsert_doc

    rid = _text(args.get("resource_id"), "resource_id", 200, required=True)
    existing = get_doc(db, _catalog_org(), rid)
    if not existing:
        raise _Invalid(f"no SOP with resource_id {rid!r}; use list_resource_docs to find it")
    fields = ("title", "description", "content", "sop_category", "links")
    if not any(args.get(f) is not None for f in fields):
        raise _Invalid("nothing to change: pass at least one of " + ", ".join(fields))

    category = existing.get("category") or "SOP"
    title = existing.get("title") or ""
    if args.get("title") is not None:
        title = _text(args["title"], "title", MAX_TITLE, required=True)
    description = existing.get("description") or ""
    if args.get("description") is not None:
        description = _safe_content(_text(args["description"], "description", MAX_DESCRIPTION), "description")
    content = existing.get("content") or ""
    if args.get("content") is not None:
        content = _safe_content(_text(args["content"], "content", MAX_CONTENT, required=True), "content")
    sop_category = existing.get("sop_category")
    if args.get("sop_category") is not None:
        sop_category = _sop_category(db, args["sop_category"])
    links = existing.get("video_urls") or []
    if args.get("links") is not None:
        links = _links(args["links"])

    _note_before(existing)
    builtin_ids = {d["resource_id"] for d in BUILTIN_DOCS}
    doc = upsert_doc(
        db,
        _catalog_org(),
        rid,
        category=category,
        sop_category=sop_category if category == "SOP" else None,
        title=title,
        description=description,
        content=content,
        powered_by=existing.get("powered_by"),
        video_url=links,
        user_id=user_id,
        is_custom=bool(existing.get("is_custom")) or rid not in builtin_ids,
    )
    changed = [f for f in fields if args.get(f) is not None]
    return {"updated": True, "changed": changed, "doc": _summary(doc)}


def _delete(db: Session, user_id: uuid.UUID, args: dict) -> dict:
    from app.services.resource_documents import delete_doc, get_doc

    rid = _text(args.get("resource_id"), "resource_id", 200, required=True)
    expected = _text(args.get("expected_title"), "expected_title", MAX_TITLE, required=True)
    existing = get_doc(db, _catalog_org(), rid)
    if not existing:
        raise _Invalid(f"no SOP with resource_id {rid!r}; use list_resource_docs to find it")
    if (existing.get("title") or "").strip().casefold() != expected.casefold():
        raise _Invalid(
            f"expected_title does not match: {rid!r} is titled {existing.get('title')!r}. "
            "Nothing was deleted."
        )
    _note_before(existing)
    if not delete_doc(db, _catalog_org(), rid, user_id=user_id):
        raise _Invalid(f"no SOP with resource_id {rid!r}")
    return {"deleted": True, "resource_id": rid, "title": existing.get("title")}


def _who(db: Session, user_id: Optional[uuid.UUID]) -> str:
    try:
        from app.models.user import User

        user = db.query(User).filter(User.id == user_id).first() if user_id else None
        return (user.email if user else None) or str(user_id or "unknown user")
    except Exception:
        return str(user_id or "unknown user")


def notify_owners(
    kind: str,
    title: str,
    body: str,
    *,
    priority: str = "normal",
    dedupe_key: Optional[str] = None,
) -> None:
    """Put a Security notification in Sweep Internal's inbox (the system owners' bell).

    Never raises: monitoring must not break the tool call.
    """
    try:
        from app.api.deps import MAIN_ORG_ID
        from app.models.pipeline_notification import NotificationCategory
        from app.services.inbox_events import record_event

        record_event(
            MAIN_ORG_ID,
            NotificationCategory.SECURITY,
            kind,
            title[:200],
            body=body[:1000],
            priority=priority,
            link_url="/?tab=org_portal",
            dedupe_key=dedupe_key,
        )
    except Exception:
        logger.warning("sop tool owner notification failed kind=%s", kind, exc_info=True)


def notify_rate_limited(db: Session, tool: str, user_id: Optional[uuid.UUID], retry_after: int) -> None:
    """Called by the server when a SOP write is refused by the rate limiter."""
    hour = datetime.utcnow().strftime("%Y%m%d%H")
    notify_owners(
        "mcp_sop_rate_limited",
        "SOP library writes rate limited",
        f"{_who(db, user_id)} hit the MCP limit on {tool}; further SOP writes from this "
        f"account are refused for up to {retry_after // 60} minutes. Check the MCP write log "
        "if this was not expected.",
        priority="high",
        dedupe_key=f"mcp_sop_rate_limited:{user_id}:{hour}",
    )


_HANDLERS = {
    "owner_create_sop": _create,
    "owner_update_sop": _update,
    "owner_delete_sop": _delete,
}


def run_sop_tool(
    name: str,
    args: Dict[str, Any],
    org_id: uuid.UUID,
    db: Session,
    *,
    user_id: Optional[uuid.UUID] = None,
    auth_ctx: Optional[dict] = None,
) -> dict:
    from app.mcp.server import _require_system_owner
    from app.services.resource_documents import ensure_resource_documents_table

    ctx = auth_ctx or {}
    if ctx.get("owner_proxy"):
        logger.warning("mcp sop write refused (owner proxy) tool=%s user=%s org=%s", name, user_id, org_id)
        return _err("forbidden", "SOP library writes cannot run through owner_query_organization.")
    _user, denial = _require_system_owner(db, user_id)
    if denial:
        # These tools are hidden from non-owners, so a call means someone called it by name.
        logger.warning("mcp sop write refused (not a system owner) tool=%s user=%s org=%s", name, user_id, org_id)
        day = datetime.utcnow().strftime("%Y%m%d")
        notify_owners(
            "mcp_sop_forbidden",
            "Blocked SOP library write from a non-owner",
            f"{_who(db, user_id)} (org {org_id}) called {name} over MCP without system owner "
            "access. Nothing was changed.",
            priority="high",
            dedupe_key=f"mcp_sop_forbidden:{user_id}:{day}",
        )
        denial["isError"] = True
        return denial
    try:
        ensure_resource_documents_table(db)
        payload = _HANDLERS[name](db, user_id, args or {})
    except ValueError as exc:  # _Invalid, or a service-level check such as invalid_sop_category
        db.rollback()
        logger.info("mcp sop write invalid tool=%s user=%s: %s", name, user_id, exc)
        return _err("invalid_input", str(exc))
    except Exception:
        db.rollback()
        logger.exception("sop tool %s failed org=%s", name, org_id)
        return _err("internal_error", "The tool failed; nothing was saved.")

    doc = payload.get("doc") or payload
    logger.warning(
        "mcp sop write tool=%s user=%s org=%s grant=%s resource_id=%s",
        name, user_id, org_id, ctx.get("grant_id"), doc.get("resource_id"),
    )
    if name in SOP_DESTRUCTIVE_TOOLS:
        notify_owners(
            "mcp_sop_deleted",
            f"SOP deleted over MCP: {payload.get('title')}",
            f"{_who(db, user_id)} removed \"{payload.get('title')}\" ({payload.get('resource_id')}) "
            "from the SOP library for every org. Its text is kept (marked deleted), so it "
            "can be restored.",
            dedupe_key=f"mcp_sop_deleted:{payload.get('resource_id')}:{datetime.utcnow():%Y%m%dT%H%M%S}",
        )
    return _result(payload)

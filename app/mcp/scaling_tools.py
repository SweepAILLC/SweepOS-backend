"""
MCP tools for the scaling roadmap and the Organic tab's ranked post gallery (tiers plus
the growth read: did a post grow the business).

server.py registers SCALING_TOOLS and routes calls to run_scaling_tool(). Each read wraps
the same service the app's REST endpoint uses, so numbers match the UI. Org scoping comes
from the MCP token (or, for owner_query_organization, from the owner's chosen org), never
from tool arguments. Both tools are read-only: the roadmap read brings stale month goals
in line the way the page does, then rolls that back instead of committing.
"""
from __future__ import annotations

import logging
import uuid
from datetime import date
from typing import Any, Dict, Optional

from fastapi import HTTPException
from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)


def _tool(name: str, description: str, properties: Optional[dict] = None) -> dict:
    return {"name": name, "description": description,
            "inputSchema": {"type": "object", "properties": properties or {}}}


_DATE = {"type": "string", "description": "YYYY-MM-DD"}

SCALING_TOOLS = [
    _tool(
        "get_scaling_roadmap",
        "The org's scaling roadmap (consulting tier): monthly revenue goal, the inputs needed "
        "to hit it (new clients, calls, leads, posts, views), pacing vs plan (cash collected to "
        "date, run rate, gap, ahead/on track/behind), each month's phase, focus, goal, cash and "
        "milestone checklist, and one week in detail (targets vs actuals, month-to-date, tasks "
        "with linked SOPs, coach note). Money is in cents. Defaults to the current week.",
        {
            "week": {**_DATE, "description": "Any date in the week to detail; default this week"},
            "include_weeks": {"type": "boolean", "default": False,
                              "description": "Add the per-week task-completion list for the whole program"},
        },
    ),
    _tool(
        "list_organic_posts_ranked",
        "Ranked Instagram post gallery: every post in the range with its rank, tier "
        "(top / under) and a growth read (drove_growth plus evidence: survey picks, follower "
        "gain vs typical, organic clients after). tier=growth lists posts that grew the "
        "business. counts gives the size of each tier. Cite posts by permalink. For raw metric "
        "sorting or full transcripts use list_instagram_posts.",
        {
            "days": {"type": "integer", "default": 90, "minimum": 7, "maximum": 365},
            "start": {**_DATE, "description": "Inclusive org-local YYYY-MM-DD; needs end"},
            "end": {**_DATE, "description": "Inclusive org-local YYYY-MM-DD; overrides days"},
            "sort": {"type": "string", "enum": ["best", "worst", "newest", "oldest"], "default": "best"},
            "tier": {"type": "string", "enum": ["all", "top", "under", "growth", "transcribed"],
                     "default": "all"},
            "offset": {"type": "integer", "default": 0, "minimum": 0},
            "limit": {"type": "integer", "default": 15, "minimum": 1, "maximum": 50},
        },
    ),
]
SCALING_TOOL_NAMES = {t["name"] for t in SCALING_TOOLS}
ROADMAP_TOOL_NAMES = {"get_scaling_roadmap"}
ORGANIC_GALLERY_TOOLS = {"list_organic_posts_ranked"}

_TRANSCRIPT_EXCERPT = 300
# Gallery fields an agent never needs: signed CDN thumbnails (~1.4k chars each, and they
# expire), internal ids and UI bookkeeping.
_GALLERY_DROP = {"thumbnail_url", "ig_media_id", "linked_concept_id", "insights_status"}


def _int(args: dict, key: str, default: int, lo: int, hi: int) -> int:
    raw = args.get(key)
    try:
        v = int(raw) if raw is not None else default
    except (TypeError, ValueError):
        v = default
    return max(lo, min(hi, v))


def _opt_str(args: dict, key: str) -> Optional[str]:
    v = args.get(key)
    return v.strip() if isinstance(v, str) and v.strip() else None


def org_has_roadmap_access(db: Session, org_id: uuid.UUID) -> bool:
    """Consulting-tier orgs, plus Sweep's main org (same rule as the Messaging Matrix)."""
    from app.services import messaging_matrix_service as mm

    return mm.org_has_matrix_access(db, org_id)


def _slim_week(week: Any) -> Any:
    if not isinstance(week, dict):
        return week
    for task in week.get("tasks") or []:
        if isinstance(task, dict) and isinstance(task.get("resource"), dict):
            # resource_doc_id already names the doc (get_resource_doc); keep only its title.
            task["resource_title"] = task.pop("resource").get("title")
    return week


def _roadmap(db: Session, org_id: uuid.UUID, args: dict, *, coach_view: bool) -> Dict[str, Any]:
    from app.services.client_roadmap_view import align_open_months, build_view, get_roadmap

    week_raw = _opt_str(args, "week")
    week = date.fromisoformat(week_raw) if week_raw else None
    roadmap = get_roadmap(db, org_id, published_only=not coach_view)
    if roadmap is None:
        return {
            "roadmap": None,
            "note": "No roadmap yet." if coach_view else
            "No published roadmap yet. The coach publishes it from the admin portal.",
        }
    try:
        align_open_months(db, roadmap)
        view = build_view(db, roadmap, week=week, include_drafts=coach_view)
    finally:
        db.rollback()  # reads never write; the page commits this alignment itself
    if not args.get("include_weeks"):
        weeks = view.pop("weeks", None) or []
        view["weeks_summary"] = {
            "total": len(weeks),
            "completed": sum(1 for w in weeks if isinstance(w, dict) and w.get("completed")),
        }
    view["week"] = _slim_week(view.get("week"))
    return view


def _slim_post(item: Dict[str, Any]) -> Dict[str, Any]:
    out = {k: v for k, v in item.items() if k not in _GALLERY_DROP and v is not None}
    if out.get("hook_text") and out.get("hook_text") == out.get("caption"):
        out.pop("hook_text")
    transcript = out.get("transcript")
    if isinstance(transcript, str) and len(transcript) > _TRANSCRIPT_EXCERPT:
        out["transcript"] = transcript[:_TRANSCRIPT_EXCERPT] + "…"
    return out


def _gallery(db: Session, org_id: uuid.UUID, args: dict) -> Dict[str, Any]:
    from app.services.content_growth import build_gallery
    from app.services.date_window import explicit_window

    payload = build_gallery(
        db,
        org_id,
        window=explicit_window(db, org_id, _opt_str(args, "start"), _opt_str(args, "end")),
        days=_int(args, "days", 90, 7, 365),
        sort=_opt_str(args, "sort") or "best",
        tier=_opt_str(args, "tier") or "all",
        offset=_int(args, "offset", 0, 0, 100_000),
        limit=_int(args, "limit", 15, 1, 50),
    )
    payload["items"] = [_slim_post(i) for i in payload.get("items") or [] if isinstance(i, dict)]
    return payload


def run_scaling_tool(
    name: str,
    args: dict,
    org_id: uuid.UUID,
    db: Session,
    *,
    user_id: Optional[uuid.UUID] = None,
    auth_ctx: Optional[dict] = None,
) -> dict:
    from app.mcp.extra_tools import _gate_content_studio
    from app.mcp.server import _text_result

    try:
        if name == "get_scaling_roadmap":
            if not org_has_roadmap_access(db, org_id):
                return _text_result({"error": "consulting_tier_required",
                                     "message": "The scaling roadmap is available on consulting tiers."})
            # A system owner looking at a client org sees the coach view (drafts, unpublished).
            coach_view = bool((auth_ctx or {}).get("owner_proxy"))
            return _text_result(_roadmap(db, org_id, args, coach_view=coach_view))
        if name == "list_organic_posts_ranked":
            denial = _gate_content_studio(db, org_id, user_id)
            if denial:
                return denial
            return _text_result(_gallery(db, org_id, args))
    except ValueError as exc:  # malformed date
        db.rollback()
        return _text_result({"error": "invalid_input", "detail": str(exc)})
    except HTTPException as exc:
        db.rollback()
        return _text_result({"error": exc.detail})
    except Exception:
        logger.exception("MCP scaling tool %s failed", name)
        db.rollback()
        return _text_result({"error": "internal error"})
    return _text_result({"error": f"Unknown tool: {name}"})

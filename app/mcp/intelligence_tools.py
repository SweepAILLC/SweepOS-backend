"""
MCP tools for the Intelligence tab (profile fields, offer ladder, email templates) and the
in-app notification inbox.

The Intelligence bank is the calling user's `ai_profile` for the connected org: the same
row the Intelligence tab reads and saves (`org_intelligence_profile`). Write tools change
one part of it and keep the rest, under a row lock so two saves cannot interleave. They are
limited to org owners and admins, never run through owner_query_organization, strip hidden
characters from what they store, and refuse active HTML (scripts, frames, event handlers)
in email templates. The notifications read reuses the bell's own route functions, so the
list matches the app.
"""
from __future__ import annotations

import copy
import logging
import re
import uuid
from contextvars import ContextVar
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple

from fastapi import HTTPException
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from app.mcp.safety import clean_text

logger = logging.getLogger(__name__)


def _tool(name: str, description: str, properties: Optional[dict] = None, required: Optional[list] = None) -> dict:
    schema: Dict[str, Any] = {"type": "object", "properties": properties or {}}
    if required:
        schema["required"] = required
    return {"name": name, "description": description, "inputSchema": schema}


# Text fields of the Intelligence tab, with the longest value each accepts.
PROFILE_TEXT_FIELDS: Dict[str, int] = {
    "writing_style": 300,
    "writing_tone": 300,
    "coaching_style": 300,
    "client_management_philosophy": 4000,
    "business_description": 4000,
    "target_audience": 4000,
    "unique_selling_proposition": 4000,
    "personal_story": 4000,
    "mission_statement": 4000,
    "sales_framework": 300,
    "sales_tactics": 4000,
}
MAX_PRIORITIES = 10
MAX_PRIORITY_CHARS = 200
MAX_ASSET_LINKS = 20
MAX_LINK_LABEL = 120
MAX_LINK_URL = 2000

TEMPLATE_KINDS = (
    "email", "message", "other",
    "onboarding_email", "referral_campaign", "upsell_campaign", "re_sign_campaign",
)
_TEMPLATE_USED_BY = {
    "email": "voice example", "message": "voice example", "other": "voice example",
    "onboarding_email": "Post-booking, Pre-meeting and Onboarding automations",
    "referral_campaign": "Referral ask and Combined ask automations",
    "upsell_campaign": "AI next-offer recommendations",
    "re_sign_campaign": "Recap & ask automation",
}
MAX_TEMPLATES = 12
MAX_TEMPLATE_TITLE = 120
MAX_TEMPLATE_BODY = 8000
MAX_TEMPLATE_HTML = 30000
NOTIFICATION_CATEGORIES = ("pipeline", "ads", "funnel", "payment", "onboarding")

# HTML that runs code or loads other pages. Email clients drop most of it, but a template
# written by an agent that read hostile text must not carry it into client inboxes.
_ACTIVE_HTML = re.compile(
    r"<\s*(script|iframe|frame|frameset|object|embed|applet|form|meta|base|link)\b"
    r"|\bon[a-z]+\s*="
    r"|(java|vb)script\s*:"
    r"|data\s*:\s*text/html",
    re.IGNORECASE,
)

_OFFER = {
    "type": "object",
    "properties": {
        "name": {"type": "string"},
        "promise": {"type": "string", "description": "The outcome it delivers"},
        "ideal_for": {"type": "string"},
        "not_for": {"type": "string"},
        "price_terms": {"type": "string", "description": "e.g. '$3,000 / 3 months'"},
    },
}
_UPSELL = {
    "type": "object",
    "properties": {
        **_OFFER["properties"],
        "triggers": {"type": "array", "items": {"type": "string"}, "maxItems": 6,
                     "description": "Client signals that make this the right next offer"},
        "contraindications": {"type": "string", "description": "When not to offer it"},
    },
}

INTELLIGENCE_TOOLS = [
    _tool(
        "list_notifications",
        "The app's notification bell: unread counts and the newest notifications (pipeline "
        "follow-ups such as went cold, no-show re-engaged or entered offboarding, plus ads, "
        "funnel lead, payment and onboarding alerts). High priority first. Each item has its "
        "title, body, category, priority, client_id and current client stage. Read state is "
        "shared by the whole team.",
        {
            "include_read": {"type": "boolean", "default": False,
                             "description": "Also list read and snoozed notifications"},
            "category": {"type": "string", "enum": list(NOTIFICATION_CATEGORIES)},
            "limit": {"type": "integer", "default": 20, "minimum": 1, "maximum": 50},
        },
    ),
    _tool(
        "get_intelligence_bank",
        "Exact saved values of your Intelligence tab for this org, for editing: profile "
        "fields, the offer ladder and the email templates (with their index). Read this "
        "before calling update_intelligence_profile, update_offer_ladder, "
        "save_email_template or delete_email_template. For an advice-ready summary use "
        "get_org_intelligence_profile instead.",
        {
            "section": {"type": "string", "enum": ["all", "profile", "offers", "templates"],
                        "default": "all"},
            "include_html": {"type": "boolean", "default": False,
                             "description": "Return each template's full HTML instead of its length"},
        },
    ),
    _tool(
        "update_intelligence_profile",
        "Change fields of your Intelligence tab (Voice & Coaching, Your Business, Sales, Your "
        "Brand). Only the fields you pass change; an empty string clears a field. "
        "pipeline_priorities and asset_links replace the whole list. Owners and admins only. "
        "Every AI draft, call analysis and automation in the org reads these fields, so "
        "change them only when the user asked to.",
        {
            **{k: {"type": "string", "maxLength": cap} for k, cap in PROFILE_TEXT_FIELDS.items()},
            "pipeline_priorities": {"type": "array", "items": {"type": "string"},
                                    "maxItems": MAX_PRIORITIES},
            "asset_links": {
                "type": "array", "maxItems": MAX_ASSET_LINKS,
                "items": {"type": "object", "required": ["url"],
                          "properties": {"label": {"type": "string"},
                                         "url": {"type": "string", "description": "http(s) URL"}}},
            },
        },
    ),
    _tool(
        "update_offer_ladder",
        "Change the Offers & Ladder section: core offer, upsells / add-ons, referral offer, "
        "positioning notes and objection handlers. Each section you pass replaces that "
        "section whole (send the full upsells list, not one item); sections you leave out "
        "keep their saved value; null clears one. Read get_intelligence_bank section=offers "
        "first. Owners and admins only. Returns the saved ladder.",
        {
            "core_offer": {**_OFFER, "type": ["object", "null"]},
            "upsells": {"type": ["array", "null"], "items": _UPSELL, "maxItems": 10},
            "referral_offer": {
                "type": ["object", "null"],
                "properties": {"incentive": {"type": "string"}, "eligibility": {"type": "string"},
                               "ask_script_hints": {"type": "string"}},
            },
            "positioning_notes": {"type": ["array", "null"], "items": {"type": "string"}, "maxItems": 5},
            "objection_handlers": {
                "type": ["array", "null"], "maxItems": 8,
                "items": {"type": "object", "required": ["objection", "response"],
                          "properties": {"objection": {"type": "string"},
                                         "response": {"type": "string"}}},
            },
        },
    ),
    _tool(
        "save_email_template",
        "Add an email template to the Intelligence tab, or replace one. kind decides what "
        "uses it: email/message/other are voice examples every AI draft copies; "
        "onboarding_email, referral_campaign, upsell_campaign and re_sign_campaign are sent "
        "by the matching automations. To replace, pass index and expected_title from "
        "get_intelligence_bank. html_template is optional branded HTML; scripts, frames, "
        "forms and event handlers are refused. Owners and admins only; at most 12 templates.",
        {
            "kind": {"type": "string", "enum": list(TEMPLATE_KINDS)},
            "title": {"type": "string", "maxLength": MAX_TEMPLATE_TITLE},
            "body": {"type": "string", "maxLength": MAX_TEMPLATE_BODY,
                     "description": "Plain-text version"},
            "html_template": {"type": "string", "maxLength": MAX_TEMPLATE_HTML},
            "format": {"type": "string", "enum": ["plain", "html"],
                       "description": "Which version is sent; default html when html_template is set"},
            "index": {"type": "integer", "minimum": 0,
                      "description": "Replace the template at this index instead of adding"},
            "expected_title": {"type": "string",
                               "description": "Current title at index; required with index"},
        },
        required=["kind"],
    ),
    _tool(
        "delete_email_template",
        "Remove one email template from the Intelligence tab. Pass its index and current "
        "title from get_intelligence_bank. Owners and admins only.",
        {"index": {"type": "integer", "minimum": 0}, "expected_title": {"type": "string"}},
        required=["index", "expected_title"],
    ),
]
INTELLIGENCE_TOOL_NAMES = {t["name"] for t in INTELLIGENCE_TOOLS}
INTELLIGENCE_WRITE_TOOLS = {
    "update_intelligence_profile", "update_offer_ladder", "save_email_template", "delete_email_template",
}


class _Invalid(ValueError):
    """Bad tool input; the message goes back to the agent."""


def _result(payload: Any) -> dict:
    from app.mcp.budget import dumps

    return {"content": [{"type": "text", "text": dumps(payload)}]}


def _err(code: str, message: str) -> dict:
    return _result({"error": code, "message": message})


def _text(value: Any, field: str, cap: int) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise _Invalid(f"{field} must be a string")
    out = clean_text(value).strip()
    if len(out) > cap:
        raise _Invalid(f"{field} is {len(out)} characters; the limit is {cap}")
    return out


def _is_admin(auth_ctx: Optional[dict]) -> bool:
    role = str((auth_ctx or {}).get("role") or "").lower().rsplit(".", 1)[-1]
    return role in ("owner", "admin")


# ---------------------------------------------------------------------------
# Notifications
# ---------------------------------------------------------------------------


def _list_notifications(db: Session, org_id: uuid.UUID, args: dict) -> dict:
    from app.api.pipeline_notifications import list_notifications, unread_count

    category = args.get("category") or None
    if category is not None and category not in NOTIFICATION_CATEGORIES:
        raise _Invalid(f"category must be one of {', '.join(NOTIFICATION_CATEGORIES)}")
    try:
        limit = max(1, min(50, int(args.get("limit") or 20)))
    except (TypeError, ValueError):
        raise _Invalid("limit must be an integer") from None
    caller = SimpleNamespace(selected_org_id=org_id, org_id=org_id)
    counts = unread_count(db=db, current_user=caller)
    rows = list_notifications(
        include_read=bool(args.get("include_read")), category=category, db=db, current_user=caller
    )
    items = []
    for row in rows[:limit]:
        item = {k: v for k, v in row.model_dump(mode="json").items() if v is not None}
        items.append(item)
    return {
        "unread": counts.unread,
        "high_priority_unread": counts.high_priority,
        "showing": "all" if args.get("include_read") else "unread and not snoozed",
        "count": len(items),
        "notifications": items,
    }


# ---------------------------------------------------------------------------
# Intelligence bank
# ---------------------------------------------------------------------------


# What a write replaced, for the MCP write audit log (app.mcp.audit). Set by each write
# handler after it locks the row, read once by the dispatcher in app.mcp.server.
_AUDIT_BEFORE: ContextVar[Optional[Dict[str, Any]]] = ContextVar("intelligence_audit_before", default=None)


def _note_before(value: Dict[str, Any]) -> None:
    _AUDIT_BEFORE.set(copy.deepcopy(value))


def pop_audit_before() -> Optional[Dict[str, Any]]:
    """The values the last Intelligence write replaced (None if it saved nothing)."""
    value = _AUDIT_BEFORE.get()
    _AUDIT_BEFORE.set(None)
    return value


def _target(db: Session, org_id: uuid.UUID, user_id: Optional[uuid.UUID], *, lock: bool) -> Tuple[Any, Dict[str, Any]]:
    """The caller's ai_profile row for this org (the row the Intelligence tab edits)."""
    from app.models.user import User
    from app.services.org_intelligence_profile import resolve_org_intelligence_target

    if not user_id:
        raise _Invalid("this connection has no user; reconnect as a user to use the Intelligence tab")
    user = db.query(User).filter(User.id == user_id).first()
    if user is None:
        raise _Invalid("user not found")
    try:
        _kind, row = resolve_org_intelligence_target(db, user, selected_org_id=org_id)
    except ValueError:
        raise _Invalid("you have no Intelligence profile in this organization") from None
    if lock:
        db.refresh(row, with_for_update=True)
    raw = getattr(row, "ai_profile", None)
    return row, (dict(raw) if isinstance(raw, dict) else {})


def _save(db: Session, org_id: uuid.UUID, row: Any, profile: Dict[str, Any]) -> None:
    row.ai_profile = profile
    flag_modified(row, "ai_profile")
    db.commit()
    try:
        # Same follow-up as the Intelligence tab's save: seed the content angle map once.
        from app.services.content_angle_map import maybe_queue_initial_generation

        maybe_queue_initial_generation(org_id)
    except Exception:
        logger.warning("content_angle_map initial generation queue skipped", exc_info=True)


def _profile_view(profile: Dict[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {k: profile[k] for k in PROFILE_TEXT_FIELDS if isinstance(profile.get(k), str) and profile[k]}
    if isinstance(profile.get("pipeline_priorities"), list) and profile["pipeline_priorities"]:
        out["pipeline_priorities"] = profile["pipeline_priorities"]
    if isinstance(profile.get("asset_links"), list) and profile["asset_links"]:
        out["asset_links"] = profile["asset_links"]
    return out


def _templates_view(profile: Dict[str, Any], include_html: bool) -> List[Dict[str, Any]]:
    out = []
    samples = profile.get("writing_samples")
    for i, s in enumerate(samples if isinstance(samples, list) else []):
        if not isinstance(s, dict):
            continue
        kind = str(s.get("kind") or "other")
        item: Dict[str, Any] = {
            "index": i,
            "kind": kind,
            "used_by": _TEMPLATE_USED_BY.get(kind, "voice example"),
            "title": str(s.get("title") or ""),
            "format": s.get("format") or ("html" if str(s.get("html_template") or "").strip() else "plain"),
        }
        if s.get("body"):
            item["body"] = str(s["body"])
        html_t = str(s.get("html_template") or "")
        if html_t:
            if include_html:
                item["html_template"] = html_t
            else:
                item["html_chars"] = len(html_t)
        out.append(item)
    return out


def _get_bank(db: Session, org_id: uuid.UUID, user_id: Optional[uuid.UUID], args: dict) -> dict:
    from app.services.offer_ladder import validate_offer_ladder

    section = args.get("section") or "all"
    if section not in ("all", "profile", "offers", "templates"):
        raise _Invalid("section must be all, profile, offers or templates")
    _row, profile = _target(db, org_id, user_id, lock=False)
    out: Dict[str, Any] = {"editing": "your Intelligence bank for this organization"}
    if not profile:
        out["note"] = "Your Intelligence tab is empty in this organization."
    if section in ("all", "profile"):
        out["profile"] = _profile_view(profile)
    if section in ("all", "offers"):
        out["offer_ladder"] = validate_offer_ladder(profile.get("offer_ladder")) or {}
    if section in ("all", "templates"):
        templates = _templates_view(profile, bool(args.get("include_html")))
        out["email_templates"] = templates
        out["template_slots_left"] = max(0, MAX_TEMPLATES - len(templates))
    return out


def _update_profile(db: Session, org_id: uuid.UUID, user_id: Optional[uuid.UUID], args: dict) -> dict:
    changes: Dict[str, Any] = {}
    for key, cap in PROFILE_TEXT_FIELDS.items():
        if key in args:
            changes[key] = _text(args[key], key, cap)
    if "pipeline_priorities" in args:
        raw = args["pipeline_priorities"]
        if not isinstance(raw, list) or len(raw) > MAX_PRIORITIES:
            raise _Invalid(f"pipeline_priorities must be a list of at most {MAX_PRIORITIES} strings")
        changes["pipeline_priorities"] = [
            p for p in (_text(x, "pipeline_priorities item", MAX_PRIORITY_CHARS) for x in raw) if p
        ]
    if "asset_links" in args:
        raw = args["asset_links"]
        if not isinstance(raw, list) or len(raw) > MAX_ASSET_LINKS:
            raise _Invalid(f"asset_links must be a list of at most {MAX_ASSET_LINKS} links")
        links = []
        for item in raw:
            if not isinstance(item, dict):
                raise _Invalid("each asset_links item must be an object with label and url")
            url = _text(item.get("url"), "asset_links url", MAX_LINK_URL)
            if not re.match(r"^https?://[^\s]+$", url, re.IGNORECASE):
                raise _Invalid(f"asset_links url must start with http:// or https:// ({url[:60]!r})")
            links.append({"label": _text(item.get("label"), "asset_links label", MAX_LINK_LABEL), "url": url})
        changes["asset_links"] = links
    if not changes:
        raise _Invalid("pass at least one field to change")

    row, profile = _target(db, org_id, user_id, lock=True)
    before = {k: profile.get(k) for k in changes}
    _note_before(before)
    for key, value in changes.items():
        if value in ("", []):
            profile.pop(key, None)
        else:
            profile[key] = value
    _save(db, org_id, row, profile)
    return {
        "saved": True,
        "changed": [k for k in changes if before.get(k) != profile.get(k)],
        "profile": _profile_view(profile),
    }


_LADDER_SECTIONS = ("core_offer", "upsells", "referral_offer", "positioning_notes", "objection_handlers")


def _clean_deep(value: Any) -> Any:
    if isinstance(value, str):
        return clean_text(value)
    if isinstance(value, list):
        return [_clean_deep(v) for v in value]
    if isinstance(value, dict):
        return {k: _clean_deep(v) for k, v in value.items()}
    return value


def _update_ladder(db: Session, org_id: uuid.UUID, user_id: Optional[uuid.UUID], args: dict) -> dict:
    from app.services.offer_ladder import validate_offer_ladder

    passed = [k for k in _LADDER_SECTIONS if k in args]
    if not passed:
        raise _Invalid(f"pass at least one of {', '.join(_LADDER_SECTIONS)}")
    for key in passed:
        value = args[key]
        want = dict if key in ("core_offer", "referral_offer") else list
        if value is not None and not isinstance(value, want):
            raise _Invalid(f"{key} must be {'an object' if want is dict else 'a list'} or null")

    row, profile = _target(db, org_id, user_id, lock=True)
    _note_before({"offer_ladder": profile.get("offer_ladder")})
    ladder = validate_offer_ladder(profile.get("offer_ladder")) or {}
    for key in passed:
        if args[key] is None:
            ladder.pop(key, None)
        else:
            ladder[key] = _clean_deep(args[key])
    saved = validate_offer_ladder(ladder)
    # Sections the agent sent that validation dropped (e.g. an offer with no name or promise).
    dropped = [k for k in passed if args[k] and not (saved or {}).get(k)]
    if saved:
        profile["offer_ladder"] = saved
    else:
        profile.pop("offer_ladder", None)
    _save(db, org_id, row, profile)
    out: Dict[str, Any] = {"saved": True, "offer_ladder": saved or {}}
    if dropped:
        out["not_saved"] = {
            k: "empty after validation: offers need a name or promise, objection handlers both fields"
            for k in dropped
        }
    return out


def _check_index(samples: list, args: dict) -> int:
    try:
        index = int(args.get("index"))
    except (TypeError, ValueError):
        raise _Invalid("index must be an integer") from None
    if index < 0 or index >= len(samples) or not isinstance(samples[index], dict):
        raise _Invalid(f"no template at index {index}; read get_intelligence_bank section=templates")
    current = str(samples[index].get("title") or "").strip().casefold()
    expected = str(args.get("expected_title") or "").strip().casefold()
    if current != expected:
        raise _Invalid(
            f"template {index} is titled {samples[index].get('title')!r}, not "
            f"{args.get('expected_title')!r}; read get_intelligence_bank again"
        )
    return index


def _save_template(db: Session, org_id: uuid.UUID, user_id: Optional[uuid.UUID], args: dict) -> dict:
    kind = args.get("kind")
    if kind not in TEMPLATE_KINDS:
        raise _Invalid(f"kind must be one of {', '.join(TEMPLATE_KINDS)}")
    title = _text(args.get("title"), "title", MAX_TEMPLATE_TITLE)
    body = _text(args.get("body"), "body", MAX_TEMPLATE_BODY)
    html_t = _text(args.get("html_template"), "html_template", MAX_TEMPLATE_HTML)
    if not body and not html_t:
        raise _Invalid("pass body, html_template or both")
    if html_t and _ACTIVE_HTML.search(html_t):
        raise _Invalid(
            "html_template contains active content (script, frame, form, meta/base/link tag, "
            "event handler or javascript: URL); remove it and try again"
        )
    fmt = args.get("format") or ("html" if html_t else "plain")
    if fmt not in ("plain", "html"):
        raise _Invalid("format must be plain or html")
    if fmt == "html" and not html_t:
        raise _Invalid("format html needs html_template")
    sample: Dict[str, Any] = {"kind": kind, "title": title, "body": body, "html_template": html_t, "format": fmt}

    row, profile = _target(db, org_id, user_id, lock=True)
    samples = profile.get("writing_samples")
    samples = list(samples) if isinstance(samples, list) else []
    if args.get("index") is not None:
        index = _check_index(samples, args)
        _note_before({"index": index, "template": samples[index]})
        samples[index] = sample
        action = "replaced"
    else:
        if len(samples) >= MAX_TEMPLATES:
            raise _Invalid(f"the Intelligence tab holds at most {MAX_TEMPLATES} templates; delete one first")
        _note_before({"template_count": len(samples)})
        samples.append(sample)
        index = len(samples) - 1
        action = "added"
    profile["writing_samples"] = samples
    _save(db, org_id, row, profile)
    view = _templates_view({"writing_samples": samples}, False)
    return {"saved": True, "action": action, "index": index,
            "template": next(t for t in view if t["index"] == index),
            "template_count": len(samples)}


def _delete_template(db: Session, org_id: uuid.UUID, user_id: Optional[uuid.UUID], args: dict) -> dict:
    row, profile = _target(db, org_id, user_id, lock=True)
    samples = profile.get("writing_samples")
    samples = list(samples) if isinstance(samples, list) else []
    index = _check_index(samples, args)
    removed = samples.pop(index)
    _note_before({"index": index, "template": removed})
    if samples:
        profile["writing_samples"] = samples
    else:
        profile.pop("writing_samples", None)
    _save(db, org_id, row, profile)
    return {"deleted": True, "removed": {"index": index, "kind": removed.get("kind"), "title": removed.get("title")},
            "template_count": len(samples),
            "note": "Later templates moved up one index."}


_HANDLERS = {
    "get_intelligence_bank": _get_bank,
    "update_intelligence_profile": _update_profile,
    "update_offer_ladder": _update_ladder,
    "save_email_template": _save_template,
    "delete_email_template": _delete_template,
}


def run_intelligence_tool(
    name: str,
    args: Dict[str, Any],
    org_id: uuid.UUID,
    db: Session,
    *,
    user_id: Optional[uuid.UUID] = None,
    auth_ctx: Optional[dict] = None,
) -> dict:
    if name in INTELLIGENCE_WRITE_TOOLS:
        if (auth_ctx or {}).get("owner_proxy"):
            return _err("forbidden", "Intelligence writes cannot run through owner_query_organization.")
        if not _is_admin(auth_ctx):
            return _err("forbidden", "Only org owners and admins can change the Intelligence tab.")
    try:
        if name == "list_notifications":
            return _result(_list_notifications(db, org_id, args))
        return _result(_HANDLERS[name](db, org_id, user_id, args))
    except _Invalid as exc:
        db.rollback()
        return _err("invalid_input", str(exc))
    except HTTPException as exc:
        db.rollback()
        return _err("invalid_input", str(exc.detail))
    except Exception:
        db.rollback()
        logger.exception("intelligence tool %s failed org=%s", name, org_id)
        return _err("internal_error", "The tool failed; nothing was saved.")

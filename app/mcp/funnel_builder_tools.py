"""MCP tools that let an agent build and repair a funnel: read its setup, get its tracking
snippets, create or change it, replace its steps, and mark test events.

Writes need the funnels:write scope and the org's own funnel-building switch
(Organization.mcp_funnel_build_enabled), separate from scorecard writes. Step and test-event
rules live in app.services.funnel_tracking_rules, shared with the web app.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, Optional

from fastapi import HTTPException
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.mcp.intelligence_tools import _note_before, _tool
from app.services import funnel_tracking_rules as rules

logger = logging.getLogger(__name__)

SEEN_DAYS = 90
MAX_NAME = 200
MAX_DOMAIN = 253

_FUNNEL_ID = {"type": "string", "description": "Funnel UUID (list_funnels)"}

FUNNEL_BUILDER_TOOLS = [
    _tool(
        "get_funnel_setup",
        "One funnel's build state: ordered steps with each one's last event, when step analytics "
        "last reset, stage, test hosts, and the page hosts events came from in the last 90 days "
        "(real vs test). Read this before changing a funnel.",
        {"funnel_id": _FUNNEL_ID},
        ["funnel_id"],
    ),
    _tool(
        "get_funnel_tracking_snippet",
        "Ready-to-paste tracking code for a funnel page. visitor: page views with UTM. video: "
        "plays and watch time. steps: defines sweepStep('event_name'), to call as each question "
        "is completed; it lists the current event names, so get it again after steps change.",
        {
            "funnel_id": _FUNNEL_ID,
            "kind": {"type": "string", "enum": ["visitor", "video", "steps"]},
            "video_selector": {"type": "string", "description": "video only: CSS selector (default: video)"},
            "event_prefix": {"type": "string", "enum": ["video", "vsl"], "description": "video only"},
        },
        ["funnel_id", "kind"],
    ),
    _tool(
        "save_funnel",
        "WRITE. Create a funnel (omit funnel_id; name required) or change one's name, domain, "
        "stage or test hosts. While the stage is staging or development, new events are stored as "
        "test events and leave the numbers; going to production affects new events only. "
        "localhost and private addresses are always test. test_hosts replaces the whole list.",
        {
            "funnel_id": {"type": "string", "description": "Omit to create a funnel"},
            "name": {"type": "string", "maxLength": MAX_NAME},
            "domain": {"type": "string", "maxLength": MAX_DOMAIN},
            "stage": {"type": "string", "enum": list(rules.STAGES)},
            "test_hosts": {
                "type": "array",
                "maxItems": rules.MAX_TEST_HOSTS,
                "items": {"type": "string"},
                "description": "e.g. preview.example.com or *.vercel.app",
            },
        },
    ),
    _tool(
        "replace_funnel_steps",
        "WRITE. Make the funnel's steps exactly this ordered list. Adding, removing, reordering or "
        "renaming an event restarts step analytics from now (or changed_at); label edits don't. "
        "Previews unless apply=true: show the user the preview, including the reset, first. "
        "Old events are kept.",
        {
            "funnel_id": _FUNNEL_ID,
            "steps": {
                "type": "array",
                "minItems": 1,
                "maxItems": rules.MAX_STEPS,
                "items": {
                    "type": "object",
                    "properties": {
                        "event_name": {"type": "string", "description": "Exact event the page sends"},
                        "label": {"type": "string", "description": "Shown name; omit to keep the current one"},
                    },
                    "required": ["event_name"],
                },
            },
            "changed_at": {
                "type": "string",
                "description": "When the page really changed: YYYY-MM-DD or ISO time, org-local, not in the future",
            },
            "apply": {"type": "boolean", "description": "false (default) previews"},
        },
        ["funnel_id", "steps"],
    ),
    _tool(
        "mark_funnel_test_events",
        "WRITE. Hide past test traffic from a funnel's numbers, or bring it back with undo=true. "
        "Pick events by page host, date range, or both. undo with only a date range also brings back "
        "test leads captured then. Hiding never changes past form submissions, so those leads still count; "
        "tell the user. Nothing is deleted. Previews counts per host "
        "and event unless apply=true: show the user the preview first.",
        {
            "funnel_id": _FUNNEL_ID,
            "host": {"type": "string", "description": "Page host, or *.example.com"},
            "start": {"type": "string", "description": "YYYY-MM-DD inclusive, org-local"},
            "end": {"type": "string", "description": "YYYY-MM-DD inclusive, org-local"},
            "undo": {"type": "boolean"},
            "apply": {"type": "boolean", "description": "false (default) previews"},
        },
        ["funnel_id"],
    ),
]
FUNNEL_BUILDER_TOOL_NAMES = {t["name"] for t in FUNNEL_BUILDER_TOOLS}
FUNNEL_BUILDER_WRITE_TOOLS = {"save_funnel", "replace_funnel_steps", "mark_funnel_test_events"}


def _iso(value: Optional[datetime]) -> Optional[str]:
    return f"{value.isoformat()}Z" if value else None


def _flag(args: dict, key: str) -> bool:
    """Only a real JSON true counts: a write must never run on a truthy string like "false"."""
    value = args.get(key)
    if value is None:
        return False
    if not isinstance(value, bool):
        raise ValueError(f"{key} must be true or false")
    return value


def _summary(funnel: Any) -> Dict[str, Any]:
    return {
        "funnel_id": str(funnel.id),
        "name": funnel.name,
        "domain": funnel.domain,
        "stage": funnel.env or "production",
        "test_hosts": funnel.test_hosts or [],
    }


def _setup(db: Session, org_id: uuid.UUID, funnel: Any) -> Dict[str, Any]:
    from app.models.event import Event

    since = datetime.utcnow() - timedelta(days=SEEN_DAYS)
    scope = [Event.org_id == org_id, Event.funnel_id == funnel.id, Event.occurred_at >= since]
    steps = rules.load_steps(db, funnel)
    last = dict(
        db.query(Event.event_name, func.max(Event.occurred_at))
        .filter(*scope, rules.real_events(), Event.event_name.in_([s.event_name for s in steps]))
        .group_by(Event.event_name)
        .all()
    ) if steps else {}
    host = rules.event_host_sql().label("host")
    hosts = (
        db.query(
            host,
            func.count(Event.id),
            func.count(Event.id).filter(Event.is_test.is_(True)),
            func.max(Event.occurred_at),
        )
        .filter(*scope)
        .group_by(host)
        .order_by(func.count(Event.id).desc())
        .limit(20)
        .all()
    )
    return {
        **_summary(funnel),
        "source": funnel.source,
        "counts_new_events": not rules.is_test_stage(funnel),
        "steps_changed_at": _iso(funnel.steps_changed_at),
        "steps": [
            {
                "order": i,
                "event_name": s.event_name,
                "label": s.label,
                "last_event_at": _iso(last.get(s.event_name)),
            }
            for i, s in enumerate(steps, start=1)
        ],
        "hosts_seen": [
            {
                "host": h,
                "events": int(n),
                "test_events": int(t),
                "last_event_at": _iso(at),
                "looks_local": rules.is_local_host(h),
            }
            for h, n, t, at in hosts
        ],
        "seen_days": SEEN_DAYS,
    }


def _save(db: Session, org_id: uuid.UUID, args: dict) -> Dict[str, Any]:
    from app.models.funnel import Funnel

    changes: Dict[str, Any] = {}
    if "name" in args:
        name = str(args["name"] or "").strip()
        if not name or len(name) > MAX_NAME:
            raise ValueError(f"name must be 1 to {MAX_NAME} characters")
        changes["name"] = name
    if "domain" in args:
        domain = str(args["domain"] or "").strip()
        if len(domain) > MAX_DOMAIN:
            raise ValueError(f"domain must be at most {MAX_DOMAIN} characters")
        changes["domain"] = domain or None
    if "stage" in args:
        if args["stage"] not in rules.STAGES:
            raise ValueError(f"stage must be one of: {', '.join(rules.STAGES)}")
        changes["env"] = args["stage"]
    if "test_hosts" in args:
        if not isinstance(args["test_hosts"], list):
            raise ValueError("test_hosts must be a list of hosts")
        changes["test_hosts"] = rules.clean_test_hosts(args["test_hosts"])

    if args.get("funnel_id"):
        if not changes:
            raise ValueError("Give at least one of: name, domain, stage, test_hosts")
        funnel = rules.lock_funnel(db, org_id, uuid.UUID(str(args["funnel_id"])))
        if funnel is None:
            return {"error": "Funnel not found"}
        before = _summary(funnel)
        for field, value in changes.items():
            setattr(funnel, field, value)
        funnel.updated_at = datetime.utcnow()
        created = False
    else:
        if "name" not in changes:
            raise ValueError("name is required to create a funnel")
        funnel = Funnel(org_id=org_id, **changes)
        db.add(funnel)
        before, created = None, True
    db.commit()
    if before is not None:
        _note_before(before)
    out = {"created": created, **_summary(funnel)}
    if rules.is_test_stage(funnel):
        out["warning"] = f"Stage is {funnel.env}: new events and form submissions are stored as test data and don't count."
    return out


def _replace(db: Session, org_id: uuid.UUID, args: dict) -> Dict[str, Any]:
    from app.services.date_window import org_tz

    apply = _flag(args, "apply")
    wanted = rules.clean_steps(args.get("steps"))
    changed_at = rules.parse_changed_at(args.get("changed_at"), org_tz(db, org_id))
    funnel = rules.lock_funnel(db, org_id, uuid.UUID(str(args.get("funnel_id"))))
    if funnel is None:
        return {"error": "Funnel not found"}
    before = {
        "funnel_id": str(funnel.id),
        "steps_changed_at": _iso(funnel.steps_changed_at),
        "steps": [{"event_name": s.event_name, "label": s.label} for s in rules.load_steps(db, funnel)],
    }
    result = rules.replace_steps(db, funnel, wanted, changed_at=changed_at, dry_run=not apply)
    if not apply:
        db.rollback()  # release the row lock
        return {
            "applied": False,
            **result,
            "current_steps": before["steps"],
            "new_steps": [w["event_name"] for w in wanted],
            "counting_from": _iso(changed_at) or ("now, when applied" if result["resets_step_analytics"] else before["steps_changed_at"]),
            "next": "Show this to the user. Call again with apply=true to save it.",
        }
    db.commit()
    _note_before(before)
    out = {"applied": True, **result, "steps_changed_at": _iso(funnel.steps_changed_at)}
    if result["added"] or result["removed"]:
        out["next"] = "Update the page: get_funnel_tracking_snippet kind=steps has the new event names."
    return out


def _mark(db: Session, org_id: uuid.UUID, args: dict) -> Dict[str, Any]:
    from app.api.funnels import _require_org_funnel
    from app.services.date_window import EPOCH, explicit_window, local_day_start_utc, org_tz, parse_ymd

    apply, undo = _flag(args, "apply"), _flag(args, "undo")
    funnel_id = uuid.UUID(str(args.get("funnel_id")))
    _require_org_funnel(db, org_id, funnel_id)
    host = rules.clean_host_pattern(args["host"]) if args.get("host") else None
    for key in ("start", "end"):
        if args.get(key) is not None and not isinstance(args[key], str):
            raise ValueError(f"{key} must be a YYYY-MM-DD string")
    lo = hi = None
    if args.get("end"):
        lo, hi = explicit_window(db, org_id, args.get("start"), args["end"])
        lo = None if lo == EPOCH else lo
    elif args.get("start"):
        lo = local_day_start_utc(parse_ymd(args["start"], "start"), org_tz(db, org_id))
    result = rules.mark_test_events(
        db, org_id, funnel_id, is_test=not undo, apply=apply, host=host, lo=lo, hi=hi
    )
    # Leads don't record their page host, so only a date range can bring them back.
    leads = rules.restore_test_leads(db, org_id, funnel_id, apply=apply, lo=lo, hi=hi) if undo and not host else {}
    more = result["remaining"] or leads.get("remaining_test_leads")
    if apply:
        _note_before({
            "funnel_id": str(funnel_id), "is_test": undo, "events": result["updated"],
            "leads": leads.get("updated_test_leads", 0),
        })
    return {
        "applied": apply,
        "action": "bring back" if undo else "hide as test",
        **result,
        **leads,
        **({} if undo else {"leads_note": "Past form submissions are not changed: those leads still count."}),
        "next": (
            "Show this to the user. Call again with apply=true to save it."
            if not apply
            else ("Call again to finish the rest." if more else "Done.")
        ),
    }


def run_funnel_builder_tool(
    name: str,
    args: dict,
    org_id: uuid.UUID,
    db: Session,
    *,
    user_id: Optional[uuid.UUID] = None,
    auth_ctx: Optional[dict] = None,
) -> dict:
    from app.api.funnels import _require_org_funnel
    from app.mcp.server import _require_funnel_build_access, _text_result
    from app.models.funnel import Funnel
    from app.services.funnel_snippets import build_snippet

    if name in FUNNEL_BUILDER_WRITE_TOOLS:
        denial = _require_funnel_build_access(db, org_id, auth_ctx)
        if denial is not None:
            return denial
    try:
        if name == "save_funnel":
            result = _save(db, org_id, args)
        elif name == "replace_funnel_steps":
            result = _replace(db, org_id, args)
        elif name == "mark_funnel_test_events":
            result = _mark(db, org_id, args)
        else:
            funnel_id = uuid.UUID(str(args.get("funnel_id")))
            _require_org_funnel(db, org_id, funnel_id)
            funnel = db.query(Funnel).filter(Funnel.id == funnel_id, Funnel.org_id == org_id).first()
            if name == "get_funnel_setup":
                result = _setup(db, org_id, funnel)
            else:
                result = build_snippet(
                    str(args.get("kind")),
                    funnel.id,
                    rules.load_steps(db, funnel),
                    video_selector=args.get("video_selector"),
                    event_prefix=args.get("event_prefix"),
                )
    except HTTPException as exc:
        db.rollback()
        return _text_result({"error": exc.detail})
    except (ValueError, TypeError) as exc:
        db.rollback()
        message = str(exc)
        if "hexadecimal UUID" in message:
            message = "funnel_id must be a funnel UUID from list_funnels"
        return _text_result({"error": "invalid_input", "message": message})
    if name in FUNNEL_BUILDER_WRITE_TOOLS and not result.get("error"):
        logger.info("mcp funnel build tool=%s org=%s user=%s funnel=%s", name, org_id, user_id, args.get("funnel_id"))
    return _text_result(result)

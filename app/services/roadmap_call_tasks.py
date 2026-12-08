"""Turn a Fathom call's takeaways into draft tasks on the client's roadmap.

When a call with a client in Sweep's pipeline is analysed, its next steps and priorities
become draft tasks in the week of the call on the roadmap of the org that client runs
(linked by email, see client_org_link). Drafts are hidden from the client until the
coach approves them, since the text is AI-written (human approval before anything
AI-written reaches a client).

Idempotent: each task carries origin_ref "call:<insight id>:<n>", unique per roadmap, so
re-running a call's analysis doesn't add it twice. Calls outside the program's dates, or
flagged low-signal, add nothing.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List

from sqlalchemy.orm import Session

from app.models.client import Client
from app.models.client_call_insight import ClientCallInsight
from app.models.client_roadmap import MAX_TASKS_PER_WEEK, TASK_SOURCE_CALL, ClientRoadmapTask
from app.models.fathom_call_record import FathomCallRecord

_log = logging.getLogger(__name__)

MAX_NEXT_STEPS = 6
MAX_PRIORITIES = 3


def _call_items(insight: Dict[str, Any]) -> List[Dict[str, str]]:
    """Next steps first (concrete actions), then the top priorities."""
    items: List[Dict[str, str]] = []
    for i, ns in enumerate((insight.get("next_steps") or [])[:MAX_NEXT_STEPS]):
        if not isinstance(ns, dict):
            continue
        title = str(ns.get("title") or "").strip()
        if title:
            items.append({"ref": f"ns{i}", "title": title, "detail": str(ns.get("detail") or "").strip()})
    for i, p in enumerate((insight.get("priorities") or [])[:MAX_PRIORITIES]):
        text = str(p or "").strip()
        if text:
            items.append({"ref": f"pr{i}", "title": text, "detail": "Priority from the call."})
    return items


def draft_tasks_from_call_insight(db: Session, insight_row: ClientCallInsight) -> int:
    """Add the call's takeaways as draft tasks on the linked org's roadmap. Returns how
    many were added. Caller commits."""
    from app.services.client_org_link import linked_org_for_client
    from app.services.client_roadmap import monday_of
    from app.services.client_roadmap_view import get_roadmap, roadmap_span
    from app.services.date_window import org_tz

    insight = insight_row.insight_json or {}
    if insight_row.status != "complete" or insight.get("low_signal"):
        return 0
    client = db.query(Client).filter(Client.id == insight_row.client_id, Client.org_id == insight_row.org_id).first()
    org = linked_org_for_client(db, client) if client else None
    if org is None:
        return 0
    roadmap = get_roadmap(db, org.id, published_only=False)
    if roadmap is None:
        return 0

    rec = None
    if insight_row.fathom_call_record_id:
        rec = (
            db.query(FathomCallRecord)
            .filter(FathomCallRecord.id == insight_row.fathom_call_record_id, FathomCallRecord.org_id == insight_row.org_id)
            .first()
        )
    when = (rec.meeting_at if rec and rec.meeting_at else insight_row.computed_at) or datetime.now(timezone.utc)
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    call_day = when.astimezone(org_tz(db, org.id)).date()
    start, end, _n = roadmap_span(db, roadmap)
    if not (start <= call_day <= end):
        return 0
    week = monday_of(call_day)

    items = _call_items(insight)
    if not items:
        return 0
    prefix = f"call:{insight_row.id}:"
    existing = {
        ref
        for (ref,) in db.query(ClientRoadmapTask.origin_ref).filter(
            ClientRoadmapTask.roadmap_id == roadmap.id,
            ClientRoadmapTask.org_id == org.id,
            ClientRoadmapTask.origin_ref.like(prefix + "%"),
        )
    }
    in_week = (
        db.query(ClientRoadmapTask)
        .filter(ClientRoadmapTask.roadmap_id == roadmap.id, ClientRoadmapTask.org_id == org.id, ClientRoadmapTask.week_start == week)
        .count()
    )
    room = max(0, MAX_TASKS_PER_WEEK - in_week)
    label = f"{call_day:%b} {call_day.day}"
    added = 0
    for order, it in enumerate(items):
        ref = prefix + it["ref"]
        if ref in existing or added >= room:
            continue
        detail = f"From your call on {label}." + (f" {it['detail']}" if it["detail"] else "")
        db.add(
            ClientRoadmapTask(
                id=uuid.uuid4(),
                roadmap_id=roadmap.id,
                org_id=org.id,
                week_start=week,
                title=it["title"][:200],
                description=detail[:2000],
                due_date=None,
                sort_order=1000 + order,  # after the week's planned tasks
                source=TASK_SOURCE_CALL,
                pending_approval=True,
                origin_ref=ref,
            )
        )
        added += 1
    if added:
        _log.info("call takeaways -> roadmap org=%s week=%s drafts=%s insight=%s", org.id, week, added, insight_row.id)
    return added

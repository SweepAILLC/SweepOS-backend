"""The two rules that protect funnel numbers, in one place so no screen has its own version.

1. Test traffic is hidden, never deleted. Every event is marked at ingest (`Event.is_test`)
   when its page is local, on the funnel's own test-host list, or the funnel's stage is
   staging/development. Every funnel number filters with `real_events()`. A client created
   by a test form submission carries `TEST_LEAD_KEY` and is left out the same way.
2. Changing the steps restarts step analytics. `Funnel.steps_changed_at` is set by
   `record_step_change` (all step edits, web app and MCP, go through it) and readers of step
   counts start at `steps_window_start()`. Raw events are kept, so moving the date back
   recovers the counts.
"""
from __future__ import annotations

import ipaddress
import re
import uuid
from collections import defaultdict, deque
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import urlsplit

from sqlalchemy import asc, cast, func, or_, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Session

from app.models.client import Client
from app.models.event import Event
from app.models.funnel import Funnel, FunnelStep

STAGES = ("production", "staging", "development")
TEST_STAGES = frozenset({"staging", "development"})

MAX_TEST_HOSTS = 20
MAX_STEPS = 50
MAX_EVENT_NAME = 100  # same cap as EventIn: a longer name could never receive an event
MAX_LABEL = 200

# Set by the server on every event; a value sent by the page is overwritten.
PAGE_HOST_KEY = "page_host"
# On clients.meta.prospect: only a test form submission created this client (see funnel_leads).
TEST_LEAD_KEY = "test_lead"
# On a real client's meta.prospect: the last test submission that matched them. Used only to
# recognise later steps of that same test.
TEST_CAPTURE_KEY = "test_capture"
# What a test submission may still put on a real client: form answers, never how they came in.
ANSWER_KEYS = ("quiz_answers", "opt_in_data", "funnel_step_reached")
_HOST_RE = re.compile(r"^(?=.{1,253}$)[a-z0-9_]([a-z0-9_-]*[a-z0-9_])?(\.[a-z0-9_]([a-z0-9_-]*[a-z0-9_])?)*$")


# ---------------------------------------------------------------- test events
def real_events():
    """SQLAlchemy filter: leave test events out (NULL and false both count as real)."""
    return Event.is_test.isnot(True)


def page_host(value: Any) -> Optional[str]:
    """Lower-case host of a URL, `host:port` or bare host; None when there isn't one."""
    if not isinstance(value, str):
        return None
    raw = value.strip()
    if not raw or len(raw) > 4000 or raw.lower() == "null":
        return None
    try:
        host = urlsplit(raw if "://" in raw else f"//{raw}").hostname
    except ValueError:
        return None
    return (host or "").rstrip(".").lower() or None


def is_local_host(host: Optional[str]) -> bool:
    """localhost, a .localhost/.local name, or a loopback/private/link-local address."""
    if not host:
        return False
    if host == "localhost" or host.endswith((".localhost", ".local")):
        return True
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return False
    return ip.is_loopback or ip.is_private or ip.is_link_local or ip.is_unspecified


def host_matches(host: Optional[str], pattern: str) -> bool:
    """Exact host, or any subdomain for a `*.example.com` pattern."""
    if not host:
        return False
    if pattern.startswith("*."):
        return host.endswith(pattern[1:])
    return host == pattern


def clean_host_pattern(value: Any) -> str:
    """A normalized host or `*.` wildcard from user input (URLs and ports accepted)."""
    raw = str(value or "").strip()
    wildcard = raw.startswith("*.")
    host = page_host(raw[2:] if wildcard else raw)
    is_ip = False
    if host:
        try:
            ipaddress.ip_address(host)
            is_ip = True
        except ValueError:
            pass
    if not host or not (is_ip or _HOST_RE.match(host)):
        raise ValueError(f"'{raw[:100]}' is not a valid host. Use a host such as preview.example.com or *.example.com")
    if wildcard and (is_ip or "." not in host):
        raise ValueError(f"'{raw[:100]}' is too broad. Use a wildcard such as *.example.com")
    return f"*.{host}" if wildcard else host


def clean_test_hosts(values: Optional[Iterable[Any]]) -> List[str]:
    out: List[str] = []
    for value in values or []:
        host = clean_host_pattern(value)
        if host not in out:
            out.append(host)
    if len(out) > MAX_TEST_HOSTS:
        raise ValueError(f"At most {MAX_TEST_HOSTS} test hosts")
    return out


def event_host(metadata: Any, origin: Optional[str]) -> Optional[str]:
    """Where the event came from: the page address it sent, else the browser's Origin."""
    sent = metadata.get("page_url") if isinstance(metadata, dict) else None
    return page_host(sent) or page_host(origin)


def is_test_stage(funnel: Any) -> bool:
    return (getattr(funnel, "env", None) or "").strip().lower() in TEST_STAGES


def is_test_event(funnel: Any, host: Optional[str]) -> bool:
    if is_test_stage(funnel):
        return True
    if is_local_host(host):
        return True
    return any(host_matches(host, p) for p in (getattr(funnel, "test_hosts", None) or []) if isinstance(p, str))


def event_host_sql():
    """Host of a stored event: what ingest recorded, else parsed from page_url (older events)."""
    meta = cast(Event.event_metadata, JSONB)
    parsed = func.substring(meta["page_url"].astext, r"^[A-Za-z][A-Za-z0-9+.-]*://(?:[^/?#@]*@)?(\[[^\]]+\]|[^/:?#]+)")
    return func.coalesce(meta[PAGE_HOST_KEY].astext, func.lower(func.rtrim(func.btrim(parsed, "[]"), ".")))


def _host_filter(pattern: str):
    host = event_host_sql()
    if pattern.startswith("*."):
        return host.endswith(pattern[1:], autoescape=True)
    return host == pattern


def hidden_test_event_count(db: Session, org_id: uuid.UUID, funnel_id: uuid.UUID, lo: datetime, hi: datetime) -> int:
    return int(
        db.query(func.count(Event.id))
        .filter(
            Event.org_id == org_id,
            Event.funnel_id == funnel_id,
            Event.is_test.is_(True),
            Event.occurred_at >= lo,
            Event.occurred_at < hi,
        )
        .scalar()
        or 0
    )


MARK_BATCH = 1000
MARK_MAX_PER_CALL = 50_000


def mark_test_events(
    db: Session,
    org_id: uuid.UUID,
    funnel_id: uuid.UUID,
    *,
    is_test: bool,
    apply: bool,
    host: Optional[str] = None,
    lo: Optional[datetime] = None,
    hi: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Preview, or apply in batches, the test marker on past events of one funnel.

    Only events whose marker would change are counted. Each batch commits, so a large
    cleanup never holds a long lock; `remaining` > 0 means call again to finish.
    """
    if not host and lo is None and hi is None:
        raise ValueError("Give a host, a date range, or both")
    where = [Event.org_id == org_id, Event.funnel_id == funnel_id]
    where.append(Event.is_test.isnot(True) if is_test else Event.is_test.is_(True))
    if host:
        where.append(_host_filter(host))
    if lo is not None:
        where.append(Event.occurred_at >= lo)
    if hi is not None:
        where.append(Event.occurred_at < hi)

    host_col = event_host_sql().label("host")
    groups = (
        db.query(host_col, Event.event_name, func.count(Event.id), func.min(Event.occurred_at), func.max(Event.occurred_at))
        .filter(*where)
        .group_by(host_col, Event.event_name)
        .order_by(func.count(Event.id).desc())
        .limit(100)
        .all()
    )
    total = int(db.query(func.count(Event.id)).filter(*where).scalar() or 0)
    result: Dict[str, Any] = {
        "matching_events": total,
        "groups": [
            {
                "host": h,
                "event_name": name,
                "events": int(n),
                "first_at": first.isoformat() if first else None,
                "last_at": last.isoformat() if last else None,
            }
            for h, name, n, first, last in groups
        ],
        "updated": 0,
        "remaining": total,
    }
    if not apply:
        return result

    updated = 0
    while updated < MARK_MAX_PER_CALL:
        ids = [row[0] for row in db.query(Event.id).filter(*where).limit(MARK_BATCH).all()]
        if not ids:
            break
        db.execute(
            update(Event)
            .where(Event.org_id == org_id, Event.id.in_(ids))
            .values(is_test=is_test)
            .execution_options(synchronize_session=False)
        )
        db.commit()
        updated += len(ids)
    result["updated"] = updated
    result["remaining"] = int(db.query(func.count(Event.id)).filter(*where).scalar() or 0)
    return result


def restore_test_leads(
    db: Session,
    org_id: uuid.UUID,
    funnel_id: uuid.UUID,
    *,
    apply: bool,
    lo: Optional[datetime] = None,
    hi: Optional[datetime] = None,
) -> Dict[str, int]:
    """Count the funnel's test leads captured in [lo, hi) as real ones, e.g. after a live
    funnel was left in a test stage. Preview unless `apply`; at most MARK_BATCH a call."""
    prospect = Client.meta["prospect"]
    where = [
        Client.org_id == org_id,
        prospect[TEST_LEAD_KEY].as_string() == "true",
        prospect["funnel_id"].as_string() == str(funnel_id),
    ]
    if lo is not None:
        where.append(Client.created_at >= lo)
    if hi is not None:
        where.append(Client.created_at < hi)
    total = int(db.query(func.count(Client.id)).filter(*where).scalar() or 0)
    updated = 0
    if apply:
        for client in db.query(Client).filter(*where).order_by(Client.created_at.asc()).limit(MARK_BATCH).all():
            kept = {k: v for k, v in client.meta["prospect"].items() if k != TEST_LEAD_KEY}
            client.meta = {**client.meta, "prospect": kept}
            updated += 1
        db.commit()
    return {"matching_test_leads": total, "updated_test_leads": updated, "remaining_test_leads": total - updated}


# ---------------------------------------------------------------- step reset date
def steps_window_start(funnel: Any, start: datetime) -> datetime:
    """Where step counts begin: the later of the range start and the last step change."""
    changed = getattr(funnel, "steps_changed_at", None)
    return max(start, changed) if changed else start


def steps_note(funnel: Any, lo: datetime, hi: datetime, tz) -> Tuple[Optional[str], bool]:
    """(message, range is entirely before the change) for step counts over [lo, hi)."""
    changed = getattr(funnel, "steps_changed_at", None)
    if not changed or changed <= lo:
        return None, False
    local = changed.replace(tzinfo=timezone.utc).astimezone(tz)
    day = f"{local:%b} {local.day}"
    if local.year != datetime.now(tz).year:
        day = f"{day}, {local.year}"
    if changed >= hi:
        return f"Steps changed {day}. This range is before the change, so there are no counts for the current steps.", True
    return f"Steps changed {day}. Counting from then.", False


def lock_funnel(db: Session, org_id: uuid.UUID, funnel_id: uuid.UUID) -> Optional[Funnel]:
    """The org's funnel, row-locked so two step edits can't interleave."""
    return (
        db.query(Funnel).filter(Funnel.id == funnel_id, Funnel.org_id == org_id).with_for_update().first()
    )


def load_steps(db: Session, funnel: Funnel) -> List[FunnelStep]:
    return (
        db.query(FunnelStep)
        .filter(FunnelStep.funnel_id == funnel.id, FunnelStep.org_id == funnel.org_id)
        .order_by(asc(FunnelStep.step_order), asc(FunnelStep.created_at), asc(FunnelStep.id))
        .all()
    )


def step_signature(steps: Sequence[Any]) -> List[str]:
    """What step counts depend on: the ordered event names. Labels are cosmetic."""
    return [s.event_name for s in steps]


def _change_resets(db: Session, funnel: Funnel, before: List[str]) -> bool:
    """Whether changing the `before` list needs a reset date: only if there is something to separate.

    A funnel still being set up has no events for its steps, so building it isn't a reset.
    """
    if funnel.steps_changed_at:
        return True
    if not before:
        return False
    return (
        db.query(Event.id)
        .filter(Event.org_id == funnel.org_id, Event.funnel_id == funnel.id, Event.event_name.in_(before))
        .first()
        is not None
    )


def record_step_change(
    db: Session, funnel: Funnel, before: List[str], changed_at: Optional[datetime] = None
) -> bool:
    """Set the reset date if the step list differs from `before`. Flushes; caller commits.

    Steps that never received an event are not a change: see `_change_resets`.
    """
    db.flush()
    changed = step_signature(load_steps(db, funnel)) != before
    if changed_at is not None:
        funnel.steps_changed_at = changed_at
    elif changed and _change_resets(db, funnel, before):
        funnel.steps_changed_at = datetime.utcnow()
    return changed


def parse_changed_at(value: Any, tz) -> Optional[datetime]:
    """YYYY-MM-DD (org-local midnight) or an ISO time (org-local unless it has an offset)."""
    if value in (None, ""):
        return None
    raw = str(value).strip()
    try:
        if len(raw) == 10:
            d = date.fromisoformat(raw)
            parsed = datetime(d.year, d.month, d.day, tzinfo=tz)
        else:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=tz)
        out = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    except (ValueError, OverflowError):
        raise ValueError("changed_at must be YYYY-MM-DD or an ISO 8601 time")
    if out > datetime.utcnow() + timedelta(minutes=1):
        raise ValueError("changed_at can't be in the future")
    return out


def clean_steps(raw: Any) -> List[Dict[str, Optional[str]]]:
    if not isinstance(raw, list) or not raw:
        raise ValueError("steps must be the complete list, with at least one step")
    if len(raw) > MAX_STEPS:
        raise ValueError(f"At most {MAX_STEPS} steps")
    out: List[Dict[str, Optional[str]]] = []
    seen: set = set()
    for i, item in enumerate(raw, start=1):
        if not isinstance(item, dict):
            raise ValueError(f"step {i} must be an object with event_name and label")
        name = str(item.get("event_name") or "").strip()
        label = str(item.get("label") or "").strip() or None
        if not name or len(name) > MAX_EVENT_NAME:
            raise ValueError(f"step {i}: event_name must be 1 to {MAX_EVENT_NAME} characters")
        if label and len(label) > MAX_LABEL:
            raise ValueError(f"step {i}: label must be at most {MAX_LABEL} characters")
        if name in seen:
            raise ValueError(f"step {i}: event_name '{name}' is used twice; each step needs its own")
        seen.add(name)
        # No "label" key means keep the current label; an empty one clears it.
        out.append({"event_name": name, "label": label, "keep_label": "label" not in item})
    return out


def replace_steps(
    db: Session,
    funnel: Funnel,
    wanted: List[Dict[str, Any]],
    *,
    changed_at: Optional[datetime] = None,
    dry_run: bool = False,
) -> Dict[str, Any]:
    """Make the funnel's steps exactly `wanted`, in order. One edit, at most one reset.

    Steps whose event name stays keep their row. Doesn't commit. Call with a locked funnel.
    """
    current = load_steps(db, funnel)
    before = step_signature(current)
    names = [w["event_name"] for w in wanted]
    pool: Dict[str, deque] = defaultdict(deque)
    for step in current:
        pool[step.event_name].append(step)
    kept = [pool[w["event_name"]].popleft() if pool[w["event_name"]] else None for w in wanted]
    removed = [s for left in pool.values() for s in left]

    relabeled = [
        w["event_name"] for w, s in zip(wanted, kept) if s and not w["keep_label"] and (s.label or None) != w["label"]
    ]
    resets = changed_at is not None or (names != before and _change_resets(db, funnel, before))
    result = {
        "changed": names != before or bool(relabeled),
        "resets_step_analytics": resets,
        "added": [w["event_name"] for w, s in zip(wanted, kept) if s is None],
        "removed": [s.event_name for s in removed],
        "relabeled": relabeled,
        "reordered": names != before and sorted(names) == sorted(before),
    }
    if dry_run:
        return result

    now = datetime.utcnow()
    for step in removed:
        db.delete(step)
    for order, (w, step) in enumerate(zip(wanted, kept), start=1):
        if step is None:
            db.add(
                FunnelStep(
                    org_id=funnel.org_id,
                    funnel_id=funnel.id,
                    step_order=order,
                    event_name=w["event_name"],
                    label=w["label"],
                )
            )
            continue
        label = step.label if w["keep_label"] else w["label"]
        if step.step_order != order or step.label != label:
            step.step_order, step.label, step.updated_at = order, label, now
    record_step_change(db, funnel, before, changed_at)
    return result

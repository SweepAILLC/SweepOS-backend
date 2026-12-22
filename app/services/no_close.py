"""No close: a sales call ended without a sale.

The lead moves to the No Close column, which has no follow-up clock, and the card keeps a
"no_close" mark so the tag still shows if it is later moved back to an earlier lead
column. Two sources mark it:

- the Close Survey, when the closer answers "No close" (the survey moves the lead to
  No Close itself; this adds the mark);
- call analysis, when the AI reads a sales call as ended "not_closed".

The mark lives in client.meta["no_close"] ({"at", "source", "call_id"}). The tag shows
only while the client is still a lead: once they close (Active) or the card is moved to
Offboarding/Dead, it drops off on its own, and a close clears the mark.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from app.models.client import Client, LifecycleState

logger = logging.getLogger(__name__)

NO_CLOSE_TAG = "no_close"
META_KEY = "no_close"
SALES_CALL_TYPES = frozenset({"sales_call", "sales_follow_up"})
# Lead stages the tag shows in. No Close is left out: the column already says it.
TAG_LIFECYCLES = frozenset({"cold_lead", "engaged", "booked", "no_show"})
# Stages a call analysis may mark. No Close is included so a newer call re-stamps the mark.
# A sales call starting within this long of a no-close is the call that was reported on
# (recordings can start a few minutes off the booked time), not a new booking.
SAME_CALL_GRACE = timedelta(minutes=30)
MARKABLE_LIFECYCLES = TAG_LIFECYCLES | {"no_close"}
# Stages a call analysis may move to No Close. Engaged is left out (a stale read must not
# pull a lead back after someone moved it on); Active/Offboarding (closed) and Dead (set by
# hand) are never moved by an AI read.
AI_MOVABLE_LIFECYCLES = frozenset({"cold_lead", "booked", "no_show"})


def _lifecycle(client: Client) -> str:
    ls = client.lifecycle_state
    return str(getattr(ls, "value", ls) or "").lower().strip()


def no_close_mark(client: Client) -> Optional[Dict[str, Any]]:
    meta = client.meta if isinstance(client.meta, dict) else {}
    mark = meta.get(META_KEY)
    return mark if isinstance(mark, dict) else None


def shows_no_close_tag(client: Client) -> bool:
    return no_close_mark(client) is not None and _lifecycle(client) in TAG_LIFECYCLES


def _set_meta(client: Client, meta: Dict[str, Any]) -> None:
    client.meta = meta
    try:
        flag_modified(client, "meta")
    except Exception:
        pass


def _stamp(client: Client, *, source: str, call_id: Optional[str], when: datetime) -> None:
    meta = dict(client.meta) if isinstance(client.meta, dict) else {}
    meta[META_KEY] = {"at": when.isoformat(), "source": source, "call_id": call_id}
    _set_meta(client, meta)


def clear_no_close(client: Client) -> bool:
    """The lead closed: drop the mark. True when there was one."""
    if no_close_mark(client) is None:
        return False
    meta = dict(client.meta)
    meta.pop(META_KEY, None)
    _set_meta(client, meta)
    return True


def mark_from_close_survey(client: Client, *, now: Optional[datetime] = None) -> None:
    """Closer answered "No close". The survey moves the lead to No Close itself."""
    _stamp(client, source="close_survey", call_id=None, when=now or datetime.now(timezone.utc))


def _utc(dt: datetime) -> datetime:
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def mark_from_call_insight(
    db: Session,
    client: Client,
    insight_json: Any,
    *,
    call_id: str,
    meeting_at: Optional[datetime],
    now: Optional[datetime] = None,
) -> bool:
    """
    A sales call the AI read as "not_closed": mark the card and move the lead to No Close.

    Each call marks once (re-analysis does not move the card again), a call older than the
    one already marked is ignored, and the lead is not moved when they have paid, are no
    longer a lead, or have another sales call booked. Returns True when the card was
    marked. The caller commits.
    """
    dc = insight_json.get("deal_context") if isinstance(insight_json, dict) else None
    if not isinstance(dc, dict):
        return False
    if str(dc.get("call_type") or "") not in SALES_CALL_TYPES or str(dc.get("outcome") or "") != "not_closed":
        return False
    mark = no_close_mark(client)
    if mark and mark.get("call_id") == call_id:
        return False
    if mark and meeting_at is not None:
        try:
            if _utc(meeting_at) <= _utc(datetime.fromisoformat(str(mark.get("at")))):
                return False
        except (TypeError, ValueError):
            pass
    lifecycle = _lifecycle(client)
    if lifecycle not in MARKABLE_LIFECYCLES:
        return False  # closed, offboarding or dead: a stale read must not reopen the deal

    from app.services.client_automation import (
        _has_upcoming_sales_call,
        client_has_recorded_payment,
        enter_lead_stage,
    )

    if client_has_recorded_payment(db, client.org_id, client.id):
        return False
    marked_at = _utc(meeting_at or now or datetime.now(timezone.utc))
    _stamp(client, source="call_insight", call_id=call_id, when=marked_at)
    # The analysed call itself can still be inside its slot (it ended early, the analysis
    # was quick); only a call starting after it counts as the next booking.
    if lifecycle in AI_MOVABLE_LIFECYCLES and not _has_upcoming_sales_call(
        db, client.org_id, client.id, starts_after=marked_at + SAME_CALL_GRACE
    ):
        enter_lead_stage(client, LifecycleState.NO_CLOSE)
        logger.info("no_close client=%s moved %s -> no_close (call analysis)", client.id, lifecycle)
    return True

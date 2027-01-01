"""Combine duplicate client cards into one.

Used by the board's merge (POST /clients/merge) and by linking an Instagram conversation to
an existing card while folding in the card the conversation had before.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import List, Optional
from uuid import UUID

from sqlalchemy import Text, cast
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from app.models.client import CREDIT_META, LINKS_META, MERGED_META, Client, LifecycleState, changes_link_records
from app.models.client_checkin import ClientCheckIn
from app.models.event import Event
from app.models.fathom_call_record import FathomCallRecord
from app.models.funnel import Funnel
from app.models.funnel_lead_notification import FunnelLeadNotification
from app.models.instagram_conversation import InstagramConversation
from app.models.manual_payment import ManualPayment
from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
from app.models.recommendation import Recommendation
from app.models.sales_activity_event import SalesActivityEvent
from app.models.sales_call_form import SalesCallForm
from app.models.sales_credit_change import SalesCreditChange
from app.models.stripe_payment import StripePayment
from app.models.stripe_subscription import StripeSubscription
from app.models.stripe_treasury_transaction import StripeTreasuryTransaction
from app.models.whop_payment import WhopPayment

from app.services.funnel_tracking_rules import ANSWER_KEYS, TEST_LEAD_KEY
from app.services.instagram_dm_assignment import is_pre_booking

LOG = logging.getLogger(__name__)

# The merged card takes the furthest stage any of the cards reached.
STATE_PRIORITY = {
    LifecycleState.ACTIVE: 7,
    LifecycleState.OFFBOARDING: 6,
    LifecycleState.BOOKED: 5,
    LifecycleState.NO_SHOW: 4,
    LifecycleState.NO_CLOSE: 4,
    LifecycleState.ENGAGED: 3,
    LifecycleState.COLD_LEAD: 2,
    LifecycleState.DEAD: 1,
}

# Rows that move to the kept card; anything not listed is dropped or detached with the old card.
MOVED_MODELS = (
    StripePayment,
    StripeSubscription,
    Event,
    Funnel,
    FunnelLeadNotification,
    Recommendation,
    ManualPayment,
    WhopPayment,
    ClientCheckIn,
    StripeTreasuryTransaction,
    FathomCallRecord,
    InstagramConversation,
    SalesActivityEvent,
    SalesCallForm,
    SalesCreditChange,
)


# Client.meta keys that belong to the card's current stage (see client_automation).
LIFECYCLE_KEYS = ("lifecycle_manual_at", "lifecycle_manual_stage", "lifecycle_terminal_at")
FOLLOW_UP_KEYS = ("follow_up_due_at", "follow_up_anchor_at")
# Stages with a follow-up window; the others ignore those keys.
FOLLOW_UP_STAGES = (LifecycleState.COLD_LEAD, LifecycleState.ENGAGED, LifecycleState.NO_SHOW)

# On meta.prospect, set by funnel capture for a form that was started but not submitted.
OPT_IN_PENDING_KEY = "opt_in_pending"
PARTIAL_PENDING_KEY = "partial_pending"


def _blank(value: object) -> bool:
    return not value or not str(value).strip()


def _meta(client: Client) -> dict:
    return dict(client.meta) if isinstance(client.meta, dict) else {}


def _utc(value: Optional[datetime]) -> Optional[datetime]:
    if value is None:
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _came_in_at(client: Client) -> datetime:
    return _utc(client.opted_in_at) or _utc(client.created_at) or datetime.now(timezone.utc)


def _never_submitted(client: Client) -> bool:
    """An abandoned form: captured, but not an opt-in."""
    return (_meta(client).get("prospect") or {}).get(OPT_IN_PENDING_KEY) is True


def _is_test_lead(client: Client) -> bool:
    return (_meta(client).get("prospect") or {}).get(TEST_LEAD_KEY) is True


def _merge_origin(keep: Client, to_remove: List[Client]) -> None:
    """Keep how and when the person first came in: channel and opt-in time from the earliest
    card that was a paid lead, funnel from the earliest such card that has one. An abandoned
    form counts only when no card holds a real opt-in, and a test submission only when every
    card is one; next to a real card it gives nothing but its answers. Form answers are joined, with the
    first card's answers winning."""
    cards = [keep] + to_remove
    # Cards that say how a real person came in; test submissions only if that is all there is.
    origins = [c for c in cards if not _is_test_lead(c)] or cards
    tracked = [c for c in origins if c.source_channel == "paid" or c.source_funnel_id]
    tracked = sorted([c for c in tracked if not _never_submitted(c)] or tracked, key=_came_in_at)
    first = tracked[0] if tracked else (keep if keep in origins else min(origins, key=_came_in_at))
    if tracked:
        funnel_id = next((c.source_funnel_id for c in tracked if c.source_funnel_id), None)
        # Without its own opt-in time a lead is dated by its card, and that date can change below.
        opted = first.opted_in_at or (None if _never_submitted(first) else _utc(first.created_at))
        keep.source_channel, keep.source_funnel_id, keep.opted_in_at = first.source_channel, funnel_id, opted
    elif first is not keep:
        keep.source_channel, keep.source_funnel_id, keep.opted_in_at = first.source_channel, None, first.opted_in_at
    elif keep.opted_in_at is None:
        keep.opted_in_at = min((c.opted_in_at for c in origins if c.opted_in_at), default=None)
    created = [c.created_at for c in origins if c.created_at]
    if created:
        keep.created_at = min(created)

    prospect: dict = {}
    for c in [first] + [c for c in cards if c is not first]:
        for key, value in (_meta(c).get("prospect") or {}).items():
            if c is not first and key in (OPT_IN_PENDING_KEY, PARTIAL_PENDING_KEY, TEST_LEAD_KEY):
                continue  # The first card says whether this was a real opt-in.
            if c not in origins and key not in ANSWER_KEYS:
                continue  # Which funnel and ad a tester used says nothing about a real person.
            have = prospect.get(key)
            if isinstance(have, dict) and isinstance(value, dict):
                prospect[key] = {**value, **have}
            elif have in (None, "", {}):
                prospect[key] = value
    meta = _meta(keep)
    meta.pop("prospect", None)  # The kept card may be the test one: only what was joined stays.
    if prospect:
        meta["prospect"] = prospect
    for c in to_remove:
        other = _meta(c)
        if other.get("ghl_contact_id") and not meta.get("ghl_contact_id"):
            meta["ghl_contact_id"] = other["ghl_contact_id"]
        if isinstance(other.get("post_sales"), dict):
            meta["post_sales"] = {**other["post_sales"], **(meta.get("post_sales") or {})}
    keep.meta = meta or None
    flag_modified(keep, "meta")


def _follow_up_source(best: Client, cards: List[Client]) -> Client:
    """The card whose follow-up window the combined card keeps: the latest one among the cards
    in the stage it takes. A later date set on another card counts when those have none."""
    from app.services.client_automation import get_follow_up_due_at

    if best.lifecycle_state not in FOLLOW_UP_STAGES:
        return best

    def due(c: Client) -> datetime:
        return get_follow_up_due_at(c) or datetime.min

    source = max((c for c in cards if c.lifecycle_state == best.lifecycle_state), key=due)
    if not _meta(source).get("follow_up_due_at"):
        source = max([source] + [c for c in cards if _meta(c).get("follow_up_due_at")], key=due)
    return source


def lost_to_another_change(error: DBAPIError) -> bool:
    """The write collided with another change to the same cards (a deadlock or a conflicting
    row), so trying again can work. Anything else is a real failure."""
    return isinstance(error, IntegrityError) or getattr(error.orig, "pgcode", None) == "40P01"


def _move_setter_claims(db: Session, org_id: UUID, keep_id: UUID, remove_ids: List[UUID]) -> None:
    """Point end-of-day booking claims for a removed card at the kept one."""
    removed = {str(i) for i in remove_ids}
    column = OrgKpiDailyEntry.setter_booked_client_ids
    for rid in removed:
        rows = db.query(OrgKpiDailyEntry).filter(
            OrgKpiDailyEntry.org_id == org_id, column.isnot(None), cast(column, Text).contains(rid)
        )
        for row in rows.all():
            ids = [str(keep_id) if str(i) in removed else str(i) for i in row.setter_booked_client_ids or []]
            row.setter_booked_client_ids = list(dict.fromkeys(ids))


def merge_into(db: Session, org_id: UUID, keep: Client, to_remove: List[Client]) -> None:
    """Fold to_remove into keep and delete them. The caller has checked that every card belongs
    to org_id, and commits (then calls after_merge)."""
    from app.api.clients.helpers import merge_client_meta_from_duplicates
    from app.services.call_insight_service import (
        reconcile_call_insights_for_client_merge,
        refresh_insight_summary_from_latest_stored_insight,
    )
    from app.services.client_automation import get_follow_up_due_at
    from app.services.client_delete_service import purge_client_dependencies
    from app.services.instagram_dm_pipeline import CHAT_CARD_META

    keep_id = keep.id
    remove_ids = [c.id for c in to_remove]

    kept_stage = None if is_pre_booking(keep) else keep.lifecycle_state.value
    best = max([keep] + to_remove, key=lambda c: STATE_PRIORITY.get(c.lifecycle_state, 0))
    # The stage comes with its timing: a recent move by hand stays protected from automation,
    # and an old follow-up date does not expire a newer stage.
    window = _follow_up_source(best, [keep] + to_remove)
    window_ends = get_follow_up_due_at(window)
    timing = {k: v for k, v in _meta(best).items() if k in LIFECYCLE_KEYS}
    timing.update({k: v for k, v in _meta(window).items() if k in FOLLOW_UP_KEYS})
    rest = {k: v for k, v in _meta(keep).items() if k not in LIFECYCLE_KEYS + FOLLOW_UP_KEYS}
    if keep.meta or timing:
        keep.meta = {**rest, **timing}
    keep.lifecycle_state = best.lifecycle_state
    if best is not keep and best.lifecycle_state == LifecycleState.NO_CLOSE and _meta(best).get("no_close"):
        keep.meta = {**_meta(keep), "no_close": _meta(best)["no_close"]}

    cards = [keep] + to_remove
    tests = [c.id for c in cards if _is_test_lead(c)]
    if tests and len(tests) < len(cards):
        # Read before the join below: a test's "new lead" row must not make the real person one.
        db.query(FunnelLeadNotification).filter(
            FunnelLeadNotification.org_id == org_id, FunnelLeadNotification.client_id.in_(tests)
        ).update({FunnelLeadNotification.is_new_client: False}, synchronize_session=False)
    _merge_origin(keep, to_remove)
    links = dict(_meta(keep).get(LINKS_META) or {})
    for c in to_remove:
        takes_handle = _blank(keep.instagram) and not _blank(c.instagram)
        for thread_id, filled in (_meta(c).get(LINKS_META) or {}).items():
            links[thread_id] = {
                "handle": bool(takes_handle and filled.get("handle")),
                "stage": kept_stage or filled.get("stage"),
            }
            if filled.get("booked"):
                links[thread_id]["booked"] = True
        for field in ("first_name", "last_name", "phone", "instagram", "stripe_customer_id"):
            if not _blank(getattr(c, field)) and _blank(getattr(keep, field)):
                setattr(keep, field, getattr(c, field))
        if c.dialed_at and (keep.dialed_at is None or c.dialed_at < keep.dialed_at):
            keep.dialed_at = c.dialed_at
        if keep.setter_user_id is None:
            keep.setter_user_id = c.setter_user_id
            if c.setter_user_id is not None:
                # The credit comes with how the card got it.
                changes_link_records(keep)
                keep.meta = {k: v for k, v in _meta(keep).items() if k != CREDIT_META}
                if _meta(c).get(CREDIT_META):
                    keep.meta = {**keep.meta, CREDIT_META: _meta(c)[CREDIT_META]}
        if not keep.offer_enrollment and c.offer_enrollment:
            keep.offer_enrollment = c.offer_enrollment
        if not keep.lead_priority_override and c.lead_priority_override:
            keep.lead_priority_override = c.lead_priority_override
        if c.last_activity_at and (keep.last_activity_at is None or c.last_activity_at > keep.last_activity_at):
            keep.last_activity_at = c.last_activity_at
        keep.estimated_mrr = max((keep.estimated_mrr or 0), (c.estimated_mrr or 0))
        keep.lifetime_revenue_cents = max((keep.lifetime_revenue_cents or 0), (c.lifetime_revenue_cents or 0))
        if c.notes and c.notes.strip():
            keep.notes = (keep.notes or "").rstrip() + "\n" + c.notes.strip() if keep.notes else c.notes.strip()

    if links:
        changes_link_records(keep)
        keep.meta = {**_meta(keep), LINKS_META: links}
        flag_modified(keep, "meta")
    on_cards = db.query(InstagramConversation.id).filter(
        InstagramConversation.org_id == org_id, InstagramConversation.client_id.in_([keep_id] + remove_ids)
    )
    had_chat = any(_meta(c).get(CHAT_CARD_META) or _meta(c).get(MERGED_META) for c in [keep] + to_remove)
    if had_chat or on_cards.first():
        # No longer just a chat's lead: turning Lead off in the chat must not delete it.
        changes_link_records(keep)
        keep.meta = {**_meta(keep), MERGED_META: True}

    # Without a date of its own the window counts from the card's age, now that of the oldest card.
    merged_ends = get_follow_up_due_at(keep)
    if keep.lifecycle_state in FOLLOW_UP_STAGES and window_ends and merged_ends and merged_ends < window_ends:
        keep.meta = {**_meta(keep), "follow_up_due_at": window_ends.isoformat() + "Z"}

    # Every address is kept; the kept card's own primary email stays the primary one.
    all_emails = keep.get_all_emails_normalized()
    for c in to_remove:
        all_emails |= c.get_all_emails_normalized()
    if all_emails:
        if _blank(keep.email):
            keep.email = sorted(all_emails)[0]
        own = Client(email=keep.email).get_all_emails_normalized()
        keep.emails = sorted(all_emails - own)

    # Program: prefer the card with the highest progress.
    best_program = max([keep] + to_remove, key=lambda x: (x.program_progress_percent or 0))
    if best_program.program_progress_percent is not None:
        keep.program_start_date = best_program.program_start_date
        keep.program_duration_days = best_program.program_duration_days
        keep.program_end_date = best_program.program_end_date
        keep.program_progress_percent = best_program.program_progress_percent

    merge_client_meta_from_duplicates(keep, to_remove)
    reconcile_call_insights_for_client_merge(db, org_id, keep_id, remove_ids)

    for model in MOVED_MODELS:
        db.query(model).filter(model.client_id.in_(remove_ids), model.org_id == org_id).update(
            {model.client_id: keep_id}, synchronize_session=False
        )
    _move_setter_claims(db, org_id, keep_id, remove_ids)
    for rid in remove_ids:
        purge_client_dependencies(db, org_id, rid)
    db.query(Client).filter(Client.id.in_(remove_ids), Client.org_id == org_id).delete(synchronize_session=False)
    refresh_insight_summary_from_latest_stored_insight(db, org_id, keep_id)


def after_merge(db: Session, org_id: UUID, keep: Client) -> None:
    """Work that follows a committed merge: fresh health score, and calls matched to its emails."""
    from app.services.health_score_cache_service import invalidate_health_score_cache

    keep_id = keep.id
    invalidate_health_score_cache(db, keep_id, org_id, do_commit=True)
    try:
        from app.services.fathom_client_link import relink_fathom_for_client_and_queue

        relink_fathom_for_client_and_queue(db, org_id, keep)
    except Exception:
        LOG.exception("client merge: fathom relink failed org=%s client=%s", org_id, keep_id)

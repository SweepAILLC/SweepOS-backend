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
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from app.models.client import Client, LifecycleState
from app.models.client_checkin import ClientCheckIn
from app.models.event import Event
from app.models.fathom_call_record import FathomCallRecord
from app.models.funnel import Funnel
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


# Client.meta key: conversations a person linked to the card, and what each link filled in, as
# {thread id: {"handle": bool, "setter": bool}}. Undoing a link removes only that.
LINKS_META = "instagram_links"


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


def _merge_origin(keep: Client, to_remove: List[Client]) -> None:
    """Keep how and when the person first came in. Channel, funnel and opt-in time move
    together, from the earliest card that was a paid lead or an opt-in; form answers are
    joined, with that card's answers winning."""
    cards = [keep] + to_remove
    tracked = [c for c in cards if c.source_channel == "paid" or c.source_funnel_id or c.opted_in_at]
    first = min(tracked, key=_came_in_at) if tracked else keep
    if first is not keep:
        keep.source_channel = first.source_channel
        keep.source_funnel_id = first.source_funnel_id
        # Without its own opt-in time, the lead is dated by its card, which is about to go.
        keep.opted_in_at = first.opted_in_at or _utc(first.created_at)
    elif tracked and keep.opted_in_at is None:
        keep.opted_in_at = _utc(keep.created_at)
    created = [c.created_at for c in cards if c.created_at]
    if created:
        keep.created_at = min(created)

    prospect: dict = {}
    for c in [first] + [c for c in cards if c is not first]:
        for key, value in (_meta(c).get("prospect") or {}).items():
            have = prospect.get(key)
            if isinstance(have, dict) and isinstance(value, dict):
                prospect[key] = {**value, **have}
            elif have in (None, "", {}):
                prospect[key] = value
    meta = _meta(keep)
    if prospect:
        meta["prospect"] = prospect
    for c in to_remove:
        other = _meta(c)
        for key in ("ghl_contact_id", "follow_up_due_at"):
            if other.get(key) and not meta.get(key):
                meta[key] = other[key]
        if isinstance(other.get("post_sales"), dict):
            meta["post_sales"] = {**other["post_sales"], **(meta.get("post_sales") or {})}
    if meta:
        keep.meta = meta
        flag_modified(keep, "meta")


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
    from app.services.client_delete_service import purge_client_dependencies

    keep_id = keep.id
    remove_ids = [c.id for c in to_remove]

    best = max([keep] + to_remove, key=lambda c: STATE_PRIORITY.get(c.lifecycle_state, 0))
    keep.lifecycle_state = best.lifecycle_state

    _merge_origin(keep, to_remove)
    links = dict(_meta(keep).get(LINKS_META) or {})
    for c in to_remove:
        takes_handle = _blank(keep.instagram) and not _blank(c.instagram)
        takes_setter = keep.setter_user_id is None and c.setter_user_id is not None
        for thread_id, filled in (_meta(c).get(LINKS_META) or {}).items():
            links[thread_id] = {
                "handle": bool(takes_handle and filled.get("handle")),
                "setter": bool(takes_setter and filled.get("setter")),
            }
        for field in ("first_name", "last_name", "phone", "instagram", "stripe_customer_id"):
            if not _blank(getattr(c, field)) and _blank(getattr(keep, field)):
                setattr(keep, field, getattr(c, field))
        if c.dialed_at and (keep.dialed_at is None or c.dialed_at < keep.dialed_at):
            keep.dialed_at = c.dialed_at
        if keep.setter_user_id is None:
            keep.setter_user_id = c.setter_user_id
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
        keep.meta = {**_meta(keep), LINKS_META: links}
        flag_modified(keep, "meta")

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

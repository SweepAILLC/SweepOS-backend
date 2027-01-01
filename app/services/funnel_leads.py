"""Funnel lead upsert shared by POST /funnels/leads and GHL lead intake.

One code path tags a captured lead to a funnel, so a Sweep-built page, the GHL
opt-in webhook and the GHL reconcile pull can never disagree on attribution,
lifecycle, or notifications.

Default arguments reproduce POST /funnels/leads exactly. GHL callers pass
`opted_in_at` (the submission time), `ghl_contact_id`, and `reattribute=True`:

- Match order: GHL contact id, then email, then phone (all org-scoped).
- Re-attribution: a client with no funnel and no recorded opt-in (typically made
  by the manual GHL contact sync or by a booking webhook before the opt-in
  arrived) is tagged to this funnel. Anyone already tagged keeps first touch.
- Idempotent per funnel within a short window: once a client has prospect
  metadata recorded for this funnel (``meta.prospect.funnel_id``), a further
  arrival within _DUPLICATE_SUBMISSION_WINDOW — a retried webhook delivery,
  the GHL reconcile pull, or a legitimate partial/staged form submission as
  the visitor completes more of a multi-step funnel — only merges
  answers/UTM; it never moves the opt-in date or re-queues the lead
  notification. An arrival for the same funnel outside that window is a
  genuine returning-lead opt-in: it does move the captured-at timestamp and
  does queue a notification. This holds for POST /funnels/leads directly as
  well as the GHL/webhook paths.

Abandoned-form captures (``FunnelLeadIn.partial``): a page can post a lead before
the visitor submits (e.g. on blur of a valid email). It is stored like any other
capture and listed on the Leads tab, but a client created this way carries
``prospect.opt_in_pending`` and is left out of opt-in counts until a non-partial
submission arrives. Partials ping Discord only ("New lead (partial)", once per
capture) and never enter the lead digest; the submission that completes them
sends the normal notification.

Test submissions (``is_test``: a localhost or test-host page, or a funnel in staging or
development): the client is still created, so the form can be checked end to end, but it
carries ``prospect.test_lead`` and is left out of funnel leads, bookings and closes. The
first real submission clears the marker and is the opt-in. A test submission that matches
someone who is already a real client never marks them, tags them to the funnel, or
completes their opt-in.
"""
from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Dict, Optional

from fastapi import HTTPException, status
from sqlalchemy import func, or_
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from app.models.client import (
    Client,
    LifecycleState,
    find_client_by_email,
    find_client_by_phone,
)
from app.models.funnel import Funnel
from app.schemas.funnel import FunnelLeadIn
from app.services.funnel_tracking_rules import ANSWER_KEYS, TEST_CAPTURE_KEY, TEST_LEAD_KEY, is_test_event
from app.services.health_score_cache_service import invalidate_health_score_cache

LOG = logging.getLogger(__name__)


@dataclass
class FunnelLeadResult:
    client: Client
    created: bool
    # True when this call set source_funnel_id (new client or re-attribution).
    tagged_now: bool = False
    # True when this arrival is the same submission re-delivered within
    # _DUPLICATE_SUBMISSION_WINDOW of a prior capture for this funnel (no
    # notification sent). A later, genuine returning-lead opt-in outside that
    # window is NOT a duplicate.
    duplicate: bool = False


def find_client_by_ghl_contact_id(db: Session, org_id: uuid.UUID, ghl_contact_id: str) -> Optional[Client]:
    """Org-scoped lookup on meta->>'ghl_contact_id' (expression index from migration 097)."""
    if not ghl_contact_id:
        return None
    return (
        db.query(Client)
        .filter(Client.org_id == org_id, Client.meta["ghl_contact_id"].as_string() == ghl_contact_id)
        .order_by(Client.created_at.asc())
        .first()
    )


# Submission/session tokens shorter than this are too easy to collide on.
_MIN_REF_LEN = 4


def _clean_ref(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    if len(text) < _MIN_REF_LEN:
        return None
    return text[:200]


def _norm_instagram(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    handle = str(value).strip().lstrip("@").lower()
    return handle or None


def find_client_by_instagram(db: Session, org_id: uuid.UUID, instagram: str) -> Optional[Client]:
    """Org-scoped lookup on the handle, with or without a leading @."""
    handle = _norm_instagram(instagram)
    if not handle:
        return None
    return (
        db.query(Client)
        .filter(
            Client.org_id == org_id,
            Client.instagram.isnot(None),
            _instagram_match(handle),
        )
        .order_by(Client.created_at.asc())
        .first()
    )


def _instagram_match(handle: str):
    """Filter: stored handle equals `handle` or `@handle` (case-insensitive)."""
    lowered = func.lower(Client.instagram)
    return lowered.in_([handle, f"@{handle}"])


def find_client_by_prospect_ref(
    db: Session,
    org_id: uuid.UUID,
    *,
    external_id: Optional[str] = None,
    contact_ref: Optional[str] = None,
    visitor_id: Optional[str] = None,
    session_id: Optional[str] = None,
) -> Optional[Client]:
    """Org-scoped lookup for a client already stamped by an earlier partial.

    More specific refs win: submission id, then contact id, then visitor, then
    session. Used when a later webhook step omits the email/phone the first
    step already stored.
    """
    wanted = []
    for field, raw in (
        ("external_id", external_id),
        ("contact_ref", contact_ref),
        ("visitor_id", visitor_id),
        ("session_id", session_id),
    ):
        cleaned = _clean_ref(raw)
        if cleaned:
            wanted.append((field, cleaned))
    if not wanted:
        return None
    conds = [Client.meta["prospect"][field].as_string() == value for field, value in wanted]
    rows = (
        db.query(Client)
        .filter(Client.org_id == org_id, or_(*conds))
        .order_by(Client.created_at.asc())
        .limit(20)
        .all()
    )
    for field, value in wanted:
        for client in rows:
            prospect = client.meta.get("prospect") if isinstance(client.meta, dict) else None
            if isinstance(prospect, dict) and prospect.get(field) == value:
                return client
    return None


def _split_name(lead: FunnelLeadIn) -> tuple[Optional[str], Optional[str]]:
    first_name, last_name = lead.first_name, lead.last_name
    if lead.name and isinstance(lead.name, str) and lead.name.strip():
        parts = lead.name.strip().split(None, 1)
        first_name = first_name or parts[0]
        last_name = last_name if last_name is not None else (parts[1] if len(parts) > 1 else None)
    return first_name, last_name


def _to_naive_utc(dt: datetime) -> datetime:
    """clients.created_at is a naive UTC column."""
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def _merge_partial_opt_in(lead: FunnelLeadIn) -> bool:
    """Webhook and GHL steps send only the fields filled so far. Keep earlier keys."""
    source = lead.source or ""
    return source == "webhook" or source.startswith("ghl_")


def _apply_prospect_meta(
    client: Client,
    funnel: Funnel,
    lead: FunnelLeadIn,
    utm: Optional[Dict[str, Any]],
    captured_at: datetime,
    ghl_contact_id: Optional[str],
    external_id: Optional[str] = None,
    contact_ref: Optional[str] = None,
) -> None:
    # Always stamp funnel_id + captured_at so the Leads tab can list every capture.
    meta = client.meta if isinstance(client.meta, dict) else {}
    prev = meta.get("prospect") if isinstance(meta.get("prospect"), dict) else {}
    prospect = {
        **prev,
        "funnel_id": str(funnel.id),
        "captured_at": captured_at.isoformat(),
    }
    if lead.source is not None:
        prospect["source"] = lead.source
    if lead.quiz_answers is not None:
        prospect["quiz_answers"] = lead.quiz_answers or {}
    if lead.opt_in_data is not None:
        incoming = lead.opt_in_data or {}
        previous = prev.get("opt_in_data") if isinstance(prev.get("opt_in_data"), dict) else None
        if _merge_partial_opt_in(lead) and previous:
            prospect["opt_in_data"] = {**previous, **incoming}
        else:
            prospect["opt_in_data"] = incoming
    if lead.funnel_step_reached is not None:
        prospect["funnel_step_reached"] = lead.funnel_step_reached
    if utm:
        prospect["utm"] = utm
    for field, raw in (
        ("external_id", external_id),
        ("contact_ref", contact_ref),
        ("visitor_id", lead.visitor_id),
        ("session_id", lead.session_id),
    ):
        cleaned = _clean_ref(raw)
        if cleaned:
            prospect[field] = cleaned
    meta = {**meta, "prospect": prospect}
    if ghl_contact_id and not meta.get("ghl_contact_id"):
        meta["ghl_contact_id"] = ghl_contact_id
    client.meta = meta
    flag_modified(client, "meta")


def _same_submission(client: Client, funnel: Funnel, external_id: Optional[str]) -> bool:
    """True when this payload's submission id is already on this client for this funnel.

    Partial webhook steps share one submission id across hours or days. That is
    the same capture, not a returning opt-in, so it stays inside the dedupe
    window no matter how long the visitor takes to finish the form.
    """
    cleaned = _clean_ref(external_id)
    if not cleaned or not isinstance(client.meta, dict):
        return False
    prospect = client.meta.get("prospect")
    if not isinstance(prospect, dict):
        return False
    return prospect.get("external_id") == cleaned and prospect.get("funnel_id") == str(funnel.id)


def _gains_contact(client: Client, email: Optional[str], phone: Optional[str]) -> bool:
    """True when the client had no email or phone yet and this arrival brings one.

    A contact-less opt-in step (e.g. Instagram handle only) followed by the full
    form submission is the moment the lead becomes reachable, so it notifies once
    even though it merges into the same capture.
    """
    had_contact = bool((client.email or "").strip()) or bool((client.phone or "").strip())
    return not had_contact and bool(email or phone)


def _email_conflicts(client: Client, email: Optional[str]) -> bool:
    if not email:
        return False
    existing = (client.email or "").strip().lower()
    return bool(existing) and existing != email.strip().lower()


# How close two arrivals for the same funnel have to land to count as the same
# underlying submission (retried webhook, GHL reconcile pull, or a multi-step
# partial form resending with more answers filled in) rather than a genuine
# later opt-in. Without this bound, a lead who already captured for this funnel
# once reads as a duplicate forever, so a real returning opt-in weeks or months
# later silently drops its notification even though the capture itself
# succeeds — that's the funnel-opt-in/Discord-notify bug this guards against.
_DUPLICATE_SUBMISSION_WINDOW = timedelta(hours=24)


def _already_captured_for_funnel(client: Client, funnel: Funnel, captured_at: datetime) -> bool:
    """True when this arrival is the same submission as a recent one for this exact funnel.

    Set by every prior call to ``_apply_prospect_meta`` for this {client, funnel}
    pair, regardless of which caller made it (public endpoint, GHL webhook, or
    the GHL reconcile pull) or whether it passed ``opted_in_at``. This is the
    dedupe signal for ``duplicate`` below — deliberately independent of
    ``source_funnel_id``/``opted_in_at``, which track first-touch *attribution*
    (locked to the client's first funnel ever) and can diverge from "has this
    exact funnel already captured this client."

    Bounded by _DUPLICATE_SUBMISSION_WINDOW: an arrival for the same funnel
    well outside that window (no ``captured_at`` on record counts as outside)
    is a genuine returning-lead opt-in, not the same submission re-delivered.
    """
    prospect = client.meta.get("prospect") if isinstance(client.meta, dict) else None
    if not isinstance(prospect, dict) or prospect.get("funnel_id") != str(funnel.id):
        return False
    prev_captured_raw = prospect.get("captured_at")
    if not isinstance(prev_captured_raw, str):
        return False
    try:
        prev_captured = datetime.fromisoformat(prev_captured_raw)
    except ValueError:
        return False
    return abs(_to_naive_utc(captured_at) - _to_naive_utc(prev_captured)) <= _DUPLICATE_SUBMISSION_WINDOW


_STAGE_RANK = {"partial": 1, "complete": 2}


def _lead_stage(client: Client, lead: FunnelLeadIn) -> str:
    """"complete" once the lead is reachable by email AND phone, or has quiz answers.

    Everything earlier (handle only, email only, ...) is "partial". Each stage
    notifies at most once per capture so a multi-step form pings when it starts
    and again when it finishes.
    """
    if lead.partial:
        # Not submitted yet, however much of the form is filled in.
        return "partial"
    has_email = bool((client.email or "").strip())
    has_phone = bool((client.phone or "").strip())
    prospect = client.meta.get("prospect") if isinstance(client.meta, dict) else None
    quiz = (prospect or {}).get("quiz_answers") if isinstance(prospect, dict) else None
    if (has_email and has_phone) or quiz or lead.quiz_answers:
        return "complete"
    return "partial"


def _notified_rank(client: Client, funnel: Funnel) -> int:
    prospect = client.meta.get("prospect") if isinstance(client.meta, dict) else None
    if not isinstance(prospect, dict) or prospect.get("funnel_id") != str(funnel.id):
        return 0
    # Captures from before stage tracking were notified once: treat as partial.
    return _STAGE_RANK.get(prospect.get("notified_stage") or "partial", 1)


def _record_notified_stage(db: Session, client: Client, stage: str) -> None:
    meta = client.meta if isinstance(client.meta, dict) else {}
    prospect = dict(meta.get("prospect") or {})
    prospect["notified_stage"] = stage
    _save_prospect(db, client, prospect)


def _record_test_stage(db: Session, client: Client, stage: str) -> None:
    """Same for a test submission on a real client, whose own capture keeps its stage."""
    prospect = _prospect_of(client)
    _save_prospect(
        db, client, {**prospect, TEST_CAPTURE_KEY: {**prospect[TEST_CAPTURE_KEY], "notified_stage": stage}}
    )


def _save_prospect(db: Session, client: Client, prospect: Dict[str, Any]) -> None:
    meta = client.meta if isinstance(client.meta, dict) else {}
    client.meta = {**meta, "prospect": prospect}
    flag_modified(client, "meta")
    db.commit()


# Set on every partial arrival, cleared by the next non-partial one.
PARTIAL_PENDING_KEY = "partial_pending"
# Set only on a client that a partial created; opt-in counts skip it until cleared.
OPT_IN_PENDING_KEY = "opt_in_pending"


def _prospect_of(client: Client) -> Dict[str, Any]:
    meta = client.meta if isinstance(client.meta, dict) else {}
    prospect = meta.get("prospect")
    return prospect if isinstance(prospect, dict) else {}


def _set_pending_flags(client: Client, *, partial: bool, opt_in_pending: Optional[bool] = None) -> None:
    """Stamp or clear the partial markers on meta.prospect (None leaves opt_in_pending alone)."""
    meta = client.meta if isinstance(client.meta, dict) else {}
    prospect = dict(meta.get("prospect") or {})
    if partial:
        prospect[PARTIAL_PENDING_KEY] = True
    else:
        prospect.pop(PARTIAL_PENDING_KEY, None)
    if opt_in_pending is True:
        prospect[OPT_IN_PENDING_KEY] = True
    elif opt_in_pending is False:
        prospect.pop(OPT_IN_PENDING_KEY, None)
    client.meta = {**meta, "prospect": prospect}
    flag_modified(client, "meta")


def _set_test_lead(client: Client, is_test: bool) -> None:
    meta = client.meta if isinstance(client.meta, dict) else {}
    prospect = dict(meta.get("prospect") or {})
    if is_test:
        prospect[TEST_LEAD_KEY] = True
    else:
        prospect.pop(TEST_LEAD_KEY, None)
    client.meta = {**meta, "prospect": prospect}
    flag_modified(client, "meta")


def _can_reattribute(client: Client) -> bool:
    return (
        client.source_funnel_id is None
        and client.opted_in_at is None
        and (client.source_channel or "organic") != "paid"
    )


def _notify(
    db: Session,
    *,
    client: Client,
    funnel: Funnel,
    lead: FunnelLeadIn,
    is_new_client: bool,
    stage: str = "partial",
    discord_only: bool = False,
    is_test: bool = False,
) -> None:
    try:
        from app.services.funnel_lead_notifications import enqueue_funnel_lead_notification

        enqueue_funnel_lead_notification(
            db,
            org_id=funnel.org_id,
            client=client,
            funnel=funnel,
            lead=lead,
            is_new_client=is_new_client,
            stage=stage,
            discord_only=discord_only,
            is_test=is_test,
        )
    except Exception as e:
        LOG.warning("funnel lead notification enqueue skipped: %s", e)
        try:
            db.rollback()
        except Exception:
            pass


def upsert_funnel_lead(
    db: Session,
    funnel: Funnel,
    lead: FunnelLeadIn,
    *,
    utm: Optional[Dict[str, Any]] = None,
    opted_in_at: Optional[datetime] = None,
    ghl_contact_id: Optional[str] = None,
    external_id: Optional[str] = None,
    contact_ref: Optional[str] = None,
    reattribute: bool = False,
    notify: bool = True,
    page_host: Optional[str] = None,
) -> FunnelLeadResult:
    """Create or update the client for one captured lead and tag it to `funnel`.

    `page_host` is the host of the page that sent it, when known; with the funnel's stage
    and test hosts it decides whether this is a test submission.

    Commits. Raises HTTPException(400) when the lead has nothing to identify a
    new client by (same contract as POST /funnels/leads).
    """
    org_id = funnel.org_id
    first_name, last_name = _split_name(lead)
    email = (lead.email or "").strip() or None
    phone = (lead.phone or "").strip() or None
    instagram = (lead.instagram or "").strip() or None
    notes = (lead.notes or "").strip() or None
    captured_at = opted_in_at or datetime.now(timezone.utc)
    is_test = is_test_event(funnel, page_host)

    client = find_client_by_ghl_contact_id(db, org_id, ghl_contact_id) if ghl_contact_id else None
    if client is None and email:
        client = find_client_by_email(db, org_id, email)
    if client is None and phone:
        client = find_client_by_phone(db, org_id, phone)
    if client is None and instagram:
        client = find_client_by_instagram(db, org_id, instagram)
    if client is None and (external_id or contact_ref or lead.visitor_id or lead.session_id):
        found = find_client_by_prospect_ref(
            db,
            org_id,
            external_id=external_id,
            contact_ref=contact_ref,
            visitor_id=lead.visitor_id,
            session_id=lead.session_id,
        )
        # A ref must not glue two different emails onto one client.
        if found is not None and not _email_conflicts(found, email):
            client = found

    if client is not None:
        # Prior partial markers, read before _apply_prospect_meta restamps prospect.
        prior = _prospect_of(client)
        was_test_lead = prior.get(TEST_LEAD_KEY) is True
        # A test submission that matched a real client: it must not change what they count as.
        test_on_real = is_test and not was_test_lead
        # What this arrival can be a repeat of: the client's own capture, or the earlier steps
        # of the same test, which are kept apart from it.
        seen: Any = client
        last_test = prior.get(TEST_CAPTURE_KEY)
        if test_on_real and isinstance(last_test, dict) and last_test.get("funnel_id") == str(funnel.id):
            seen = SimpleNamespace(meta={"prospect": last_test})
        # Computed before _apply_prospect_meta below overwrites meta.prospect,
        # so this reads the PRIOR capture's funnel_id, not the one we're about
        # to stamp for this arrival. The same submission id (a multi-step
        # webhook finishing later) is always the same capture.
        duplicate = _already_captured_for_funnel(seen, funnel, captured_at) or _same_submission(
            seen, funnel, external_id
        )
        # Read before the merge below fills in email/phone.
        gains_contact = _gains_contact(client, email, phone) and not test_on_real
        had_partial = prior.get(PARTIAL_PENDING_KEY) is True
        was_opt_in_pending = prior.get(OPT_IN_PENDING_KEY) is True
        # A submission finishing an abandoned-form capture of this same funnel.
        completing = (
            (not lead.partial) and had_partial and prior.get("funnel_id") == str(funnel.id) and not test_on_real
        )
        # The first real submission from a test-created client. A re-delivery of the test
        # submission itself (same id) isn't one, even after the funnel went live.
        goes_live = (
            was_test_lead and not is_test and not lead.partial and not _same_submission(client, funnel, external_id)
        )
        if goes_live:
            duplicate = False
        if test_on_real:
            # Typed while testing: the client's real contact details and notes stay.
            first_name = last_name = email = phone = instagram = notes = None

        if first_name is not None and first_name:
            client.first_name = first_name
        if last_name is not None:
            client.last_name = last_name
        if email and (not client.email or not str(client.email).strip()):
            client.email = email
        if phone is not None and phone:
            client.phone = phone
        if instagram is not None and instagram:
            client.instagram = instagram
        if notes is not None and notes:
            client.notes = (client.notes or "").strip() + ("\n\n" + notes if (client.notes or "").strip() else notes)
        # A duplicate keeps its original capture time; answers and UTM still merge.
        prev_prospect = client.meta.get("prospect") if isinstance(client.meta, dict) else None
        prev_captured = prev_prospect.get("captured_at") if isinstance(prev_prospect, dict) else None
        _apply_prospect_meta(
            client,
            funnel,
            lead,
            utm,
            captured_at,
            ghl_contact_id,
            external_id,
            contact_ref,
        )
        if duplicate and prev_captured:
            client.meta["prospect"]["captured_at"] = prev_captured
        if test_on_real:
            # Answers merge; which funnel, when and which ad brought them in stay as they
            # were, including when there were none.
            merged = client.meta["prospect"]
            repeat = _prospect_of(seen) if duplicate else {}
            client.meta["prospect"] = {
                **prior,
                **{k: merged[k] for k in ANSWER_KEYS if k in merged},
                TEST_CAPTURE_KEY: {
                    "funnel_id": str(funnel.id),
                    "captured_at": repeat.get("captured_at") or captured_at.isoformat(),
                    "external_id": _clean_ref(external_id) or repeat.get("external_id"),
                    "notified_stage": repeat.get("notified_stage"),
                },
            }
        elif goes_live and not utm:
            # The ad used while testing didn't bring this opt-in.
            client.meta["prospect"].pop("utm", None)

        tagged_now = False
        if goes_live:
            _set_test_lead(client, False)
            _set_pending_flags(client, partial=False, opt_in_pending=False)
            client.source_channel = "paid"
            client.source_funnel_id = funnel.id
            client.opted_in_at = captured_at
            tagged_now = True
        elif test_on_real:
            pass
        elif reattribute and _can_reattribute(client):
            client.source_channel = "paid"
            client.source_funnel_id = funnel.id
            client.opted_in_at = captured_at
            tagged_now = True
        elif client.source_channel is None:
            # First-touch attribution: never overwrite a known channel, but a legacy
            # row with no channel on record (pre-091) takes this funnel as its source.
            client.source_channel = "paid"
            client.source_funnel_id = funnel.id
            tagged_now = True

        if goes_live or test_on_real:
            pass
        elif lead.partial:
            _set_pending_flags(client, partial=True)
        elif had_partial or was_opt_in_pending:
            _set_pending_flags(client, partial=False, opt_in_pending=False if was_opt_in_pending else None)
            if was_opt_in_pending and client.opted_in_at is None:
                # The opt-in counts from the real submission, not the abandoned capture.
                client.opted_in_at = captured_at

        from app.services.client_automation import (
            apply_automatic_lifecycle_for_client,
            apply_funnel_lead_lifecycle,
        )

        apply_funnel_lead_lifecycle(client)
        client.updated_at = datetime.utcnow()
        db.commit()
        db.refresh(client)
        try:
            apply_automatic_lifecycle_for_client(db, client)
            db.commit()
            db.refresh(client)
        except Exception as lc_err:
            LOG.warning("funnel lead lifecycle reconcile skipped for %s: %s", client.id, lc_err)
            from app.services.integration_side_effects import emit_automation_failure_discord

            emit_automation_failure_discord(
                org_id=org_id,
                where="funnels.apply_automatic_lifecycle_for_client",
                error=lc_err,
                client_id=client.id,
            )
        invalidate_health_score_cache(db, client.id, org_id)
        if notify:
            stage = _lead_stage(client, lead)
            # A fresh capture notifies at its stage. Within one capture, only a
            # step up (partial -> complete) notifies again, Discord only.
            prior_rank = 0 if not duplicate else _notified_rank(seen, funnel)
            record_stage = _record_test_stage if test_on_real else _record_notified_stage
            if lead.partial:
                # Abandoned form: one Discord heads-up per capture, no digest row.
                if not duplicate:
                    _notify(
                        db, client=client, funnel=funnel, lead=lead, is_new_client=False,
                        stage="partial", discord_only=True, is_test=is_test,
                    )
                    record_stage(db, client, "partial")
            elif completing:
                # The submission behind an earlier partial: the real opt-in notification.
                _notify(
                    db, client=client, funnel=funnel, lead=lead,
                    is_new_client=goes_live or was_opt_in_pending or gains_contact,
                    stage=stage, is_test=is_test,
                )
                record_stage(db, client, stage)
            elif not duplicate or gains_contact:
                _notify(
                    db, client=client, funnel=funnel, lead=lead,
                    is_new_client=goes_live or gains_contact, stage=stage,
                    is_test=is_test,
                )
                record_stage(db, client, stage)
            elif _STAGE_RANK[stage] > prior_rank:
                _notify(
                    db, client=client, funnel=funnel, lead=lead, is_new_client=False,
                    stage=stage, discord_only=True, is_test=is_test,
                )
                record_stage(db, client, stage)
        return FunnelLeadResult(client=client, created=False, tagged_now=tagged_now, duplicate=duplicate)

    # Create new client (require at least one identifier for a useful record)
    if not email and not first_name and not last_name and not phone and not instagram:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="At least one of email, name, phone, or instagram is required",
        )
    client = Client(
        org_id=org_id,
        email=email or None,
        first_name=first_name or None,
        last_name=last_name or None,
        phone=phone or None,
        instagram=instagram or None,
        notes=notes or None,
        lifecycle_state=LifecycleState.ENGAGED,
        source_channel="paid",
        source_funnel_id=funnel.id,
    )
    if opted_in_at is not None:
        # Backfilled leads keep their real dates in every count that reads created_at.
        client.opted_in_at = opted_in_at
        client.created_at = _to_naive_utc(opted_in_at)
    _apply_prospect_meta(
        client, funnel, lead, utm, captured_at, ghl_contact_id, external_id, contact_ref
    )
    if lead.partial:
        _set_pending_flags(client, partial=True, opt_in_pending=True)
    if is_test:
        _set_test_lead(client, True)
    db.add(client)
    db.commit()
    db.refresh(client)
    invalidate_health_score_cache(db, client.id, org_id)
    if notify:
        stage = _lead_stage(client, lead)
        _notify(
            db, client=client, funnel=funnel, lead=lead, is_new_client=True,
            stage=stage, discord_only=lead.partial, is_test=is_test,
        )
        _record_notified_stage(db, client, stage)
    return FunnelLeadResult(client=client, created=True, tagged_now=True)

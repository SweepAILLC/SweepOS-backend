"""Native automated fulfillment VSL delivery.

Places the right ascension/retention VSL in front of active paying clients at
high-leverage moments:

- Path 1 (``consulting`` → ``dfy``): win logged, big-month pacing, offboarding
- Path 2 (``dfy`` → ``retainer``): offboarding, ROI milestone

Guardrails: active/offboarding + recorded payment, tier lock, 30-day cooldown,
max 2 touches per contract cycle, DB idempotency. Multi-channel: Discord +
Brevo backup email + OwnerOrgNotice banner. Click tracking via ``/r/vsl/{token}``.
"""
from __future__ import annotations

import calendar
import hashlib
import logging
import secrets
import uuid
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy import func, or_
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.consulting import CONSULTING, DFY, RETAINER, canonical_offer_tier
from app.models.client import Client, LifecycleState, lifecycle_state_in
from app.models.client_call_insight import ClientCallInsight
from app.models.organization import Organization
from app.models.owner_org_notice import OwnerOrgNotice
from app.models.vsl_fulfillment import (
    VslFulfillmentDelivery,
    VslFulfillmentPath,
    VslTouchKind,
    VslTriggerReason,
)

LOG = logging.getLogger(__name__)

DISCORD_EVENT_TYPE = "fulfillment_vsl"
META_DISCORD_CHANNEL_KEYS = (
    "discord_channel_id",
    "private_discord_channel_id",
    "discord_private_channel_id",
)

PATH_COPY: Dict[str, Dict[str, str]] = {
    VslFulfillmentPath.CONSULTING_TO_DFY.value: {
        "title": "Your next leap: Full Stack OS",
        "body": (
            "You've built real momentum inside the Business Accelerator. "
            "Watch this short walkthrough of the Done-For-You Full Stack OS upgrade — "
            "the natural next step while the win is fresh."
        ),
        "cta_label": "Watch the Full Stack OS VSL",
        "email_subject": "Your next leap — Full Stack OS (watch this)",
        "discord_title": "Next step for your program: Full Stack OS",
    },
    VslFulfillmentPath.DFY_TO_RETAINER.value: {
        "title": "Keep the system running: Systems Accelerator",
        "body": (
            "You've proved the OS works. Watch this short walkthrough of the "
            "Systems Accelerator retainer — how we keep fulfillment, retention, "
            "and growth dialed after Full Stack OS."
        ),
        "cta_label": "Watch the Systems Accelerator VSL",
        "email_subject": "Keep the system running — Systems Accelerator",
        "discord_title": "Retention next step: Systems Accelerator",
    },
}


def _now() -> datetime:
    return datetime.utcnow()


def _as_date(v) -> Optional[date]:
    if v is None:
        return None
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    return None


def _cooldown_days() -> int:
    return max(1, int(getattr(settings, "VSL_FULFILLMENT_COOLDOWN_DAYS", 30) or 30))


def vsl_url_for_path(path: str) -> Optional[str]:
    """Configured target VSL URL for a path, or None (safe no-op)."""
    if path == VslFulfillmentPath.CONSULTING_TO_DFY.value:
        url = getattr(settings, "VSL_FULFILLMENT_CONSULTING_TO_DFY_URL", None)
    elif path == VslFulfillmentPath.DFY_TO_RETAINER.value:
        url = getattr(settings, "VSL_FULFILLMENT_DFY_TO_RETAINER_URL", None)
    else:
        return None
    url = (url or "").strip()
    return url or None


def path_for_offer_tier(tier: Optional[str]) -> Optional[str]:
    canon = canonical_offer_tier(tier)
    if canon == CONSULTING:
        return VslFulfillmentPath.CONSULTING_TO_DFY.value
    if canon == DFY:
        return VslFulfillmentPath.DFY_TO_RETAINER.value
    return None


def cycle_key_for(org: Organization, client: Optional[Client] = None) -> str:
    end = _as_date(getattr(org, "program_end_date", None))
    start = _as_date(getattr(org, "program_start_date", None))
    if client is not None:
        end = end or _as_date(getattr(client, "program_end_date", None))
        start = start or _as_date(getattr(client, "program_start_date", None))
    if end:
        return f"end:{end.isoformat()}"
    if start:
        return f"start:{start.isoformat()}"
    return "open"


def _idempotency_key(*, org_id: uuid.UUID, path: str, touch_kind: str, cycle_key: str) -> str:
    raw = f"vsl|{org_id}|{path}|{touch_kind}|{cycle_key}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:48]


def _new_click_token() -> str:
    return secrets.token_urlsafe(24)


def tracked_vsl_url(token: str) -> str:
    base = (getattr(settings, "BACKEND_PUBLIC_URL", None) or "").rstrip("/")
    if not base:
        # Relative path still works behind the same origin; redirect handler is absolute-safe.
        return f"/r/vsl/{token}"
    return f"{base}/r/vsl/{token}"


def client_private_discord_channel_id(client: Client) -> Optional[str]:
    meta = client.meta if isinstance(client.meta, dict) else {}
    for key in META_DISCORD_CHANNEL_KEYS:
        val = meta.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return None


def is_active_paying_client(db: Session, client: Client) -> bool:
    """Paying gate: lifecycle active/offboarding AND a recorded Stripe/Whop/manual sale.

    Never trusts ``estimated_mrr``.
    """
    from app.services.client_automation import client_has_recorded_payment

    state = client.lifecycle_state
    if isinstance(state, LifecycleState):
        ok_state = state in (LifecycleState.ACTIVE, LifecycleState.OFFBOARDING)
    else:
        ok_state = str(state or "").strip().lower() in (
            LifecycleState.ACTIVE.value,
            LifecycleState.OFFBOARDING.value,
        )
    if not ok_state:
        return False
    return client_has_recorded_payment(db, client.org_id, client.id)


def _insight_has_win_signal(insight_json: Optional[dict]) -> bool:
    data = insight_json or {}
    tags = [str(t).lower() for t in (data.get("opportunity_tags") or [])]
    wins = data.get("wins") or []
    return any(t in tags for t in ("upsell", "testimonial")) or bool(wins)


def org_mtd_and_prior_30d_cash_usd(
    db: Session, org_id: uuid.UUID, *, now: Optional[datetime] = None
) -> Tuple[float, float]:
    """MTD combined cash and prior-30-day combined cash for one org (Stripe+Whop+manual)."""
    from app.services.finances_cash import org_combined_cash_maps

    now = now or _now()
    _d30, prev, _all = org_combined_cash_maps(db, now)
    # org_combined_cash_maps returns last-30d, not calendar MTD. Compute MTD separately.
    mtd = _org_calendar_mtd_cash_usd(db, org_id, now=now)
    return mtd, float(prev.get(org_id, 0.0))


def _org_calendar_mtd_cash_usd(
    db: Session, org_id: uuid.UUID, *, now: Optional[datetime] = None
) -> float:
    from app.models.manual_payment import ManualPayment
    from app.models.stripe_payment import StripePayment
    from app.models.whop_payment import WhopPayment
    from app.services.finances_cash import _deduped_stripe_rows
    from app.services.whop_sync import WHOP_PAID_STATUSES, stored_or_raw_amount_cents

    now = now or _now()
    mtd_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    total_cents = 0

    try:
        sd = _deduped_stripe_rows(db)
        row = (
            db.query(func.coalesce(func.sum(sd.c.amount_cents), 0))
            .filter(sd.c.rn == 1, sd.c.org_id == org_id, sd.c.created_at >= mtd_start, sd.c.created_at <= now)
            .scalar()
        )
        total_cents += int(row or 0)
    except Exception:
        db.rollback()

    try:
        for status, ts, cents in db.query(
            WhopPayment.status, WhopPayment.created_at, WhopPayment.amount_cents
        ).filter(WhopPayment.org_id == org_id, WhopPayment.created_at >= mtd_start, WhopPayment.created_at <= now):
            if (status or "").lower() in WHOP_PAID_STATUSES:
                total_cents += int(cents or 0)
        for p in (
            db.query(WhopPayment)
            .filter(
                WhopPayment.org_id == org_id,
                WhopPayment.created_at >= mtd_start,
                WhopPayment.created_at <= now,
                or_(WhopPayment.amount_cents == 0, WhopPayment.amount_cents.is_(None)),
            )
            .all()
        ):
            if (p.status or "").lower() in WHOP_PAID_STATUSES:
                total_cents += int(stored_or_raw_amount_cents(p) or 0)
    except Exception:
        db.rollback()

    try:
        pay_ts = func.timezone("UTC", func.coalesce(ManualPayment.payment_date, ManualPayment.created_at))
        row = (
            db.query(func.coalesce(func.sum(ManualPayment.amount_cents), 0))
            .filter(ManualPayment.org_id == org_id, pay_ts >= mtd_start, pay_ts <= now)
            .scalar()
        )
        total_cents += int(row or 0)
    except Exception:
        db.rollback()

    return total_cents / 100.0


def org_cash_since_usd(
    db: Session, org_id: uuid.UUID, since: date, *, now: Optional[datetime] = None
) -> float:
    """Combined Stripe+Whop+manual cash for org since ``since`` (inclusive)."""
    from app.models.manual_payment import ManualPayment
    from app.models.whop_payment import WhopPayment
    from app.services.finances_cash import _deduped_stripe_rows
    from app.services.whop_sync import WHOP_PAID_STATUSES, stored_or_raw_amount_cents

    now = now or _now()
    since_dt = datetime.combine(since, datetime.min.time())
    total_cents = 0

    try:
        sd = _deduped_stripe_rows(db)
        row = (
            db.query(func.coalesce(func.sum(sd.c.amount_cents), 0))
            .filter(sd.c.rn == 1, sd.c.org_id == org_id, sd.c.created_at >= since_dt, sd.c.created_at <= now)
            .scalar()
        )
        total_cents += int(row or 0)
    except Exception:
        db.rollback()

    try:
        for status, ts, cents in db.query(
            WhopPayment.status, WhopPayment.created_at, WhopPayment.amount_cents
        ).filter(WhopPayment.org_id == org_id, WhopPayment.created_at >= since_dt, WhopPayment.created_at <= now):
            if (status or "").lower() in WHOP_PAID_STATUSES:
                total_cents += int(cents or 0)
        for p in (
            db.query(WhopPayment)
            .filter(
                WhopPayment.org_id == org_id,
                WhopPayment.created_at >= since_dt,
                WhopPayment.created_at <= now,
                or_(WhopPayment.amount_cents == 0, WhopPayment.amount_cents.is_(None)),
            )
            .all()
        ):
            if (p.status or "").lower() in WHOP_PAID_STATUSES:
                total_cents += int(stored_or_raw_amount_cents(p) or 0)
    except Exception:
        db.rollback()

    try:
        pay_ts = func.timezone("UTC", func.coalesce(ManualPayment.payment_date, ManualPayment.created_at))
        row = (
            db.query(func.coalesce(func.sum(ManualPayment.amount_cents), 0))
            .filter(ManualPayment.org_id == org_id, pay_ts >= since_dt, pay_ts <= now)
            .scalar()
        )
        total_cents += int(row or 0)
    except Exception:
        db.rollback()

    return total_cents / 100.0


def projected_mtd_cash_usd(mtd_cash: float, *, now: Optional[datetime] = None) -> float:
    now = now or _now()
    day = max(1, now.day)
    days_in_month = calendar.monthrange(now.year, now.month)[1]
    return (mtd_cash / day) * days_in_month


def pacing_big_month(
    mtd_cash: float,
    prior_30d_cash: float,
    *,
    now: Optional[datetime] = None,
) -> bool:
    """True when projected MTD ≥ ratio × prior-30d AND ≥ min USD, after min day-of-month."""
    now = now or _now()
    min_day = int(getattr(settings, "VSL_FULFILLMENT_PACING_MIN_DAY", 10) or 10)
    if now.day < min_day:
        return False
    projected = projected_mtd_cash_usd(mtd_cash, now=now)
    min_usd = float(getattr(settings, "VSL_FULFILLMENT_PACING_MIN_USD", 5000.0) or 5000.0)
    ratio = float(getattr(settings, "VSL_FULFILLMENT_PACING_RATIO", 1.3) or 1.3)
    return projected >= min_usd and projected >= (ratio * float(prior_30d_cash or 0.0))


def days_until_program_end(org: Organization, client: Optional[Client] = None, *, today: Optional[date] = None) -> Optional[int]:
    today = today or _now().date()
    end = _as_date(getattr(org, "program_end_date", None))
    if end is None and client is not None:
        end = _as_date(getattr(client, "program_end_date", None))
    if end is None:
        return None
    return (end - today).days


def program_day_number(org: Organization, client: Optional[Client] = None, *, today: Optional[date] = None) -> Optional[int]:
    today = today or _now().date()
    start = _as_date(getattr(org, "program_start_date", None))
    if start is None and client is not None:
        start = _as_date(getattr(client, "program_start_date", None))
    if start is None:
        return None
    return (today - start).days + 1


def touches_in_cycle(
    db: Session, *, org_id: uuid.UUID, path: str, cycle_key: str
) -> List[VslFulfillmentDelivery]:
    return (
        db.query(VslFulfillmentDelivery)
        .filter(
            VslFulfillmentDelivery.org_id == org_id,
            VslFulfillmentDelivery.path == path,
            VslFulfillmentDelivery.cycle_key == cycle_key,
        )
        .order_by(VslFulfillmentDelivery.created_at.asc())
        .all()
    )


def cooldown_blocks(
    db: Session, *, org_id: uuid.UUID, path: str, now: Optional[datetime] = None
) -> bool:
    """True when a delivery for this org+path is still inside its cooldown window."""
    now = now or _now()
    row = (
        db.query(VslFulfillmentDelivery.id)
        .filter(
            VslFulfillmentDelivery.org_id == org_id,
            VslFulfillmentDelivery.path == path,
            VslFulfillmentDelivery.cooldown_until > now,
        )
        .order_by(VslFulfillmentDelivery.created_at.desc())
        .first()
    )
    return row is not None


def can_send_touch(
    db: Session,
    *,
    org_id: uuid.UUID,
    path: str,
    cycle_key: str,
    touch_kind: str,
    now: Optional[datetime] = None,
) -> Tuple[bool, str]:
    now = now or _now()
    existing = touches_in_cycle(db, org_id=org_id, path=path, cycle_key=cycle_key)
    kinds = {r.touch_kind for r in existing}
    if touch_kind == VslTouchKind.INITIAL.value:
        if VslTouchKind.INITIAL.value in kinds:
            return False, "initial already sent this cycle"
        if len(existing) >= 2:
            return False, "max 2 touches per contract cycle"
        # Cooldown only blocks a *new* initial after a recent send (e.g. prior cycle).
        if cooldown_blocks(db, org_id=org_id, path=path, now=now) and not existing:
            return False, "cooldown active"
        return True, "ok"
    if touch_kind == VslTouchKind.T14_NUDGE.value:
        if VslTouchKind.T14_NUDGE.value in kinds:
            return False, "t14 already sent this cycle"
        initial = next((r for r in existing if r.touch_kind == VslTouchKind.INITIAL.value), None)
        if initial is None:
            return False, "t14 requires prior initial"
        if initial.clicked_at or initial.booked_at:
            return False, "initial already clicked/booked"
        if len(existing) >= 2:
            return False, "max 2 touches per contract cycle"
        return True, "ok"
    return False, "unknown touch kind"


def resolve_linked_pair(
    db: Session, *, client_id: Optional[uuid.UUID] = None, org_id: Optional[uuid.UUID] = None
) -> Tuple[Optional[Client], Optional[Organization]]:
    """Resolve (pipeline client, consulting org) from either side of the email link."""
    from app.services.client_org_link import linked_client_for_org, linked_org_for_client

    client: Optional[Client] = None
    org: Optional[Organization] = None
    if client_id is not None:
        client = db.query(Client).filter(Client.id == client_id).first()
        if client is not None:
            org = linked_org_for_client(db, client)
    if org is None and org_id is not None:
        org = db.query(Organization).filter(Organization.id == org_id).first()
        if org is not None and client is None:
            client = linked_client_for_org(db, org)
    return client, org


def deliver_vsl(
    db: Session,
    *,
    client: Client,
    org: Organization,
    path: str,
    trigger_reason: str,
    touch_kind: str = VslTouchKind.INITIAL.value,
    now: Optional[datetime] = None,
) -> Optional[VslFulfillmentDelivery]:
    """Attempt one multi-channel VSL delivery. Returns the row if inserted, else None."""
    now = now or _now()
    target = vsl_url_for_path(path)
    if not target:
        LOG.info("vsl fulfillment skipped path=%s reason=url_not_configured", path)
        return None

    tier = canonical_offer_tier(getattr(org, "consulting_tier", None))
    if path == VslFulfillmentPath.CONSULTING_TO_DFY.value and tier != CONSULTING:
        return None
    if path == VslFulfillmentPath.DFY_TO_RETAINER.value and tier != DFY:
        return None
    if tier == RETAINER or tier is None:
        return None

    if not is_active_paying_client(db, client):
        LOG.info(
            "vsl fulfillment suppressed client=%s org=%s reason=not_active_paying",
            client.id,
            org.id,
        )
        return None

    cycle = cycle_key_for(org, client)
    ok, why = can_send_touch(
        db, org_id=org.id, path=path, cycle_key=cycle, touch_kind=touch_kind, now=now
    )
    if not ok:
        LOG.info(
            "vsl fulfillment blocked org=%s path=%s touch=%s reason=%s",
            org.id,
            path,
            touch_kind,
            why,
        )
        return None

    token = _new_click_token()
    idem = _idempotency_key(org_id=org.id, path=path, touch_kind=touch_kind, cycle_key=cycle)
    cooldown_until = now + timedelta(days=_cooldown_days())
    tracked = tracked_vsl_url(token)
    copy = PATH_COPY.get(path) or PATH_COPY[VslFulfillmentPath.CONSULTING_TO_DFY.value]

    notice = OwnerOrgNotice(
        org_id=org.id,
        title=copy["title"][:200],
        body=copy["body"],
        cta_url=tracked,
        cta_label=copy["cta_label"][:80],
        created_by=None,
    )
    db.add(notice)
    db.flush()

    row = VslFulfillmentDelivery(
        id=uuid.uuid4(),
        org_id=org.id,
        client_id=client.id,
        path=path,
        trigger_reason=trigger_reason,
        touch_kind=touch_kind,
        cycle_key=cycle,
        idempotency_key=idem,
        click_token=token,
        target_vsl_url=target,
        offer_tier=tier,
        notice_id=notice.id,
        email_to=(client.email or "").strip().lower() or None,
        created_at=now,
        cooldown_until=cooldown_until,
    )

    # DB-level idempotency: ON CONFLICT DO NOTHING on idempotency_key.
    stmt = (
        pg_insert(VslFulfillmentDelivery)
        .values(
            id=row.id,
            org_id=row.org_id,
            client_id=row.client_id,
            path=row.path,
            trigger_reason=row.trigger_reason,
            touch_kind=row.touch_kind,
            cycle_key=row.cycle_key,
            idempotency_key=row.idempotency_key,
            click_token=row.click_token,
            target_vsl_url=row.target_vsl_url,
            offer_tier=row.offer_tier,
            notice_id=row.notice_id,
            email_to=row.email_to,
            created_at=row.created_at,
            cooldown_until=row.cooldown_until,
        )
        .on_conflict_do_nothing(index_elements=["idempotency_key"])
        .returning(VslFulfillmentDelivery.id)
    )
    inserted = db.execute(stmt).scalar()
    if not inserted:
        # Rollback the orphan notice from a raced/duplicate insert.
        db.delete(notice)
        db.flush()
        LOG.info("vsl fulfillment idempotent skip org=%s path=%s key=%s", org.id, path, idem)
        return None

    db.flush()

    # Discord (private channel on client.meta, else fulfillment_vsl mapping on consulting org / main org)
    discord_ok = _dispatch_discord(
        db,
        client=client,
        org=org,
        title=copy["discord_title"],
        description=copy["body"],
        tracked_url=tracked,
        cta_label=copy["cta_label"],
    )
    if discord_ok:
        row.discord_sent_at = now
        db.query(VslFulfillmentDelivery).filter(VslFulfillmentDelivery.id == row.id).update(
            {"discord_sent_at": now}, synchronize_session=False
        )

    email_ok = _dispatch_email(
        to_email=row.email_to,
        to_name=_client_display_name(client),
        subject=copy["email_subject"],
        title=copy["title"],
        body=copy["body"],
        tracked_url=tracked,
        cta_label=copy["cta_label"],
    )
    if email_ok:
        row.email_sent_at = now
        db.query(VslFulfillmentDelivery).filter(VslFulfillmentDelivery.id == row.id).update(
            {"email_sent_at": now}, synchronize_session=False
        )

    db.flush()
    LOG.info(
        "vsl fulfillment delivered org=%s client=%s path=%s reason=%s touch=%s discord=%s email=%s",
        org.id,
        client.id,
        path,
        trigger_reason,
        touch_kind,
        discord_ok,
        email_ok,
    )
    return row


def _client_display_name(client: Client) -> Optional[str]:
    parts = [
        (getattr(client, "first_name", None) or "").strip(),
        (getattr(client, "last_name", None) or "").strip(),
    ]
    name = " ".join(p for p in parts if p).strip()
    return name or None


def _dispatch_discord(
    db: Session,
    *,
    client: Client,
    org: Organization,
    title: str,
    description: str,
    tracked_url: str,
    cta_label: str,
) -> bool:
    from app.api.deps import MAIN_ORG_ID
    from app.services.discord_notify import send_discord_event, send_discord_to_channel

    fields = [("CTA", cta_label), ("Link", tracked_url)]
    channel_id = client_private_discord_channel_id(client)
    if channel_id:
        ok, _ = send_discord_to_channel(
            channel_id,
            title=title,
            description=description,
            fields=fields,
            url=tracked_url,
            event_type=DISCORD_EVENT_TYPE,
        )
        if ok:
            return True

    for oid in (org.id, MAIN_ORG_ID):
        ok, reason = send_discord_event(
            db,
            oid,
            DISCORD_EVENT_TYPE,
            title=title,
            description=description,
            fields=fields,
            url=tracked_url,
        )
        if ok:
            return True
        if reason not in ("bot not configured", "no channel mapped for this event type"):
            LOG.warning("vsl discord send failed org=%s reason=%s", oid, reason)
    return False


def _dispatch_email(
    *,
    to_email: Optional[str],
    to_name: Optional[str],
    subject: str,
    title: str,
    body: str,
    tracked_url: str,
    cta_label: str,
) -> bool:
    if not to_email:
        return False
    from app.services.onboarding_email import send_onboarding_email

    html = f"""
    <p>{body}</p>
    <p><a href="{tracked_url}">{cta_label}</a></p>
    <p style="color:#666;font-size:12px;">If the button does not work, open: {tracked_url}</p>
    """
    try:
        return bool(
            send_onboarding_email(
                to_email,
                subject,
                html,
                to_name=(to_name or "").strip() or None,
            )
        )
    except Exception:
        LOG.exception("vsl fulfillment email failed to=%s", to_email)
        return False


# ---------------------------------------------------------------------------
# Trigger entry points
# ---------------------------------------------------------------------------


def on_call_insight_win(
    db: Session,
    *,
    org_id: uuid.UUID,
    client_id: uuid.UUID,
    insight_id: uuid.UUID,
) -> Optional[VslFulfillmentDelivery]:
    """Path 1 win / Path 2 Day-45+ win from a completed ClientCallInsight."""
    insight = db.query(ClientCallInsight).filter(ClientCallInsight.id == insight_id).first()
    if not insight or insight.status != "complete":
        return None
    if not _insight_has_win_signal(insight.insight_json if isinstance(insight.insight_json, dict) else {}):
        return None

    # Insights are stored against the pipeline org (usually MAIN_ORG).
    client = db.query(Client).filter(Client.id == client_id).first()
    if client is None:
        return None
    from app.services.client_org_link import linked_org_for_client

    consulting_org = linked_org_for_client(db, client)
    if consulting_org is None:
        return None

    tier = canonical_offer_tier(consulting_org.consulting_tier)
    path = path_for_offer_tier(tier)
    if not path:
        return None

    if path == VslFulfillmentPath.CONSULTING_TO_DFY.value:
        return deliver_vsl(
            db,
            client=client,
            org=consulting_org,
            path=path,
            trigger_reason=VslTriggerReason.WIN_LOGGED.value,
        )

    # Path 2: win only counts after Day 45 of the program.
    day_n = program_day_number(consulting_org, client)
    min_day = int(getattr(settings, "VSL_FULFILLMENT_ROI_WIN_MIN_DAY", 45) or 45)
    if day_n is None or day_n < min_day:
        return None
    return deliver_vsl(
        db,
        client=client,
        org=consulting_org,
        path=path,
        trigger_reason=VslTriggerReason.MILESTONE_ROI_WIN.value,
    )


def on_lifecycle_offboarding(
    db: Session,
    *,
    org_id: uuid.UUID,
    client_id: uuid.UUID,
) -> Optional[VslFulfillmentDelivery]:
    """Manual / progress transition into offboarding → initial VSL for the org's path."""
    client = db.query(Client).filter(Client.id == client_id).first()
    if client is None:
        return None
    from app.services.client_org_link import linked_org_for_client

    consulting_org = linked_org_for_client(db, client)
    if consulting_org is None:
        return None
    path = path_for_offer_tier(consulting_org.consulting_tier)
    if not path:
        return None
    return deliver_vsl(
        db,
        client=client,
        org=consulting_org,
        path=path,
        trigger_reason=VslTriggerReason.OFFBOARDING_LIFECYCLE.value,
        touch_kind=VslTouchKind.INITIAL.value,
    )


def maybe_deliver_offboarding_date(
    db: Session,
    *,
    client: Client,
    org: Organization,
    days_left: int,
) -> Optional[VslFulfillmentDelivery]:
    path = path_for_offer_tier(org.consulting_tier)
    if not path:
        return None
    if days_left == 30:
        return deliver_vsl(
            db,
            client=client,
            org=org,
            path=path,
            trigger_reason=VslTriggerReason.OFFBOARDING_T30.value,
            touch_kind=VslTouchKind.INITIAL.value,
        )
    if days_left == 14:
        return deliver_vsl(
            db,
            client=client,
            org=org,
            path=path,
            trigger_reason=VslTriggerReason.OFFBOARDING_T14.value,
            touch_kind=VslTouchKind.T14_NUDGE.value,
        )
    return None


def maybe_deliver_pacing(
    db: Session, *, client: Client, org: Organization, now: Optional[datetime] = None
) -> Optional[VslFulfillmentDelivery]:
    if canonical_offer_tier(org.consulting_tier) != CONSULTING:
        return None
    now = now or _now()
    mtd, prior = org_mtd_and_prior_30d_cash_usd(db, org.id, now=now)
    if not pacing_big_month(mtd, prior, now=now):
        return None
    return deliver_vsl(
        db,
        client=client,
        org=org,
        path=VslFulfillmentPath.CONSULTING_TO_DFY.value,
        trigger_reason=VslTriggerReason.PACING_BIG_MONTH.value,
    )


def maybe_deliver_roi_cash(
    db: Session, *, client: Client, org: Organization, now: Optional[datetime] = None
) -> Optional[VslFulfillmentDelivery]:
    if canonical_offer_tier(org.consulting_tier) != DFY:
        return None
    start = _as_date(org.program_start_date) or _as_date(getattr(client, "program_start_date", None))
    if start is None:
        return None
    cash = org_cash_since_usd(db, org.id, start, now=now)
    threshold = float(getattr(settings, "VSL_FULFILLMENT_ROI_CASH_USD", 10000.0) or 10000.0)
    if cash < threshold:
        return None
    return deliver_vsl(
        db,
        client=client,
        org=org,
        path=VslFulfillmentPath.DFY_TO_RETAINER.value,
        trigger_reason=VslTriggerReason.MILESTONE_ROI_CASH.value,
    )


def flush_due_vsl_fulfillments(db: Session, *, now: Optional[datetime] = None) -> int:
    """Daily-ish sweep: T-30/T-14 offboarding, consulting pacing, DFY ROI cash.

    Returns the number of deliveries inserted.
    """
    from app.services.client_org_link import linked_client_for_org

    now = now or _now()
    today = now.date()
    delivered = 0

    orgs = (
        db.query(Organization)
        .filter(
            Organization.consulting_tier.in_([CONSULTING, DFY, "pro_consulting", "core_consulting"])
        )
        .all()
    )
    for org in orgs:
        tier = canonical_offer_tier(org.consulting_tier)
        if tier not in (CONSULTING, DFY):
            continue
        # Skip paths with no configured VSL URL (safe no-op).
        path = path_for_offer_tier(tier)
        if not path or not vsl_url_for_path(path):
            continue

        client = linked_client_for_org(db, org)
        if client is None or not is_active_paying_client(db, client):
            continue

        try:
            days_left = days_until_program_end(org, client, today=today)
            if days_left in (30, 14):
                row = maybe_deliver_offboarding_date(
                    db, client=client, org=org, days_left=days_left
                )
                if row is not None:
                    db.commit()
                    delivered += 1

            if tier == CONSULTING:
                row = maybe_deliver_pacing(db, client=client, org=org, now=now)
                if row is not None:
                    db.commit()
                    delivered += 1
            elif tier == DFY:
                row = maybe_deliver_roi_cash(db, client=client, org=org, now=now)
                if row is not None:
                    db.commit()
                    delivered += 1
        except Exception:
            LOG.exception("vsl fulfillment sweep failed org=%s", org.id)
            try:
                db.rollback()
            except Exception:
                pass
            continue

    return delivered


def record_vsl_click(
    db: Session, token: str, *, now: Optional[datetime] = None
) -> Optional[VslFulfillmentDelivery]:
    """Mark click, ping ops Discord, return the delivery (for redirect)."""
    now = now or _now()
    token = (token or "").strip()
    if not token:
        return None
    row = (
        db.query(VslFulfillmentDelivery)
        .filter(VslFulfillmentDelivery.click_token == token)
        .first()
    )
    if row is None:
        return None
    first_click = row.clicked_at is None
    if first_click:
        row.clicked_at = now
        db.flush()
    if first_click:
        _ping_ops_on_click(db, row, now=now)
    return row


def _ping_ops_on_click(
    db: Session, row: VslFulfillmentDelivery, *, now: Optional[datetime] = None
) -> None:
    from app.services.discord_notify import post_ops_webhook

    now = now or _now()
    org = db.query(Organization).filter(Organization.id == row.org_id).first()
    client = db.query(Client).filter(Client.id == row.client_id).first()
    name = (org.name if org else None) or (_client_display_name(client) if client else None) or "Unknown"
    ts = (row.clicked_at or now).isoformat() + "Z"
    try:
        post_ops_webhook(
            title="VSL clicked — reach out now",
            description=f"**{name}** opened the fulfillment VSL.",
            fields=[
                ("Client", name),
                ("Tier", row.offer_tier or "—"),
                ("Path", row.path),
                ("Trigger", row.trigger_reason),
                ("When", ts),
            ],
        )
    except Exception:
        LOG.exception("ops webhook ping failed delivery=%s", row.id)


def get_vsl_settings_public() -> Dict[str, Any]:
    """Owner-readable VSL URL config (no secrets)."""
    return {
        "consulting_to_dfy_url": vsl_url_for_path(VslFulfillmentPath.CONSULTING_TO_DFY.value),
        "dfy_to_retainer_url": vsl_url_for_path(VslFulfillmentPath.DFY_TO_RETAINER.value),
        "cooldown_days": _cooldown_days(),
        "pacing_min_usd": float(getattr(settings, "VSL_FULFILLMENT_PACING_MIN_USD", 5000.0) or 5000.0),
        "pacing_ratio": float(getattr(settings, "VSL_FULFILLMENT_PACING_RATIO", 1.3) or 1.3),
        "pacing_min_day": int(getattr(settings, "VSL_FULFILLMENT_PACING_MIN_DAY", 10) or 10),
        "roi_cash_usd": float(getattr(settings, "VSL_FULFILLMENT_ROI_CASH_USD", 10000.0) or 10000.0),
        "roi_win_min_day": int(getattr(settings, "VSL_FULFILLMENT_ROI_WIN_MIN_DAY", 45) or 45),
        "ops_webhook_configured": bool(
            (getattr(settings, "DISCORD_SWEEP_OPS_WEBHOOK", None) or "").strip()
        ),
    }

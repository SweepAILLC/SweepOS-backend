"""
Logic-based client/lead health scoring. Designed so factors can be fed into an AI layer later
for referral/testimonial/retention/upsell recommendations.
"""
from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
import uuid

from sqlalchemy import text
from sqlalchemy.orm import Session, defer

from app.models.client import Client
from app.models.client_checkin import ClientCheckIn
from app.models.stripe_payment import StripePayment
from app.models.stripe_treasury_transaction import StripeTreasuryTransaction
from app.models.event import Event
from app.utils.stripe_helpers import extract_email_from_payment_raw


def _factor_show_rate(db: Session, client_id: uuid.UUID, org_id: uuid.UUID) -> Dict[str, Any]:
    """
    Show rate / check-in rate: of past scheduled (non-cancelled) check-ins, what share were attended (completed, not no-show).
    """
    now = datetime.now(timezone.utc)
    past = db.query(ClientCheckIn).options(
        defer(ClientCheckIn.is_sales_call),
        defer(ClientCheckIn.sale_closed),
    ).filter(
        ClientCheckIn.client_id == client_id,
        ClientCheckIn.org_id == org_id,
        ClientCheckIn.cancelled == False,
        ClientCheckIn.start_time <= now,
    ).all()

    total = len(past)
    attended = sum(1 for c in past if c.completed and not getattr(c, "no_show", False))

    rate = (attended / total * 100.0) if total else None
    return {
        "key": "show_rate",
        "label": "Show / check-in rate",
        "value": round(rate, 1) if rate is not None else None,
        "raw": {"scheduled": total, "attended": attended},
        "unit": "percent",
        "description": f"{attended} of {total} past check-ins attended" if total else "No past check-ins",
    }


def _factor_failed_payments(db: Session, client_id: uuid.UUID, org_id: uuid.UUID) -> Dict[str, Any]:
    """Count of failed Stripe/Whop payments for this client (by client_id or by email match)."""
    from app.models.whop_payment import WhopPayment
    from app.services.whop_sync import WHOP_FAILED_STATUSES, _payer_email

    # Directly linked
    count = db.query(StripePayment).filter(
        StripePayment.client_id == client_id,
        StripePayment.org_id == org_id,
        StripePayment.status == "failed",
    ).count()
    count += (
        db.query(WhopPayment)
        .filter(
            WhopPayment.client_id == client_id,
            WhopPayment.org_id == org_id,
            WhopPayment.status.in_(tuple(WHOP_FAILED_STATUSES)),
        )
        .count()
    )

    # Include unlinked payments that match client email (primary or additional)
    client = db.query(Client).filter(Client.id == client_id, Client.org_id == org_id).first()
    if client:
        all_emails = client.get_all_emails_normalized()
        if all_emails:
            unlinked = db.query(StripePayment).filter(
                StripePayment.client_id.is_(None),
                StripePayment.org_id == org_id,
                StripePayment.status == "failed",
            ).all()
            for p in unlinked:
                if p.raw_event:
                    email = extract_email_from_payment_raw(p.raw_event)
                    if email and re.sub(r'\s+', '', email.lower().strip()) in all_emails:
                        count += 1
            unlinked_whop = db.query(WhopPayment).filter(
                WhopPayment.client_id.is_(None),
                WhopPayment.org_id == org_id,
                WhopPayment.status.in_(tuple(WHOP_FAILED_STATUSES)),
            ).all()
            for wp in unlinked_whop:
                raw = wp.raw if isinstance(wp.raw, dict) else {}
                email = _payer_email(raw) if raw else None
                if email and re.sub(r'\s+', '', email.lower().strip()) in all_emails:
                    count += 1

            # Include Treasury void transactions (failed payments) by customer_email
            # Savepoint: if this query fails (e.g. a schema without the native enum), only it
            # rolls back, not the caller's transaction.
            try:
                with db.begin_nested():
                    treasury_voids = db.query(StripeTreasuryTransaction).filter(
                        StripeTreasuryTransaction.org_id == org_id,
                        text("stripe_treasury_transactions.status = 'void'::treasurytransactionstatus"),
                        StripeTreasuryTransaction.customer_email.isnot(None),
                    ).all()
                for t in treasury_voids:
                    if t.customer_email and re.sub(r'\s+', '', t.customer_email.lower().strip()) in all_emails:
                        count += 1
            except Exception:
                pass

    return {
        "key": "failed_payments",
        "label": "Failed payments",
        "value": count,
        "raw": {"count": count},
        "unit": "count",
        "description": f"{count} failed payment(s)" if count else "No failed payments",
    }


def _factor_program_timeline(client: Client) -> Dict[str, Any]:
    """
    Where they are on program: program_progress_percent if they have a program;
    otherwise tenure (days as client since created_at).
    """
    if client.program_start_date and (client.program_duration_days or client.program_end_date):
        progress = client.program_progress_percent
        if progress is None and hasattr(client, "calculate_progress"):
            progress = client.calculate_progress()
        return {
            "key": "program_timeline",
            "label": "Program progress",
            "value": round(float(progress), 1) if progress is not None else None,
            "raw": {
                "program_start_date": client.program_start_date.isoformat() if client.program_start_date else None,
                "program_end_date": client.program_end_date.isoformat() if getattr(client, "program_end_date", None) else None,
                "program_duration_days": client.program_duration_days,
                "progress_percent": float(progress) if progress is not None else None,
            },
            "unit": "percent",
            "description": f"{progress:.0f}% through program" if progress is not None else "No program set",
        }
    # Tenure: days as client
    created = client.created_at or datetime.utcnow()
    if hasattr(created, "replace") and getattr(created, "tzinfo", None) is None:
        created = created.replace(tzinfo=timezone.utc)
    now = datetime.now(timezone.utc)
    tenure_days = max(0, (now - created).days)
    return {
        "key": "program_timeline",
        "label": "Tenure (days as client)",
        "value": tenure_days,
        "raw": {"tenure_days": tenure_days, "created_at": client.created_at.isoformat() if client.created_at else None},
        "unit": "days",
        "description": f"{tenure_days} days as client",
    }


def _factor_days_since_last_contact(
    db: Session, client_id: uuid.UUID, org_id: uuid.UUID
) -> Dict[str, Any]:
    """
    Time since last contact: latest of funnel/email events (Event) or completed check-in (ClientCheckIn).
    """
    # Latest event (funnel, message, etc.) for this client
    latest_event = (
        db.query(Event)
        .filter(Event.client_id == client_id, Event.org_id == org_id)
        .order_by(Event.occurred_at.desc())
        .limit(1)
        .first()
    )
    # Latest completed check-in
    latest_checkin = (
        db.query(ClientCheckIn)
        .options(
            defer(ClientCheckIn.is_sales_call),
            defer(ClientCheckIn.sale_closed),
        )
        .filter(
            ClientCheckIn.client_id == client_id,
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.completed == True,
        )
        .order_by(ClientCheckIn.start_time.desc())
        .limit(1)
        .first()
    )

    candidates = []
    if latest_event and latest_event.occurred_at:
        candidates.append(latest_event.occurred_at)
    if latest_checkin and latest_checkin.start_time:
        candidates.append(latest_checkin.start_time)

    if not candidates:
        return {
            "key": "days_since_last_contact",
            "label": "Days since last contact",
            "value": None,
            "raw": {"last_contact_at": None},
            "unit": "days",
            "description": "No contact events or check-ins found",
        }

    last_contact = max(candidates)
    if getattr(last_contact, "tzinfo", None) is None:
        last_contact = last_contact.replace(tzinfo=timezone.utc)
    now = datetime.now(timezone.utc)
    days = max(0, (now - last_contact).days)

    return {
        "key": "days_since_last_contact",
        "label": "Days since last contact",
        "value": days,
        "raw": {"last_contact_at": last_contact.isoformat(), "days": days},
        "unit": "days",
        "description": f"{days} days since last contact",
    }


# A client in the program with no 1:1 call booked for this long is slipping. Past the
# "poor" and "failing" marks the score is capped, so other good signals can't hide it.
NO_CALL_WARN_DAYS = 30
NO_CALL_POOR_DAYS = 45
NO_CALL_FAILING_DAYS = 60
NO_CALL_POOR_CAP = 49.0  # grade D
NO_CALL_FAILING_CAP = 34.0  # grade F
_IN_PROGRAM_STATES = {"active", "offboarding"}


def _aware(dt: datetime) -> datetime:
    return dt.replace(tzinfo=timezone.utc) if getattr(dt, "tzinfo", None) is None else dt


def _factor_days_since_coaching_call(db: Session, client: Client, org_id: uuid.UUID) -> Dict[str, Any]:
    """
    Days since the client last had a 1:1 (non-sales) call on the calendar. A future booking
    counts as 0. Only scored for clients in the program, and only when the org's calendar
    has any 1:1 bookings at all, so orgs without a calendar connection aren't penalised.
    """
    base = {"key": "days_since_coaching_call", "label": "Days since 1:1 call booked", "unit": "days"}
    state = str(getattr(client.lifecycle_state, "value", client.lifecycle_state) or "").lower()
    if state not in _IN_PROGRAM_STATES:
        return {**base, "value": None, "raw": {"applies": False}, "description": "Not in the program"}

    one_on_one = (
        db.query(ClientCheckIn.start_time)
        .filter(
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.cancelled == False,  # noqa: E712
            ClientCheckIn.is_sales_call == False,  # noqa: E712
        )
    )
    if one_on_one.first() is None:
        return {**base, "value": None, "raw": {"applies": False}, "description": "No 1:1 calls tracked for this org"}

    now = datetime.now(timezone.utc)
    mine = one_on_one.filter(ClientCheckIn.client_id == client.id)
    upcoming = mine.filter(ClientCheckIn.start_time > now).order_by(ClientCheckIn.start_time.asc()).first()
    if upcoming is not None:
        nxt = _aware(upcoming[0])
        return {
            **base,
            "value": 0,
            "raw": {"applies": True, "next_call_at": nxt.isoformat(), "days": 0},
            "description": f"Next 1:1 call booked for {nxt.date().isoformat()}",
        }
    last = mine.filter(ClientCheckIn.start_time <= now).order_by(ClientCheckIn.start_time.desc()).first()
    if last is not None:
        anchor, what = _aware(last[0]), "last 1:1 call"
    else:
        # Never booked: count from when they started (program start, else when they were added).
        start = client.program_start_date or client.created_at or now
        anchor = _aware(start if isinstance(start, datetime) else datetime.combine(start, datetime.min.time()))
        what = "start, no 1:1 call booked yet"
    days = max(0, (now - anchor).days)
    return {
        **base,
        "value": days,
        "raw": {"applies": True, "last_call_at": anchor.isoformat() if last is not None else None, "days": days},
        "description": f"{days} days since {what}; nothing booked",
    }


def no_call_cap(factors: List[Dict[str, Any]]) -> Optional[float]:
    """Highest score allowed given how long no 1:1 call has been booked (None = no cap)."""
    for f in factors:
        if f.get("key") == "days_since_coaching_call" and isinstance(f.get("value"), (int, float)):
            if f["value"] >= NO_CALL_FAILING_DAYS:
                return NO_CALL_FAILING_CAP
            if f["value"] >= NO_CALL_POOR_DAYS:
                return NO_CALL_POOR_CAP
    return None


def _score_from_factors(
    factors: List[Dict[str, Any]],
    campaign_open_rate: Optional[float],
    emails_sent: Optional[int] = None,
) -> float:
    """
    Combine factors into a 0–100 health score. Logic-based; tuned so AI can override later.
    - show_rate: higher is better (weight ~25)
    - email (campaign) open rate: higher is better (weight ~20); only applied when emails were sent.
    - failed_payments: lower is better (weight ~25)
    - program_timeline: used for context, not penalizing
    - days_since_last_contact: lower is better (weight ~30)
    """
    score = 50.0  # baseline

    for f in factors:
        key = f.get("key")
        value = f.get("value")
        raw = f.get("raw") or {}

        if key == "show_rate" and value is not None:
            score += (value / 100.0 - 0.5) * 50
        if key == "failed_payments":
            count = raw.get("count", 0) or 0
            if count >= 2:
                score -= 25
            elif count == 1:
                score -= 12
        if key == "days_since_coaching_call" and value is not None:
            if value <= 21:
                score += 5
            elif value >= NO_CALL_FAILING_DAYS:
                score -= 30
            elif value >= NO_CALL_POOR_DAYS:
                score -= 20
            elif value >= NO_CALL_WARN_DAYS:
                score -= 10
        if key == "days_since_last_contact" and value is not None:
            if value <= 7:
                score += 15
            elif value <= 30:
                score += 5
            elif value <= 60:
                score -= 5
            else:
                score -= 20

    if campaign_open_rate is not None and (emails_sent is None or emails_sent > 0):
        score += (campaign_open_rate / 100.0 - 0.25) * 40

    cap = no_call_cap(factors)
    if cap is not None:
        score = min(score, cap)

    return max(0.0, min(100.0, round(score, 1)))


def compute_health_factors(
    db: Session, client: Client, org_id: uuid.UUID
) -> List[Dict[str, Any]]:
    """Compute all DB-backed factors for a client. Caller can add email_open_rate from Brevo."""
    factors = [
        _factor_show_rate(db, client.id, org_id),
        _factor_failed_payments(db, client.id, org_id),
        _factor_program_timeline(client),
        _factor_days_since_last_contact(db, client.id, org_id),
        _factor_days_since_coaching_call(db, client, org_id),
    ]
    return factors


def _grade_from_score(score: float) -> str:
    if score >= 80:
        return "A"
    if score >= 65:
        return "B"
    if score >= 50:
        return "C"
    if score >= 35:
        return "D"
    return "F"


def assemble_factors_and_logic_score(
    db: Session,
    client: Client,
    org_id: uuid.UUID,
    brevo_email_stats: Optional[Dict[str, Any]] = None,
) -> Tuple[List[Dict[str, Any]], float, str]:
    """
    Build the same factors list as get_health_score (including optional Brevo block) and logic score/grade.
    """
    campaign_open = brevo_email_stats.get("campaign_open_rate") if brevo_email_stats else None
    emails_sent = brevo_email_stats.get("messages_sent") if brevo_email_stats else None

    factors = compute_health_factors(db, client, org_id)
    score = _score_from_factors(factors, campaign_open, emails_sent)
    grade = _grade_from_score(score)

    if brevo_email_stats is not None:
        messages_sent = brevo_email_stats.get("messages_sent", 0)
        campaign_open = brevo_email_stats.get("campaign_open_rate")
        campaign_click = brevo_email_stats.get("campaign_click_rate")
        trans_open = brevo_email_stats.get("trans_open_rate")
        trans_click = brevo_email_stats.get("trans_click_rate")

        parts = []
        if messages_sent > 0 and campaign_open is not None:
            open_str = f"{campaign_open:.0f}% open"
            click_str = f"{campaign_click:.0f}% click" if campaign_click is not None else "—% click"
            parts.append(f"Campaign: {open_str}, {click_str} ({messages_sent} sent)")
        elif messages_sent == 0:
            parts.append("Campaign: no emails sent (not used in score)")
        if trans_open is not None or trans_click is not None:
            to = f"{trans_open:.0f}% open" if trans_open is not None else "—% open"
            tc = f"{trans_click:.0f}% click" if trans_click is not None else "—% click"
            parts.append(f"Transactional: {to}, {tc}")
        description = "Brevo, last 90 days. " + "; ".join(parts) if parts else "No Brevo data"

        value_for_display = round(campaign_open, 1) if campaign_open is not None and messages_sent > 0 else None
        factors.append({
            "key": "email_open_rate",
            "label": "Email engagement (Brevo)",
            "value": value_for_display,
            "raw": {
                "campaign_open_rate": campaign_open,
                "campaign_click_rate": campaign_click,
                "emails_sent": messages_sent,
                "trans_open_rate": trans_open,
                "trans_click_rate": trans_click,
            },
            "unit": "percent",
            "description": description,
        })

    return factors, score, grade


def get_health_score(
    db: Session,
    client_id: uuid.UUID,
    org_id: uuid.UUID,
    brevo_email_stats: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    Full health score for a client. Returns score (0–100), grade, and factors list.
    brevo_email_stats: optional dict with campaign_open_rate, campaign_click_rate, messages_sent,
                       trans_open_rate, trans_click_rate (from Brevo).
    """
    client = db.query(Client).filter(
        Client.id == client_id,
        Client.org_id == org_id,
    ).first()
    if not client:
        return {}

    factors, score, grade = assemble_factors_and_logic_score(db, client, org_id, brevo_email_stats)

    return {
        "client_id": str(client_id),
        "score": score,
        "grade": grade,
        "factors": factors,
        "computed_at": datetime.utcnow().isoformat() + "Z",
    }

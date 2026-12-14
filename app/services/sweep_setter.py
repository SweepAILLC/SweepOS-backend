"""SWEEP Setter: white-labelled Closeloop AI setter, sold through Sweep's Stripe buy button.

Lifecycle (per org, one sweep_setter_accounts row):
  checkout.session.completed (signed client_reference_id, setter payment link) -> POST /clients -> provisioning
  provisioning, polled on status reads and by the worker      -> live (KPI sync connected)
  invoice.payment_failed                                      -> POST /pause  -> paused
  invoice.paid while paused                                   -> POST /resume -> live
  customer.subscription.deleted                               -> DELETE       -> cancelled
See docs/integrations/SWEEP_SETTER.md.
"""
from __future__ import annotations

import hashlib
import hmac
import logging
import re
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, Optional

from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.organization import Organization
from app.models.sweep_setter_account import SweepSetterAccount, SweepSetterStatus
from app.services import closeloop_partner as partner
from app.services.closeloop_client import (
    CloseloopApiError,
    delete_closeloop_connection,
    get_closeloop_token,
    partner_client_id_from_source,
    token_subdomain,
    upsert_partner_connection,
)

LOG = logging.getLogger(__name__)

CLIENT_DOMAIN = "sweepai.site"
# Status reads re-check a provisioning or failed client at most this often.
REFRESH_EVERY = timedelta(seconds=30)
# Worker retries a failed create at most this often. The open tab still uses REFRESH_EVERY.
FAILED_REFRESH_EVERY = timedelta(minutes=10)
# Session-level lock so a second worker replica does not poll the same rows.
SETTER_REFRESH_LOCK_KEY = 813527
# Stripe keeps a Payment Link / Buy Button client_reference_id only if it is letters, digits,
# "-" and "_" (up to 200 chars) and silently drops anything else, so no dots here.
_REF_PREFIX = "ss1_"


def client_host(slug: str) -> str:
    return f"{slug}.{CLIENT_DOMAIN}"


def _signing_key() -> bytes:
    key = (settings.SECRET_KEY or "").strip().encode()
    if not key:
        raise RuntimeError("SECRET_KEY is not set")
    return key


def client_reference_for_org(org_id: uuid.UUID) -> str:
    """Signed checkout reference for this org. The buy button must use this, not the raw org id."""
    org_s = str(org_id)
    sig = hmac.new(_signing_key(), f"sweep-setter-checkout:{org_s}".encode(), hashlib.sha256).hexdigest()[:32]
    return f"{_REF_PREFIX}{org_s}_{sig}"


def org_id_from_client_reference(raw: Any) -> Optional[uuid.UUID]:
    """Org id from a reference this server minted. A raw UUID, or a bad signature, is refused."""
    text = str(raw or "")
    if not text.startswith(_REF_PREFIX):
        return None
    org_s, dot, sig = text[len(_REF_PREFIX):].rpartition("_")
    if not dot or not org_s:
        return None
    expected = hmac.new(_signing_key(), f"sweep-setter-checkout:{org_s}".encode(), hashlib.sha256).hexdigest()[:32]
    if len(sig) != len(expected) or not hmac.compare_digest(sig, expected):
        return None
    try:
        return uuid.UUID(org_s)
    except ValueError:
        return None


def slug_for_org(org: Organization) -> str:
    """Stable, unique address slug. The partner API returns the existing client for a
    repeated slug, so two orgs with the same name must never share one: suffix the org id."""
    base = re.sub(r"[^a-z0-9]+", "-", (org.name or "").lower()).strip("-")[:40].strip("-") or "coach"
    return f"{base}-{org.id.hex[:6]}"


def get_account(db: Session, org_id: uuid.UUID) -> Optional[SweepSetterAccount]:
    return db.query(SweepSetterAccount).filter(SweepSetterAccount.org_id == org_id).first()


def _account_by_subscription(db: Session, subscription_id: Optional[str]) -> Optional[SweepSetterAccount]:
    if not subscription_id:
        return None
    return (
        db.query(SweepSetterAccount)
        .filter(SweepSetterAccount.stripe_subscription_id == subscription_id)
        .first()
    )


def _apply_partner_status(db: Session, acct: SweepSetterAccount, client: Dict[str, Any]) -> None:
    if isinstance(client.get("id"), int):
        acct.partner_client_id = client["id"]
    remote = str(client.get("status") or "").lower()
    if remote == "live" and acct.status in (SweepSetterStatus.PROVISIONING, SweepSetterStatus.FAILED):
        acct.status = SweepSetterStatus.LIVE
        acct.last_error = None
        _connect_kpi_sync(db, acct)
    elif remote == "failed":
        acct.status = SweepSetterStatus.FAILED
        acct.last_error = str(client.get("error") or "Provisioning failed")[:500]
    acct.last_checked_at = datetime.utcnow()


def _connect_kpi_sync(db: Session, acct: SweepSetterAccount) -> None:
    """Live client: the hourly Closeloop KPI sync now reads it through the partner API."""
    if acct.partner_client_id is None:
        return
    upsert_partner_connection(db, acct.org_id, acct.partner_client_id, client_host(acct.slug))
    try:
        from app.long_jobs import schedule_background_work
        from app.services.closeloop_sync import run_closeloop_sync_background

        schedule_background_work(run_closeloop_sync_background, None, acct.org_id)
    except Exception:
        LOG.exception("sweep setter: initial KPI sync schedule failed org=%s", acct.org_id)


def _disconnect_kpi_sync(db: Session, org_id: uuid.UUID) -> None:
    tok = get_closeloop_token(db, org_id)
    if tok is not None and partner_client_id_from_source(token_subdomain(tok)) is not None:
        delete_closeloop_connection(db, org_id)


def provision(db: Session, acct: SweepSetterAccount, org: Organization) -> None:
    """Create (or re-fetch: the call is idempotent per slug) the partner client. Commits."""
    try:
        client = partner.create_client(
            slug=acct.slug,
            bot_name=org.name or "SWEEP Setter",
            customer_email=acct.customer_email,
            customer_name=org.name,
        )
        acct.status = SweepSetterStatus.PROVISIONING
        acct.last_error = None
        _apply_partner_status(db, acct, client)
    except (CloseloopApiError, partner.PartnerNotConfiguredError) as e:
        LOG.error("sweep setter provision failed org=%s: %s", acct.org_id, e)
        acct.status = SweepSetterStatus.FAILED
        acct.last_error = str(e)[:500]
        acct.last_checked_at = datetime.utcnow()
        db.commit()
        if getattr(e, "status_code", None) == 429:
            raise
        return
    db.commit()


def refresh_account(db: Session, acct: SweepSetterAccount, *, force: bool = False) -> SweepSetterAccount:
    """Re-check a provisioning (or failed) client. No-op otherwise. Commits."""
    if acct.status not in (SweepSetterStatus.PROVISIONING, SweepSetterStatus.FAILED):
        return acct
    if not force and acct.last_checked_at and datetime.utcnow() - acct.last_checked_at < REFRESH_EVERY:
        return acct
    if acct.partner_client_id is None:
        org = db.query(Organization).filter(Organization.id == acct.org_id).first()
        if org is not None:
            provision(db, acct, org)
        return acct
    try:
        _apply_partner_status(db, acct, partner.get_client(acct.partner_client_id))
    except (CloseloopApiError, partner.PartnerNotConfiguredError) as e:
        LOG.warning("sweep setter refresh failed org=%s: %s", acct.org_id, e)
        acct.last_checked_at = datetime.utcnow()
        db.commit()
        if getattr(e, "status_code", None) == 429:
            raise
        return acct
    db.commit()
    return acct


def refresh_provisioning_accounts(db: Session) -> Dict[str, int]:
    """Worker: advance provisioning accounts, and retry failed ones after FAILED_REFRESH_EVERY.

    One replica at a time (session advisory lock). A Closeloop 429 stops the rest of the batch.
    """
    from sqlalchemy import text

    bind = db.get_bind()
    engine = getattr(bind, "engine", bind)
    if engine.dialect.name != "postgresql":
        return _refresh_setter_rows(db)
    # The lock lives on its own connection: refresh_account commits per row, which hands the
    # session's connection back to the pool, so a lock taken there could not be released.
    with engine.connect() as lock_conn:
        if not lock_conn.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": SETTER_REFRESH_LOCK_KEY}).scalar():
            return {"checked": 0}
        try:
            return _refresh_setter_rows(db)
        finally:
            try:
                lock_conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": SETTER_REFRESH_LOCK_KEY})
                lock_conn.commit()
            except Exception:
                # Never let a stuck session lock go back into the pool.
                lock_conn.invalidate()


def _refresh_setter_rows(db: Session) -> Dict[str, int]:
    checked = 0
    rows = (
        db.query(SweepSetterAccount)
        .filter(
            SweepSetterAccount.status.in_(
                (SweepSetterStatus.PROVISIONING, SweepSetterStatus.FAILED)
            )
        )
        .all()
    )
    now = datetime.utcnow()
    for acct in rows:
        if (
            acct.status == SweepSetterStatus.FAILED
            and acct.last_checked_at
            and now - acct.last_checked_at < FAILED_REFRESH_EVERY
        ):
            continue
        try:
            refresh_account(db, acct, force=True)
            checked += 1
        except CloseloopApiError as e:
            if e.status_code == 429:
                LOG.warning(
                    "sweep setter rate limited after %s account(s); pausing this sweep", checked
                )
                break
            db.rollback()
            LOG.exception("sweep setter refresh crashed org=%s", acct.org_id)
        except Exception:
            db.rollback()
            LOG.exception("sweep setter refresh crashed org=%s", acct.org_id)
    return {"checked": checked}


class DemoError(Exception):
    """Owner demo start/reset refused (the message is safe to show)."""


def is_unpaid(acct: SweepSetterAccount) -> bool:
    """Started by a platform owner without Stripe (no checkout session, no subscription)."""
    return not acct.stripe_checkout_session_id and not acct.stripe_subscription_id


def start_without_payment(db: Session, org: Organization, email: Optional[str]) -> SweepSetterAccount:
    """Owner demo: run the real onboarding (POST /clients and so on) with no Stripe
    purchase. Refused when the org already has a setter. Commits."""
    acct = get_account(db, org.id)
    if acct is not None and acct.status in (
        SweepSetterStatus.LIVE,
        SweepSetterStatus.PAUSED,
        SweepSetterStatus.PROVISIONING,
    ):
        raise DemoError("This organization already has SWEEP Setter.")
    if acct is not None and not is_unpaid(acct):
        raise DemoError("This organization has a paid SWEEP Setter record; reset is not available for it.")
    if acct is None:
        acct = SweepSetterAccount(org_id=org.id, slug=slug_for_org(org), status=SweepSetterStatus.PROVISIONING)
        db.add(acct)
    else:
        acct.partner_client_id = None
        acct.status = SweepSetterStatus.PROVISIONING
    acct.customer_email = email or acct.customer_email
    db.commit()
    LOG.info("sweep setter demo started org=%s", org.id)
    provision(db, acct, org)
    return acct


def reset_unpaid(db: Session, acct: SweepSetterAccount) -> None:
    """Owner demo: delete the partner client and the account row, so the org is back to
    the sales page. Never touches a paid setter. Commits."""
    if not is_unpaid(acct):
        raise DemoError("Only a setter started without payment can be reset.")
    if acct.partner_client_id is not None:
        try:
            partner.delete_client(acct.partner_client_id)
        except CloseloopApiError as e:
            if e.status_code != 404:
                raise
    _disconnect_kpi_sync(db, acct.org_id)
    db.delete(acct)
    db.commit()
    LOG.info("sweep setter demo reset org=%s", acct.org_id)


# ---------------------------------------------------------------------------
# Stripe events (Sweep's own Stripe account; the route verifies the signature)
# ---------------------------------------------------------------------------


def handle_checkout_completed(db: Session, session: Dict[str, Any]) -> str:
    want_link = (settings.SWEEP_SETTER_PAYMENT_LINK_ID or "").strip()
    if not want_link:
        LOG.error("sweep setter checkout ignored: SWEEP_SETTER_PAYMENT_LINK_ID is not set")
        return "ignored: payment link not configured"
    got_link = session.get("payment_link")
    if isinstance(got_link, dict):
        got_link = got_link.get("id")
    if got_link != want_link:
        return "ignored: other payment link"
    org_id = org_id_from_client_reference(session.get("client_reference_id"))
    if org_id is None:
        return "ignored: bad client_reference_id"
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if org is None:
        return "ignored: unknown org"

    session_id = session.get("id")
    acct = get_account(db, org_id)
    # Same session, and the client already exists: Stripe retry is a no-op.
    # A failed create (or one that never received a partner id) is tried again.
    if (
        acct is not None
        and session_id
        and acct.stripe_checkout_session_id == session_id
        and acct.partner_client_id is not None
        and acct.status in (SweepSetterStatus.LIVE, SweepSetterStatus.PAUSED, SweepSetterStatus.PROVISIONING)
    ):
        return "duplicate"
    details = session.get("customer_details") or {}
    email = details.get("email") or session.get("customer_email")

    if acct is not None and acct.status in (SweepSetterStatus.LIVE, SweepSetterStatus.PAUSED) and acct.partner_client_id:
        # Second purchase on an org that already has a client: keep the client, adopt
        # the new subscription, and switch the AI back on if it was paused.
        if acct.status == SweepSetterStatus.PAUSED:
            try:
                partner.resume_client(acct.partner_client_id)
                acct.status = SweepSetterStatus.LIVE
            except (CloseloopApiError, partner.PartnerNotConfiguredError) as e:
                acct.last_error = str(e)[:500]
        acct.stripe_checkout_session_id = session_id
        acct.stripe_customer_id = session.get("customer") or acct.stripe_customer_id
        acct.stripe_subscription_id = session.get("subscription") or acct.stripe_subscription_id
        db.commit()
        return "updated"

    if acct is None:
        acct = SweepSetterAccount(org_id=org_id, slug=slug_for_org(org), status=SweepSetterStatus.PROVISIONING)
        db.add(acct)
    else:
        # Cancelled (client deleted), failed or still provisioning: (re)create the client.
        if acct.status == SweepSetterStatus.CANCELLED:
            acct.partner_client_id = None
        acct.status = SweepSetterStatus.PROVISIONING
    acct.customer_email = email or acct.customer_email
    acct.stripe_checkout_session_id = session_id
    acct.stripe_customer_id = session.get("customer")
    acct.stripe_subscription_id = session.get("subscription")
    db.commit()
    provision(db, acct, org)
    return acct.status


def _invoice_subscription(invoice: Dict[str, Any]) -> Optional[str]:
    # Older API versions: invoice.subscription. Newer: invoice.parent.subscription_details.subscription.
    sub = invoice.get("subscription")
    if isinstance(sub, dict):
        sub = sub.get("id")
    if sub:
        return sub
    details = ((invoice.get("parent") or {}).get("subscription_details") or {})
    sub = details.get("subscription")
    return sub.get("id") if isinstance(sub, dict) else sub


def handle_payment_failed(db: Session, invoice: Dict[str, Any]) -> str:
    acct = _account_by_subscription(db, _invoice_subscription(invoice))
    if acct is None or acct.partner_client_id is None or acct.status != SweepSetterStatus.LIVE:
        return "ignored"
    partner.pause_client(acct.partner_client_id)
    acct.status = SweepSetterStatus.PAUSED
    db.commit()
    return "paused"


def handle_invoice_paid(db: Session, invoice: Dict[str, Any]) -> str:
    acct = _account_by_subscription(db, _invoice_subscription(invoice))
    if acct is None or acct.partner_client_id is None or acct.status != SweepSetterStatus.PAUSED:
        return "ignored"
    partner.resume_client(acct.partner_client_id)
    acct.status = SweepSetterStatus.LIVE
    db.commit()
    return "resumed"


def handle_subscription_deleted(db: Session, subscription: Dict[str, Any]) -> str:
    acct = _account_by_subscription(db, subscription.get("id"))
    if acct is None or acct.status == SweepSetterStatus.CANCELLED:
        return "ignored"
    if acct.partner_client_id is not None:
        try:
            partner.delete_client(acct.partner_client_id)
        except CloseloopApiError as e:
            if e.status_code != 404:
                raise
    _disconnect_kpi_sync(db, acct.org_id)
    acct.status = SweepSetterStatus.CANCELLED
    acct.partner_client_id = None
    db.commit()
    return "cancelled"


STRIPE_HANDLERS = {
    "checkout.session.completed": handle_checkout_completed,
    "invoice.payment_failed": handle_payment_failed,
    "invoice.paid": handle_invoice_paid,
    "customer.subscription.deleted": handle_subscription_deleted,
}

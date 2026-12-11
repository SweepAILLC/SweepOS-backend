"""
Daily email digest of pipeline follow-up notifications.

Reuses the funnel-lead digest plumbing: the same recipients
(resolve_recipients over the funnel-lead settings), the same Brevo sender
and backoff. Settings live next to the funnel-lead ones in
organizations.notification_settings["pipeline_followups"].

Cadence: once a day, the first worker pass at or after `send_hour` in the
org's timezone, except on the weekly org report's day (org_report.py): that
email lists the week's follow-ups with contact details instead. Follow-ups are
a to-do list, not a real-time alert.
"""
from __future__ import annotations

import html
import logging
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.organization import Organization
from app.models.pipeline_notification import PipelineNotification, PipelineNotificationKind as K

LOG = logging.getLogger(__name__)

SETTINGS_KEY = "pipeline_followups"
DEFAULTS: Dict[str, Any] = {"enabled": True, "high_priority_only": True, "send_hour": 8}
_LAST_SENT_KEY = "last_sent_on"
DIGEST_ROW_CAP = 50

_KIND_LABEL = {
    K.ENTERED_OFFBOARDING: "Entering offboarding",
    K.WENT_COLD: "Went cold",
    K.NO_SHOW_REENGAGED: "No-show, rebook",
}


def get_settings(org: Optional[Organization]) -> Dict[str, Any]:
    cfg = dict(DEFAULTS)
    bag = org.notification_settings if org is not None and isinstance(org.notification_settings, dict) else {}
    stored = bag.get(SETTINGS_KEY) if isinstance(bag, dict) else None
    if isinstance(stored, dict):
        if "enabled" in stored:
            cfg["enabled"] = bool(stored["enabled"])
        if "high_priority_only" in stored:
            cfg["high_priority_only"] = bool(stored["high_priority_only"])
        try:
            cfg["send_hour"] = max(0, min(23, int(stored.get("send_hour", cfg["send_hour"]))))
        except (TypeError, ValueError):
            pass
    return cfg


def merge_settings(org: Organization, patch: Dict[str, Any]) -> Dict[str, Any]:
    cfg = get_settings(org)
    if patch.get("enabled") is not None:
        cfg["enabled"] = bool(patch["enabled"])
    if patch.get("high_priority_only") is not None:
        cfg["high_priority_only"] = bool(patch["high_priority_only"])
    if patch.get("send_hour") is not None:
        hour = int(patch["send_hour"])
        if hour < 0 or hour > 23:
            raise ValueError("send_hour must be between 0 and 23")
        cfg["send_hour"] = hour
    bag = dict(org.notification_settings) if isinstance(org.notification_settings, dict) else {}
    stored = dict(bag.get(SETTINGS_KEY) or {})
    stored.update(cfg)
    bag[SETTINGS_KEY] = stored
    org.notification_settings = bag
    return cfg


def _org_local_now(org: Organization, now_utc: datetime) -> datetime:
    try:
        tz = ZoneInfo(org.timezone or "UTC")
    except Exception:
        tz = ZoneInfo("UTC")
    return now_utc.replace(tzinfo=ZoneInfo("UTC")).astimezone(tz)


def _email_worthy(row: PipelineNotification, high_priority_only: bool) -> bool:
    # Offboarding is always high; the filter only trims normal-priority lead rows.
    return not high_priority_only or row.priority == "high"


def render_digest(
    rows: Sequence[PipelineNotification],
    org_name: str,
    contacts: Optional[Dict[uuid.UUID, Any]] = None,
) -> Tuple[str, str]:
    """contacts: client_id -> LeadContact (lead_contact.load_contacts), shown under each card."""
    from app.services.lead_contact import contact_links_html

    contacts = contacts or {}
    n = len(rows)
    subject = f"{n} pipeline follow-up{'s' if n != 1 else ''} for today — {org_name}"
    frontend = (getattr(settings, "FRONTEND_URL", None) or "http://localhost:3003").rstrip("/")
    ordered = sorted(rows, key=lambda r: (r.priority != "high", r.created_at or datetime.min))
    items = []
    for r in ordered[:DIGEST_ROW_CAP]:
        link = f"{frontend}/?tab=pipeline&client={r.client_id}"
        badge = (
            "<span style='background:#fee2e2;color:#991b1b;border-radius:4px;padding:1px 6px;font-size:12px;'>High</span> "
            if r.priority == "high"
            else ""
        )
        score = f" · score {r.lead_score}" if r.lead_score is not None else ""
        contact_html = contact_links_html(contacts.get(r.client_id)) if r.client_id else ""
        contact_line = (
            f"<div style='font-size:13px;margin-top:4px;'>{contact_html}</div>" if contact_html else ""
        )
        items.append(
            "<tr>"
            f"<td style='padding:8px;border-bottom:1px solid #e5e7eb;'>{badge}"
            f"<a href='{html.escape(link)}'>{html.escape(r.title)}</a>{contact_line}</td>"
            f"<td style='padding:8px;border-bottom:1px solid #e5e7eb;color:#6b7280;'>"
            f"{html.escape(_KIND_LABEL.get(r.kind, r.kind))}{score}</td>"
            "</tr>"
        )
    overflow = n - min(n, DIGEST_ROW_CAP)
    more = f"<p style='color:#6b7280;font-size:13px;'>…and {overflow} more in the app.</p>" if overflow else ""
    body = f"""
    <div style="font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif; color: #111827;">
      <p>{n} card{'s' if n != 1 else ''} in <strong>{html.escape(org_name)}</strong>'s pipeline need a follow-up.</p>
      <table style="border-collapse:collapse;width:100%;font-size:14px;margin:16px 0;"><tbody>{''.join(items)}</tbody></table>
      {more}
      <p><a href="{html.escape(frontend + '/?tab=pipeline')}">Open the pipeline board</a></p>
      <p style="color:#9ca3af;font-size:12px;">Sent by Sweep OS. Manage this digest in Settings → Notifications.</p>
    </div>
    """
    return subject, body


def _due_org_ids(db: Session, now: datetime) -> List[uuid.UUID]:
    rows = (
        db.query(PipelineNotification.org_id)
        .filter(
            PipelineNotification.emailed_at.is_(None),
            (PipelineNotification.email_next_attempt_at.is_(None)) | (PipelineNotification.email_next_attempt_at <= now),
        )
        .distinct()
        .limit(50)
        .all()
    )
    return [r[0] for r in rows]


def flush_due_pipeline_digests(db: Session, *, now: Optional[datetime] = None) -> int:
    """Worker entry point. Returns the number of orgs a digest was attempted for."""
    now = now or datetime.utcnow()
    attempted = 0
    for org_id in _due_org_ids(db, now):
        try:
            if _flush_one_org(db, org_id, now):
                attempted += 1
        except Exception:
            LOG.exception("pipeline digest flush failed for org %s", org_id)
            try:
                db.rollback()
            except Exception:
                pass
    return attempted


def _flush_one_org(db: Session, org_id: uuid.UUID, now: datetime) -> bool:
    from app.services.funnel_lead_notifications import (
        _backoff_seconds,
        _brevo_configured,
        get_funnel_lead_settings,
        resolve_recipients,
    )
    from app.services.onboarding_email import send_onboarding_email

    org = db.query(Organization).filter(Organization.id == org_id).first()
    if org is None:
        return False
    cfg = get_settings(org)
    local_now = _org_local_now(org, now)
    stored = (org.notification_settings or {}).get(SETTINGS_KEY) or {}
    if local_now.hour < cfg["send_hour"] or stored.get(_LAST_SENT_KEY) == local_now.date().isoformat():
        return False
    from app.services.org_report import is_report_day

    if is_report_day(org, now):
        return False  # the weekly report lists this week's follow-ups; the rest go out tomorrow

    rows = (
        db.query(PipelineNotification)
        .filter(
            PipelineNotification.org_id == org_id,
            PipelineNotification.emailed_at.is_(None),
            (PipelineNotification.email_next_attempt_at.is_(None)) | (PipelineNotification.email_next_attempt_at <= now),
        )
        .with_for_update(skip_locked=True)
        .all()
    )
    if not rows:
        return False
    keep = [r for r in rows if cfg["enabled"] and _email_worthy(r, cfg["high_priority_only"])]
    for r in rows:
        if r not in keep:
            r.emailed_at = now  # still in the in-app bell; just not emailed
    if not keep:
        db.commit()
        return False

    recipients = resolve_recipients(db, org_id, get_funnel_lead_settings(org))
    if not recipients or not _brevo_configured():
        for r in keep:
            r.emailed_at = now
        db.commit()
        LOG.info("pipeline digest skipped for org %s: %s", org_id, "no recipients" if not recipients else "no BREVO_API_KEY")
        return False

    from app.services.lead_contact import load_contacts

    ordered_keep = sorted(keep, key=lambda r: (r.priority != "high", r.created_at or datetime.min))
    contacts = load_contacts(db, org_id, [r.client_id for r in ordered_keep[:DIGEST_ROW_CAP]])
    subject, body = render_digest(keep, org.name or "your organization", contacts)
    ok_any = False
    for addr in recipients:
        try:
            ok_any = bool(send_onboarding_email(addr, subject, body)) or ok_any
        except Exception as e:  # noqa: BLE001
            LOG.warning("pipeline digest send to recipient failed: %s", e)
    if ok_any:
        for r in keep:
            r.emailed_at = now
        bag = dict(org.notification_settings or {})
        stored = dict(bag.get(SETTINGS_KEY) or {})
        stored[_LAST_SENT_KEY] = local_now.date().isoformat()
        bag[SETTINGS_KEY] = stored
        org.notification_settings = bag
    else:
        for r in keep:
            r.email_attempts = (r.email_attempts or 0) + 1
            r.email_next_attempt_at = now + timedelta(seconds=_backoff_seconds(r.email_attempts))
    db.commit()
    return True


def send_test_digest(db: Session, org: Organization) -> Dict[str, Any]:
    """Send a sample digest so admins can check recipients and formatting."""
    from app.services.funnel_lead_notifications import _brevo_configured, get_funnel_lead_settings, resolve_recipients
    from app.services.onboarding_email import send_onboarding_email

    recipients = resolve_recipients(db, org.id, get_funnel_lead_settings(org))
    if not recipients:
        return {"success": False, "message": "No recipients configured", "recipients": []}
    if not _brevo_configured():
        return {"success": False, "message": "BREVO_API_KEY is not configured on the server", "recipients": recipients}
    now = datetime.utcnow()
    sample = [
        PipelineNotification(client_id=uuid.uuid4(), kind=K.ENTERED_OFFBOARDING, priority="high",
                             title="Sample Client is entering offboarding", created_at=now),
        PipelineNotification(client_id=uuid.uuid4(), kind=K.WENT_COLD, priority="high", lead_score=78,
                             title="Sample Lead went cold", created_at=now),
    ]
    from app.services.lead_contact import LeadContact

    contacts = {
        sample[1].client_id: LeadContact(
            client_id=sample[1].client_id, name="Sample Lead", email="sample.lead@example.com",
            phone="+15555550123", instagram="sample.lead",
        )
    }
    subject, body = render_digest(sample, org.name or "your organization", contacts)
    sent = [a for a in recipients if send_onboarding_email(a, "[Test] " + subject, body)]
    return {
        "success": bool(sent),
        "message": f"Sent to {len(sent)} recipient(s)" if sent else "Send failed",
        "recipients": recipients,
    }

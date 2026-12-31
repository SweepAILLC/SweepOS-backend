"""The one daily report per org, sent by email and to a Discord channel.

It replaced three emails: the daily ads recap, the daily pipeline follow-ups and the weekly
report. It is on for every org until its own switch turns it off, and an org without
recent ad spend gets it without the ad parts.

Per org, once a day at its send hour (org-local):

  1. the worker claims the day (one ads_daily_reports row per org and date) and queues a job
  2. the job refreshes the ad numbers if they predate today, builds the facts
     (ads_report_facts), adds the "This week" part on the org's chosen weekday (org_report,
     the only part with an LLM call), renders both versions (ads_report_render) and stores them
  3. email and Discord are sent and recorded apart, so retrying one never repeats the other

The report suggests what to scale or turn off and never changes an ad.
"""
from __future__ import annotations

import logging
import re
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from sqlalchemy import or_, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.long_jobs import long_jobs_enabled
from app.models.ads_daily_report import AdsDailyReport, AdsReportStatus as S
from app.models.org_report import OrgReport
from app.models.organization import Organization
from app.services import ads_report_facts as facts_mod
from app.services import ads_report_render as render
from app.services import org_report as weekly
from app.services.org_report import _bag, org_local_now, send_html

LOG = logging.getLogger(__name__)

SETTINGS_KEY = "ads_report"
EVENT_TYPE = "ads_daily_report"
DEFAULTS: Dict[str, Any] = {"enabled": True, "send_hour": 8, "weekday": 0, "high_priority_only": True,
                            "email_enabled": True, "recipients": []}
_FLAGS = ("enabled", "email_enabled", "high_priority_only")
_NUMBERS = {"send_hour": 23, "weekday": 6}  # key: highest value; weekday 0 is Monday
LATE_HOURS = 6  # a morning report is not sent in the evening after an outage or a deploy
MAX_RECIPIENTS = 20
MAX_RUNS = 5
RUN_LEASE_MINUTES = 30  # a run that crashed is picked up again after this
NEW_CLAIMS_PER_PASS = 25  # claims only queue jobs; most orgs share the 8 AM default
NEW_CLAIMS_WITHOUT_QUEUE = 5  # without RQ each job is a thread in the worker itself
SYNC_SETTLED_HOUR = 3  # an ad account west of the org ends its day up to about 3 hours later
RETENTION_DAYS = 90
PARTIAL_EMAIL = "email reached"
_OPEN = (S.PENDING, S.GENERATED)
_EMAIL_RE = re.compile(r"^[^@\s,;<>\"']+@[^@\s,;<>\"']+\.[^@\s,;<>\"']+$")


# ----- settings ---------------------------------------------------------------------------


def clean_recipients(raw: Any) -> List[str]:
    """Lowercased, de-duplicated addresses. Raises ValueError on a bad one or too many."""
    out: List[str] = []
    for item in raw or []:
        addr = str(item).strip().lower()
        if not addr:
            continue
        if len(addr) > 254 or not _EMAIL_RE.match(addr):
            raise ValueError(f"'{addr[:80]}' is not a valid email address")
        if addr not in out:
            out.append(addr)
    if len(out) > MAX_RECIPIENTS:
        raise ValueError(f"At most {MAX_RECIPIENTS} recipients")
    return out


def _stored(org: Optional[Organization]) -> Dict[str, Any]:
    raw = _bag(org).get(SETTINGS_KEY)
    return raw if isinstance(raw, dict) else {}


def _overlay(cfg: Dict[str, Any], raw: Any, keys) -> None:
    """Copy the valid values among `keys` from a stored settings dict."""
    for key in keys if isinstance(raw, dict) else ():
        value = raw.get(key)
        if key in _FLAGS and isinstance(value, bool):
            cfg[key] = value
        elif key in _NUMBERS and isinstance(value, int) and not isinstance(value, bool):
            cfg[key] = max(0, min(_NUMBERS[key], value))


def get_settings(org: Optional[Organization]) -> Dict[str, Any]:
    raw = _stored(org)
    cfg = dict(DEFAULTS, recipients=[])
    # The times and filters of the emails this replaced count until the org saves its own settings
    # here. Their on/off switches do not: the daily report starts on for every org.
    _overlay(cfg, _bag(org).get("pipeline_followups"), ("send_hour", "high_priority_only"))
    _overlay(cfg, _bag(org).get("org_report"), ("send_hour", "weekday"))
    _overlay(cfg, raw, (*_FLAGS, *_NUMBERS))
    try:
        cfg["recipients"] = clean_recipients(raw.get("recipients"))
    except (TypeError, ValueError):
        LOG.warning("ads report: stored recipients unreadable org=%s", getattr(org, "id", None))
    return cfg


def merge_settings(org: Organization, patch: Dict[str, Any], *, now: datetime) -> Dict[str, Any]:
    cfg = get_settings(org)
    turning_on = bool(patch.get("enabled")) and not cfg["enabled"]
    for key in _FLAGS:
        if patch.get(key) is not None:
            cfg[key] = bool(patch[key])
    for key, highest in _NUMBERS.items():
        if patch.get(key) is not None:
            value = int(patch[key])
            if not 0 <= value <= highest:
                raise ValueError(f"{key} must be between 0 and {highest}")
            cfg[key] = value
    if patch.get("recipients") is not None:
        cfg["recipients"] = clean_recipients(patch["recipients"])
    stored = {**_stored(org), **cfg}
    if turning_on:
        # Turned on after today's send time: start tomorrow instead of sending right away.
        local = org_local_now(org, now)
        late = local.hour >= cfg["send_hour"]
        stored["starts_on"] = (local.date() + timedelta(days=1 if late else 0)).isoformat()
    org.notification_settings = {**_bag(org), SETTINGS_KEY: stored}
    return cfg


def due_date(org: Organization, now_utc: datetime) -> Optional[date]:
    """The org-local date a report is due for right now, or None."""
    cfg = get_settings(org)
    if not cfg["enabled"]:
        return None
    local = org_local_now(org, now_utc)
    if not cfg["send_hour"] <= local.hour < cfg["send_hour"] + LATE_HOURS:
        return None
    starts = _stored(org).get("starts_on")
    if isinstance(starts, str) and local.date().isoformat() < starts:
        return None
    return local.date()


def recipients_for(db: Session, org: Organization) -> List[str]:
    """The report's own list, or the shared notification recipients when it is empty."""
    from app.services.org_report import recipients_for as shared

    return get_settings(org)["recipients"] or shared(db, org)


# ----- build ------------------------------------------------------------------------------


def refresh_ads(db: Session, org: Organization, report_date: date) -> Optional[str]:
    """Sync the ad numbers unless a sync already ran once yesterday was over. Returns a note for
    the report when they may be old or incomplete. Commits (the sync does)."""
    from app.services.meta_ads_client import MetaAdsApiError, MetaAdsAuthError
    from app.services.meta_ads_sync_service import sync_meta_ads_for_org

    account = facts_mod.account_for(db, org.id)
    if account is None:
        return None
    org_id = org.id
    problem = "The ad numbers could not be refreshed"

    def fresh(at: Optional[datetime]) -> bool:
        if at is None:
            return False
        if at.tzinfo:  # org_local_now takes naive UTC
            at = at.astimezone(timezone.utc).replace(tzinfo=None)
        return org_local_now(org, at - timedelta(hours=SYNC_SETTLED_HOUR)).date() >= report_date

    if fresh(account.full_synced_at):
        return None
    try:
        # full: this sync resets the clock of the daily one that lists new ads and ad statuses,
        # so a light sync here would put that one off for good.
        done = sync_meta_ads_for_org(db, org_id, full=True)
        return None if done["complete"] else "Not all ad data could be refreshed, so some ad numbers may be incomplete."
    except Exception as exc:  # the report still goes out, saying how old the numbers are
        LOG.warning("ads report: sync failed org=%s: %s", org_id, type(exc).__name__)
        db.rollback()
        if isinstance(exc, MetaAdsAuthError):
            problem = "The Meta connection has expired and needs to be reconnected in Settings"
        elif isinstance(exc, MetaAdsApiError):
            problem = "Meta could not be reached"
    account = facts_mod.account_for(db, org_id)
    if account is None:
        return None
    synced = account.full_synced_at or account.last_synced_at
    when = render.as_of(synced.isoformat() if synced else None, org_local_now(org, datetime.utcnow()).tzinfo)
    return f"{problem}, so ad numbers are as of {when}."


def _had_old_weekly(db: Session, org_id: uuid.UUID, ended_since: date) -> bool:
    """Whether the weekly email this replaced already covered a week that ended on or after this date."""
    return db.query(OrgReport.id).filter(
        OrgReport.org_id == org_id, OrgReport.status == "sent", OrgReport.period_end >= ended_since).first() is not None


def _had_week(db: Session, org_id: uuid.UUID, report_date: date) -> bool:
    """Whether the weekly part, or the weekly email it replaced, went out in the 6 days before.
    One still being sent counts; one that failed does not."""
    since = report_date - timedelta(days=6)
    return db.query(AdsDailyReport.id).filter(
        AdsDailyReport.org_id == org_id, AdsDailyReport.report_date >= since,
        AdsDailyReport.report_date < report_date, AdsDailyReport.facts.has_key("week"),
        AdsDailyReport.status.in_((*_OPEN, S.SENT)),
    ).first() is not None or _had_old_weekly(db, org_id, since - timedelta(days=1))


def _week(db: Session, org: Organization, report_date: date, cfg: Dict[str, Any], now: datetime) -> Optional[Dict[str, Any]]:
    """The "This week" part on the org's weekday, or the day after if that report missed it. Else None.
    A failure here never stops the daily part."""
    days_late = (report_date.weekday() - cfg["weekday"]) % 7
    if days_late > 1:
        return None
    org_id = org.id
    try:
        if _had_week(db, org_id, report_date) if days_late else _had_old_weekly(
                db, org_id, report_date - timedelta(days=1)):
            return None
        week = weekly.build_week(db, org, report_date, now=now, high_only=cfg["high_priority_only"])
        return week if week["has_anything"] else None
    except Exception:
        LOG.exception("daily report: weekly part failed org=%s", org_id)
        db.rollback()
        return None


def build(db: Session, org: Organization, report_date: date, *, now: datetime,
          sync_note: Optional[str] = None) -> Dict[str, Any]:
    """{facts, subject, html, messages, skip}. `skip` says why there is nothing to report."""
    cfg = get_settings(org)
    facts = facts_mod.build_facts(db, org, report_date, now=now, high_only=cfg["high_priority_only"])
    week = _week(db, org, report_date, cfg, now)
    if not week and not render.has_content(facts, sync_note):
        return {"facts": facts, "skip": "no ads, calls, follow-ups or activity this month"}
    name = org.name or ""
    subject, body = render.render_email(facts, name, sync_note, week)
    messages = render.render_discord(facts, name, sync_note, week)
    if week:
        facts["week"] = week["facts"]  # with the model and prompt version behind the AI part
    return {"facts": facts, "subject": subject, "html": body, "messages": messages, "skip": None}


# ----- one report, end to end -------------------------------------------------------------


def _backoff(runs: int) -> timedelta:
    return timedelta(minutes=min(240, 5 * (2 ** max(0, runs - 1))))


def _take_run(db: Session, report_id: uuid.UUID, run_no: int, now: datetime) -> bool:
    """Only one job wins each run number, so a report queued twice is sent once."""
    won = db.execute(
        update(AdsDailyReport)
        .where(AdsDailyReport.id == report_id, AdsDailyReport.run_no == run_no, AdsDailyReport.status.in_(_OPEN))
        .values(run_no=run_no + 1, next_attempt_at=now + timedelta(minutes=RUN_LEASE_MINUTES), updated_at=now)
        .execution_options(synchronize_session=False)
    ).rowcount == 1
    db.commit()
    return won


def _send_email(db: Session, row: AdsDailyReport, org: Organization) -> Optional[str]:
    from app.services.funnel_lead_notifications import _brevo_configured

    if row.email_status != S.PENDING:
        return None
    recipients = recipients_for(db, org) if get_settings(org)["email_enabled"] else []
    if not recipients or not _brevo_configured():
        row.email_status = S.SKIPPED
        db.commit()
        return None
    sent = send_html(row.subject or "", row.html or "", recipients)
    if sent:
        row.email_status = S.SENT
    db.commit()
    if sent and sent < len(recipients):
        return f"{PARTIAL_EMAIL} {sent} of {len(recipients)} recipients"
    return None if sent else "email send failed"


def _send_discord(db: Session, row: AdsDailyReport, org: Organization) -> Optional[str]:
    from app.services.auto_eod import _worth_retrying
    from app.services.discord_notify import get_channel_mapping, send_discord_embeds

    if row.discord_status != S.PENDING:
        return None
    if get_channel_mapping(db, org.id, EVENT_TYPE) is None:
        row.discord_status = S.SKIPPED
        db.commit()
        return None
    messages = row.discord_messages or []
    while row.discord_sent_count < len(messages):
        ok, reason = send_discord_embeds(db, org.id, EVENT_TYPE, messages[row.discord_sent_count])
        if not ok:
            if not _worth_retrying(reason):
                row.discord_status = S.FAILED
            db.commit()
            return f"discord: {reason}"[:300]
        row.discord_sent_count += 1  # saved per message: a retry continues where it stopped
        db.commit()
    row.discord_status = S.SENT
    db.commit()
    return None


def _has_destination(db: Session, org: Organization) -> bool:
    from app.services.discord_notify import get_channel_mapping

    return bool((get_settings(org)["email_enabled"] and recipients_for(db, org))
                or get_channel_mapping(db, org.id, EVENT_TYPE))


def _finish(db: Session, row: AdsDailyReport, errors: List[str], now: datetime) -> str:
    states = (row.email_status, row.discord_status)
    # A partly delivered email is not sent again, so its note outlives the retries of the other channel.
    kept = [e for e in (row.error or "").split("; ") if e.startswith(PARTIAL_EMAIL) and e not in errors]
    row.error = "; ".join(kept + errors)[:1000] or None
    if S.PENDING in states and row.run_no < MAX_RUNS:
        row.next_attempt_at = now + _backoff(row.run_no)
        db.commit()
        return row.status
    return _settle(db, row, now)


def _settle(db: Session, row: AdsDailyReport, now: datetime) -> str:
    """Close a report for good: a channel still waiting has failed."""
    if row.email_status == S.PENDING:
        row.email_status = S.FAILED
    if row.discord_status == S.PENDING:
        row.discord_status = S.FAILED
    states = (row.email_status, row.discord_status)
    row.status = S.SENT if S.SENT in states else S.FAILED if S.FAILED in states else S.SKIPPED
    if row.status == S.SENT:
        row.sent_at = now
    elif row.status == S.SKIPPED:
        row.error = "nowhere to send it: no email recipients and no Discord channel"
    row.next_attempt_at = None
    db.commit()
    return row.status


def run_report(db: Session, report_id: uuid.UUID, run_no: int, *, now: Optional[datetime] = None) -> Optional[str]:
    """Build (once) and send one claimed report. None when another job has this run."""
    now = now or datetime.utcnow()
    if not _take_run(db, report_id, run_no, now):
        return None
    row = db.query(AdsDailyReport).filter(AdsDailyReport.id == report_id).first()
    org = db.query(Organization).filter(Organization.id == row.org_id).first()
    if org is None:
        return None
    org_id = org.id
    if not get_settings(org)["enabled"]:  # turned off while this one was waiting
        for channel in ("email_status", "discord_status"):
            if getattr(row, channel) == S.PENDING:
                setattr(row, channel, S.SKIPPED)
        row.status = S.SENT if S.SENT in (row.email_status, row.discord_status) else S.SKIPPED
        row.sent_at = now if row.status == S.SENT else None
        row.error, row.next_attempt_at = "the report was turned off", None
        db.commit()
        return row.status
    if row.status == S.PENDING and not _has_destination(db, org):
        # Every org has the report on, so do not sync ads or call the AI for one nobody would get.
        row.email_status = row.discord_status = S.SKIPPED
        return _settle(db, row, now)
    if row.status == S.PENDING:
        try:
            note = refresh_ads(db, org, row.report_date)
            built = build(db, org, row.report_date, now=now, sync_note=note)
        except Exception as exc:
            LOG.exception("ads report build failed org=%s", org_id)
            db.rollback()
            row = db.query(AdsDailyReport).filter(AdsDailyReport.id == report_id).first()
            row.error = f"build failed: {type(exc).__name__}"
            if row.run_no >= MAX_RUNS:
                row.status, row.next_attempt_at = S.FAILED, None
            else:
                row.next_attempt_at = now + _backoff(row.run_no)
            db.commit()
            return row.status
        row.facts = built["facts"]
        if built["skip"]:
            row.status, row.next_attempt_at = S.SKIPPED, None
            row.error = f"{built['skip']}. {note}" if note else built["skip"]
            row.email_status = row.discord_status = S.SKIPPED
            db.commit()
            return row.status
        row.subject, row.html, row.discord_messages = built["subject"], built["html"], built["messages"]
        row.status = S.GENERATED
        db.commit()
    # Discord trouble must not stop the email, and the other way round.
    errors = []
    for send in (_send_email, _send_discord):
        try:
            err = send(db, row, org)
        except Exception as exc:
            LOG.exception("ads report send failed org=%s", org_id)
            db.rollback()
            err = f"send error: {type(exc).__name__}"
        if err:
            errors.append(err)
    return _finish(db, row, errors, now)


def run_report_job(report_id: str, run_no: int) -> None:
    """RQ / thread entry point."""
    from app.db.session import SessionLocal

    db = SessionLocal()
    try:
        run_report(db, uuid.UUID(report_id), run_no)
    except Exception:
        LOG.exception("ads report job failed report=%s", report_id)
        db.rollback()
    finally:
        db.close()


# ----- worker pass ------------------------------------------------------------------------


def _default_schedule(report_id: uuid.UUID, run_no: int) -> None:
    from app.long_jobs import schedule_background_work

    schedule_background_work(run_report_job, None, str(report_id), run_no, job_timeout=900)


def _claim(db: Session, org_id: uuid.UUID, day: date, now: datetime) -> Optional[uuid.UUID]:
    stmt = (pg_insert(AdsDailyReport.__table__)
            .values(id=uuid.uuid4(), org_id=org_id, report_date=day, status=S.PENDING, email_status=S.PENDING,
                    discord_status=S.PENDING, discord_sent_count=0, run_no=0,
                    next_attempt_at=now + timedelta(minutes=RUN_LEASE_MINUTES), created_at=now, updated_at=now)
            .on_conflict_do_nothing(constraint="uq_ads_daily_reports_org_date")
            .returning(AdsDailyReport.__table__.c.id))
    got = db.execute(stmt).scalar()
    db.commit()
    return got


def flush_due_ads_reports(db: Session, *, now: Optional[datetime] = None, schedule=None) -> int:
    """Worker entry point: claims reports that are due, queues unfinished ones again, prunes old
    rows. Returns how many jobs were queued. Never raises."""
    now = now or datetime.utcnow()
    schedule = schedule or _default_schedule
    limit = NEW_CLAIMS_PER_PASS if long_jobs_enabled() else NEW_CLAIMS_WITHOUT_QUEUE
    queued = 0
    try:
        # Every org, because the report is on by default.
        due = {o.id: d for o in db.query(Organization).all() if (d := due_date(o, now)) is not None}
        done = {(r.org_id, r.report_date) for r in db.query(AdsDailyReport.org_id, AdsDailyReport.report_date).filter(
            AdsDailyReport.org_id.in_(list(due)), AdsDailyReport.report_date.in_(set(due.values())))} if due else set()
    except Exception:
        LOG.exception("ads report: org scan failed")
        db.rollback()
        return 0
    waiting = [(org_id, day) for org_id, day in due.items() if (org_id, day) not in done]
    if len(waiting) > limit:  # still due on the next pass, but only until LATE_HOURS runs out
        LOG.warning("daily report: %d orgs due, %d claimed this pass", len(waiting), limit)
    for org_id, day in waiting:
        if queued >= limit:
            break
        try:
            report_id = _claim(db, org_id, day, now)
            if report_id:
                schedule(report_id, 0)
                queued += 1
        except Exception:
            LOG.exception("ads report claim failed org=%s", org_id)
            db.rollback()
    try:
        retries = db.query(AdsDailyReport.id, AdsDailyReport.run_no, AdsDailyReport.report_date).filter(
            AdsDailyReport.status.in_(_OPEN),
            or_(AdsDailyReport.next_attempt_at.is_(None), AdsDailyReport.next_attempt_at <= now),
        ).order_by(AdsDailyReport.next_attempt_at).limit(20).all()
        for report_id, run_no, day in retries:
            # Out of tries, or so late that the numbers are yesterday's news.
            if run_no >= MAX_RUNS or day < (now - timedelta(days=2)).date():
                row = db.query(AdsDailyReport).filter(
                    AdsDailyReport.id == report_id, AdsDailyReport.run_no == run_no, AdsDailyReport.status.in_(_OPEN)
                ).populate_existing().with_for_update().first()
                if row is not None:
                    row.error = row.error or "stopped before it was finished"
                    _settle(db, row, now)
                db.commit()
                continue
            db.execute(update(AdsDailyReport).where(AdsDailyReport.id == report_id, AdsDailyReport.run_no == run_no)
                       .values(next_attempt_at=now + timedelta(minutes=RUN_LEASE_MINUTES))
                       .execution_options(synchronize_session=False))
            db.commit()
            schedule(report_id, run_no)
            queued += 1
    except Exception:
        LOG.exception("ads report retry pass failed")
        db.rollback()
    try:
        db.query(AdsDailyReport).filter(
            AdsDailyReport.report_date < (now - timedelta(days=RETENTION_DAYS)).date()
        ).delete(synchronize_session=False)
        # The weekly report's old rows hold lead contacts; they keep their 26 weeks and then go.
        db.query(OrgReport).filter(
            OrgReport.period_start < (now - timedelta(weeks=26)).date()).delete(synchronize_session=False)
        db.commit()
    except Exception:
        LOG.exception("ads report prune failed")
        db.rollback()
    return queued

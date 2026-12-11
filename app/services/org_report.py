"""Weekly AI report email for each org (docs: the "AI Weekly Org Report Email" PRD).

Flow, per org, once a week on the org's chosen weekday at its send hour (org-local):

  1. the worker claims the week (a pending org_reports row; unique per org and period)
  2. a background job builds the facts (org_report_facts), asks the LLM once
     (org_report_ai), renders the email from the facts plus the validated output,
     stores it and sends it to the org's report recipients
  3. failed sends retry with backoff; a crash mid-build is picked up again after
     PENDING_STALE_MINUTES

The daily pipeline email keeps running on the other days as the short leads email; on
the report's weekday it waits a day, and the leads the report covered are marked
emailed so they are not sent twice.
"""
from __future__ import annotations

import html
import logging
import re
import uuid
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote
from zoneinfo import ZoneInfo

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.org_report import OrgReport, OrgReportStatus as S
from app.models.organization import Organization
from app.services import org_report_facts as F
from app.services.lead_contact import LeadContact, contact_links_html

LOG = logging.getLogger(__name__)

SETTINGS_KEY = "org_report"
DEFAULTS: Dict[str, Any] = {"enabled": True, "weekday": 0, "send_hour": 8}
WEEKDAYS = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
NEW_CLAIMS_PER_PASS = 5
PENDING_STALE_MINUTES = 30
MAX_SEND_ATTEMPTS = 5
RETENTION_WEEKS = 26
CATCH_UP_DAYS = 1  # a report missed on its day (worker down) still goes out the next day


# ----- settings ---------------------------------------------------------------------------


def _bag(org: Optional[Organization]) -> Dict[str, Any]:
    return org.notification_settings if org is not None and isinstance(org.notification_settings, dict) else {}


def get_settings(org: Optional[Organization]) -> Dict[str, Any]:
    """Defaults follow the old pipeline email: an org that turned that off stays opted out."""
    cfg = dict(DEFAULTS)
    bag = _bag(org)
    legacy = bag.get("pipeline_followups") if isinstance(bag.get("pipeline_followups"), dict) else {}
    if "enabled" in legacy:
        cfg["enabled"] = bool(legacy["enabled"])
    try:
        if "send_hour" in legacy:
            cfg["send_hour"] = max(0, min(23, int(legacy["send_hour"])))
    except (TypeError, ValueError):
        pass
    stored = bag.get(SETTINGS_KEY) if isinstance(bag.get(SETTINGS_KEY), dict) else {}
    if "enabled" in stored:
        cfg["enabled"] = bool(stored["enabled"])
    for key, hi in (("weekday", 6), ("send_hour", 23)):
        try:
            if key in stored:
                cfg[key] = max(0, min(hi, int(stored[key])))
        except (TypeError, ValueError):
            pass
    return cfg


def merge_settings(org: Organization, patch: Dict[str, Any]) -> Dict[str, Any]:
    cfg = get_settings(org)
    if patch.get("enabled") is not None:
        cfg["enabled"] = bool(patch["enabled"])
    for key, hi in (("weekday", 6), ("send_hour", 23)):
        if patch.get(key) is not None:
            v = int(patch[key])
            if v < 0 or v > hi:
                raise ValueError(f"{key} must be between 0 and {hi}")
            cfg[key] = v
    bag = dict(_bag(org))
    stored = dict(bag.get(SETTINGS_KEY) or {})
    stored.update({k: cfg[k] for k in DEFAULTS})
    bag[SETTINGS_KEY] = stored
    org.notification_settings = bag
    return cfg


# ----- scheduling -------------------------------------------------------------------------


def org_local_now(org: Organization, now_utc: datetime) -> datetime:
    try:
        tz = ZoneInfo(org.timezone or "UTC")
    except Exception:
        tz = ZoneInfo("UTC")
    return now_utc.replace(tzinfo=ZoneInfo("UTC")).astimezone(tz)


def scheduled_day(local_today: date, weekday: int) -> date:
    """The most recent report day on or before today."""
    return local_today - timedelta(days=(local_today.weekday() - weekday) % 7)


def due_period(org: Organization, now_utc: datetime, cfg: Optional[Dict[str, Any]] = None) -> Optional[F.Period]:
    """The period a report is due for right now, or None. The period is fixed by the report
    day, so a report caught up a day late still covers the same 7 days."""
    cfg = cfg or get_settings(org)
    if not cfg["enabled"]:
        return None
    local = org_local_now(org, now_utc)
    day = scheduled_day(local.date(), cfg["weekday"])
    late = (local.date() - day).days
    if late > CATCH_UP_DAYS or (late == 0 and local.hour < cfg["send_hour"]):
        return None
    return F.period_ending_yesterday(day)


def is_report_day(org: Organization, now_utc: datetime) -> bool:
    cfg = get_settings(org)
    return bool(cfg["enabled"]) and org_local_now(org, now_utc).weekday() == cfg["weekday"]


def next_local_send_utc(org: Organization, now_utc: datetime, send_hour: int) -> datetime:
    """Tomorrow at send_hour in the org's timezone, as naive UTC."""
    local = org_local_now(org, now_utc)
    tomorrow = (local + timedelta(days=1)).replace(hour=send_hour, minute=0, second=0, microsecond=0)
    return tomorrow.astimezone(ZoneInfo("UTC")).replace(tzinfo=None)


# ----- build ------------------------------------------------------------------------------


def build_sections(db: Session, org: Organization, period: F.Period, *, now: datetime,
                   org_today: date) -> List[F.Section]:
    return [
        F.kpi_section(db, org.id, period),
        F.leads_section(db, org.id, period, now=now),
        F.content_section(db, org.id, now=now),
        F.ads_section(db, org.id, period, now=now),
        F.roadmap_section(db, org.id, org_today=org_today),
    ]


def has_anything(sections: List[F.Section]) -> bool:
    return any(s.status in (F.OK, F.PARTIAL) for s in sections)


# ----- render -----------------------------------------------------------------------------

_e = html.escape
_FONT = "font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;color:#111827;"
_MUTED = "color:#6b7280;font-size:13px;"
_H2 = "font-size:17px;margin:28px 0 8px 0;padding-bottom:6px;border-bottom:1px solid #e5e7eb;"
_LINK = "color:#2563eb;"


def _frontend() -> str:
    return (getattr(settings, "FRONTEND_URL", None) or "http://localhost:3003").rstrip("/")


def _link(path: str, label: str) -> str:
    return f"<a href='{_e(_frontend() + path)}' style='{_LINK}'>{_e(label)}</a>"


def sop_url(resource_id: str) -> str:
    return f"{_frontend()}/?sop={quote(str(resource_id), safe='')}"


def _note(text: Optional[str]) -> str:
    return f"<p style='{_MUTED}margin:6px 0;'>{_e(text)}</p>" if text else ""


def _facts_by_id(sections: List[F.Section]) -> Dict[str, F.Fact]:
    return {f.id: f for s in sections for f in s.facts}


_ID_RE = re.compile(r"\b[KLMPARS]\d{1,3}\b")
_ID_PAREN_RE = re.compile(r"\s*\((?:see\s+|facts?\s+)?[KLMPARS]\d{1,3}(?:(?:,\s*|\s+and\s+|\s*/\s*)[KLMPARS]\d{1,3})*\)")
_ID_FIELDS = {"facts", "fact", "derived_from", "sops", "sop", "action"}


def _fact_name(f: Optional[F.Fact]) -> str:
    """What a reader calls the thing a fact id stands for."""
    if f is None:
        return "this"
    d = f.data or {}
    if f.kind == "lead":
        return d.get("name") or "this lead"
    if f.kind == "kpi":
        return d.get("label") or "this KPI"
    if f.kind == "angle":
        return f"\"{d['name']}\"" if d.get("name") else "this angle"
    if f.kind == "post":
        return "your top post" if d.get("role") == "top" else "that post"
    if f.kind == "task":
        return f"\"{d['title']}\"" if d.get("title") else "this roadmap task"
    if f.kind == "sop":
        return f"the \"{d['title']}\" SOP" if d.get("title") else "the SOP"
    if f.kind in ("ad_totals", "ad_alert"):
        return "your ads"
    return "your roadmap" if f.kind in ("pacing", "week_targets", "week_focus") else "this"


def humanize_ids(output: Optional[Dict[str, Any]], facts: Dict[str, F.Fact]) -> Optional[Dict[str, Any]]:
    """The model refers to leads and other facts by id (L1, K3) so it never handles contact
    details. Readers get names: a bare list of ids in brackets is dropped, any other id is
    replaced by what it stands for. Id fields themselves are left alone."""
    if not output:
        return output

    def text(v: str) -> str:
        v = _ID_PAREN_RE.sub("", v)
        return _ID_RE.sub(lambda m: _fact_name(facts.get(m.group(0))), v)

    def walk(v: Any, key: Optional[str] = None) -> Any:
        if key in _ID_FIELDS:
            return v
        if isinstance(v, str):
            return text(v)
        if isinstance(v, list):
            return [walk(x) for x in v]
        if isinstance(v, dict):
            return {k: walk(x, k) for k, x in v.items()}
        return v

    return walk(output)


def _sop_links(sop_ids: List[str], facts: Dict[str, F.Fact]) -> str:
    links = []
    for sid in sop_ids:
        f = facts.get(sid)
        if f is None or f.kind != "sop" or not f.data.get("resource_id"):
            continue  # only SOPs that came from an attached roadmap task can ever be linked
        links.append(f"<a href='{_e(sop_url(f.data['resource_id']))}' style='{_LINK}'>{_e(f.data.get('title') or 'SOP')}</a>")
    return f"<div style='{_MUTED}margin-top:4px;'>SOP: {', '.join(links)}</div>" if links else ""


def _render_actions(output: Optional[Dict[str, Any]], facts: Dict[str, F.Fact]) -> str:
    items = (output or {}).get("action_items") or []
    if not items:
        return ""
    rows = [
        f"<li style='margin:0 0 12px 0;'><strong>{_e(a['title'])}</strong>"
        f"<div style='margin-top:2px;'>{_e(a['detail'])}</div>{_sop_links(a.get('sops') or [], facts)}</li>"
        for a in items
    ]
    return f"<h2 style='{_H2}'>This week's action items</h2><ol style='padding-left:20px;margin:0;'>{''.join(rows)}</ol>"


def _section_head(title: str, s: F.Section) -> str:
    head = f"<h2 style='{_H2}'>{_e(title)}</h2>"
    return head + _note(s.reason) if s.status == F.INSUFFICIENT else head


def _render_kpis(s: F.Section) -> str:
    if s.status == F.UNAVAILABLE:
        return ""
    out = _section_head("Core KPIs", s)
    if s.status == F.INSUFFICIENT:
        return out
    has_base = bool(s.extra.get("baseline_window"))
    th = "style='text-align:left;padding:6px 8px;border-bottom:1px solid #e5e7eb;color:#6b7280;font-weight:500;'"
    td = "style='padding:6px 8px;border-bottom:1px solid #f3f4f6;'"
    head = f"<tr><th {th}>KPI</th><th {th}>{_e(s.extra.get('window') or 'This week')}</th>"
    if has_base:
        head += f"<th {th}>Prior 4 weeks</th><th {th}>Change</th>"
    rows = [head + "</tr>"]
    for f in s.facts:
        if f.kind != "kpi":
            continue
        d = f.data
        label = d["label"] + (" *" if d.get("daily_average") else "")
        row = f"<tr><td {td}>{_e(label)}</td><td {td}><strong>{_e(F.fmt_value(d['value'], d['kind']))}</strong></td>"
        if has_base:
            per = "/wk" if d.get("aggregation") == "sum" else ""
            base = _e(F.fmt_value(d["baseline"], d["kind"]) + per) if d.get("baseline") is not None else "-"
            if d.get("delta_pct") is not None:
                change = f"{d['delta_pct']:+.0f}%"
            elif d.get("delta_pts") is not None:
                change = f"{d['delta_pts']:+.1f} pts"
            else:
                change = "-"
            row += f"<td {td}>{base}</td><td {td}>{_e(change)}</td>"
        rows.append(row + "</tr>")
    out += f"<table style='border-collapse:collapse;width:100%;font-size:14px;'>{''.join(rows)}</table>"
    if any(f.data.get("daily_average") for f in s.facts if f.kind == "kpi"):
        out += _note("* Average of daily rates, as in the Command Center.")
    flags = [f for f in s.facts if f.kind == "kpi_flag"]
    if flags:
        out += "<ul style='margin:8px 0 0 0;padding-left:18px;font-size:13px;'>" + "".join(
            f"<li>{_e(f.data['message'])}</li>" for f in flags) + "</ul>"
    out += _note(s.horizon.note)
    return out


def _render_leads(s: F.Section, output: Optional[Dict[str, Any]]) -> str:
    if s.status == F.UNAVAILABLE:
        return ""
    out = _section_head("Leads to follow up", s)
    if s.status == F.INSUFFICIENT:
        return out
    picks = (output or {}).get("leads") or []
    reasons = {x["fact"]: x["reason"] for x in picks}
    order = [x["fact"] for x in picks]
    facts = sorted(s.facts, key=lambda f: order.index(f.id) if f.id in order else len(order) + int(f.id[1:]))
    rows = []
    for f in facts:
        d = f.data
        contact = LeadContact(uuid.UUID(d["client_id"]), d["name"], d.get("email"), d.get("phone"), d.get("instagram"))
        why = reasons.get(f.id) or d.get("why") or ""
        rows.append(
            "<tr><td style='padding:8px 0;border-bottom:1px solid #f3f4f6;'>"
            f"{_link('/?tab=pipeline&client=' + quote(d['client_id']), d['name'])}"
            f" <span style='{_MUTED}'>{_e(why)}</span>"
            f"<div style='font-size:13px;margin-top:4px;'>{contact_links_html(contact)}</div></td></tr>"
        )
    out += f"<table style='border-collapse:collapse;width:100%;font-size:14px;'>{''.join(rows)}</table>"
    return out + _note(s.horizon.note)


def _content_label(f: F.Fact) -> str:
    if f.kind == "angle":
        score = f.data.get("score")
        score_txt = f"score {score:.0f}, " if isinstance(score, (int, float)) else ""
        return f"\"{f.data.get('name') or 'Angle'}\" ({score_txt}{f.data.get('samples')} posts and ads)"
    return f"\"{f.data.get('hook') or 'Post'}\" (rank {f.data.get('rank')})"


def _content_link(f: F.Fact) -> str:
    link = f.data.get("permalink")
    if f.kind == "post" and isinstance(link, str) and link.startswith("https://"):
        return f" <a href='{_e(link)}' style='{_LINK}'>View post</a>"
    return ""


def _render_content(s: F.Section, output: Optional[Dict[str, Any]], facts: Dict[str, F.Fact]) -> str:
    if s.status == F.UNAVAILABLE:
        return ""
    out = _section_head("Content plan", s)
    if s.status == F.INSUFFICIENT:
        return out + _note(s.horizon.note)
    plan = (output or {}).get("content") or {}
    parts = []
    dd = plan.get("double_down") or [
        {"fact": f.id, "why": ""} for f in s.facts if f.data.get("role") in ("winning", "top")][:3]
    if dd:
        parts.append(
            "<p style='margin:8px 0 4px 0;'><strong>Double down on</strong></p><ul style='margin:0;padding-left:18px;'>"
            + "".join(
                f"<li style='margin-bottom:6px;'>{_e(_content_label(facts[x['fact']]))}{_content_link(facts[x['fact']])}"
                + (f"<div style='{_MUTED}'>{_e(x['why'])}</div>" if x.get("why") else "") + "</li>"
                for x in dd if x["fact"] in facts) + "</ul>")
    new = [n for n in plan.get("new_angles") or [] if n["derived_from"] in facts]
    if new:
        parts.append(
            "<p style='margin:12px 0 4px 0;'><strong>New angles to test</strong></p><ul style='margin:0;padding-left:18px;'>"
            + "".join(
                f"<li style='margin-bottom:6px;'><strong>{_e(n['name'])}</strong>: \"{_e(n['hook'])}\""
                f"<div style='{_MUTED}'>{_e(n['why'])} Built from {_e(_content_label(facts[n['derived_from']]))}. "
                f"A test, not a proven angle yet.</div></li>" for n in new) + "</ul>")
    avoid = [x for x in plan.get("avoid") or [] if x["fact"] in facts]
    if avoid:
        parts.append(
            "<p style='margin:12px 0 4px 0;'><strong>Ease off</strong></p><ul style='margin:0;padding-left:18px;'>"
            + "".join(f"<li>{_e(_content_label(facts[x['fact']]))}<div style='{_MUTED}'>{_e(x['why'])}</div></li>"
                      for x in avoid) + "</ul>")
    out += "".join(parts) + _note(s.horizon.note)
    label = "Open the Messaging Matrix (Recreate drafts an angle)" if s.extra.get("source") == "matrix" else "Open organic content"
    return out + f"<p style='font-size:13px;margin:6px 0;'>{_link(s.extra.get('link_path') or '/?tab=content_studio', label)}</p>"


_ACTION_COLORS = {"scale": "#065f46", "cut": "#991b1b", "refresh": "#92400e", "test": "#1e40af", "fix": "#991b1b",
                  "hold": "#374151"}


def _render_ads(s: F.Section, output: Optional[Dict[str, Any]]) -> str:
    if s.status == F.UNAVAILABLE:
        return ""
    out = _section_head("Ads actions", s)
    if s.status == F.INSUFFICIENT:
        return out
    totals = next((f for f in s.facts if f.kind == "ad_totals"), None)
    if totals:
        out += f"<p style='font-size:14px;margin:6px 0;'>{_e(totals.text)}</p>"
    actions = (output or {}).get("ads") or []
    if actions:
        out += "<ul style='margin:8px 0 0 0;padding-left:18px;'>" + "".join(
            f"<li style='margin-bottom:8px;'><span style='color:{_ACTION_COLORS.get(a['action'], '#374151')};"
            f"font-weight:600;text-transform:uppercase;font-size:12px;'>{_e(a['action'])}</span> "
            f"<strong>{_e(a['title'])}</strong><div>{_e(a['detail'])}</div></li>" for a in actions) + "</ul>"
    else:
        alerts = [f for f in s.facts if f.kind == "ad_alert"]
        if alerts:
            out += "<ul style='margin:8px 0 0 0;padding-left:18px;font-size:14px;'>" + "".join(
                f"<li style='margin-bottom:6px;'>{_e(f.text)}</li>" for f in alerts) + "</ul>"
    out += _note(s.horizon.note)
    return out + f"<p style='font-size:13px;margin:6px 0;'>{_link(s.extra.get('link_path') or '/?tab=content_studio&sub=ads', 'Open Ads')}</p>"


def _render_roadmap(s: F.Section, output: Optional[Dict[str, Any]], facts: Dict[str, F.Fact]) -> str:
    if s.status == F.UNAVAILABLE:
        return ""
    out = _section_head("Roadmap focus", s)
    if s.status == F.INSUFFICIENT:
        return out
    for f in s.facts:
        if f.kind in ("pacing", "week_targets", "week_focus"):
            out += f"<p style='font-size:14px;margin:6px 0;'>{_e(f.text)}</p>"
    picks = (output or {}).get("roadmap") or [
        {"fact": f.id, "why": "", "sop": f.data.get("sop")} for f in s.facts if f.kind == "task"]
    rows = []
    for p in picks:
        task = facts.get(p["fact"])
        if task is None:
            continue
        when = " (carried over)" if str(task.data.get("when", "")).startswith("unfinished") else ""
        rows.append(
            f"<li style='margin-bottom:8px;'><strong>{_e(task.data.get('title') or '')}</strong>{_e(when)}"
            + (f"<div style='{_MUTED}'>{_e(p['why'])}</div>" if p.get("why") else "")
            + (_sop_links([task.data["sop"]], facts) if task.data.get("sop") else "") + "</li>")
    if rows:
        out += "<ul style='margin:8px 0 0 0;padding-left:18px;font-size:14px;'>" + "".join(rows) + "</ul>"
    return out + f"<p style='font-size:13px;margin:6px 0;'>{_link(s.extra.get('link_path') or '/?tab=roadmap', 'Open your roadmap')}</p>"


def render(org_name: str, period: F.Period, sections: List[F.Section], output: Optional[Dict[str, Any]],
           *, ai_attempted: bool, cfg: Optional[Dict[str, Any]] = None) -> Tuple[str, str]:
    by = {s.key: s for s in sections}
    facts = _facts_by_id(sections)
    output = humanize_ids(output, facts)
    window = F.fmt_range(period.start, period.end)
    name = " ".join((org_name or "your business").split())
    n_actions = len((output or {}).get("action_items") or [])
    subject = (f"Your week at {name}: "
               + (f"{n_actions} action item{'s' if n_actions != 1 else ''}" if n_actions else window))[:200]
    banner = ""
    if ai_attempted and output is None:
        banner = ("<p style='background:#fef3c7;color:#92400e;padding:8px 12px;border-radius:6px;font-size:13px;'>"
                  "AI recommendations are not available this week, so this report shows your data only.</p>")
    when = f"Sent every {WEEKDAYS[cfg['weekday']]}. " if cfg else ""
    body = [
        f"<div style=\"{_FONT}max-width:640px;margin:0 auto;\">",
        f"<h1 style='font-size:21px;margin:0 0 4px 0;'>Your week at {_e(name)}</h1>",
        f"<p style='{_MUTED}margin:0 0 12px 0;'>{_e(window)}. Data through {_e(F.fmt_day(period.end))}.</p>",
        banner,
        _render_actions(output, facts),
        _render_kpis(by["kpis"]) if "kpis" in by else "",
        _render_leads(by["leads"], output) if "leads" in by else "",
        _render_content(by["content"], output, facts) if "content" in by else "",
        _render_ads(by["ads"], output) if "ads" in by else "",
        _render_roadmap(by["roadmap"], output, facts) if "roadmap" in by else "",
        f"<p style='color:#9ca3af;font-size:12px;margin-top:28px;'>{_e(when)}Numbers come from your Sweep OS data"
        + ("; recommendations are AI-generated from them, so check them before acting" if output else "")
        + ". Manage this email in Settings, Notifications.</p></div>",
    ]
    return subject, "".join(body)


# ----- one org, end to end ----------------------------------------------------------------


def build_report(db: Session, org: Organization, period: F.Period, *, now: datetime, llm=None) -> Dict[str, Any]:
    from app.services import org_report_ai as AI

    cfg = get_settings(org)
    org_today = org_local_now(org, now).date()
    sections = build_sections(db, org, period, now=now, org_today=org_today)
    output = None
    meta: Dict[str, Any] = {"prompt_version": AI.PROMPT_VERSION, "model": None, "error": None, "dropped": {}}
    ai_attempted = any(s.status == F.OK and s.facts for s in sections)
    if ai_attempted:
        output, meta = AI.generate(sections, org_id=org.id, org_name=org.name or "",
                                   consulting=F.has_matrix_access(db, org.id), llm=llm)
    subject, body = render(org.name or "", period, sections, output, ai_attempted=ai_attempted, cfg=cfg)
    return {"sections": sections, "output": output, "meta": meta, "subject": subject, "html": body,
            "has_anything": has_anything(sections)}


def recipients_for(db: Session, org: Organization) -> List[str]:
    from app.services.funnel_lead_notifications import get_funnel_lead_settings, resolve_recipients

    return resolve_recipients(db, org.id, get_funnel_lead_settings(org))


def send_html(subject: str, body: str, recipients: List[str]) -> int:
    from app.services.onboarding_email import send_onboarding_email

    sent = 0
    for addr in recipients:
        try:
            if send_onboarding_email(addr, subject, body):
                sent += 1
        except Exception as e:  # noqa: BLE001
            LOG.warning("org report send failed: %s", type(e).__name__)
    return sent


def _sections_from_json(raw: Any) -> List[F.Section]:
    out = []
    for s in raw or []:
        out.append(F.Section(key=s["key"], status=s["status"], reason=s.get("reason"),
                             horizon=F.Horizon(**(s.get("horizon") or {})),
                             facts=[F.Fact(**f) for f in s.get("facts") or []], extra=s.get("extra") or {}))
    return out


def _stamp_covered_followups(db: Session, org_id: uuid.UUID, sections: List[F.Section], period: F.Period,
                             now: datetime) -> int:
    """Follow-ups the report listed are not emailed again by the next daily leads email."""
    from app.models.pipeline_notification import PipelineNotification

    leads = next((s for s in sections if s.key == "leads"), None)
    ids = [uuid.UUID(f.data["client_id"]) for f in (leads.facts if leads else []) if f.data.get("event")]
    if not ids:
        return 0
    return db.query(PipelineNotification).filter(
        PipelineNotification.org_id == org_id,
        PipelineNotification.client_id.in_(ids),
        PipelineNotification.transition_date >= period.start,
        PipelineNotification.transition_date <= period.end,
        PipelineNotification.emailed_at.is_(None),
    ).update({PipelineNotification.emailed_at: now}, synchronize_session=False)


def _backoff(attempts: int) -> timedelta:
    return timedelta(minutes=min(240, 5 * (2 ** max(0, attempts - 1))))


def send_stored(db: Session, row: OrgReport, org: Organization, *, now: datetime) -> str:
    """Send a generated row; returns the new status. Commits."""
    from app.services.funnel_lead_notifications import _brevo_configured

    recipients = recipients_for(db, org)
    if not recipients or not _brevo_configured():
        row.status = S.SKIPPED
        row.error = "no recipients" if not recipients else "email not configured"
        db.commit()
        return row.status
    if send_html(row.subject or "", row.html or "", recipients):
        row.status, row.sent_at = S.SENT, now
        if (row.error or "").startswith("send failed"):
            row.error = None  # keep an AI note ("rejected", "llm_unavailable") for support
        try:
            _stamp_covered_followups(db, org.id, _sections_from_json(row.facts),
                                     F.Period(row.period_start, row.period_end), now)
        except Exception:
            LOG.exception("org report: stamping follow-ups failed org=%s", org.id)
    else:
        row.email_attempts = (row.email_attempts or 0) + 1
        if row.email_attempts >= MAX_SEND_ATTEMPTS:
            row.status, row.error = S.FAILED, "send failed after retries"
        else:
            row.email_next_attempt_at = now + _backoff(row.email_attempts)
            row.error = "send failed; will retry"
    db.commit()
    return row.status


def generate_and_send(db: Session, org_id: uuid.UUID, period_start: date, *, now: Optional[datetime] = None,
                      llm=None) -> Optional[str]:
    """Build, store and send one claimed report. Returns the final status; None if it is
    not a pending report (already built, or another worker holds it)."""
    now = now or datetime.utcnow()
    row = (db.query(OrgReport)
           .filter(OrgReport.org_id == org_id, OrgReport.period_start == period_start)
           .with_for_update(skip_locked=True).first())
    if row is None or row.status != S.PENDING:
        db.rollback()
        return None
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if org is None:
        db.rollback()
        return None
    period = F.Period(row.period_start, row.period_end)
    try:
        built = build_report(db, org, period, now=now, llm=llm)
    except Exception as exc:
        LOG.exception("org report build failed org=%s", org_id)
        db.rollback()
        row = db.query(OrgReport).filter(OrgReport.org_id == org_id, OrgReport.period_start == period_start).first()
        if row is not None:
            row.error = f"build failed: {type(exc).__name__}"
            row.updated_at = now  # stays pending: picked up again after PENDING_STALE_MINUTES
            db.commit()
        return S.PENDING
    row.facts = [s.to_json() for s in built["sections"]]
    row.output = built["output"]
    row.ai_used = built["output"] is not None
    row.prompt_version = built["meta"].get("prompt_version")
    row.model = (built["meta"].get("model") or None) and str(built["meta"]["model"])[:64]
    row.subject, row.html = built["subject"], built["html"]
    row.updated_at = now
    if not built["has_anything"]:
        row.status, row.error = S.SKIPPED, "no data for any section"
        db.commit()
        return row.status
    row.status = S.GENERATED
    row.error = built["meta"].get("error")
    db.commit()
    return send_stored(db, row, org, now=now)


def generate_and_send_job(org_id: str, period_start: str) -> None:
    """RQ / thread entry point."""
    from app.db.session import SessionLocal

    db = SessionLocal()
    try:
        generate_and_send(db, uuid.UUID(org_id), date.fromisoformat(period_start))
    except Exception:
        LOG.exception("org report job failed org=%s", org_id)
        db.rollback()
    finally:
        db.close()


# ----- worker pass ------------------------------------------------------------------------


def _claim(db: Session, org_id: uuid.UUID, period: F.Period, now: datetime) -> bool:
    stmt = (pg_insert(OrgReport.__table__)
            .values(id=uuid.uuid4(), org_id=org_id, period_start=period.start, period_end=period.end,
                    status=S.PENDING, ai_used=False, email_attempts=0, created_at=now, updated_at=now)
            .on_conflict_do_nothing(constraint="uq_org_reports_org_period")
            .returning(OrgReport.__table__.c.id))
    claimed = db.execute(stmt).first() is not None
    db.commit()
    return claimed


def _default_schedule(org_id: uuid.UUID, start: date) -> None:
    from app.long_jobs import schedule_background_work

    schedule_background_work(generate_and_send_job, None, str(org_id), start.isoformat(), job_timeout=600)


def flush_due_org_reports(db: Session, *, now: Optional[datetime] = None, schedule=None) -> int:
    """Worker entry point. Claims due weeks, schedules their builds, retries failed sends and
    stale builds, prunes old rows. Returns how many builds were scheduled. Never raises."""
    now = now or datetime.utcnow()
    schedule = schedule or _default_schedule
    scheduled = 0
    try:
        orgs = db.query(Organization).all()
    except Exception:
        LOG.exception("org report: org scan failed")
        db.rollback()
        return 0
    for org in orgs:
        if scheduled >= NEW_CLAIMS_PER_PASS:
            break  # the rest are still due on the next pass
        try:
            period = due_period(org, now)
            if period is None:
                continue
            row = db.query(OrgReport).filter(OrgReport.org_id == org.id, OrgReport.period_start == period.start).first()
            if row is None:
                if _claim(db, org.id, period, now):
                    schedule(org.id, period.start)
                    scheduled += 1
            elif row.status == S.PENDING and (row.updated_at or row.created_at) < now - timedelta(minutes=PENDING_STALE_MINUTES):
                row.updated_at = now  # re-claim a build that crashed or stalled
                db.commit()
                schedule(org.id, period.start)
                scheduled += 1
            elif row.status == S.GENERATED and row.sent_at is None and (
                    row.email_next_attempt_at is None or row.email_next_attempt_at <= now):
                send_stored(db, row, org, now=now)
        except Exception:
            LOG.exception("org report pass failed org=%s", org.id)
            db.rollback()
    try:
        cutoff = (now - timedelta(weeks=RETENTION_WEEKS)).date()
        db.query(OrgReport).filter(OrgReport.period_start < cutoff).delete(synchronize_session=False)
        db.commit()
    except Exception:
        LOG.exception("org report prune failed")
        db.rollback()
    return scheduled

"""The "This week" part of the daily report (ads_report.py), added once a week on the org's
chosen weekday: AI action items, core KPIs against the prior 4 weeks, content and roadmap.

Holds the facts (org_report_facts) to use, the one LLM call (org_report_ai), their rendering,
and the email helpers both share.
"""
from __future__ import annotations

import html
import logging
import re
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote
from zoneinfo import ZoneInfo

from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.organization import Organization
from app.services import org_report_facts as F

LOG = logging.getLogger(__name__)

def _bag(org: Optional[Organization]) -> Dict[str, Any]:
    return org.notification_settings if org is not None and isinstance(org.notification_settings, dict) else {}


def org_local_now(org: Organization, now_utc: datetime) -> datetime:
    try:
        tz = ZoneInfo(org.timezone or "UTC")
    except Exception:
        tz = ZoneInfo("UTC")
    return now_utc.replace(tzinfo=ZoneInfo("UTC")).astimezone(tz)


# ----- build ------------------------------------------------------------------------------


def build_sections(db: Session, org: Organization, period: F.Period, *, now: datetime,
                   org_today: date, high_only: bool = False) -> List[F.Section]:
    """What the AI reads. Ads are left out on purpose: the daily report judges them by its own
    rules, and a second opinion next to those would contradict them. Leads are only for the
    action items; the daily report lists them itself."""
    return [
        F.kpi_section(db, org.id, period),
        F.leads_section(db, org.id, period, now=now, high_only=high_only),
        F.content_section(db, org.id, now=now),
        F.roadmap_section(db, org.id, org_today=org_today),
    ]


def build_week(db: Session, org: Organization, org_today: date, *, now: datetime, high_only: bool = False,
               llm=None) -> Dict[str, Any]:
    """{html, lines, facts, has_anything} for the 7 days ending yesterday. Costs one LLM call."""
    from app.services import org_report_ai as AI

    org_id, org_name = org.id, org.name or ""
    period = F.period_ending_yesterday(org_today)
    sections = build_sections(db, org, period, now=now, org_today=org_today, high_only=high_only)
    output = None
    meta: Dict[str, Any] = {"prompt_version": AI.PROMPT_VERSION, "model": None, "error": None, "dropped": {}}
    ai_attempted = any(s.status == F.OK and s.facts for s in sections)
    if ai_attempted:
        consulting = F.has_matrix_access(db, org_id)
        db.commit()  # nothing is pending; do not hold a transaction open while the model answers
        output, meta = AI.generate(sections, org_id=org_id, org_name=org_name, consulting=consulting, llm=llm)
    body, lines = render_week(period, sections, output, ai_attempted=ai_attempted)
    return {
        "html": body, "lines": lines,
        "facts": {"start": period.start.isoformat(), "end": period.end.isoformat(), "output": output, "ai": meta,
                  "sections": [s.to_json() for s in sections]},
        # The daily part lists the leads, so on their own they only count through the AI's action items.
        "has_anything": bool((output or {}).get("action_items"))
        or any(s.status in (F.OK, F.PARTIAL) for s in sections if s.key != "leads"),
    }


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
            change = _kpi_change(d) or "-"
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


def _kpi_change(d: Dict[str, Any]) -> str:
    if d.get("delta_pct") is not None:
        return f"{d['delta_pct']:+.0f}%"
    return f"{d['delta_pts']:+.1f} pts" if d.get("delta_pts") is not None else ""


def _week_lines(sections: List[F.Section], output: Optional[Dict[str, Any]],
                facts: Dict[str, F.Fact]) -> List[Tuple[str, List[str]]]:
    """The short plain-text version for Discord."""
    by = {s.key: s for s in sections}
    out = [("This week's action items", [f"{i}. {a['title']}: {a['detail']}" for i, a in enumerate(
        (output or {}).get("action_items") or [], 1)])]
    kpis = []
    partial = by["kpis"].status == F.PARTIAL  # days are missing, so a change would read as a drop
    for f in by["kpis"].facts:
        if f.kind == "kpi":
            change = "" if partial else _kpi_change(f.data)
            kpis.append(f"{f.data['label']}: {F.fmt_value(f.data['value'], f.data['kind'])}"
                        + (f" ({change} vs the prior 4 weeks)" if change else ""))
    if kpis and by["kpis"].horizon.note:
        kpis.append(by["kpis"].horizon.note)
    out.append(("Core KPIs, last 7 days", kpis))
    picks = [(facts[x["fact"]], x["why"]) for x in ((output or {}).get("content") or {}).get("double_down") or []
             if x["fact"] in facts] or [(f, "") for f in by["content"].facts if f.data.get("role") in ("winning", "top")][:3]
    out.append(("Content to double down on", [_content_label(f) + (f": {why}" if why else "") for f, why in picks]))
    out.append(("Roadmap focus", [str(f.data.get("title") or "") for f in by["roadmap"].facts if f.kind == "task"]))
    return [(head, lines) for head, lines in out if lines]


def render_week(period: F.Period, sections: List[F.Section], output: Optional[Dict[str, Any]],
                *, ai_attempted: bool) -> Tuple[str, List[Tuple[str, List[str]]]]:
    """(email HTML, Discord sections as plain text)."""
    by = {s.key: s for s in sections}
    facts = _facts_by_id(sections)
    output = humanize_ids(output, facts)
    head = f"This week ({F.fmt_range(period.start, period.end)})"
    if output:
        note = "Recommendations are AI-generated from your Sweep OS data, so check them before acting."
    elif ai_attempted:
        note = "AI recommendations are not available this week, so this shows your data only."
    else:
        note = None
    body = "".join([
        f"<h1 style='font-size:19px;margin:36px 0 4px 0;'>{_e(head)}</h1>",
        _note(note),
        _render_actions(output, facts),
        _render_kpis(by["kpis"]),
        _render_content(by["content"], output, facts),
        _render_roadmap(by["roadmap"], output, facts),
    ])
    lines = _week_lines(sections, output, facts)
    return body, ([(head, [note])] if note and lines else []) + lines


# ----- shared by the reports --------------------------------------------------------------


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

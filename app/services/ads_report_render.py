"""Turns the daily report's facts (ads_report_facts.build_facts), and once a week the "This week"
part (org_report.build_week), into an email and Discord messages. The ad parts are left out for
an org without recent ad spend. Both show the same sections in the same order; Discord never carries a
lead's email, phone or handle, only a name, a reason and a link to the lead in Sweep OS."""
from __future__ import annotations

import html
import re
import uuid
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Tuple

from app.services.ads_report_facts import METRICS, money
from app.services.lead_contact import LeadContact, contact_links_html
from app.services.org_report import _FONT, _H2, _LINK, _MUTED, _frontend

_e = html.escape
LEVEL_TITLES = {"campaign": "Campaigns", "adset": "Ad sets", "ad": "Ads"}
LEVEL_WORDS = {"campaign": "campaign", "adset": "ad set", "ad": "ad"}
ADS_PATH = "/?tab=content_studio&sub=ads"
PIPELINE_PATH = "/?tab=pipeline"
CAMPAIGN_LINES = 8
CLOSES_SHOWN = 6
DISCORD_LEVEL_ROWS = 5
DISCORD_EMBED_CHARS = 3900  # Discord allows 4096 in a description
DISCORD_MESSAGE_CHARS = 5600  # and 6000 over all embeds of one message
NAME_CHARS = 70


def _day(iso: str) -> str:
    d = date.fromisoformat(iso)
    return f"{d:%b} {d.day}"


def _plural(n: int, one: str, many: Optional[str] = None) -> str:
    return f"{n:,} {one if n == 1 else (many or one + 's')}"


def _x(v: Optional[float]) -> str:
    return "-" if v is None else f"{v:.2f}x"


def _p(v: Optional[float]) -> str:
    return "-" if v is None else f"{v:g}%"


def _name(v: Any) -> str:
    text = " ".join(str(v or "").split())
    return text if len(text) <= NAME_CHARS else text[: NAME_CHARS - 1].rstrip() + "…"


def _value(key: str, v: Optional[float], cur: Optional[str]) -> str:
    return _p(v) if key in ("ctr", "conversion") else money(v, cur)


def _client_path(client_id: str) -> str:
    return f"{PIPELINE_PATH}&client={client_id}"


def title(f: Dict[str, Any], org_name: str) -> str:
    d = date.fromisoformat(f["report_date"])
    return f"{_name(org_name) or 'Your'} {'Ads' if f['has_ads'] else 'Daily'} Recap: {d:%a}, {d:%b} {d.day}"


# ----- lines shared by both formats (plain text) ------------------------------------------


def _calls_yesterday(f: Dict[str, Any]) -> str:
    c = f["calls_yesterday"]
    parts = [f"{c['booked']} booked", f"{c['showed']} showed", _plural(c["no_show"], "no-show")]
    if c["unmarked"]:
        parts.append(f"{c['unmarked']} not marked yet")
    return " · ".join(parts) + (f" ({c['from_ads']} from ads)" if f["has_ads"] else "")


def scoreboard_lines(f: Dict[str, Any]) -> List[Tuple[str, str]]:
    """Empty without ads and without calls yesterday."""
    yesterday = [("Calls (yesterday)", _calls_yesterday(f))] if f["calls_yesterday"]["booked"] else []
    if not f["has_ads"]:
        return yesterday
    s, cur = f["scoreboard"], f["currency"]
    roas = f"{_x(s['roas'])} ({money(s['cash_cents'])} cash / {money(s['spend_cents'], cur)} spent)"
    if s["cash_cents"] and s["tied_cash_cents"] != s["cash_cents"]:
        roas += f". {money(s['tied_cash_cents'])} of that cash is tied to a specific ad"
    spend = f"{money(s['spend_yesterday_cents'], cur)} yesterday"
    if s["daily_budget_cents"]:
        spend += f" · {money(s['daily_budget_cents'], cur)}/day budget"
    total = f"{s['calls']} booked"
    if s["calls"]:
        total += (f" ({money(s['cost_per_call_cents'], cur)}/call) · {_p(s['show_pct'])} showed ({s['showed']}/{s['calls']})"
                  f" · {_p(s['close_pct'])} close rate ({s['closed']}/{s['showed']} showed)")
    if s["upcoming"]:
        total += f" · {s['upcoming']} more coming up"
    return [("ROAS", roas), ("Spend", spend), *yesterday, ("Calls (ads total)", total)]


def tracking_line(f: Dict[str, Any]) -> Optional[str]:
    gap = f["tracking_gap"]
    if not gap:
        return None
    return (f"Meta reports {_plural(gap['results'], 'result')} but only {_plural(gap['leads'], 'lead')} in Sweep OS "
            f"{'is' if gap['leads'] == 1 else 'are'} marked as coming from ads, so calls, cash and ROAS from ads are likely too low.")


def close_line(c: Dict[str, Any]) -> str:
    bits = [money(c["cash_cents"]) if c["cash_cents"] else "no payment recorded yet"]
    if c["offer"]:
        bits.append(_name(c["offer"]))
    bits.append(f"closed {_day(c['date'])}")
    bits.append(f"from {_name(c['ad'])}" if c["ad"] else "from ads, exact ad unconfirmed")
    return " · ".join(bits)


def campaign_line(c: Dict[str, Any], cur: Optional[str]) -> str:
    bits = [money(c["spend_cents"], cur)]
    if c["events"]:
        label = c["event_label"] if c["events"] != 1 else c["event_label"].rstrip("s")
        # Meta's own count: say so, because the lead counts elsewhere in the report are Sweep OS's.
        bits.append(f"{c['events']:,} Meta {label} ({money(c['cost_cents'], cur)} each)")
    elif c["lead_goal"]:
        bits.append("no results")
    else:
        bits.append("not a lead campaign")
    if c["roas"] is not None:
        ahead = f" + {c['upcoming']} upcoming" if c["upcoming"] else ""
        bits += [_plural(c["calls"], "call") + ahead, _x(c["roas"])]
    if not c["delivering"]:
        bits.append("not delivering now")
    return " · ".join(bits)


def split_campaigns(rows: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """The campaigns worth a line each, and the small ones that share one."""
    total = sum(r["spend_cents"] for r in rows)
    big = [r for r in rows[:CAMPAIGN_LINES] if r["spend_cents"] >= total * 0.02 or r["calls"] or r["cash_cents"]]
    return big, [r for r in rows if r not in big]


def small_campaigns_line(rest: List[Dict[str, Any]], cur: Optional[str]) -> Optional[str]:
    if not rest:
        return None
    return f"{_plural(len(rest), 'smaller campaign')}: {money(sum(r['spend_cents'] for r in rest), cur)} together"


def off_line(x: Dict[str, Any], cur: Optional[str]) -> str:
    return (f"{money(x['spend_cents'], cur)} spent · {_plural(x['calls'], 'call')} · {money(x['cash_cents'])} cash. "
            f"Why: {x['why']}.")


def off_summary(f: Dict[str, Any]) -> List[str]:
    """Empty when nothing is flagged and nothing is rejected."""
    out, cur = [], f["currency"]
    if f["turn_off"]:
        out.append(f"Frees about {money(sum(x['per_day_cents'] for x in f['turn_off']), cur)}/day.")
    keep = f["staying_on"]
    if keep and f["turn_off"]:
        names = []
        for k in keep:
            why = _x(k["roas"]) if k["cash_cents"] else (
                _plural(k["calls"], "call") + " booked" if k["calls"] else "not enough spend to judge")
            names.append(f"{_name(k['name'])} ({why})")
        out.append("Staying on: " + ", ".join(names) + ".")
    if f["rejected"]:
        shown = ", ".join(_name(n) for n in f["rejected"][:3])
        more = f" and {len(f['rejected']) - 3} more" if len(f["rejected"]) > 3 else ""
        out.append(f"Heads up: {_plural(len(f['rejected']), 'ad is', 'ads are')} rejected or limited by Meta: {shown}{more}.")
    return out


def month_lines(f: Dict[str, Any], sync_note: Optional[str] = None) -> Tuple[str, List[Tuple[str, str]]]:
    """The KPIs that have data; without any, the section is left out."""
    m, cur = f["month"], f["currency"]
    d1, d2 = date.fromisoformat(m["start"]), date.fromisoformat(m["end"])
    head = f"Month to Date ({d1:%b} {d1.day}{'' if d1 == d2 else f' to {d2.day}'})"
    base = f"{_plural(m['visitors'], 'landing page visitor')} + {_plural(m['conversations'], 'new conversation')}"
    # Without the last days of spend, ROAS would read too high.
    spend_known = m["spend_cents"] and (f["has_ads"] or not sync_note)
    lines = []
    if spend_known:
        lines.append(("Revenue and spend",
                      f"{money(m['cash_cents'])} rev · {money(m['spend_cents'], cur)} spend · {_x(m['roas'])} ROAS"))
    elif m["cash_cents"]:
        lines.append(("Revenue", money(m["cash_cents"])))
    if m["new_orders"]:
        lines.append(("AOV", f"{money(m['aov_cents'])} (first payment of {_plural(m['new_orders'], 'new customer')})"))
    if m["visitors"] + m["conversations"]:
        lines.append(("Conversion to booked call",
                      f"{_p(m['conversion_pct'])} ({_plural(m['booked'], 'call')} from {base})"))
    elif m["booked"]:
        lines.append(("Calls booked", str(m["booked"])))
    if m["show_up_pct"] is not None:
        lines.append(("Show up rate", f"{_p(m['show_up_pct'])} ({m['taken']} taken)"))
    if m["close_pct"] is not None:
        lines.append(("Close rate", f"{_p(m['close_pct'])} ({m['closed']} closed)"))
    return head, lines


def quality_lines(f: Dict[str, Any]) -> List[str]:
    q, cur = f["lead_quality"], f["currency"]
    if not q["total"]:
        return []
    out = [
        f"{_plural(q['total'], 'new ad lead')}: {q['high']} high, {q['medium']} medium, {q['low']} low"
        + (f", {q['unscored']} not scored" if q["unscored"] else "")
        + f". {q['booked']} booked a call ({_p(q['booked_pct'])})."]
    if q["high"] and q["cost_per_high_cents"]:
        out.append(f"{money(q['cost_per_high_cents'], cur)} of ad spend per high-quality lead.")
    if q["reachable"] < q["total"]:
        out.append(f"{q['total'] - q['reachable']} left no phone or Instagram, so email is the only way to reach them.")
    return out


def quality_group_line(g: Dict[str, Any]) -> str:
    return f"{_plural(g['total'], 'lead')} · {g['high']} high, {g['medium']} medium, {g['low']} low · {g['booked']} booked"


def has_content(f: Dict[str, Any], sync_note: Optional[str] = None) -> bool:
    """False when every section of the daily part would be left out."""
    return bool(f["has_ads"] or scoreboard_lines(f) or f["calls_yesterday"]["no_shows"] or f["follow_ups"]["items"]
                or month_lines(f, sync_note)[1]
                # Spend this month but no fresh ad data: the note about the connection is the news.
                or (sync_note and f["month"]["spend_cents"]))


def data_notes(f: Dict[str, Any], sync_note: Optional[str] = None) -> List[str]:
    cur = (f["currency"] or "USD").upper()
    mixed = ([f"Ad spend is in {cur} and cash is not converted, so ROAS is approximate."]
             if cur != "USD" and (f["has_ads"] or f["month"]["spend_cents"]) else [])
    if not f["has_ads"] and f["ads_connected"] and sync_note:
        return ["No ad data for the last 7 days, so ads are left out."]
    if not f["has_ads"]:
        return ["No ad spend in the last 7 days, so ads are left out.", *mixed] if f["ads_connected"] else []
    out = ["Costs compared are the last 7 days. Totals count from "
           f"{_day(f['since'])}, the first day of ad data in Sweep OS."]
    if f["source"] == "sweep":
        out.append("CPL and cost per call use leads and calls tracked in Sweep OS; cost per registration and "
                   "cost per result are Meta's counts.")
    else:
        out.append("Too few leads carry an ad tag to split them by ad, so CPL and cost per call use Meta's own counts.")
    return out + mixed


# ----- email ------------------------------------------------------------------------------


def _a(path: str, label: str) -> str:
    return f"<a href='{_e(_frontend() + path)}' style='{_LINK}'>{_e(label)}</a>"


def _ul(items: List[str]) -> str:
    return ("<ul style='margin:6px 0 0 0;padding-left:18px;font-size:14px;'>"
            + "".join(f"<li style='margin-bottom:6px;'>{x}</li>" for x in items) + "</ul>") if items else ""


def _para(text: str, muted: bool = False) -> str:
    return f"<p style='{_MUTED if muted else 'font-size:14px;'}margin:6px 0;'>{text}</p>"


def _pairs(rows: List[Tuple[str, str]]) -> str:
    return "".join(_para(f"<strong>{_e(k)}:</strong> {_e(v)}") for k, v in rows)


def _h(text: str) -> str:
    return f"<h2 style='{_H2}'>{_e(text)}</h2>"


_CELL = "padding:3px 4px 8px 0;font-size:12px;white-space:nowrap;vertical-align:top;"


def _cell(key: str, row: Dict[str, Any], cur: Optional[str]) -> str:
    text = _e(_value(key, row["values"].get(key), cur))
    mark = (row.get("marks") or {}).get(key)
    if mark:  # the word is there too, so the colour is never the only signal
        color = "#047857" if mark == "best" else "#b91c1c"
        text = f"<span style='color:{color};font-weight:600;'>{text}<br><span style='font-size:10px;'>{mark}</span></span>"
    return f"<td style='{_CELL}'>{text}</td>"


def _comparison_email(f: Dict[str, Any]) -> str:
    cur = f["currency"]
    head = "".join(
        f"<th align='left' style='padding:4px 4px 4px 0;font-size:11px;color:#6b7280;font-weight:600;'>{_e(label)}</th>"
        for label in ["Spend"] + [label for _k, label, _l in METRICS])
    blocks = [{"title": "Whole account", "rows": [
        {"name": n, **f["account"][k]} for k, n in (
            ("yesterday", "Yesterday"), ("week", "Last 7 days"), ("prior", "7 days before that"))], "more": 0}]
    blocks += [{"title": LEVEL_TITLES[lv["level"]], **lv} for lv in f["levels"] if lv["rows"]]
    out = _h("Cost comparison, last 7 days")
    for b in blocks:
        body = ""
        for r in b["rows"]:
            off = " <span style='color:#9ca3af;'>(off)</span>" if r.get("active") is False else ""
            body += (f"<tr><td colspan='{len(METRICS) + 1}' style='padding:6px 0 0 0;font-size:13px;font-weight:600;"
                     f"border-top:1px solid #f3f4f6;'>{_e(_name(r['name']))}{off}</td></tr>"
                     f"<tr><td style='{_CELL}'>{_e(money(r['spend_cents'], cur))}</td>"
                     + "".join(_cell(k, r, cur) for k, _label, _l in METRICS) + "</tr>")
        out += (f"<h3 style='font-size:14px;margin:16px 0 4px 0;'>{_e(b['title'])}</h3>"
                "<div style='overflow-x:auto;'><table cellpadding='0' cellspacing='0' "
                f"style='width:100%;border-collapse:collapse;'><tr>{head}</tr>{body}</table></div>")
        if b["more"]:
            out += _para(_e(f"{b['more']} more with {money(b['more_spend_cents'], cur)} spend, in the Ads tab."), True)
    return out


def _email_ads(f: Dict[str, Any]) -> List[str]:
    """Closes, campaigns, and what to scale or turn off."""
    cur, out = f["currency"], []
    closes = f["closes"]
    if closes["items"]:
        out.append(_h("Closes"))
        out.append(_ul([
            ("<strong style='color:#047857;'>New:</strong> " if c["new"] else "")
            + _a(_client_path(c["client_id"]), _name(c["name"])) + ": " + _e(close_line(c))
            for c in closes["items"][:CLOSES_SHOWN]]))
        out.append(_para(_e(f"{_plural(closes['total'], 'close')} from ads so far."), True))

    big, rest = split_campaigns(f["campaigns"])
    if f["campaigns"]:
        out.append(_h(f"Campaigns (since {_day(f['since'])})"))
    out.append(_ul([f"<strong>{_e(_name(c['name']))}</strong>: {_e(campaign_line(c, cur))}" for c in big]))
    small = small_campaigns_line(rest, cur)
    out.append(_para(_e(small), True) if small else "")

    if f["scale"]["picks"]:
        out.append(_h("Scale? (your call, nothing changes on its own)"))
        out.append(_ul([f"<strong>{_e(_name(p['name']))}</strong> (ad set): {_e(p['why'])}." for p in f["scale"]["picks"]]))
    off = off_summary(f)
    if f["turn_off"] or off:
        out.append(_h("Turn off? (your call, nothing changes on its own)"))
    out.append(_ul([f"<strong>{_e(_name(x['name']))}</strong> ({LEVEL_WORDS[x['level']]}): {_e(off_line(x, cur))}"
                    for x in f["turn_off"]]))
    out += [_para(_e(line)) for line in off]
    return out


def _email_quality(f: Dict[str, Any]) -> List[str]:
    lines = quality_lines(f)
    out = [_h("Lead quality, last 7 days")] if lines else []
    out += [_para(_e(line)) for line in lines]
    out.append(_ul([f"<strong>{_e(_name(g['name']))}</strong>: {_e(quality_group_line(g))}"
                    for g in f["lead_quality"].get("by_campaign") or []]))

    out.append(_comparison_email(f))
    return out


def render_email(f: Dict[str, Any], org_name: str, sync_note: Optional[str] = None,
                 week: Optional[Dict[str, Any]] = None) -> Tuple[str, str]:
    heading = title(f, org_name)
    subject = heading
    if f["has_ads"] and f["scoreboard"]["roas"] is not None:
        subject += f" · {_x(f['scoreboard']['roas'])} ROAS"
    out = [f"<div style=\"{_FONT}max-width:680px;margin:0 auto;\">",
           f"<h1 style='font-size:21px;margin:0 0 4px 0;'>{_e(heading)}</h1>"]
    if sync_note:
        out.append("<p style='background:#fef3c7;color:#92400e;padding:8px 12px;border-radius:6px;font-size:13px;'>"
                   f"{_e(sync_note)}</p>")
    score = scoreboard_lines(f)
    if score:
        out += [_h("Scoreboard"), _pairs(score)]
    if f["has_ads"]:
        gap = tracking_line(f)
        out.append(_para(_e(gap), True) if gap else "")
        out += _email_ads(f)

    no_shows = f["calls_yesterday"]["no_shows"]
    if no_shows:
        out.append(_h("Yesterday's no-shows"))
        out.append(_ul([_a(_client_path(n["client_id"]), _name(n["name"])) + " " + _e(_no_show_tail(n)) for n in no_shows]))

    fu = f["follow_ups"]
    if fu["items"]:
        out.append(_h("Follow up with"))
        out.append(_ul([
            _a(_client_path(x["client_id"]), _name(x["name"])) + ": " + _e(_follow_up_tail(x))
            + f"<div style='{_MUTED}'>" + contact_links_html(LeadContact(
                client_id=uuid.UUID(x["client_id"]), name=x["name"], email=x["email"], phone=x["phone"],
                instagram=x["instagram"])) + "</div>"
            for x in fu["items"]]))
        if fu["more"]:
            out.append(_para(_a(PIPELINE_PATH, f"{fu['more']} more in your pipeline"), True))

    if f["has_ads"]:
        out += _email_quality(f)
    head, rows = month_lines(f, sync_note)
    if rows:
        out += [_h(head), _pairs(rows)]
    if week:
        out.append(week["html"])
    out.append(_para(_a(ADS_PATH, "Full details in the Ads tab") if f["has_ads"]
                     else _a(PIPELINE_PATH, "Open your pipeline")))
    out.append("<p style='color:#9ca3af;font-size:12px;margin-top:28px;'>"
               + _e(" ".join([*data_notes(f, sync_note), "Manage this report in Settings, Notifications."])) + "</p></div>")
    return subject[:255], "".join(out)


def _no_show_tail(n: Dict[str, Any]) -> str:
    bits = [n["time"]] + ([n["note"]] if n["note"] else []) + ([f"from {_name(n['ad'])}"] if n["ad"] else [])
    return "(" + " · ".join(bits) + ")"


def _follow_up_tail(x: Dict[str, Any]) -> str:
    bits = [x["why"].rstrip(".")]
    if x["score"] is not None:
        bits.append(f"score {x['score']}")
    if x["ad"]:
        bits.append(f"from {_name(x['ad'])}")
    return " · ".join(bits)


# ----- Discord ----------------------------------------------------------------------------

_MD = re.compile(r"([\\*_~`|\[\]<>#@])")


def _d(text: Any) -> str:
    """Escape Discord markdown and mentions: names come from ads and leads, not from us."""
    return _MD.sub(r"\\\1", str(text))


def _dl(path: str, label: str) -> str:
    return f"[{_d(label)}]({_frontend()}{path})"


def _metrics_discord(r: Dict[str, Any], cur: Optional[str]) -> str:
    parts = []
    for key, label, _lower in METRICS:
        if r["values"].get(key) is None:
            continue  # the email's table shows the gaps; here they are only noise
        mark = {"best": " 🟢", "worst": " 🔴"}.get((r.get("marks") or {}).get(key), "")
        parts.append(f"{label} {_value(key, r['values'].get(key), cur)}{mark}")
    return " · ".join(parts) or "No spend or no data"


def _discord_ads(f: Dict[str, Any]) -> List[Tuple[str, List[str]]]:
    cur = f["currency"]
    out: List[Tuple[str, List[str]]] = []
    closes = f["closes"]
    out.append(("Closes", [
        ("**New:** " if c["new"] else "") + _dl(_client_path(c["client_id"]), _name(c["name"])) + ": " + _d(close_line(c))
        for c in closes["items"][:CLOSES_SHOWN]] + [f"{_plural(closes['total'], 'close')} from ads so far."]
        if closes["items"] else []))

    big, rest = split_campaigns(f["campaigns"])
    small = small_campaigns_line(rest, cur)
    out.append((f"Campaigns (since {_day(f['since'])})",
                [f"**{_d(_name(c['name']))}**: {_d(campaign_line(c, cur))}" for c in big] + ([_d(small)] if small else [])))
    out.append(("Scale? (your call)",
                [f"**{_d(_name(p['name']))}** (ad set): {_d(p['why'])}." for p in f["scale"]["picks"]]))
    out.append(("Turn off? (your call)",
                [f"**{_d(_name(x['name']))}** ({LEVEL_WORDS[x['level']]}): {_d(off_line(x, cur))}" for x in f["turn_off"]]
                + [_d(line) for line in off_summary(f)]))
    return out


def _discord_costs(f: Dict[str, Any]) -> List[Tuple[str, List[str]]]:
    cur = f["currency"]
    out: List[Tuple[str, List[str]]] = []
    out.append(("Lead quality, last 7 days", [_d(line) for line in quality_lines(f)] + [
        f"**{_d(_name(g['name']))}**: {_d(quality_group_line(g))}" for g in f["lead_quality"].get("by_campaign") or []]))

    compare = [f"**{n}** ({money(f['account'][k]['spend_cents'], cur)})\n{_metrics_discord(f['account'][k], cur)}"
               for k, n in (("yesterday", "Account yesterday"), ("week", "Account, 7 days"),
                            ("prior", "Account, 7 days before"))]
    out.append(("Cost comparison (🟢 best, 🔴 worst)", compare))
    for lv in f["levels"]:
        rows = lv["rows"][:DISCORD_LEVEL_ROWS]
        if not rows:
            continue
        lines = [f"**{_d(_name(r['name']))}** ({money(r['spend_cents'], cur)}{'' if r['active'] else ', off'})\n"
                 f"{_metrics_discord(r, cur)}" for r in rows]
        hidden = lv["more"] + len(lv["rows"]) - len(rows)
        if hidden:
            lines.append(_dl(ADS_PATH, f"{hidden} more in the Ads tab"))
        out.append((f"{LEVEL_TITLES[lv['level']]}, last 7 days", lines))
    return out


def discord_sections(f: Dict[str, Any], org_name: str, sync_note: Optional[str] = None,
                     week: Optional[Dict[str, Any]] = None) -> List[Tuple[str, List[str]]]:
    first = [f"**{_d(k)}:** {_d(v)}" for k, v in scoreboard_lines(f)]
    if sync_note:
        first.insert(0, f"⚠️ {_d(sync_note)}")
    gap = tracking_line(f) if f["has_ads"] else None
    if gap:
        first.append(_d(gap))
    out: List[Tuple[str, List[str]]] = [(title(f, org_name), first)]
    if f["has_ads"]:
        out += _discord_ads(f)
    if f["calls_yesterday"]["no_shows"]:
        out.append(("Yesterday's no-shows", [
            _dl(_client_path(n["client_id"]), _name(n["name"])) + " " + _d(_no_show_tail(n))
            for n in f["calls_yesterday"]["no_shows"]]))
    fu = f["follow_ups"]
    out.append(("Follow up with", [
        _dl(_client_path(x["client_id"]), _name(x["name"])) + ": " + _d(_follow_up_tail(x)) for x in fu["items"]]
        + ([_dl(PIPELINE_PATH, f"{fu['more']} more in your pipeline")] if fu["more"] else [])))
    if f["has_ads"]:
        out += _discord_costs(f)
    head, rows = month_lines(f, sync_note)
    out.append((head, [f"**{_d(k)}:** {_d(v)}" for k, v in rows]))
    if week:
        out += [(h, [_d(line) for line in lines]) for h, lines in week["lines"]]
    link = _dl(ADS_PATH, "Full details in the Ads tab") if f["has_ads"] else _dl(PIPELINE_PATH, "Open your pipeline")
    notes = data_notes(f, sync_note)
    out = [(h, lines) for h, lines in out if lines] or [(title(f, org_name), first)]
    if not first and out[0][1] is not first:  # no scoreboard, so the report's title goes on the first section there is
        out[0] = (f"{title(f, org_name)} · {out[0][0]}", out[0][1])
    out[-1][1].extend([link] + (["-# " + _d(" ".join(notes))] if notes else []))
    return out


def pack_embeds(sections: List[Tuple[str, List[str]]]) -> List[List[Dict[str, Any]]]:
    """Sections -> messages, each within Discord's limits. A section too long for one embed
    continues in the next; nothing is cut."""
    embeds: List[Dict[str, Any]] = []
    for head, lines in sections:
        chunk: List[str] = []
        size, part = 0, 0
        for line in [ln[:DISCORD_EMBED_CHARS] for ln in lines if ln]:
            if chunk and size + len(line) + 1 > DISCORD_EMBED_CHARS:
                embeds.append({"title": (head if not part else f"{head} (continued)")[:256], "description": "\n".join(chunk)})
                chunk, size, part = [], 0, part + 1
            chunk.append(line)
            size += len(line) + 1
        if chunk:
            embeds.append({"title": (head if not part else f"{head} (continued)")[:256], "description": "\n".join(chunk)})
    messages: List[List[Dict[str, Any]]] = []
    used = 0
    for e in embeds:
        n = len(e["title"]) + len(e["description"])
        if not messages or used + n > DISCORD_MESSAGE_CHARS or len(messages[-1]) >= 10:
            messages.append([])
            used = 0
        messages[-1].append(e)
        used += n
    return messages


def render_discord(f: Dict[str, Any], org_name: str, sync_note: Optional[str] = None,
                   week: Optional[Dict[str, Any]] = None) -> List[List[Dict[str, Any]]]:
    return pack_embeds(discord_sections(f, org_name, sync_note, week))


def as_of(iso: Optional[str], tz) -> str:
    """'Dec 29, 6:10 AM' in the org's timezone, for a stored time (UTC when it has no zone)."""
    if not iso:
        return "an unknown time"
    from zoneinfo import ZoneInfo

    t = datetime.fromisoformat(iso)
    t = (t if t.tzinfo else t.replace(tzinfo=ZoneInfo("UTC"))).astimezone(tz)
    return f"{t:%b} {t.day}, " + t.strftime("%I:%M %p").lstrip("0")

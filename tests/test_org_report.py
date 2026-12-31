"""The weekly part of the daily report: its rendering, and the shared email sender.
When it is added, sent and retried is covered in test_ads_report.py."""
import uuid
from datetime import date

from app.services import org_report as R
from app.services import org_report_facts as F
from app.services.org_report_facts import INSUFFICIENT, OK, Fact, Horizon, Section


def _sections(client_id=None):
    return [
        Section("kpis", OK, horizon=Horizon(note="No comparison yet."),
                extra={"window": "Nov 30 to Dec 6", "baseline_window": None},
                facts=[Fact("K1", "kpi", "Cash: $500", {"label": "Cash <b>", "value": 500.0, "kind": "currency",
                                                          "aggregation": "sum", "baseline": None})]),
        Section("leads", OK, facts=[Fact("L1", "lead", "L1: went cold", {
            "client_id": client_id or str(uuid.uuid4()), "name": "Zelda <Rivera>", "email": "zelda@lead.test",
            "phone": "+15555550100", "instagram": "zelda.ig", "event": "went_cold", "why": "went cold on Dec 3"})]),
        Section("content", INSUFFICIENT, reason="3 Instagram posts in the last 28 days; need 8.",
                extra={"link_path": "/?tab=x"}),
        Section("roadmap", OK, extra={"link_path": "/?tab=roadmap"}, facts=[
            Fact("R1", "task", "Roadmap task (this week): Script VSL", {"title": "Script VSL", "when": "this week", "sop": "S1"}),
            Fact("R2", "task", "Roadmap task: Old", {"title": "Old", "when": "unfinished from last week", "sop": None}),
            Fact("S1", "sop", 'SOP "VSL"', {"resource_id": "doc/../1?x=<y>", "title": "How to <VSL>"}),
        ]),
    ]


PERIOD = F.Period(date(2026, 11, 30), date(2026, 12, 6))


def _render(out, ai_attempted=True):
    return R.render_week(PERIOD, _sections(), out, ai_attempted=ai_attempted)


def test_render_without_ai_shows_the_data_and_safe_links(monkeypatch):
    monkeypatch.setattr(R.settings, "FRONTEND_URL", "https://app.test/")
    body, lines = _render(None)
    assert "This week (Nov 30 to Dec 6)" in body
    assert "AI recommendations are not available this week" in body and "AI-generated" not in body
    assert "Cash &lt;b&gt;" in body and "No comparison yet." in body
    assert "Content plan" not in body and "3 Instagram posts" not in body  # nothing to show: left out
    assert "zelda" not in body.lower()  # the daily part lists the leads
    assert "https://app.test/?sop=doc%2F..%2F1%3Fx%3D%3Cy%3E" in body and "How to &lt;VSL&gt;" in body
    assert "(carried over)" in body
    assert dict(lines)["Core KPIs, last 7 days"] == ["Cash <b>: $500", "No comparison yet."] and dict(lines)["Roadmap focus"] == ["Script VSL", "Old"]
    assert "AI recommendations" not in _render(None, ai_attempted=False)[0]


def test_render_with_ai_uses_only_validated_items(monkeypatch):
    monkeypatch.setattr(R.settings, "FRONTEND_URL", "https://app.test")
    out = {"action_items": [{"title": "Do <it>", "detail": "x", "facts": ["R1", "S1"], "sops": ["S1", "K1", "S9"]}],
           "leads": [], "ads": [], "roadmap": [{"fact": "R2", "why": "Due", "sop": None}],
           "content": {"double_down": [], "new_angles": [], "avoid": []}}
    body, lines = _render(out)
    assert "Do &lt;it&gt;" in body and body.count("?sop=") == 1  # K1 and an unknown S9 never become links
    assert "not available this week" not in body and "AI-generated" in body
    roadmap = body.split("Roadmap focus", 1)[1]
    assert "Old" in roadmap and "Script VSL" not in roadmap  # the AI's pick, not the full list
    assert dict(lines)["This week's action items"] == ["1. Do <it>: x"]


def test_partial_kpis_carry_their_note_and_no_change():
    from app.services.org_report_facts import PARTIAL

    data = {"label": "Cash", "value": 500.0, "kind": "currency", "aggregation": "sum", "baseline": 5000.0, "delta_pct": -90.0}

    def lines(status):
        kpis = Section("kpis", status, horizon=Horizon(note="KPIs were entered on 1 of 7 days."),
                       extra={"baseline_window": "x"}, facts=[Fact("K1", "kpi", "x", data)])
        return dict(R.render_week(PERIOD, [kpis, *_sections()[1:]], None, ai_attempted=False)[1])["Core KPIs, last 7 days"]

    assert lines(PARTIAL) == ["Cash: $500", "KPIs were entered on 1 of 7 days."]
    assert "-90%" in lines(OK)[0]


def test_a_week_without_anything_to_show_is_empty():
    none = [Section(k, INSUFFICIENT, reason="No data.") for k in ("kpis", "leads", "content", "roadmap")]
    assert R.render_week(PERIOD, none, None, ai_attempted=False) == ("", [])
    none[2] = Section("content", OK, horizon=Horizon(note="No angle has won yet."), facts=[])
    assert R.render_week(PERIOD, none, None, ai_attempted=False)[0] == ""


def test_a_roadmap_with_only_pacing_reaches_discord_too():
    none = [Section(k, INSUFFICIENT) for k in ("kpis", "leads", "content")]
    road = Section("roadmap", OK, facts=[Fact("R1", "pacing", "Roadmap starts Jan 5.", {})])
    body, lines = R.render_week(PERIOD, [*none, road], None, ai_attempted=False)
    assert "Roadmap starts Jan 5." in body and lines == [("Roadmap focus", ["Roadmap starts Jan 5."])]


def test_leads_alone_count_only_with_action_items(monkeypatch):
    from types import SimpleNamespace

    from app.services import org_report_ai

    monkeypatch.setattr(R, "build_sections", lambda *_a, **_k: [
        Section("kpis", INSUFFICIENT), _sections()[1], Section("content", INSUFFICIENT), Section("roadmap", INSUFFICIENT)])
    monkeypatch.setattr(F, "has_matrix_access", lambda *_a, **_k: False)
    org, db = SimpleNamespace(id=uuid.uuid4(), name="Acme"), SimpleNamespace(commit=lambda: None)

    def week(items):
        monkeypatch.setattr(org_report_ai, "generate", lambda *_a, **_k: ({"action_items": items}, {}))
        return R.build_week(db, org, date(2026, 12, 7), now=None)

    got = week([{"title": "Call L1", "detail": "Today", "facts": ["L1"], "sops": []}])
    assert got["has_anything"] and "Zelda" in got["html"]
    assert not week([])["has_anything"]


def test_fact_ids_become_names_for_the_reader():
    facts = {f.id: f for s in _sections() for f in s.facts}
    out = R.humanize_ids({"action_items": [{"title": "Call L1 today", "detail": "Behind on Cash <b> (K1, R1). Use S1.",
                                            "facts": ["L1", "K1"], "sops": ["S1"]}],
                          "leads": [{"fact": "L1", "reason": "Went cold (see L1)"}]}, facts)
    a = out["action_items"][0]
    assert a["title"] == "Call Zelda <Rivera> today"
    assert a["detail"] == 'Behind on Cash <b>. Use the "How to <VSL>" SOP.'
    assert a["facts"] == ["L1", "K1"] and a["sops"] == ["S1"]  # id fields untouched
    assert out["leads"][0] == {"fact": "L1", "reason": "Went cold"}
    assert R.humanize_ids(None, facts) is None


def test_rendered_report_never_shows_raw_ids(monkeypatch):
    out = {"action_items": [{"title": "Re-engage L1 and K9", "detail": "L1 went cold (L1).", "facts": ["L1"], "sops": []}],
           "leads": [], "ads": [], "roadmap": [], "content": {"double_down": [], "new_angles": [], "avoid": []}}
    body, _lines = _render(out)
    assert "Re-engage Zelda &lt;Rivera&gt; and this" in body and "L1" not in body and "K9" not in body


# ----- sender ------------------------------------------------------------------------------


def test_reports_send_through_the_global_onboarding_brevo_sender(monkeypatch):
    """Scheduled and test reports must go out from the same global Brevo account and sender
    as onboarding invites (BREVO_API_KEY + SUDO_ADMIN_EMAIL), never an org's own Brevo."""
    import app.services.onboarding_email as onboarding_email

    calls = []

    def fake_send(to_email, subject, html, *a, **k):
        calls.append((to_email, subject))
        return to_email != "fails@example.com"

    monkeypatch.setattr(onboarding_email, "send_onboarding_email", fake_send)
    sent = R.send_html("Weekly report", "<p>hi</p>", ["a@example.com", "fails@example.com"])
    assert sent == 1
    assert calls == [("a@example.com", "Weekly report"), ("fails@example.com", "Weekly report")]

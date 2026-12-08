"""Call insight split: Stage A questions, threshold bands, merge, low-signal path, modes, redaction."""
from unittest.mock import MagicMock, patch

import pytest

from app.services import call_insight_jev as cj
from app.services.call_insight_ai import validate_and_normalize_insight_json

PACK = {
    "client": {"identity": {"display_name": "Dana Cole", "first_name": "Dana", "last_name": "Cole",
                            "primary_email": "dana@x.com", "instagram": "@danafit"}},
    "call_text": {"summary": "Sales call about the 12-week program.",
                  "transcript": "Coach Sam: what's holding you back?\nDana Cole: honestly the price, and I'd need to ask my husband."},
}
ATTENDEES = [{"name": "Sam Reyes", "email": "sam@coach.com"}, {"name": "Dana Cole"}]


def ans(p, conf=None):
    return {"value": p, "confidence": abs(2 * p - 1) if conf is None else conf, "probabilities": {}}


def choice(v, conf=0.8):
    return {"value": v, "confidence": conf, "probabilities": {}}


LEAD_ANSWERS = {
    "substantive": ans(0.95),
    "call_type": choice("sales_call"),
    "outcome": choice("pending_decision"),
    "follow_up_agreed": ans(0.1),
    "tag_conversion": ans(0.85),
    "tag_deal_follow_up": ans(0.5),  # uncertain
    **{f"objection_{c}": ans(0.05) for c in cj.OBJECTION_CATEGORIES},
    "objection_price": ans(0.9),
    "objection_partner_or_spouse": ans(0.8),
    "objection_trust": ans(0.4),  # uncertain
}

LLM_INSIGHT = validate_and_normalize_insight_json({
    "client_state_synthesis": "Dana wants to lose 20 lbs before summer.",
    "opportunity_tags": ["deal_follow_up", "upsell"],
    "deal_context": {
        "call_type": "coaching", "outcome": "not_closed",
        "objections": [
            {"objection": "Too expensive", "category": "price", "quote": "", "resolved": False},
            {"objection": "No time", "category": "time", "quote": "", "resolved": False},
        ],
    },
    "lead_follow_up": {"confirmed_on_call": True, "due_date_iso": "2026-12-15", "evidence_quote": "next Tuesday"},
})


def test_questions_follow_lifecycle():
    lead = cj.questions("cold_lead")
    assert {"outcome", "follow_up_agreed", "tag_conversion", "tag_deal_follow_up"} <= set(lead)
    assert "tag_testimonial" not in lead and "future_goal_language" not in lead
    active = cj.questions("active")
    assert {"tag_testimonial", "tag_upsell", "tag_referral", "future_goal_language"} <= set(active)
    assert "outcome" not in active and "tag_conversion" not in active
    assert sum(k.startswith("objection_") for k in active) == 7


@pytest.mark.parametrize("p,band", [(0.7, "on"), (0.69, "uncertain"), (0.3, "uncertain"), (0.29, "off"), (None, None)])
def test_bands(p, band):
    assert cj._band(p) == band


def test_merge_jev_wins_on_every_decided_field():
    out = cj.merge_jev_into_insight(LLM_INSIGHT, LEAD_ANSWERS, "cold_lead")
    dc = out["deal_context"]
    assert dc["call_type"] == "sales_call" and dc["outcome"] == "pending_decision"
    # time objection dropped (Jev: absent); price kept; trust uncertain so not filtered
    assert [o["category"] for o in dc["objections"]] == ["price"]
    # conversion on, deal_follow_up uncertain -> cleared; upsell not a lead tag, left for roi validation to gate
    assert out["opportunity_tags"] == ["conversion", "upsell"]
    assert out["lead_follow_up"] == {"confirmed_on_call": False, "due_date_iso": None, "evidence_quote": None}
    assert out["client_state_synthesis"].startswith("Dana")  # prose untouched
    jev = out["_jev"]
    assert jev["question_set_version"] == "ci-v1.0"
    assert set(jev["objection_categories"]) == {"price", "partner_or_spouse"}
    assert {"tag_deal_follow_up", "objection_trust"} <= set(jev["uncertain"])
    assert LLM_INSIGHT["deal_context"]["call_type"] == "coaching"  # input not mutated


def test_low_confidence_choice_keeps_llm_value():
    a = dict(LEAD_ANSWERS, call_type=choice("onboarding", conf=0.4))
    assert cj.merge_jev_into_insight(LLM_INSIGHT, a, "cold_lead")["deal_context"]["call_type"] == "coaching"


def test_paying_client_signals():
    a = {"substantive": ans(0.9), "tag_testimonial": ans(0.8), "tag_upsell": ans(0.2), "tag_referral": ans(0.75),
         "future_goal_language": ans(0.9)}
    out = cj.merge_jev_into_insight(validate_and_normalize_insight_json({"opportunity_tags": ["upsell"]}), a, "active")
    assert out["opportunity_tags"] == ["testimonial", "referral"]
    assert out["roi_signals"]["upsell_signal"]["active"] is False
    assert out["roi_signals"]["upsell_signal"]["future_goal_language"] is True
    assert out["roi_signals"]["referral_signal"]["active"] is True


def test_jev_survives_revalidation():
    out = cj.merge_jev_into_insight(LLM_INSIGHT, LEAD_ANSWERS, "cold_lead")
    assert validate_and_normalize_insight_json(out)["_jev"]["question_set_version"] == "ci-v1.0"


def test_facts_for_stage_b():
    facts = cj.facts_for_stage_b(cj.jev_fields(LEAD_ANSWERS, "cold_lead"))
    assert facts.startswith("FIXED_FACTS")
    assert "deal_context.call_type = sales_call" in facts and "opportunity_tags = conversion" in facts
    assert "objection categories raised = price, partner_or_spouse" in facts
    assert "specific follow-up date agreed = false" in facts
    assert cj.facts_for_stage_b({"uncertain": []}) == ""


def test_identity_covers_client_and_attendees():
    ident = cj.call_identity(PACK, ATTENDEES)
    assert "Dana Cole" in ident.client_names and list(ident.coach_names) == ["Sam Reyes"]
    from app.services.typesafe_client import redact_identity
    text = redact_identity(cj.build_state(PACK, "cold_lead"), ident)
    assert "Dana" not in text and "Sam Reyes" not in text and "Coach:" not in text.split("\n")[0]
    assert "Client: honestly the price" in text


# ---------------------------------------------------------------- modes


@pytest.fixture
def llm():
    with patch("app.services.call_insight_ai.compute_call_insight_json", return_value=dict(LLM_INSIGHT)) as m:
        yield m


def run(**kw):
    return cj.run_call_insight(context_pack=PACK, lifecycle="cold_lead", org_id="o1", attendees=ATTENDEES,
                               subject_id="rec1", **kw)


def test_off_is_todays_single_call(llm):
    with patch.object(cj, "mode", return_value="off"), patch.object(type(cj.KIT), "ask") as ask:
        assert run() == LLM_INSIGHT
    ask.assert_not_called()
    assert llm.call_args.kwargs["jev_facts"] == ""


def test_on_asks_jev_then_llm_with_facts_and_merges(llm):
    with patch.object(cj, "mode", return_value="on"), patch.object(type(cj.KIT), "ask", return_value=LEAD_ANSWERS) as ask:
        out = run()
    assert ask.call_args.kwargs["subject_id"] == "rec1"
    assert llm.call_args.kwargs["jev_facts"].startswith("FIXED_FACTS")
    assert out["deal_context"]["call_type"] == "sales_call" and "_jev" in out


def test_on_low_signal_skips_the_llm(llm):
    a = dict(LEAD_ANSWERS, substantive=ans(0.1))
    with patch.object(cj, "mode", return_value="on"), patch.object(type(cj.KIT), "ask", return_value=a):
        out = run()
    llm.assert_not_called()
    assert out["low_signal"] is True and out["opportunity_tags"] == [] and out["_jev"]["answers"] == a


def test_on_falls_back_when_jev_unavailable(llm):
    with patch.object(cj, "mode", return_value="on"), patch.object(type(cj.KIT), "ask", return_value=None):
        assert run() == LLM_INSIGHT
    assert llm.call_args.kwargs["jev_facts"] == ""


def test_shadow_serves_llm_and_records_fields(llm):
    db = MagicMock()
    with patch.object(cj, "mode", return_value="shadow"), patch.object(type(cj.KIT), "ask", return_value=LEAD_ANSWERS), \
            patch.object(type(cj.KIT), "shadow_sampled", return_value=True):
        out = run(db=db)
    assert out == LLM_INSIGHT
    row = db.add.call_args[0][0]
    assert row.feature == "call_insight" and row.subject_type == "fathom_call_record" and row.subject_id == "rec1"
    assert row.jev_json["fields"]["call_type"] == "sales_call" and row.llm_json["fields"]["call_type"] == "coaching"
    assert row.jev_json["fields"]["objection_categories"] == ["partner_or_spouse", "price"]
    assert "state" not in row.jev_json and "transcript" not in str(row.jev_json)


def test_report_field_agreement():
    from types import SimpleNamespace
    from app.services.jev_feature import shadow_report
    rows = [SimpleNamespace(feature="call_insight", org_id="o", subject_id=str(i), question_set_version="ci-v1.0",
                            jev_json={"fields": {"call_type": "sales_call", "low_signal": False}, "decision": False},
                            llm_json={"fields": {"call_type": ct, "low_signal": False}, "decision": False})
            for i, ct in enumerate(["sales_call", "coaching"])]
    r = shadow_report(rows)["call_insight"]
    assert r["field_agreement_pct"] == {"call_type": 50.0, "low_signal": 100.0} and r["agreement_pct"] == 100.0

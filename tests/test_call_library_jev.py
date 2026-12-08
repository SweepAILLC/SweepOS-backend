"""Sales call grading split: questions, aggregation, Stage B prompt, merge, modes, redaction."""
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from app.services import call_library_ai as cla
from app.services import call_library_jev as clj


def noul(p):
    return {"value": p, "confidence": abs(2 * p - 1), "probabilities": {}}


def lvl(v, conf=0.8):
    return {"value": v, "confidence": conf, "probabilities": {str(v): conf}}


def answers(disc=3, pitch=2, obj=1, pitch_occurred=0.9, obj_occurred=0.9, cash=0.05, verbal=0.85, subst=0.95, **over):
    a = {"substantive": noul(subst), "discovery_occurred": noul(0.95), "pitch_occurred": noul(pitch_occurred),
         "objections_occurred": noul(obj_occurred), "cash_collected_on_call": noul(cash),
         "verbally_agreed_not_paid": noul(verbal)}
    for block, level in (("discovery", disc), ("pitch", pitch), ("objection", obj)):
        for dim in clj.DIMENSIONS[block]:
            a[f"{block}__{dim}"] = lvl(level)
    a.update(over)
    return a


def test_question_set_shape():
    q = clj.questions()
    scores = [k for k, v in q.items() if v["type"] == "score"]
    assert len(scores) == 14 and all(len(q[k]["criteria"]) == 5 for k in scores)
    assert {"substantive", "discovery_occurred", "pitch_occurred", "objections_occurred",
            "cash_collected_on_call", "verbally_agreed_not_paid"} <= set(q)


@pytest.mark.parametrize("value,conf,pts", [(0, 0.9, 2), (4, 0.9, 10), (2.4, 0.9, 6), (3, 0.49, None), (None, 0.9, None)])
def test_dimension_points(value, conf, pts):
    assert clj.dimension_points({"value": value, "confidence": conf}) == pts


def test_aggregation_matches_infer_missing_call_score():
    agg = clj.aggregate(answers(disc=3, pitch=2, obj=1))
    assert [agg["blocks"][b]["score"] for b in ("discovery", "pitch", "objection")] == [80.0, 60.0, 40.0]
    # The existing fallback rule, on the same block scores, gives the same call_score.
    report = {"discovery_audit": {"discovery_score": 80.0}, "pitching_audit": {"pitch_score": 60.0},
              "objection_handling_audit": {"objection_score": 40.0}}
    assert cla._infer_missing_call_score(report)["call_score"] == agg["call_score"] == 60.0


def test_uncertain_dimension_left_out_and_block_without_certain_dims_is_none():
    a = answers(disc=4)
    a["discovery__pain_identification"] = lvl(0, conf=0.3)
    agg = clj.aggregate(a)
    assert agg["blocks"]["discovery"]["score"] == 100.0
    assert "discovery__pain_identification" in agg["uncertain"]
    for dim in clj.DIMENSIONS["pitch"]:
        a[f"pitch__{dim}"] = lvl(3, conf=0.2)
    assert clj.aggregate(a)["blocks"]["pitch"]["score"] is None


def test_no_pitch_omits_pitching_audit_and_call_score_uses_present_blocks():
    agg = clj.aggregate(answers(disc=3, obj=1, pitch_occurred=0.05))
    assert agg["blocks"]["pitch"]["score"] is None and agg["call_score"] == 60.0
    out = clj.merge_into_report(cla._normalize_report({"pitching_audit": {"pitch_score": 70, "pitch_summary": "x"}}), agg,
                                answers(pitch_occurred=0.05))
    assert out["pitching_audit"]["pitch_score"] is None
    assert out["pitching_audit"]["pitch_summary"] == clj.NOTHING_FOUND
    assert "omit pitching_audit" in clj.facts_for_stage_b(agg)


def test_cash_and_verbal_are_exclusive_and_merge_wins():
    agg = clj.aggregate(answers(cash=0.9, verbal=0.9))
    assert agg["deal"] == {"cash_collected_on_call": True, "verbally_agreed_not_paid": False}
    llm = cla._normalize_report({"deal_outcome": {"cash_collected_on_call": True, "amount": 3000, "payment_confirmation": "card"}})
    out = clj.merge_into_report(llm, clj.aggregate(answers(cash=0.05, verbal=0.9)), answers())
    assert out["deal_outcome"]["cash_collected_on_call"] is False and out["deal_outcome"]["amount"] is None
    assert out["deal_outcome"]["verbally_agreed_not_paid"] is True


def test_merge_keeps_prose_and_writes_jev_block():
    llm = cla._normalize_report({"discovery_audit": {"discovery_score": 30, "discovery_summary": "Probed well."},
                                 "call_score": 30, "overall_impression": "Solid."})
    out = clj.merge_into_report(llm, clj.aggregate(answers()), answers())
    assert out["discovery_audit"]["discovery_summary"] == "Probed well." and out["overall_impression"] == "Solid."
    assert out["discovery_audit"]["discovery_score"] == 80.0 and out["call_score"] == 60.0
    assert out["jev"]["question_set_version"] == "cl-v1.0" and out["jev"]["dimensions"]["discovery"]["tangible_goals"] == 8
    assert llm["call_score"] == 30  # input not mutated


def test_stage_b_prompt_drops_arithmetic_and_carries_facts():
    facts = clj.facts_for_stage_b(clj.aggregate(answers()))
    sp = cla._build_system_prompt(jev_facts=facts)
    assert "FIXED_FACTS" in sp and "discovery_score = 80" in sp and "sum(dim" not in sp
    assert "sum(dim" in cla._build_system_prompt()  # today's prompt unchanged


def test_identity_redacts_client_and_attendees():
    from app.services.typesafe_client import redact_identity

    rec = SimpleNamespace(attendees_json=[{"name": "Sam Reyes"}, {"name": "Dana Cole"}])
    client = SimpleNamespace(first_name="Dana", last_name="Cole", instagram=None)
    text = redact_identity("Sam Reyes: Dana, what's stopping you? Dana Cole: money.", clj.record_identity(rec, client))
    assert "Sam" not in text and "Dana" not in text


# ------------------------------------------------------------------ modes

REPORT = cla._normalize_report({"discovery_audit": {"discovery_score": 50, "discovery_summary": "ok"},
                                "pitching_audit": {"pitch_score": 50, "pitch_summary": "ok"}, "call_score": 50})


@pytest.fixture
def llm():
    with patch.object(cla, "generate_call_library_report", return_value=dict(REPORT)) as m:
        yield m


def run(**kw):
    return clj.run_sales_report(transcript="Coach: hi\nProspect: I want to grow.", summary="Sales call.", org_id="o1",
                                rec=SimpleNamespace(attendees_json=[]), subject_id="r1", **kw)


def test_off_is_todays_call(llm):
    with patch.object(clj, "mode", return_value="off"), patch.object(type(clj.KIT), "ask") as ask:
        assert run() == REPORT
    ask.assert_not_called()
    assert llm.call_args.kwargs["jev_facts"] == ""


def test_on_scores_with_jev_and_llm_writes(llm):
    with patch.object(clj, "mode", return_value="on"), patch.object(type(clj.KIT), "ask", return_value=answers()):
        out = run()
    assert llm.call_args.kwargs["jev_facts"].startswith("FIXED_FACTS")
    assert out["call_score"] == 60.0 and "jev" in out


def test_on_not_substantive_skips_llm(llm):
    with patch.object(clj, "mode", return_value="on"), patch.object(type(clj.KIT), "ask", return_value=answers(subst=0.1)):
        assert run() is None
    llm.assert_not_called()


def test_on_falls_back_when_jev_unavailable(llm):
    with patch.object(clj, "mode", return_value="on"), patch.object(type(clj.KIT), "ask", return_value=None):
        assert run() == REPORT
    assert llm.call_args.kwargs["jev_facts"] == ""


def test_shadow_serves_llm_and_records_bands(llm):
    db = MagicMock()
    with patch.object(clj, "mode", return_value="shadow"), patch.object(type(clj.KIT), "shadow_sampled", return_value=True), \
            patch.object(type(clj.KIT), "ask", return_value=answers()):
        assert run(db=db) == REPORT
    row = db.add.call_args[0][0]
    assert row.feature == "call_library" and row.subject_id == "r1"
    assert row.jev_json["fields"]["discovery_band"] == "high" and row.llm_json["fields"]["discovery_band"] == "mid"
    assert row.jev_json["fields"]["cash_collected_on_call"] is False
    assert "transcript" not in str(row.jev_json).lower()


def test_real_jev_gate_blocks_without_approval(llm, monkeypatch):
    from app.core.config import settings

    monkeypatch.setattr(settings, "JEV_API_KEY", "k")
    monkeypatch.setattr(settings, "JEV_PROCESSING_APPROVED", False)
    with patch.object(clj, "mode", return_value="on"), patch("app.services.typesafe_client._post") as post:
        assert run() == REPORT
    post.assert_not_called()

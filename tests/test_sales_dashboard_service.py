"""Sales Dashboard aggregation over completed sales-call audits (no DB)."""
from app.services.sales_dashboard_service import (
    aggregate_sales_dashboard,
    is_sales_report,
    weakness_bucket,
)


def _call(cid, *, closed=False, disc=None, pitch=None, obj=None, objections=(), weaknesses=(), score=None):
    return {
        "id": cid,
        "title": f"Call {cid}",
        "meeting_at": "2026-11-01T15:00:00+00:00",
        "deal_closed": closed,
        "call_score": score,
        "report": {
            "analysis_kind": "sales",
            "discovery_audit": {"discovery_score": disc},
            "pitching_audit": {"pitch_score": pitch},
            "objection_handling_audit": {"objection_score": obj, "objections": list(objections)},
            "weaknesses": list(weaknesses),
        },
    }


def test_objections_ranked_and_handled_counts():
    calls = [
        _call(
            "a",
            objections=[
                {"objection_label": "too_expensive", "handled_well": False, "surface_quote": "It's a lot",
                 "steps_missed": ["Isolate the objection."], "classification": "fear"},
                {"objection_label": "need_partner", "handled_well": True},
            ],
        ),
        _call(
            "b",
            closed=True,
            objections=[
                {"objection_label": "too_expensive", "handled_well": True, "steps_missed": ["isolate the objection"]},
                {"objection_label": "bogus_label", "handled_well": False},
            ],
        ),
    ]
    out = aggregate_sales_dashboard(calls)
    objs = out["objections"]
    assert objs[0]["key"] == "too_expensive"
    # Only call "b" closed, so only its too_expensive objection counts as handled well.
    assert objs[0]["count"] == 2 and objs[0]["handled_well"] == 1 and objs[0]["on_closed_calls"] == 1
    assert objs[0]["classification"]["fear"] == 1
    assert objs[0]["examples"][0]["quote"] == "It's a lot"
    assert {o["key"] for o in objs} == {"too_expensive", "need_partner", "other"}
    # Same step, different case/punctuation, counted together.
    assert out["hang_ups"]["missed_steps"] == [{"step": "Isolate the objection", "count": 2}]
    assert out["hang_ups"]["calls_with_unhandled_objection"] == 2
    assert out["totals"]["objections_raised"] == 4
    # need_partner on call "a" was flagged handled_well, but the deal did not close.
    need = next(o for o in objs if o["key"] == "need_partner")
    assert need["handled_well"] == 0
    assert out["totals"]["objections_handled_well"] == 1
    assert out["totals"]["objections_unhandled"] == 3


def test_handled_well_requires_closed_deal():
    flagged = [{"objection_label": "too_expensive", "handled_well": True, "surface_quote": "pricey"}]
    out = aggregate_sales_dashboard([_call("a", objections=flagged), _call("b", closed=True, objections=flagged)])
    assert out["totals"]["objections_handled_well"] == 1
    assert out["totals"]["objections_unhandled"] == 1
    ex = {e["call_id"]: e["handled_well"] for e in out["objections"][0]["examples"]}
    assert ex == {"a": False, "b": True}


def test_hang_up_stage_uses_weakest_score_on_unclosed_calls_only():
    calls = [
        _call("a", disc=40, pitch=70, obj=60),
        _call("b", disc=80, pitch=50, obj=None),
        _call("c", closed=True, disc=10, pitch=10, obj=10),
        _call("d"),  # no scores: not counted
    ]
    out = aggregate_sales_dashboard(calls)
    by = {s["stage"]: s["count"] for s in out["hang_ups"]["by_stage"]}
    assert by == {"discovery": 1, "pitch": 1, "objections": 0}
    assert out["totals"]["closed"] == 1 and out["totals"]["close_rate"] == 0.25
    stage_avg = {s["stage"]: s["avg_score"] for s in out["stage_scores"]}
    assert stage_avg["discovery"] == round((40 + 80 + 10) / 3, 1)
    assert stage_avg["objections"] == 35.0


def test_weaknesses_bucketed_and_total_issues():
    calls = [
        _call("a", weaknesses=[
            {"title": "Limited Exploration of Intangible Goals"},
            {"title": "Missed Emotional Probing"},
            {"title": "Fear Handling Order", "detail": "Went to logistics before fear"},
        ]),
        _call("b", weaknesses=[
            {"title": "Limited Rapport Building"},
            {"title": "Dependency on Parental Approval"},
            {"title": "Spoke in jargon"},
            {"title": ""},
        ], objections=[{"objection_label": "other", "handled_well": False}]),
    ]
    out = aggregate_sales_dashboard(calls)
    by = {w["key"]: w for w in out["weaknesses"]}
    assert by["emotional_discovery"]["count"] == 2 and by["emotional_discovery"]["call_count"] == 1
    assert by["fear_handling"]["count"] == 1
    assert by["rapport"]["count"] == 1
    assert by["decision_maker"]["count"] == 1
    assert by["other"]["label"] == "Spoke in jargon"
    assert out["weaknesses"][0]["key"] == "emotional_discovery"
    assert out["totals"]["weaknesses_flagged"] == 6
    assert out["totals"]["total_issues"] == 7


def test_bucket_prefers_title_over_detail():
    assert weakness_bucket("Limited Rapport Building", "never addressed the fear")[0] == "rapport"
    assert weakness_bucket("Fear Handling Order")[0] == "fear_handling"


def test_is_sales_report_filters_glance_and_low_signal():
    assert is_sales_report({"analysis_kind": "sales"}, None)
    assert is_sales_report({"objection_handling_audit": {}}, None)  # legacy row, no kind
    assert not is_sales_report({"analysis_kind": "glance"}, None)
    assert not is_sales_report({"objection_handling_audit": {}}, "glance")
    assert not is_sales_report({"analysis_kind": "sales", "low_signal": True}, None)
    assert not is_sales_report(None, "sales")


def test_other_objections_relabelled_from_text():
    from app.services.sales_dashboard_service import infer_objection_label

    assert infer_objection_label("other", "", "Gabe: 'The price was unaffordable'") == "too_expensive"
    assert infer_objection_label("other", "I need to ask my wife about the price") == "need_partner"
    assert infer_objection_label("other", "Let me think about it") == "think_about_it"
    assert infer_objection_label("other", "Spoke about the weather") == "other"
    assert infer_objection_label("bad_timing", "the price is high") == "bad_timing"  # explicit label wins


def test_empty():
    out = aggregate_sales_dashboard([])
    assert out["totals"]["sales_calls"] == 0 and out["totals"]["close_rate"] is None
    assert out["objections"] == [] and out["weaknesses"] == []


def test_rep_scorecards():
    from app.services.sales_dashboard_service import rep_scorecards

    def rep_call(cid, person, **kw):
        c = _call(cid, **kw)
        c["salesperson"] = person
        return c

    calls = [
        rep_call("a", "Ana", closed=True, disc=80, pitch=70, obj=90, score=82,
                 objections=[{"objection_label": "too_expensive", "handled_well": True}]),
        rep_call("b", "Ana", disc=30, pitch=60, obj=50, score=45,
                 weaknesses=[{"title": "Missed Emotional Probing"}]),
        rep_call("c", "Ben", disc=60, pitch=40, obj=70),
        rep_call("d", ""),
    ]
    cards = rep_scorecards(calls)
    assert [c["name"] for c in cards] == ["Ana", "Ben", "Unassigned"]
    ana = cards[0]
    assert ana["sales_calls"] == 2 and ana["closed"] == 1 and ana["close_rate"] == 0.5
    assert ana["avg_call_score"] == 63.5
    assert ana["stage_scores"]["discovery"] == 55.0
    assert ana["weakest_stage"] == "Discovery"
    assert ana["top_hang_up"] == "Discovery"
    assert ana["objections_handled_well"] == 1
    assert ana["top_weakness"]["label"] == "Shallow emotional discovery"
    assert ana["issues_per_call"] == 0.5
    assert cards[1]["weakest_stage"] == "Pitch"
    assert cards[2]["unassigned"] is True

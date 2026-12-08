"""Tests for the MCP growth tools: sales dashboard / call audits, Meta Ads drill-downs,
Content Engine survey, and funnel snapshots (read, model, gated save)."""

from __future__ import annotations

import importlib
import inspect
import json
import uuid
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from app.mcp import growth_tools as gt
from app.mcp import server as mcp_server

ORG = uuid.uuid4()
WRITE_AUTH = {"scope": "mcp funnels:write"}


def _payload(result: dict) -> dict:
    return json.loads(result["content"][0]["text"])


def _run(name, args=None, db=None, auth=None):
    return _payload(
        mcp_server._run_tool(name, args or {}, ORG, db or MagicMock(), user_id=uuid.uuid4(), auth_ctx=auth)
    )


# ---------------------------------------------------------------- registration
def test_growth_tools_registered_once_with_annotations():
    by_name = {t["name"]: t for t in mcp_server.TOOLS}
    for tool in gt.GROWTH_TOOLS:
        reg = by_name[tool["name"]]
        assert reg["inputSchema"]["type"] == "object"
        is_write = tool["name"] in gt.GROWTH_WRITE_TOOLS
        assert reg["annotations"]["readOnlyHint"] is (not is_write)
        assert reg["annotations"]["openWorldHint"] is False  # nothing leaves SweepOS
    assert len({t["name"] for t in mcp_server.TOOLS}) == len(mcp_server.TOOLS), "duplicate tool names"
    assert gt.GROWTH_WRITE_TOOLS == {"save_funnel_snapshot"}


_HANDLERS = {
    "get_sales_dashboard": ("app.api.call_library", "get_sales_dashboard", {}),
    "list_sales_call_audits": ("app.api.call_library", "list_call_library", {}),
    "get_meta_ads_campaign_breakdown": ("app.api.meta_ads", "ads_campaign_breakdown", {"campaign_id": str(uuid.uuid4())}),
    "get_funnel_creative_grid": ("app.api.meta_ads", "funnel_creative_grid", {"funnel_id": str(uuid.uuid4())}),
    "get_meta_ads_funnel_mappings": ("app.api.meta_ads", "list_funnel_meta_mappings", {}),
    "get_meta_ads_status": ("app.api.meta_ads", "meta_ads_status", {}),
    "list_content_transcript_analyses": ("app.api.content_studio", "list_transcripts", {}),
    "get_funnel_snapshot_baselines": ("app.api.portal_funnel_simulator", "get_funnel_simulator_baselines", {}),
}


@pytest.mark.parametrize("tool", sorted(_HANDLERS))
def test_rest_handlers_get_every_parameter_explicitly(tool):
    """Handlers are called directly, so an omitted arg would leak a FastAPI Query(...) default."""
    mod_path, attr, args = _HANDLERS[tool]
    mod = importlib.import_module(mod_path)
    wanted = set(inspect.signature(getattr(mod, attr)).parameters)
    fake = MagicMock(return_value={"ok": True})
    fake.__name__ = attr
    with patch.object(mod, attr, fake):
        out = _run(tool, args)
    assert out == {"ok": True}
    passed = set(fake.call_args.kwargs)
    assert passed == wanted, f"{tool}: missing {wanted - passed}, extra {passed - wanted}"
    assert not any(type(v).__module__.startswith("fastapi.params") for v in fake.call_args.kwargs.values())


def test_every_growth_tool_returns_wellformed_json_on_empty_or_bad_args():
    for tool in gt.GROWTH_TOOLS:
        for args in ({}, {"funnel_id": "nope", "snapshot_id": "nope", "report_id": "nope", "start": "bad"}):
            out = _run(tool["name"], args, auth=WRITE_AUTH)
            assert isinstance(out, dict)


# ---------------------------------------------------------------- sales data
def test_call_audit_list_drops_heavy_report_unless_asked():
    from app.api import call_library as cl

    item = {"id": "r1", "report": {"salesperson": "Sam", "summary": "ok", "stages": [1] * 50}}
    fake = MagicMock(side_effect=lambda **kw: {"items": [dict(item)], "total": 1})
    fake.__name__ = "list_call_library"
    with patch.object(cl, "list_call_library", fake):
        slim = _run("list_sales_call_audits")
        full = _run("list_sales_call_audits", {"include_report": True, "limit": 50})
    assert "report" not in slim["items"][0]
    assert slim["items"][0]["salesperson"] == "Sam"
    assert full["items"][0]["report"]["stages"]
    assert fake.call_args.kwargs["limit"] == 10  # include_report caps the page


def test_call_audit_respects_tab_lock_and_org_scope():
    with patch("app.api.call_library.check_tab_access", return_value=False):
        out = _run("get_sales_call_audit", {"report_id": str(uuid.uuid4())})
    assert "not enabled" in out["error"]

    db = MagicMock()
    db.query.return_value.filter.return_value.first.return_value = None
    with patch("app.api.call_library.check_tab_access", return_value=True), \
            patch("app.services.call_library_service._ensure_call_title_override_column"), \
            patch("app.services.call_library_service._ensure_call_deal_columns"), \
            patch("app.services.call_library_service._ensure_call_analysis_kind_column"):
        out = _run("get_sales_call_audit", {"report_id": str(uuid.uuid4())}, db=db)
    assert out == {"error": "Call audit not found"}
    clauses = [str(c) for c in db.query.return_value.filter.call_args.args]
    assert any("org_id" in c for c in clauses)


def test_survey_strips_referral_contact_and_respects_tab_lock():
    from app.api import onboarding_survey as survey

    rows = [{"respondent_name": "A", "referral_contact": "x@example.com", "problem_to_solve": "p"}] * 3
    fake = MagicMock(return_value={"total_submitted": 3, "responses": rows, "top_selected_content": []})
    fake.__name__ = "get_onboarding_survey_dashboard"
    with patch("app.mcp.extra_tools._gate_content_studio", return_value=None), \
            patch.object(survey, "get_onboarding_survey_dashboard", fake):
        out = _run("get_content_engine_survey", {"limit": 2})
    assert len(out["responses"]) == 2
    assert all("referral_contact" not in r for r in out["responses"])

    with patch("app.api.deps.check_tab_access", return_value=False):
        out = _run("get_content_engine_survey")
    assert "not enabled" in out["error"]


# ---------------------------------------------------------------- snapshot math
PAID = {
    "daysInMonth": 30, "dailyAdSpend": 100, "cpc": 2, "lpConvPct": 20, "bookCallPct": 25,
    "showPct": 60, "closePct": 25, "aov": 3000, "processorPct": 3,
}


def test_paid_model_matches_frontend_formula():
    out = gt.calculate_paid_vsl({**gt.default_paid_inputs(), **PAID})
    # 100/day / $2 = 50 visitors/day; x30 x20% = 300 leads; 75 booked; 45 showed; 11.25 sales
    assert out["monthlyAdSpend"] == 3000
    assert out["dailyVisitors"] == 50
    assert out["monthlyLeads"] == 300
    assert out["cpl"] == 10
    assert out["booked"] == 75
    assert out["showed"] == 45
    assert out["sales"] == 11.3  # 11.25 rounds half up like Math.round
    assert out["revenue"] == 33750
    assert out["roas"] == 11.25
    assert out["processorCost"] == 1012.5
    assert out["net"] == 33750 - 3000 - 1012.5
    week = gt.paid_weekly_benchmarks({**gt.default_paid_inputs(), **PAID})
    assert week["ad_spend"] == pytest.approx(700)
    assert week["leads"] == pytest.approx(70)
    assert week["close_rate"] == 0.25


def test_paid_model_missing_inputs_give_nulls_not_errors():
    out = gt.calculate_paid_vsl(gt.default_paid_inputs())
    assert all(v is None for v in out.values())


def test_organic_reverse_model_and_forward_projection():
    inputs = {
        **gt.default_organic_inputs(), "aov": 2000, "cashCollectedGoal": 20000, "closePct": 25,
        "showPct": 50, "convoToBookPct": 10, "pitchToBookPct": 40, "dailyConvosOverride": 20,
    }
    out = gt.calculate_organic_dm(inputs)
    assert out["closesNeeded"] == 10
    assert out["callsTaken"] == 40
    assert out["callsBooked"] == 80
    assert out["convos"] == 800
    assert out["callsPitched"] == 200
    assert out["dailyConvos"] == pytest.approx(26.7)
    # forward: 20/day x30 x10% = 60 booked, 30 showed, 7.5 sales
    assert out["forwardBooked"] == 60
    assert out["forwardSales"] == 7.5
    assert out["forwardRevenue"] == 15000

    commission = gt.calculate_organic_dm(
        {**inputs, "goalMode": "commission", "commissionGoal": 2000, "commissionPct": 10}
    )
    assert commission["ccGoal"] == 20000


@pytest.mark.parametrize(
    "inputs, msg",
    [
        ({"paid": {"bogus": 1}}, "unknown input field"),
        ({"paid": {"cpc": "abc"}}, "must be a number"),
        ({"paid": {"cpc": -1}}, "negative"),
        ({"organic": {"goalMode": "x"}}, "goalMode"),
        ({"weird": {}}, "unknown inputs section"),
    ],
)
def test_model_rejects_bad_inputs(inputs, msg):
    out = _run("model_funnel_snapshot", {"inputs": inputs, "use_baselines": False})
    assert out["error"] == "invalid_input"
    assert msg in out["detail"]


def test_model_prefills_only_empty_fields_from_baselines():
    baselines = {
        "lookback_start": "2026-10-30", "lookback_end": "2026-11-28",
        "fields": {
            "show_pct": {"value": 70.0}, "close_pct": {"value": 30.0}, "aov": {"value": 2500.0},
            "book_call_pct": {"value": None}, "lp_conv_pct": {"value": 18.0},
        },
    }
    with patch.object(gt, "_baselines", return_value=baselines):
        out = _run("model_funnel_snapshot", {
            "mode": "paid_vsl", "funnel_id": str(uuid.uuid4()),
            "inputs": {"paid": {"dailyAdSpend": 100, "cpc": 2, "closePct": 20, "bookCallPct": 25}},
        })
    paid = out["inputs"]["paid"]
    assert paid["closePct"] == 20  # caller's value wins over history
    assert paid["showPct"] == 70 and paid["lpConvPct"] == 18 and paid["aov"] == 2500
    assert out["prefilled_from_baselines"] == {
        "paid.showPct": "show_pct", "paid.aov": "aov", "paid.lpConvPct": "lp_conv_pct",
        "organic.showPct": "show_pct", "organic.closePct": "close_pct", "organic.aov": "aov",
    }
    assert out["saved"] is False
    assert out["outputs"]["paid"]["monthlyLeads"] == 270


def test_model_from_saved_snapshot_overrides_one_field_without_baselines():
    row = _row(inputs={"paid": {**PAID}})
    db = MagicMock()
    db.query.return_value.filter.return_value.first.return_value = row
    with patch.object(gt, "_baselines") as base:
        out = _run("model_funnel_snapshot", {"snapshot_id": str(row.id), "inputs": {"paid": {"dailyAdSpend": 200}}}, db=db)
    base.assert_not_called()
    assert out["based_on_snapshot_id"] == str(row.id)
    assert out["outputs"]["paid"]["monthlyAdSpend"] == 6000
    assert out["inputs"]["paid"]["cpc"] == 2


# ---------------------------------------------------------------- snapshot save
def _row(**kw):
    now = datetime(2026, 11, 29, 12, 0)
    base = dict(
        id=uuid.uuid4(), org_id=ORG, name="Push to $200/day", mode="paid_vsl", funnel_id=None,
        lookback_days="30", inputs={}, created_at=now, updated_at=now,
    )
    base.update(kw)
    return SimpleNamespace(**base)


def test_save_is_gated_by_scope_and_org_opt_in():
    out = _run("save_funnel_snapshot", {"name": "x", "mode": "paid_vsl"}, auth={"scope": "mcp"})
    assert out["error"] == "insufficient_scope"

    db = MagicMock()
    db.query.return_value.filter.return_value.first.return_value = SimpleNamespace(mcp_scorecard_write_enabled=False)
    out = _run("save_funnel_snapshot", {"name": "x", "mode": "paid_vsl"}, db=db, auth=WRITE_AUTH)
    assert out["error"] == "scorecard_writes_disabled"


def test_save_create_goes_through_rest_handler_with_modeled_inputs():
    from app.api import portal_funnel_simulator as sim

    saved = _row(inputs={"paid": {**gt.default_paid_inputs(), **PAID}})
    fake = MagicMock(return_value=saved)
    with patch("app.mcp.server._require_funnel_write_access", return_value=None), \
            patch.object(gt, "_baselines", return_value={"fields": {}}), \
            patch.object(sim, "create_funnel_simulator_scenario", fake):
        out = _run("save_funnel_snapshot", {"name": "Push", "mode": "paid_vsl", "inputs": {"paid": PAID}}, auth=WRITE_AUTH)
    body = fake.call_args.kwargs["body"]
    assert body.name == "Push" and body.mode == "paid_vsl"
    assert body.inputs["paid"]["dailyAdSpend"] == 100
    assert out["saved"] is True and out["action"] == "created"
    assert out["outputs"]["paid"]["revenue"] == 33750


def test_save_create_requires_name_and_mode():
    with patch("app.mcp.server._require_funnel_write_access", return_value=None):
        out = _run("save_funnel_snapshot", {"mode": "paid_vsl"}, auth=WRITE_AUTH)
    assert out["error"] == "invalid_input"


def test_save_update_merges_inputs_and_is_org_scoped():
    from app.api import portal_funnel_simulator as sim

    row = _row(inputs={"paid": {**PAID}})
    db = MagicMock()
    db.query.return_value.filter.return_value.first.return_value = row
    fake = MagicMock(return_value=row)
    with patch("app.mcp.server._require_funnel_write_access", return_value=None), \
            patch.object(sim, "update_funnel_simulator_scenario", fake):
        out = _run("save_funnel_snapshot", {"snapshot_id": str(row.id), "inputs": {"paid": {"cpc": 4}}}, db=db, auth=WRITE_AUTH)
    body = fake.call_args.kwargs["body"]
    assert body.inputs["paid"]["cpc"] == 4
    assert body.inputs["paid"]["dailyAdSpend"] == 100  # untouched fields kept
    assert fake.call_args.kwargs["org_id"] == ORG
    assert out["action"] == "updated"

    db.query.return_value.filter.return_value.first.return_value = None
    with patch("app.mcp.server._require_funnel_write_access", return_value=None):
        out = _run("save_funnel_snapshot", {"snapshot_id": str(uuid.uuid4()), "name": "y"}, db=db, auth=WRITE_AUTH)
    assert out == {"error": "Snapshot not found"}


def test_list_snapshots_includes_outputs():
    row = _row(mode="organic_dm", inputs={"organic": {"aov": 1000, "cashCollectedGoal": 10000, "closePct": 50}})
    db = MagicMock()
    db.query.return_value.filter.return_value.order_by.return_value.limit.return_value.all.return_value = [row]
    with patch("app.services.funnel_simulator.ensure_funnel_simulator_scenarios_table"):
        out = _run("list_funnel_snapshots", {}, db=db)
    snap = out["snapshots"][0]
    assert snap["inputs"]["organic"]["qualifiedBookingsPct"] == 100  # defaults filled
    assert snap["outputs"]["organic"]["closesNeeded"] == 10
    assert snap["outputs"]["organic"]["callsTaken"] == 20


def test_creative_grid_is_trimmed_to_limit_with_total():
    from app.api import meta_ads as ads

    fake = MagicMock(return_value={"ads": [{"ad_id": i} for i in range(120)]})
    fake.__name__ = "funnel_creative_grid"
    with patch.object(ads, "funnel_creative_grid", fake):
        out = _run("get_funnel_creative_grid", {"funnel_id": str(uuid.uuid4()), "limit": 5})
    assert out["ads_total"] == 120
    assert [a["ad_id"] for a in out["ads"]] == [0, 1, 2, 3, 4]


def test_model_reports_missing_inputs():
    out = _run("model_funnel_snapshot", {"mode": "paid_vsl", "use_baselines": False, "inputs": {"paid": {"cpc": 2}}})
    assert "paid.dailyAdSpend" in out["missing_inputs"] and "paid.cpc" not in out["missing_inputs"]
    out = _run("model_funnel_snapshot", {
        "mode": "organic_dm", "use_baselines": False,
        "inputs": {"organic": {"goalMode": "commission", "commissionGoal": 1000}},
    })
    assert "organic.commissionPct" in out["missing_inputs"]
    assert "organic.cashCollectedGoal" not in out["missing_inputs"]

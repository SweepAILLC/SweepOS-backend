"""Tests for the MCP context budget (app.mcp.budget) and the Meta Ads row slimming."""

from __future__ import annotations

import json
import uuid
from unittest.mock import MagicMock, patch

from app.mcp import budget
from app.mcp import server as mcp_server
from app.mcp.extra_tools import slim_ad_rows


def _rows(n, size=500):
    return [{"id": i, "blob": "x" * size} for i in range(n)]


def test_small_payload_untouched():
    payload = {"a": [1, 2, 3]}
    assert budget.shrink(payload, 1000) is payload


def test_shrink_halves_largest_list_keeps_valid_json_and_notes():
    payload = {"ads": _rows(200), "small": [1, 2], "meta": {"days": 28}}
    out = budget.shrink(payload, 20_000)
    text = budget.dumps(out)
    assert len(text) <= 20_000
    json.loads(text)  # valid JSON
    assert out["ads"][0]["id"] == 0  # leading rows kept
    kept, total = out["_truncated"]["ads"].split(" of ")
    assert int(total) == 200 and int(kept) == len(out["ads"])
    assert out["small"] == [1, 2] and out["meta"] == {"days": 28}
    assert "_note" in out


def test_shrink_nested_lists_and_long_strings():
    payload = {"groups": [{"rows": _rows(50)} for _ in range(3)], "essay": "y" * 50_000}
    out = budget.shrink(payload, 15_000)
    assert len(budget.dumps(out)) <= 15_000
    assert out["essay"].endswith("…[cut]")
    assert "essay" in out["_truncated"]


def test_shrink_list_root_is_wrapped():
    out = budget.shrink(_rows(300), 10_000)
    assert isinstance(out, dict) and "items" in out and out["_truncated"]["items"]


def test_fit_result_respects_tool_budgets_and_plain_text():
    big = {"rows": _rows(400)}
    res = budget.fit_result("list_meta_ads", {"content": [{"type": "text", "text": budget.dumps(big)}]})
    assert len(res["content"][0]["text"]) <= budget.DEFAULT_BUDGET_CHARS

    doc = {"text": "z" * 65_000}
    res = budget.fit_result("get_call_transcript", {"content": [{"type": "text", "text": budget.dumps(doc)}]})
    assert json.loads(res["content"][0]["text"])["text"] == doc["text"]  # transcript page fits its budget

    res = budget.fit_result("x", {"content": [{"type": "text", "text": "a" * 100_000}]})
    assert len(res["content"][0]["text"]) <= budget.DEFAULT_BUDGET_CHARS


def test_tools_call_applies_budget_over_the_wire():
    big = mcp_server._text_result({"ads": _rows(400)})
    with patch.object(mcp_server, "_run_tool", return_value=big):
        resp = mcp_server._handle_jsonrpc(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "list_meta_ads", "arguments": {}}},
            uuid.uuid4(), MagicMock(), user_id=uuid.uuid4(), auth_ctx={"scope": "mcp"},
        )
    text = resp["result"]["content"][0]["text"]
    assert len(text) <= budget.DEFAULT_BUDGET_CHARS
    assert "_truncated" in json.loads(text)


def test_text_result_is_compact_json():
    text = mcp_server._text_result({"a": 1, "b": [1, 2]})["content"][0]["text"]
    assert text == '{"a":1,"b":[1,2]}'


def test_slim_ad_rows_drops_row_series_and_thumbnails_sorts_and_limits():
    payload = {
        "series": [{"d": 1}],  # account-level trend: kept
        "ads": [
            {"id": "a", "spend_cents": 100, "series": [{"d": 1}] * 30, "thumbnail_url": "https://cdn/x"},
            {"id": "b", "spend_cents": 900, "series": [{"d": 1}] * 30, "thumbnail_url": "https://cdn/y"},
            {"id": "c", "spend_cents": None, "series": [], "thumbnail_url": None},
        ],
    }
    out = slim_ad_rows(payload, limit=2, list_key="ads")
    assert out["series"] == [{"d": 1}]
    assert [a["id"] for a in out["ads"]] == ["b", "a"]
    assert out["ads_total"] == 3
    assert all("series" not in a and "thumbnail_url" not in a for a in out["ads"])

    kept = slim_ad_rows(payload, keep_series=True, list_key="ads")
    assert "series" in kept["ads"][0]
    assert slim_ad_rows({"error": "x"}) == {"error": "x"}


def test_marketing_intel_sends_signals_once():
    from app.services import marketing_intel_bundle as mib

    signals = {"insights": [{"q": "x"}], "has_any": True}
    intel = {"org_id": "o", "signals": signals, "intelligence_profile": {}, "offer_ladder": []}
    with patch.object(mib, "get_org_sales_signals_for_mcp", return_value=signals), \
            patch.object(mib, "get_org_intelligence_for_mcp", return_value=intel), \
            patch.object(mib.css, "load_knowledge_grouped", return_value={}), \
            patch.object(mib.css, "get_latest_generation_row", return_value=None), \
            patch.object(mib, "build_sales_playbook_for_studio", return_value=("none", [])):
        mib._marketing_cache.clear()
        out = mib.get_marketing_intel_bootstrap_for_mcp(MagicMock(), uuid.uuid4(), include_sop=False)
    assert out["sales_signals"]["insights"] == signals["insights"]
    assert isinstance(out["intelligence"]["signals"], str)


def test_marketing_intel_compacts_signals_and_ideas():
    from app.services import marketing_intel_bundle as mib

    signals = {
        "insights": [{"client_state_synthesis": "long", "objection_quotes": ["q"]}] * 20,
        "active_client_insights": [{"next_steps": "n", "client_state_synthesis": "s", "wins": ["w"]}] * 14,
        "meeting_summaries": ["m"] * 10,
        "themes": ["t"],
    }
    out = mib.compact_sales_signals(signals)
    assert len(out["insights"]) == 12 and "client_state_synthesis" not in out["insights"][0]
    assert out["insights"][0]["objection_quotes"] == ["q"]
    assert len(out["active_client_insights"]) == 8 and set(out["active_client_insights"][0]) == {"wins"}
    assert "meeting_summaries" not in out and out["counts"]["meeting_summaries"] == 10
    assert out["themes"] == ["t"]

    bundle = {"version": 2, "stages": [{"id": "tof", "title": "TOF", "intro": "i", "concepts": [
        {"id": "c1", "title": "T", "hook": "H", "bullets": ["b"], "why_for_icp": "w"}]}]}
    compact = mib.compact_content_bundle(bundle)
    assert compact["stages"][0]["concepts"] == [{"id": "c1", "title": "T", "hook": "H"}]
    assert compact["version"] == 2 and mib.compact_content_bundle(None) is None


def test_sales_signals_paging():
    signals = {"insights": list(range(20)), "active_client_insights": list(range(14)), "meeting_summaries": list(range(10))}
    page = mcp_server._page_sales_signals(signals, {"limit": 8})
    assert page["insights"] == list(range(8))
    assert page["active_client_insights"] == list(range(6))
    assert page["meeting_summaries"] == list(range(4))
    assert page["paging"]["next_offset"] == 8
    page2 = mcp_server._page_sales_signals(signals, {"limit": 8, "offset": 16})
    assert page2["insights"] == [16, 17, 18, 19]
    assert page2["paging"]["next_offset"] is None


# ---------------------------------------------------------------- tools/list visibility
def _visible(owner: bool, tabs_on: bool, matrix: bool):
    with patch("app.api.deps.user_is_system_owner", return_value=owner), \
            patch("app.api.deps.check_tab_access", return_value=tabs_on), \
            patch("app.services.messaging_matrix_service.org_has_matrix_access", return_value=matrix):
        return {t["name"] for t in mcp_server._visible_tools(MagicMock(), uuid.uuid4(), uuid.uuid4())}


def test_owner_tools_only_listed_for_system_owners():
    assert not any(n.startswith("owner_") for n in _visible(False, True, True))
    assert "owner_list_organizations" in _visible(True, True, True)


def test_locked_tabs_and_tier_hide_their_tools():
    names = _visible(True, False, False)
    for gated in mcp_server._TAB_GATED_TOOLS.values():
        assert not (gated & names)
    assert not (mcp_server.MESSAGING_MATRIX_TOOLS & names)
    assert "list_clients" in names and "get_marketing_intel" in names
    assert len(_visible(True, True, True)) == len(mcp_server.TOOLS)


def test_gated_tool_names_exist():
    all_names = {t["name"] for t in mcp_server.TOOLS}
    for gated in mcp_server._TAB_GATED_TOOLS.values():
        assert gated <= all_names


def test_visibility_check_failure_lists_tools():
    with patch("app.api.deps.user_is_system_owner", side_effect=RuntimeError), \
            patch("app.api.deps.check_tab_access", side_effect=RuntimeError), \
            patch("app.services.messaging_matrix_service.org_has_matrix_access", side_effect=RuntimeError):
        names = {t["name"] for t in mcp_server._visible_tools(MagicMock(), uuid.uuid4(), uuid.uuid4())}
    assert len(names) == len(mcp_server.TOOLS)


def test_annotations_have_no_redundant_title():
    assert all("title" not in t["annotations"] for t in mcp_server.TOOLS)


def test_intelligence_profile_sends_compact_signals():
    signals = {"insights": [{"client_state_synthesis": "x" * 900, "wins": ["w"]}] * 20, "meeting_summaries": ["m"] * 9}
    intel = {"org_id": "o", "signals": signals, "intelligence_profile": {"usp": "u"}}
    with patch.object(mcp_server, "get_org_intelligence_for_mcp", return_value=intel):
        out = json.loads(mcp_server._run_tool("get_org_intelligence_profile", {}, uuid.uuid4(), MagicMock())["content"][0]["text"])
    assert len(out["signals"]["insights"]) == 12
    assert "client_state_synthesis" not in out["signals"]["insights"][0]
    assert out["signals"]["counts"]["meeting_summaries"] == 9
    assert out["intelligence_profile"] == {"usp": "u"}


def test_resource_text_is_budgeted_and_valid_json():
    text = budget.dumps({"rows": _rows(400)})
    out = mcp_server._fit_resource_text(text)
    assert len(out) <= budget.DEFAULT_BUDGET_CHARS and "_truncated" in json.loads(out)
    assert mcp_server._fit_resource_text('{"a":1}') == '{"a":1}'


def test_no_description_repeats_dropped_boilerplate():
    for t in mcp_server.TOOLS:
        d = t["description"]
        assert "Requires the Marketing Intel tab" not in d
        assert "Requires the org to have enabled automated scorecard writes" not in d
        assert "SYSTEM OWNER ONLY" not in d
    assert "UTM (source/medium/campaign/term/content)" in {t["name"]: t for t in mcp_server.TOOLS}["get_pipeline_grid"]["description"]

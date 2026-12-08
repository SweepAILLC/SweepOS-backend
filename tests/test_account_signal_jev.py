"""Upsell/referral readiness on Jev: state, decisions, board chips, rule fallback, picker cache, worker."""
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from app.services import account_signal_jev as asj


def noul(p, conf=None):
    return {"value": p, "confidence": abs(2 * p - 1) if conf is None else conf, "probabilities": {}}


INSIGHTS = [
    {"client_state_synthesis": "Dana hit her first 10k month and asked what the next level looks like.",
     "wins": ["First $10k month"], "priorities": ["Hire an assistant"],
     "roi_signals": {"upsell_signal": {"rationale": "Asked about mastermind", "evidence_quotes": ["What comes after this?"]},
                     "referral_signal": {"rationale": "", "evidence_quotes": []}}},
    {"client_state_synthesis": "Mentioned her friend Kim is stuck at 3k months.", "low_signal": False},
    {"low_signal": True, "client_state_synthesis": "No-show."},
]


def client(meta=None):
    return SimpleNamespace(id="c1", org_id="o1", first_name="Dana", last_name="Cole", instagram=None, meta=meta or {})


def test_state_reads_calls_newest_first_and_skips_low_signal():
    s = asj.build_state("active", INSIGHTS)
    assert s.startswith("Client stage: active")
    assert "Call 1" in s and "What comes after this?" in s and "Kim" in s and "No-show" not in s
    assert asj.build_state("active", [{"low_signal": True}]) == ""


@pytest.mark.parametrize("p,conf,want", [(0.9, None, True), (0.1, None, False), (0.55, None, None), (0.9, 0.5, None)])
def test_decisions(p, conf, want):
    d = asj.decisions_from_answers({"open_to_more": noul(p, conf), "referral": noul(p, conf)})
    assert d == {"upsell": want, "referral": want}


def test_apply_to_tags():
    assert asj.apply_to_tags(["testimonial", "upsell"], {"upsell": False, "referral": True}) == ["testimonial", "referral"]
    assert asj.apply_to_tags(["upsell"], {"upsell": None, "referral": None}) == ["upsell"]


def _cached_client(answers):
    c = client()
    asj.KIT.store(c, asj.KIT.state_hash(asj.build_state("active", INSIGHTS)), answers)
    return c


def test_board_follows_jev_only_in_mode_on_and_with_matching_state():
    c = _cached_client({"open_to_more": noul(0.9), "referral": noul(0.05)})
    with patch.object(asj, "mode", return_value="on"):
        assert asj.cached_signals(c, "active", INSIGHTS) == {"upsell": True, "referral": False}
        # calls changed since the read: rules decide until the worker re-asks
        assert asj.cached_signals(c, "active", INSIGHTS[:1]) == {"upsell": None, "referral": None}
    with patch.object(asj, "mode", return_value="shadow"):
        assert asj.cached_signals(c, "active", INSIGHTS) == {"upsell": None, "referral": None}


def test_picker_reads_latest_cache_without_calling_jev():
    c = _cached_client({"open_to_more": noul(0.95), "referral": noul(0.9)})
    with patch.object(asj, "mode", return_value="on"), patch.object(type(asj.KIT), "ask") as ask:
        from app.services.automation_opportunity_picker import _jev_account_signals

        assert _jev_account_signals(c) == {"upsell": True, "referral": True}
    ask.assert_not_called()
    with patch.object(asj, "mode", return_value="off"):
        assert asj.latest_signals(c) == {"upsell": None, "referral": None}


def test_worker_refresh_asks_once_per_state_and_records_shadow():
    c, db = client(), MagicMock()
    ans = {"open_to_more": noul(0.9), "referral": noul(0.1)}
    with patch.object(asj, "mode", return_value="shadow"), patch.object(type(asj.KIT), "shadow_sampled", return_value=True), \
            patch.object(type(asj.KIT), "ask", return_value=ans) as ask:
        assert asj.refresh_client(db, c, "active", INSIGHTS, rule_tags=["referral"]) is True
        assert asj.refresh_client(db, c, "active", INSIGHTS, rule_tags=["referral"]) is False
    assert ask.call_count == 1
    row = db.add.call_args[0][0]
    assert row.jev_json["fields"] == {"upsell": True, "referral": False}
    assert row.llm_json["fields"] == {"upsell": False, "referral": True}


def test_worker_off_and_unavailable():
    with patch.object(asj, "mode", return_value="off"), patch.object(type(asj.KIT), "ask") as ask:
        assert asj.refresh_client(None, client(), "active", INSIGHTS, rule_tags=[]) is False
    ask.assert_not_called()
    with patch.object(asj, "mode", return_value="on"), patch.object(type(asj.KIT), "ask", return_value=None):
        c = client()
        assert asj.refresh_client(None, c, "active", INSIGHTS, rule_tags=[]) is False
        assert asj.KIT.meta_cache_key not in c.meta


def test_picker_off_is_a_no_op_and_on_adds_rule_and_version():
    from app.services import automation_opportunity_picker as pk

    c = _cached_client({"open_to_more": noul(0.95), "referral": noul(0.9)})
    with patch.object(asj, "mode", return_value="off"):
        assert pk._jev_account_signals(c) is None
    with patch.object(asj, "mode", return_value="on"):
        assert pk._jev_account_signals(c) == {"upsell": True, "referral": True}
    assert "jev_account_signals" not in pk._PICKER_SYSTEM and pk.PROMPT_VERSION == "v1.0"
    with patch.object(asj, "mode", side_effect=RuntimeError):
        assert pk._jev_account_signals(c) is None


def test_malformed_cache_falls_back_to_rules():
    c = _cached_client({"open_to_more": {"value": "high", "confidence": "x"}, "referral": noul(0.9)})
    with patch.object(asj, "mode", return_value="on"):
        assert asj.cached_signals(c, "active", INSIGHTS) == {"upsell": None, "referral": None}
        assert asj.latest_signals(c) == {"upsell": None, "referral": None}


def test_needs_ask():
    c = client()
    assert asj.needs_ask(c, "active", INSIGHTS) is True
    asj.KIT.store(c, asj.KIT.state_hash(asj.build_state("active", INSIGHTS)), {"open_to_more": noul(0.9)})
    assert asj.needs_ask(c, "active", INSIGHTS) is False
    assert asj.needs_ask(c, "active", [{"low_signal": True}]) is False

"""Jev buying-intent layer on the lead score: modes, caching, confidence floor, redaction."""
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from app.services import lead_score_jev as lj
from app.services.typesafe_client import JevAnswer, JevResult, JevUnavailableError

INSIGHT = {
    "client_state_synthesis": "Wants to scale from 10k to 30k a month by Q2 and has budget set aside. "
    "Worried their partner won't agree to the price.",
    "priorities": ["Hire first setter", "Fix lead flow"],
}


def _client(**kw):
    d = dict(id="c1", org_id="o1", first_name="Ana", last_name="Rivera", instagram="@anar",
             notes=None, meta={"prospect": {"quiz_answers": {"goal": "scale", "budget": "5k"}}})
    d.update(kw)
    return SimpleNamespace(**d)


def _result(level=3.0, conf=0.8, p_obj=0.9):
    return JevResult(
        answers={
            "intent": JevAnswer("score", level, conf, {}),
            "open_objection": JevAnswer("noul", p_obj, abs(2 * p_obj - 1), {}),
        },
        model="jev-1.13.0",
        input_tokens=300,
    )


@pytest.fixture
def mode_on():
    with patch.object(lj, "mode", return_value="on"):
        yield


def test_off_sends_nothing():
    with patch.object(lj, "mode", return_value="off"), patch("app.services.typesafe_client.ask") as ask:
        assert lj.jev_factors_for(None, _client(), INSIGHT, deterministic_score=40, allow_call=True) == []
    ask.assert_not_called()


def test_on_adds_intent_and_objection_factors(mode_on):
    with patch("app.services.typesafe_client.ask", return_value=_result()) as ask:
        factors = lj.jev_factors_for(None, _client(), INSIGHT, deterministic_score=40, allow_call=True)
    by_key = {f["key"]: f["points"] for f in factors}
    assert by_key == {"jev_intent": 19, "jev_objection": -5}  # round(25 * 3/4)
    kwargs = ask.call_args.kwargs
    assert kwargs["feature"] == "lead_score" and kwargs["question_set_version"] == "lead-v1"
    assert "Ana" in list(kwargs["identity"].client_names)  # redacted by ask() before sending


def test_cache_reused_until_state_changes(mode_on):
    c = _client()
    with patch("app.services.typesafe_client.ask", return_value=_result()) as ask:
        lj.jev_factors_for(None, c, INSIGHT, deterministic_score=40, allow_call=True)
        lj.jev_factors_for(None, c, INSIGHT, deterministic_score=40, allow_call=True)
        assert ask.call_count == 1
        c.notes = "Said yes on a follow-up text, wants the start date."
        lj.jev_factors_for(None, c, INSIGHT, deterministic_score=40, allow_call=True)
        assert ask.call_count == 2


def test_request_path_never_calls_jev(mode_on):
    with patch("app.services.typesafe_client.ask") as ask:
        assert lj.jev_factors_for(None, _client(), INSIGHT, deterministic_score=40, allow_call=False) == []
    ask.assert_not_called()


def test_low_confidence_counts_for_nothing(mode_on):
    with patch("app.services.typesafe_client.ask", return_value=_result(conf=0.4, p_obj=0.6)):
        assert lj.jev_factors_for(None, _client(), INSIGHT, deterministic_score=40, allow_call=True) == []


def test_too_little_text_skips_the_call(mode_on):
    with patch("app.services.typesafe_client.ask") as ask:
        assert lj.jev_factors_for(None, _client(meta={}), None, deterministic_score=10, allow_call=True) == []
    ask.assert_not_called()


def test_unavailable_falls_back_silently(mode_on):
    with patch("app.services.typesafe_client.ask", side_effect=JevUnavailableError("slot")):
        assert lj.jev_factors_for(None, _client(), INSIGHT, deterministic_score=40, allow_call=True) == []


def test_shadow_records_but_does_not_change_score():
    db = MagicMock()
    with patch.object(lj, "mode", return_value="shadow"), patch(
        "app.services.typesafe_client.ask", return_value=_result()
    ):
        assert lj.jev_factors_for(db, _client(), INSIGHT, deterministic_score=40, allow_call=True) == []
    row = db.add.call_args[0][0]
    assert row.feature == "lead_score" and row.llm_json == {"deterministic_score": 40}
    assert "state" not in row.jev_json  # answers only, never the text sent


def test_state_has_no_contact_fields():
    state = lj.build_state(_client(email="ana@x.com", phone="+1 555 123 4567"), INSIGHT)
    assert "ana@x.com" not in state and "555" not in state
    assert "budget: 5k" in state and "scale from 10k" in state

"""Jev testimonial read: modes, caching, confidence floor, decision rules, board gate."""
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from app.services import call_insight_service as cis
from app.services import testimonial_jev as tj
from app.services.typesafe_client import JevAnswer, JevResult, JevUnavailableError

OFFER = {"name": "Scale Program", "promise": "Grow your coaching business to $20k months"}
WINS = ["Signed three new clients this week", "Best revenue month yet: $14k"]


def _client(**kw):
    d = dict(id="c1", org_id="o1", first_name="Ana", last_name="Rivera", instagram="@anar",
             lifecycle_state="active", meta={}, program_start_date=None, program_end_date=None,
             program_duration_days=None)
    d.update(kw)
    return SimpleNamespace(**d)


def _result(level=3.2, conf=0.8, fit=0.9, fit_conf=0.8):
    answers = {"results": JevAnswer("score", level, conf, {})}
    if fit is not None:
        answers["offer_fit"] = JevAnswer("noul", fit, fit_conf, {})
    return JevResult(answers=answers, model="jev-1.13.0", input_tokens=120)


@pytest.fixture
def mode_on():
    with patch.object(tj, "mode", return_value="on"):
        yield


def test_off_sends_nothing():
    with patch.object(tj, "mode", return_value="off"), patch("app.services.typesafe_client.ask") as ask:
        assert tj.refresh_client(None, _client(), OFFER, WINS, rule_decision=True) is False
        assert tj.cached_decision(_client(), OFFER, WINS) is None
    ask.assert_not_called()


def test_worker_asks_once_then_board_reads_the_cache(mode_on):
    c = _client()
    with patch("app.services.typesafe_client.ask", return_value=_result()) as ask:
        assert tj.refresh_client(None, c, OFFER, WINS, rule_decision=False) is True
        assert tj.refresh_client(None, c, OFFER, WINS, rule_decision=False) is False  # unchanged
        assert ask.call_count == 1
        kwargs = ask.call_args.kwargs
        assert kwargs["feature"] == "testimonial" and kwargs["question_set_version"] == "testimonial-v1"
        assert set(ask.call_args.args[1]) == {"results", "offer_fit"}
        assert "Ana" in list(kwargs["identity"].client_names)
        assert tj.cached_decision(c, OFFER, WINS) is True
        # A new win changes the state: no decision until the worker asks again.
        assert tj.cached_decision(c, OFFER, WINS + ["Hit $20k in November"]) is None
        tj.refresh_client(None, c, OFFER, WINS + ["Hit $20k in November"], rule_decision=True)
        assert ask.call_count == 2


def test_board_read_never_calls_jev(mode_on):
    with patch("app.services.typesafe_client.ask") as ask:
        assert tj.cached_decision(_client(), OFFER, WINS) is None
    ask.assert_not_called()


def test_without_a_promise_only_results_are_asked(mode_on):
    c = _client()
    with patch("app.services.typesafe_client.ask", return_value=_result(fit=None)) as ask:
        tj.refresh_client(None, c, {"name": "Sweep OS"}, WINS, rule_decision=True)
    assert set(ask.call_args.args[1]) == {"results"}
    assert tj.cached_decision(c, {"name": "Sweep OS"}, WINS) is True


@pytest.mark.parametrize(
    "answers,has_promise,expected",
    [
        ({"results": {"value": 3.0, "confidence": 0.8}, "offer_fit": {"value": 0.9, "confidence": 0.8}}, True, True),
        ({"results": {"value": 3.0, "confidence": 0.8}, "offer_fit": {"value": 0.2, "confidence": 0.8}}, True, False),
        ({"results": {"value": 2.0, "confidence": 0.8}, "offer_fit": {"value": 0.9, "confidence": 0.8}}, True, False),
        ({"results": {"value": 3.0, "confidence": 0.4}}, False, None),  # unsure: rules decide
        ({"results": {"value": 3.0, "confidence": 0.8}, "offer_fit": {"value": 0.9, "confidence": 0.3}}, True, None),
        ({"results": {"value": 1.0, "confidence": 0.8}, "offer_fit": {"value": 0.5, "confidence": 0.1}}, True, False),
        ({"results": {"value": 2.6, "confidence": 0.7}}, False, True),
    ],
)
def test_decision_rules(answers, has_promise, expected):
    assert tj.decision_from_answers(answers, has_promise=has_promise) is expected


def test_unavailable_leaves_no_cache(mode_on):
    c = _client()
    with patch("app.services.typesafe_client.ask", side_effect=JevUnavailableError("slot")):
        assert tj.refresh_client(None, c, OFFER, WINS, rule_decision=True) is False
    assert "testimonial_jev" not in c.meta


def test_shadow_records_without_deciding():
    db = MagicMock()
    c = _client()
    with patch.object(tj, "mode", return_value="shadow"), patch(
        "app.services.typesafe_client.ask", return_value=_result(fit=0.1)
    ):
        tj.refresh_client(db, c, OFFER, WINS, rule_decision=True)
        assert tj.cached_decision(c, OFFER, WINS) is None  # board keeps the rules in shadow
    row = db.add.call_args[0][0]
    assert row.feature == "testimonial" and row.llm_json == {"rule_decision": True}
    assert row.jev_json["decision"] is False and "state" not in row.jev_json


def test_state_is_offer_and_wins_only():
    state = tj.build_state(OFFER, WINS + ["signed three  new clients this week"])
    assert state.count("Signed three new clients") == 1  # duplicates once
    assert "Outcome the offer promises: Grow your coaching business" in state
    assert tj.build_state(OFFER, []) == ""


def _board_tags(client, decision):
    with patch.object(tj, "cached_decision", return_value=decision):
        return cis._resolve_client_board_tags(
            None, "org", client, stored_tags=["testimonial"], pipe={},
            recent_insights=[SimpleNamespace(insight_json={"wins": WINS})],
            offer_terms={"coaching", "business", "months"}, core_offer=OFFER,
        )


def test_board_follows_jev_when_it_decides():
    # The rules would pass these wins; Jev says no.
    assert "testimonial" not in _board_tags(_client(), False)
    assert "testimonial" in _board_tags(_client(), True)


def test_board_falls_back_to_rules_without_a_jev_decision():
    assert "testimonial" in _board_tags(_client(), None)

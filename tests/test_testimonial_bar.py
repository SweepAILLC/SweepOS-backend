"""Testimonial chip bar: repeated sizeable wins, tied to the core offer's promise.

roi_signal_validation.is_sizeable_win / evaluate_testimonial_bar and the final gate in
call_insight_service._resolve_client_board_tags.
"""
from types import SimpleNamespace

import pytest

from app.services import call_insight_service as cis
from app.services.roi_signal_validation import (
    is_sizeable_win,
    offer_outcome_terms,
    evaluate_testimonial_bar,
    win_ties_to_offer,
)

LADDER = {"core_offer": {"name": "Scale Program", "promise": "Grow your coaching business to $20k months with consistent new clients"}}
TERMS = offer_outcome_terms(LADDER)


@pytest.mark.parametrize(
    "text",
    [
        "Closed one deal for $2.5k.",
        "Revenue up 40% month over month",
        "Signed three new clients this week",
        "Club reached five paid members",
        "Lost 12 lbs since starting",
        "Ran her first marathon",
        "Doubled his monthly revenue",
        "Will closed 3 new clients this month",  # a name, not the future tense
    ],
)
def test_sizeable_wins(text):
    assert is_sizeable_win(text)


@pytest.mark.parametrize(
    "text",
    [
        "Junaid aligned on Discord as the main point of contact.",
        "He made progress on his mindset",
        "Feels up about the next month",
        "Hit a good rhythm with content",
        "8 weeks into a 12-week package",  # time alone is not a result
        "Another $500 payment expected in September",  # not happened yet
        "She will hit $10k next month",
        "He clearly stated a target of consistent $5-10k months",  # a goal, not a result
        "Secured a project slot with a $500 down payment",  # paying the coach
        "Committed to the program and made a $700 down payment via Affirm",
        "Short",
    ],
)
def test_not_sizeable(text):
    assert not is_sizeable_win(text)


def test_offer_terms_come_from_the_promise():
    assert {"coaching", "business", "months", "clients"} <= TERMS
    assert offer_outcome_terms({"core_offer": {"name": "Scale Program"}}) == set()
    assert offer_outcome_terms(None) == set()


def test_offer_tie_matches_word_stems():
    assert win_ties_to_offer("Signed three new clients this week", TERMS)  # "clients"
    assert win_ties_to_offer("Best revenue month yet: $14k", TERMS)  # "month" ~ "months"
    assert not win_ties_to_offer("Lost 12 lbs since starting", TERMS)
    assert not win_ties_to_offer("Signed three new clients", set())


def test_one_sizeable_win_is_not_enough():
    ev = evaluate_testimonial_bar(["Signed three new clients this week", "Aligned on Discord"], TERMS)
    assert (ev["sizeable_wins"], ev["worthy"]) == (1, False)


def test_repeated_sizeable_wins_tied_to_the_offer_qualify():
    ev = evaluate_testimonial_bar(["Signed three new clients this week", "Lost 12 lbs since starting"], TERMS)
    assert ev == {"sizeable_wins": 2, "offer_aligned_wins": 1, "offer_check": True, "worthy": True}


def test_sizeable_wins_off_the_offer_do_not_qualify():
    wins = ["Lost 12 lbs since starting", "Ran her first marathon", "Signed three new clients this week"]
    ev = evaluate_testimonial_bar(wins, TERMS)
    # 3 sizeable, 1 tied to the offer: under half.
    assert (ev["sizeable_wins"], ev["offer_aligned_wins"], ev["worthy"]) == (3, 1, False)


def test_duplicates_count_once():
    ev = evaluate_testimonial_bar(["Signed three new clients", "signed three  new clients"], TERMS)
    assert ev["sizeable_wins"] == 1 and not ev["worthy"]


def test_without_a_promise_sizeable_wins_alone_decide():
    ev = evaluate_testimonial_bar(["Lost 12 lbs since starting", "Ran her first marathon"], set())
    assert ev["offer_check"] is False and ev["worthy"] is True


def _client(lifecycle, best_quote=None):
    roi = {"lifetime_win_moments_count": 3, "testimonial_trigger_at": "2026-11-01T00:00:00+00:00"}
    if best_quote:
        roi["testimonial_best_quote"] = best_quote
    return SimpleNamespace(
        id="c1",
        lifecycle_state=lifecycle,
        meta={"roi_state": roi},
        program_start_date=None,
        program_end_date=None,
        program_duration_days=None,
    )


def _insight(*wins):
    return SimpleNamespace(insight_json={"wins": list(wins), "opportunity_tags": []})


def _tags(client, insights, terms):
    return cis._resolve_client_board_tags(
        None, "org", client, stored_tags=["testimonial", "upsell"], pipe={}, recent_insights=insights, offer_terms=terms
    )


def test_board_drops_testimonial_from_a_loose_win_record():
    # roi_state says "wins on record" and the summary stored testimonial, but the calls only
    # show soft wins: the chip goes.
    tags = _tags(_client("active"), [_insight("Made progress on his mindset", "Aligned on Discord")], TERMS)
    assert "testimonial" not in tags


def test_board_keeps_testimonial_for_repeated_offer_wins():
    insights = [_insight("Signed three new clients this week"), _insight("Best revenue month yet: $14k")]
    tags = _tags(_client("active"), insights, TERMS)
    assert tags[0] == "testimonial"


def test_best_quote_on_record_counts_as_a_win():
    tags = _tags(_client("offboarding", best_quote="I closed 4 new clients in a month"), [_insight("Revenue up 40% since March")], TERMS)
    assert "testimonial" in tags


def test_leads_are_untouched():
    tags = cis._resolve_client_board_tags(
        None, "org", _client("engaged"), stored_tags=[], pipe={"has_past_sales_call": False}, recent_insights=[], offer_terms=TERMS
    )
    assert "testimonial" not in tags and "conversion" in tags

"""Messaging Matrix scoring: percentiles, shrinkage, paid cost mode."""
from app.services import messaging_matrix_scoring as s


def test_percentiles_spread_and_ties():
    p = s.percentiles({"a": 1.0, "b": 2.0, "c": 3.0})
    assert p == {"a": 0.0, "b": 50.0, "c": 100.0}
    tied = s.percentiles({"a": 1.0, "b": 1.0, "c": 3.0})
    assert tied["a"] == tied["b"] == 25.0


def test_percentiles_lower_is_better_and_single_value():
    assert s.percentiles({"cheap": 10.0, "pricey": 90.0}, higher_is_better=False) == {"cheap": 100.0, "pricey": 0.0}
    assert s.percentiles({"only": 5.0}) == {"only": 50.0}
    assert s.percentiles({}) == {}


def test_shrunk_mean_one_lucky_post_cannot_top_the_matrix():
    one_hit = s.shrunk_mean([100.0])
    steady = s.shrunk_mean([85.0] * 6)
    assert one_hit == 66.67
    assert steady > one_hit
    assert s.shrunk_mean([]) is None


def test_paid_mode_uses_booked_calls_only_with_enough_ads():
    few = {"a": {"booked_calls": 1}, "b": {"booked_calls": 1}, "c": {"booked_calls": 0}}
    assert s.paid_cost_mode(few) == "result"
    enough = {k: {"booked_calls": 1} for k in "abc"}
    assert s.paid_cost_mode(enough) == "booked_call"


def test_paid_item_scores_cheaper_cost_per_call_wins():
    ads = {
        "cheap": {"spend_cents": 10000, "booked_calls": 5},
        "mid": {"spend_cents": 10000, "booked_calls": 2},
        "dud": {"spend_cents": 10000, "booked_calls": 1},
        "zero": {"spend_cents": 20000, "booked_calls": 0},
    }
    scores, mode = s.paid_item_scores(ads)
    assert mode == "booked_call"
    assert scores["cheap"] > scores["mid"] > scores["dud"] > scores["zero"]


def test_paid_item_scores_falls_back_to_results_and_hold_breaks_ties():
    ads = {
        "a": {"spend_cents": 5000, "results": 10, "thruplays": 80, "video_3s_views": 100},
        "b": {"spend_cents": 5000, "results": 10, "thruplays": 20, "video_3s_views": 100},
    }
    scores, mode = s.paid_item_scores(ads)
    assert mode == "result"
    assert scores["a"] > scores["b"]


def test_angle_scores_blend_three_pillars_equally():
    out = s.angle_scores([90.0, 90.0, 90.0], [10.0], [80.0, 80.0, 80.0])
    assert out["organic_samples"] == 3 and out["paid_samples"] == 1 and out["growth_samples"] == 3
    assert out["organic_score"] == 74.0
    assert out["paid_score"] == 36.67
    assert out["growth_score"] == 68.0
    # Equal weight per pillar, not per sample: three posts don't drown out one ad.
    assert out["overall_score"] == round((74.0 + 36.67 + 68.0) / 3, 2)


def test_angle_scores_skip_pillars_without_evidence():
    # Organic only, no growth evidence: not marked down for paid or growth.
    only = s.angle_scores([90.0, 90.0, 90.0], [])
    assert only["overall_score"] == only["organic_score"] == 74.0
    assert only["growth_score"] is None and only["growth_samples"] == 0
    # Growth pulls a well-liked angle down when its posts don't grow the business.
    liked_no_growth = s.angle_scores([90.0, 90.0, 90.0], [], [10.0, 10.0, 10.0])
    assert liked_no_growth["overall_score"] < only["overall_score"]


def test_growth_value_ranks_survey_picks_first():
    named = s.growth_value({"survey_picks": 1, "follower_gain": 5, "typical_follower_gain": 5})
    spike = s.growth_value({"survey_picks": 0, "follower_gain": 30, "typical_follower_gain": 10})
    quiet = s.growth_value({"survey_picks": 0, "follower_gain": 5, "typical_follower_gain": 10})
    assert named > spike > quiet == 0.0
    # Follower lift is capped so one viral spike can't outweigh clients naming posts.
    viral = s.growth_value({"survey_picks": 0, "follower_gain": 10000, "typical_follower_gain": 10})
    assert viral == s.MAX_FOLLOWER_LIFT < s.growth_value({"survey_picks": 2})
    # Organic buyers after a post are shared with the other posts in that window.
    alone = s.growth_value({"organic_clients_after": 2, "other_posts_in_window": 0})
    crowded = s.growth_value({"organic_clients_after": 2, "other_posts_in_window": 3})
    assert alone == 2.0 and crowded == 0.5
    assert s.growth_value(None) == 0.0


def test_growth_value_uses_jev_when_given():
    ev = {"survey_picks": 1, "follower_gain": 10000, "typical_follower_gain": 10}
    assert s.growth_value(ev, jev_probability=0.8) == s.SURVEY_PICK_POINTS + s.JEV_POINTS * 0.8


def test_paid_scores_use_cash_per_dollar_when_attributed():
    ads = {
        "earner": {"spend_cents": 10000, "cash_cents": 500000, "results": 1},
        "cheap_leads": {"spend_cents": 10000, "cash_cents": 50000, "results": 50},
        "flop": {"spend_cents": 10000, "cash_cents": 10000, "results": 5},
    }
    scores, mode = s.paid_item_scores(ads)
    assert mode == "cash"
    assert scores["earner"] > scores["cheap_leads"] > scores["flop"]
    # Without enough cash data it falls back to cost per result.
    ads["flop"]["cash_cents"] = 0
    _, mode = s.paid_item_scores(ads)
    assert mode == "result"


def test_angle_scores_single_channel_and_empty():
    assert s.angle_scores([], [80.0])["overall_score"] == s.shrunk_mean([80.0])
    empty = s.angle_scores([], [])
    assert empty["overall_score"] is None and empty["organic_score"] is None

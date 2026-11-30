"""Level checks: high CPM vs the account, low link CTR, cost per result / lead over target.
Pure rules, no database."""
from datetime import date, timedelta

from app.services.ads_signal_engine import (
    DayPoint,
    WindowTotals,
    campaign_pill,
    complete_window,
    detect_cpl_above_target,
    detect_cpm_high,
    detect_cpr_above_target,
    detect_ctr_low,
    window_totals,
)

TODAY = date(2026, 11, 29)


def _days(n, **fields):
    """n days ending yesterday."""
    return [DayPoint(day=TODAY - timedelta(days=n - i), **fields) for i in range(n)]


def _totals(n, **fields):
    return window_totals(complete_window(_days(n, **fields), TODAY))


# --- window -----------------------------------------------------------------


def test_window_is_last_seven_complete_days():
    pts = [DayPoint(day=TODAY - timedelta(days=i), spend_cents=100, impressions=10) for i in range(0, 12)]
    win = complete_window(pts, TODAY)
    assert len(win) == 7
    assert TODAY not in {p.day for p in win}  # today is partial
    assert min(p.day for p in win) == TODAY - timedelta(days=7)


def test_link_ctr_is_impression_weighted():
    pts = [
        DayPoint(day=TODAY - timedelta(days=2), impressions=9000, link_ctr=1.0),
        DayPoint(day=TODAY - timedelta(days=1), impressions=1000, link_ctr=3.0),
    ]
    assert abs(window_totals(pts).link_ctr - 1.2) < 1e-9


# --- CPM --------------------------------------------------------------------


def test_cpm_high_vs_rest_of_account():
    own = _totals(7, spend_cents=3_000, impressions=1_000)  # $30 CPM
    peers = _totals(7, spend_cents=15_000, impressions=10_000)  # $15 CPM
    sig = detect_cpm_high(own, peers, active=True)
    assert sig["alert_type"] == "cpm_high"
    assert sig["severity"] == "critical"  # 2.0x
    assert sig["metrics"]["ratio"] == 2.0


def test_cpm_warn_between_one_and_a_half_and_two_x():
    own = _totals(7, spend_cents=2_400, impressions=1_000)  # $24
    peers = _totals(7, spend_cents=15_000, impressions=10_000)  # $15 -> 1.6x
    assert detect_cpm_high(own, peers, active=True)["severity"] == "warn"


def test_cpm_quiet_when_market_moves_together_or_volume_is_thin():
    # Everyone's CPM doubled (Q4): same ratio, no alert.
    assert detect_cpm_high(
        _totals(7, spend_cents=3_000, impressions=1_000), _totals(7, spend_cents=27_000, impressions=10_000), active=True
    ) is None
    # Under 5,000 impressions in the week.
    assert detect_cpm_high(
        _totals(7, spend_cents=3_000, impressions=500), _totals(7, spend_cents=15_000, impressions=10_000), active=True
    ) is None
    # No peers to compare with (single ad set account).
    assert detect_cpm_high(_totals(7, spend_cents=3_000, impressions=1_000), WindowTotals(), active=True) is None
    # Only two days of delivery.
    assert detect_cpm_high(
        _totals(2, spend_cents=30_000, impressions=10_000), _totals(7, spend_cents=15_000, impressions=10_000), active=True
    ) is None


# --- CTR --------------------------------------------------------------------


def test_ctr_below_floor():
    own = _totals(7, impressions=1_000, link_ctr=0.5)
    sig = detect_ctr_low(own, WindowTotals(), active=True)
    assert sig["alert_type"] == "ctr_low"
    assert sig["severity"] == "warn"
    assert "floor" in sig["metrics"]["evidence"]


def test_ctr_critical_under_point_four():
    sig = detect_ctr_low(_totals(7, impressions=1_000, link_ctr=0.3), WindowTotals(), active=True)
    assert sig["severity"] == "critical"


def test_ctr_below_half_of_peers_even_above_floor():
    own = _totals(7, impressions=1_000, link_ctr=0.9)
    peers = _totals(7, impressions=5_000, link_ctr=2.0)
    sig = detect_ctr_low(own, peers, active=True)
    assert sig is not None
    assert "half the account" in sig["metrics"]["evidence"]


def test_ctr_quiet_when_healthy_or_thin():
    assert detect_ctr_low(_totals(7, impressions=1_000, link_ctr=1.2), _totals(7, impressions=5_000, link_ctr=1.5), active=True) is None
    assert detect_ctr_low(_totals(7, impressions=200, link_ctr=0.2), WindowTotals(), active=True) is None
    assert detect_ctr_low(_totals(2, impressions=5_000, link_ctr=0.2), WindowTotals(), active=True) is None


# --- cost per result / lead vs target ---------------------------------------


def test_cpr_above_target_warn_and_critical():
    own = _totals(7, spend_cents=10_000, results=2)  # $700 / 14 = $50 per result
    sig = detect_cpr_above_target(own, target_cpr_cents=3_500, learning_stage="SUCCESS", active=True)
    assert sig["alert_type"] == "cpr_above_target"
    assert sig["severity"] == "warn"  # 1.43x
    crit = detect_cpr_above_target(own, target_cpr_cents=2_500, learning_stage=None, active=True)
    assert crit["severity"] == "critical"  # 2.0x
    assert campaign_pill(None, {"cpr_above_target"}) == "pull_back"


def test_cpr_needs_three_targets_of_spend_and_some_results():
    # $150 spent against a $100 target: one result either way swings it too much.
    thin = _totals(3, spend_cents=5_000, results=1)
    assert detect_cpr_above_target(thin, target_cpr_cents=10_000, learning_stage=None, active=True) is None
    zero = _totals(7, spend_cents=10_000, results=0)  # kill rule's job
    assert detect_cpr_above_target(zero, target_cpr_cents=1_000, learning_stage=None, active=True) is None
    own = _totals(7, spend_cents=10_000, results=2)
    assert detect_cpr_above_target(own, target_cpr_cents=None, learning_stage=None, active=True) is None
    assert detect_cpr_above_target(own, target_cpr_cents=2_500, learning_stage="LEARNING", active=True) is None
    assert detect_cpr_above_target(own, target_cpr_cents=2_500, learning_stage=None, active=False) is None


def test_cpr_under_one_and_a_quarter_target_is_quiet():
    own = _totals(7, spend_cents=10_000, results=2)  # $50, 1.1x a $45 target
    assert detect_cpr_above_target(own, target_cpr_cents=4_500, learning_stage=None, active=True) is None


def test_cpl_above_target_records_lead_source():
    sig = detect_cpl_above_target(
        spend_cents=60_000, leads=10, target_cpl_cents=3_000, leads_source="attribution",
        learning_stage="SUCCESS", active=True,
    )  # $60 vs $30
    assert sig["alert_type"] == "cpl_above_target"
    assert sig["severity"] == "critical"
    assert sig["metrics"]["leads_source"] == "attribution"
    assert "UTM" in sig["recommended_action"]
    assert detect_cpl_above_target(
        spend_cents=60_000, leads=0, target_cpl_cents=3_000, leads_source="meta", learning_stage=None, active=True,
    ) is None

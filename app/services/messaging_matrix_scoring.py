"""Messaging Matrix scoring. Pure functions, no DB, no LLM.

Every number in the matrix comes from here. The LLM names angles and explains scores; it
never produces one.

Item scores (0-100) are percentiles within the org, so they compare a post to the org's
own other posts and an ad to its other ads, never across orgs or across channels.
Angle scores shrink the mean item score toward 50 by sample size, so one lucky post
cannot put an angle at the top.

An angle is scored on three pillars, then blended equally (PILLAR_WEIGHTS) over the pillars
it has evidence for:
- growth: did its organic posts grow the business (clients naming the post in the
  onboarding survey, follower jump after posting, organic buyers soon after; Jev's read
  when it is on). See growth_value.
- organic: engagement of its posts vs the org's other posts (instagram_performance rank).
- paid: what its ads earned. Cash per dollar spent when enough ads have attributed cash,
  else cost per booked call, else cost per result. See paid_item_scores.
"""
from __future__ import annotations

from typing import Dict, Hashable, Iterable, List, Mapping, Optional, Tuple

NEUTRAL = 50.0
SHRINK_K = 2  # pseudo-samples at NEUTRAL added to every angle
# Pseudo-count added to booked calls / results before dividing spend, so an ad with
# zero conversions still gets a finite cost that grows with what it spent.
CONVERSION_PSEUDO = 0.5
HOLD_WEIGHT = 0.15  # tiebreak share of hold rate in the paid item score
MIN_BOOKED_CALL_ADS = 3  # ads with >= 1 booked call needed before cost per call is used
MIN_CASH_ADS = 3  # ads with attributed cash needed before cash per dollar is used
PILLAR_WEIGHTS = {"growth": 1.0, "organic": 1.0, "paid": 1.0}
# Growth value per post (see growth_value).
SURVEY_PICK_POINTS = 3.0  # per client who named the post, up to MAX_SURVEY_PICKS
MAX_SURVEY_PICKS = 5
MAX_FOLLOWER_LIFT = 4.0  # follower gain over the usual gain, in multiples above usual
SPIKE_FLOOR = 10  # followers gained that count as a lift when the usual gain is unknown or 0
JEV_POINTS = 5.0  # Jev's P(contributed) scaled to this, replacing the follower/buyer part


def percentiles(values: Mapping[Hashable, float], *, higher_is_better: bool = True) -> Dict[Hashable, float]:
    """Mid-rank percentile (0-100) of each value among all values. Ties share a score.
    A single value scores NEUTRAL: there is nothing to compare it with."""
    n = len(values)
    if n == 0:
        return {}
    if n == 1:
        return {k: NEUTRAL for k in values}
    ordered = sorted(values.values())
    out: Dict[Hashable, float] = {}
    for key, v in values.items():
        below = sum(1 for x in ordered if x < v)
        equal = sum(1 for x in ordered if x == v)
        pct = (below + (equal - 1) / 2) / (n - 1) * 100
        out[key] = round(pct if higher_is_better else 100 - pct, 2)
    return out


def shrunk_mean(scores: Iterable[float], *, k: int = SHRINK_K) -> Optional[float]:
    """(sum + k * 50) / (n + k). None when there are no scores."""
    vals = [float(s) for s in scores if s is not None]
    if not vals:
        return None
    return round((sum(vals) + k * NEUTRAL) / (len(vals) + k), 2)


def growth_value(ev: Optional[Mapping[str, object]], jev_probability: Optional[float] = None) -> float:
    """How much a post grew the business, in points (0 = no sign of growth).

    - Clients who named it in the onboarding survey: SURVEY_PICK_POINTS each (strongest).
    - Jev's P(contributed) * JEV_POINTS when Jev answered with confidence; otherwise
      follower lift (gain over the usual 3-day gain, in multiples, capped) plus the share of
      organic buyers in the 14 days after that this post can claim (buyers / posts in that span).
    """
    if not ev:
        return 0.0
    picks = min(int(ev.get("survey_picks") or 0), MAX_SURVEY_PICKS)
    value = SURVEY_PICK_POINTS * picks
    if jev_probability is not None:
        return round(value + JEV_POINTS * float(jev_probability), 4)
    gain, usual = ev.get("follower_gain"), ev.get("typical_follower_gain")
    if gain is not None:
        gain = float(gain)
        if usual is not None and float(usual) > 0:
            value += min(MAX_FOLLOWER_LIFT, max(0.0, gain / float(usual) - 1.0))
        elif gain >= SPIKE_FLOOR:
            value += 1.0
    buyers = int(ev.get("organic_clients_after") or 0)
    if buyers:
        value += buyers / (1 + int(ev.get("other_posts_in_window") or 0))
    return round(value, 4)


def paid_cost_mode(ads: Mapping[Hashable, Mapping[str, float]]) -> str:
    """'cash' when enough ads have attributed cash, else 'booked_call' when enough have
    booked calls, else 'result'."""
    if sum(1 for m in ads.values() if (m.get("cash_cents") or 0) > 0) >= MIN_CASH_ADS:
        return "cash"
    with_calls = sum(1 for m in ads.values() if (m.get("booked_calls") or 0) > 0)
    return "booked_call" if with_calls >= MIN_BOOKED_CALL_ADS else "result"


def paid_item_scores(ads: Mapping[Hashable, Mapping[str, float]]) -> Tuple[Dict[Hashable, float], str]:
    """Paid item scores for ads over the spend floor.

    Each ad mapping holds spend_cents, cash_cents, booked_calls, results, thruplays,
    video_3s_views. Primary signal (paid_cost_mode): cash per dollar spent, higher is better;
    else cost per booked call or per result, lower is better. Hold rate (thruplays / 3s
    views) breaks near-ties at HOLD_WEIGHT.
    """
    if not ads:
        return {}, "result"
    mode = paid_cost_mode(ads)
    if mode == "cash":
        roas = {k: float(m.get("cash_cents") or 0) / max(1.0, float(m.get("spend_cents") or 0)) for k, m in ads.items()}
        cost_pct = percentiles(roas)
    else:
        conv_key = "booked_calls" if mode == "booked_call" else "results"
        cost = {
            k: float(m.get("spend_cents") or 0) / ((m.get(conv_key) or 0) + CONVERSION_PSEUDO)
            for k, m in ads.items()
        }
        cost_pct = percentiles(cost, higher_is_better=False)
    hold = {
        k: float(m["thruplays"]) / float(m["video_3s_views"])
        for k, m in ads.items()
        if m.get("video_3s_views") and m.get("thruplays") is not None
    }
    hold_pct = percentiles(hold) if len(hold) >= 2 else {}
    out: Dict[Hashable, float] = {}
    for k in ads:
        if k in hold_pct:
            out[k] = round(cost_pct[k] * (1 - HOLD_WEIGHT) + hold_pct[k] * HOLD_WEIGHT, 2)
        else:
            out[k] = cost_pct[k]
    return out, mode


def angle_scores(
    organic: List[float], paid: List[float], growth: Optional[List[float]] = None
) -> Dict[str, Optional[float]]:
    """Pillar scores (growth, organic, paid), each shrunk toward 50 by sample count, and an
    overall score: the PILLAR_WEIGHTS-weighted mean of the pillars the angle has evidence
    for. An angle is not marked down for a channel it was never used in."""
    growth = growth or []
    pillars = {"growth": shrunk_mean(growth), "organic": shrunk_mean(organic), "paid": shrunk_mean(paid)}
    present = {k: v for k, v in pillars.items() if v is not None}
    weight = sum(PILLAR_WEIGHTS[k] for k in present)
    overall = round(sum(PILLAR_WEIGHTS[k] * v for k, v in present.items()) / weight, 2) if present else None
    return {
        "growth_score": pillars["growth"],
        "organic_score": pillars["organic"],
        "paid_score": pillars["paid"],
        "overall_score": overall,
        "growth_samples": len(growth),
        "organic_samples": len(organic),
        "paid_samples": len(paid),
    }

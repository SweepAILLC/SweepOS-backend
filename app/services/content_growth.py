"""Per-post growth evidence and the Organic content gallery.

Every Instagram post in a date range, ranked with the same score as the performance view
(instagram_performance.rank_scored_posts), with a tier (top / under) and a read of
whether the post contributed to business growth.

Growth evidence for a post, all association, never proof:
- survey_picks: clients who picked the post in the post-sale onboarding survey's content
  step (onboarding_survey_responses.content_selected_ids). The strongest signal we have.
- follower_gain: followers gained from the day before posting to FOLLOW_WINDOW_DAYS after
  (daily instagram_account_snapshots), next to the account's typical gain over the same
  number of days.
- organic_clients_after: organic clients whose first conversion came within
  CLIENT_WINDOW_DAYS after the post, and how many other posts went out in that span.

The read: content_growth_jev's answer when JEV_CONTENT_GROWTH_MODE is on and Jev was
confident, else the rules in rule_read.
"""
from __future__ import annotations

import math
import uuid
from bisect import bisect_left, bisect_right
from datetime import date, datetime, timedelta
from statistics import median
from typing import Any, Dict, List, Optional, Sequence, Tuple

from sqlalchemy import or_, text
from sqlalchemy.orm import Session, defer, load_only
from sqlalchemy.orm.attributes import set_committed_value

from app.models.instagram_media import InstagramMedia

FOLLOW_WINDOW_DAYS = 3
CLIENT_WINDOW_DAYS = 14
# Account baseline for "typical" views/reach: posts published this many days before the post.
BASELINE_DAYS = 90
# Rules: a follower gain at least this many times the typical gain, and at least this many
# followers, counts as a spike.
SPIKE_RATIO = 2.0
SPIKE_MIN_FOLLOWERS = 10
TOP_SHARE = 0.2
TIER_MIN = 5
SORTS = ("newest", "oldest", "best", "worst")
TIERS = ("all", "top", "under", "growth", "transcribed")
_EXCLUDED_PRODUCT_TYPES = ("STORY",)


# ----- evidence ------------------------------------------------------------------------------


def _survey_picks(db: Session, org_id: uuid.UUID, ids: Sequence[uuid.UUID]) -> Dict[uuid.UUID, int]:
    if not ids:
        return {}
    rows = db.execute(
        text(
            """
            SELECT picked::text AS media_id, COUNT(*) AS n
            FROM onboarding_survey_responses,
                 unnest(content_selected_ids) AS picked
            WHERE org_id = :org_id
              AND content_selected_ids IS NOT NULL
              AND picked::text = ANY(:ids)
            GROUP BY picked
            """
        ),
        {"org_id": str(org_id), "ids": [str(i) for i in ids]},
    ).fetchall()
    return {uuid.UUID(r.media_id): int(r.n) for r in rows}


def _followers_by_day(db: Session, org_id: uuid.UUID, start: date, end: date) -> Dict[date, int]:
    from app.models.instagram_account_snapshot import InstagramAccountSnapshot

    rows = (
        db.query(InstagramAccountSnapshot.snapshot_date, InstagramAccountSnapshot.followers_count)
        .filter(
            InstagramAccountSnapshot.org_id == org_id,
            InstagramAccountSnapshot.snapshot_date >= start,
            InstagramAccountSnapshot.snapshot_date <= end,
            InstagramAccountSnapshot.followers_count.isnot(None),
        )
        .all()
    )
    return {d: int(f) for d, f in rows}


def follower_gain(followers: Dict[date, int], day: date) -> Optional[int]:
    """Followers gained from the day before `day` to FOLLOW_WINDOW_DAYS after it."""
    before = followers.get(day - timedelta(days=1))
    after = followers.get(day + timedelta(days=FOLLOW_WINDOW_DAYS))
    if before is None or after is None:
        return None
    return after - before


def typical_gain(followers: Dict[date, int]) -> Optional[float]:
    """Median gain over every span of the same length with both ends known (5 spans minimum)."""
    gains = [g for d in followers if (g := follower_gain(followers, d + timedelta(days=1))) is not None]
    return float(median(gains)) if len(gains) >= 5 else None


def _organic_conversion_dates(db: Session, org_id: uuid.UUID, start: date, end: date) -> List[date]:
    from app.services.content_attribution import _conversions

    conv, paid = _conversions(db, org_id, start, end)
    return sorted(d for cid, d in conv.items() if cid not in paid)


def _within(sorted_values: Sequence[Any], lo: Any, hi: Any) -> int:
    """Count of values v with lo <= v <= hi in an ascending list (binary search)."""
    return bisect_right(sorted_values, hi) - bisect_left(sorted_values, lo)


def _not_story():
    return or_(
        InstagramMedia.media_product_type.is_(None),
        InstagramMedia.media_product_type.notin_(_EXCLUDED_PRODUCT_TYPES),
    )


def _posts_in(
    db: Session, org_id: uuid.UUID, start: datetime, end: datetime, *, light: bool = False
) -> List[InstagramMedia]:
    """Posts in [start, end), stories left out. Transcripts (up to 50k chars each) are never
    loaded here; `light` loads only what the evidence needs."""
    opts = (
        [load_only(InstagramMedia.id, InstagramMedia.posted_at, InstagramMedia.views, InstagramMedia.reach)]
        if light
        else [defer(InstagramMedia.transcript)]
    )
    return (
        db.query(InstagramMedia)
        .options(*opts)
        .filter(
            InstagramMedia.org_id == org_id,
            InstagramMedia.posted_at >= start,
            InstagramMedia.posted_at < end,
            _not_story(),
        )
        .all()
    )


def growth_evidence(
    db: Session, org_id: uuid.UUID, posts: Sequence[InstagramMedia], *, baseline: bool = False
) -> Dict[uuid.UUID, Dict[str, Any]]:
    """Evidence for each post, keyed by InstagramMedia.id. A fixed number of queries whatever
    the number of posts. `baseline` adds the account's typical views and reach before each
    post (median over the BASELINE_DAYS before it): the Jev state needs them, the gallery
    doesn't, and they are the costly part on big accounts. Every number depends only on the post and what happened around it,
    never on the date range being viewed, so the Jev state stays the same across views."""
    dated = [p for p in posts if p.posted_at is not None]
    if not dated:
        return {}
    first = min(p.posted_at for p in dated)
    last = max(p.posted_at for p in dated)
    picks = _survey_picks(db, org_id, [p.id for p in dated])
    followers = _followers_by_day(
        db, org_id, first.date() - timedelta(days=60), last.date() + timedelta(days=FOLLOW_WINDOW_DAYS)
    )
    usual_gain = typical_gain(followers)
    conv_days = _organic_conversion_dates(db, org_id, first.date(), last.date() + timedelta(days=CLIENT_WINDOW_DAYS))
    nearby = sorted(
        (q for q in _posts_in(db, org_id, first - timedelta(days=BASELINE_DAYS if baseline else 0), last + timedelta(days=CLIENT_WINDOW_DAYS + 1), light=True) if q.posted_at),
        key=lambda q: q.posted_at,
    )
    times = [q.posted_at for q in nearby]
    now = datetime.utcnow()

    out: Dict[uuid.UUID, Dict[str, Any]] = {}
    for p in dated:
        day = p.posted_at.date()
        span_end = p.posted_at + timedelta(days=CLIENT_WINDOW_DAYS)
        views: List[int] = []
        reach: List[int] = []
        if baseline:
            # Posts in the BASELINE_DAYS before this one: a slice of the sorted list.
            prior = nearby[bisect_left(times, p.posted_at - timedelta(days=BASELINE_DAYS)) : bisect_left(times, p.posted_at)]
            views = [q.views for q in prior if q.views is not None]
            reach = [q.reach for q in prior if q.reach is not None]
        out[p.id] = {
            "survey_picks": picks.get(p.id, 0),
            "follower_gain": follower_gain(followers, day),
            "typical_follower_gain": round(usual_gain, 1) if usual_gain is not None else None,
            "organic_clients_after": _within(conv_days, day, span_end.date()),
            # Posts published from this one to the end of its client window, not counting itself.
            "other_posts_in_window": max(0, _within(times, p.posted_at, span_end) - 1),
            "client_window_complete": now >= span_end,
            "typical_views": int(median(views)) if views else None,
            "typical_reach": int(median(reach)) if reach else None,
        }
    return out


def rule_read(ev: Dict[str, Any]) -> Dict[str, Any]:
    """Rules-only growth read: named by clients in the survey, or a clear follower spike."""
    reasons: List[str] = []
    picks = int(ev.get("survey_picks") or 0)
    if picks:
        reasons.append(f"Named by {picks} client{'s' if picks != 1 else ''} in the onboarding survey")
    gain, usual = ev.get("follower_gain"), ev.get("typical_follower_gain")
    if gain is not None and gain >= SPIKE_MIN_FOLLOWERS and (usual is None or usual <= 0 or gain >= SPIKE_RATIO * usual):
        reasons.append(f"+{gain} followers in the {FOLLOW_WINDOW_DAYS} days after posting")
    return {"drove_growth": bool(reasons), "source": "rules", "reasons": reasons}


def growth_reads(
    db: Session,
    org_id: uuid.UUID,
    posts: Sequence[InstagramMedia],
    evidence: Optional[Dict[uuid.UUID, Dict[str, Any]]] = None,
) -> Dict[uuid.UUID, Dict[str, Any]]:
    """The growth read shown for each post: Jev's stored answer in mode 'on' when it was
    confident, else the rules. Never calls Jev."""
    from app.services import content_growth_jev as cgj

    ev_all = evidence if evidence is not None else growth_evidence(db, org_id, posts)
    use_jev = cgj.mode() == "on"
    out: Dict[uuid.UUID, Dict[str, Any]] = {}
    for p in posts:
        ev = ev_all.get(p.id)
        if ev is None:
            continue
        read = rule_read(ev)
        if use_jev:
            jev = cgj.stored_read(p)
            if jev is not None:
                read = {**read, **jev, "source": "jev"}
        out[p.id] = {**read, "evidence": ev}
    return out


# ----- gallery -------------------------------------------------------------------------------


def tier_size(ranked: int) -> int:
    """How many posts are top performers (and how many underperform): a fifth of the ranked
    posts, at least TIER_MIN, never more than half."""
    if ranked < 2:
        return 0
    return min(max(TIER_MIN, math.ceil(TOP_SHARE * ranked)), ranked // 2)


def _load_transcripts(db: Session, org_id: uuid.UUID, posts: List[InstagramMedia]) -> None:
    """One query for the page's transcripts (the copy button needs them), set without a lazy
    load per post."""
    if not posts:
        return
    texts = dict(
        db.query(InstagramMedia.id, InstagramMedia.transcript)
        .filter(InstagramMedia.org_id == org_id, InstagramMedia.id.in_([p.id for p in posts]))
        .all()
    )
    for p in posts:
        set_committed_value(p, "transcript", texts.get(p.id))


def build_gallery(
    db: Session,
    org_id: uuid.UUID,
    *,
    window: Optional[Tuple[datetime, datetime]] = None,
    days: int = 90,
    sort: str = "newest",
    tier: str = "all",
    offset: int = 0,
    limit: int = 24,
) -> Dict[str, Any]:
    """One page of every post in the window, with tier, rank and growth read."""
    from app.services.instagram_performance import _post_card, rank_scored_posts

    sort = sort if sort in SORTS else "newest"
    tier = tier if tier in TIERS else "all"
    if window is not None:
        start, end = window
    else:
        end = datetime.utcnow()
        start = end - timedelta(days=days)
    posts = _posts_in(db, org_id, start, end)
    scored = rank_scored_posts(posts)
    rank = {p.id: (i + 1, s) for i, (s, p) in enumerate(scored)}
    k = tier_size(len(scored))
    top_ids = {p.id for _, p in scored[:k]}
    under_ids = ({p.id for _, p in scored[len(scored) - k :]} - top_ids) if k else set()
    reads = growth_reads(db, org_id, posts)

    def transcribed(p: InstagramMedia) -> bool:
        # transcribe_media sets "ok" only with text; reading the status avoids loading transcripts.
        return p.transcript_status == "ok"

    counts = {
        "all": len(posts),
        "top": len(top_ids),
        "under": len(under_ids),
        "growth": sum(1 for r in reads.values() if r.get("drove_growth")),
        "transcribed": sum(1 for p in posts if transcribed(p)),
    }
    keep = {
        "all": lambda p: True,
        "top": lambda p: p.id in top_ids,
        "under": lambda p: p.id in under_ids,
        "growth": lambda p: bool((reads.get(p.id) or {}).get("drove_growth")),
        "transcribed": transcribed,
    }[tier]
    posts = [p for p in posts if keep(p)]

    floor = datetime.min
    if sort in ("best", "worst"):
        ranked = sorted((p for p in posts if p.id in rank), key=lambda p: rank[p.id][0], reverse=sort == "worst")
        rest = sorted((p for p in posts if p.id not in rank), key=lambda p: p.posted_at or floor, reverse=True)
        posts = ranked + rest
    else:
        posts.sort(key=lambda p: p.posted_at or floor, reverse=sort == "newest")

    page = posts[offset : offset + limit]
    _load_transcripts(db, org_id, [p for p in page if transcribed(p)])
    items = []
    for p in page:
        pos = rank.get(p.id)
        card = _post_card(p, rank_score=pos[1] if pos else None)
        card["tier"] = "top" if p.id in top_ids else "under" if p.id in under_ids else None
        card["rank"] = pos[0] if pos else None
        card["growth"] = reads.get(p.id)
        items.append(card)
    return {
        "items": items,
        "total": len(posts),
        "offset": offset,
        "limit": limit,
        "ranked": len(scored),
        "counts": counts,
        "sort": sort,
        "tier": tier,
    }

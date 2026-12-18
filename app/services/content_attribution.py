"""Content volume → organic clients.

Weekly posts and views (Instagram) next to organic new clients and their cash, plus
whether posting consistently is followed by more clients. Shown on Marketing Intel →
Organic; the roadmap reuses the weekly series.

Definitions
- Content volume: feed posts, reels and carousels published that week (stories are not
  kept by the API). Weeks start Monday in the org's timezone.
- Views: views on the posts published that week. A week is provisional until its posts'
  metrics settle (~7 days).
- Organic clients: first conversion that week (first payment, sale-closed call or close
  form), for clients not tagged paid. Same rule and scope as the Funnels dashboard
  (`collect_funnel_facts(channel="organic")`).
- New-client cash: payments from those clients in the 30 days from their conversion,
  counted in their conversion week.
- Posting target: the coach's target when given, else the org's usual pace (median of
  the weeks it posted, last 26), else a starter target for new accounts.

Everything here is association, not proof: the API and UI say "linked with".
"""
from __future__ import annotations

import math
import uuid
from datetime import date, datetime, timedelta, timezone
from statistics import median
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.models.instagram_media import InstagramMedia
from app.models.instagram_story import InstagramStory
from app.models.onboarding_survey_response import OnboardingSurveyResponse

# A new account with under HISTORY_WEEKS of posting gets the starter target.
STARTER_POSTS_PER_WEEK = 3
HISTORY_WEEKS = 4
# "Usual pace" = median of the weeks the account actually posted, over this many weeks.
# Empty weeks are left out so a posting gap doesn't drag the target down.
TARGET_LOOKBACK_WEEKS = 26
# Clients after a week are counted over the next FOLLOW_WEEKS weeks.
FOLLOW_WEEKS = 4
MAX_LAG_WEEKS = 6
# Minimums before showing the lag result: weekly pairs and organic clients.
MIN_LAG_PAIRS = 8
MIN_CLIENTS = 5
# Minimum weeks in each group (on-target / off-target) for the comparison.
MIN_GROUP_WEEKS = 3
NEW_CLIENT_CASH_DAYS = 30
# Story posts never reach this table, but keep them out if one ever does.
_EXCLUDED_PRODUCT_TYPES = ("STORY",)


def org_tz_for(db: Session, org_id: uuid.UUID):
    from app.services.date_window import org_tz

    return org_tz(db, org_id)


def monday_of(d: date) -> date:
    return d - timedelta(days=d.weekday())


def _local_date(ts: Optional[datetime], tz) -> Optional[date]:
    if ts is None:
        return None
    aware = ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts
    return aware.astimezone(tz).date()


# ----- pure maths (unit-tested) ---------------------------------------------------------


def resolve_target(
    *,
    coach_target: Optional[float],
    completed_week_posts: Sequence[int],
    weeks_since_first_post: int,
) -> Dict[str, Any]:
    """Posts-per-week target and where it came from: coach, history or starter."""
    if coach_target is not None and coach_target > 0:
        return {"posts_per_week": float(coach_target), "source": "coach"}
    active = [p for p in list(completed_week_posts)[-TARGET_LOOKBACK_WEEKS:] if p > 0]
    if weeks_since_first_post >= HISTORY_WEEKS and active:
        return {"posts_per_week": float(max(1.0, median(active))), "source": "history"}
    return {"posts_per_week": float(STARTER_POSTS_PER_WEEK), "source": "starter"}


def consistency(completed_week_posts: Sequence[int], target: float) -> Dict[str, Any]:
    """Share of completed weeks on target, and the current run of on-target weeks."""
    hits = [p >= target for p in completed_week_posts]
    streak = 0
    for h in reversed(hits):
        if not h:
            break
        streak += 1
    return {
        "weeks": len(hits),
        "weeks_on_target": sum(hits),
        "pct": round(100.0 * sum(hits) / len(hits), 1) if hits else None,
        "streak_weeks": streak,
    }


def on_vs_off_target(posts: Sequence[int], clients: Sequence[int], target: float) -> Optional[Dict[str, Any]]:
    """Average organic clients per week over the FOLLOW_WEEKS after on-target weeks vs
    off-target weeks. Only weeks with a full follow-up window count. None when either
    group is too small."""
    on: List[float] = []
    off: List[float] = []
    for i in range(len(posts)):
        follow = clients[i + 1 : i + 1 + FOLLOW_WEEKS]
        if len(follow) < FOLLOW_WEEKS:
            break
        (on if posts[i] >= target else off).append(sum(follow) / FOLLOW_WEEKS)
    if len(on) < MIN_GROUP_WEEKS or len(off) < MIN_GROUP_WEEKS:
        return None
    return {
        "follow_weeks": FOLLOW_WEEKS,
        "on_target_weeks": len(on),
        "off_target_weeks": len(off),
        "clients_per_week_after_on_target": round(sum(on) / len(on), 2),
        "clients_per_week_after_off_target": round(sum(off) / len(off), 2),
    }


def _pearson(xs: Sequence[float], ys: Sequence[float]) -> Optional[float]:
    n = len(xs)
    if n < 2:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    if sxx == 0 or syy == 0:
        return None
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / math.sqrt(sxx * syy)


def strength(r: Optional[float]) -> str:
    if r is None or r < 0.2:
        return "none"
    if r < 0.4:
        return "weak"
    if r < 0.6:
        return "moderate"
    return "strong"


def best_lag(series: Sequence[float], clients: Sequence[int]) -> Optional[Dict[str, Any]]:
    """Delay (weeks) at which `series` lines up best with later organic clients.
    None when there isn't enough data to say anything."""
    if sum(clients) < MIN_CLIENTS:
        return None
    best: Optional[Tuple[int, float]] = None
    for lag in range(0, MAX_LAG_WEEKS + 1):
        xs = list(series[: len(series) - lag]) if lag else list(series)
        ys = list(clients[lag:])
        if len(xs) < MIN_LAG_PAIRS:
            break
        r = _pearson(xs, ys)
        if r is not None and (best is None or r > best[1]):
            best = (lag, r)
    if best is None:
        return None
    return {"lag_weeks": best[0], "r": round(best[1], 2), "strength": strength(best[1])}


def ratio(n: float, d: float) -> Optional[float]:
    return round(n / d, 1) if d else None


# ----- data ------------------------------------------------------------------------------


def _weekly_posts(
    db: Session, org_id: uuid.UUID, tz, since_week: date, today: date
) -> Tuple[Dict[date, Dict[str, Any]], Optional[date]]:
    """Posts, views, reach, saves and engagement rates per org-local week from
    `since_week`, plus the first-ever post day (for the new-account check). One narrow
    column scan."""
    lo = datetime.combine(since_week - timedelta(days=1), datetime.min.time())  # tz slack
    rows = (
        db.query(
            InstagramMedia.posted_at,
            InstagramMedia.views,
            InstagramMedia.reach,
            InstagramMedia.saved,
            InstagramMedia.engagement_rate_pct,
            InstagramMedia.metrics_settled,
            InstagramMedia.media_product_type,
        )
        .filter(InstagramMedia.org_id == org_id, InstagramMedia.posted_at >= lo)
        .all()
    )
    weeks: Dict[date, Dict[str, Any]] = {}
    for posted_at, views, reach, saved, eng_rate, settled, product in rows:
        if (product or "").upper() in _EXCLUDED_PRODUCT_TYPES:
            continue
        d = _local_date(posted_at, tz)
        if d is None or d < since_week or d > today:
            continue
        w = weeks.setdefault(
            monday_of(d), {"posts": 0, "views": 0, "reach": 0, "saved": 0, "eng_rates": [], "unsettled": 0}
        )
        w["posts"] += 1
        w["views"] += int(views or 0)
        w["reach"] += int(reach or 0)
        w["saved"] += int(saved or 0)
        if eng_rate is not None:
            w["eng_rates"].append(float(eng_rate))
        if not settled:
            w["unsettled"] += 1

    first = (
        db.query(func.min(InstagramMedia.posted_at))
        .filter(InstagramMedia.org_id == org_id, InstagramMedia.posted_at.isnot(None))
        .scalar()
    )
    return weeks, _local_date(first, tz)


def _weekly_stories(db: Session, org_id: uuid.UUID, tz, since_week: date, today: date) -> Dict[date, Dict[str, int]]:
    """Story frames and their views per org-local week, from the day `since_week` on (any
    weekday; frames before it are left out). Captured stories only."""
    lo = datetime.combine(since_week - timedelta(days=1), datetime.min.time())
    weeks: Dict[date, Dict[str, int]] = {}
    for posted_at, views in db.query(InstagramStory.posted_at, InstagramStory.views).filter(
        InstagramStory.org_id == org_id, InstagramStory.posted_at >= lo
    ):
        d = _local_date(posted_at, tz)
        if d is None or d < since_week or d > today:
            continue
        w = weeks.setdefault(monday_of(d), {"stories": 0, "story_views": 0})
        w["stories"] += 1
        w["story_views"] += int(views or 0)
    return weeks


def content_data_available(db: Session, org_id: uuid.UUID) -> Dict[str, Any]:
    """Whether the org has any synced posts / captured stories, and when story capture began."""
    has_posts = (
        db.query(InstagramMedia.id)
        .filter(
            InstagramMedia.org_id == org_id,
            func.coalesce(func.upper(InstagramMedia.media_product_type), "") != "STORY",
        )
        .first()
        is not None
    )
    first_story = db.query(func.min(InstagramStory.created_at)).filter(InstagramStory.org_id == org_id).scalar()
    return {"posts": has_posts, "stories": first_story is not None, "stories_since": first_story}


def _conversions(db: Session, org_id: uuid.UUID, start: date, end: date) -> Tuple[Dict[uuid.UUID, date], Set[uuid.UUID]]:
    """Clients whose first conversion falls in [start, end], and which of them are tagged
    paid. Same conversion rule as the KPI tracker and Funnels dashboard
    (`conversion_dates_by_client`), but it reads only closed sales calls, not every
    check-in, so it stays fast on big orgs."""
    from app.models.client import Client
    from app.models.client_checkin import ClientCheckIn
    from app.services.kpi_integration_sync import conversion_dates_by_client

    closed_calls = (
        db.query(ClientCheckIn.client_id, ClientCheckIn.start_time, ClientCheckIn.is_sales_call, ClientCheckIn.sale_closed)
        .filter(
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.is_sales_call.is_(True),
            ClientCheckIn.sale_closed.is_(True),
        )
        .all()
    )
    closed = {cid: d for cid, d in conversion_dates_by_client(db, org_id, closed_calls).items() if start <= d <= end}
    paid: Set[uuid.UUID] = set()
    ids = list(closed)
    for i in range(0, len(ids), 5000):
        paid |= {
            cid
            for (cid,) in db.query(Client.id).filter(
                Client.org_id == org_id, Client.id.in_(ids[i : i + 5000]), Client.source_channel == "paid"
            )
        }
    return closed, paid


def _new_client_cash(db: Session, org_id: uuid.UUID, conv: Dict[uuid.UUID, date]) -> Dict[date, int]:
    """Payments from each client in the NEW_CLIENT_CASH_DAYS from their conversion,
    summed by conversion week. Stripe succeeded, Whop paid, manual not superseded."""
    from app.models.manual_payment import ManualPayment
    from app.models.stripe_payment import StripePayment
    from app.models.whop_payment import WhopPayment
    from app.services.kpi_integration_sync import _WHOP_PAID

    if not conv:
        return {}
    lo = datetime.combine(min(conv.values()) - timedelta(days=1), datetime.min.time())
    hi = datetime.combine(max(conv.values()) + timedelta(days=NEW_CLIENT_CASH_DAYS + 1), datetime.min.time())
    ids = list(conv)
    rows: List[Tuple[Any, Any, int]] = []
    for i in range(0, len(ids), 5000):
        chunk = ids[i : i + 5000]
        rows += db.query(StripePayment.client_id, StripePayment.created_at, StripePayment.amount_cents).filter(
            StripePayment.org_id == org_id, StripePayment.status == "succeeded", StripePayment.client_id.in_(chunk),
            StripePayment.created_at >= lo, StripePayment.created_at < hi,
        ).all()
        rows += [
            (c, t, a)
            for c, t, a, st in db.query(WhopPayment.client_id, WhopPayment.created_at, WhopPayment.amount_cents, WhopPayment.status).filter(
                WhopPayment.org_id == org_id, WhopPayment.client_id.in_(chunk),
                WhopPayment.created_at >= lo, WhopPayment.created_at < hi,
            )
            if (st or "").lower() in _WHOP_PAID
        ]
        rows += [
            (c, pd or ca_, a)
            for c, pd, ca_, a in db.query(ManualPayment.client_id, ManualPayment.payment_date, ManualPayment.created_at, ManualPayment.amount_cents).filter(
                ManualPayment.org_id == org_id, ManualPayment.superseded_at.is_(None), ManualPayment.client_id.in_(chunk),
            )
        ]
    cash: Dict[date, int] = {}
    for cid, paid_at, cents in rows:
        d0 = conv.get(cid)
        if d0 is None or paid_at is None:
            continue
        day = paid_at.date() if isinstance(paid_at, datetime) else paid_at
        if d0 <= day < d0 + timedelta(days=NEW_CLIENT_CASH_DAYS):
            cash[monday_of(d0)] = cash.get(monday_of(d0), 0) + int(cents or 0)
    return cash


def _organic_clients_and_cash(
    db: Session, org_id: uuid.UUID, start: date, end: date
) -> Tuple[Dict[date, int], Dict[date, int]]:
    """Organic new clients and their first-30-day cash, by conversion week."""
    closed, paid = _conversions(db, org_id, start, end)
    organic = {cid: d for cid, d in closed.items() if cid not in paid}
    clients: Dict[date, int] = {}
    for d in organic.values():
        clients[monday_of(d)] = clients.get(monday_of(d), 0) + 1
    return clients, _new_client_cash(db, org_id, organic)


def _survey_evidence(db: Session, org_id: uuid.UUID, start: date, end: date) -> Dict[str, Any]:
    """Post-sale onboarding survey: how long clients followed before buying, and what
    they said about the content."""
    lo = datetime.combine(start, datetime.min.time())
    hi = datetime.combine(end + timedelta(days=1), datetime.min.time())
    rows = (
        db.query(
            OnboardingSurveyResponse.started_following_date,
            OnboardingSurveyResponse.submitted_at,
            OnboardingSurveyResponse.content_contribution,
            OnboardingSurveyResponse.content_selected_ids,
        )
        .filter(
            OnboardingSurveyResponse.org_id == org_id,
            OnboardingSurveyResponse.submitted_at >= lo,
            OnboardingSurveyResponse.submitted_at < hi,
        )
        .order_by(OnboardingSurveyResponse.submitted_at.desc())
        .all()
    )
    follow_days = [
        (submitted.date() - followed).days
        for followed, submitted, _c, _s in rows
        if followed and submitted and submitted.date() >= followed
    ]
    named = [r for r in rows if (r[2] or "").strip() or r[3]]
    quotes = [(r[2] or "").strip()[:280] for r in rows if (r[2] or "").strip()][:5]
    return {
        "responses": len(rows),
        "median_days_following_before_buying": int(median(follow_days)) if follow_days else None,
        "named_content": len(named),
        "named_content_pct": round(100.0 * len(named) / len(rows), 1) if rows else None,
        "quotes": quotes,
    }


MIN_WINDOW_DAYS = 28
MAX_WINDOW_DAYS = 730


def build_content_attribution(
    db: Session,
    org_id: uuid.UUID,
    *,
    days: int = 180,
    today: Optional[date] = None,
    coach_posts_per_week: Optional[float] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
) -> Dict[str, Any]:
    """Trailing `days` to today, or the shared date-range filter's inclusive org-local
    `start_date`..`end_date` (start None = all history, capped at MAX_WINDOW_DAYS).
    Windows shorter than MIN_WINDOW_DAYS reach back so the weekly analysis has weeks."""
    from app.services.date_window import org_tz

    tz = org_tz(db, org_id)
    real_today = today or datetime.now(timezone.utc).astimezone(tz).date()
    if end_date is not None:
        today = min(end_date, real_today)
        first = start_date
        if first is None:  # all time: from the first post, at most MAX_WINDOW_DAYS back
            from app.services.instagram_performance import first_post_date

            fp = first_post_date(db, org_id)
            first = max(date.fromisoformat(fp), today - timedelta(days=MAX_WINDOW_DAYS - 1)) if fp else today
        days = max(MIN_WINDOW_DAYS, min(MAX_WINDOW_DAYS, (today - first).days + 1))
    else:
        today = real_today
    start_week = monday_of(today - timedelta(days=days - 1))
    current_week = monday_of(today)
    live_week = monday_of(real_today)
    history_from = min(start_week, current_week - timedelta(weeks=TARGET_LOOKBACK_WEEKS))

    post_weeks, first_post = _weekly_posts(db, org_id, tz, history_from, today)
    clients, cash = _organic_clients_and_cash(db, org_id, start_week, today)

    weeks: List[Dict[str, Any]] = []
    wk = start_week
    while wk <= current_week:
        p = post_weeks.get(wk, {})
        weeks.append(
            {
                "week_start": wk,
                "posts": p.get("posts", 0),
                "views": p.get("views", 0),
                "reach": p.get("reach", 0),
                "saved": p.get("saved", 0),
                # Median per-post engagement rate that week; None with no rated posts.
                "engagement_rate_pct": round(median(p["eng_rates"]), 2) if p.get("eng_rates") else None,
                "organic_clients": clients.get(wk, 0),
                "new_client_cash_cents": cash.get(wk, 0),
                "in_progress": wk == live_week,
                # Views still climbing on recent posts.
                "provisional": wk == live_week or p.get("unsettled", 0) > 0,
            }
        )
        wk += timedelta(weeks=1)

    # Completed weeks since the first post: the target and consistency ignore the time
    # before an account started posting, so new businesses aren't scored on empty weeks.
    first_week = monday_of(first_post) if first_post else None
    weeks_since_first = ((current_week - first_week).days // 7) if first_week else 0
    hist: List[int] = []
    if first_week:
        wk = max(first_week, history_from)
        while wk < current_week:
            hist.append(post_weeks.get(wk, {}).get("posts", 0))
            wk += timedelta(weeks=1)
    target = resolve_target(
        coach_target=coach_posts_per_week, completed_week_posts=hist, weeks_since_first_post=weeks_since_first
    )

    done = [w for w in weeks if not w["in_progress"] and (first_week is None or w["week_start"] >= first_week)]
    posts_s = [w["posts"] for w in done]
    views_s = [float(w["views"]) for w in done]
    clients_s = [w["organic_clients"] for w in done]

    tot_posts = sum(w["posts"] for w in weeks)
    tot_views = sum(w["views"] for w in weeks)
    tot_clients = sum(w["organic_clients"] for w in weeks)
    tot_cash = sum(w["new_client_cash_cents"] for w in weeks)
    return {
        "window": {"start": start_week, "end": today, "days": days},
        "target": target,
        "first_post_date": first_post,
        "weeks": weeks,
        "totals": {
            "posts": tot_posts,
            "views": tot_views,
            "organic_clients": tot_clients,
            "new_client_cash_cents": tot_cash,
            "posts_per_client": ratio(tot_posts, tot_clients),
            "views_per_client": ratio(tot_views, tot_clients),
            "cash_per_1k_views_cents": int(round(tot_cash * 1000 / tot_views)) if tot_views else None,
        },
        "consistency": consistency(posts_s, target["posts_per_week"]),
        "on_vs_off_target": on_vs_off_target(posts_s, clients_s, target["posts_per_week"]),
        "lag": {
            "posts": best_lag([float(x) for x in posts_s], clients_s),
            "views": best_lag(views_s, clients_s),
            "min_weeks": MIN_LAG_PAIRS,
            "min_clients": MIN_CLIENTS,
        },
        "survey": _survey_evidence(db, org_id, start_week, today),
    }


def mark_kpi_content_posted(db: Session, org_id: uuid.UUID, *, days: int = 35) -> int:
    """Tick KPI `content_posted` on org-local days with an Instagram post, so the daily
    tracker and its bottleneck flag no longer depend on someone ticking it by hand.
    Only ever sets True: a manual tick stays, and nothing is cleared. Writes the org-total
    row (rep_user_id NULL). Returns how many days changed. Caller commits."""
    from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
    from app.services.date_window import org_tz

    tz = org_tz(db, org_id)
    today = datetime.now(timezone.utc).astimezone(tz).date()
    since = today - timedelta(days=days)
    lo = datetime.combine(since - timedelta(days=1), datetime.min.time())
    posted_days = set()
    for posted_at, product in db.query(InstagramMedia.posted_at, InstagramMedia.media_product_type).filter(
        InstagramMedia.org_id == org_id, InstagramMedia.posted_at >= lo
    ):
        if (product or "").upper() in _EXCLUDED_PRODUCT_TYPES:
            continue
        d = _local_date(posted_at, tz)
        if d is not None and since <= d <= today:
            posted_days.add(d)
    if not posted_days:
        return 0
    rows = {
        r.entry_date: r
        for r in db.query(OrgKpiDailyEntry).filter(
            OrgKpiDailyEntry.org_id == org_id,
            OrgKpiDailyEntry.rep_user_id.is_(None),
            OrgKpiDailyEntry.entry_date.in_(posted_days),
        )
    }
    changed = 0
    for d in sorted(posted_days):
        row = rows.get(d)
        if row is None:
            db.add(OrgKpiDailyEntry(org_id=org_id, entry_date=d, content_posted=True))
            changed += 1
        elif row.content_posted is not True:
            row.content_posted = True
            row.updated_at = datetime.utcnow()
            changed += 1
    return changed


# ----- roadmap content model -------------------------------------------------------------

HISTORY_DAYS = 180
# The org's own ratios need at least one organic client; under this many they are shown
# as an early estimate (low_sample).
MIN_HISTORY_CLIENTS = 5
_RATE_CACHE_TTL_SEC = 600
_rate_cache: Dict[Tuple[str, date], Tuple[float, Dict[str, Any]]] = {}


def content_rates_from_history(db: Session, org_id: uuid.UUID, today: date) -> Dict[str, Any]:
    """The org's own content per organic client and organic share of new clients.

    Posts and post views: the last HISTORY_DAYS. Stories and story views: from when story
    capture began (at most HISTORY_DAYS back), over the organic clients of that same span,
    so a short capture history isn't divided by six months of clients. viewsPerClient is
    post views plus story views per client. A rate is None when the org has none of that
    content or no organic clients; `available` says which content the org has at all.
    Cached per org and day for a few minutes: the roadmap reads it on every week switch."""
    import time

    key = (str(org_id), today)
    hit = _rate_cache.get(key)
    if hit and time.monotonic() - hit[0] < _RATE_CACHE_TTL_SEC:
        return hit[1]

    from app.services.date_window import org_tz

    tz = org_tz(db, org_id)
    start = today - timedelta(days=HISTORY_DAYS - 1)
    available = content_data_available(db, org_id)
    weeks, _first = _weekly_posts(db, org_id, tz, start, today)
    posts = sum(w["posts"] for w in weeks.values())
    views = sum(w["views"] for w in weeks.values())

    closed, paid = _conversions(db, org_id, start, today)
    total = len(closed)
    organic_dates = [d for cid, d in closed.items() if cid not in paid]
    organic = len(organic_dates)

    story_start = start
    if available["stories_since"] is not None:
        story_start = max(start, _local_date(available["stories_since"], tz) or start)
    # From story_start itself, not its Monday: the clients below are counted from that day.
    story_weeks = _weekly_stories(db, org_id, tz, story_start, today) if available["stories"] else {}
    stories = sum(w["stories"] for w in story_weeks.values())
    story_views = sum(w["story_views"] for w in story_weeks.values())
    story_organic = sum(1 for d in organic_dates if d >= story_start)

    def per(n: float, clients: int, digits: int = 1) -> Optional[float]:
        return round(n / clients, digits) if clients and n else None

    post_vpc = per(views, organic, 0)
    story_vpc = per(story_views, story_organic, 0)
    out: Dict[str, Any] = {
        "window_days": HISTORY_DAYS,
        "available": {"posts": available["posts"], "stories": available["stories"]},
        "posts": posts,
        "views": views,
        "stories": stories,
        "story_views": story_views,
        "stories_since": story_start if available["stories"] else None,
        "clients": total,
        "organic_clients": organic,
        "story_organic_clients": story_organic,
        "low_sample": 0 < organic < MIN_HISTORY_CLIENTS,
        # Story rates are measured only since capture began, over far fewer clients.
        "story_low_sample": bool(stories) and 0 < story_organic < MIN_HISTORY_CLIENTS,
        # Whether viewsPerClient includes story views: views actuals must match.
        "views_include_stories": story_vpc is not None,
        "organicPct": round(100.0 * organic / total, 1) if total and organic else None,
        "postsPerClient": per(posts, organic),
        "storiesPerClient": per(stories, story_organic),
        "viewsPerClient": float((post_vpc or 0) + (story_vpc or 0)) if (post_vpc or story_vpc) else None,
    }
    now = time.monotonic()
    # Drop expired entries so the cache stays bounded by the orgs active in the last TTL.
    for k in [k for k, (ts, _v) in _rate_cache.items() if now - ts >= _RATE_CACHE_TTL_SEC]:
        _rate_cache.pop(k, None)
    _rate_cache[key] = (now, out)
    return out


def views_basis(resolved: Dict[str, Any], history: Dict[str, Any]) -> str:
    """What the views target counts, so the views actuals count the same: "posts_and_stories"
    or "posts". A coach-set views rate is a posts + stories number (that is how the roadmap
    labels it); a history rate includes stories only once story views per client could be
    measured."""
    source = (resolved.get("sources") or {}).get("viewsPerClient")
    if not (history.get("available") or {}).get("stories"):
        return "posts"
    if source == "coach":
        return "posts_and_stories"
    if source == "history":
        return "posts_and_stories" if history.get("views_include_stories") else "posts"
    # No views target at all (none / no_data): actuals still show everything the org posted.
    return "posts_and_stories"


def resolve_content_rates(coach: Dict[str, float], history: Dict[str, Any]) -> Dict[str, Any]:
    """Each content rate from the coach, else the org's history, else the starter estimate,
    with where each came from."""
    from app.services.client_roadmap import CONTENT_RATE_KEYS, STARTER_CONTENT_RATES

    rates: Dict[str, float] = {}
    sources: Dict[str, str] = {}
    available = history.get("available") or {}
    # Content the org has none of gets no rate, even one the coach set: no expected numbers.
    has = {
        "postsPerClient": available.get("posts", False),
        "storiesPerClient": available.get("stories", False),
        "viewsPerClient": available.get("posts", False) or available.get("stories", False),
    }
    for k in CONTENT_RATE_KEYS:
        if not has.get(k, True):
            sources[k] = "no_data"
        elif coach.get(k):
            rates[k], sources[k] = float(coach[k]), "coach"
        elif history.get(k):
            rates[k], sources[k] = float(history[k]), "history"
        elif k in STARTER_CONTENT_RATES:
            rates[k], sources[k] = float(STARTER_CONTENT_RATES[k]), "starter"
        else:
            sources[k] = "none"  # has the content, but no organic client yet to measure by
    return {"rates": rates, "sources": sources}

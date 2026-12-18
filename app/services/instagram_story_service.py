"""Instagram stories: capture while live, then report sequences for Organic > Stories.

Meta lists a story and serves its insights only for 24 hours after it is posted, so
`capture_stories_for_org` runs on every hourly Instagram sync pass and on manual syncs:
it lists the live stories, re-reads their insights and keeps the latest values.

Reporting groups frames into sequences (frames posted within SEQUENCE_GAP_HOURS of the
one before) and gives two rates per sequence:
  - tap-forward rate (the Stories "CTR"): forward taps to the next frame over views,
    across every frame but the last (a forward tap on the last frame leaves the sequence);
  - reply rate (opt-ins): story replies over the first frame's reach.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy.orm import Session

from app.models.instagram_story import InstagramStory
from app.services import instagram_organic_source as organic
from app.services.composio_client import ComposioToolError

logger = logging.getLogger(__name__)

# A live story's insights are re-read at most every REFRESH_MIN_MINUTES. In its last
# FINAL_WINDOW_MINUTES (stories expire STORY_LIFETIME_HOURS after posting, and their
# insights with them) every pass re-reads it once FINAL_REFRESH_MIN_MINUTES have gone by,
# so the stored numbers end within one worker pass (15 min) of the final ones.
REFRESH_MIN_MINUTES = 55
STORY_LIFETIME_HOURS = 24
FINAL_WINDOW_MINUTES = 75
FINAL_REFRESH_MIN_MINUTES = 10
SEQUENCE_GAP_HOURS = 3

STORY_METRICS = ["views", "reach", "replies", "shares", "follows", "profile_visits", "total_interactions"]
# When the whole set is refused (Meta errors on any value under 5), read these one by one.
STORY_CORE_METRICS = ["views", "reach", "replies"]
NAV_BREAKDOWN = "story_navigation_action_type"
NAV_COLUMNS = {
    "tap_forward": "nav_tap_forward",
    "tap_back": "nav_tap_back",
    "tap_exit": "nav_tap_exit",
    "swipe_forward": "nav_swipe_forward",
}


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _parse_ts(raw: Any) -> Optional[datetime]:
    if not raw:
        return None
    try:
        s = str(raw).replace("Z", "+00:00")
        # Meta sends 2026-12-17T10:00:00+0000; fromisoformat needs +00:00.
        if len(s) >= 5 and s[-5] in "+-" and s[-3] != ":":
            s = s[:-2] + ":" + s[-2:]
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    except (TypeError, ValueError):
        return None


def _rows(data: Any) -> List[Dict[str, Any]]:
    if isinstance(data, dict):
        for key in ("data", "items", "results"):
            v = data.get(key)
            if isinstance(v, list):
                return [x for x in v if isinstance(x, dict)]
            if isinstance(v, dict):
                inner = _rows(v)
                if inner:
                    return inner
    if isinstance(data, list):
        return [x for x in data if isinstance(x, dict)]
    return []


def _int(v: Any) -> Optional[int]:
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def parse_navigation(data: Any) -> Dict[str, int]:
    """{tap_forward: n, ...} from a navigation insights response with the action breakdown."""
    out: Dict[str, int] = {}
    for row in _rows(data):
        if str(row.get("name") or "") != "navigation":
            continue
        tv = row.get("total_value") if isinstance(row.get("total_value"), dict) else {}
        for bd in tv.get("breakdowns") or []:
            if not isinstance(bd, dict):
                continue
            for res in bd.get("results") or []:
                if not isinstance(res, dict):
                    continue
                dims = res.get("dimension_values") or []
                key = str(dims[0]).strip().lower() if dims else ""
                val = _int(res.get("value"))
                if key in NAV_COLUMNS and val is not None:
                    out[key] = val
    return out


def _fetch_metrics(db: Session, org_id: uuid.UUID, media_id: str) -> Tuple[Dict[str, float], str, Optional[str]]:
    from app.services.instagram_sync_service import _insight_map

    try:
        data = organic.execute(
            db, org_id, "INSTAGRAM_GET_IG_MEDIA_INSIGHTS", {"ig_media_id": media_id, "metric": STORY_METRICS}
        )
        return _insight_map(data), "ok", None
    except organic.InstagramRateLimited:
        raise
    except ComposioToolError as e:
        first_err = str(e)[:500]
    got: Dict[str, float] = {}
    for m in STORY_CORE_METRICS:
        try:
            data = organic.execute(
                db, org_id, "INSTAGRAM_GET_IG_MEDIA_INSIGHTS", {"ig_media_id": media_id, "metric": [m]}
            )
            got.update(_insight_map(data))
        except organic.InstagramRateLimited:
            raise
        except ComposioToolError:
            continue  # usually "not enough viewers" for this metric
    return got, ("partial" if got else "unavailable"), first_err


def _fetch_navigation(db: Session, org_id: uuid.UUID, media_id: str) -> Dict[str, int]:
    try:
        data = organic.execute(
            db,
            org_id,
            "INSTAGRAM_GET_IG_MEDIA_INSIGHTS",
            {"ig_media_id": media_id, "metric": ["navigation"], "breakdown": NAV_BREAKDOWN},
        )
    except organic.InstagramRateLimited:
        raise
    except ComposioToolError as e:
        logger.info("instagram story navigation unavailable media=%s: %s", media_id, e)
        return {}
    return parse_navigation(data)


def refresh_due(row: InstagramStory, now: datetime) -> bool:
    """Whether a live story's insights should be read on this pass."""
    if row.insights_at is None:
        return True
    since = now - row.insights_at
    if row.posted_at is not None:
        expires = row.posted_at + timedelta(hours=STORY_LIFETIME_HOURS)
        if expires - now <= timedelta(minutes=FINAL_WINDOW_MINUTES):
            return since >= timedelta(minutes=FINAL_REFRESH_MIN_MINUTES)
    return since >= timedelta(minutes=REFRESH_MIN_MINUTES)


def capture_stories_for_org(db: Session, org_id: uuid.UUID) -> Dict[str, Any]:
    """List live stories and refresh their insights. Commits. Swallows Composio tool errors."""
    try:
        listed = _rows(organic.execute(db, org_id, "INSTAGRAM_GET_IG_USER_STORIES", {"ig_user_id": "me"}))
    except organic.InstagramRateLimited:
        return {"listed": 0, "refreshed": 0, "throttled": True}
    except ComposioToolError as e:
        logger.info("instagram stories list unavailable org=%s: %s", org_id, e)
        return {"listed": 0, "refreshed": 0, "error": str(e)[:200]}

    ids = [str(i.get("id")) for i in listed if i.get("id")]
    existing = {
        s.ig_media_id: s
        for s in db.query(InstagramStory).filter(
            InstagramStory.org_id == org_id, InstagramStory.ig_media_id.in_(ids)
        )
    } if ids else {}
    now = _utcnow()
    refreshed = 0
    for item in listed:
        mid = str(item.get("id") or "").strip()
        if not mid:
            continue
        row = existing.get(mid)
        if row is None:
            row = InstagramStory(org_id=org_id, ig_media_id=mid, insights_status="pending")
            db.add(row)
            existing[mid] = row
        row.permalink = item.get("permalink") or row.permalink
        row.media_type = item.get("media_type") or row.media_type
        row.posted_at = _parse_ts(item.get("timestamp")) or row.posted_at
        thumb = item.get("thumbnail_url") or (item.get("media_url") if item.get("media_type") == "IMAGE" else None)
        if thumb:
            row.thumbnail_url = str(thumb)[:4000]
        if not refresh_due(row, now):
            continue
        try:
            metrics, status, err = _fetch_metrics(db, org_id, mid)
            nav = _fetch_navigation(db, org_id, mid)
        except organic.InstagramRateLimited:
            break
        for col in STORY_METRICS:
            if col in metrics:
                setattr(row, col, int(metrics[col]))
        for key, col in NAV_COLUMNS.items():
            if key in nav:
                setattr(row, col, nav[key])
        # A later read that degrades keeps the earlier "ok" (its stored values stay).
        if not (row.insights_status == "ok" and status != "ok"):
            row.insights_status = status
        row.insights_error = err
        row.insights_at = now
        refreshed += 1
    db.commit()
    return {"listed": len(listed), "refreshed": refreshed}


# ---------------------------------------------------------------- reporting


def _rate(num: Optional[float], den: Optional[float]) -> Optional[float]:
    if num is None or not den:
        return None
    return round(100.0 * num / den, 1)


def _iso(dt: Optional[datetime]) -> Optional[str]:
    return dt.isoformat() + "Z" if dt else None


def _frame_payload(s: InstagramStory) -> Dict[str, Any]:
    return {
        "id": s.ig_media_id,
        "posted_at": _iso(s.posted_at),
        "permalink": s.permalink,
        "media_type": s.media_type,
        "thumbnail_url": s.thumbnail_url,
        "views": s.views,
        "reach": s.reach,
        "replies": s.replies,
        "tap_forward": s.nav_tap_forward,
        "tap_back": s.nav_tap_back,
        "exits": s.nav_tap_exit,
        "swipe_forward": s.nav_swipe_forward,
        "tap_forward_rate": _rate(s.nav_tap_forward, s.views),
        "insights_status": s.insights_status,
    }


def group_sequences(stories: List[InstagramStory]) -> List[List[InstagramStory]]:
    ordered = sorted((s for s in stories if s.posted_at), key=lambda s: s.posted_at)
    seqs: List[List[InstagramStory]] = []
    gap = timedelta(hours=SEQUENCE_GAP_HOURS)
    for s in ordered:
        if seqs and s.posted_at - seqs[-1][-1].posted_at <= gap:
            seqs[-1].append(s)
        else:
            seqs.append([s])
    return seqs


def _sequence_totals(frames: List[InstagramStory]) -> Dict[str, Any]:
    first = frames[0]
    fwd = [f for f in frames[:-1] if f.nav_tap_forward is not None and f.views]
    ctr_num = sum(f.nav_tap_forward for f in fwd) if fwd else None
    ctr_den = sum(f.views for f in fwd) if fwd else None
    known = [f.replies for f in frames if f.replies is not None]
    replies = sum(known) if known else None
    audience = first.reach or first.views
    return {
        "frames": len(frames),
        "first_frame_views": first.views,
        "first_frame_reach": first.reach,
        "last_frame_views": frames[-1].views,
        "replies": replies,
        "reply_rate": _rate(replies, audience),
        "tap_forward_rate": _rate(ctr_num, ctr_den),
        "_ctr_num": ctr_num,
        "_ctr_den": ctr_den,
        "_audience": audience,
    }


def _summary(seqs: List[List[InstagramStory]]) -> Dict[str, Any]:
    totals = [_sequence_totals(f) for f in seqs]
    ctr = [t for t in totals if t["_ctr_den"]]
    rep = [t for t in totals if t["replies"] is not None and t["_audience"]]
    return {
        "sequences": len(seqs),
        "frames": sum(len(f) for f in seqs),
        "views": sum((s.views or 0) for f in seqs for s in f),
        "replies": sum(t["replies"] for t in rep) if rep else None,
        "tap_forward_rate": _rate(sum(t["_ctr_num"] for t in ctr), sum(t["_ctr_den"] for t in ctr)) if ctr else None,
        "reply_rate": _rate(sum(t["replies"] for t in rep), sum(t["_audience"] for t in rep)) if rep else None,
    }


def _in_window(db: Session, org_id: uuid.UUID, window: Tuple[datetime, datetime]) -> List[InstagramStory]:
    start, end = window
    return (
        db.query(InstagramStory)
        .filter(
            InstagramStory.org_id == org_id,
            InstagramStory.posted_at >= start,
            InstagramStory.posted_at < end,
        )
        .all()
    )


def build_story_report(
    db: Session,
    org_id: uuid.UUID,
    *,
    window: Tuple[datetime, datetime],
    compare_window: Optional[Tuple[datetime, datetime]] = None,
) -> Dict[str, Any]:
    seqs = group_sequences(_in_window(db, org_id, window))
    sequences = []
    for frames in reversed(seqs):  # newest first
        t = _sequence_totals(frames)
        sequences.append(
            {
                "started_at": _iso(frames[0].posted_at),
                "ended_at": _iso(frames[-1].posted_at),
                **{k: v for k, v in t.items() if not k.startswith("_")},
                "frame_list": [_frame_payload(s) for s in frames],
            }
        )
    previous = None
    if compare_window is not None:
        previous = _summary(group_sequences(_in_window(db, org_id, compare_window)))
    first_captured = (
        db.query(InstagramStory.created_at)
        .filter(InstagramStory.org_id == org_id)
        .order_by(InstagramStory.created_at.asc())
        .limit(1)
        .scalar()
    )
    return {
        "summary": _summary(seqs),
        "previous": previous,
        "sequences": sequences,
        "sequence_gap_hours": SEQUENCE_GAP_HOURS,
        "capturing_since": _iso(first_captured),
    }


# ---------------------------------------------------------------- stories -> clients


def build_story_attribution(
    db: Session,
    org_id: uuid.UUID,
    *,
    start_date=None,
    end_date=None,
    today=None,
) -> Dict[str, Any]:
    """Weekly stories posted, story views and replies next to new organic clients, with
    the same lag correlation as Content -> clients (content_attribution). Weeks before
    story capture began are shown but left out of the correlation: they have no data,
    not zero stories."""
    from datetime import date as _date

    from app.services import content_attribution as ca
    from app.services.date_window import org_tz

    tz = org_tz(db, org_id)
    real_today = today or datetime.now(timezone.utc).astimezone(tz).date()
    end = min(end_date, real_today) if end_date else real_today
    first_captured = (
        db.query(InstagramStory.created_at)
        .filter(InstagramStory.org_id == org_id)
        .order_by(InstagramStory.created_at.asc())
        .limit(1)
        .scalar()
    )
    captured_from = ca._local_date(first_captured, tz) if first_captured else None
    if start_date is None:
        start_date = captured_from or end
    days = max(ca.MIN_WINDOW_DAYS, min(ca.MAX_WINDOW_DAYS, (end - start_date).days + 1))
    start_week = ca.monday_of(end - timedelta(days=days - 1))
    current_week = ca.monday_of(end)
    live_week = ca.monday_of(real_today)

    lo = datetime.combine(start_week - timedelta(days=1), datetime.min.time())
    rows = (
        db.query(InstagramStory.posted_at, InstagramStory.views, InstagramStory.replies)
        .filter(InstagramStory.org_id == org_id, InstagramStory.posted_at >= lo)
        .all()
    )
    by_week: Dict[_date, Dict[str, int]] = {}
    for posted_at, views, replies in rows:
        d = ca._local_date(posted_at, tz)
        if d is None or d < start_week or d > end:
            continue
        w = by_week.setdefault(ca.monday_of(d), {"stories": 0, "views": 0, "replies": 0, "replies_unknown": 0})
        w["stories"] += 1
        w["views"] += int(views or 0)
        # Meta withholds values under 5: an unread reply count is unknown, not zero.
        if replies is None:
            w["replies_unknown"] += 1
        else:
            w["replies"] += int(replies)
    clients, cash = ca._organic_clients_and_cash(db, org_id, start_week, end)

    capture_week = ca.monday_of(captured_from) if captured_from else None
    # Capture usually begins mid-week: that week holds only part of its stories, so it is
    # shown but kept out of the correlation like the weeks before it.
    partial_week = capture_week if captured_from and captured_from != capture_week else None
    weeks: List[Dict[str, Any]] = []
    wk = start_week
    while wk <= current_week:
        s = by_week.get(wk, {})
        weeks.append(
            {
                "week_start": wk,
                "stories": s.get("stories", 0),
                "story_views": s.get("views", 0),
                # Replies read from Meta; frames whose replies Meta withheld are counted in
                # story_replies_unknown, so the true number is at least story_replies.
                "story_replies": s.get("replies", 0),
                "story_replies_unknown": s.get("replies_unknown", 0),
                "organic_clients": clients.get(wk, 0),
                "new_client_cash_cents": cash.get(wk, 0),
                "in_progress": wk == live_week,
                # Stories were not being captured yet: no data, not zero stories.
                "before_capture": capture_week is None or wk < capture_week,
                "partial_capture": wk == partial_week,
            }
        )
        wk += timedelta(weeks=1)

    done = [w for w in weeks if not w["in_progress"] and not w["before_capture"] and not w["partial_capture"]]
    clients_s = [w["organic_clients"] for w in done]
    measured = [w for w in weeks if not w["before_capture"]]
    tot_stories = sum(w["stories"] for w in measured)
    tot_views = sum(w["story_views"] for w in measured)
    tot_replies = sum(w["story_replies"] for w in measured)
    tot_replies_unknown = sum(w["story_replies_unknown"] for w in measured)
    tot_clients = sum(w["organic_clients"] for w in measured)
    # A reply series with withheld weeks would read low weeks as zero: only correlate it
    # when every measured week's replies are fully known.
    replies_known = all(w["story_replies_unknown"] == 0 for w in done)
    return {
        "window": {"start": start_week, "end": end, "days": days},
        "capturing_since": captured_from,
        "weeks": weeks,
        "totals": {
            "stories": tot_stories,
            "story_views": tot_views,
            "story_replies": tot_replies,
            "story_replies_unknown": tot_replies_unknown,
            "organic_clients": tot_clients,
            "new_client_cash_cents": sum(w["new_client_cash_cents"] for w in measured),
            "stories_per_client": ca.ratio(tot_stories, tot_clients),
            "story_views_per_client": ca.ratio(tot_views, tot_clients),
        },
        "lag": {
            "stories": ca.best_lag([float(w["stories"]) for w in done], clients_s),
            "story_views": ca.best_lag([float(w["story_views"]) for w in done], clients_s),
            "story_replies": (
                ca.best_lag([float(w["story_replies"]) for w in done], clients_s) if replies_known else None
            ),
            "story_replies_withheld": not replies_known,
            "min_weeks": ca.MIN_LAG_PAIRS,
            "min_clients": ca.MIN_CLIENTS,
            "weeks_measured": len(done),
        },
    }

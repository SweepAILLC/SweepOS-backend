"""
Jev (TypeSafe) read of whether an Instagram post contributed to business growth.

The rules in content_growth.rule_read only see two signals: clients naming the post in the
onboarding survey, and a follower spike after it. Jev reads the post itself (transcript and
caption) next to every number we have about what followed it: its views and reach against
the account's typical post, follower gain against the typical gain, survey picks, and organic
clients who bought in the 14 days after (with how many other posts shared that span). It
answers two typed questions:

- contributed: noul, P(the post contributed to growth: followers, leads or paying clients)
- role: choice, the kind of growth it drove (audience / sales / none)

Decision: drove growth when contributed >= 0.5 at confidence >= 0.6 (LLM.md rule); below
that, no Jev decision and the rules decide.

Mode flag JEV_CONTENT_GROWTH_MODE, like every Jev feature:
- off: nothing is sent (default)
- shadow: the worker asks Jev and records its decision in jev_shadow_results next to the
  rule-based one; the gallery keeps showing the rules
- on: the gallery's "Drove growth" badge and the Messaging Matrix's growth count follow Jev

Only the worker pass calls Jev, and only for transcribed posts at least SETTLE_DAYS old.
Answers are cached on instagram_media.meta keyed by a hash of the state, so a post is re-sent
only when what we know about it changes. Reads use the last stored answer and never call Jev.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from sqlalchemy.orm import Session

from app.services.jev_feature import JevFeature

LOG = logging.getLogger(__name__)

FEATURE = "content_growth"
QUESTION_SET_VERSION = "content-growth-v1"
MODE_SETTING = "JEV_CONTENT_GROWTH_MODE"
META_CACHE_KEY = "content_growth_jev"
KIT = JevFeature(FEATURE, QUESTION_SET_VERSION, MODE_SETTING, META_CACHE_KEY)
MIN_CONFIDENCE = 0.6
SETTLE_DAYS = 7  # metrics settle in about a week; asking earlier reads half the story
LOOKBACK_DAYS = 180  # same organic window as the Messaging Matrix
TRANSCRIPT_CHARS = 6000
CAPTION_CHARS = 1500
WORKER_BATCH = 200  # Jev asks per pass
MAX_CHECKS_PER_PASS = 2000  # posts whose state is rebuilt per pass, across all orgs
RECHECK_DAYS = 7  # a post whose state didn't change is looked at again after this

ROLES = {
    "audience": "It grew the audience: clearly more followers or reach than the account's usual post",
    "sales": "It moved people toward buying: clients named it, or organic sales followed it",
    "none": "No sign it grew followers, leads or sales",
}


def questions() -> Dict[str, Dict[str, Any]]:
    from app.services.typesafe_client import choice, noul

    return {
        "contributed": noul(
            "Did this Instagram post contribute to the coaching business growing: new followers, "
            "new leads or new paying clients? Judge from the numbers about what followed the post, "
            "and from whether the content gives a buyer a reason to follow or reach out. Sales that "
            "followed many other posts too are weak evidence on their own.",
            true="Clients named it, or it clearly beat the account's usual reach or follower gain "
            "with content that speaks to buyers",
            false="Its numbers are at or below the account's usual, and nothing ties it to followers, "
            "leads or clients",
        ),
        "role": choice("What kind of growth did this post mainly drive?", ROLES),
    }


def mode() -> str:
    return KIT.mode()


def _num(v: Any) -> str:
    return "not tracked" if v is None else f"{v:,}" if isinstance(v, int) else str(v)


def build_state(post: Any, ev: Dict[str, Any]) -> str:
    """The post (transcript, caption, metrics) and its growth evidence. No names or handles."""
    transcript = (getattr(post, "transcript", None) or "").strip()
    if not transcript:
        return ""
    posted = post.posted_at.date().isoformat() if getattr(post, "posted_at", None) else "unknown date"
    kind = (getattr(post, "format_bucket", None) or getattr(post, "media_type", None) or "post").lower()
    lines: List[str] = [f"Instagram {kind} published {posted}.", "", "TRANSCRIPT:", transcript[:TRANSCRIPT_CHARS]]
    caption = (getattr(post, "caption", None) or "").strip()
    if caption:
        lines += ["", "CAPTION:", caption[:CAPTION_CHARS]]
    lines += [
        "",
        "PERFORMANCE:",
        f"- Views: {_num(post.views)} (account's typical post in the 90 days before: {_num(ev.get('typical_views'))})",
        f"- Reach: {_num(post.reach)} (typical: {_num(ev.get('typical_reach'))})",
        f"- Saves {_num(post.saved)}, shares {_num(post.shares)}, comments {_num(post.comments)}, likes {_num(post.likes)}",
        "",
        "WHAT FOLLOWED:",
        f"- Clients who named this post in their post-purchase onboarding survey: {ev.get('survey_picks', 0)}",
        f"- Followers gained in the 3 days after posting: {_num(ev.get('follower_gain'))} "
        f"(account's typical 3-day gain: {_num(ev.get('typical_follower_gain'))})",
        f"- Organic clients whose first purchase came within 14 days after: {ev.get('organic_clients_after', 0)} "
        f"(other posts published in those 14 days: {ev.get('other_posts_in_window', 0)})",
    ]
    if not ev.get("client_window_complete"):
        lines.append("- The 14 days after this post are not over yet.")
    return "\n".join(lines)


def decision_from_answers(answers: Dict[str, Any]) -> Optional[bool]:
    """Jev answers → drove growth, or None when Jev isn't confident enough to decide."""
    a = answers.get("contributed") or {}
    if a.get("value") is None or float(a.get("confidence") or 0) < MIN_CONFIDENCE:
        return None
    return float(a["value"]) >= 0.5


def stored_read(post: Any) -> Optional[Dict[str, Any]]:
    """Last stored Jev read for the post, or None when there is none or it wasn't confident.
    Never calls Jev; the worker keeps it current."""
    meta = post.meta if isinstance(getattr(post, "meta", None), dict) else {}
    hit = meta.get(META_CACHE_KEY)
    answers = hit.get("answers") if isinstance(hit, dict) else None
    if not isinstance(answers, dict):
        return None
    decision = decision_from_answers(answers)
    if decision is None:
        return None
    role = (answers.get("role") or {}).get("value")
    return {
        "drove_growth": decision,
        "probability": round(float(answers["contributed"]["value"]), 3),
        "role": role if role in ROLES else None,
    }


def refresh_post(db: Optional[Session], post: Any, ev: Dict[str, Any], *, rule_decision: bool) -> bool:
    """Worker: ask Jev when the post's state changed since the last ask. True when Jev
    answered. Never raises."""
    current = mode()
    if current == "off":
        return False
    state = build_state(post, ev)
    if not state:
        return False
    state_hash = KIT.state_hash(state)
    if KIT.cached(post, state_hash) is not None:
        mark_checked(post)
        return False
    if current == "shadow" and not KIT.shadow_sampled():
        return False
    from app.services.typesafe_client import Identity

    answers = KIT.ask(state, questions(), org_id=post.org_id, identity=Identity(), subject_id=post.id)
    if answers is None:
        return False
    KIT.store(post, state_hash, answers)
    if current == "shadow":
        KIT.record_shadow(
            db, org_id=post.org_id, subject_type="instagram_media", subject_id=post.id,
            jev_json={"answers": answers, "decision": decision_from_answers(answers)},
            baseline_json={"rule_decision": rule_decision},
        )
    return True


def mark_checked(post: Any, now: Optional[datetime] = None) -> None:
    """Record that the worker looked at the post and its state hadn't changed."""
    meta = dict(post.meta) if isinstance(getattr(post, "meta", None), dict) else {}
    hit = meta.get(META_CACHE_KEY)
    if not isinstance(hit, dict):
        return
    meta[META_CACHE_KEY] = {**hit, "checked": (now or datetime.utcnow()).isoformat()}
    post.meta = meta
    try:
        from sqlalchemy.orm.attributes import flag_modified

        flag_modified(post, "meta")
    except Exception:
        pass  # plain objects in unit tests


def due(post: Any, now: datetime) -> bool:
    """Never asked, or last asked / checked RECHECK_DAYS+ ago. Keeps a pass from rebuilding
    every post's state (and reading every transcript) each time it runs."""
    meta = post.meta if isinstance(getattr(post, "meta", None), dict) else {}
    hit = meta.get(META_CACHE_KEY)
    if not isinstance(hit, dict):
        return True
    stamp = hit.get("checked") or hit.get("at")
    try:
        seen = datetime.fromisoformat(str(stamp)).replace(tzinfo=None)
    except (TypeError, ValueError):
        return True
    return now - seen >= timedelta(days=RECHECK_DAYS)


def refresh_content_growth_all_orgs(db: Session, *, batch: int = WORKER_BATCH) -> int:
    """Worker pass: Jev read for transcribed posts from the last LOOKBACK_DAYS, at least
    SETTLE_DAYS old, that are due (see `due`) and whose state changed. Commits per org; stops
    after `batch` asks or MAX_CHECKS_PER_PASS posts looked at. Transcripts are loaded only for
    due posts."""
    if mode() == "off":
        return 0
    from sqlalchemy.orm import defer

    from app.models.instagram_media import InstagramMedia
    from app.services.content_growth import growth_evidence, rule_read

    now = datetime.utcnow()
    base = db.query(InstagramMedia).filter(
        InstagramMedia.transcript_status == "ok",
        InstagramMedia.transcript.isnot(None),
        InstagramMedia.posted_at >= now - timedelta(days=LOOKBACK_DAYS),
        InstagramMedia.posted_at <= now - timedelta(days=SETTLE_DAYS),
    )
    org_ids: List[uuid.UUID] = [r[0] for r in base.with_entities(InstagramMedia.org_id).distinct().all()]
    asked = checked = 0
    for org_id in org_ids:
        posts = base.filter(InstagramMedia.org_id == org_id).options(defer(InstagramMedia.transcript)).all()
        posts = [p for p in posts if due(p, now)][: MAX_CHECKS_PER_PASS - checked]
        if not posts:
            continue
        evidence = growth_evidence(db, org_id, posts, baseline=True)
        for p in posts:
            checked += 1
            ev = evidence.get(p.id)
            if ev is not None and refresh_post(db, p, ev, rule_decision=rule_read(ev)["drove_growth"]):
                asked += 1
            if asked >= batch:
                break
        db.commit()
        if asked >= batch or checked >= MAX_CHECKS_PER_PASS:
            break
    return asked

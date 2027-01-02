"""DM sales signals: the mining job.

The worker queues it hourly. For every org with DM threads it mines threads that have
settled (no message for DM_SIGNALS_SETTLE_HOURS) and changed since their last mining,
newest first, and once more when a thread crosses the 24-hour stall line. One LLM call per
thread (see dm_sales_signal_prompt); the encrypted result is stored per thread.

Spend controls:
- DM_SIGNALS_ENABLED (default off) gates everything.
- A global hourly cap shared fairly across orgs, so one big inbox cannot starve the rest,
  and a per-org daily cap under it. Both are counted before a call is made.
- An unchanged thread (same newest message, same prompt version) is never mined again.
- Separate counters from the DM copilot, so mining never uses up the copilot's allowance.

No overlap with the DM copilot: the same message loading, per-thread lock and encryption are
reused; a current copilot summary and its stage flags are read, never rewritten.
"""
from __future__ import annotations

import json
import logging
import random
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterator, List, Optional, Tuple

from sqlalchemy import and_, or_, select, text
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.llm_exceptions import LLMBudgetExceededError, LLMSlotUnavailableError
from app.models.client import Client, lifecycle_state_in
from app.models.dm_copilot import InstagramConversationInsight
from app.models.dm_sales_signals import InstagramConversationSignal, OrgDmStallPoint
from app.models.instagram_conversation import InstagramConversation
from app.models.instagram_dm_event import InstagramDmEvent
from app.services import dm_copilot_thread as copilot
from app.services import dm_sales_signal_prompt as prompt
from app.services import dm_stall
from app.services.dm_copilot_playbook import STAGES
from app.services.instagram_dm_pipeline import stage_for_state

logger = logging.getLogger(__name__)

LLM_TIMEOUT_SEC = 30.0
MAX_TOKENS = 1400  # 5 questions + 5 objections + a stall fit with room; a cut-off answer fails
JOB_TIMEOUT_SEC = 1800
# A pass stops taking threads early enough that the last model call finishes inside the job.
PASS_BUDGET_SEC = JOB_TIMEOUT_SEC - 4 * 30 - 120
MAX_FAILURES = 3  # tries per newest message before the thread waits for a new one
RETRY_AFTER = timedelta(hours=6)
THEME_LABELS_MAX = prompt.KNOWN_LABELS_MAX


def enabled() -> bool:
    return bool(getattr(settings, "DM_SIGNALS_ENABLED", False))


def signals_model() -> str:
    return (
        settings.DM_SIGNALS_LLM_MODEL
        or settings.DM_COPILOT_PLAYBOOK_MODEL
        or settings.HEALTH_SCORE_LLM_MODEL
        or ""
    ).strip()


def _settle() -> timedelta:
    return timedelta(hours=max(0, int(getattr(settings, "DM_SIGNALS_SETTLE_HOURS", 6) or 0)))


def _lookback() -> timedelta:
    return timedelta(days=max(1, int(getattr(settings, "DM_SIGNALS_LOOKBACK_DAYS", 120) or 120)))


# ---------------------------------------------------------------------------
# Which threads to mine
# ---------------------------------------------------------------------------


def _newest_event_lateral():
    return (
        select(InstagramDmEvent.id, InstagramDmEvent.direction, InstagramDmEvent.sent_at)
        .where(InstagramDmEvent.conversation_id == InstagramConversation.id)
        .order_by(InstagramDmEvent.sent_at.desc(), InstagramDmEvent.id.desc())
        .limit(1)
        .correlate(InstagramConversation)
        .lateral("newest_event")
    )


def candidate_threads(
    db: Session, org_id: uuid.UUID, *, now: Optional[datetime] = None, limit: int = 50
) -> List[uuid.UUID]:
    """Threads of one org due for mining, newest first. Due = a live lead the lead wrote in,
    settled, inside the lookback, and either never mined, changed since (new message or new
    prompt version), or stalled since it was last mined."""
    now = now or datetime.now(timezone.utc)
    hours = dm_stall.stall_hours()
    newest = _newest_event_lateral()
    sig = InstagramConversationSignal
    crossed_stall = and_(
        newest.c.direction == "outbound",
        newest.c.sent_at <= now - timedelta(hours=hours),
        sig.mined_at < newest.c.sent_at + timedelta(hours=hours),
        # A booked or closed lead's silence is not a stall: no second call for it.
        or_(Client.id.is_(None), ~lifecycle_state_in(*dm_stall.excluded_lifecycle_states())),
    )
    rows = (
        db.query(InstagramConversation.id)
        .select_from(InstagramConversation)
        .join(newest, newest.c.id.isnot(None))
        .outerjoin(sig, and_(sig.conversation_id == InstagramConversation.id, sig.org_id == InstagramConversation.org_id))
        .outerjoin(Client, and_(Client.id == InstagramConversation.client_id, Client.org_id == InstagramConversation.org_id))
        .filter(
            InstagramConversation.org_id == org_id,
            # Only the account connected now: an org that reconnects with a different account
            # never has the old account's threads analysed again.
            InstagramConversation.ig_account_id == _current_account_subquery(org_id),
            InstagramConversation.is_lead.is_(True),
            InstagramConversation.last_inbound_at.isnot(None),
            InstagramConversation.last_message_at >= now - _lookback(),
            newest.c.sent_at <= now - _settle(),
            or_(
                sig.id.is_(None),
                sig.last_event_id.is_(None),
                sig.last_event_id != newest.c.id,
                sig.prompt_version.is_(None),
                sig.prompt_version != prompt.PROMPT_VERSION,
                crossed_stall,
                and_(sig.failure_count.between(1, MAX_FAILURES - 1), sig.mined_at < now - RETRY_AFTER),
            ),
        )
        .order_by(newest.c.sent_at.desc())
        .limit(max(1, limit))
        .all()
    )
    return [r[0] for r in rows]


def _current_account_subquery(org_id: uuid.UUID):
    """The Instagram account the org has connected now (NULL when disconnected, which matches
    no thread)."""
    from app.models.oauth_token import OAuthProvider, OAuthToken

    return (
        select(OAuthToken.account_id)
        .where(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .limit(1)
        .scalar_subquery()
    )


def orgs_with_threads(db: Session, *, now: Optional[datetime] = None) -> List[uuid.UUID]:
    """Orgs with recent threads of the Instagram account they have connected now. A
    disconnected org's stored threads, and an earlier account's, are not mined any more."""
    from app.models.oauth_token import OAuthProvider, OAuthToken

    now = now or datetime.now(timezone.utc)
    rows = (
        db.query(InstagramConversation.org_id)
        .join(
            OAuthToken,
            and_(
                OAuthToken.org_id == InstagramConversation.org_id,
                OAuthToken.provider == OAuthProvider.INSTAGRAM_DM,
                OAuthToken.account_id == InstagramConversation.ig_account_id,
            ),
        )
        .filter(
            InstagramConversation.last_message_at >= now - _lookback(),
            InstagramConversation.last_inbound_at.isnot(None),
        )
        .distinct()
        .all()
    )
    return sorted((r[0] for r in rows), key=str)


# ---------------------------------------------------------------------------
# Context read from what already exists (never rewritten here)
# ---------------------------------------------------------------------------


def dm_theme_labels(db: Session, org_id: uuid.UUID) -> List[str]:
    """The org's DM theme labels, most frequent first, so new wordings reuse them."""
    from app.services.org_sales_theme_service import ensure_org_sales_content_themes_table

    ensure_org_sales_content_themes_table(db)
    rows = db.execute(
        text(
            "SELECT label FROM org_sales_content_themes WHERE org_id = :org AND source = 'dm' "
            "AND label IS NOT NULL ORDER BY occurrence_count DESC, last_seen_at DESC LIMIT :n"
        ),
        {"org": str(org_id), "n": THEME_LABELS_MAX},
    ).all()
    return [r[0] for r in rows]


def stall_point_labels(db: Session, org_id: uuid.UUID) -> List[str]:
    rows = (
        db.query(OrgDmStallPoint.label)
        .filter(OrgDmStallPoint.org_id == org_id)
        .order_by(OrgDmStallPoint.stalled_count.desc(), OrgDmStallPoint.label)
        .limit(THEME_LABELS_MAX)
        .all()
    )
    return [r[0] for r in rows]


def copilot_context(
    db: Session, conv: InstagramConversation, newest: Optional[uuid.UUID]
) -> Tuple[List[str], Dict[str, bool]]:
    """The copilot's summary and stage flags, only when its analysis read the same newest
    message (a stale summary would describe a different conversation)."""
    row = (
        db.query(InstagramConversationInsight)
        .filter(InstagramConversationInsight.org_id == conv.org_id, InstagramConversationInsight.conversation_id == conv.id)
        .first()
    )
    if row is None or newest is None or row.last_event_id != newest:
        return [], {}
    analysis = copilot.read_analysis(row) or {}
    summary = [str(s) for s in (analysis.get("summary") or []) if s][: copilot.SUMMARY_LINES]
    return summary, dict(row.stage_flags or {})


def stalled_stage(db: Session, conv: InstagramConversation, flags: Dict[str, bool]) -> Optional[str]:
    """The furthest awareness stage the copilot marks met, else the pipeline card's stage."""
    met = [s for s in STAGES if flags.get(s)]
    if met:
        return met[-1]
    if conv.client_id is None:
        return None
    state = (
        db.query(Client.lifecycle_state)
        .filter(Client.id == conv.client_id, Client.org_id == conv.org_id)
        .scalar()
    )
    return stage_for_state(state)


# ---------------------------------------------------------------------------
# Caps
# ---------------------------------------------------------------------------


def _take(key: str, cap: int, window: int) -> bool:
    from app.core.rate_limit import sliding_window_try_acquire

    return sliding_window_try_acquire(key, cap, window)


def take_daily_allowance(org_id: uuid.UUID) -> bool:
    cap = int(getattr(settings, "DM_SIGNALS_MAX_THREADS_PER_DAY_PER_ORG", 300) or 0)
    if cap <= 0:
        return False  # 0 stops mining; it never means "no cap"
    return _take(f"dm_signals_day:{org_id}", cap, 86400)


def take_hourly_allowance() -> bool:
    cap = int(getattr(settings, "DM_SIGNALS_MAX_THREADS_PER_HOUR", 120) or 0)
    if cap <= 0:
        return False  # 0 stops mining; it never means "no cap"
    return _take("dm_signals_hour", cap, 3600)


def fair_share(n_orgs: int) -> int:
    """Each org's slice of the global hourly cap (at least one thread each). Rounded down so
    the shares do not add up to more than the cap."""
    cap = int(getattr(settings, "DM_SIGNALS_MAX_THREADS_PER_HOUR", 120) or 0)
    if n_orgs <= 0 or cap <= 0:
        return 0
    return max(1, cap // n_orgs)


# ---------------------------------------------------------------------------
# Mining one thread
# ---------------------------------------------------------------------------


class MiningSkipped(Exception):
    """Busy (copilot or another miner holds the thread), capped, or no model."""


def get_row(db: Session, conv: InstagramConversation) -> Optional[InstagramConversationSignal]:
    return (
        db.query(InstagramConversationSignal)
        .filter(InstagramConversationSignal.org_id == conv.org_id, InstagramConversationSignal.conversation_id == conv.id)
        .first()
    )


def read_signals(row: Optional[InstagramConversationSignal]) -> Optional[Dict[str, Any]]:
    if row is None or not row.signals_encrypted:
        return None
    raw = copilot._decrypt(row.signals_encrypted)
    try:
        data = json.loads(raw) if raw else None
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


def _lead_names(conv: InstagramConversation) -> List[str]:
    handle = (conv.participant_username or "").strip().lstrip("@")
    return [handle] if handle else []


def _card_names(db: Session, conv: InstagramConversation) -> List[str]:
    """The linked client card's first and last name, redacted as whole words only."""
    if conv.client_id is None:
        return []
    row = (
        db.query(Client.first_name, Client.last_name)
        .filter(Client.id == conv.client_id, Client.org_id == conv.org_id)
        .first()
    )
    return prompt.card_name_words(*(row or ()))


def mine_thread(db: Session, conv: InstagramConversation, *, now: Optional[datetime] = None) -> InstagramConversationSignal:
    """Mine one thread and store its signals. Raises MiningSkipped when it should be tried
    again later; the previous signals are kept on any failure."""
    from app.services.llm_client import chat_json, llm_available

    now = now or datetime.now(timezone.utc)
    if not llm_available():
        raise MiningSkipped("no model")
    newest = copilot.newest_event_id(db, conv)
    msgs = copilot.load_messages(db, conv)
    if not msgs or newest is None:
        raise MiningSkipped("no messages")
    last = msgs[-1]
    stalled = dm_stall.is_stalled(
        last_direction=last.direction, last_sent_at=last.sent_at, last_inbound_at=conv.last_inbound_at, now=now
    )
    if stalled and _card_stage(db, conv) in dm_stall.EXCLUDED_STAGES:
        stalled = False  # booked or bought: their silence is not a stall
    summary, flags = copilot_context(db, conv, newest)
    themes = dm_theme_labels(db, conv.org_id)
    points = stall_point_labels(db, conv.org_id) if stalled else []
    stage = stalled_stage(db, conv, flags) if stalled else None
    names, cards = _lead_names(conv), _card_names(db, conv)
    org_id = conv.org_id
    seen = thread_fingerprint(db, conv)
    db.commit()  # no row locks held across the model call
    account = connected_account(db, conv.org_id)
    if account is None:
        raise MiningSkipped("disconnected")  # disconnected after mine_org's check
    if conv.ig_account_id != account:
        raise MiningSkipped("other account")  # reconnected with a different account since

    # Same lock key as the copilot: the two never analyse one thread at the same moment.
    if not copilot._try_lock(conv.id):
        raise MiningSkipped("busy")
    try:
        if not take_hourly_allowance():
            raise MiningSkipped("hour cap")  # the global hour is spent; the rest go next hour
        if not take_daily_allowance(org_id):
            raise MiningSkipped("daily cap")
        system = prompt.system_prompt()
        user = prompt.user_prompt(msgs, stalled=stalled, theme_labels=themes, stall_point_labels=points,
                                  copilot_summary=summary)
        try:
            raw = chat_json(
                system,
                user,
                temperature=0.2,
                timeout=LLM_TIMEOUT_SEC,
                org_id=org_id,
                model=signals_model() or None,
                max_tokens=MAX_TOKENS,
                feature=prompt.FEATURE,
                prompt_version=prompt.PROMPT_VERSION,
            )
        except (LLMBudgetExceededError, LLMSlotUnavailableError) as exc:
            # Nothing was asked of the model: not the thread's fault, so no failure is counted.
            raise MiningSkipped("budget") from exc
        except Exception as exc:
            logger.info("dm signals llm failed org=%s err=%s", org_id, type(exc).__name__)
            record_failure(db, conv, newest=newest, now=now)
            raise MiningSkipped(type(exc).__name__) from exc
        signals = prompt.parse_signals(raw, msgs=msgs, stalled=stalled, theme_labels=themes,
                                       stall_point_labels=points, lead_names=names, card_names=cards)
        tokens = prompt.estimate_tokens(system, user, raw)
        stalled_at = last.sent_at if stalled else None
        return store(db, conv, signals, newest=newest, stage=stage, stalled_at=stalled_at, tokens=tokens, now=now,
                     seen=seen)
    finally:
        copilot._unlock(conv.id)


def _card_stage(db: Session, conv: InstagramConversation) -> Optional[str]:
    if conv.client_id is None:
        return None
    state = (
        db.query(Client.lifecycle_state)
        .filter(Client.id == conv.client_id, Client.org_id == conv.org_id)
        .scalar()
    )
    return stage_for_state(state)


_FINGERPRINT_SQL = text(
    """
    SELECT md5(coalesce(string_agg(
        id::text || ':' || coalesce(message_type, '') || ':' || coalesce(md5(text_encrypted), ''),
        ',' ORDER BY id), ''))
    FROM instagram_dm_events
    WHERE conversation_id = :conv AND org_id = :org
    """
)


def thread_fingerprint(db: Session, conv: InstagramConversation) -> str:
    """Changes when any message of the thread is added, unsent or edited."""
    return str(db.execute(_FINGERPRINT_SQL, {"conv": str(conv.id), "org": str(conv.org_id)}).scalar() or "")


def _still_a_lead(db: Session, conv: InstagramConversation) -> bool:
    """Re-read under a row lock: turning the lead toggle off during the model call wins, and
    set_lead's forget runs after this commit if it comes second."""
    return bool(
        db.query(InstagramConversation.is_lead)
        .filter(InstagramConversation.id == conv.id, InstagramConversation.org_id == conv.org_id)
        .with_for_update()
        .scalar()
    )


def record_failure(db: Session, conv: InstagramConversation, *, newest: uuid.UUID, now: datetime) -> None:
    """Note a failed try so the thread is retried a few times, then waits for a new message.
    Earlier signals stay as they are."""
    try:
        if not _still_a_lead(db, conv):
            db.rollback()
            return
        row = get_row(db, conv)
        if row is None:
            row = InstagramConversationSignal(org_id=conv.org_id, conversation_id=conv.id, failure_count=0)
            db.add(row)
        same = row.last_event_id == newest
        row.failure_count = (int(row.failure_count or 0) + 1) if same else 1
        row.last_event_id = newest
        row.mined_at = now
        row.prompt_version = prompt.PROMPT_VERSION
        db.commit()
    except Exception:
        db.rollback()
        logger.warning("dm signals: could not record failure conv=%s", conv.id, exc_info=True)


def store(
    db: Session,
    conv: InstagramConversation,
    signals: Dict[str, Any],
    *,
    newest: uuid.UUID,
    stage: Optional[str],
    tokens: Tuple[int, int],
    now: datetime,
    stalled_at: Optional[datetime] = None,
    seen: Optional[str] = None,
) -> InstagramConversationSignal:
    from app.services import dm_sales_theme_writer

    if not _still_a_lead(db, conv):
        db.rollback()
        raise MiningSkipped("not a lead")
    if seen is not None and thread_fingerprint(db, conv) != seen:
        # A message was unsent, edited or added during the model call: what we read is stale.
        db.rollback()
        raise MiningSkipped("changed")
    if not dm_output_still_allowed(db, conv.org_id, conv.ig_account_id):
        # Disconnected or switched account during the model call. The token stays locked FOR
        # SHARE until this commits, so a switch's purge runs after and removes what we write.
        db.rollback()
        raise MiningSkipped("other account")
    row = get_row(db, conv)
    if row is None:
        row = InstagramConversationSignal(org_id=conv.org_id, conversation_id=conv.id)
        db.add(row)
    previous = read_signals(row)
    stall = signals.get("stall") or None
    if stall:
        row.stall_point_key = stall["stall_point_key"]
        row.stalled_stage = stage or None
        row.stalled_at = stalled_at
    elif stalled_at is not None:
        # Stalled again, but the model gave no usable stall point (low confidence or none):
        # the thread's latest stall is unknown, so it no longer counts at the older point.
        row.stall_point_key = None
        row.stalled_stage = stage or None
        row.stalled_at = stalled_at
    # Not stalled now: keep where and when it last stalled. A follow-up and a later reply are
    # what the stall point counts as a comeback; only a new stall replaces it.
    row.last_event_id = newest
    row.mined_at = now
    row.prompt_version = prompt.PROMPT_VERSION
    row.model = signals_model() or None
    row.tokens_in, row.tokens_out = tokens
    row.failure_count = 0
    db.flush()
    written = dm_sales_theme_writer.apply(db, row, current=signals, previous=previous, now=now)
    # Which sample quote this thread owns in which theme, so a forget removes exactly that.
    blob = {**signals, "theme_quotes": written}
    if not stall and row.stall_point_key:
        # Remember the stall the row still counts, so a new stall point can be labelled from it.
        kept = (previous or {}).get("stall") or (previous or {}).get("last_stall")
        if isinstance(kept, dict) and kept.get("stall_point_key") == row.stall_point_key:
            blob["last_stall"] = kept
    row.signals_encrypted = copilot._encrypt(blob)
    db.commit()
    return row


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------


def still_connected(db: Session, org_id: uuid.UUID) -> bool:
    """True while the org has an Instagram DM token. Disconnecting deletes the token, and the
    privacy policy promises that disconnecting stops this analysis, so a queued or running pass
    checks again before every thread."""
    from app.models.oauth_token import OAuthProvider, OAuthToken

    return (
        db.query(OAuthToken.id)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .first()
        is not None
    )


def dm_output_still_allowed(
    db: Session, org_id: uuid.UUID, account: Optional[str], quotes: Optional[List[str]] = None
) -> bool:
    """Just before saving output written from DM text after a long model call: the account the
    DM data came from must still be the connected one, and every DM quote the prompt carried
    must still be in the org's DM themes. A disconnect, switch or forgotten thread (message
    unsent or edited, not a lead) during the call already dropped stored output, so saving
    now would bring withdrawn wording back."""
    if not account:
        return False
    from app.models.oauth_token import OAuthProvider, OAuthToken

    try:
        # FOR SHARE: a disconnect's token delete waits until the caller's save commits, so its
        # forget_dm_derived_output then sees (and drops) what was just saved.
        row = (
            db.query(OAuthToken.account_id)
            .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
            .with_for_update(read=True)
            .first()
        )
        if row is None or str(row[0] or "") != account:
            return False
        return dm_quotes_still_current(db, org_id, quotes or [])
    except Exception:  # noqa: BLE001 - fail closed
        logger.exception("dm signals: connection re-check failed org=%s", org_id)
        db.rollback()
        return False


def dm_quotes_still_current(db: Session, org_id: uuid.UUID, quotes: List[str]) -> bool:
    """True when each quote (as it went into a prompt: sanitised, capped at 280) is still a
    sample quote of one of the org's DM themes. A forget_thread takes its quotes back under
    the token lock the caller holds, so a withdrawn quote is seen here."""
    from app.core.prompt_security import sanitize_llm_text
    from app.models.org_sales_content_theme import OrgSalesContentTheme

    needed = {q for q in quotes if q}
    if not needed:
        return True
    current = set()
    for (samples,) in db.query(OrgSalesContentTheme.sample_quotes).filter(
        OrgSalesContentTheme.org_id == org_id, OrgSalesContentTheme.source == "dm"
    ):
        current.update(sanitize_llm_text(str(q), 280) for q in (samples or []) if q)
    if needed <= current:
        return True
    # A quote can leave the samples without being withdrawn (another thread's quote took its
    # place): it is still current while a mined thread holds it. A forgotten thread's signal
    # row is gone, so a withdrawn quote is found in neither place.
    from app.services.dm_sales_theme_writer import written_quotes

    for row in (
        db.query(InstagramConversationSignal)
        .filter(InstagramConversationSignal.org_id == org_id)
        .order_by(InstagramConversationSignal.updated_at.desc())
        .limit(QUOTE_THREADS_MAX_ROWS)  # bounded: the token is held FOR SHARE meanwhile
    ):
        current.update(sanitize_llm_text(str(q), 280) for q in written_quotes(read_signals(row)).values() if q)
        if needed <= current:
            return True
    return False


def connected_account(db: Session, org_id: uuid.UUID) -> Optional[str]:
    """The Instagram account id the org has connected now, or None when disconnected."""
    from app.models.oauth_token import OAuthProvider, OAuthToken

    row = (
        db.query(OAuthToken.account_id)
        .filter(OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
        .first()
    )
    if row is None:
        return None
    return str(row[0]) if row[0] else ""


# After a disconnect (owner decision 2027-01-01) the org keeps the anonymous learnings already
# drawn from its DMs: theme and stall point labels with counts, each backed by several threads.
# No quote, name or message text reaches a model, and no thread is read or mined again. A Meta
# deletion request removes the learnings too (purge_org).


def learning_clock(db: Session, org_id: uuid.UUID, now: Optional[datetime] = None) -> datetime:
    """The time DM learnings are aged against: now while connected, else when the org last
    disconnected, so what counted then keeps counting although nothing new can come in (and
    what had already expired stays expired). Without a recorded disconnect, the last mining."""
    from sqlalchemy import func

    from app.api.instagram_dm_webhooks import last_disconnect_at

    now = now or datetime.now(timezone.utc)
    if still_connected(db, org_id):
        return now
    last = last_disconnect_at(db, org_id) or (
        db.query(func.max(InstagramConversationSignal.mined_at))
        .filter(InstagramConversationSignal.org_id == org_id)
        .scalar()
    )
    if last is None:
        return now
    if last.tzinfo is None:
        last = last.replace(tzinfo=timezone.utc)
    return min(last, now)


def dm_learnings_still_current(
    db: Session, org_id: uuid.UUID, theme_keys: List[str], stall_keys: Optional[List[str]] = None,
    *, as_patterns: bool = False,
) -> bool:
    """Just before saving output written from anonymous learnings (no quotes, no connected
    account): every theme and stall point the prompt carried must still exist. A Meta deletion
    or forgotten thread during the model call may have removed them. The rows are held FOR SHARE
    until the caller commits, so a purge waits for the save and then drops it. NOWAIT: when a
    purge already holds them, fail closed instead of waiting (and never deadlock).
    `as_patterns`: each must also still have enough threads behind it to be a pattern, for
    output that presents it as one (a thread marked not a lead may have taken it below)."""
    from app.models.org_sales_content_theme import OrgSalesContentTheme

    from app.services.dm_stall_points import MIN_THREADS_FOR_PATTERN

    min_themes = int(getattr(settings, "ORG_SALES_THEME_MIN_DISTINCT_CLIENTS", 3) or 3) if as_patterns else 0
    min_stalls = MIN_THREADS_FOR_PATTERN if as_patterns else 0
    themes = {k for k in theme_keys if k}
    stalls = {k for k in (stall_keys or []) if k}
    if not themes and not stalls:
        return False
    try:
        with db.begin_nested():
            found_stalls = {
                k for k, n in db.query(OrgDmStallPoint.key, OrgDmStallPoint.reached_count)
                .filter(OrgDmStallPoint.org_id == org_id, OrgDmStallPoint.key.in_(stalls))
                .with_for_update(read=True, nowait=True)
                if int(n or 0) >= min_stalls
            } if stalls else set()
            found_themes = {
                k for k, n in db.query(OrgSalesContentTheme.theme_key, OrgSalesContentTheme.distinct_client_count)
                .filter(
                    OrgSalesContentTheme.org_id == org_id,
                    OrgSalesContentTheme.source == "dm",
                    OrgSalesContentTheme.theme_key.in_(themes),
                )
                .with_for_update(read=True, nowait=True)
                if int(n or 0) >= min_themes
            } if themes else set()
        return themes <= found_themes and stalls <= found_stalls
    except Exception:  # noqa: BLE001 - fail closed
        logger.warning("dm signals: learnings re-check failed org=%s", org_id, exc_info=True)
        return False


def mine_org(db: Session, org_id: uuid.UUID, *, limit: int, now: Optional[datetime] = None) -> Dict[str, int]:
    """Mine up to `limit` due threads of one org. Never raises for one thread's failure."""
    stats = {"mined": 0, "skipped": 0, "failed": 0}
    if not enabled():
        return stats
    deadline = time.monotonic() + PASS_BUDGET_SEC
    for conv_id in candidate_threads(db, org_id, now=now, limit=limit):
        if time.monotonic() >= deadline:
            break  # the rest go next hour; the job must not be killed mid-pass
        if not still_connected(db, org_id):
            break  # Instagram was disconnected after this pass was queued or started
        conv = (
            db.query(InstagramConversation)
            .filter(InstagramConversation.id == conv_id, InstagramConversation.org_id == org_id)
            .first()
        )
        if conv is None:
            continue
        try:
            mine_thread(db, conv, now=now)
            stats["mined"] += 1
        except MiningSkipped as exc:
            # Raised before anything is written, so there is nothing to roll back.
            stats["skipped"] += 1
            if str(exc) in ("daily cap", "hour cap", "no model", "budget", "disconnected"):
                break
        except Exception as exc:
            if type(exc).__name__ in ("JobTimeoutException", "TimeoutException"):
                raise  # the job ran out of time: not this thread's fault
            db.rollback()
            stats["failed"] += 1
            logger.exception("dm signals: thread failed org=%s", org_id)
            newest = copilot.newest_event_id(db, conv)
            if newest is not None:
                record_failure(db, conv, newest=newest, now=now or datetime.now(timezone.utc))
    return stats


@contextmanager
def org_mining_lock(db: Session, org_id: uuid.UUID) -> Iterator[bool]:
    """One mining pass per org at a time: a Postgres advisory lock on its own connection, so it
    survives the pass's commits. Same pattern as instagram_sync_service.org_sync_lock."""
    import hashlib

    bind = db.get_bind()
    engine = getattr(bind, "engine", bind)
    if engine.dialect.name != "postgresql":
        yield True
        return
    key = int.from_bytes(hashlib.blake2b(f"dm_signals:{org_id}".encode(), digest_size=8).digest(), "big", signed=True)
    with engine.connect() as lock_conn:
        if not lock_conn.execute(text("select pg_try_advisory_lock(:k)"), {"k": key}).scalar():
            yield False
            return
        try:
            yield True
        finally:
            try:
                lock_conn.execute(text("select pg_advisory_unlock(:k)"), {"k": key})
                lock_conn.commit()
            except Exception:
                lock_conn.invalidate()


def mine_org_job(org_id: str, limit: int = 50) -> None:
    """Background entry point (RQ / thread)."""
    from app.db.session import SessionLocal

    db = SessionLocal()
    try:
        with org_mining_lock(db, uuid.UUID(org_id)) as acquired:
            if not acquired:
                logger.info("dm signals: a pass is already running org=%s; skipped", org_id)
                return
            stats = mine_org(db, uuid.UUID(org_id), limit=limit)
            # Regrouping stall points sends their labels (drawn from the DMs) to the model:
            # never for an org that has disconnected Instagram.
            if enabled() and still_connected(db, uuid.UUID(org_id)):
                from app.services.dm_stall_points import build_org

                build_org(db, uuid.UUID(org_id))
        if stats["mined"] or stats["failed"]:
            logger.info("dm signals org=%s mined=%d skipped=%d failed=%d", org_id, stats["mined"],
                        stats["skipped"], stats["failed"])
    except Exception:
        logger.exception("dm signals job failed org=%s", org_id)
        db.rollback()
    finally:
        db.close()


def queue_hourly(db: Session, *, now: Optional[datetime] = None) -> int:
    """Worker, hourly: queue one mining job per org with DM threads, each limited to its fair
    share of the global hourly cap. Returns how many were queued. Never raises."""
    if not enabled():
        return 0
    from app.long_jobs import schedule_background_work

    try:
        org_ids = orgs_with_threads(db, now=now)
    except Exception:
        logger.exception("dm signals: org scan failed")
        db.rollback()
        return 0
    share = fair_share(len(org_ids))
    # A new order each hour, so the same orgs are not always the ones left when the hour's
    # global cap runs out.
    org_ids = list(org_ids)
    random.shuffle(org_ids)
    queued = 0
    for org_id in org_ids:
        try:
            schedule_background_work(mine_org_job, None, str(org_id), share, prefer_rq=True, job_timeout=JOB_TIMEOUT_SEC)
            queued += 1
        except Exception:
            logger.exception("dm signals: queue failed org=%s", org_id)
    return queued


# ---------------------------------------------------------------------------
# Forgetting
# ---------------------------------------------------------------------------


def forget_thread(db: Session, conv: InstagramConversation) -> bool:
    """The thread is no longer a lead (or is going away): take back its theme counts, drop its
    signals and recount the org's stall points. True when there was something to forget.
    Caller commits."""
    from app.services import dm_sales_theme_writer
    from app.services.dm_stall_points import recount

    from app.models.oauth_token import OAuthProvider, OAuthToken

    row = get_row(db, conv)
    if row is None:
        return False
    # Token before the signal and theme rows: the order purge_org and a mining store use.
    db.query(OAuthToken.id).filter(
        OAuthToken.org_id == conv.org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM
    ).with_for_update().all()
    previous = read_signals(row)
    contributed = bool(row.theme_keys) or any(dm_sales_theme_writer.written_quotes(previous).values())
    dm_sales_theme_writer.take_back_thread(db, row, previous)
    db.delete(row)
    db.flush()
    recount(db, conv.org_id)
    if contributed:
        # Stored output written from DMs may repeat this thread's words in any form (a short
        # phrase, an escaped quote): drop it all rather than guess. It regenerates from what
        # remains; adopted angles and call-only output stay.
        forget_dm_derived_output(db, conv.org_id)
    return True



def purge_org(db: Session, org_id: uuid.UUID) -> None:
    """All of an org's DMs are being deleted (Meta data deletion): remove everything derived
    from them, including DM themes and stall points. Other theme sources stay. Caller commits."""
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.models.org_sales_content_theme import OrgSalesContentTheme

    # Token first, the order a mining store takes locks in (token FOR SHARE, then its rows).
    db.query(OAuthToken.id).filter(
        OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM
    ).with_for_update().all()
    db.query(InstagramConversationSignal).filter(InstagramConversationSignal.org_id == org_id).delete(
        synchronize_session=False
    )
    db.query(OrgDmStallPoint).filter(OrgDmStallPoint.org_id == org_id).delete(synchronize_session=False)
    db.query(OrgSalesContentTheme).filter(
        OrgSalesContentTheme.org_id == org_id, OrgSalesContentTheme.source == "dm"
    ).delete(synchronize_session=False)
    forget_dm_derived_output(db, org_id)


def forget_dm_derived_output(db: Session, org_id: uuid.UUID) -> Dict[str, int]:
    """Drop stored output that was written from DM text, so no DM wording is served (app or
    MCP) once Instagram is disconnected, the account changes, or Meta asks for deletion: the
    Content Studio bundle built with DM signals (it regenerates on the next visit, from calls and,
    unless they were deleted too, anonymous DM labels and counts)
    and Matrix Recreate drafts written from DM themes. Caller commits."""
    from app.models.content_studio_generation import ContentStudioGeneration
    from app.models.messaging_angle import MessagingAngle
    from app.models.oauth_token import OAuthProvider, OAuthToken

    # Lock the Instagram token first. A save of DM-written output holds it FOR SHARE from its
    # connection re-check until it commits (dm_output_still_allowed), so this waits for that
    # save and then sees, and drops, what it wrote. Without a token there is nothing to wait for.
    db.query(OAuthToken.id).filter(
        OAuthToken.org_id == org_id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM
    ).with_for_update().all()
    out = {"bundles": 0, "drafts": 0}
    out["bundles"] = (
        db.query(ContentStudioGeneration)
        .filter(
            ContentStudioGeneration.org_id == org_id,
            ContentStudioGeneration.ideas_json["dm_grounded"].as_boolean().is_(True),
        )
        .delete(synchronize_session=False)
    )
    for angle in (
        db.query(MessagingAngle)
        .filter(MessagingAngle.org_id == org_id, MessagingAngle.last_draft.isnot(None))
        .all()
    ):
        if isinstance(angle.last_draft, dict) and angle.last_draft.get("uses_dm"):
            angle.last_draft = None
            out["drafts"] += 1
    if out["bundles"]:
        from app.services.marketing_intel_bundle import forget_org_cache

        forget_org_cache(org_id)  # the MCP intel cache holds the bundle for up to a minute
    db.flush()
    return out


def purge_if_account_changed(db: Session, org_id: uuid.UUID, ig_account_id: str) -> bool:
    """On connect: when what was mined came from a different Instagram account, remove it all
    (signals, DM themes, stall points, DM-derived output). The new account starts from its own
    threads only, and the old account's DMs never reach a prompt again. Caller commits."""
    other = (
        db.query(InstagramConversationSignal.id)
        .join(InstagramConversation, InstagramConversation.id == InstagramConversationSignal.conversation_id)
        .filter(
            InstagramConversationSignal.org_id == org_id,
            or_(InstagramConversation.ig_account_id.is_(None), InstagramConversation.ig_account_id != str(ig_account_id)),
        )
        .first()
    )
    if other is None:
        # Output written from an old account's DMs already went with that account: a switch
        # records its disconnect (which drops it), and so does a Disconnect. Reconnecting the
        # same account keeps its own output.
        return False
    purge_org(db, org_id)
    return True


QUOTE_THREADS_MAX_ROWS = 500


def quote_threads(db: Session, org_id: uuid.UUID, theme_keys: List[str]) -> Dict[Tuple[str, str], str]:
    """(theme key, sample quote) -> the lead thread that put that quote in the theme, for the
    given DM themes. Content Studio links a DM evidence chip to its thread with it. Reads the
    org's own stored signals; empty when Instagram is disconnected."""
    from sqlalchemy.dialects.postgresql import array as pg_array

    from app.services.dm_sales_theme_writer import written_quotes

    wanted = {str(k) for k in theme_keys if k}
    if not wanted or not still_connected(db, org_id):
        return {}
    rows = (
        db.query(InstagramConversationSignal)
        .filter(
            InstagramConversationSignal.org_id == org_id,
            InstagramConversationSignal.theme_keys.has_any(pg_array(sorted(wanted))),
        )
        .order_by(InstagramConversationSignal.mined_at.desc())
        .limit(QUOTE_THREADS_MAX_ROWS)
        .all()
    )
    out: Dict[Tuple[str, str], str] = {}
    for row in rows:
        for key, quote in written_quotes(read_signals(row)).items():
            if key in wanted and quote:
                out.setdefault((key, quote), str(row.conversation_id))
    return out

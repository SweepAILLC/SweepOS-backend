"""
Jev (TypeSafe) read of upsell and referral readiness for paying clients (Jev PRD issue 21).

Today the board's upsell and referral chips come from each call insight's opportunity_tags (the
LLM's per-call read, gated by roi_signal_validation). One call rarely carries the whole story:
the client mentions a friend on one call and asks "what comes after this?" on another. Jev reads
the client's recent calls together (summaries, priorities, wins, and the upsell/referral signals and
quotes each call insight recorded) and answers two Nouls (question set account-v1):

- open_to_more: open to more help beyond the current program (next step, add-on, longer engagement)
- referral: mentioned someone who could use the coaching, or said they would recommend it

A chip follows a confident answer (confidence >= 0.6: on at p >= 0.5, off below); under 0.6 the
rules decide, as the testimonial chip does. Only active and offboarding clients are read
(roi_signal_validation.EXPANSION_ROI_LIFECYCLES).

Mode flag JEV_ACCOUNT_SIGNALS_MODE:
- off (default): nothing is sent
- shadow: the worker asks Jev and records its decisions next to the rule tags; the board keeps the rules
- on: the board's upsell and referral chips follow Jev; the automation picker gets the cached read
  as evidence (no new call)

Only the worker pass calls Jev. Reads use the answer cached on client.meta, keyed by a hash of the
state, so a client is re-sent only when their recent calls change. typesafe_client.ask strips the
client's name and handle.
"""
from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from sqlalchemy.orm import Session

from app.services.jev_feature import JevFeature, client_identity

LOG = logging.getLogger(__name__)

FEATURE = "account_signals"
QUESTION_SET_VERSION = "account-v1"
KIT = JevFeature(FEATURE, QUESTION_SET_VERSION, "JEV_ACCOUNT_SIGNALS_MODE", "account_signals_jev")
MIN_CONFIDENCE = 0.6
MAX_CALLS = 6
MAX_STATE_CHARS = 12000
WORKER_BATCH = 200
TAG_FOR = {"open_to_more": "upsell", "referral": "referral"}


def mode() -> str:
    return KIT.mode()


def questions() -> Dict[str, Dict[str, Any]]:
    from app.services.typesafe_client import noul

    return {
        "open_to_more": noul(
            "Is this client open to more help beyond their current program: a next step, an add-on, "
            "or a longer engagement?",
            true="They asked what comes next, described bigger goals they want help with, or said they want to keep working together",
            false="Nothing shows interest in more, or they signalled they want to finish or cut back",
        ),
        "referral": noul(
            "Has this client mentioned someone who could use this coaching, or said they would recommend it?",
            true="They named or described a friend, colleague or contact with the same need, or said they'd recommend it",
            false="No one mentioned and no willingness to recommend shown",
        ),
    }


def _lines(items: Any, limit: int, width: int = 300) -> List[str]:
    return [f"  - {str(x)[:width]}" for x in (items or [])[:limit] if isinstance(x, str) and x.strip()]


def build_state(lifecycle: str, insights: List[Dict[str, Any]]) -> str:
    """The client's recent call insights, newest first. No contact fields."""
    calls: List[str] = []
    for i, ij in enumerate([x for x in insights if isinstance(x, dict)][:MAX_CALLS], start=1):
        if ij.get("low_signal"):
            continue
        part: List[str] = [f"Call {i} (1 = most recent):"]
        syn = str(ij.get("client_state_synthesis") or "").strip()
        if syn:
            part.append(f"  Summary: {syn[:700]}")
        for label, key, n in (("Priorities", "priorities", 4), ("Wins", "wins", 4)):
            ls = _lines(ij.get(key), n)
            if ls:
                part.append(f"  {label}:")
                part.extend(ls)
        rs = ij.get("roi_signals") if isinstance(ij.get("roi_signals"), dict) else {}
        for label, key in (("Interest in more", "upsell_signal"), ("Referral", "referral_signal")):
            sig = rs.get(key) if isinstance(rs.get(key), dict) else {}
            why = str(sig.get("rationale") or "").strip()
            quotes = _lines(sig.get("evidence_quotes"), 3)
            if why or quotes:
                part.append(f"  {label}: {why[:300]}")
                part.extend(quotes)
        if len(part) > 1:
            calls.append("\n".join(part))
    if not calls:
        return ""
    return (f"Client stage: {lifecycle}\n\n" + "\n\n".join(calls))[:MAX_STATE_CHARS]


def decisions_from_answers(answers: Dict[str, Any]) -> Dict[str, Optional[bool]]:
    """{'upsell': bool|None, 'referral': bool|None}; None = Jev not confident, rules decide."""
    out: Dict[str, Optional[bool]] = {}
    for key, tag in TAG_FOR.items():
        a = answers.get(key) or {}
        if a.get("value") is None or float(a.get("confidence") or 0) < MIN_CONFIDENCE:
            out[tag] = None
        else:
            out[tag] = float(a["value"]) >= 0.5
    return out


def cached_signals(client: Any, lifecycle: str, insights: List[Dict[str, Any]]) -> Dict[str, Optional[bool]]:
    """Board read path: decisions for the client's current recent calls, mode 'on' only. Never calls Jev."""
    none = {t: None for t in TAG_FOR.values()}
    if mode() != "on":
        return none
    state = build_state(lifecycle, insights)
    if not state:
        return none
    answers = KIT.cached(client, KIT.state_hash(state))
    try:
        return decisions_from_answers(answers) if answers is not None else none
    except (TypeError, ValueError):
        return none  # malformed cache entry: rules decide


def latest_signals(client: Any) -> Dict[str, Optional[bool]]:
    """Picker read path: the last cached decisions whatever calls they were read from (the worker
    keeps them fresh). Mode 'on' only; never calls Jev."""
    none = {t: None for t in TAG_FOR.values()}
    if mode() != "on":
        return none
    meta = client.meta if isinstance(getattr(client, "meta", None), dict) else {}
    hit = meta.get(KIT.meta_cache_key)
    if not isinstance(hit, dict) or not isinstance(hit.get("answers"), dict):
        return none
    try:
        return decisions_from_answers(hit["answers"])
    except (TypeError, ValueError):
        return none


def apply_to_tags(tags: List[str], decisions: Dict[str, Optional[bool]]) -> List[str]:
    """Add or remove the upsell/referral chips where Jev decided. Pure."""
    out = list(tags)
    for tag, d in decisions.items():
        if d is None:
            continue
        out = [t for t in out if t != tag]
        if d:
            out.append(tag)
    return out


def needs_ask(client: Any, lifecycle: str, insights: List[Dict[str, Any]]) -> bool:
    """True when the client has something to read and no cached answer for it."""
    state = build_state(lifecycle, insights)
    return bool(state) and KIT.cached(client, KIT.state_hash(state)) is None


def refresh_client(
    db: Optional[Session], client: Any, lifecycle: str, insights: List[Dict[str, Any]], *, rule_tags: List[str]
) -> bool:
    """Worker: ask Jev when the client's recent calls changed. True when Jev answered. Never raises."""
    current = mode()
    if current == "off":
        return False
    state = build_state(lifecycle, insights)
    if not state:
        return False
    h = KIT.state_hash(state)
    if KIT.cached(client, h) is not None:
        return False
    if current == "shadow" and not KIT.shadow_sampled():
        return False
    answers = KIT.ask(state, questions(), org_id=getattr(client, "org_id", None),
                      identity=client_identity(client), subject_id=getattr(client, "id", "?"))
    if answers is None:
        return False
    KIT.store(client, h, answers)
    if current == "shadow":
        d = decisions_from_answers(answers)
        KIT.record_shadow(
            db, org_id=client.org_id, subject_type="client", subject_id=client.id,
            jev_json={"answers": answers, "fields": d},
            baseline_json={"fields": {t: t in rule_tags for t in TAG_FOR.values()}},
        )
    return True


def refresh_account_signals_all_orgs(db: Session, *, batch: int = WORKER_BATCH) -> int:
    """Worker pass over active/offboarding clients with call insights. Commits per org; stops after
    `batch` asks. Returns how many clients Jev answered for."""
    if mode() == "off":
        return 0
    from app.models.client import Client, LifecycleState, lifecycle_state_in
    from app.models.client_call_insight import ClientCallInsight
    from app.services.call_insight_service import _opportunity_tags_from_insight_row, _recent_complete_insights

    org_ids = [r[0] for r in db.query(ClientCallInsight.org_id).filter(ClientCallInsight.status == "complete").distinct().all()]
    asked = attempts = 0
    for org_id in org_ids:
        clients = (
            db.query(Client)
            .filter(Client.org_id == org_id, lifecycle_state_in(LifecycleState.ACTIVE, LifecycleState.OFFBOARDING))
            .all()
        )
        for c in clients:
            if attempts >= batch:
                break
            try:
                rows = _recent_complete_insights(db, org_id, c.id)
                if not rows:
                    continue
                state_val = str(getattr(c.lifecycle_state, "value", c.lifecycle_state)).lower()
                insights = [r.insight_json for r in rows]
                if not needs_ask(c, state_val, insights):
                    continue
                attempts += 1  # failed asks count too, so a Jev outage can't make a pass unbounded
                rule_tags = next((t for t in (_opportunity_tags_from_insight_row(r) for r in rows) if t), [])
                if refresh_client(db, c, state_val, insights, rule_tags=rule_tags):
                    asked += 1
            except Exception:
                LOG.exception("account_signal_jev: client %s skipped", getattr(c, "id", "?"))
        db.commit()
        if attempts >= batch:
            break
    return asked

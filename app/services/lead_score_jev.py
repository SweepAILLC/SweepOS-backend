"""
Jev (TypeSafe) read of buying intent for the lead score.

The deterministic score in lead_score.py counts events (booked, attended,
no-shows, recency). What it can't read is what the lead actually said: quiz
answers, the call-insight synthesis, the coach's notes. Jev answers two typed
questions over that text:

- intent: score over five readiness levels (0 = no interest .. 4 = ready to buy)
- open_objection: noul, P(an objection is still unresolved)

Mode flag JEV_LEAD_SCORE_MODE, like every Jev feature:
- off: nothing is sent (default)
- shadow: Jev is asked, answers go to jev_shadow_results next to the
  deterministic score, the score itself is unchanged
- on: the answers become score factors

Data minimisation: the state goes through typesafe_client.ask, which strips
the lead's name, handle, emails and phones before anything leaves. Answers
below 0.6 confidence are ignored (LLM.md rule). Results are cached on
client.meta keyed by a hash of the state, so the 6-hourly rescoring pass
only calls Jev when the lead's text actually changed.
"""
from __future__ import annotations

import hashlib
import logging
import random
import uuid
from datetime import datetime
from typing import Any, Dict, List, Optional

from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from app.core.config import settings

LOG = logging.getLogger(__name__)

FEATURE = "lead_score"
QUESTION_SET_VERSION = "lead-v1"
MODE_SETTING = "JEV_LEAD_SCORE_MODE"
META_CACHE_KEY = "lead_score_jev"
MIN_CONFIDENCE = 0.6
MIN_STATE_CHARS = 80  # below this there's nothing for Jev to read
MAX_STATE_CHARS = 12000

INTENT_LEVELS = [
    "No interest or need shown",
    "Curious, but no stated problem or goal",
    "Clear problem or goal, no urgency or timeline",
    "Clear goal with a timeline or urgency",
    "Ready to buy: urgency plus budget or decision-maker confirmed",
]
INTENT_POINTS = 25  # top level is worth +25; level 0 is 0
OBJECTION_PENALTY = -5


def questions() -> Dict[str, Dict[str, Any]]:
    from app.services.typesafe_client import noul, score

    return {
        "intent": score(
            "How ready is this prospect to buy a coaching program, based only on what they said "
            "or what the coach recorded about them?",
            INTENT_LEVELS,
        ),
        "open_objection": noul(
            "Has the prospect raised an objection (price, timing, trust, spouse, fit) that is still unresolved?",
            true="An objection was raised and nothing shows it was answered",
            false="No objection, or every objection raised was answered",
        ),
    }


def mode() -> str:
    from app.services.typesafe_client import feature_mode, jev_available

    if not jev_available():
        return "off"
    return feature_mode(MODE_SETTING)


def build_state(client: Any, insight: Optional[Dict[str, Any]]) -> str:
    """Plain-text state for Jev. Only what the lead or coach wrote; no contact fields."""
    parts: List[str] = []
    meta = client.meta if isinstance(getattr(client, "meta", None), dict) else {}
    prospect = meta.get("prospect") if isinstance(meta.get("prospect"), dict) else {}
    for key, value in prospect.items():
        if (key.endswith("answers") or key == "opt_in_data") and isinstance(value, dict):
            lines = [f"- {k}: {v}" for k, v in value.items() if v not in (None, "", [], {})]
            if lines:
                parts.append("Application answers:\n" + "\n".join(lines))
    if isinstance(insight, dict):
        synthesis = insight.get("client_state_synthesis")
        if isinstance(synthesis, str) and synthesis.strip():
            parts.append("Latest sales call summary:\n" + synthesis.strip())
        priorities = insight.get("priorities")
        if isinstance(priorities, list) and priorities:
            parts.append("Their priorities:\n" + "\n".join(f"- {p}" for p in priorities if isinstance(p, str)))
        voice = insight.get("prospect_voice")
        if isinstance(voice, dict):
            phrases = voice.get("phrases_that_resonated")
            if isinstance(phrases, list) and phrases:
                parts.append("Things they said:\n" + "\n".join(f'- "{p}"' for p in phrases if isinstance(p, str)))
    notes = getattr(client, "notes", None)
    if isinstance(notes, str) and notes.strip():
        parts.append("Coach notes:\n" + notes.strip())
    return "\n\n".join(parts)[:MAX_STATE_CHARS]


def _hash(state: str) -> str:
    return hashlib.sha256(f"{QUESTION_SET_VERSION}\n{state}".encode("utf-8")).hexdigest()[:32]


def _cached(client: Any, state_hash: str) -> Optional[Dict[str, Any]]:
    meta = client.meta if isinstance(getattr(client, "meta", None), dict) else {}
    cached = meta.get(META_CACHE_KEY)
    if isinstance(cached, dict) and cached.get("hash") == state_hash and isinstance(cached.get("answers"), dict):
        return cached["answers"]
    return None


def _store_cache(client: Any, state_hash: str, answers: Dict[str, Any]) -> None:
    meta = dict(client.meta) if isinstance(getattr(client, "meta", None), dict) else {}
    meta[META_CACHE_KEY] = {"hash": state_hash, "answers": answers, "at": datetime.utcnow().isoformat() + "Z"}
    client.meta = meta
    try:
        flag_modified(client, "meta")
    except Exception:
        pass  # plain objects in unit tests


def factors_from_answers(answers: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Cached Jev answers → lead-score factors. Low-confidence answers count for nothing."""
    out: List[Dict[str, Any]] = []
    intent = answers.get("intent") or {}
    if float(intent.get("confidence") or 0) >= MIN_CONFIDENCE and intent.get("value") is not None:
        level = max(0.0, min(float(intent["value"]), len(INTENT_LEVELS) - 1))
        pts = round(INTENT_POINTS * level / (len(INTENT_LEVELS) - 1))
        if pts:
            label = INTENT_LEVELS[int(round(level))]
            out.append({
                "key": "jev_intent",
                "label": f"Buying intent: {label.split(':')[0].lower()}",
                "points": pts,
                "detail": f"Jev read of their answers and calls (confidence {float(intent['confidence']):.2f})",
            })
    objection = answers.get("open_objection") or {}
    if float(objection.get("confidence") or 0) >= MIN_CONFIDENCE and float(objection.get("value") or 0) >= 0.5:
        out.append({
            "key": "jev_objection",
            "label": "Unresolved objection",
            "points": OBJECTION_PENALTY,
            "detail": f"Jev read (P={float(objection['value']):.2f})",
        })
    return out


def _identity(client: Any):
    from app.services.typesafe_client import Identity

    names = [n for n in (getattr(client, "first_name", None), getattr(client, "last_name", None)) if n]
    full = " ".join(names)
    handles = [h for h in (getattr(client, "instagram", None),) if h]
    return Identity(client_names=[full, *names] if full else names, other_terms=handles)


def jev_factors_for(
    db: Optional[Session],
    client: Any,
    insight: Optional[Dict[str, Any]],
    *,
    deterministic_score: int,
    allow_call: bool,
) -> List[Dict[str, Any]]:
    """
    Jev factors to add to the score (empty unless mode is 'on'). Calls Jev only
    when allow_call (the worker pass) and the state changed since the last call.
    Never raises: any failure leaves the deterministic score as it is.
    """
    current = mode()
    if current == "off":
        return []
    state = build_state(client, insight)
    if len(state) < MIN_STATE_CHARS:
        return []
    state_hash = _hash(state)
    answers = _cached(client, state_hash)
    if answers is None and allow_call:
        if current == "shadow" and random.random() > float(settings.JEV_SHADOW_SAMPLE_RATE or 0):
            return []
        try:
            from app.services.typesafe_client import JevUnavailableError, ask

            result = ask(
                state,
                questions(),
                org_id=getattr(client, "org_id", None),
                feature=FEATURE,
                question_set_version=QUESTION_SET_VERSION,
                identity=_identity(client),
            )
            answers = result.to_json()["answers"]
            _store_cache(client, state_hash, answers)
        except JevUnavailableError as e:
            LOG.info("jev lead score unavailable for %s: %s", getattr(client, "id", "?"), e)
            return []
        except Exception:
            LOG.exception("jev lead score failed for %s", getattr(client, "id", "?"))
            return []
        if current == "shadow":
            _record_shadow(db, client, answers, deterministic_score)
    if answers is None or current != "on":
        return []
    return factors_from_answers(answers)


def _record_shadow(db: Optional[Session], client: Any, answers: Dict[str, Any], deterministic_score: int) -> None:
    if db is None:
        return
    try:
        from app.models.jev_shadow_result import JevShadowResult

        with db.begin_nested():
            db.add(JevShadowResult(
                id=uuid.uuid4(),
                org_id=client.org_id,
                feature=FEATURE,
                subject_type="client",
                subject_id=str(client.id),
                question_set_version=QUESTION_SET_VERSION,
                jev_json={"answers": answers, "would_add": factors_from_answers(answers)},
                llm_json={"deterministic_score": deterministic_score},
            ))
    except Exception:
        LOG.exception("jev lead score shadow write failed")

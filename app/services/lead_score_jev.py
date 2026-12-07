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

import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from sqlalchemy.orm import Session

from app.services.jev_feature import JevFeature, client_identity

LOG = logging.getLogger(__name__)

FEATURE = "lead_score"
QUESTION_SET_VERSION = "lead-v1.1"  # v1.1: state carries the "Lead facts" block (lead metadata)
MODE_SETTING = "JEV_LEAD_SCORE_MODE"
META_CACHE_KEY = "lead_score_jev"
KIT = JevFeature(FEATURE, QUESTION_SET_VERSION, MODE_SETTING, META_CACHE_KEY)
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
            "How ready is this prospect to buy a coaching program, based on what they said, what the "
            "coach recorded about them, and the lead facts (how they came in, calls booked, attended "
            "or missed, how recently they were active, the last call's outcome)?",
            INTENT_LEVELS,
        ),
        "open_objection": noul(
            "Has the prospect raised an objection (price, timing, trust, spouse, fit) that is still unresolved?",
            true="An objection was raised and nothing shows it was answered",
            false="No objection, or every objection raised was answered",
        ),
    }


def mode() -> str:
    return KIT.mode()


def _age_bucket(then: Any, now: datetime) -> Optional[str]:
    """Coarse buckets, so the state (and its cache hash) doesn't change every day."""
    if not isinstance(then, datetime):
        return None
    if then.tzinfo is not None:
        then = then.astimezone(timezone.utc).replace(tzinfo=None)
    days = (now - then).days
    for limit, label in ((3, "within 3 days"), (7, "within a week"), (14, "within 2 weeks"), (30, "within a month"), (90, "1-3 months ago")):
        if days <= limit:
            return label
    return "over 3 months ago"


def lead_facts(client: Any, insight: Optional[Dict[str, Any]], signals: Any = None,
               now: Optional[datetime] = None) -> List[str]:
    """Lead metadata as plain facts: stage, source, call history, recency, last call's outcome,
    objections and follow-up. No contact fields, names, money amounts or exact dates."""
    now = now or datetime.utcnow()
    if now.tzinfo is not None:
        now = now.astimezone(timezone.utc).replace(tzinfo=None)
    facts: List[str] = []
    stage = getattr(client, "lifecycle_state", None)
    stage = getattr(stage, "value", stage)
    if stage:
        facts.append(f"Pipeline stage: {str(stage).lower().replace('_', ' ')}")
    channel = getattr(client, "source_channel", None)
    if channel:
        facts.append(f"Came in through: {channel}")
    if signals is not None:
        if getattr(signals, "application_submitted", False):
            facts.append("Submitted a funnel application")
        elif getattr(signals, "via_tracked_funnel", False):
            facts.append("Opted in through a tracked funnel, no application")
        facts.append(
            f"Sales calls: {int(signals.sales_calls_booked)} booked, {int(signals.sales_calls_attended)} attended, "
            f"{int(signals.no_shows)} missed"
        )
        tags = [t for t in (signals.insight_tags or []) if t]
        if tags:
            facts.append("Call insight tags: " + ", ".join(sorted(set(map(str, tags)))[:8]))
    joined = _age_bucket(getattr(client, "opted_in_at", None) or getattr(client, "created_at", None), now)
    if joined:
        facts.append(f"Became a lead: {joined}")
    active = _age_bucket(getattr(client, "last_activity_at", None), now)
    if active:
        facts.append(f"Last activity: {active}")
    dc = insight.get("deal_context") if isinstance(insight, dict) and isinstance(insight.get("deal_context"), dict) else {}
    if dc.get("call_type"):
        facts.append(f"Last call type: {str(dc['call_type']).replace('_', ' ')}")
    if dc.get("outcome"):
        facts.append(f"Last call outcome: {str(dc['outcome']).replace('_', ' ')}")
    objections = [o for o in (dc.get("objections") or []) if isinstance(o, dict)]
    if objections:
        facts.append("Objections on the last call: " + "; ".join(
            f"{str(o.get('category') or 'other').replace('_', ' ')} ({'resolved' if o.get('resolved') else 'unresolved'})"
            for o in objections[:6]
        ))
    for label, key in (("Why it didn't close", "why_not_closed"), ("Agreed next move", "next_move")):
        v = str(dc.get(key) or "").strip()
        if v:
            facts.append(f"{label}: {v[:280]}")
    fu = insight.get("lead_follow_up") if isinstance(insight, dict) and isinstance(insight.get("lead_follow_up"), dict) else {}
    if fu:
        facts.append("Follow-up date agreed on the call: " + ("yes" if fu.get("confirmed_on_call") else "no"))
    return facts


def build_state(client: Any, insight: Optional[Dict[str, Any]], signals: Any = None,
                now: Optional[datetime] = None) -> str:
    """Plain-text state for Jev: what the lead or coach wrote, then the lead facts. No contact fields."""
    content = _written_state(client, insight)
    facts = lead_facts(client, insight, signals, now)
    if not content:
        return ""  # facts alone are already scored by the deterministic factors
    state = content + ("\n\nLead facts:\n" + "\n".join(f"- {f}" for f in facts) if facts else "")
    return state[:MAX_STATE_CHARS]


def _written_state(client: Any, insight: Optional[Dict[str, Any]]) -> str:
    """What the lead or coach wrote (application answers, call summary, quotes, notes)."""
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
    text = "\n\n".join(parts)[:MAX_STATE_CHARS]
    return text if len(text) >= MIN_STATE_CHARS else ""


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


def jev_factors_for(
    db: Optional[Session],
    client: Any,
    insight: Optional[Dict[str, Any]],
    *,
    deterministic_score: int,
    allow_call: bool,
    signals: Any = None,
) -> List[Dict[str, Any]]:
    """
    Jev factors to add to the score (empty unless mode is 'on'). Calls Jev only
    when allow_call (the worker pass) and the state changed since the last call.
    Never raises: any failure leaves the deterministic score as it is.
    """
    current = mode()
    if current == "off":
        return []
    state = build_state(client, insight, signals)
    if not state:
        return []
    state_hash = KIT.state_hash(state)
    answers = KIT.cached(client, state_hash)
    if answers is None and allow_call:
        if current == "shadow" and not KIT.shadow_sampled():
            return []
        answers = KIT.ask(
            state, questions(), org_id=getattr(client, "org_id", None),
            identity=client_identity(client), subject_id=getattr(client, "id", "?"),
        )
        if answers is None:
            return []
        KIT.store(client, state_hash, answers)
        if current == "shadow":
            KIT.record_shadow(
                db, org_id=client.org_id, subject_type="client", subject_id=client.id,
                jev_json={"answers": answers, "would_add": factors_from_answers(answers)},
                baseline_json={"deterministic_score": deterministic_score},
            )
    if answers is None or current != "on":
        return []
    return factors_from_answers(answers)

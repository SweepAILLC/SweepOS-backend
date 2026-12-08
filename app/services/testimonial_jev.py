"""
Jev (TypeSafe) read of whether a paying client has testimonial-worthy results.

The rule-based bar in roi_signal_validation.evaluate_testimonial_bar counts wins by pattern
(money, %, clients...) and matches them to the offer's promise by shared words. It can't
tell "closed 3 clients" from "described a plan to close 3 clients", or see that "lost 12 lbs"
is exactly what a fat-loss offer promises when no word overlaps. Jev reads the same win
statements next to the core offer and answers two typed questions:

- results: score over five levels (0 = no concrete result .. 4 = several life/business-changing results)
- offer_fit: noul, P(the results are the outcome the offer promises); asked only when the
  org has written a promise (Intelligence -> Offers & Ladder)

Decision: testimonial-worthy when results >= RESULTS_BAR and, with a promise on file,
offer_fit >= 0.5. An answer under 0.6 confidence means no Jev decision, and the rule-based
bar decides (LLM.md rule).

Mode flag JEV_TESTIMONIAL_MODE, like every Jev feature:
- off: nothing is sent (default)
- shadow: the worker asks Jev and records its decision in jev_shadow_results next to the
  rule-based one; the board keeps using the rules
- on: the board's testimonial chip (and so account priority on the frontend) follows Jev

Only the worker pass calls Jev; board reads use the answer cached on client.meta, keyed by a
hash of the state, so a client is re-sent only when its wins or the offer change. The state
goes through typesafe_client.ask, which strips the client's name and handle.
"""
from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from sqlalchemy.orm import Session

from app.services.jev_feature import JevFeature, client_identity

LOG = logging.getLogger(__name__)

FEATURE = "testimonial"
QUESTION_SET_VERSION = "testimonial-v1"
MODE_SETTING = "JEV_TESTIMONIAL_MODE"
META_CACHE_KEY = "testimonial_jev"
KIT = JevFeature(FEATURE, QUESTION_SET_VERSION, MODE_SETTING, META_CACHE_KEY)
MIN_CONFIDENCE = 0.6
RESULTS_BAR = 2.5  # between "one concrete result" (2) and "several" (3)
MAX_WINS = 25
MAX_STATE_CHARS = 8000
WORKER_BATCH = 200

RESULT_LEVELS = [
    "No concrete result yet: plans, intentions, targets or effort only",
    "Soft progress only: clarity, mindset, habits, nothing measurable",
    "One concrete, measurable result",
    "Several concrete, measurable results",
    "Several concrete results that changed their business or life",
]


def questions(has_promise: bool) -> Dict[str, Dict[str, Any]]:
    from app.services.typesafe_client import noul, score

    q = {
        "results": score(
            "How big are the results this client has actually achieved, judged only from the results "
            "listed? Payments the client made to the coach, plans and targets are not results.",
            RESULT_LEVELS,
        ),
    }
    if has_promise:
        q["offer_fit"] = noul(
            "Do the client's achieved results deliver the outcome the coaching offer promises?",
            true="The results are the promised outcome, or clear measurable steps toward it",
            false="The results are unrelated to the promised outcome, or nothing has been achieved",
        )
    return q


def mode() -> str:
    return KIT.mode()


def build_state(core_offer: Optional[Dict[str, Any]], win_texts: List[str]) -> str:
    """The offer and the client's reported wins. No contact fields."""
    seen = set()
    wins: List[str] = []
    for w in win_texts:
        key = " ".join(str(w).lower().split())
        if key and key not in seen:
            seen.add(key)
            wins.append(str(w).strip())
    if not wins:
        return ""
    offer = core_offer if isinstance(core_offer, dict) else {}
    lines: List[str] = []
    if offer.get("name"):
        lines.append(f"Coaching offer: {offer['name']}")
    if offer.get("promise"):
        lines.append(f"Outcome the offer promises: {offer['promise']}")
    lines.append("Results reported on this client's coaching calls:")
    lines.extend(f"- {w}" for w in wins[:MAX_WINS])
    return "\n".join(lines)[:MAX_STATE_CHARS]


def decision_from_answers(answers: Dict[str, Any], *, has_promise: bool) -> Optional[bool]:
    """Jev answers → testimonial-worthy, or None when Jev isn't confident enough to decide."""
    results = answers.get("results") or {}
    if float(results.get("confidence") or 0) < MIN_CONFIDENCE or results.get("value") is None:
        return None
    big_enough = float(results["value"]) >= RESULTS_BAR
    if not has_promise:
        return big_enough
    if not big_enough:
        return False  # small results: the offer read doesn't matter
    fit = answers.get("offer_fit") or {}
    if float(fit.get("confidence") or 0) < MIN_CONFIDENCE or fit.get("value") is None:
        return None
    return float(fit["value"]) >= 0.5


def cached_decision(client: Any, core_offer: Optional[Dict[str, Any]], win_texts: List[str]) -> Optional[bool]:
    """Board read path: Jev's decision for the client's current wins, only in mode 'on' and
    once the worker has asked. Never calls Jev."""
    if mode() != "on":
        return None
    state = build_state(core_offer, win_texts)
    if not state:
        return None
    answers = KIT.cached(client, KIT.state_hash(state))
    if answers is None:
        return None
    return decision_from_answers(answers, has_promise=bool((core_offer or {}).get("promise")))


def refresh_client(
    db: Optional[Session],
    client: Any,
    core_offer: Optional[Dict[str, Any]],
    win_texts: List[str],
    *,
    rule_decision: bool,
) -> bool:
    """Worker: ask Jev when the client's state changed since the last ask. Returns True when
    Jev answered. Never raises."""
    current = mode()
    if current == "off":
        return False
    state = build_state(core_offer, win_texts)
    if not state:
        return False
    state_hash = KIT.state_hash(state)
    if KIT.cached(client, state_hash) is not None:
        return False
    if current == "shadow" and not KIT.shadow_sampled():
        return False
    has_promise = bool((core_offer or {}).get("promise"))
    answers = KIT.ask(
        state, questions(has_promise), org_id=getattr(client, "org_id", None),
        identity=client_identity(client), subject_id=getattr(client, "id", "?"),
    )
    if answers is None:
        return False
    KIT.store(client, state_hash, answers)
    if current == "shadow":
        KIT.record_shadow(
            db, org_id=client.org_id, subject_type="client", subject_id=client.id,
            jev_json={"answers": answers, "decision": decision_from_answers(answers, has_promise=has_promise)},
            baseline_json={"rule_decision": rule_decision},
        )
    return True


def refresh_testimonial_reads_all_orgs(db: Session, *, batch: int = WORKER_BATCH) -> int:
    """Worker pass: Jev read for paying clients (active, offboarding, dead) whose wins changed.
    Returns how many clients Jev answered for. Commits per org; stops after `batch` asks."""
    if mode() == "off":
        return 0
    from app.models.client import Client, LifecycleState, lifecycle_state_in
    from app.models.client_call_insight import ClientCallInsight
    from app.services.call_insight_service import _client_win_texts, _recent_complete_insights
    from app.services.offer_ladder import resolve_org_offer_ladder
    from app.services.roi_signal_validation import evaluate_testimonial_bar, offer_outcome_terms

    org_ids = [
        r[0]
        for r in db.query(ClientCallInsight.org_id).filter(ClientCallInsight.status == "complete").distinct().all()
    ]
    asked = 0
    for org_id in org_ids:
        ladder = resolve_org_offer_ladder(db, org_id)
        core = ladder.get("core_offer") if isinstance(ladder, dict) else None
        terms = offer_outcome_terms(ladder)
        clients = (
            db.query(Client)
            .filter(
                Client.org_id == org_id,
                lifecycle_state_in(LifecycleState.ACTIVE, LifecycleState.OFFBOARDING, LifecycleState.DEAD),
            )
            .all()
        )
        for c in clients:
            wins = _client_win_texts(c, _recent_complete_insights(db, org_id, c.id))
            if not wins:
                continue
            rule = bool(evaluate_testimonial_bar(wins, terms)["worthy"])
            if refresh_client(db, c, core, wins, rule_decision=rule):
                asked += 1
        db.commit()
        if asked >= batch:
            break
    return asked

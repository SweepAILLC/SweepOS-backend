"""
Sales call grading split (Jev PRD issues 11-12): Jev scores, code does the arithmetic, the LLM writes.

Today one LLM call reads the Fathom summary plus the first 8,000 characters of the transcript
(_build_library_user_payload) and both scores the rubric and writes the coaching. On a long call
the pitch and close are past that cut, so they are graded from the summary alone, and the scores
drift run to run.

Stage A (Jev, question set cl-v1.0) reads the summary and the whole stored transcript (Fathom
ingest keeps up to 24,000 characters; Jev takes up to JEV_MAX_STATE_CHARS) and answers:
- substantive: is there a real sales conversation to grade
- discovery_occurred / pitch_occurred / objections_occurred
- the 14 rubric dimensions (5 discovery, 5 pitch, 4 objection handling) as Scores over five
  levels anchored on the SOP text (call_library_ai.DISCOVERY_AUDIT_SOP etc.)
- cash_collected_on_call / verbally_agreed_not_paid

Aggregation is pure: level 0-4 -> 2/4/6/8/10; block score = mean(dimension) x 10, the same as
sum(dim x 20) for 5 dimensions and sum(dim x 25) for 4; call_score = mean of present blocks, the
same rule as call_library_ai._infer_missing_call_score. A dimension under MIN_DIM_CONFIDENCE is
uncertain and left out of its block; a block with no certain dimension keeps the LLM's score.

Stage B is the existing narrative prompt with the scoring arithmetic removed and Stage A's
decisions given as FIXED_FACTS (prompt_version v2.0-jevB). A call Jev reads as not substantive
(p < JEV_SUBSTANTIVE_MIN) gets no LLM call and no report, as a non-substantive LLM report does today.

Mode flag JEV_CALL_LIBRARY_MODE:
- off (default): today's single LLM call
- shadow: the LLM report is served; Stage A runs beside it and a shadow row compares score bands,
  occurrence and cash decisions
- on: the split. Any Jev failure, refusal or missing approval falls back to today's call.

Client and attendee names are redacted before anything is sent (typesafe_client.ask).
"""
from __future__ import annotations

import logging
from typing import Any, Dict, Iterable, List, Optional

from app.core.config import settings
from app.services.jev_feature import JevFeature, client_identity

LOG = logging.getLogger(__name__)

FEATURE = "call_library"
QUESTION_SET_VERSION = "cl-v1.0"
KIT = JevFeature(FEATURE, QUESTION_SET_VERSION, "JEV_CALL_LIBRARY_MODE", "call_library_jev")
MIN_DIM_CONFIDENCE = 0.5
LEVEL_POINTS = [2, 4, 6, 8, 10]

DIMENSIONS: Dict[str, Dict[str, Dict[str, Any]]] = {
    "discovery": {
        "pain_identification": {
            "q": "Did the salesperson find the prospect's ROOT pain, or accept the surface complaint?",
            "levels": [
                "Pain not identified",
                "Accepted the first answer; no probing",
                "Surface pain only, one follow-up probe",
                "Real pain found through probing, not fully confirmed by the prospect",
                "Root pain named explicitly after probing and confirmed by the prospect",
            ],
        },
        "pain_impact": {
            "q": "Did the salesperson understand how the pain shows up in the prospect's daily life (specific scenes, moments, relationships)?",
            "levels": [
                "Impact not addressed",
                "Impact mentioned but not explored",
                "General impact acknowledged, no specific scenes or moments",
                "Some specific moments or relationships named",
                "A specific scene or moment named; daily impact both emotional and concrete",
            ],
        },
        "tangible_goals": {
            "q": "Are the prospect's goals specific and measurable (a number and a timeframe) and supplied by the prospect, not suggested by the salesperson?",
            "levels": [
                "Goals not identified",
                "Vague goals accepted",
                "Goals discussed but not pushed to specifics",
                "One goal quantified with a number and timeframe",
                "Two or more goals fully quantified, owned by the prospect",
            ],
        },
        "intangible_goals": {
            "q": "Were the emotional and identity stakes (family, identity, legacy, freedom, confidence) behind the tangible goal surfaced?",
            "levels": [
                "No intangible goals surfaced",
                "Logical reasons only",
                "An emotional undertone is present but never named",
                "One intangible goal named",
                "Two or more intangible goals named in the prospect's own emotional language",
            ],
        },
        "rapport_trust_authority": {
            "q": "Did the salesperson create safety for honesty and show mastery through their questions (not by listing credentials)?",
            "levels": [
                "Interrogation, or discovery skipped",
                "Transactional: prospect gave information but was not open",
                "Comfortable but surface-level",
                "Rapport and trust present; authority shown at least once",
                "Prospect clearly felt heard; mastery shown through questions; emotional safety",
            ],
        },
    },
    "pitch": {
        "pain_weaving": {
            "q": "Did the salesperson carry the prospect's specific pains from discovery (their words, root pain) into the pitch?",
            "levels": [
                "Generic pitch or credentials first; no callback to discovery",
                "One vague nod to what the prospect said",
                "Some discovery points referenced, mostly generic",
                "Most key pains woven in, partly in the prospect's words",
                "Root pain and the prospect's own words carried throughout the pitch",
            ],
        },
        "natural_solution_framing": {
            "q": "Were the deliverables presented as the logical next step for this prospect rather than a hard pivot or feature dump?",
            "levels": [
                "Feature dump or hard pivot; would work for anyone",
                "Mostly features, little tie to this prospect",
                "Partly framed around the prospect, partly a list",
                "Mostly framed as the answer to this prospect's situation",
                "Offer felt like the obvious next step; would not work if the prospect's details were removed",
            ],
        },
        "goal_bridge": {
            "q": "Did the salesperson tie the prospect's tangible and intangible goals to the offer's outcomes?",
            "levels": [
                "Goals not connected to the offer",
                "Goals mentioned in passing",
                "Tangible goals tied to the offer, intangible ones ignored",
                "Most goals tied to outcomes",
                "Both tangible and intangible goals clearly bridged to the offer's outcomes",
            ],
        },
        "positioning_clarity": {
            "q": "Was there a clear mechanism, differentiation, and why this approach beats the alternatives?",
            "levels": [
                "No mechanism or differentiation",
                "Vague claims only",
                "Mechanism named but not why it is different",
                "Clear mechanism with some differentiation",
                "Clear mechanism, differentiation and why-this-not-alternatives",
            ],
        },
        "credibility_in_context": {
            "q": "Was relevant proof given at the right moment, rather than credential-dumping?",
            "levels": [
                "No proof, or a credential dump",
                "Proof given but irrelevant to this prospect",
                "Some relevant proof, poorly timed",
                "Relevant proof at a reasonable moment",
                "Proof that matches the prospect's situation, at the moment it removes doubt",
            ],
        },
    },
    "objection": {
        "fear_handled_first": {
            "q": "Was the emotional (fear) layer of objections addressed before logistics, discounts or scheduling?",
            "levels": [
                "Went straight to logistics or discounts",
                "Fear acknowledged only after logistics",
                "Mixed: sometimes fear first",
                "Fear addressed first for most objections",
                "Fear addressed first every time before any logistics",
            ],
        },
        "classification_accuracy": {
            "q": "Did the salesperson correctly tell fear-based objections from logistics ones?",
            "levels": [
                "Treated every objection as logistics (or as fear) regardless",
                "Mostly misread",
                "Some right, some wrong",
                "Mostly right",
                "Every objection correctly read as fear, logistics or mixed",
            ],
        },
        "sop_path_adherence": {
            "q": "Did the salesperson follow the objection decision-tree questions rather than generic rebuttals?",
            "levels": [
                "Generic rebuttals only",
                "One SOP question attempted",
                "Partial path followed",
                "Most of the path followed",
                "Full decision-tree path followed for each objection",
            ],
        },
        "resolution_quality": {
            "q": "Did objection handling move the deal forward rather than stall it?",
            "levels": [
                "Objections stalled or killed the deal",
                "Mostly stalled",
                "Neither moved forward nor stalled",
                "Mostly moved forward",
                "Objections resolved and the deal moved forward",
            ],
        },
    },
}
BLOCKS = {"discovery": ("discovery_audit", "discovery_score", "discovery_summary"),
          "pitch": ("pitching_audit", "pitch_score", "pitch_summary"),
          "objection": ("objection_handling_audit", "objection_score", "objection_summary")}
OCCURRED = {"discovery": "discovery_occurred", "pitch": "pitch_occurred", "objection": "objections_occurred"}
NOTHING_FOUND = "Nothing found on this call."


def mode() -> str:
    return KIT.mode()


def questions() -> Dict[str, Dict[str, Any]]:
    from app.services.typesafe_client import noul, score

    q: Dict[str, Dict[str, Any]] = {
        "substantive": noul(
            "Is this a real sales conversation with a prospect that can be graded?",
            true="A salesperson and a prospect discuss the prospect's situation and/or an offer",
            false="Too short, a no-show, a test, internal chat, or a call with no sales conversation",
        ),
        "discovery_occurred": noul("Did the salesperson ask the prospect about their situation, problems or goals?"),
        "pitch_occurred": noul("Did the salesperson present a paid offer, program or price to the prospect?"),
        "objections_occurred": noul("Did the prospect raise any objection or hesitation about buying?"),
        "cash_collected_on_call": noul(
            "Was payment actually processed or confirmed as received DURING this call?",
            true="A card charged live, a payment confirmation shared, an invoice paid and confirmed on the call",
            false="No payment, or only a promise to pay later, an invoice to be paid after the call, or a plan not yet charged",
        ),
        "verbally_agreed_not_paid": noul(
            "Did the prospect agree to buy, with payment happening after the call?",
            true="They said yes, but payment is later, invoiced or 'I'll send it tonight'",
            false="No agreement to buy, or payment was collected on the call",
        ),
    }
    for block, dims in DIMENSIONS.items():
        for dim, spec in dims.items():
            q[f"{block}__{dim}"] = score(spec["q"], spec["levels"])
    return q


def build_state(summary: str, transcript: str) -> str:
    max_chars = int(getattr(settings, "JEV_MAX_STATE_CHARS", 110000) or 110000) - 2000
    parts = []
    if (summary or "").strip():
        parts.append("CALL SUMMARY:\n" + summary.strip()[:6000])
    if (transcript or "").strip():
        parts.append("TRANSCRIPT:\n" + transcript.strip())
    return "\n\n".join(parts)[:max_chars]


def record_identity(rec: Any, client: Any = None):
    """Client name/handle from the CRM; every other attendee on the Fathom record as coach side."""
    from app.services.typesafe_client import Identity

    base = client_identity(client) if client is not None else Identity()
    lowered = {str(n).lower() for n in base.client_names}
    coach = [
        str(name)
        for a in (getattr(rec, "attendees_json", None) or [])
        if isinstance(a, dict) and (name := a.get("name") or a.get("display_name")) and str(name).lower() not in lowered
    ]
    return Identity(client_names=list(base.client_names), coach_names=coach, other_terms=list(base.other_terms))


# ------------------------------------------------------------------ aggregation (pure)


def _p(answers: Dict[str, Any], key: str) -> Optional[float]:
    a = answers.get(key)
    if not isinstance(a, dict) or a.get("value") is None:
        return None
    try:
        return float(a["value"])
    except (TypeError, ValueError):
        return None


def _flag(answers: Dict[str, Any], key: str) -> Optional[bool]:
    """True / False when Jev is clear (>= JEV_TAG_ON / < JEV_TAG_OFF), else None."""
    p = _p(answers, key)
    if p is None:
        return None
    if p >= float(settings.JEV_TAG_ON):
        return True
    if p < float(settings.JEV_TAG_OFF):
        return False
    return None


def dimension_points(answer: Any) -> Optional[int]:
    """A Score answer -> 2/4/6/8/10, or None when missing or under MIN_DIM_CONFIDENCE."""
    if not isinstance(answer, dict) or answer.get("value") is None:
        return None
    if float(answer.get("confidence") or 0) < MIN_DIM_CONFIDENCE:
        return None
    level = int(round(max(0.0, min(4.0, float(answer["value"])))))
    return LEVEL_POINTS[level]


def aggregate(answers: Dict[str, Any]) -> Dict[str, Any]:
    """Stage A answers -> {blocks: {block: {occurred, score, dimensions}}, call_score, deal, uncertain}."""
    blocks: Dict[str, Any] = {}
    uncertain: List[str] = []
    for block, dims in DIMENSIONS.items():
        occurred = _flag(answers, OCCURRED[block])
        if occurred is None:
            uncertain.append(OCCURRED[block])
        points: Dict[str, Optional[int]] = {}
        for dim in dims:
            pts = dimension_points(answers.get(f"{block}__{dim}"))
            points[dim] = pts
            if pts is None and f"{block}__{dim}" in answers:
                uncertain.append(f"{block}__{dim}")
        present = [v for v in points.values() if v is not None]
        score_val = round(sum(present) / len(present) * 10.0, 1) if present and occurred is not False else None
        blocks[block] = {"occurred": occurred, "score": score_val, "dimensions": points}
    scored = [b["score"] for b in blocks.values() if b["occurred"] and b["score"] is not None]
    call_score = round(sum(scored) / len(scored), 1) if scored else None
    deal = {k: _flag(answers, k) for k in ("cash_collected_on_call", "verbally_agreed_not_paid")}
    if deal["cash_collected_on_call"]:
        deal["verbally_agreed_not_paid"] = False  # mutually exclusive, cash wins
    uncertain += [k for k, v in deal.items() if v is None]
    return {"blocks": blocks, "call_score": call_score, "deal": deal, "uncertain": uncertain,
            "substantive": _p(answers, "substantive")}


def is_low_signal(answers: Dict[str, Any]) -> bool:
    p = _p(answers, "substantive")
    return p is not None and p < float(settings.JEV_SUBSTANTIVE_MIN)


def facts_for_stage_b(agg: Dict[str, Any]) -> str:
    lines: List[str] = []
    for block, (key, score_key, _) in BLOCKS.items():
        b = agg["blocks"][block]
        if b["occurred"] is False:
            lines.append(f"- {key}: none on this call; omit {key}")
        elif b["occurred"] and b["score"] is not None:
            dims = ", ".join(f"{d}={v}/10" for d, v in b["dimensions"].items() if v is not None)
            lines.append(f"- {key}.{score_key} = {b['score']:g} ({dims})")
    if agg["call_score"] is not None:
        lines.append(f"- call_score = {agg['call_score']:g}")
    for k, v in agg["deal"].items():
        if v is not None:
            lines.append(f"- deal_outcome.{k} = {'true' if v else 'false'}")
    if not lines:
        return ""
    return (
        "FIXED_FACTS (scored separately from the full transcript; do not re-score or contradict them. "
        "Write each summary so it explains these scores: name the strong and weak dimensions and quote "
        "the transcript):\n" + "\n".join(lines)
    )


def merge_into_report(report: Dict[str, Any], agg: Dict[str, Any], answers: Dict[str, Any]) -> Dict[str, Any]:
    """Jev's scores, occurrences and cash flags win where Jev decided; prose stays the LLM's. Pure."""
    import copy

    out = copy.deepcopy(report)
    for block, (key, score_key, summary_key) in BLOCKS.items():
        b = agg["blocks"][block]
        sec = out.get(key) if isinstance(out.get(key), dict) else {}
        if b["occurred"] is False:
            sec = {**sec, score_key: None, summary_key: NOTHING_FOUND}
            if block == "objection":
                sec["objections"] = []
        elif b["occurred"] and b["score"] is not None:
            sec = {**sec, score_key: b["score"]}
        out[key] = sec
    if agg["call_score"] is not None:
        out["call_score"] = agg["call_score"]
    deal = out.get("deal_outcome") if isinstance(out.get("deal_outcome"), dict) else {}
    for k, v in agg["deal"].items():
        if v is not None:
            deal[k] = v
    if deal.get("cash_collected_on_call") is False:
        deal["amount"] = None
        deal["payment_confirmation"] = ""
    out["deal_outcome"] = deal
    out["jev"] = {
        "question_set_version": QUESTION_SET_VERSION,
        "dimensions": {blk: b["dimensions"] for blk, b in agg["blocks"].items()},
        "probabilities": {k: (a.get("probabilities") or {}) for k, a in answers.items() if isinstance(a, dict)},
        "uncertain": agg["uncertain"],
    }
    return out


def _band(score: Any) -> Optional[str]:
    if score is None:
        return None
    s = float(score)
    return "low" if s < 40 else "mid" if s < 70 else "high"


def comparable_fields(report: Optional[Dict[str, Any]] = None, agg: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Score bands, occurrence and cash decisions, for the shadow comparison."""
    if agg is not None:
        f: Dict[str, Any] = {}
        for block, (key, _, _) in BLOCKS.items():
            b = agg["blocks"][block]
            f[f"{block}_occurred"] = b["occurred"]
            f[f"{block}_band"] = _band(b["score"]) if b["occurred"] else None
        f["call_band"] = _band(agg["call_score"])
        f.update(agg["deal"])
        return f
    r = report or {}
    f = {}
    for block, (key, score_key, summary_key) in BLOCKS.items():
        sec = r.get(key) if isinstance(r.get(key), dict) else {}
        occurred = not (sec.get(score_key) is None and (sec.get(summary_key) or "") == NOTHING_FOUND)
        f[f"{block}_occurred"] = occurred
        f[f"{block}_band"] = _band(sec.get(score_key)) if occurred else None
    f["call_band"] = _band(r.get("call_score"))
    d = r.get("deal_outcome") if isinstance(r.get("deal_outcome"), dict) else {}
    f["cash_collected_on_call"] = bool(d.get("cash_collected_on_call"))
    f["verbally_agreed_not_paid"] = bool(d.get("verbally_agreed_not_paid"))
    return f


# ------------------------------------------------------------------ orchestration


def run_sales_report(
    *,
    transcript: str,
    summary: str,
    org_id: Any,
    discovery_audit_sop: Optional[str] = None,
    pitching_sop: Optional[str] = None,
    objection_handling_sop: Optional[str] = None,
    rec: Any = None,
    client: Any = None,
    db: Any = None,
    subject_id: Any = "?",
) -> Optional[Dict[str, Any]]:
    """Drop-in for call_library_ai.generate_call_library_report, honouring JEV_CALL_LIBRARY_MODE."""
    from app.services import call_library_ai as cla

    def llm(facts: str = "") -> Optional[Dict[str, Any]]:
        return cla.generate_call_library_report(
            transcript=transcript, summary=summary, org_id=org_id,
            discovery_audit_sop=discovery_audit_sop, pitching_sop=pitching_sop,
            objection_handling_sop=objection_handling_sop, jev_facts=facts,
        )

    m = mode()
    if m == "off":
        return llm()
    state = build_state(summary, transcript)
    if not state:
        return llm()

    def stage_a() -> Optional[Dict[str, Any]]:
        return KIT.ask(state, questions(), org_id=org_id, identity=record_identity(rec, client), subject_id=subject_id)

    if m == "shadow":
        report = llm()
        if KIT.shadow_sampled():
            answers = stage_a()
            if answers is not None:
                agg = aggregate(answers)
                KIT.record_shadow(
                    db, org_id=org_id, subject_type="fathom_call_record", subject_id=subject_id,
                    jev_json={"fields": comparable_fields(agg=agg), "decision": not is_low_signal(answers),
                              "scores": {b: v["score"] for b, v in agg["blocks"].items()}, "call_score": agg["call_score"],
                              "uncertain": agg["uncertain"]},
                    baseline_json={"fields": comparable_fields(report=report) if report else {},
                                   "decision": report is not None,
                                   "scores": {b: (report or {}).get(k, {}).get(s) for b, (k, s, _) in BLOCKS.items()},
                                   "call_score": (report or {}).get("call_score")},
                )
        return report

    answers = stage_a()
    if answers is None:
        return llm()
    if is_low_signal(answers):
        LOG.info("call_library jev: not substantive, LLM skipped for %s", subject_id)
        return None
    agg = aggregate(answers)
    report = llm(facts_for_stage_b(agg))
    if report is None:
        return None
    return merge_into_report(report, agg, answers)

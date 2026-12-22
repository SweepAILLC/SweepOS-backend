"""
Call insight split (Jev PRD, issues 7 and 8).

Stage A (Jev) answers every closed-set judgment in a call insight: does the call have substance,
call type, outcome, opportunity tags, ROI signals, objection categories, whether a follow-up was
agreed. Stage B (the existing LLM prompt, compute_call_insight_json) writes only prose and
quotes, with Stage A's answers given as fixed facts, and is skipped entirely when Stage A says
the call has no substance. merge_jev_into_insight makes Jev win over the LLM on every field it
decided, then the service's normal validation (validate_and_normalize_insight_json,
apply_roi_validation) runs unchanged.

JEV_CALL_INSIGHT_MODE:
- off: today's single LLM call
- shadow: today's LLM call is served; Stage A runs beside it and both are recorded in
  jev_shadow_results, per field
- on: Stage A, then Stage B (or the low-signal path), merged; any Jev failure falls back to
  today's single call

Thresholds (config): a tag or signal is set at p >= JEV_TAG_ON, cleared below JEV_TAG_OFF, and
between the two cleared and recorded as uncertain. A Choice answer below 0.6 confidence leaves
the LLM's value. Dates never come from Jev: it only says whether a follow-up was agreed.

Data sent: lifecycle, Fathom summary and transcript, with the client's and the attendees' names,
emails, phones and handles stripped by typesafe_client.ask. Nothing else from the CRM.
"""
from __future__ import annotations

import logging
from typing import Any, Dict, Iterable, List, Optional

from sqlalchemy.orm import Session

from app.core.config import settings
from app.services.jev_feature import MIN_CONFIDENCE, JevFeature

LOG = logging.getLogger(__name__)

FEATURE = "call_insight"
QUESTION_SET_VERSION = "ci-v1.0"
KIT = JevFeature(FEATURE, QUESTION_SET_VERSION, "JEV_CALL_INSIGHT_MODE", "call_insight_jev")

LEAD_LIFECYCLES = frozenset({"cold_lead", "engaged", "booked", "no_show", "no_close"})
PAYING_LIFECYCLES = frozenset({"active", "offboarding"})

CALL_TYPES = {
    "sales_call": "First sales or discovery call where the coach pitches the program",
    "sales_follow_up": "A later call to close or follow up on a sales conversation already started",
    "onboarding": "Kickoff call after the client paid: setup, expectations, first steps",
    "coaching": "Regular coaching or check-in session with a paying client",
    "other": "Anything else: admin, partnership, personal, unrelated",
}
OUTCOMES = {
    "closed": "The prospect agreed to buy or paid on the call",
    "not_closed": "The call ended without a purchase and without a set decision date",
    "pending_decision": "No purchase yet, but a concrete decision date or next call was set",
    "not_applicable": "Not a sales conversation",
}
# Same categories as deal_context.objections[].category (minus "other").
OBJECTION_CATEGORIES = {
    "price": "price, cost or affordability",
    "time": "not having the time to do the program",
    "partner_or_spouse": "needing a partner, spouse or someone else to agree",
    "trust": "doubting the program or the coach will deliver",
    "timing": "wanting to start later, not now",
    "fit": "doubting the program fits their situation or need",
    "self_doubt": "doubting their own ability to follow through or succeed",
}
TAG_QUESTIONS = {
    "conversion": "Is this lead a realistic candidate to convert into a paying client with the right next step?",
    "deal_follow_up": "Is there an open sales conversation with this lead that needs a follow-up to close?",
    "testimonial": "Did the client describe a concrete, measurable result from the coaching that would make a good testimonial?",
    "upsell": "Does the client want more help or a bigger goal beyond what the current program covers?",
    "referral": "Did the client offer or show readiness to refer someone, or mention someone who could use the program?",
    "revive": "Is there a realistic chance this former client re-enrolls?",
    "win_back": "Did the former client express interest in coming back or regret leaving?",
}


def _tags_for(lifecycle: str) -> List[str]:
    if lifecycle in LEAD_LIFECYCLES:
        return ["conversion", "deal_follow_up"]
    if lifecycle in PAYING_LIFECYCLES:
        return ["testimonial", "upsell", "referral"]
    if lifecycle == "dead":
        return ["revive", "win_back", "testimonial"]
    return []


def questions(lifecycle: str) -> Dict[str, Dict[str, Any]]:
    from app.services.typesafe_client import choice, noul

    ls = (lifecycle or "").lower().strip()
    q: Dict[str, Dict[str, Any]] = {
        "substantive": noul(
            "Does this call contain real coaching or sales content about the client's goals, problems, progress or a purchase?",
            true="The call discusses the client's situation, goals, results, or buying the program",
            false="Small talk, scheduling, a no-show, a test recording, or too little to judge",
        ),
        "call_type": choice("What kind of call is this?", CALL_TYPES),
    }
    if ls in LEAD_LIFECYCLES:
        q["outcome"] = choice("How did this sales conversation end?", OUTCOMES)
        q["follow_up_agreed"] = noul(
            "Did both sides agree on a specific day or date for the next conversation?",
            true="A specific day or date was agreed",
            false="No follow-up, or only vague timing like 'soon' or 'next week'",
        )
    for tag in _tags_for(ls):
        q[f"tag_{tag}"] = noul(TAG_QUESTIONS[tag])
    if ls in PAYING_LIFECYCLES:
        q["future_goal_language"] = noul("Did the client talk about a next phase, bigger goals, or continuing after the program?")
    for cat, desc in OBJECTION_CATEGORIES.items():
        q[f"objection_{cat}"] = noul(
            f"Did the client raise an objection or hesitation about {desc}?",
            true="They raised it, whether or not it was resolved",
            false="They did not raise it",
        )
    return q


def mode() -> str:
    return KIT.mode()


def build_state(context_pack: Dict[str, Any], lifecycle: str) -> str:
    ct = context_pack.get("call_text") if isinstance(context_pack.get("call_text"), dict) else {}
    parts = [f"Client lifecycle: {lifecycle}"]
    summary = str(ct.get("summary") or "").strip()
    transcript = str(ct.get("transcript") or "").strip()
    if summary:
        parts.append("Call summary:\n" + summary[:8000])
    if transcript:
        parts.append("Transcript:\n" + transcript[:60000])
    return "\n\n".join(parts)


def call_identity(context_pack: Dict[str, Any], attendees: Optional[Iterable[Any]] = None):
    """Client identity from the CRM pack; every other attendee is treated as the coach side."""
    from app.services.typesafe_client import Identity

    ident = ((context_pack.get("client") or {}).get("identity") or {}) if isinstance(context_pack, dict) else {}
    client_names = [n for n in (ident.get("display_name"), ident.get("first_name"), ident.get("last_name")) if n]
    if ident.get("first_name") and ident.get("last_name"):
        client_names.append(f"{ident['first_name']} {ident['last_name']}")
    lowered = {n.lower() for n in client_names}
    coach_names: List[str] = []
    for a in attendees or []:
        name = (a.get("name") or a.get("display_name")) if isinstance(a, dict) else None
        if name and name.lower() not in lowered:
            coach_names.append(str(name))
    other = [ident.get("instagram")] if ident.get("instagram") else []
    return Identity(client_names=client_names, coach_names=coach_names, other_terms=other)


# ---------------------------------------------------------------------- merge


def _p(answers: Dict[str, Any], key: str) -> Optional[float]:
    a = answers.get(key)
    if not isinstance(a, dict) or a.get("value") is None:
        return None
    try:
        return float(a["value"])
    except (TypeError, ValueError):
        return None


def _band(p: Optional[float]) -> Optional[str]:
    """on | off | uncertain for a Noul probability, None when not asked."""
    if p is None:
        return None
    if p >= float(settings.JEV_TAG_ON):
        return "on"
    if p < float(settings.JEV_TAG_OFF):
        return "off"
    return "uncertain"


def _choice(answers: Dict[str, Any], key: str) -> Optional[str]:
    a = answers.get(key)
    if isinstance(a, dict) and float(a.get("confidence") or 0) >= MIN_CONFIDENCE and a.get("value"):
        return str(a["value"])
    return None


def is_low_signal(answers: Dict[str, Any]) -> bool:
    p = _p(answers, "substantive")
    return p is not None and p < float(settings.JEV_SUBSTANTIVE_MIN)


def jev_fields(answers: Dict[str, Any], lifecycle: str) -> Dict[str, Any]:
    """The decisions Jev's answers make, in insight vocabulary. Keys absent = Jev didn't decide."""
    ls = (lifecycle or "").lower().strip()
    out: Dict[str, Any] = {"uncertain": []}
    if _p(answers, "substantive") is not None:
        out["low_signal"] = is_low_signal(answers)
    for key in ("call_type", "outcome"):
        v = _choice(answers, key)
        if v:
            out[key] = v
    tags_on, tags_decided = [], []
    for tag in _tags_for(ls):
        band = _band(_p(answers, f"tag_{tag}"))
        if band is None:
            continue
        tags_decided.append(tag)
        if band == "on":
            tags_on.append(tag)
        elif band == "uncertain":
            out["uncertain"].append(f"tag_{tag}")
    if tags_decided:
        out["tags_decided"] = tags_decided
        out["tags"] = tags_on
    for key, field in (("tag_upsell", "upsell_active"), ("tag_referral", "referral_active"),
                       ("future_goal_language", "future_goal_language")):
        band = _band(_p(answers, key))
        if band is not None:
            out[field] = band == "on"
            if band == "uncertain" and key == "future_goal_language":
                out["uncertain"].append(key)
    present, absent = [], []
    for cat in OBJECTION_CATEGORIES:
        band = _band(_p(answers, f"objection_{cat}"))
        if band == "on":
            present.append(cat)
        elif band == "off":
            absent.append(cat)
        elif band == "uncertain":
            out["uncertain"].append(f"objection_{cat}")
    if present or absent:
        out["objection_categories"] = present
        out["objection_absent"] = absent
    band = _band(_p(answers, "follow_up_agreed"))
    if band is not None:
        out["follow_up_agreed"] = band == "on"
    return out


def facts_for_stage_b(fields: Dict[str, Any]) -> str:
    """Stage A's decisions as plain facts for the LLM prompt."""
    lines = []
    for k in ("call_type", "outcome"):
        if k in fields:
            lines.append(f"deal_context.{k} = {fields[k]}")
    if "tags" in fields:
        lines.append("opportunity_tags = " + (", ".join(fields["tags"]) or "none"))
    for k in ("upsell_active", "referral_active", "future_goal_language"):
        if k in fields:
            lines.append(f"{k} = {str(fields[k]).lower()}")
    if "objection_categories" in fields:
        lines.append("objection categories raised = " + (", ".join(fields["objection_categories"]) or "none"))
    if "follow_up_agreed" in fields:
        lines.append(f"specific follow-up date agreed = {str(fields['follow_up_agreed']).lower()}")
    if not lines:
        return ""
    return (
        "FIXED_FACTS (decided by a separate classifier; do not contradict them, any value you output for these "
        "keys is replaced): " + "; ".join(lines) + ". "
        "Write objections only for the categories raised; write upsell/referral rationale and evidence_quotes only "
        "when that signal is true; when no follow-up date was agreed, set lead_follow_up.confirmed_on_call false "
        "and due_date_iso null."
    )


def merge_jev_into_insight(insight: Dict[str, Any], answers: Dict[str, Any], lifecycle: str) -> Dict[str, Any]:
    """Jev's decisions overwrite the LLM's on every field Jev decided. Pure; returns a new dict."""
    out = dict(insight or {})
    f = jev_fields(answers, lifecycle)
    if f.get("low_signal"):
        out["low_signal"] = True
        out["low_signal_reason"] = out.get("low_signal_reason") or "No substantive coaching or sales content (Jev)."
        out["client_state_synthesis"] = ""
        out["next_steps"] = []
        out["opportunity_tags"] = []
    elif "low_signal" in f:
        out["low_signal"] = False
    dc = dict(out.get("deal_context") or {})
    for field in ("call_type", "outcome"):
        if field in f:
            dc[field] = f[field]
    if "objection_absent" in f and isinstance(dc.get("objections"), list):
        dc["objections"] = [
            o for o in dc["objections"] if not (isinstance(o, dict) and o.get("category") in f["objection_absent"])
        ]
    out["deal_context"] = dc
    if "tags" in f and not f.get("low_signal"):
        kept = [t for t in (out.get("opportunity_tags") or []) if t not in f["tags_decided"]]
        out["opportunity_tags"] = list(dict.fromkeys(f["tags"] + kept))
    roi = dict(out.get("roi_signals") or {})
    if "upsell_active" in f or "future_goal_language" in f:
        up = dict(roi.get("upsell_signal") or {})
        if "upsell_active" in f:
            up["active"] = f["upsell_active"]
        if "future_goal_language" in f:
            up["future_goal_language"] = f["future_goal_language"]
        roi["upsell_signal"] = up
    if "referral_active" in f:
        ref = dict(roi.get("referral_signal") or {})
        ref["active"] = f["referral_active"]
        roi["referral_signal"] = ref
    out["roi_signals"] = roi
    if f.get("follow_up_agreed") is False:
        lf = dict(out.get("lead_follow_up") or {})
        lf.update({"confirmed_on_call": False, "due_date_iso": None, "evidence_quote": None})
        out["lead_follow_up"] = lf
    out["_jev"] = {
        "question_set_version": QUESTION_SET_VERSION,
        "answers": answers,
        "uncertain": f.get("uncertain", []),
        "objection_categories": f.get("objection_categories", []),
    }
    return out


def low_signal_insight(answers: Dict[str, Any], lifecycle: str) -> Dict[str, Any]:
    """Insight written from Jev alone when the call has no substance: no LLM call."""
    from app.services.call_insight_ai import validate_and_normalize_insight_json

    base = validate_and_normalize_insight_json({
        "low_signal": True,
        "low_signal_reason": "No substantive coaching or sales content (Jev).",
    })
    return merge_jev_into_insight(base, answers, lifecycle)


# ---------------------------------------------------------------------- orchestration


def llm_fields(insight: Optional[Dict[str, Any]], lifecycle: str) -> Dict[str, Any]:
    """The same decisions as jev_fields, read from an LLM insight, for shadow comparison."""
    if not isinstance(insight, dict):
        return {}
    dc = insight.get("deal_context") or {}
    roi = insight.get("roi_signals") or {}
    tags = [t for t in (insight.get("opportunity_tags") or []) if t in _tags_for((lifecycle or "").lower().strip())]
    cats = sorted({
        o.get("category") for o in (dc.get("objections") or [])
        if isinstance(o, dict) and o.get("category") in OBJECTION_CATEGORIES
    })
    return {
        "low_signal": bool(insight.get("low_signal")),
        "call_type": dc.get("call_type"),
        "outcome": dc.get("outcome"),
        "tags": sorted(tags),
        "upsell_active": bool((roi.get("upsell_signal") or {}).get("active")),
        "referral_active": bool((roi.get("referral_signal") or {}).get("active")),
        "objection_categories": cats,
        "follow_up_agreed": bool((insight.get("lead_follow_up") or {}).get("confirmed_on_call")),
    }


def shadow_fields(answers: Dict[str, Any], lifecycle: str) -> Dict[str, Any]:
    f = jev_fields(answers, lifecycle)
    f.pop("tags_decided", None)
    f.pop("objection_absent", None)
    if "tags" in f:
        f["tags"] = sorted(f["tags"])
    if "objection_categories" in f:
        f["objection_categories"] = sorted(f["objection_categories"])
    return f


def run_call_insight(
    *,
    context_pack: Dict[str, Any],
    lifecycle: str,
    org_id: Any,
    offer_ladder: Optional[Dict[str, Any]] = None,
    sales_lens: Optional[Dict[str, Any]] = None,
    attendees: Optional[Iterable[Any]] = None,
    db: Optional[Session] = None,
    subject_id: Any = None,
) -> Optional[Dict[str, Any]]:
    """The call insight for one call, by JEV_CALL_INSIGHT_MODE. Same contract as
    compute_call_insight_json: the insight dict, or None when it could not be computed."""
    from app.services.call_insight_ai import compute_call_insight_json

    def llm(facts: str = "") -> Optional[Dict[str, Any]]:
        return compute_call_insight_json(
            context_pack=context_pack, lifecycle=lifecycle, org_id=org_id,
            offer_ladder=offer_ladder, sales_lens=sales_lens, jev_facts=facts,
        )

    current = mode()
    if current == "off":
        return llm()
    ls = (lifecycle or "").lower().strip()

    def stage_a() -> Optional[Dict[str, Any]]:
        return KIT.ask(
            build_state(context_pack, ls), questions(ls), org_id=org_id,
            identity=call_identity(context_pack, attendees), subject_id=subject_id,
        )

    if current == "shadow":
        insight = llm()
        if KIT.shadow_sampled():
            answers = stage_a()
            if answers is not None:
                f = shadow_fields(answers, ls)
                KIT.record_shadow(
                    db, org_id=org_id, subject_type="fathom_call_record", subject_id=subject_id,
                    jev_json={"answers": answers, "fields": f, "decision": f.get("low_signal")},
                    baseline_json={"fields": llm_fields(insight, ls), "decision": (insight or {}).get("low_signal")},
                )
        return insight

    answers = stage_a()
    if answers is None:
        return llm()  # Jev down, refused or not approved: today's single call
    if is_low_signal(answers):
        return low_signal_insight(answers, ls)
    insight = llm(facts_for_stage_b(jev_fields(answers, ls)))
    if insight is None:
        return None
    return merge_jev_into_insight(insight, answers, ls)

"""LLM-powered call analysis for the Call Library.

Produces a structured report with sections (schema v2 — combined per-section
narrative+score, no customer_response, strict on-call cash-collected outcome):
  1. call_context           — who, what they discussed, relationship background
  2. discovery_audit        — combined analysis + one score (SOP-grounded, 5 dims reasoned internally)
  3. pitching_audit         — combined analysis + one score (SOP-grounded, 5 dims reasoned internally)
  4. objection_handling_audit — combined analysis + one score, plus real per-objection list
  5. strengths              — timestamped bullets of what went well
  6. weaknesses             — timestamped bullets; root-causes the failure to collect cash when applicable
  7. overall_impression     — one-paragraph verdict
  8. deal_outcome           — cash_collected_on_call (strict, on-call only) vs. verbally_agreed_not_paid

Older reports (pre schema-v2) remain stored in their original shape — this module
only affects newly generated reports; nothing here backfills or recomputes old rows.
"""
from __future__ import annotations

import json
import logging
import re
import uuid
from typing import Any, Dict, List, Optional

from app.core.config import settings
from app.services.llm_client import chat_json, llm_available, truncate_for_tokens

logger = logging.getLogger(__name__)

PROMPT_VERSION_STAGE_B = "v2.1-jevB"  # scores fixed by Jev (call_library_jev.py), narrative only
PROMPT_VERSION = "v2.1"  # v2.0 + prospect_questions[] (questions the prospect asked)
# Both prompts in this file produce a structured coaching-audit report for the
# coach/org, never shown to the client — exempt from LLM.md's "generative calls"
# persona requirement.

# Fathom markdown_formatted summaries wrap nearly every bullet in a timestamp deep-link.
_MD_LINK_RE = re.compile(r"\[([^\]]*)\]\((https?://[^)]+)\)")
_BARE_FATHOM_URL_RE = re.compile(r"https?://(?:www\.)?fathom\.video/\S+", re.IGNORECASE)
_BOLD_RE = re.compile(r"\*\*([^*]+)\*\*")
_ITALIC_RE = re.compile(r"(?<!\*)\*([^*\n]+)\*(?!\*)")


def clean_fathom_summary_text(text: str) -> str:
    """
    Turn Fathom's link-heavy markdown_formatted summary into readable plain text.

    Keeps headings/bullets; unwraps [label](fathom timestamp url) → label and
    strips leftover emphasis markers so the Call Library glance view is clean.
    """
    if not text:
        return ""
    out = str(text)
    # Unwrap markdown links (repeat for rare nested cases).
    for _ in range(3):
        nxt = _MD_LINK_RE.sub(r"\1", out)
        if nxt == out:
            break
        out = nxt
    out = _BARE_FATHOM_URL_RE.sub("", out)
    out = _BOLD_RE.sub(r"\1", out)
    out = _ITALIC_RE.sub(r"\1", out)
    # Tidy whitespace left by stripped URLs / empty link labels.
    out = re.sub(r"[ \t]+\n", "\n", out)
    out = re.sub(r"\n{3,}", "\n\n", out)
    out = re.sub(r"[ \t]{2,}", " ", out)
    return out.strip()

DISCOVERY_AUDIT_SOP = """\
DISCOVERY AUDIT SOP — scoring framework (use this to score the discovery_audit section):
Discovery has one job: make the prospect feel completely understood BEFORE any solution is mentioned.
Five dimensions, each scored 1-10:

1. PAIN_IDENTIFICATION (20% of discovery_score): Did the salesperson find the ROOT pain, or accept
   the surface complaint? Standard: root pain named explicitly after probing follow-up questions.
   Score 9-10: root pain named + confirmed by prospect. 7-8: real pain found, not fully confirmed.
   5-6: surface pain only, one probe. 3-4: accepted first answer. 1-2: pain not identified.
   Failure signals: rephrase-and-move-on; no follow-up to obvious surface complaint; pain only at
   category level (e.g. "wants to lose weight" with no specificity).

2. PAIN_IMPACT (20% of discovery_score): Did the salesperson understand how pain MANIFESTS in daily
   life — specific scenes, moments, relationships? Abstract pain creates weak urgency.
   Score 9-10: specific scene/moment named, daily impact emotional + concrete. 7-8: some specificity.
   5-6: general impact acknowledged, no scenes. 3-4: impact mentioned, not explored. 1-2: not addressed.
   Failure signals: pain described only conceptually; no recurring moments or specific relationships named.

3. TANGIBLE_GOALS (20% of discovery_score): Are goals SPECIFIC + MEASURABLE with a number and
   timeframe, SUPPLIED BY THE PROSPECT (not suggested by the salesperson)?
   Examples of standard: "20 lbs in 12 weeks", "$10k/month within 90 days".
   Score 9-10: 2+ goals fully quantified (number+timeframe), prospect-owned. 7-8: 1 goal quantified.
   5-6: goals discussed, not pushed to specifics. 3-4: vague goals accepted. 1-2: goals not identified.
   Failure signals: goals left at wish level; salesperson suggested numbers; no timeframe.

4. INTANGIBLE_GOALS (20% of discovery_score): Were the EMOTIONAL and IDENTITY stakes surfaced —
   the WHY underneath the tangible goal? Categories: family/relationships, identity/self-concept,
   legacy/contribution, freedom/autonomy, confidence/self-trust.
   Score 9-10: 2+ intangible goals named explicitly, emotional language from prospect, identity/legacy
   present. 7-8: 1 intangible goal named. 5-6: emotional undertone present, not named. 3-4: logical
   only. 1-2: no intangible goals surfaced.
   Key questions: "Why does [tangible goal] matter?", "Who else is affected?", "Who do you become?"

5. RAPPORT_TRUST_AUTHORITY (20% of discovery_score): Did the salesperson create safety for honesty
   AND demonstrate mastery through questions (not credential-listing)?
   Score 9-10: prospect clearly felt heard; mastery demonstrated through questions; emotional safety.
   7-8: rapport present, trust built, authority shown at least once. 5-6: comfortable but surface.
   3-4: transactional, prospect gave info but not vulnerable. 1-2: interrogation or discovery skipped.
   Authority signal: asking questions the prospect has never been asked before; naming what the prospect
   hadn't yet articulated but immediately agrees with; diagnosing before prescribing.

discovery_score = sum of (each dimension score × 20). Range 0–100.
"""

PITCHING_SOP = """\
PITCHING SOP — scoring framework (use for pitching_audit):
Pitch bridges discovery → offer. Five dimensions, each scored 1-10 (×20 = pitch_score 0-100):

1. PAIN_WEAVING: Did the salesperson carry SPECIFIC pains from discovery into the pitch (their words,
   root pain)? Fail: generic pitch, credentials first, no callback to discovery.
2. NATURAL_SOLUTION_FRAMING: Were deliverables the logical next step — not a hard pivot/feature dump?
   Natural Solution Test: if you remove prospect's name/pains, does pitch still work? If yes, it fails.
3. GOAL_BRIDGE: Tangible + intangible goals from discovery tied to offer outcomes?
4. POSITIONING_CLARITY: Clear mechanism, differentiation, why this approach vs alternatives?
5. CREDIBILITY_IN_CONTEXT: Relevant proof at the right moment — not credential-dumping?

pitch_score = sum(dimension × 20). Score only if a pitch occurred; if no pitch, score each dim 1 and explain.
"""

OBJECTION_HANDLING_SOP = """\
OBJECTION HANDLING SOP — decision trees (use for objection_handling_audit):
CORE RULE: every objection is FEAR or LOGISTICS. Handle FEAR FIRST — always. Mixed objections (partner, price,
timing) usually have fear underneath.

Aggregate dimensions (each 1-10, ×25 = objection_score 0-100):
1. FEAR_HANDLED_FIRST: Emotional layer addressed before logistics/discounts/scheduling?
2. CLASSIFICATION_ACCURACY: Correctly identified fear vs logistics per objection?
3. SOP_PATH_ADHERENCE: Followed decision-tree key questions (not generic rebuttals)?
4. RESOLUTION_QUALITY: Objections moved deal forward vs stalled further?

Per-objection trees (audit which path was attempted):
- THINK_ABOUT_IT: "What do you need to think about?" → if vague: delay vs progress reframe →
  "decision-making process needs to change before [goal]"
- TOO_EXPENSIVE: value reframe → "expensive compared to what?" → cost of staying vs change →
  "2.0 version of yourself" → "what actions right now to become that person?"
- BAD_TIMING: "that's exactly why we're here" → nothing 100% certain → prioritize through hard times →
  2.0 self question → actions now
- WONT_WORK / TESTIMONIALS: "why are you asking?" → nothing 100% certain → unfair to assume without trying →
  informed decision on fit not hype
- NEED_PARTNER: partner awareness/support → envision conversation → expertise analogy → unfair to burden partner →
  whose responsibility for goals → ready to own 2.0 self?

For each objection in objections[], label type, classification (fear|logistics|mixed), fear_addressed_first,
sop_path_followed (bool), steps_hit[], steps_missed[], handled_well, summary, quote.
"""

# Compact rubrics for LLM scoring (full SOPs above remain for Resources/docs fallbacks).
# Each section reasons through the 5 (or 4) scored dimensions internally, then reports
# ONE combined narrative + ONE combined score per section — not a separate card per
# dimension. The rubric still drives the score; it just stops being individually
# rendered as five mini-verdicts.
DISCOVERY_AUDIT_RUBRIC = """\
DISCOVERY (reason through each dim 1-10, then discovery_score = sum(dim×20), 0-100):
pain_identification | pain_impact | tangible_goals | intangible_goals | rapport_trust_authority
9-10 root/explicit+confirmed; 7-8 solid; 5-6 surface; 3-4 weak; 1-2 missing.
Write discovery_summary as ONE combined analysis that names which dimensions were strong/weak
and why, quoting the transcript — not five separate mini-verdicts.
"""

PITCHING_RUBRIC = """\
PITCH (reason through each dim 1-10, then pitch_score = sum(dim×20)):
pain_weaving | natural_solution_framing | goal_bridge | positioning_clarity | credibility_in_context
Score only if a pitch/offer occurred; otherwise omit pitching_audit and note none found.
Write pitch_summary as ONE combined analysis, quoting the transcript.
"""

OBJECTION_HANDLING_RUBRIC = """\
OBJECTIONS — fear before logistics. Reason through each aggregate dim 1-10 (×25 → objection_score):
fear_handled_first | classification_accuracy | sop_path_adherence | resolution_quality
Labels: think_about_it|too_expensive|bad_timing|wont_work|need_partner|other
Class: fear|logistics|mixed. If none, omit objection_handling_audit and note none found.
Write objection_summary as ONE combined analysis across all dims and objections encountered.
Keep objections[] as a real per-objection list (not a scored dimension).
"""


# Stage B (JEV_CALL_LIBRARY_MODE=on): the same dimensions, no scoring arithmetic; scores arrive as FIXED_FACTS.
STAGE_B_RUBRICS = """\
DISCOVERY dimensions: pain_identification | pain_impact | tangible_goals | intangible_goals | rapport_trust_authority
Write discovery_summary as ONE combined analysis naming which dimensions were strong/weak and why, quoting the transcript.
PITCH dimensions: pain_weaving | natural_solution_framing | goal_bridge | positioning_clarity | credibility_in_context
Write pitch_summary as ONE combined analysis, quoting the transcript.
OBJECTIONS — fear before logistics. Dimensions: fear_handled_first | classification_accuracy | sop_path_adherence | resolution_quality
Labels: think_about_it|too_expensive|bad_timing|wont_work|need_partner|other. Class: fear|logistics|mixed.
Write objection_summary as ONE combined analysis. Keep objections[] as a real per-objection list.
Copy every score in FIXED_FACTS into its field exactly; do not compute scores.
"""


def _build_system_prompt(
    discovery_audit_sop: str = "",
    pitching_sop: str = "",
    objection_handling_sop: str = "",
    jev_facts: str = "",
) -> str:
    """Build a compact coach prompt: rubrics + short schema (no duplicated long SOP/schema)."""
    custom_bits: list[str] = []
    for label, text in (
        ("Discovery notes", discovery_audit_sop),
        ("Pitch notes", pitching_sop),
        ("Objection notes", objection_handling_sop),
    ):
        t = (text or "").strip()
        # Only append org-custom notes when they differ from built-in full SOPs.
        if not t or t in (DISCOVERY_AUDIT_SOP, PITCHING_SOP, OBJECTION_HANDLING_SOP):
            continue
        custom_bits.append(f"{label}:\n{truncate_for_tokens(t, 800)}")
    custom_block = ("\n\nOrg custom guidance:\n" + "\n\n".join(custom_bits)) if custom_bits else ""
    if jev_facts:
        rubric_block = f"{STAGE_B_RUBRICS}\n{jev_facts}"
    else:
        rubric_block = (
            f"Score with these rubrics:\n{DISCOVERY_AUDIT_RUBRIC}\n{PITCHING_RUBRIC}\n{OBJECTION_HANDLING_RUBRIC}"
        )

    return f"""\
You are an expert sales coach auditing this call to develop a world-class sales rep — be
specific and critical, not encouraging-by-default. Analyze DATA and return ONE JSON object
only (no markdown).

{rubric_block}
{custom_block}

INTENTIONALITY & EMOTIONAL READ (apply throughout discovery_audit, objection_handling_audit,
and weaknesses — this is the difference between a shallow recap and a real audit):
- For every notable question the salesperson asked, judge whether it was asked with clear
  strategic intent (to surface a specific root pain, goal, or objection) or was rote /
  script-following with no real listening behind it. Name the difference explicitly when it
  matters to the score.
- For every notable prospect response, read the ACTUAL emotional register behind the words —
  genuine urgency or excitement vs. polite deflection vs. guarded/compliant answers given just
  to keep the call moving vs. real vulnerability. Flag mismatches explicitly (e.g. prospect said
  "sounds great" in a flat, brief way right after describing something painful — likely
  deflection, not genuine buy-in). Quote the moment.

JSON keys (omit sections with no evidence — do NOT invent empty audits):
- call_context: {{salesperson, prospect, topic, background}}
- discovery_audit: {{discovery_score, discovery_summary, quote}} — one combined analysis
  covering all 5 dimensions (name which were strong/weak and why), not five separate verdicts.
  Omit if no discovery occurred.
- pitching_audit: {{pitch_score, pitch_summary, quote}} — one combined analysis covering all
  5 dimensions. Omit if no pitch occurred.
- objection_handling_audit: {{objection_score, objection_summary, objections[]}} — one combined
  analysis covering all 4 aggregate dims; objections[] stays a real per-objection list (label,
  classification, fear_addressed_first, sop_path_followed, steps_hit[], steps_missed[],
  handled_well, summary, quote). Omit if no objections occurred.
- prospect_questions[]: {{question, quote, answered_well(bool)}} — questions the PROSPECT (the
  person being sold to, NOT call_context.salesperson) asked the salesperson about the offer,
  process, price, results, time needed or logistics. Go through every line the prospect spoke
  that asks something ("what do you provide?", "do you have a payment plan?") and keep each one
  about the salesperson's offer, program or way of working. question = a short neutral rewording
  (e.g. "How long until I see results?", "Is there a payment plan?", "How many calls a week?").
  quote = the prospect's exact words, from a line the prospect spoke. NEVER the salesperson's
  own discovery questions ("Why did you book this call?", "What are your goals?"), never
  objections (those go in objections[]), never small talk. 0-6; [] if the prospect asked none.
- strengths[] / weaknesses[]: {{title, detail, timestamp, quote}} — 0-4 each; [] if none.
  IF cash was NOT collected on this call (deal_outcome.cash_collected_on_call = false), the
  top 1-2 weaknesses MUST directly diagnose WHY the call didn't end in collected cash — a
  specific unresolved fear, a missed urgency-building moment in discovery, an objection
  mishandled, a partner/logistics block left unclosed — grounded in a transcript quote, not a
  generic "could have done better" note. If cash WAS collected, weaknesses can be normal
  improvement notes.
- overall_impression: short coaching paragraph.
- call_score: 0-100 overall quality.
- deal_outcome: {{
    cash_collected_on_call(bool, default false): true ONLY if payment was actually processed
      or confirmed as received DURING this call — a card charged live, a payment confirmation
      screen-shared, an invoice paid and confirmed on the call. NEVER true for a promise to pay
      later, an invoice sent to be paid after the call, or a payment plan agreed to but not yet
      charged.
    verbally_agreed_not_paid(bool, default false): true if the prospect said yes / agreed to
      buy but payment happens off this call (later, invoiced, "I'll send it tonight"). This is
      NOT a close for scoring purposes — it is a distinct, weaker outcome from
      cash_collected_on_call and the two are mutually exclusive.
    amount|null, currency, billing(one_time|recurring_monthly|recurring_annual|unknown),
    payment_confirmation(string): HOW it was confirmed on the call, empty if not collected.
    confidence(high|medium|low), evidence(string): quotes the exact moment payment was
      confirmed, or the exact moment the prospect agreed without paying.
  }}
- low_signal / low_signal_reason when DATA is too thin.

RULES:
- Use ONLY DATA. Never invent quotes, names, or events.
- Skip sections with no evidence (report nothing found via omission or a one-line summary field).
- cash_collected_on_call=true only on unambiguous, on-call payment confirmation; amount only if
  stated; evidence quotes the confirmation moment. Do not confuse a verbal close with cash
  collected — most "closed" calls do NOT collect cash live; check this carefully.
- Quotes verbatim from transcript; timestamps as shown or null.
- Valid JSON only.
"""


def _build_library_user_payload(summary: str, transcript: str) -> str:
    """Smaller, cost-efficient input: rich summary + capped transcript (not full 40k dump)."""
    max_sum = int(getattr(settings, "CALL_LIBRARY_MAX_SUMMARY_CHARS", 6000) or 6000)
    max_tr = int(getattr(settings, "CALL_LIBRARY_MAX_TRANSCRIPT_CHARS", 12000) or 12000)
    s = truncate_for_tokens(summary.strip(), max_sum) if summary else ""
    t = truncate_for_tokens(transcript.strip(), max_tr) if transcript else ""
    # When Fathom summary is substantive, trim transcript further to save tokens.
    if len(s) >= 400 and t:
        t = truncate_for_tokens(t, min(max_tr, 8000))
    parts: list[str] = []
    if s:
        parts.append(f"SUMMARY:\n{s}")
    if t:
        parts.append(f"TRANSCRIPT:\n{t}")
    return "\n\n".join(parts)


def _resolve_call_library_model() -> Optional[str]:
    """Pick a JSON-capable model that matches the provider that will actually be used.

    Guards against sending a Gemini model name to the OpenAI endpoint (404) when
    HEALTH_SCORE_LLM_MODEL is Gemini but only an OpenAI key is configured.
    """
    from app.services.llm_client import _resolve_provider_and_key

    override = (getattr(settings, "CALL_LIBRARY_LLM_MODEL", None) or "").strip()
    provider, _ = _resolve_provider_and_key()
    health = (getattr(settings, "HEALTH_SCORE_LLM_MODEL", None) or "").strip()

    if override:
        # Only trust an override that matches the active provider.
        low = override.lower()
        if provider == "openai" and "gemini" in low:
            return "gpt-4o-mini"
        if provider == "gemini" and "gpt" in low:
            return health or "gemini-2.0-flash"
        return override

    if provider == "openai":
        return health if "gpt" in health.lower() else "gpt-4o-mini"
    if provider == "gemini":
        return health if "gemini" in health.lower() else "gemini-2.0-flash"
    return health or None


def generate_call_library_report(
    *,
    transcript: str,
    summary: str,
    org_id: Optional[uuid.UUID] = None,
    discovery_audit_sop: Optional[str] = None,
    pitching_sop: Optional[str] = None,
    objection_handling_sop: Optional[str] = None,
    jev_facts: str = "",
) -> Optional[Dict[str, Any]]:
    """Call the LLM and return the structured report dict, or None on failure.
    jev_facts: Stage A scores (call_library_jev.facts_for_stage_b); empty = today's prompt."""
    if not llm_available():
        return None

    combined = _build_library_user_payload(summary or "", transcript or "")
    if not combined.strip():
        return None

    disc = (discovery_audit_sop or "").strip()
    pitch = (pitching_sop or "").strip()
    obj = (objection_handling_sop or "").strip()
    system_prompt = _build_system_prompt(disc, pitch, obj, jev_facts)

    user_msg = "DATA:\n" + combined
    timeout = float(getattr(settings, "CALL_LIBRARY_LLM_TIMEOUT_SEC", 90) or 90)
    model_override = _resolve_call_library_model()

    max_tokens = int(getattr(settings, "CALL_LIBRARY_MAX_OUTPUT_TOKENS", 2500) or 2500)
    max_input = int(
        getattr(settings, "CALL_LIBRARY_MAX_INPUT_CHARS_TOTAL", 40000) or 40000
    )
    min_user = int(getattr(settings, "CALL_LIBRARY_MIN_USER_INPUT_CHARS", 10000) or 10000)
    try:
        raw = chat_json(
            system_prompt,
            user_msg,
            temperature=0.2,
            timeout=timeout,
            org_id=org_id,
            model=model_override,
            max_tokens=max_tokens,
            max_input_chars=max_input,
            min_user_chars=min_user,
            feature="call_library",
            prompt_version=PROMPT_VERSION_STAGE_B if jev_facts else PROMPT_VERSION,
        )
    except RuntimeError as e:
        if "llm_budget" in str(e).lower() or "llm_slot" in str(e).lower():
            raise
        logger.warning("call_library LLM runtime error model=%s: %s", model_override, e)
        return None
    except Exception as e:
        logger.warning("call_library LLM request failed model=%s: %s", model_override, e)
        return None

    normalized = _normalize_report(raw)
    normalized = _infer_missing_call_score(normalized)
    if not is_substantive_call_library_report(normalized):
        keys = list(raw.keys()) if isinstance(raw, dict) else []
        pi = (normalized.get("discovery_audit") or {}).get("pain_identification") or {}
        logger.warning(
            "call_library LLM non-substantive response model=%s keys=%s low_signal=%s pain_score=%s user_len=%s",
            model_override,
            keys[:12],
            normalized.get("low_signal"),
            pi.get("score"),
            len(user_msg),
        )
        return None
    normalized["analysis_kind"] = "sales"
    return normalized


_GLANCE_SYSTEM = """\
You write ONE short paragraph summarizing a NON-sales call (check-in, coaching, ops, or internal).

Return ONE JSON object only:
{"summary":"<one paragraph>"}

Rules:
- One paragraph, 2-4 sentences max.
- Use only the Fathom summary in DATA. Do not invent names, numbers, or commitments.
- No bullet lists, no markdown, no section headers.
- Valid JSON only.
"""


def generate_glance_call_report(
    *,
    transcript: str,
    summary: str,
    org_id: Optional[uuid.UUID] = None,
) -> Optional[Dict[str, Any]]:
    """
    Minimal non-sales report: cleaned Fathom summary + one short LLM paragraph.
    No sales-audit framework, action items, or transcript-heavy prompts.
    """
    fathom_summary = clean_fathom_summary_text(summary or "")
    # Prefer Fathom summary only; tiny transcript assist if summary is missing.
    summary_part = truncate_for_tokens(fathom_summary, 3500) if fathom_summary else ""
    transcript_part = ""
    if not summary_part and (transcript or "").strip():
        transcript_part = truncate_for_tokens((transcript or "").strip(), 2500)

    if not summary_part and not transcript_part:
        return None

    data_blocks = []
    if summary_part:
        data_blocks.append("FATHOM_SUMMARY:\n" + summary_part)
    if transcript_part:
        data_blocks.append("TRANSCRIPT_EXCERPT:\n" + transcript_part)
    user_msg = "DATA:\n" + "\n\n".join(data_blocks)

    ai_summary = ""
    model_override = _resolve_call_library_model()
    try:
        raw = chat_json(
            _GLANCE_SYSTEM,
            user_msg,
            temperature=0.1,
            timeout=30.0,
            org_id=org_id,
            model=model_override,
            max_tokens=180,
            max_input_chars=4500,
            min_user_chars=0,
            feature="call_library_glance",
            prompt_version=PROMPT_VERSION,
        )
        if isinstance(raw, dict):
            ai_summary = str(
                raw.get("summary") or raw.get("analysis") or raw.get("ai_summary") or ""
            ).strip()[:1200]
    except RuntimeError as e:
        if "llm_budget" in str(e).lower() or "llm_slot" in str(e).lower():
            raise
        logger.warning("call_library glance LLM runtime error: %s", e)
    except Exception as e:
        logger.warning("call_library glance LLM failed: %s", e)

    # Fathom summary alone is enough to complete; AI paragraph is best-effort.
    if not fathom_summary and not ai_summary:
        return None

    return {
        "analysis_kind": "glance",
        "fathom_summary": fathom_summary[:20000] if fathom_summary else "",
        "ai_summary": ai_summary,
        "call_score": None,
        "low_signal": False,
    }


def _collect_audit_scores(block: Dict[str, Any]) -> List[float]:
    """Gather numeric scores from an audit block (top-level *_score and nested dim.score)."""
    scores: List[float] = []
    for field, val in block.items():
        if field.endswith("_score") and val is not None:
            try:
                scores.append(float(val))
            except (TypeError, ValueError):
                continue
        elif isinstance(val, dict) and val.get("score") is not None:
            try:
                scores.append(float(val["score"]))
            except (TypeError, ValueError):
                continue
    return scores


def _audit_block_has_substance(block: Any) -> bool:
    if not isinstance(block, dict):
        return False
    if _collect_audit_scores(block):
        return True
    for summary_key in ("discovery_summary", "pitch_summary", "objection_summary"):
        if str(block.get(summary_key) or "").strip():
            return True
    objections = block.get("objections")
    if isinstance(objections, list) and objections:
        return True
    for val in block.values():
        if not isinstance(val, dict):
            continue
        if val.get("score") is not None:
            return True
        if str(val.get("summary") or "").strip():
            return True
        goals = val.get("goals_uncovered")
        if isinstance(goals, list) and goals:
            return True
    return False


def _infer_missing_call_score(report: Dict[str, Any]) -> Dict[str, Any]:
    """Derive call_score from audit dimension scores when the model omits top-level score."""
    if report.get("call_score") is not None:
        return report
    scores: List[float] = []
    for block_key in ("discovery_audit", "pitching_audit", "objection_handling_audit"):
        block = report.get(block_key)
        if isinstance(block, dict):
            scores.extend(_collect_audit_scores(block))
    if scores:
        # Dimension scores are 1-10; block scores (discovery_score etc.) are 0-100.
        avg = sum(scores) / len(scores)
        if avg <= 10.0:
            report["call_score"] = max(0.0, min(100.0, avg * 10.0))
        else:
            report["call_score"] = max(0.0, min(100.0, avg))
    return report


def is_substantive_call_library_report(report_json: Any) -> bool:
    """True when the report has real analysis content (not an empty template shell)."""
    if not isinstance(report_json, dict):
        return False
    if report_json.get("low_signal"):
        return False
    # Non-sales glance reports: raw Fathom summary and/or one AI paragraph.
    if str(report_json.get("analysis_kind") or "") == "glance":
        if str(report_json.get("fathom_summary") or "").strip():
            return True
        if str(report_json.get("ai_summary") or "").strip():
            return True
        # Backward compat with earlier glance shape.
        glance = report_json.get("glance")
        if isinstance(glance, dict):
            if str(glance.get("analysis") or "").strip():
                return True
            items = glance.get("action_items")
            if isinstance(items, list) and any(str(x or "").strip() for x in items):
                return True
        return False
    if report_json.get("call_score") is not None:
        return True
    if str(report_json.get("overall_impression") or "").strip():
        return True
    strengths = report_json.get("strengths")
    weaknesses = report_json.get("weaknesses")
    if isinstance(strengths, list) and strengths:
        return True
    if isinstance(weaknesses, list) and weaknesses:
        return True
    for key in ("discovery_audit", "pitching_audit", "objection_handling_audit"):
        if _audit_block_has_substance(report_json.get(key)):
            return True
    ctx = report_json.get("call_context")
    if isinstance(ctx, dict) and str(ctx.get("background") or "").strip():
        return True
    return False


_ALLOWED_BILLING = {"one_time", "recurring_monthly", "recurring_annual", "unknown"}
_ALLOWED_CONFIDENCE = {"high", "medium", "low"}


def _empty_deal_outcome() -> Dict[str, Any]:
    return {
        "cash_collected_on_call": False,
        "verbally_agreed_not_paid": False,
        "amount": None,
        "currency": "USD",
        "billing": "unknown",
        "payment_confirmation": "",
        "confidence": "low",
        "evidence": "",
    }


def _normalize_deal_outcome(raw: Any) -> Dict[str, Any]:
    """Coerce the LLM-emitted deal_outcome into a strict, safe shape.

    Important: `cash_collected_on_call` defaults to False on any ambiguity so a
    missing field or an LLM hiccup never falsely marks cash as collected. Cash
    collected on the call and "agreed but paying later" are mutually exclusive —
    a verbal agreement to pay off-call is explicitly NOT a close for scoring.
    """
    out = _empty_deal_outcome()
    if not isinstance(raw, dict):
        return out

    out["cash_collected_on_call"] = bool(raw.get("cash_collected_on_call"))
    out["verbally_agreed_not_paid"] = (
        bool(raw.get("verbally_agreed_not_paid")) and not out["cash_collected_on_call"]
    )

    amount_raw = raw.get("amount")
    try:
        if amount_raw is not None and amount_raw != "":
            amt = float(amount_raw)
            if amt >= 0:
                # cap at $1B to avoid garbage values poisoning the UI
                out["amount"] = min(amt, 1_000_000_000.0)
    except (TypeError, ValueError):
        pass
    if not out["cash_collected_on_call"]:
        # Only cash actually collected on the call carries a dollar figure —
        # a verbal agreement's stated price isn't "the deal value" yet.
        out["amount"] = None

    currency = str(raw.get("currency") or "USD").upper().strip()
    if 2 <= len(currency) <= 8 and currency.isalpha():
        out["currency"] = currency
    else:
        out["currency"] = "USD"

    billing = str(raw.get("billing") or "unknown").lower().strip()
    out["billing"] = billing if billing in _ALLOWED_BILLING else "unknown"

    confidence = str(raw.get("confidence") or "low").lower().strip()
    out["confidence"] = confidence if confidence in _ALLOWED_CONFIDENCE else "low"

    payment_confirmation = str(raw.get("payment_confirmation") or "")[:400]
    out["payment_confirmation"] = payment_confirmation if out["cash_collected_on_call"] else ""

    evidence = str(raw.get("evidence") or "")[:600]
    out["evidence"] = evidence if (out["cash_collected_on_call"] or out["verbally_agreed_not_paid"]) else ""
    return out


def _empty_discovery_audit() -> Dict[str, Any]:
    return {"discovery_score": None, "discovery_summary": "", "quote": None}


def _normalize_discovery_audit(raw: Any) -> Dict[str, Any]:
    out = _empty_discovery_audit()
    if not isinstance(raw, dict):
        return out
    score = raw.get("discovery_score")
    try:
        if score is not None:
            v = float(score)
            out["discovery_score"] = max(0.0, min(100.0, v))
    except (TypeError, ValueError):
        pass
    out["discovery_summary"] = str(raw.get("discovery_summary") or "")[:2500]
    quote = raw.get("quote")
    out["quote"] = str(quote)[:400] if quote else None
    return out


def _empty_pitching_audit() -> Dict[str, Any]:
    return {"pitch_score": None, "pitch_summary": "", "quote": None}


def _normalize_pitching_audit(raw: Any) -> Dict[str, Any]:
    out = _empty_pitching_audit()
    if not isinstance(raw, dict):
        return out
    score = raw.get("pitch_score")
    try:
        if score is not None:
            v = float(score)
            out["pitch_score"] = max(0.0, min(100.0, v))
    except (TypeError, ValueError):
        pass
    out["pitch_summary"] = str(raw.get("pitch_summary") or "")[:2500]
    quote = raw.get("quote")
    out["quote"] = str(quote)[:400] if quote else None
    return out


def _empty_objection_handling_audit() -> Dict[str, Any]:
    return {"objection_score": None, "objection_summary": "", "objections": []}


_ALLOWED_OBJECTION_LABELS = {
    "think_about_it",
    "too_expensive",
    "bad_timing",
    "wont_work",
    "need_partner",
    "other",
}
_ALLOWED_CLASSIFICATIONS = {"fear", "logistics", "mixed"}


def _normalize_objections_list(items: Any) -> List[Dict[str, Any]]:
    if not isinstance(items, list):
        return []
    out: List[Dict[str, Any]] = []
    for item in items[:8]:
        if not isinstance(item, dict):
            continue
        label = str(item.get("objection_label") or "other").lower().strip()
        if label not in _ALLOWED_OBJECTION_LABELS:
            label = "other"
        classification = str(item.get("classification") or "mixed").lower().strip()
        if classification not in _ALLOWED_CLASSIFICATIONS:
            classification = "mixed"
        out.append({
            "objection_label": label,
            "surface_quote": str(item.get("surface_quote") or "")[:400],
            "classification": classification,
            "fear_addressed_first": bool(item.get("fear_addressed_first")),
            "sop_path_followed": bool(item.get("sop_path_followed")),
            "steps_hit": _str_list(item.get("steps_hit"), 12, 200),
            "steps_missed": _str_list(item.get("steps_missed"), 12, 200),
            "handled_well": bool(item.get("handled_well")),
            "summary": str(item.get("summary") or "")[:600],
            "quote": str(item.get("quote"))[:400] if item.get("quote") else None,
        })
    return out


def _normalize_objection_handling_audit(raw: Any) -> Dict[str, Any]:
    out = _empty_objection_handling_audit()
    if not isinstance(raw, dict):
        return out
    score = raw.get("objection_score")
    try:
        if score is not None:
            v = float(score)
            out["objection_score"] = max(0.0, min(100.0, v))
    except (TypeError, ValueError):
        pass
    out["objections"] = _normalize_objections_list(raw.get("objections"))
    out["objection_summary"] = str(raw.get("objection_summary") or "")[:2500]
    return out


def _normalize_prospect_questions(items: Any) -> List[Dict[str, Any]]:
    """Questions the prospect asked on the call: [{question, quote, answered_well}], at most 6,
    each with the prospect's quote."""
    if not isinstance(items, list):
        return []
    out: List[Dict[str, Any]] = []
    seen = set()
    for item in items:
        if len(out) >= 6:
            break
        if not isinstance(item, dict):
            continue
        question = " ".join(str(item.get("question") or "").split())[:200]
        # The prospect's own words are the evidence; a question without them is dropped.
        quote = " ".join(str(item.get("quote") or "").split())[:400]
        if len(question) < 8 or not quote or question.lower() in seen:
            continue
        seen.add(question.lower())
        out.append({
            "question": question,
            "quote": quote,
            "answered_well": bool(item.get("answered_well")),
        })
    return out


def _normalize_report(raw: Dict[str, Any]) -> Dict[str, Any]:
    """Validate and normalize the LLM output into a safe shape."""
    out: Dict[str, Any] = {
        "analysis_kind": "sales",
        "call_context": {
            "salesperson": "",
            "prospect": "",
            "topic": "",
            "background": "",
        },
        "discovery_audit": _empty_discovery_audit(),
        "pitching_audit": _empty_pitching_audit(),
        "objection_handling_audit": _empty_objection_handling_audit(),
        "prospect_questions": _normalize_prospect_questions(raw.get("prospect_questions")),
        "strengths": [],
        "weaknesses": [],
        "overall_impression": "",
        "call_score": None,
        "deal_outcome": _empty_deal_outcome(),
        "low_signal": bool(raw.get("low_signal")),
        "low_signal_reason": str(raw.get("low_signal_reason") or "")[:500],
    }

    # discovery / pitch / objections — omit empty shells; note when LLM skipped section
    if raw.get("discovery_audit") is None:
        da = _empty_discovery_audit()
        da["discovery_summary"] = "Nothing found on this call."
        out["discovery_audit"] = da
    else:
        out["discovery_audit"] = _normalize_discovery_audit(raw.get("discovery_audit"))

    if raw.get("pitching_audit") is None:
        pa = _empty_pitching_audit()
        pa["pitch_summary"] = "Nothing found on this call."
        out["pitching_audit"] = pa
    else:
        out["pitching_audit"] = _normalize_pitching_audit(raw.get("pitching_audit"))

    if raw.get("objection_handling_audit") is None:
        oa = _empty_objection_handling_audit()
        oa["objection_summary"] = "Nothing found on this call."
        out["objection_handling_audit"] = oa
    else:
        out["objection_handling_audit"] = _normalize_objection_handling_audit(
            raw.get("objection_handling_audit")
        )

    # call_context
    ctx = raw.get("call_context")
    if isinstance(ctx, dict):
        out["call_context"] = {
            "salesperson": str(ctx.get("salesperson") or "Salesperson")[:200],
            "prospect": str(ctx.get("prospect") or "Prospect")[:200],
            "topic": str(ctx.get("topic") or "")[:400],
            "background": str(ctx.get("background") or "")[:800],
        }

    # strengths / weaknesses
    for key in ("strengths", "weaknesses"):
        items = raw.get(key)
        if isinstance(items, list):
            out[key] = _normalize_observation_list(items)

    # overall_impression
    oi = raw.get("overall_impression")
    if isinstance(oi, str):
        out["overall_impression"] = oi[:2000]

    cs = raw.get("call_score")
    try:
        if cs is not None:
            v = float(cs)
            out["call_score"] = max(0.0, min(100.0, v))
    except (TypeError, ValueError):
        pass

    out["deal_outcome"] = _normalize_deal_outcome(raw.get("deal_outcome"))

    # If low_signal, zero out the meaningful content (incl. deal_outcome — we
    # cannot trust a "closed" signal extracted from a thin transcript).
    if out["low_signal"]:
        out["discovery_audit"] = _empty_discovery_audit()
        out["pitching_audit"] = _empty_pitching_audit()
        out["objection_handling_audit"] = _empty_objection_handling_audit()
        out["prospect_questions"] = []
        out["strengths"] = []
        out["weaknesses"] = []
        out["overall_impression"] = ""
        out["call_score"] = None
        out["deal_outcome"] = _empty_deal_outcome()

    return out


def _normalize_observation_list(items: list) -> List[Dict[str, Any]]:
    result = []
    for item in items[:6]:
        if not isinstance(item, dict):
            continue
        result.append({
            "title": str(item.get("title") or "")[:200],
            "detail": str(item.get("detail") or "")[:800],
            "timestamp": str(item.get("timestamp"))[:32] if item.get("timestamp") else None,
            "quote": str(item.get("quote"))[:500] if item.get("quote") else None,
        })
    return result


def _str_list(raw: Any, limit: int, max_len: int) -> List[str]:
    if not isinstance(raw, list):
        return []
    return [str(x)[:max_len] for x in raw[:limit] if x]

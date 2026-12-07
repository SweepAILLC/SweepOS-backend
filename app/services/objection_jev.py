"""
Jev (TypeSafe) category for each sales call objection, so core objection themes group by meaning.

Today a sales call objection becomes an org theme keyed by a hash of its words
(org_sales_theme_normalize.theme_key_and_label_from_clip). "I'd need to ask my wife" and
"my husband handles the money" land in two themes that each occur once, so the core objections
view rarely shows a pattern. Jev reads one objection at a time (its label, the prospect's quote
and the LLM's summary, no names) and answers one Noul per category, plus whether the coach
resolved it on the call. Question set objections-v1; the 7 categories are the same as call
insight Stage A (call_insight_jev.OBJECTION_CATEGORIES), so both features share one list.

Theme key: "cat:<category>" for the top category when its p >= JEV_TAG_ON (0.7). A top category
between JEV_TAG_OFF and JEV_TAG_ON is recorded as uncertain and keeps the word-hash key, as does
an objection no category reaches. Jev unavailable, refused or not approved: the word-hash key,
exactly as today.

Mode flag JEV_OBJECTIONS_MODE:
- off: nothing is sent (default)
- shadow: Jev is asked, one shadow row per objection compares its category with the one the
  call library LLM's objection_label implies; themes keep the word-hash key
- on: themes use the category key

Called from org_sales_theme_service.record_from_completed_call_library_report, which runs in the
call library job after the LLM report, so the Jev call is off the request path. Answers are cached
on report_json["_objections_jev"] by a hash of each objection's state, so a re-record never re-asks.
"""
from __future__ import annotations

import logging
from typing import Any, Dict, List, Mapping, Optional, Tuple

from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from app.core.config import settings
from app.services.call_insight_jev import OBJECTION_CATEGORIES
from app.services.jev_feature import JevFeature, client_identity

LOG = logging.getLogger(__name__)

FEATURE = "objections"
QUESTION_SET_VERSION = "objections-v1"
KIT = JevFeature(FEATURE, QUESTION_SET_VERSION, "JEV_OBJECTIONS_MODE", "objections_jev")
REPORT_CACHE_KEY = "_objections_jev"
THEME_KEY_PREFIX = "cat:"
CATEGORY_LABELS = {
    "price": "Price",
    "time": "No time",
    "partner_or_spouse": "Partner or spouse",
    "trust": "Trust in the result",
    "timing": "Timing",
    "fit": "Fit or need",
    "self_doubt": "Self-doubt",
}
# What the call library LLM's objection_label implies, for the shadow comparison only.
LLM_LABEL_TO_CATEGORY = {
    "too_expensive": "price",
    "bad_timing": "timing",
    "need_partner": "partner_or_spouse",
    "wont_work": "fit",
}
MAX_FIELD_CHARS = 600


def mode() -> str:
    return KIT.mode()


def questions() -> Dict[str, Dict[str, Any]]:
    from app.services.typesafe_client import noul

    q = {
        f"category_{cat}": noul(
            f"Is this objection mainly about {desc}?",
            true="That concern is the core reason the prospect gave for not buying now",
            false="That concern is absent, or only mentioned in passing beside the real reason",
        )
        for cat, desc in OBJECTION_CATEGORIES.items()
    }
    q["resolved_on_call"] = noul(
        "Did the coach resolve this objection on the call, so the prospect no longer held it?"
    )
    return q


def build_state(item: Mapping[str, Any]) -> str:
    """One objection, as the call library report holds it. No client or coach fields."""
    parts = ["A sales call objection raised by a prospect."]
    for label, key in (
        ("Label", "objection_label"),
        ("Prospect's words", "surface_quote"),
        ("Quote", "quote"),
        ("Summary", "summary"),
    ):
        v = str(item.get(key) or "").strip()
        if v:
            parts.append(f"{label}: {v[:MAX_FIELD_CHARS]}")
    return "\n".join(parts)


def _p(answers: Mapping[str, Any], key: str) -> Optional[float]:
    a = answers.get(key)
    if not isinstance(a, dict) or a.get("value") is None:
        return None
    try:
        return float(a["value"])
    except (TypeError, ValueError):
        return None


def categorize(answers: Mapping[str, Any]) -> Dict[str, Any]:
    """{category, uncertain_category, resolved_on_call} from one objection's answers.
    category is set only when the top category's p >= JEV_TAG_ON."""
    on, off = float(settings.JEV_TAG_ON), float(settings.JEV_TAG_OFF)
    scored = [(p, cat) for cat in OBJECTION_CATEGORIES if (p := _p(answers, f"category_{cat}")) is not None]
    top_p, top = max(scored) if scored else (None, None)
    resolved = _p(answers, "resolved_on_call")
    return {
        "category": top if top_p is not None and top_p >= on else None,
        "uncertain_category": top if top_p is not None and off <= top_p < on else None,
        "resolved_on_call": None if resolved is None else (True if resolved >= on else False if resolved < off else None),
    }


def theme_for(category: Optional[str]) -> Optional[Tuple[str, str]]:
    """(theme_key, label) for a category, or None to keep the word-hash key."""
    if category not in CATEGORY_LABELS:
        return None
    return THEME_KEY_PREFIX + category, CATEGORY_LABELS[category]


def _client(db: Session, org_id: Any, client_id: Any):
    if not client_id:
        return None
    try:
        from app.models.client import Client

        return db.query(Client).filter(Client.id == client_id, Client.org_id == org_id).first()
    except Exception:
        LOG.exception("objection_jev: client lookup failed")
        return None


def report_identity(db: Session, row: Any, client_id: Any):
    """Client name/handle from the CRM plus every other call attendee as the coach side, so the
    LLM's summaries ("Kai acknowledged Dana's budget") reach Jev as "Coach ... Client's"."""
    from app.services.typesafe_client import Identity

    base = client_identity(_client(db, row.org_id, client_id))
    coach_names: List[str] = []
    try:
        from app.models.fathom_call_record import FathomCallRecord

        rec_id = getattr(row, "fathom_call_record_id", None)
        rec = (
            db.query(FathomCallRecord)
            .filter(FathomCallRecord.id == rec_id, FathomCallRecord.org_id == row.org_id)
            .first()
            if rec_id
            else None
        )
        client_lower = {str(n).lower() for n in base.client_names}
        for a in (rec.attendees_json if rec is not None and isinstance(rec.attendees_json, list) else []):
            name = (a.get("name") or a.get("display_name")) if isinstance(a, dict) else None
            if name and str(name).lower() not in client_lower:
                coach_names.append(str(name))
    except Exception:
        LOG.exception("objection_jev: attendee lookup failed")
    return Identity(client_names=list(base.client_names), coach_names=list(base.coach_names) + coach_names,
                    other_terms=list(base.other_terms))


def themes_for_report(db: Session, row: Any, client_id: Any) -> List[Optional[Tuple[str, str]]]:
    """One entry per report_json.objection_handling_audit.objections item: the category theme
    to use in place of the word-hash key, or None. Always None outside mode on. Never raises."""
    rj = row.report_json if isinstance(getattr(row, "report_json", None), dict) else {}
    oha = rj.get("objection_handling_audit") if isinstance(rj.get("objection_handling_audit"), dict) else {}
    items = [i for i in (oha.get("objections") or []) if isinstance(i, dict)] if isinstance(oha.get("objections"), list) else []
    out: List[Optional[Tuple[str, str]]] = [None] * len(items)
    m = mode()
    if m == "off" or not items:
        return out
    shadow = m == "shadow"
    if shadow and not KIT.shadow_sampled():
        return out
    try:
        cache = rj.get(REPORT_CACHE_KEY) if isinstance(rj.get(REPORT_CACHE_KEY), dict) else {}
        identity = None
        changed = False
        for i, item in enumerate(items):
            state = build_state(item)
            h = KIT.state_hash(state)
            answers = cache.get(h) if isinstance(cache.get(h), dict) else None
            if answers is None:
                if identity is None:
                    identity = report_identity(db, row, client_id)
                answers = KIT.ask(state, questions(), org_id=row.org_id, identity=identity,
                                  subject_id=f"{row.id}:{i}")
                if answers is None:
                    continue
                cache[h] = answers
                changed = True
            read = categorize(answers)
            if shadow:
                llm_cat = LLM_LABEL_TO_CATEGORY.get(str(item.get("objection_label") or "").lower())
                KIT.record_shadow(
                    db, org_id=row.org_id, subject_type="call_library_objection", subject_id=f"{row.id}:{i}",
                    jev_json={"fields": {"category": read["category"]}, "decision": read["category"] is not None,
                              "uncertain_category": read["uncertain_category"],
                              "resolved_on_call": read["resolved_on_call"], "answers": answers},
                    baseline_json={"fields": {"category": llm_cat}, "decision": llm_cat is not None,
                                   "objection_label": item.get("objection_label")},
                )
            else:
                out[i] = theme_for(read["category"])
        if changed:
            rj = dict(rj)
            rj[REPORT_CACHE_KEY] = cache
            row.report_json = rj
            if hasattr(row, "_sa_instance_state"):
                flag_modified(row, "report_json")
    except Exception:
        LOG.exception("objection_jev: report %s failed; word-hash themes kept", getattr(row, "id", "?"))
        return [None] * len(items)
    return out

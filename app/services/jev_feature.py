"""
Shared plumbing for Jev features (Jev PRD, issue 16).

Every Jev feature does the same five things around its own questions: read its off | shadow | on
flag, hash the state it would send, cache Jev's answers on the row so it is asked only when the
state changes, call Jev without ever raising into the caller, and record a shadow row next to the
rule or LLM decision it would replace. JevFeature holds those; a feature module keeps only its
questions, its state builder and how answers become a decision.

Compliance (Jev PRD, "Data processing and legal review"): nothing here sends data unless
typesafe_client allows it: the API key, JEV_PROCESSING_APPROVED, and an org not listed in
JEV_ORG_OPT_OUT. Shadow rows hold answers and probabilities only, never state, and are purged
after JEV_SHADOW_RETENTION_DAYS.
"""
from __future__ import annotations

import hashlib
import logging
import random
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional

from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from app.core.config import settings

LOG = logging.getLogger(__name__)

MIN_CONFIDENCE = 0.6  # LLM.md: decisions below this confidence are not acted on


@dataclass(frozen=True)
class JevFeature:
    feature: str  # usage log + shadow rows
    question_set_version: str  # logged on every call; bump on any question change
    mode_setting: str  # JEV_*_MODE setting name
    meta_cache_key: str  # key on the row's `meta` JSON where answers are cached

    def mode(self) -> str:
        from app.services.typesafe_client import feature_mode, jev_available

        if not jev_available():
            return "off"
        return feature_mode(self.mode_setting)

    # ------------------------------------------------------------------ cache

    def state_hash(self, state: str) -> str:
        return hashlib.sha256(f"{self.question_set_version}\n{state}".encode("utf-8")).hexdigest()[:32]

    def cached(self, row: Any, state_hash: str) -> Optional[Dict[str, Any]]:
        meta = row.meta if isinstance(getattr(row, "meta", None), dict) else {}
        hit = meta.get(self.meta_cache_key)
        if isinstance(hit, dict) and hit.get("hash") == state_hash and isinstance(hit.get("answers"), dict):
            return hit["answers"]
        return None

    def store(self, row: Any, state_hash: str, answers: Dict[str, Any]) -> None:
        meta = dict(row.meta) if isinstance(getattr(row, "meta", None), dict) else {}
        meta[self.meta_cache_key] = {
            "hash": state_hash,
            "answers": answers,
            "at": datetime.now(timezone.utc).isoformat(),
        }
        row.meta = meta
        try:
            flag_modified(row, "meta")
        except Exception:
            pass  # plain objects in unit tests

    # ------------------------------------------------------------------ calls

    def shadow_sampled(self) -> bool:
        return random.random() <= float(settings.JEV_SHADOW_SAMPLE_RATE or 0)

    def ask(
        self,
        state: str,
        questions: Mapping[str, Mapping[str, Any]],
        *,
        org_id: Any,
        identity: Any,
        subject_id: Any = "?",
    ) -> Optional[Dict[str, Any]]:
        """Jev's answers (JSON-safe: value, confidence, probabilities per key), or None on any
        failure. Never raises: callers keep their rule or LLM path."""
        from app.services import typesafe_client

        try:
            result = typesafe_client.ask(
                state,
                questions,
                org_id=org_id,
                feature=self.feature,
                question_set_version=self.question_set_version,
                identity=identity,
            )
            return result.to_json()["answers"]
        except typesafe_client.JevUnavailableError as e:
            LOG.info("jev %s unavailable for %s: %s", self.feature, subject_id, e)
        except Exception:
            LOG.exception("jev %s failed for %s", self.feature, subject_id)
        return None

    def record_shadow(
        self,
        db: Optional[Session],
        *,
        org_id: Any,
        subject_type: str,
        subject_id: Any,
        jev_json: Dict[str, Any],
        baseline_json: Dict[str, Any],
    ) -> None:
        """One shadow row: Jev's answers/decision next to the decision it would replace.
        Answers and numbers only, never the state. Never raises."""
        if db is None:
            return
        try:
            from app.models.jev_shadow_result import JevShadowResult

            with db.begin_nested():
                db.add(JevShadowResult(
                    id=uuid.uuid4(),
                    org_id=org_id,
                    feature=self.feature,
                    subject_type=subject_type,
                    subject_id=str(subject_id),
                    question_set_version=self.question_set_version,
                    jev_json=jev_json,
                    llm_json=baseline_json,
                ))
        except Exception:
            LOG.exception("jev %s shadow write failed", self.feature)


def confident(answer: Optional[Mapping[str, Any]], floor: float = MIN_CONFIDENCE) -> bool:
    return bool(answer) and answer.get("value") is not None and float(answer.get("confidence") or 0) >= floor


def client_identity(client: Any):
    """Everything about a client that names them, for typesafe_client.ask to strip."""
    from app.services.typesafe_client import Identity

    names = [n for n in (getattr(client, "first_name", None), getattr(client, "last_name", None)) if n]
    full = " ".join(names)
    handles = [h for h in (getattr(client, "instagram", None),) if h]
    return Identity(client_names=[full, *names] if full else names, other_terms=handles)


# ---------------------------------------------------------------------- retention + report


def purge_shadow_rows(db: Session, *, now: Optional[datetime] = None) -> int:
    """Delete shadow rows older than JEV_SHADOW_RETENTION_DAYS (0 keeps them). Returns rows deleted."""
    from app.models.jev_shadow_result import JevShadowResult

    days = int(settings.JEV_SHADOW_RETENTION_DAYS or 0)
    if days <= 0:
        return 0
    cutoff = (now or datetime.now(timezone.utc)) - timedelta(days=days)
    n = db.query(JevShadowResult).filter(JevShadowResult.created_at < cutoff).delete(synchronize_session=False)
    db.commit()
    return int(n or 0)


def _baseline_decision(baseline: Mapping[str, Any]) -> Any:
    for key in ("decision", "rule_decision", "llm_decision"):
        if key in baseline:
            return baseline[key]
    return None


def shadow_report(rows: Iterable[Any], *, top: int = 10) -> Dict[str, Any]:
    """Per feature: sample size, agreement where both sides made a yes/no decision, a confidence
    histogram per question, and the subjects where Jev and the baseline disagree."""
    by_feature: Dict[str, List[Any]] = defaultdict(list)
    for r in rows:
        by_feature[r.feature].append(r)
    out: Dict[str, Any] = {}
    for feature, items in sorted(by_feature.items()):
        compared = agreed = undecided = 0
        field_counts: Dict[str, List[int]] = defaultdict(lambda: [0, 0])  # field -> [agreed, compared]
        disagreements: List[Dict[str, Any]] = []
        hist: Dict[str, Counter] = defaultdict(Counter)
        versions: Counter = Counter()
        for r in items:
            versions[r.question_set_version] += 1
            jev = r.jev_json if isinstance(r.jev_json, dict) else {}
            base = r.llm_json if isinstance(r.llm_json, dict) else {}
            for key, ans in (jev.get("answers") or {}).items():
                if isinstance(ans, dict) and ans.get("confidence") is not None:
                    bucket = min(int(float(ans["confidence"]) * 10), 9) / 10
                    hist[key][f"{bucket:.1f}"] += 1
            jf, bf = jev.get("fields"), base.get("fields")
            if isinstance(jf, dict) and isinstance(bf, dict):
                for k, v in jf.items():
                    if k in bf and k != "uncertain":
                        field_counts[k][1] += 1
                        field_counts[k][0] += int(v == bf[k])
            j, b = jev.get("decision"), _baseline_decision(base)
            if isinstance(j, bool) and isinstance(b, bool):
                compared += 1
                if j == b:
                    agreed += 1
                elif len(disagreements) < top:
                    disagreements.append({"org_id": str(r.org_id), "subject_id": r.subject_id, "jev": j, "baseline": b})
            elif "decision" in jev and j is None:
                undecided += 1
        out[feature] = {
            "rows": len(items),
            "question_set_versions": dict(versions),
            "compared": compared,
            "agreement_pct": round(100 * agreed / compared, 1) if compared else None,
            "jev_undecided": undecided,
            "confidence_histogram": {k: dict(sorted(v.items())) for k, v in sorted(hist.items())},
            "field_agreement_pct": {
                k: round(100 * a / c, 1) for k, (a, c) in sorted(field_counts.items()) if c
            },
            "disagreements": disagreements,
        }
    return out

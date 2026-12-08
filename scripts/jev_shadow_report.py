#!/usr/bin/env python3
"""
Jev shadow agreement report (Jev PRD, issues 4 and 16).

Reads jev_shadow_results and prints, per feature: rows, question-set versions, agreement with the
rule or LLM decision it would replace, a confidence histogram per question, and the subjects
where they disagree (ids only; the rows hold no client text).

    python scripts/jev_shadow_report.py [--feature testimonial] [--org <uuid>] [--days 30] [--json]
"""
import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.db.session import SessionLocal  # noqa: E402
from app.models.jev_shadow_result import JevShadowResult  # noqa: E402
from app.services.jev_feature import shadow_report  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[1])
    ap.add_argument("--feature")
    ap.add_argument("--org", help="limit to one org id")
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--json", action="store_true", help="print JSON instead of text")
    args = ap.parse_args()

    db = SessionLocal()
    try:
        q = db.query(JevShadowResult).filter(
            JevShadowResult.created_at >= datetime.now(timezone.utc) - timedelta(days=args.days)
        )
        if args.feature:
            q = q.filter(JevShadowResult.feature == args.feature)
        if args.org:
            q = q.filter(JevShadowResult.org_id == args.org)
        report = shadow_report(q.all())
    finally:
        db.close()

    if args.json:
        print(json.dumps(report, indent=2, default=str))
        return
    if not report:
        print("No shadow rows in range.")
        return
    for feature, r in report.items():
        agree = "n/a" if r["agreement_pct"] is None else f"{r['agreement_pct']}%"
        print(f"\n{feature}: {r['rows']} rows, versions {r['question_set_versions']}")
        print(f"  agreement {agree} over {r['compared']} compared; Jev undecided {r['jev_undecided']}")
        for key, pct in r.get("field_agreement_pct", {}).items():
            print(f"  field {key}: {pct}% agree")
        for key, hist in r["confidence_histogram"].items():
            print(f"  confidence {key}: " + " ".join(f"{b}:{n}" for b, n in hist.items()))
        for d in r["disagreements"]:
            print(f"  disagree org={d['org_id']} subject={d['subject_id']} jev={d['jev']} baseline={d['baseline']}")


if __name__ == "__main__":
    main()

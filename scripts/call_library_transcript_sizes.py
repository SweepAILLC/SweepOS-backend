#!/usr/bin/env python3
"""
Jev PRD issue 10: how big are sales call transcripts, in tokens (chars / 4)?

Read-only. Counts the transcript Fathom stored for each call the call library graded as a sales
call (call_library_reports.analysis_kind = 'sales') in the last --days days, and reports the share
above --limit tokens (Jev's 32k state minus the longest question and headroom = 28k by default).
Prints numbers only, never transcript text.

    python scripts/call_library_transcript_sizes.py [--days 90] [--limit 28000] [--org <uuid>] [--all-kinds]
"""
import argparse
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sqlalchemy import func  # noqa: E402

from app.db.session import SessionLocal  # noqa: E402
from app.models.call_library_report import CallLibraryReport  # noqa: E402
from app.models.fathom_call_record import FathomCallRecord  # noqa: E402


def pct(sorted_vals, q):
    if not sorted_vals:
        return 0
    return sorted_vals[min(len(sorted_vals) - 1, int(q * len(sorted_vals)))]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--limit", type=int, default=28000)
    ap.add_argument("--org")
    ap.add_argument("--all-kinds", action="store_true", help="include glance (non-sales) calls")
    a = ap.parse_args()

    since = datetime.now(timezone.utc) - timedelta(days=a.days)
    db = SessionLocal()
    try:
        q = (
            db.query(CallLibraryReport.analysis_kind, func.length(FathomCallRecord.transcript_snippet))
            .join(FathomCallRecord, FathomCallRecord.id == CallLibraryReport.fathom_call_record_id)
            .filter(CallLibraryReport.created_at >= since, FathomCallRecord.transcript_snippet.isnot(None))
        )
        if not a.all_kinds:
            q = q.filter(CallLibraryReport.analysis_kind == "sales")
        if a.org:
            q = q.filter(CallLibraryReport.org_id == a.org)
        tokens = sorted(int(n or 0) // 4 for _, n in q.all())
    finally:
        db.close()

    n = len(tokens)
    over = sum(1 for t in tokens if t > a.limit)
    print(f"calls: {n} ({'all kinds' if a.all_kinds else 'sales'}, last {a.days} days)")
    if not n:
        return
    print(f"tokens  p50={pct(tokens, .5)}  p90={pct(tokens, .9)}  p99={pct(tokens, .99)}  max={tokens[-1]}")
    print(f"over {a.limit}: {over} ({100 * over / n:.1f}%)")
    for lo, hi in ((0, 5000), (5000, 10000), (10000, 20000), (20000, 28000), (28000, 10**9)):
        k = sum(1 for t in tokens if lo <= t < hi)
        print(f"  {lo:>6}-{'' if hi == 10**9 else hi:<6} {k:>4}  {100 * k / n:5.1f}%")


if __name__ == "__main__":
    main()

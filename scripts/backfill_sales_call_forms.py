"""Fill closer forms for sales calls analyzed before the forms existed.

Usage (from backend/): python scripts/backfill_sales_call_forms.py [--org <uuid>] [--limit 500]
Reads stored reports and call insights only; makes no LLM calls. Safe to re-run: calls that
already have a form are skipped.
"""
import argparse
import os
import sys
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.db.session import SessionLocal  # noqa: E402
from app.models.organization import Organization  # noqa: E402
from app.services.sales_call_form import backfill_sales_call_forms  # noqa: E402


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--org", help="One organization id; default every organization")
    p.add_argument("--limit", type=int, default=500, help="Most forms to write per organization")
    args = p.parse_args()
    db = SessionLocal()
    try:
        org_ids = [uuid.UUID(args.org)] if args.org else [o.id for o in db.query(Organization.id)]
        total = 0
        for oid in org_ids:
            n = backfill_sales_call_forms(db, oid, limit=args.limit)
            if n:
                print(f"org {oid}: {n} form(s)")
            total += n
        print(f"done: {total} form(s) across {len(org_ids)} org(s)")
    finally:
        db.close()


if __name__ == "__main__":
    main()

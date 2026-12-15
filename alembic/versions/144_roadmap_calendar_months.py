"""Roadmap months follow the calendar.

Revision ID: 144
Revises: 143

Roadmap months used to run from the program's start day (Mar 15 - Apr 14, ...). They
now follow calendar months: a program that starts mid-month opens with the days left in
that month and closes with the days of its last month (see
app/services/client_roadmap.py::month_buckets).

Month rows (phase name, focus, goals, intangible goals and their done flags) are keyed
by month_index, so on roadmaps that don't start on the 1st each existing row moves to
the calendar month that holds most of its days. Rows that land on the same month merge
(the larger overlap keeps its fields; the other's intangible goals are appended). New
months get an empty row at the roadmap's monthly goal. Weeks and tasks are keyed by
date and don't move. Orgs with a roadmap but no program end date get the end the old
month count implied, so the program keeps its length.

Default phase names ("Month 3") are cleared: the page now names months itself, and the
number no longer matches once a lead-in month exists.

The logic is copied here (not imported) so this migration keeps working as the app
code changes. Downgrade is a no-op: the old layout can't be recovered from the new one,
and the old code reads the moved rows without error.
"""
from __future__ import annotations

import calendar
import json
import re
import uuid
from datetime import date, datetime, timedelta

import sqlalchemy as sa
from alembic import op

revision = "144"
down_revision = "143"
branch_labels = None
depends_on = None

MAX_PROGRAM_MONTHS = 36
DEFAULT_PHASE = re.compile(r"^\s*Month\s+\d+\s*$")


def _add_months(d: date, months: int) -> date:
    m = d.month - 1 + months
    y = d.year + m // 12
    m = m % 12 + 1
    return date(y, m, min(d.day, calendar.monthrange(y, m)[1]))


def _month_end(d: date) -> date:
    return date(d.year, d.month, calendar.monthrange(d.year, d.month)[1])


def _old_end(start: date, n: int) -> date:
    return _add_months(start, n) - timedelta(days=1)


def _old_buckets(start: date, end: date):
    n = 1
    while _old_end(start, n) < end and n < MAX_PROGRAM_MONTHS:
        n += 1
    return [(_add_months(start, i - 1), min(_old_end(start, i), end)) for i in range(1, n + 1)]


def _new_buckets(start: date, end: date):
    out = []
    first = start
    while first <= end and len(out) <= MAX_PROGRAM_MONTHS:
        last = min(_month_end(first), end)
        out.append((first, last))
        first = last + timedelta(days=1)
    if not out:
        return [(start, start)]
    if len(out) > 1:
        f, l = out[-1]
        if l - timedelta(days=l.weekday()) < f:  # no Monday: fold into the month before
            out[-2] = (out[-2][0], l)
            out.pop()
    return out


def _overlap(a, b) -> int:
    lo, hi = max(a[0], b[0]), min(a[1], b[1])
    return (hi - lo).days + 1 if hi >= lo else 0


def _as_date(v):
    return v.date() if isinstance(v, datetime) else v


def _json(v, default):
    if v is None:
        return default
    return json.loads(v) if isinstance(v, str) else v


def upgrade() -> None:
    bind = op.get_bind()
    roadmaps = bind.execute(
        sa.text(
            """
            SELECT r.id, r.org_id, r.start_date, r.duration_months, r.target_monthly_revenue_cents,
                   o.program_end_date
            FROM client_roadmaps r JOIN organizations o ON o.id = r.org_id
            -- The roadmap the app shows (published first, then newest) comes first in each
            -- org, so it is the one that sets a missing program end date.
            ORDER BY r.org_id, (r.status = 'published') DESC, r.updated_at DESC
            """
        )
    ).mappings().all()

    backfilled = {}  # org id -> end date written this run (an org can hold drafts too)
    for r in roadmaps:
        start = _as_date(r["start_date"])
        org_end = backfilled.get(r["org_id"]) or _as_date(r["program_end_date"])
        if org_end is not None and org_end >= start:
            end = org_end
        else:
            end = _old_end(start, int(r["duration_months"] or 6))
            if org_end is None:
                backfilled[r["org_id"]] = end
                bind.execute(
                    sa.text("UPDATE organizations SET program_end_date = :end WHERE id = :org"),
                    {"end": end, "org": r["org_id"]},
                )

        old = _old_buckets(start, end)
        new = _new_buckets(start, end)
        rows = bind.execute(
            sa.text(
                """
                SELECT id, month_index, phase_name, intangible_goals
                FROM client_roadmap_months WHERE roadmap_id = :rid AND org_id = :org
                """
            ),
            {"rid": r["id"], "org": r["org_id"]},
        ).mappings().all()

        # Each old month goes to the new month holding most of its days.
        keep = {}  # new index -> (overlap, row)
        drop = []
        for row in rows:
            i = int(row["month_index"])
            if not 1 <= i <= len(old):
                drop.append((row, None))
                continue
            scores = [_overlap(old[i - 1], b) for b in new]
            j = max(range(len(new)), key=lambda k: (scores[k], -k)) + 1
            if j in keep:
                if scores[j - 1] > keep[j][0]:
                    drop.append((keep[j][1], j))
                    keep[j] = (scores[j - 1], row)
                else:
                    drop.append((row, j))
            else:
                keep[j] = (scores[j - 1], row)

        # Fold a dropped row's intangible goals into the month it merged with.
        extra = {}
        for row, j in drop:
            if j is not None:
                extra.setdefault(j, []).extend(_json(row["intangible_goals"], []))
            bind.execute(sa.text("DELETE FROM client_roadmap_months WHERE id = :id"), {"id": row["id"]})

        # Two steps (negative, then final) so the (roadmap_id, month_index) unique key holds.
        for j, (_, row) in keep.items():
            bind.execute(
                sa.text("UPDATE client_roadmap_months SET month_index = :tmp WHERE id = :id"),
                {"tmp": -j, "id": row["id"]},
            )
        for j, (_, row) in keep.items():
            params = {"idx": j, "id": row["id"]}
            sets = ["month_index = :idx"]
            if DEFAULT_PHASE.match(row["phase_name"] or ""):
                sets.append("phase_name = ''")
            if extra.get(j):
                params["goals"] = json.dumps(_json(row["intangible_goals"], []) + extra[j])
                sets.append("intangible_goals = CAST(:goals AS JSONB)")
            bind.execute(sa.text(f"UPDATE client_roadmap_months SET {', '.join(sets)} WHERE id = :id"), params)

        for j in range(1, len(new) + 1):
            if j in keep:
                continue
            bind.execute(
                sa.text(
                    """
                    INSERT INTO client_roadmap_months
                        (id, roadmap_id, org_id, month_index, phase_name, focus, revenue_goal_cents,
                         rate_overrides, intangible_goals, created_at, updated_at)
                    VALUES (:id, :rid, :org, :idx, '', '', :goal, '{}'::jsonb, '[]'::jsonb, now(), now())
                    """
                ),
                {
                    "id": uuid.uuid4(),
                    "rid": r["id"],
                    "org": r["org_id"],
                    "idx": j,
                    "goal": int(r["target_monthly_revenue_cents"] or 0),
                },
            )

        bind.execute(
            sa.text("UPDATE client_roadmaps SET duration_months = :n WHERE id = :rid"),
            {"n": len(new), "rid": r["id"]},
        )


def downgrade() -> None:
    pass

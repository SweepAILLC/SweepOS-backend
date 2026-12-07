"""Roadmaps use one monthly goal: set it on the current and future months.

Roadmaps used to ramp month goals from the client's current revenue up to the goal.
Now every month carries the roadmap's monthly goal, and the coach raises that one
goal as the client grows. This sets the month containing today and every later
month to the roadmap's target; months already over keep their goals, so pacing to
date doesn't change.

Data only, no schema change. A month ends at the org's program end date when that
comes first, matching the app. Downgrade is a no-op: the ramped goals can't be
rebuilt, and the app can re-plan them from the goal input.

Revision ID: 127
Revises: 126
"""
from __future__ import annotations

import calendar
from datetime import date, datetime, timedelta

import sqlalchemy as sa
from alembic import op

revision = "127"
down_revision = "126"
branch_labels = None
depends_on = None


def _add_months(d: date, months: int) -> date:
    m = d.month - 1 + months
    y = d.year + m // 12
    m = m % 12 + 1
    return date(y, m, min(d.day, calendar.monthrange(y, m)[1]))


def _as_date(v):
    return v.date() if isinstance(v, datetime) else v


def upgrade() -> None:
    conn = op.get_bind()
    today = datetime.utcnow().date()
    roadmaps = conn.execute(
        sa.text(
            """
            SELECT r.id, r.start_date, r.target_monthly_revenue_cents, o.program_end_date
            FROM client_roadmaps r
            JOIN organizations o ON o.id = r.org_id
            WHERE r.target_monthly_revenue_cents > 0
            """
        )
    ).fetchall()
    for rid, start, target, program_end in roadmaps:
        start = _as_date(start)
        program_end = _as_date(program_end)
        months = conn.execute(
            sa.text("SELECT id, month_index FROM client_roadmap_months WHERE roadmap_id = :r"),
            {"r": rid},
        ).fetchall()
        for mid, idx in months:
            last = _add_months(start, idx) - timedelta(days=1)
            if program_end is not None and program_end >= start:
                last = min(last, program_end)
            if last < today:
                continue  # month is over: keep its goal
            conn.execute(
                sa.text("UPDATE client_roadmap_months SET revenue_goal_cents = :g WHERE id = :id"),
                {"g": int(target), "id": mid},
            )


def downgrade() -> None:
    pass

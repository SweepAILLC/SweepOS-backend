"""Consulting client roadmap: roadmaps, months, weeks, tasks.

New tables only; nothing existing changes. Weekly targets and pacing are
computed at read time, so only goals, overrides and tasks are stored.

Revision ID: 124
Revises: 123
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "124"
down_revision = "123"
branch_labels = None
depends_on = None

UUID = postgresql.UUID(as_uuid=True)
JSONB = postgresql.JSONB()


def _id() -> sa.Column:
    return sa.Column("id", UUID, primary_key=True)


def _org() -> sa.Column:
    return sa.Column("org_id", UUID, sa.ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False)


def _roadmap() -> sa.Column:
    return sa.Column("roadmap_id", UUID, sa.ForeignKey("client_roadmaps.id", ondelete="CASCADE"), nullable=False)


def _user(name: str) -> sa.Column:
    return sa.Column(name, UUID, sa.ForeignKey("users.id", ondelete="SET NULL"), nullable=True)


def _stamps() -> list[sa.Column]:
    return [
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
    ]


def upgrade() -> None:
    op.create_table(
        "client_roadmaps",
        _id(),
        _org(),
        sa.Column("title", sa.String(160), nullable=False),
        sa.Column("start_date", sa.Date(), nullable=False),
        sa.Column("duration_months", sa.Integer(), nullable=False),
        sa.Column("baseline_monthly_revenue_cents", sa.BigInteger(), nullable=False),
        sa.Column("target_monthly_revenue_cents", sa.BigInteger(), nullable=False),
        sa.Column("aov_cents", sa.BigInteger(), nullable=False),
        sa.Column("funnel_mode", sa.String(16), nullable=False),
        sa.Column("rates", JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("template_key", sa.String(64), nullable=True),
        sa.Column("status", sa.String(16), nullable=False),
        _user("created_by_user_id"),
        sa.Column("published_at", sa.DateTime(), nullable=True),
        *_stamps(),
    )
    op.create_index("ix_client_roadmaps_org_id", "client_roadmaps", ["org_id"])
    # One published roadmap per org.
    op.create_index(
        "uq_client_roadmaps_org_published",
        "client_roadmaps",
        ["org_id"],
        unique=True,
        postgresql_where=sa.text("status = 'published'"),
    )

    op.create_table(
        "client_roadmap_months",
        _id(),
        _roadmap(),
        _org(),
        sa.Column("month_index", sa.Integer(), nullable=False),
        sa.Column("phase_name", sa.String(120), nullable=False),
        sa.Column("focus", sa.Text(), nullable=False),
        sa.Column("revenue_goal_cents", sa.BigInteger(), nullable=False),
        sa.Column("rate_overrides", JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("intangible_goals", JSONB, nullable=False, server_default=sa.text("'[]'::jsonb")),
        *_stamps(),
        sa.UniqueConstraint("roadmap_id", "month_index", name="uq_client_roadmap_months_index"),
    )
    op.create_index("ix_client_roadmap_months_org_id", "client_roadmap_months", ["org_id"])

    op.create_table(
        "client_roadmap_weeks",
        _id(),
        _roadmap(),
        _org(),
        sa.Column("week_start", sa.Date(), nullable=False),
        sa.Column("focus", sa.Text(), nullable=False),
        sa.Column("pro_tip", sa.Text(), nullable=False),
        sa.Column("coach_note", sa.Text(), nullable=False),
        sa.Column("client_note", sa.Text(), nullable=False),
        sa.Column("target_overrides", JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("completed_at", sa.DateTime(), nullable=True),
        *_stamps(),
        sa.UniqueConstraint("roadmap_id", "week_start", name="uq_client_roadmap_weeks_start"),
    )
    op.create_index("ix_client_roadmap_weeks_org_id", "client_roadmap_weeks", ["org_id"])

    op.create_table(
        "client_roadmap_tasks",
        _id(),
        _roadmap(),
        _org(),
        sa.Column("week_start", sa.Date(), nullable=False),
        sa.Column("title", sa.String(200), nullable=False),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("due_date", sa.Date(), nullable=True),
        sa.Column("resource_doc_id", sa.String(128), nullable=True),
        sa.Column("sort_order", sa.Integer(), nullable=False),
        sa.Column("source", sa.String(16), nullable=False),
        _user("created_by_user_id"),
        sa.Column("completed_at", sa.DateTime(), nullable=True),
        _user("completed_by_user_id"),
        *_stamps(),
    )
    op.create_index("ix_client_roadmap_tasks_org_id", "client_roadmap_tasks", ["org_id"])
    op.create_index("ix_client_roadmap_tasks_roadmap_week", "client_roadmap_tasks", ["roadmap_id", "week_start"])


def downgrade() -> None:
    op.drop_index("ix_client_roadmap_tasks_roadmap_week", table_name="client_roadmap_tasks")
    op.drop_index("ix_client_roadmap_tasks_org_id", table_name="client_roadmap_tasks")
    op.drop_table("client_roadmap_tasks")
    op.drop_index("ix_client_roadmap_weeks_org_id", table_name="client_roadmap_weeks")
    op.drop_table("client_roadmap_weeks")
    op.drop_index("ix_client_roadmap_months_org_id", table_name="client_roadmap_months")
    op.drop_table("client_roadmap_months")
    op.drop_index("uq_client_roadmaps_org_published", table_name="client_roadmaps")
    op.drop_index("ix_client_roadmaps_org_id", table_name="client_roadmaps")
    op.drop_table("client_roadmaps")

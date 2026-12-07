"""Lead scoring columns on clients + pipeline_notifications table.

Additive only: five nullable columns on clients and one new table, no
backfill (the worker sweep scores leads after deploy).

- clients.lead_score / lead_score_band / lead_score_factors / lead_score_at:
  the deterministic 0-100 lead score and the factors behind it.
- clients.lead_priority_override: an operator's 'high' / 'low' pin.
- pipeline_notifications: one row per automated stage move that needs a
  human (went cold, no-show back to engaged, entered offboarding). Read by
  the in-app bell and the daily email digest.

Revision ID: 129
Revises: 128
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "129"
down_revision = "128"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("clients", sa.Column("lead_score", sa.SmallInteger(), nullable=True))
    op.add_column("clients", sa.Column("lead_score_band", sa.String(8), nullable=True))
    op.add_column("clients", sa.Column("lead_score_factors", sa.JSON(), nullable=True))
    op.add_column("clients", sa.Column("lead_score_at", sa.DateTime(), nullable=True))
    op.add_column("clients", sa.Column("lead_priority_override", sa.String(8), nullable=True))
    op.create_index(
        "ix_clients_org_lead_score",
        "clients",
        ["org_id", sa.text("lead_score DESC")],
        postgresql_where=sa.text("lead_score IS NOT NULL"),
    )

    op.create_table(
        "pipeline_notifications",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "org_id", postgresql.UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False,
        ),
        sa.Column(
            "client_id", postgresql.UUID(as_uuid=True),
            sa.ForeignKey("clients.id", ondelete="CASCADE"), nullable=False,
        ),
        sa.Column("kind", sa.String(32), nullable=False),
        sa.Column("priority", sa.String(8), nullable=False, server_default="normal"),
        sa.Column("lead_score", sa.SmallInteger(), nullable=True),
        sa.Column("title", sa.String(255), nullable=False),
        sa.Column("body", sa.Text(), nullable=True),
        sa.Column("from_state", sa.String(32), nullable=True),
        sa.Column("to_state", sa.String(32), nullable=True),
        sa.Column("transition_date", sa.Date(), nullable=False),
        sa.Column("read_at", sa.DateTime(), nullable=True),
        sa.Column(
            "read_by_user_id", postgresql.UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="SET NULL"), nullable=True,
        ),
        sa.Column("snoozed_until", sa.DateTime(), nullable=True),
        sa.Column("emailed_at", sa.DateTime(), nullable=True),
        sa.Column("email_attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("email_next_attempt_at", sa.DateTime(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.UniqueConstraint(
            "client_id", "kind", "transition_date", name="uq_pipeline_notifications_client_kind_day"
        ),
    )
    op.create_index("ix_pipeline_notifications_org_id", "pipeline_notifications", ["org_id"])
    op.create_index(
        "ix_pipeline_notifications_unread",
        "pipeline_notifications",
        ["org_id", sa.text("created_at DESC")],
        postgresql_where=sa.text("read_at IS NULL"),
    )
    op.create_index(
        "ix_pipeline_notifications_unemailed",
        "pipeline_notifications",
        ["org_id"],
        postgresql_where=sa.text("emailed_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_pipeline_notifications_unemailed", table_name="pipeline_notifications")
    op.drop_index("ix_pipeline_notifications_unread", table_name="pipeline_notifications")
    op.drop_index("ix_pipeline_notifications_org_id", table_name="pipeline_notifications")
    op.drop_table("pipeline_notifications")
    op.drop_index("ix_clients_org_lead_score", table_name="clients")
    for col in ("lead_priority_override", "lead_score_at", "lead_score_factors", "lead_score_band", "lead_score"):
        op.drop_column("clients", col)

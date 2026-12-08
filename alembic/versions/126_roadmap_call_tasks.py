"""Roadmap tasks drafted from Fathom call takeaways.

Two additive columns on client_roadmap_tasks:
- pending_approval: drafts the coach hasn't approved yet; hidden from the client.
- origin_ref: where an auto-created task came from (e.g. "call:<insight id>:<n>"), so
  re-running a call's analysis doesn't add the same task twice.

The NOT NULL column has a server default, which Postgres 11+ adds without rewriting
the table.

Revision ID: 126
Revises: 125
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "126"
down_revision = "125"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "client_roadmap_tasks",
        sa.Column("pending_approval", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.add_column("client_roadmap_tasks", sa.Column("origin_ref", sa.String(96), nullable=True))
    op.create_index(
        "ix_client_roadmap_tasks_origin_ref",
        "client_roadmap_tasks",
        ["roadmap_id", "origin_ref"],
        unique=True,
        postgresql_where=sa.text("origin_ref IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_client_roadmap_tasks_origin_ref", table_name="client_roadmap_tasks")
    op.drop_column("client_roadmap_tasks", "origin_ref")
    op.drop_column("client_roadmap_tasks", "pending_approval")

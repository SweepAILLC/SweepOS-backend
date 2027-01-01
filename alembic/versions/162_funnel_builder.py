"""Funnel builder: step reset date, test hosts, test events, and the MCP build switch.

- funnels.steps_changed_at: step analytics count from this moment (naive UTC). NULL = never changed.
- funnels.test_hosts: extra page hosts whose events are test traffic.
- events.is_test: NULL or false counts as real, so existing rows need no backfill.
- organizations.mcp_funnel_build_enabled: lets an MCP agent change funnels. Off by default.

Revision ID: 162
Revises: 161
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "162"
down_revision = "161"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("funnels", sa.Column("steps_changed_at", sa.DateTime(), nullable=True))
    op.add_column("funnels", sa.Column("test_hosts", JSONB(), nullable=True))
    op.add_column("events", sa.Column("is_test", sa.Boolean(), nullable=True))
    op.add_column(
        "organizations",
        sa.Column("mcp_funnel_build_enabled", sa.Boolean(), nullable=False, server_default="false"),
    )


def downgrade() -> None:
    op.drop_column("organizations", "mcp_funnel_build_enabled")
    op.drop_column("events", "is_test")
    op.drop_column("funnels", "test_hosts")
    op.drop_column("funnels", "steps_changed_at")

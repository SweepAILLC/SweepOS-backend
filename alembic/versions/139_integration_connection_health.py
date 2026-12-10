"""integration_connection_health: which org connections need the org to reconnect.

Background jobs stop retrying a connection marked needs_reconnect (one check a
day instead of every few minutes) and the app shows the org what to fix.
New empty table, so creating it takes no lock on any existing table.

Revision ID: 139
Revises: 138
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "139"
down_revision = "138"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "integration_connection_health",
        sa.Column("id", UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column(
            "org_id",
            UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("provider", sa.String(32), nullable=False),
        sa.Column("capability", sa.String(16), nullable=False, server_default="credentials"),
        sa.Column("status", sa.String(24), nullable=False, server_default="ok"),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("broken_since", sa.DateTime(), nullable=True),
        sa.Column("last_checked_at", sa.DateTime(), nullable=True),
        sa.Column("last_ok_at", sa.DateTime(), nullable=True),
        sa.Column("updated_at", sa.DateTime(), nullable=False, server_default=sa.text("now()")),
        sa.UniqueConstraint("org_id", "provider", "capability", name="uq_integration_health_org_provider_cap"),
    )
    op.create_index("ix_integration_connection_health_org_id", "integration_connection_health", ["org_id"])


def downgrade() -> None:
    op.drop_index("ix_integration_connection_health_org_id", table_name="integration_connection_health")
    op.drop_table("integration_connection_health")

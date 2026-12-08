"""Per-closer Fathom account connections; call records carry their connection + closer.

Additive only: new table plus two nullable columns on fathom_call_records.

Revision ID: 121
Revises: 120
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "121"
down_revision = "120"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "fathom_account_connections",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "org_id", postgresql.UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False,
        ),
        sa.Column(
            "user_id", postgresql.UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False,
        ),
        sa.Column("label", sa.String(120), nullable=True),
        sa.Column("api_key", sa.Text(), nullable=False),
        sa.Column("webhook_id", sa.String(200), nullable=True),
        sa.Column("webhook_secret", sa.Text(), nullable=True),
        sa.Column("webhook_url", sa.Text(), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("last_call_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.UniqueConstraint("org_id", "user_id", name="uq_fathom_conn_org_user"),
    )
    op.create_index("ix_fathom_conn_org", "fathom_account_connections", ["org_id"])
    op.create_index("ix_fathom_conn_user", "fathom_account_connections", ["user_id"])

    op.add_column(
        "fathom_call_records",
        sa.Column(
            "connection_id", postgresql.UUID(as_uuid=True),
            sa.ForeignKey("fathom_account_connections.id", ondelete="SET NULL"), nullable=True,
        ),
    )
    op.add_column(
        "fathom_call_records",
        sa.Column(
            "closer_user_id", postgresql.UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="SET NULL"), nullable=True,
        ),
    )
    op.create_index("ix_fathom_call_closer", "fathom_call_records", ["org_id", "closer_user_id"])


def downgrade() -> None:
    op.drop_index("ix_fathom_call_closer", table_name="fathom_call_records")
    op.drop_column("fathom_call_records", "closer_user_id")
    op.drop_column("fathom_call_records", "connection_id")
    op.drop_index("ix_fathom_conn_user", table_name="fathom_account_connections")
    op.drop_index("ix_fathom_conn_org", table_name="fathom_account_connections")
    op.drop_table("fathom_account_connections")

"""DM conversation assignment: setter credit on the client, and assignee indexes.

Additive only: one nullable column, two indexes, no backfill.

Revision ID: 146
Revises: 145
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "146"
down_revision = "145"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "clients",
        sa.Column(
            "setter_user_id",
            UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="SET NULL"),
            nullable=True,
        ),
    )
    op.create_index("ix_clients_org_setter", "clients", ["org_id", "setter_user_id"])
    op.create_index(
        "ix_instagram_conversations_org_assignee",
        "instagram_conversations",
        ["org_id", "assigned_rep_user_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_instagram_conversations_org_assignee", table_name="instagram_conversations")
    op.drop_index("ix_clients_org_setter", table_name="clients")
    op.drop_column("clients", "setter_user_id")

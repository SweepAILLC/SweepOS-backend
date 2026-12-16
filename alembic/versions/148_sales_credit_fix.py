"""Setter credit for the AI setter, and an audit log of admin credit fixes.

Additive only: one boolean column (server default false, no backfill) and one new table.

- sales_activity_events.ai_setter: a setter row with no rep that the AI setter (SWEEP Setter /
  Closeloop) earned. It pays no commission; it lets cash show as "set by AI".
- sales_credit_changes: one row per role an admin changed on a close, with who and when.

Revision ID: 148
Revises: 147
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "148"
down_revision = "147"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "sales_activity_events",
        sa.Column("ai_setter", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.create_table(
        "sales_credit_changes",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "org_id",
            UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("client_id", UUID(as_uuid=True), sa.ForeignKey("clients.id", ondelete="CASCADE"), nullable=False),
        sa.Column("close_day", sa.Date(), nullable=False),
        sa.Column("role", sa.String(16), nullable=False),
        sa.Column("from_user_id", UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="SET NULL"), nullable=True),
        sa.Column("from_ai", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("to_user_id", UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="SET NULL"), nullable=True),
        sa.Column("to_ai", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("note", sa.String(500), nullable=True),
        sa.Column(
            "changed_by_user_id", UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="SET NULL"), nullable=True
        ),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.CheckConstraint("role in ('closer', 'setter')", name="ck_sales_credit_changes_role"),
    )
    op.create_index("ix_sales_credit_changes_org_client", "sales_credit_changes", ["org_id", "client_id"])


def downgrade() -> None:
    op.drop_index("ix_sales_credit_changes_org_client", table_name="sales_credit_changes")
    op.drop_table("sales_credit_changes")
    op.drop_column("sales_activity_events", "ai_setter")

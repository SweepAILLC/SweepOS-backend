"""Sales call forms: the AI-filled closer form for each analyzed sales call.

One row per Fathom sales call: outcome, objections, stall point, context and the closer.
The AI fills it from the call's analysis; a Close Survey for the same call confirms it.
New table only, no backfill: forms appear as calls are analyzed (or re-analyzed).

Revision ID: 157
Revises: 156
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "157"
down_revision = "156"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "sales_call_forms",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("org_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False),
        sa.Column("client_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("clients.id", ondelete="SET NULL"), nullable=True),
        sa.Column(
            "fathom_call_record_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("fathom_call_records.id", ondelete="CASCADE"),
            nullable=True,  # null while a Close Survey form waits for its recording
            unique=True,
        ),
        sa.Column("check_in_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("client_check_ins.id", ondelete="SET NULL"), nullable=True),
        sa.Column(
            "call_library_report_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("call_library_reports.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("closer_user_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="SET NULL"), nullable=True),
        sa.Column("call_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("outcome", sa.String(24), nullable=False),
        sa.Column("primary_objection", sa.String(48), nullable=True),
        sa.Column("objections", postgresql.JSON(), nullable=True),
        sa.Column("stall_stage", sa.String(24), nullable=True),
        sa.Column("stall_point", sa.String(400), nullable=True),
        sa.Column("situation", sa.String(600), nullable=True),
        sa.Column("next_move", sa.String(400), nullable=True),
        sa.Column("cash_collected_cents", sa.Integer(), nullable=True),
        sa.Column("confidence", sa.String(8), nullable=True),
        sa.Column("source", sa.String(16), nullable=False, server_default="ai"),
        sa.Column("created_at", sa.DateTime(), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(), nullable=False, server_default=sa.text("now()")),
    )
    op.create_index("ix_sales_call_forms_org_call_at", "sales_call_forms", ["org_id", "call_at"])
    op.create_index("ix_sales_call_forms_client_id", "sales_call_forms", ["client_id"])


def downgrade() -> None:
    op.drop_index("ix_sales_call_forms_client_id", table_name="sales_call_forms")
    op.drop_index("ix_sales_call_forms_org_call_at", table_name="sales_call_forms")
    op.drop_table("sales_call_forms")

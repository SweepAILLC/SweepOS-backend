"""Rep commission rates (setter % / closer %) with effective-dated history.

Additive only: one new table, one index on sales_activity_events, no backfill.

Revision ID: 147
Revises: 146
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "147"
down_revision = "146"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "rep_commission_rates",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "org_id",
            UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "user_id",
            UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("setter_pct", sa.Numeric(5, 2), nullable=False, server_default="0"),
        sa.Column("closer_pct", sa.Numeric(5, 2), nullable=False, server_default="0"),
        # 1970-01-01 = applies to all history (a rep's first rate).
        sa.Column("effective_from", sa.Date(), nullable=False, server_default=sa.text("'1970-01-01'")),
        sa.Column(
            "created_by_user_id",
            UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.CheckConstraint("setter_pct >= 0 AND setter_pct <= 100", name="ck_rep_commission_setter_pct"),
        sa.CheckConstraint("closer_pct >= 0 AND closer_pct <= 100", name="ck_rep_commission_closer_pct"),
        sa.UniqueConstraint("org_id", "user_id", "effective_from", name="uq_rep_commission_rates_org_user_from"),
    )
    op.create_index(
        "ix_sales_activity_events_org_client",
        "sales_activity_events",
        ["org_id", "client_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_sales_activity_events_org_client", table_name="sales_activity_events")
    op.drop_table("rep_commission_rates")

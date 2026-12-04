"""SWEEP Setter: sweep_setter_accounts (one white-labelled Closeloop client per org).

New table only; nothing existing changes.

Revision ID: 123
Revises: 122
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "123"
down_revision = "122"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "sweep_setter_accounts",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "org_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("partner_client_id", sa.Integer(), nullable=True),
        sa.Column("slug", sa.String(63), nullable=False),
        sa.Column("customer_email", sa.String(320), nullable=True),
        sa.Column("stripe_checkout_session_id", sa.String(255), nullable=True),
        sa.Column("stripe_customer_id", sa.String(255), nullable=True),
        sa.Column("stripe_subscription_id", sa.String(255), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("last_checked_at", sa.DateTime(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
    )
    op.create_index("ix_sweep_setter_accounts_org_id", "sweep_setter_accounts", ["org_id"], unique=True)
    op.create_index(
        "uq_sweep_setter_accounts_checkout_session",
        "sweep_setter_accounts",
        ["stripe_checkout_session_id"],
        unique=True,
    )
    op.create_index(
        "ix_sweep_setter_accounts_subscription", "sweep_setter_accounts", ["stripe_subscription_id"]
    )


def downgrade() -> None:
    op.drop_index("ix_sweep_setter_accounts_subscription", table_name="sweep_setter_accounts")
    op.drop_index("uq_sweep_setter_accounts_checkout_session", table_name="sweep_setter_accounts")
    op.drop_index("ix_sweep_setter_accounts_org_id", table_name="sweep_setter_accounts")
    op.drop_table("sweep_setter_accounts")

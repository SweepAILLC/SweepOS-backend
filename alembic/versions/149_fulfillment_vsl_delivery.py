"""Native fulfillment VSL delivery + offer-ladder tiers + notice CTAs.

Additive only:

- ``owner_org_notices.cta_url`` / ``cta_label`` for dismissible banner CTAs
- ``vsl_fulfillment_deliveries`` for idempotent multi-channel VSL touches + click tokens

``organizations.consulting_tier`` stays a free-form string; app validation now accepts
``consulting`` | ``dfy`` | ``retainer`` (existing ``consulting`` rows unchanged).

Revision ID: 149
Revises: 148
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "149"
down_revision = "148"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("owner_org_notices", sa.Column("cta_url", sa.Text(), nullable=True))
    op.add_column("owner_org_notices", sa.Column("cta_label", sa.String(80), nullable=True))

    op.create_table(
        "vsl_fulfillment_deliveries",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "org_id",
            UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "client_id",
            UUID(as_uuid=True),
            sa.ForeignKey("clients.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("path", sa.String(32), nullable=False),
        sa.Column("trigger_reason", sa.String(64), nullable=False),
        sa.Column("touch_kind", sa.String(16), nullable=False),
        sa.Column("cycle_key", sa.String(64), nullable=False),
        sa.Column("idempotency_key", sa.String(64), nullable=False),
        sa.Column("click_token", sa.String(64), nullable=False),
        sa.Column("target_vsl_url", sa.Text(), nullable=False),
        sa.Column("offer_tier", sa.String(32), nullable=True),
        sa.Column(
            "notice_id",
            UUID(as_uuid=True),
            sa.ForeignKey("owner_org_notices.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("email_to", sa.String(320), nullable=True),
        sa.Column("discord_sent_at", sa.DateTime(), nullable=True),
        sa.Column("email_sent_at", sa.DateTime(), nullable=True),
        sa.Column("clicked_at", sa.DateTime(), nullable=True),
        sa.Column("booked_at", sa.DateTime(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
        sa.Column("cooldown_until", sa.DateTime(), nullable=False),
        sa.UniqueConstraint("idempotency_key", name="uq_vsl_fulfillment_idempotency"),
        sa.UniqueConstraint("click_token", name="uq_vsl_fulfillment_click_token"),
        sa.CheckConstraint(
            "path in ('consulting_to_dfy', 'dfy_to_retainer')",
            name="ck_vsl_fulfillment_path",
        ),
        sa.CheckConstraint(
            "touch_kind in ('initial', 't14_nudge')",
            name="ck_vsl_fulfillment_touch_kind",
        ),
    )
    op.create_index(
        "ix_vsl_fulfillment_org_path_created",
        "vsl_fulfillment_deliveries",
        ["org_id", "path", "created_at"],
    )
    op.create_index(
        "ix_vsl_fulfillment_client_path",
        "vsl_fulfillment_deliveries",
        ["client_id", "path"],
    )
    op.create_index(
        "ix_vsl_fulfillment_deliveries_org_id",
        "vsl_fulfillment_deliveries",
        ["org_id"],
    )
    op.create_index(
        "ix_vsl_fulfillment_deliveries_client_id",
        "vsl_fulfillment_deliveries",
        ["client_id"],
    )
    op.create_index(
        "ix_vsl_fulfillment_deliveries_created_at",
        "vsl_fulfillment_deliveries",
        ["created_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_vsl_fulfillment_deliveries_created_at", table_name="vsl_fulfillment_deliveries")
    op.drop_index("ix_vsl_fulfillment_deliveries_client_id", table_name="vsl_fulfillment_deliveries")
    op.drop_index("ix_vsl_fulfillment_deliveries_org_id", table_name="vsl_fulfillment_deliveries")
    op.drop_index("ix_vsl_fulfillment_client_path", table_name="vsl_fulfillment_deliveries")
    op.drop_index("ix_vsl_fulfillment_org_path_created", table_name="vsl_fulfillment_deliveries")
    op.drop_table("vsl_fulfillment_deliveries")
    op.drop_column("owner_org_notices", "cta_label")
    op.drop_column("owner_org_notices", "cta_url")

"""DM sales signals: per-thread signals, per-org stall points, and a real migration for
org_sales_content_themes.

Two new tables. org_sales_content_themes has only ever been created at runtime by
ensure_org_sales_content_themes_table; this adds the same DDL with IF NOT EXISTS so a fresh
database gets it from Alembic. On every database that already has the table it is a no-op.
Additive only; nothing existing changes.

Revision ID: 151
Revises: 150
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "151"
down_revision = "150"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "instagram_conversation_signals",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "org_id",
            UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "conversation_id",
            UUID(as_uuid=True),
            sa.ForeignKey("instagram_conversations.id", ondelete="CASCADE"),
            nullable=False,
            unique=True,
        ),
        sa.Column("signals_encrypted", sa.Text, nullable=True),
        sa.Column("theme_keys", JSONB, nullable=False, server_default=sa.text("'[]'::jsonb")),
        sa.Column("stall_point_key", sa.String(32), nullable=True),
        sa.Column("stalled_stage", sa.String(16), nullable=True),
        sa.Column("last_event_id", UUID(as_uuid=True), nullable=True),
        sa.Column("mined_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("prompt_version", sa.String(16), nullable=True),
        sa.Column("model", sa.String(64), nullable=True),
        sa.Column("tokens_in", sa.Integer, nullable=True),
        sa.Column("tokens_out", sa.Integer, nullable=True),
        sa.Column("created_at", sa.DateTime, nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime, nullable=False, server_default=sa.func.now()),
    )
    op.create_index(
        "ix_instagram_conversation_signals_org_mined",
        "instagram_conversation_signals",
        ["org_id", "mined_at"],
    )
    op.create_index(
        "ix_instagram_conversation_signals_org_stall_point",
        "instagram_conversation_signals",
        ["org_id", "stall_point_key"],
    )

    op.create_table(
        "org_dm_stall_points",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "org_id",
            UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("key", sa.String(32), nullable=False),
        sa.Column("label", sa.String(120), nullable=False),
        sa.Column("description", sa.Text, nullable=True),
        sa.Column("playbook_stage", sa.String(32), nullable=True),
        sa.Column("reached_count", sa.Integer, nullable=False, server_default=sa.text("0")),
        sa.Column("stalled_count", sa.Integer, nullable=False, server_default=sa.text("0")),
        sa.Column("median_reply_minutes", sa.Integer, nullable=True),
        sa.Column("revived_count", sa.Integer, nullable=False, server_default=sa.text("0")),
        sa.Column("first_seen_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("built_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("prompt_version", sa.String(16), nullable=True),
        sa.Column("model", sa.String(64), nullable=True),
        sa.Column("created_at", sa.DateTime, nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime, nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("org_id", "key", name="uq_org_dm_stall_points_org_key"),
    )

    # Same DDL as ensure_org_sales_content_themes_table, so the two can never disagree.
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS org_sales_content_themes (
            id UUID PRIMARY KEY,
            org_id UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
            theme_key VARCHAR(32) NOT NULL,
            source VARCHAR(16) NOT NULL DEFAULT 'check_in',
            kind VARCHAR(16),
            label VARCHAR(220),
            occurrence_count INTEGER NOT NULL DEFAULT 0,
            distinct_client_count INTEGER NOT NULL DEFAULT 0,
            closed_won_count INTEGER NOT NULL DEFAULT 0,
            contributing_client_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
            sample_quotes JSONB NOT NULL DEFAULT '[]'::jsonb,
            first_seen_at TIMESTAMPTZ NOT NULL,
            last_seen_at TIMESTAMPTZ NOT NULL,
            CONSTRAINT uq_org_sales_content_theme_org_key_source UNIQUE (org_id, theme_key, source)
        )
        """
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_org_sales_content_themes_org_id "
        "ON org_sales_content_themes (org_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_org_sales_content_themes_org_last_seen "
        "ON org_sales_content_themes (org_id, last_seen_at)"
    )


def downgrade() -> None:
    # org_sales_content_themes is left alone: it predates this migration on every live
    # database (runtime DDL), and dropping it would lose real themes.
    op.drop_table("org_dm_stall_points")
    op.drop_index(
        "ix_instagram_conversation_signals_org_stall_point", table_name="instagram_conversation_signals"
    )
    op.drop_index("ix_instagram_conversation_signals_org_mined", table_name="instagram_conversation_signals")
    op.drop_table("instagram_conversation_signals")

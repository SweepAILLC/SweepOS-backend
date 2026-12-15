"""DM copilot: org setting playbook and per-thread AI analysis.

Two new tables; nothing existing changes. Additive only.

Revision ID: 145
Revises: 144
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "145"
down_revision = "144"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "dm_copilot_playbooks",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "org_id",
            UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="CASCADE"),
            nullable=False,
            unique=True,
        ),
        sa.Column("playbook", JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("overrides", JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("inputs_hash", sa.String(64), nullable=True),
        sa.Column("prompt_version", sa.String(16), nullable=True),
        sa.Column("model", sa.String(64), nullable=True),
        sa.Column("built_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime, nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime, nullable=False, server_default=sa.func.now()),
    )
    op.create_table(
        "instagram_conversation_insights",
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
        sa.Column("analysis_encrypted", sa.Text, nullable=True),
        sa.Column("stage_flags", JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("pitch_ready", sa.Boolean, nullable=False, server_default=sa.false()),
        sa.Column("overrides", JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("last_event_id", UUID(as_uuid=True), nullable=True),
        sa.Column("analyzed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("prompt_version", sa.String(16), nullable=True),
        sa.Column("model", sa.String(64), nullable=True),
        sa.Column("tokens_in", sa.Integer, nullable=True),
        sa.Column("tokens_out", sa.Integer, nullable=True),
        sa.Column("created_at", sa.DateTime, nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime, nullable=False, server_default=sa.func.now()),
    )
    op.create_index(
        "ix_instagram_conversation_insights_org_id", "instagram_conversation_insights", ["org_id"]
    )
    op.create_index(
        "ix_instagram_conversation_insights_org_pitch",
        "instagram_conversation_insights",
        ["org_id", "pitch_ready"],
    )


def downgrade() -> None:
    op.drop_index("ix_instagram_conversation_insights_org_pitch", table_name="instagram_conversation_insights")
    op.drop_index("ix_instagram_conversation_insights_org_id", table_name="instagram_conversation_insights")
    op.drop_table("instagram_conversation_insights")
    op.drop_table("dm_copilot_playbooks")

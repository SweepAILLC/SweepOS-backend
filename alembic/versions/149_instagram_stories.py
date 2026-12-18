"""Instagram stories table for the Organic > Stories view.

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
    insp = sa.inspect(op.get_bind())
    if "instagram_stories" in insp.get_table_names():
        return
    op.create_table(
        "instagram_stories",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "org_id",
            UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("ig_media_id", sa.String(64), nullable=False),
        sa.Column("permalink", sa.String(512), nullable=True),
        sa.Column("media_type", sa.String(32), nullable=True),
        sa.Column("posted_at", sa.DateTime(), nullable=True),
        sa.Column("thumbnail_url", sa.Text(), nullable=True),
        sa.Column("views", sa.Integer(), nullable=True),
        sa.Column("reach", sa.Integer(), nullable=True),
        sa.Column("replies", sa.Integer(), nullable=True),
        sa.Column("shares", sa.Integer(), nullable=True),
        sa.Column("follows", sa.Integer(), nullable=True),
        sa.Column("profile_visits", sa.Integer(), nullable=True),
        sa.Column("total_interactions", sa.Integer(), nullable=True),
        sa.Column("nav_tap_forward", sa.Integer(), nullable=True),
        sa.Column("nav_tap_back", sa.Integer(), nullable=True),
        sa.Column("nav_tap_exit", sa.Integer(), nullable=True),
        sa.Column("nav_swipe_forward", sa.Integer(), nullable=True),
        sa.Column("insights_status", sa.String(32), nullable=False, server_default="pending"),
        sa.Column("insights_error", sa.Text(), nullable=True),
        sa.Column("insights_at", sa.DateTime(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("org_id", "ig_media_id", name="uq_instagram_stories_org_ig_media"),
    )
    op.create_index("ix_instagram_stories_org_id", "instagram_stories", ["org_id"])
    op.create_index("ix_instagram_stories_posted_at", "instagram_stories", ["posted_at"])


def downgrade() -> None:
    op.drop_index("ix_instagram_stories_posted_at", table_name="instagram_stories")
    op.drop_index("ix_instagram_stories_org_id", table_name="instagram_stories")
    op.drop_table("instagram_stories")

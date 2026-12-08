"""instagram_media.meta: cached model reads about a post.

Additive. Holds the Jev content-growth read (content_growth_jev) so the Organic
gallery reads it without calling Jev.

Revision ID: 131
Revises: 130
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "131"
down_revision = "130"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("instagram_media", sa.Column("meta", postgresql.JSONB(), nullable=True))


def downgrade() -> None:
    op.drop_column("instagram_media", "meta")

"""instagram_stories: one (org_id, posted_at) index for windowed reads

Revision ID: 150
Revises: 149
"""

from alembic import op

revision = "150"
down_revision = "149"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_index("ix_instagram_stories_org_posted_at", "instagram_stories", ["org_id", "posted_at"])
    # The composite index covers posted_at reads scoped to an org; the lone one is unused.
    op.drop_index("ix_instagram_stories_posted_at", table_name="instagram_stories")


def downgrade() -> None:
    op.create_index("ix_instagram_stories_posted_at", "instagram_stories", ["posted_at"])
    op.drop_index("ix_instagram_stories_org_posted_at", table_name="instagram_stories")

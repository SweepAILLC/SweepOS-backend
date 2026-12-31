"""Remember which part of an Instagram conversation was deleted in Sweep.

Deleting a conversation removes its messages, but Instagram still has them and the regular
refresh would store them again. Messages sent at or before deleted_through stay out; a newer
one brings the conversation back. NULL means it was never deleted. No backfill.

Revision ID: 161
Revises: 160
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "161"
down_revision = "160"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("instagram_conversations", sa.Column("deleted_through", sa.DateTime(timezone=True), nullable=True))


def downgrade() -> None:
    op.drop_column("instagram_conversations", "deleted_through")

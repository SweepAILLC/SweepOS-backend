"""Instagram conversations: when the thread's recent history was read from Meta.

Webhooks only deliver messages sent after an account connects, so the first message we
store may not be the thread's first. The refresh job reads each thread's recent history
from the Conversations API once and stamps history_checked_at; automatic KPIs count a
thread's start (new conversation, outreach) only after that.

Additive only: one nullable column.

Revision ID: 143
Revises: 142
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "143"
down_revision = "142"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "instagram_conversations", sa.Column("history_checked_at", sa.DateTime(timezone=True), nullable=True)
    )


def downgrade() -> None:
    op.drop_column("instagram_conversations", "history_checked_at")

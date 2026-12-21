"""DM sales signals: when a thread stalled.

instagram_conversation_signals.stalled_at holds the time of our last message when the thread
stalled. It stays after the lead replies, so a stall point can count threads that came back
and how long the lead took. failure_count counts failed mining tries of the newest message,
so a thread the model keeps failing on is retried a few times, not every hour. Additive only.

Revision ID: 152
Revises: 151
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "152"
down_revision = "151"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("instagram_conversation_signals", sa.Column("stalled_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column(
        "instagram_conversation_signals",
        sa.Column("failure_count", sa.Integer(), nullable=False, server_default="0"),
    )


def downgrade() -> None:
    op.drop_column("instagram_conversation_signals", "failure_count")
    op.drop_column("instagram_conversation_signals", "stalled_at")

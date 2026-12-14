"""Instagram inbox: read state, lead toggle and pitch time on each conversation.

read_at: when someone in the org last opened the thread; it is unread while the lead's
last message is newer. is_lead: off for friends and family, who then stay out of the
pipeline and the automatic KPI counts. pitched_at: first time the thread was pitched
(the Pitched tag, or a booking link sent), counted once on that day's KPI row.

Additive only: two nullable columns and one boolean with a constant server default,
which PostgreSQL adds without rewriting the table.

Revision ID: 142
Revises: 141
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "142"
down_revision = "141"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("instagram_conversations", sa.Column("read_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column(
        "instagram_conversations",
        sa.Column("is_lead", sa.Boolean(), nullable=False, server_default=sa.true()),
    )
    op.add_column("instagram_conversations", sa.Column("pitched_at", sa.DateTime(timezone=True), nullable=True))


def downgrade() -> None:
    op.drop_column("instagram_conversations", "pitched_at")
    op.drop_column("instagram_conversations", "is_lead")
    op.drop_column("instagram_conversations", "read_at")

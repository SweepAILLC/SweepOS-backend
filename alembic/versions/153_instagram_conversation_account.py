"""Instagram DM threads: which connected Instagram account a thread came in on.

instagram_conversations.ig_account_id holds the Instagram business account id that received
the thread. DM sales signals only mine threads of the account connected now, so an org that
reconnects with a different account gets its new account's threads analysed and never the old
account's again. Existing threads of connected orgs take their org's current account. Threads of
orgs that are disconnected today stay NULL until the same account is connected again (matched
through the disconnect audit record). Additive only; the backfill touches a few hundred rows.

Revision ID: 153
Revises: 152
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "153"
down_revision = "152"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("instagram_conversations", sa.Column("ig_account_id", sa.String(length=128), nullable=True))
    op.execute(
        """
        UPDATE instagram_conversations AS c
        SET ig_account_id = t.account_id
        FROM oauth_tokens AS t
        WHERE t.org_id = c.org_id
          AND t.provider = 'instagram_dm'
          AND t.account_id IS NOT NULL
          AND c.ig_account_id IS NULL
        """
    )


def downgrade() -> None:
    op.drop_column("instagram_conversations", "ig_account_id")

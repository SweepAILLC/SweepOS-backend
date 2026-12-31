"""When an ad account last had a sync that missed nothing.

last_synced_at is stamped after every sync, including light ones that do not list ads and
ones that ran out of time. The daily ads report needs to know when the numbers were last
whole. NULL means "not known", and the report then syncs first. No backfill.

Revision ID: 160
Revises: 159
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "160"
down_revision = "159"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("meta_ad_accounts", sa.Column("full_synced_at", sa.DateTime(timezone=True), nullable=True))


def downgrade() -> None:
    op.drop_column("meta_ad_accounts", "full_synced_at")

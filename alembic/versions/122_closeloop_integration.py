"""Closeloop integration: closeloop oauth provider + org_kpi_daily_entries.dm_source.

Closeloop (AI DM setter) stats are written straight onto the org's KPI daily row.
`dm_source = 'closeloop'` marks a day whose setter DM activity fields Closeloop owns,
so the one-daily-ledger fold skips setters' EOD values for those fields.
Additive only: one enum value, one nullable column, no backfill.

Revision ID: 122
Revises: 121
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "122"
down_revision = "121"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Idempotent enum add (PostgreSQL <15 has no IF NOT EXISTS on ADD VALUE).
    op.execute(
        """
        DO $$ BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_enum e
                JOIN pg_type t ON e.enumtypid = t.oid
                WHERE t.typname = 'oauthprovider' AND e.enumlabel = 'closeloop'
            ) THEN
                ALTER TYPE oauthprovider ADD VALUE 'closeloop';
            END IF;
        END $$;
        """
    )
    op.add_column("org_kpi_daily_entries", sa.Column("dm_source", sa.String(16), nullable=True))


def downgrade() -> None:
    op.drop_column("org_kpi_daily_entries", "dm_source")
    # PostgreSQL cannot drop an enum value; 'closeloop' stays (harmless when unused).
    op.execute("DELETE FROM oauth_tokens WHERE provider = 'closeloop'")

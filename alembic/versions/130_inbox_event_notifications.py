"""The pipeline bell becomes the internal notification inbox.

Additive: ads alerts, funnel leads, payments and onboarding survey
submissions now land in pipeline_notifications next to pipeline follow-ups.

- client_id becomes nullable (an ads alert has no client).
- category: pipeline | ads | funnel | payment | onboarding (existing rows: pipeline).
- link_url: where the bell row opens when it has no client card.
- dedupe_key: one row per source event, unique per org when set.

Revision ID: 130
Revises: 129
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "130"
down_revision = "129"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.alter_column("pipeline_notifications", "client_id", nullable=True)
    op.add_column(
        "pipeline_notifications",
        sa.Column("category", sa.String(16), nullable=False, server_default="pipeline"),
    )
    op.add_column("pipeline_notifications", sa.Column("link_url", sa.String(512), nullable=True))
    op.add_column("pipeline_notifications", sa.Column("dedupe_key", sa.String(255), nullable=True))
    op.create_index(
        "uq_pipeline_notifications_org_dedupe",
        "pipeline_notifications",
        ["org_id", "dedupe_key"],
        unique=True,
        postgresql_where=sa.text("dedupe_key IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("uq_pipeline_notifications_org_dedupe", table_name="pipeline_notifications")
    op.drop_column("pipeline_notifications", "dedupe_key")
    op.drop_column("pipeline_notifications", "link_url")
    op.drop_column("pipeline_notifications", "category")
    op.execute("DELETE FROM pipeline_notifications WHERE client_id IS NULL")
    op.alter_column("pipeline_notifications", "client_id", nullable=False)

"""organizations.intelligence_setup_required + users intelligence onboarding progress.

Additive. Every existing organization gets intelligence_setup_required = false from the
server default, so no existing org ever sees the Intelligence setup modal. Orgs created
after this ships get true from the ORM default (app/models/organization.py).

Revision ID: 135
Revises: 134
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "135"
down_revision = "134"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "organizations",
        sa.Column("intelligence_setup_required", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.add_column("users", sa.Column("onboarding_intelligence_completed_at", sa.DateTime(), nullable=True))
    op.add_column("users", sa.Column("onboarding_intelligence_step", sa.SmallInteger(), nullable=True))


def downgrade() -> None:
    op.drop_column("users", "onboarding_intelligence_step")
    op.drop_column("users", "onboarding_intelligence_completed_at")
    op.drop_column("organizations", "intelligence_setup_required")

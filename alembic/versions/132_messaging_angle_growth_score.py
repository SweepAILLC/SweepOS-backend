"""messaging_angles: growth pillar.

Additive. An angle is now scored on growth (did its posts grow the business), organic
engagement and paid results; the overall score blends the three
(messaging_matrix_scoring.angle_scores). Filled on the next matrix refresh.

Revision ID: 132
Revises: 131
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "132"
down_revision = "131"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("messaging_angles", sa.Column("growth_score", sa.Float(), nullable=True))
    op.add_column(
        "messaging_angles",
        sa.Column("growth_samples", sa.Integer(), nullable=False, server_default="0"),
    )


def downgrade() -> None:
    op.drop_column("messaging_angles", "growth_samples")
    op.drop_column("messaging_angles", "growth_score")

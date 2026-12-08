"""Fold pro/core consulting tiers into one "consulting" value.

The two tiers gated exactly the same features, so organizations.consulting_tier
is now just on ("consulting") or off (NULL). Code still accepts the legacy
values (app/core/consulting.py), so this data update is safe to run at any time.

Revision ID: 125
Revises: 124
"""
from alembic import op

revision = "125"
down_revision = "124"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        "UPDATE organizations SET consulting_tier = 'consulting' "
        "WHERE consulting_tier IN ('pro_consulting', 'core_consulting')"
    )


def downgrade() -> None:
    # Which tier each org had is not kept; every consulting org returns as core.
    op.execute(
        "UPDATE organizations SET consulting_tier = 'core_consulting' "
        "WHERE consulting_tier = 'consulting'"
    )

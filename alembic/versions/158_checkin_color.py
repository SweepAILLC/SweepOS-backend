"""Add a display colour to check-ins (custom calendar events)

Revision ID: 158
Revises: 157

Nullable, no default and no backfill: existing rows keep the calendar's
default colours. Holds a palette key such as "blue", not a free-form value.
"""
from alembic import op
import sqlalchemy as sa


revision = "158"
down_revision = "157"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("client_check_ins", sa.Column("color", sa.String(length=16), nullable=True))


def downgrade() -> None:
    op.drop_column("client_check_ins", "color")

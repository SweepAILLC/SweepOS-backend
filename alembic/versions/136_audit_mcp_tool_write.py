"""auditeventtype gains mcp_tool_write (audit trail for MCP write tools).

Additive. Postgres can't drop an enum value, so downgrade leaves it in place (harmless:
nothing on the older code writes it).

Revision ID: 136
Revises: 135
"""
from __future__ import annotations

from alembic import op

revision = "136"
down_revision = "135"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TYPE auditeventtype ADD VALUE IF NOT EXISTS 'mcp_tool_write'")


def downgrade() -> None:
    pass

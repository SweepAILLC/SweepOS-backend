"""Daily ads report: per-event ad counts and one report row per org per day.

meta_ad_insights_daily stored a single "results" count chosen by the ad set's goal. The
daily report compares cost per registration, per scheduled call, per lead and per landing
page conversion side by side, so each count gets its own nullable column. NULL means "not
synced yet" (rows older than the 28-day re-pull), never zero. No backfill: the next sync
fills the last 28 days.

ads_daily_reports is new and empty. Adding nullable columns without a default does not
rewrite the insights table.

Revision ID: 159
Revises: 158
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "159"
down_revision = "158"
branch_labels = None
depends_on = None

_COUNTS = ("link_clicks", "landing_page_views", "leads", "registrations", "schedules", "messaging_conversations")


def upgrade() -> None:
    for name in _COUNTS:
        op.add_column("meta_ad_insights_daily", sa.Column(name, sa.BigInteger(), nullable=True))
    op.create_table(
        "ads_daily_reports",
        sa.Column("id", UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("org_id", UUID(as_uuid=True), sa.ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False),
        sa.Column("report_date", sa.Date(), nullable=False),
        sa.Column("status", sa.String(16), nullable=False, server_default="pending"),
        sa.Column("facts", JSONB(), nullable=True),
        sa.Column("subject", sa.String(255), nullable=True),
        sa.Column("html", sa.Text(), nullable=True),
        sa.Column("discord_messages", JSONB(), nullable=True),
        sa.Column("email_status", sa.String(16), nullable=False, server_default="pending"),
        sa.Column("discord_status", sa.String(16), nullable=False, server_default="pending"),
        sa.Column("discord_sent_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("run_no", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("next_attempt_at", sa.DateTime(), nullable=True),
        sa.Column("sent_at", sa.DateTime(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(), nullable=False, server_default=sa.text("now()")),
        sa.UniqueConstraint("org_id", "report_date", name="uq_ads_daily_reports_org_date"),
    )
    # Serves the worker's "unfinished reports due for another try" scan.
    op.create_index(
        "ix_ads_daily_reports_open", "ads_daily_reports", ["next_attempt_at"],
        postgresql_where=sa.text("status IN ('pending', 'generated')"),
    )


def downgrade() -> None:
    op.drop_index("ix_ads_daily_reports_open", table_name="ads_daily_reports")
    op.drop_table("ads_daily_reports")
    for name in reversed(_COUNTS):
        op.drop_column("meta_ad_insights_daily", name)

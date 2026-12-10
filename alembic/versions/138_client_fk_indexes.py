"""Index the foreign keys on the client-delete path.

Deleting a client detaches its events (UPDATE events SET client_id = NULL ...)
and then Postgres checks every table that references clients. None of these
columns had an index, so each delete read all of events (twice) plus the
smaller tables. On prod, concurrent bulk deletes of clients took 2.5-4 s each
and preceded the 07:39 UTC Dec 10 database restart.

The Event model already declares index=True on client_id, but no migration
created the index.

Indexes are partial (WHERE col IS NOT NULL): most events have no client, so the
events index stays small, and FK checks and the detach query always look up a
specific value, which the planner can match to a partial index.

Built CONCURRENTLY so funnel traffic keeps writing while they build. A failed
concurrent build leaves an INVALID index that IF NOT EXISTS would skip forever,
so any leftover invalid one is dropped first.

Revision ID: 138
Revises: 137
"""
from __future__ import annotations

from alembic import op

revision = "138"
down_revision = "137"
branch_labels = None
depends_on = None

# (index name, table, column)
INDEXES = (
    ("ix_events_client_id", "events", "client_id"),
    ("ix_recommendations_client_id", "recommendations", "client_id"),
    ("ix_sales_activity_events_client_id", "sales_activity_events", "client_id"),
    ("ix_funnel_lead_notifications_client_id", "funnel_lead_notifications", "client_id"),
    ("ix_client_call_insights_check_in_id", "client_call_insights", "check_in_id"),
)


def upgrade() -> None:
    with op.get_context().autocommit_block():
        for name, table, column in INDEXES:
            op.execute(
                "DO $$ BEGIN "
                "IF EXISTS (SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
                f"WHERE c.relname = '{name}' AND NOT i.indisvalid) THEN "
                f"DROP INDEX {name}; "
                "END IF; END $$"
            )
            op.execute(
                f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name} "
                f"ON {table} ({column}) WHERE {column} IS NOT NULL"
            )


def downgrade() -> None:
    with op.get_context().autocommit_block():
        for name, _table, _column in INDEXES:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")

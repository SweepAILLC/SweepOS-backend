"""Index funnel event idempotency lookups.

ingest_event checks for an existing event with the same idempotency key before
inserting. Without an index that check scanned every org event, taking about
4 seconds per funnel event in prod. This expression index matches the query in
app/api/funnels.py exactly. It is partial so events without a key cost nothing.

Built CONCURRENTLY so the deploy does not lock the events table while funnel
traffic is writing to it.

Revision ID: 137
Revises: 136
"""
from __future__ import annotations

from alembic import op

revision = "137"
down_revision = "136"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.get_context().autocommit_block():
        # A CONCURRENTLY build that fails partway leaves an INVALID index behind.
        # IF NOT EXISTS would then skip it on the next deploy, leaving an index
        # that is never used but still maintained on every insert. Drop it first.
        op.execute(
            "DO $$ BEGIN "
            "IF EXISTS (SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
            "WHERE c.relname = 'ix_events_org_idempotency_key' AND NOT i.indisvalid) THEN "
            "DROP INDEX ix_events_org_idempotency_key; "
            "END IF; END $$"
        )
        op.execute(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_events_org_idempotency_key "
            "ON events (org_id, ((CAST(event_metadata AS JSONB) ->> 'idempotency_key'))) "
            "WHERE (CAST(event_metadata AS JSONB) ->> 'idempotency_key') IS NOT NULL"
        )


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute("DROP INDEX CONCURRENTLY IF EXISTS ix_events_org_idempotency_key")

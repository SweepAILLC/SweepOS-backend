"""Pipeline: add the No Close stage.

A lead whose sales call happened without a sale now goes to its own No Close column
(no follow-up clock) instead of back to Engaged. Adds the no_close label to the
lifecyclestate enum in both casings (the app binds UPPERCASE, see lifecyclestate_bind_value;
migration 047 added lowercase twins).

Backfill: Engaged cards that carry the no-close mark (clients.meta "no_close", set by the
Close Survey or call analysis) are the leads this column is for, so they move to No Close.
Cards that have since gone cold, rebooked or closed are left where they are.

Downgrade moves No Close cards back to Engaged. The enum labels stay (Postgres can't drop
them cheaply), and the app maps nothing onto them once the code is rolled back.

Revision ID: 155
Revises: 154
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "155"
down_revision = "154"
branch_labels = None
depends_on = None

_NEW_LABELS = ("no_close", "NO_CLOSE")


def _add_enum_value(label: str) -> None:
    op.execute(
        sa.text(
            "DO $$ BEGIN "
            f"ALTER TYPE lifecyclestate ADD VALUE IF NOT EXISTS '{label}'; "
            "EXCEPTION WHEN duplicate_object THEN NULL; "
            "END $$;"
        )
    )


def upgrade() -> None:
    conn = op.get_bind()
    insp = sa.inspect(conn)
    if "clients" not in insp.get_table_names():
        return

    # New enum labels must be committed before rows can use them.
    with op.get_context().autocommit_block():
        for label in _NEW_LABELS:
            _add_enum_value(label)

    conn.execute(
        sa.text(
            """
            UPDATE clients
            SET lifecycle_state = 'NO_CLOSE'::lifecyclestate
            WHERE lower(lifecycle_state::text) = 'engaged'
              AND meta IS NOT NULL
              AND json_typeof(meta) = 'object'
              AND json_typeof(meta -> 'no_close') = 'object'
            """
        )
    )


def downgrade() -> None:
    conn = op.get_bind()
    insp = sa.inspect(conn)
    if "clients" not in insp.get_table_names():
        return
    conn.execute(
        sa.text(
            """
            UPDATE clients
            SET lifecycle_state = 'ENGAGED'::lifecyclestate
            WHERE lower(lifecycle_state::text) = 'no_close'
            """
        )
    )

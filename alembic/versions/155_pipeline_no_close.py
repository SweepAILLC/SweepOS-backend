"""Pipeline: add the No Close stage.

A lead whose sales call happened without a sale now goes to its own No Close column
(no follow-up clock) instead of back to Engaged. Adds the no_close label to the
lifecyclestate enum in both casings (the app binds UPPERCASE, see lifecyclestate_bind_value;
migration 047 added lowercase twins).

Backfill: Engaged cards that carry the no-close mark (clients.meta "no_close", set by the
Close Survey or call analysis) are the leads this column is for, so they move to No Close,
but only when the card is still in the Engaged spell the mark put it in. The mark is only
cleared by a Close Survey "yes", so an old mark can sit on a lead that has since re-entered
Engaged another way (decayed to Cold and opted in again, a no-show clock, an operator drag).
Those stay in Engaged: a card whose follow-up window restarted more than a day after the
mark, or that an operator moved after the mark, is not moved. Cards that have since gone
cold, rebooked or closed are left where they are.

Downgrade moves No Close cards back to Engaged. The enum labels stay (Postgres can't drop
them cheaply), and the app maps nothing onto them once the code is rolled back.

Revision ID: 155
Revises: 154
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import sqlalchemy as sa
from alembic import op

revision = "155"
down_revision = "154"
branch_labels = None
depends_on = None

_NEW_LABELS = ("no_close", "NO_CLOSE")
# The old flow restarted the Engaged window at the moment it stamped the mark.
_SAME_SPELL = timedelta(days=1)


def _parse(value: Any) -> Optional[datetime]:
    if not isinstance(value, str) or not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _still_in_no_close_spell(meta: Any) -> bool:
    """True when this Engaged card is still in the spell its no-close mark started."""
    if not isinstance(meta, dict) or not isinstance(meta.get("no_close"), dict):
        return False
    mark_at = _parse(meta["no_close"].get("at"))
    if mark_at is None:
        return False
    manual_at = _parse(meta.get("lifecycle_manual_at"))
    if manual_at is not None and manual_at > mark_at:
        return False
    anchor_at = _parse(meta.get("follow_up_anchor_at"))
    if anchor_at is not None and anchor_at > mark_at + _SAME_SPELL:
        return False
    return True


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

    rows = conn.execute(
        sa.text(
            """
            SELECT id, meta FROM clients
            WHERE lower(lifecycle_state::text) = 'engaged'
              AND meta IS NOT NULL
              AND json_typeof(meta) = 'object'
              AND json_typeof(meta -> 'no_close') = 'object'
            """
        )
    ).fetchall()
    ids = [r[0] for r in rows if _still_in_no_close_spell(r[1])]
    if ids:
        conn.execute(
            sa.text(
                "UPDATE clients SET lifecycle_state = 'NO_CLOSE'::lifecyclestate "
                "WHERE id = ANY(:ids) AND lower(lifecycle_state::text) = 'engaged'"
            ),
            {"ids": ids},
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

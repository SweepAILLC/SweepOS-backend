"""Pipeline stages v2: add engaged + no_show, fold nurturing/qualified into engaged.

The board's columns become cold_lead, engaged, booked, no_show, active,
offboarding, dead. Nurturing and qualified merge into engaged.

Labels are added in both casings: the app binds UPPERCASE (see
lifecyclestate_bind_value) and migration 047 added lowercase twins.
Postgres can't drop enum labels cheaply, so nurturing/qualified stay in the
type and the app maps them to engaged on read.

Downgrade maps engaged back to qualified and no_show back to booked. It is
lossy: whether an engaged card was nurturing or qualified before can't be
recovered. The new labels stay in the type.
"""

from alembic import op
import sqlalchemy as sa

revision = "128"
down_revision = "127"
branch_labels = None
depends_on = None

_NEW_LABELS = ("engaged", "no_show", "ENGAGED", "NO_SHOW")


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
            SET lifecycle_state = 'ENGAGED'::lifecyclestate
            WHERE lower(lifecycle_state::text) IN ('nurturing', 'qualified')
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
            SET lifecycle_state = 'QUALIFIED'::lifecyclestate
            WHERE lower(lifecycle_state::text) = 'engaged'
            """
        )
    )
    conn.execute(
        sa.text(
            """
            UPDATE clients
            SET lifecycle_state = 'BOOKED'::lifecyclestate
            WHERE lower(lifecycle_state::text) = 'no_show'
            """
        )
    )

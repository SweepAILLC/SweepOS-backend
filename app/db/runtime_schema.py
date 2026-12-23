"""Lock-safe runtime schema guards.

Several services keep the app bootable on databases that lag migrations by running
``ALTER TABLE ... ADD COLUMN IF NOT EXISTS`` (or ``CREATE INDEX IF NOT EXISTS``) the
first time a code path runs in a process. ``IF NOT EXISTS`` does not avoid the lock:
Postgres takes ACCESS EXCLUSIVE (SHARE for an index) before it checks. One
idle-in-transaction reader then parks the ALTER, and every later SELECT on that table
queues behind the parked ALTER, freezing whole pages.

These helpers read the catalog first (a plain SELECT that takes no lock on the user
table) and only run DDL when the object is really missing, with a short
``lock_timeout`` so a blocked ALTER fails fast instead of queueing readers.
"""
from __future__ import annotations

import logging
import re
from typing import Iterable, Tuple

from sqlalchemy import text
from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)

LOCK_TIMEOUT = "3s"

# DDL cannot bind identifiers, so every name and type is checked against these before
# it is interpolated. Callers pass code constants only, never request data.
_IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")
_DDL_TYPE = re.compile(r"^[A-Za-z0-9_ (),']+$")


def _check(table: str, column: str, ddl: str) -> None:
    if not _IDENT.match(table) or not _IDENT.match(column) or not _DDL_TYPE.match(ddl):
        raise ValueError(f"runtime_schema: refusing unsafe DDL for {table}.{column}")


def column_exists(db: Session, table: str, column: str) -> bool:
    row = db.execute(
        text(
            "SELECT 1 FROM information_schema.columns "
            "WHERE table_schema = current_schema() AND table_name = :t AND column_name = :c"
        ),
        {"t": table, "c": column},
    ).first()
    return row is not None


def index_exists(db: Session, index_name: str) -> bool:
    row = db.execute(
        text("SELECT 1 FROM pg_indexes WHERE schemaname = current_schema() AND indexname = :i"),
        {"i": index_name},
    ).first()
    return row is not None


def ensure_columns(db: Session, table: str, columns: Iterable[Tuple[str, str]]) -> bool:
    """Add each ``(column, ddl_type)`` that is missing from ``table``.

    When every column already exists this only reads the catalog: no DDL, no commit,
    no table lock. When something is missing it runs the ALTERs under a short
    lock_timeout and commits. Returns True when nothing is left missing. Never
    raises: a failure is rolled back and logged.
    """
    try:
        columns = list(columns)
        for c, ddl in columns:
            _check(table, c, ddl)
        missing = [(c, ddl) for c, ddl in columns if not column_exists(db, table, c)]
        if not missing:
            return True
        db.execute(text(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'"))  # ship-gate: ok module constant
        for c, ddl in missing:
            db.execute(text(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {c} {ddl}"))  # ship-gate: ok identifiers validated by _check
        db.commit()
        return True
    except Exception as e:
        db.rollback()
        logger.warning("runtime_schema: ensure %s columns failed: %s", table, e)
        return False


def ensure_index(db: Session, index_name: str, create_sql: str) -> bool:
    """Run ``create_sql`` (a CREATE INDEX statement) only when ``index_name`` is missing."""
    try:
        if index_exists(db, index_name):
            return True
        db.execute(text(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'"))  # ship-gate: ok module constant
        db.execute(text(create_sql))
        db.commit()
        return True
    except Exception as e:
        db.rollback()
        logger.warning("runtime_schema: ensure index %s failed: %s", index_name, e)
        return False

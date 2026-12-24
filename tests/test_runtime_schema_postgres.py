"""Lock-safe runtime schema guards against a real Postgres.

The point of app.db.runtime_schema is that a guard on an up-to-date table takes no
ACCESS EXCLUSIVE lock (plain ``ALTER ... ADD COLUMN IF NOT EXISTS`` takes one even when
the column exists, which froze Sales/Content/Call Library behind an idle transaction).

Runs when TEST_POSTGRES_URL is set. Probe tables live in a rolled-back transaction or
are dropped afterwards.
"""
import os

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import Session

from app.db.runtime_schema import ensure_columns, ensure_index

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")

TABLE = "zz_runtime_schema_probe"


@pytest.fixture()
def db():
    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint")
    session.execute(text(f"CREATE TABLE {TABLE} (id INTEGER PRIMARY KEY, present TEXT)"))
    try:
        yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


def _statements(session):
    seen = []

    @event.listens_for(session.bind, "before_cursor_execute")
    def _capture(conn, cursor, statement, params, context, executemany):
        seen.append(statement)

    return seen


def test_existing_column_runs_no_ddl(db):
    seen = _statements(db)
    assert ensure_columns(db, TABLE, [("present", "TEXT")]) is True
    assert not [s for s in seen if "ALTER TABLE" in s.upper()]


def test_existing_column_on_committed_table_takes_no_exclusive_lock():
    probe = f"{TABLE}_c"
    engine = create_engine(PG_URL)
    with engine.begin() as c:
        c.execute(text(f"DROP TABLE IF EXISTS {probe}"))
        c.execute(text(f"CREATE TABLE {probe} (id INTEGER PRIMARY KEY, present TEXT)"))
    try:
        with Session(engine) as s:
            assert ensure_columns(s, probe, [("present", "TEXT")]) is True
            held = s.execute(
                text(
                    "SELECT 1 FROM pg_locks l JOIN pg_class c ON c.oid = l.relation "
                    "WHERE c.relname = :t AND l.mode = 'AccessExclusiveLock' "
                    "AND l.pid = pg_backend_pid()"
                ),
                {"t": probe},
            ).first()
            assert held is None
    finally:
        with engine.begin() as c:
            c.execute(text(f"DROP TABLE IF EXISTS {probe}"))
        engine.dispose()


def test_missing_column_is_added(db):
    assert ensure_columns(
        db, TABLE, [("present", "TEXT"), ("added", "BOOLEAN NOT NULL DEFAULT false")]
    )
    cols = {
        r[0]
        for r in db.execute(
            text("SELECT column_name FROM information_schema.columns WHERE table_name = :t"),
            {"t": TABLE},
        )
    }
    assert {"id", "present", "added"} <= cols


def test_unsafe_identifier_is_refused_without_ddl(db):
    seen = _statements(db)
    assert ensure_columns(db, TABLE, [("x; DROP TABLE users", "TEXT")]) is False
    assert not [s for s in seen if "ALTER TABLE" in s.upper()]


def test_existing_index_runs_no_ddl(db):
    db.execute(text(f"CREATE INDEX ix_{TABLE}_present ON {TABLE} (present)"))
    seen = _statements(db)
    assert ensure_index(
        db, f"ix_{TABLE}_present", f"CREATE INDEX ix_{TABLE}_present ON {TABLE} (present)"
    )
    assert not [s for s in seen if s.upper().startswith("CREATE INDEX")]


def test_blocked_alter_gives_up_within_lock_timeout(monkeypatch):
    """A missing column on a table another session is reading must fail fast, not queue."""
    import time

    from app.db import runtime_schema

    monkeypatch.setattr(runtime_schema, "LOCK_TIMEOUT", "300ms")
    probe = f"{TABLE}_l"
    engine = create_engine(PG_URL)
    with engine.begin() as c:
        c.execute(text(f"DROP TABLE IF EXISTS {probe}"))
        c.execute(text(f"CREATE TABLE {probe} (id INTEGER PRIMARY KEY)"))
    holder = engine.connect()
    txn = holder.begin()
    try:
        holder.execute(text(f"SELECT * FROM {probe}"))  # ACCESS SHARE until rollback
        with Session(engine) as s:
            started = time.monotonic()
            assert ensure_columns(s, probe, [("added", "TEXT")]) is False
            assert time.monotonic() - started < 3
            assert not s.in_transaction()
    finally:
        txn.rollback()
        holder.close()
        with engine.begin() as c:
            c.execute(text(f"DROP TABLE IF EXISTS {probe}"))
        engine.dispose()

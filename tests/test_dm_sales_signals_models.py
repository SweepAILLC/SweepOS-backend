"""DM sales signals tables: the models match migration 151, and (on Postgres) the defaults,
the per-org unique key and the cascade from a deleted thread hold."""
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest

from tests.test_instagram_dm_ingest import IG, _encryption_key, _org, db, pg  # noqa: F401  (fixtures)

MIGRATION = Path(__file__).resolve().parents[1] / "alembic" / "versions" / "151_dm_sales_signals.py"


def _migration_columns(table: str) -> set:
    src = MIGRATION.read_text()
    start = src.index(f'"{table}",')
    end = src.index("\n    )\n", start)
    return set(re.findall(r'sa\.Column\(\s*"(\w+)"', src[start:end]))


@pytest.mark.parametrize(
    "model_name, table",
    [("InstagramConversationSignal", "instagram_conversation_signals"), ("OrgDmStallPoint", "org_dm_stall_points")],
)
def test_model_columns_match_migration(model_name, table):
    import app.models.dm_sales_signals as m

    model = getattr(m, model_name)
    assert model.__tablename__ == table
    cols = _migration_columns(table)
    if table == "instagram_conversation_signals":
        cols |= {"stalled_at", "failure_count"}  # added by migration 152
    assert {c.name for c in model.__table__.columns} == cols


def test_models_are_registered_and_indexed():
    import app.models as models
    from app.models.dm_sales_signals import InstagramConversationSignal, OrgDmStallPoint

    assert models.InstagramConversationSignal is InstagramConversationSignal
    assert models.OrgDmStallPoint is OrgDmStallPoint
    names = {i.name for i in InstagramConversationSignal.__table__.indexes}
    assert names == {
        "ix_instagram_conversation_signals_org_mined",
        "ix_instagram_conversation_signals_org_stall_point",
    }
    src = MIGRATION.read_text()
    for name in names:
        assert name in src


def _conv(db, org):
    from app.models.instagram_conversation import InstagramConversation

    conv = InstagramConversation(org_id=org.id, ig_thread_id=f"sig-{uuid.uuid4().hex[:8]}")
    db.add(conv)
    db.flush()
    return conv


@pg
def test_signal_defaults_and_cascade_from_thread(db):
    from app.models.dm_sales_signals import InstagramConversationSignal

    org = _org(db)
    conv = _conv(db, org)
    row = InstagramConversationSignal(org_id=org.id, conversation_id=conv.id, mined_at=datetime.now(timezone.utc))
    db.add(row)
    db.flush()
    db.refresh(row)
    assert row.theme_keys == []
    assert row.signals_encrypted is None and row.stall_point_key is None

    db.delete(conv)
    db.flush()
    db.expire_all()
    assert db.query(InstagramConversationSignal).filter_by(conversation_id=conv.id).count() == 0


@pg
def test_one_signal_row_per_thread(db):
    from sqlalchemy.exc import IntegrityError

    from app.models.dm_sales_signals import InstagramConversationSignal

    org = _org(db)
    conv = _conv(db, org)
    db.add(InstagramConversationSignal(org_id=org.id, conversation_id=conv.id))
    db.flush()
    db.add(InstagramConversationSignal(org_id=org.id, conversation_id=conv.id))
    with pytest.raises(IntegrityError):
        db.flush()


@pg
def test_stall_point_key_is_unique_per_org_not_across_orgs(db):
    from sqlalchemy.exc import IntegrityError

    from app.models.dm_sales_signals import OrgDmStallPoint

    a = _org(db)
    b = _org(db, ig_account="17841400000000002")
    db.add(OrgDmStallPoint(org_id=a.id, key="k1", label="after we send the VSL link"))
    db.add(OrgDmStallPoint(org_id=b.id, key="k1", label="after we send the VSL link"))
    db.flush()
    row = db.query(OrgDmStallPoint).filter_by(org_id=a.id).one()
    assert (row.reached_count, row.stalled_count, row.revived_count) == (0, 0, 0)
    assert row.median_reply_minutes is None

    db.add(OrgDmStallPoint(org_id=a.id, key="k1", label="dup"))
    with pytest.raises(IntegrityError):
        db.flush()

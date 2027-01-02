"""A disconnect that lands while DM-written output is being saved still removes it: the save
holds the Instagram token FOR SHARE from its re-check until commit, and the disconnect's
cleanup locks the token FOR UPDATE before it looks. Two real Postgres sessions, committed;
the test removes only the rows it created."""
import threading
import time
import uuid

from tests.test_instagram_dm_ingest import PG_URL, _encryption_key, pg  # noqa: F401  (fixtures)

IG = "17841400000000555"


@pg
def test_disconnect_during_a_dm_bundle_save_still_removes_it():
    from sqlalchemy import create_engine, text
    from sqlalchemy.orm import Session

    from app.api.instagram_dm_webhooks import record_disconnect
    from app.core.encryption import encrypt_token
    from app.models.content_studio_generation import ContentStudioGeneration
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.models.organization import Organization
    from app.services.dm_sales_signal_service import dm_output_still_allowed

    engine = create_engine(PG_URL)
    org_id = uuid.uuid4()
    with Session(engine) as setup:
        setup.add(Organization(id=org_id, name=f"race-{org_id.hex[:6]}", timezone="UTC"))
        setup.flush()
        setup.add(OAuthToken(org_id=org_id, provider=OAuthProvider.INSTAGRAM_DM, account_id=IG,
                             access_token=encrypt_token("page-token")))
        setup.commit()
    saver, disconnector = Session(engine), Session(engine)
    try:
        assert dm_output_still_allowed(saver, org_id, IG)  # holds FOR SHARE until commit
        saver.add(ContentStudioGeneration(org_id=org_id, batch_id=uuid.uuid4(),
                                          ideas_json={"version": 12, "dm_grounded": True, "stages": []}))
        saver.flush()

        def disconnect():
            record_disconnect(disconnector, org_id, IG)  # its cleanup runs here
            disconnector.delete(disconnector.query(OAuthToken).filter_by(org_id=org_id).first())
            disconnector.commit()

        t = threading.Thread(target=disconnect)
        t.start()
        time.sleep(0.5)
        assert t.is_alive()  # waiting on the saver's lock
        saver.commit()
        t.join(timeout=10)
        assert not t.is_alive()
        with Session(engine) as check:
            assert check.query(ContentStudioGeneration).filter_by(org_id=org_id).count() == 0
    finally:
        saver.close()
        disconnector.close()
        with Session(engine) as own_rows:
            own_rows.execute(text("DELETE FROM audit_logs WHERE org_id = :o"), {"o": org_id})
            own_rows.query(ContentStudioGeneration).filter_by(org_id=org_id).delete()
            own_rows.query(OAuthToken).filter_by(org_id=org_id).delete()
            own_rows.query(Organization).filter_by(id=org_id).delete()
            own_rows.commit()
        engine.dispose()


@pg
def test_meta_deletion_during_a_disconnected_save_still_removes_it():
    """No token to lock once disconnected: the save holds the learnings themselves instead."""
    from datetime import datetime, timezone

    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from app.models.content_studio_generation import ContentStudioGeneration
    from app.models.org_sales_content_theme import OrgSalesContentTheme
    from app.models.organization import Organization
    from app.services.dm_sales_signal_service import dm_learnings_still_current, purge_org

    engine = create_engine(PG_URL)
    org_id, now = uuid.uuid4(), datetime.now(timezone.utc)
    with Session(engine) as setup:
        setup.add(Organization(id=org_id, name=f"race-{org_id.hex[:6]}", timezone="UTC"))
        setup.flush()
        setup.add(OrgSalesContentTheme(
            org_id=org_id, theme_key="k", source="dm", kind="question", label="L", occurrence_count=3,
            distinct_client_count=3, closed_won_count=0, contributing_client_ids=[], sample_quotes=[],
            first_seen_at=now, last_seen_at=now))
        setup.commit()
    saver, purger = Session(engine), Session(engine)
    try:
        assert dm_learnings_still_current(saver, org_id, ["k"])
        saver.add(ContentStudioGeneration(org_id=org_id, batch_id=uuid.uuid4(),
                                          ideas_json={"version": 12, "dm_grounded": True, "stages": []}))
        saver.flush()

        def purge():
            purge_org(purger, org_id)
            purger.commit()

        t = threading.Thread(target=purge)
        t.start()
        time.sleep(0.5)
        assert t.is_alive()  # waiting on the saver's lock
        saver.commit()
        t.join(timeout=10)
        assert not t.is_alive()
        with Session(engine) as check:
            assert check.query(ContentStudioGeneration).filter_by(org_id=org_id).count() == 0
        assert not dm_learnings_still_current(saver, org_id, ["k"])
    finally:
        saver.close()
        purger.close()
        with Session(engine) as own_rows:
            own_rows.query(ContentStudioGeneration).filter_by(org_id=org_id).delete()
            own_rows.query(OrgSalesContentTheme).filter_by(org_id=org_id).delete()
            own_rows.query(Organization).filter_by(id=org_id).delete()
            own_rows.commit()
        engine.dispose()

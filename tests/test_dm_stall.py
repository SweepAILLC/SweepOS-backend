"""Stalled DM threads: we spoke last, the lead went quiet for 24 h, the lead had written
before, and the thread is a live lead (not booked, closed or not-a-lead)."""
import uuid
from datetime import datetime, timedelta, timezone

from app.services import dm_stall as S
from tests.test_instagram_dm_ingest import IG, _encryption_key, _org, db, pg  # noqa: F401  (fixtures)

NOW = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)


def test_is_stalled_rule():
    old = NOW - timedelta(hours=25)
    fresh = NOW - timedelta(hours=23)
    assert S.is_stalled(last_direction="outbound", last_sent_at=old, last_inbound_at=old, now=NOW, hours=24)
    assert not S.is_stalled(last_direction="outbound", last_sent_at=fresh, last_inbound_at=old, now=NOW, hours=24)
    assert not S.is_stalled(last_direction="inbound", last_sent_at=old, last_inbound_at=old, now=NOW, hours=24)
    # The lead never wrote: a cold opener, not a stall.
    assert not S.is_stalled(last_direction="outbound", last_sent_at=old, last_inbound_at=None, now=NOW, hours=24)
    # Naive timestamps read as UTC.
    assert S.is_stalled(last_direction="outbound", last_sent_at=old.replace(tzinfo=None), last_inbound_at=old,
                        now=NOW, hours=24)


def _thread(db, org, events, *, is_lead=True, client=None, pitched_at=None):
    """events: list of (direction, hours_ago)."""
    from app.models.instagram_conversation import InstagramConversation
    from app.models.instagram_dm_event import InstagramDmEvent

    times = [NOW - timedelta(hours=h) for _, h in events]
    inbound = [t for (d, _), t in zip(events, times) if d == "inbound"]
    conv = InstagramConversation(
        org_id=org.id,
        ig_thread_id=f"st-{uuid.uuid4().hex[:8]}",
        is_lead=is_lead,
        client_id=client.id if client else None,
        pitched_at=pitched_at,
        last_message_at=max(times),
        last_inbound_at=max(inbound) if inbound else None,
    )
    db.add(conv)
    db.flush()
    for (direction, _), t in zip(events, times):
        db.add(InstagramDmEvent(org_id=org.id, conversation_id=conv.id, direction=direction,
                                sent_by="lead" if direction == "inbound" else "business", sent_at=t,
                                raw_ig_message_id=f"m-{uuid.uuid4().hex}"))
    db.flush()
    return conv


def _client(db, org, state):
    from app.models.client import Client

    c = Client(org_id=org.id, first_name="Lead", last_name="X", lifecycle_state=state)
    db.add(c)
    db.flush()
    return c


@pg
def test_find_stalled_threads_applies_every_rule(db):
    from app.models.client import LifecycleState

    org = _org(db)
    stalled = _thread(db, org, [("inbound", 50), ("outbound", 30)], pitched_at=NOW - timedelta(hours=30))
    older = _thread(db, org, [("inbound", 80), ("outbound", 70)])
    engaged = _thread(db, org, [("inbound", 50), ("outbound", 40)],
                      client=_client(db, org, LifecycleState.ENGAGED))
    _thread(db, org, [("inbound", 50), ("outbound", 10)])  # under 24 h
    _thread(db, org, [("outbound", 50), ("inbound", 30)])  # lead spoke last
    _thread(db, org, [("outbound", 50)])  # cold opener, never answered
    _thread(db, org, [("inbound", 50), ("outbound", 30)], is_lead=False)
    _thread(db, org, [("inbound", 50), ("outbound", 30)], client=_client(db, org, LifecycleState.BOOKED))
    _thread(db, org, [("inbound", 50), ("outbound", 30)], client=_client(db, org, LifecycleState.ACTIVE))
    _thread(db, org, [("inbound", 24 * 200), ("outbound", 24 * 130)])  # outside 120 days

    rows = S.find_stalled_threads(db, org.id, now=NOW, hours=24, lookback_days=120)
    assert [r.conversation_id for r in rows] == [older.id, engaged.id, stalled.id]  # longest silent first
    top = rows[-1]
    assert top.hours_silent == 30.0
    assert top.stage is None and top.pitched_at == NOW - timedelta(hours=30)
    assert rows[1].stage == "engaged_lead"
    assert S.find_stalled_threads(db, org.id, now=NOW, hours=24, limit=1)[0].conversation_id == older.id


@pg
def test_find_stalled_threads_is_org_scoped(db):
    a = _org(db)
    b = _org(db, ig_account="17841400000000002")
    _thread(db, a, [("inbound", 50), ("outbound", 30)])
    assert S.find_stalled_threads(db, b.id, now=NOW, hours=24) == []
    assert len(S.find_stalled_threads(db, a.id, now=NOW, hours=24)) == 1

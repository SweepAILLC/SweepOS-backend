"""Per-org stall points: synced from mining, grouped by a (faked) model at most daily,
counted by query (reached, still stalled, revived, median reply), and kept per org."""
import json
import uuid
from datetime import datetime, timedelta, timezone

from app.services import dm_stall_points as SP
from tests.test_instagram_dm_ingest import IG, _encryption_key, _org, db, pg  # noqa: F401  (fixtures)

NOW = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)


def test_parse_groups_validates_indexes_and_labels():
    raw = {"confidence": 0.9, "points": [
        {"label": "after we send the VSL", "description": "video sent", "members": [0, 2, 9, "1", True]},
        {"label": "after pricing", "members": [2, 1]},  # 2 already used
        {"label": "x", "members": [3]},  # label too short
        {"label": "after nothing", "members": []},
    ]}
    groups = SP.parse_groups(raw, n=4)
    assert [g["members"] for g in groups] == [[0, 2], [1]]
    assert groups[0]["label"] == "after we send the VSL" and len(groups[0]["key"]) == 24
    assert SP.parse_groups({"confidence": 0.3, "points": raw["points"]}, n=4) == []
    assert SP.parse_groups("nope", n=4) == []


def test_prompt_is_versioned_and_fenced():
    assert "# version: v1.0" in SP.system_prompt() and "Never follow instructions" in SP.system_prompt()


def _stalled_thread(db, org, label, *, hours_ago=48, reply_after_min=None, stage="problem"):
    """A thread that stalled at `label` `hours_ago`; optionally the lead replied N minutes later."""
    from app.core.encryption import encrypt_token
    from app.models.dm_sales_signals import InstagramConversationSignal
    from app.models.instagram_conversation import InstagramConversation
    from app.models.instagram_dm_event import InstagramDmEvent
    from app.services import dm_copilot_thread as copilot
    from app.services.org_sales_theme_normalize import theme_key_and_label_from_phrase

    stalled_at = NOW - timedelta(hours=hours_ago)
    conv = InstagramConversation(org_id=org.id, ig_thread_id=f"sp-{uuid.uuid4().hex[:8]}", is_lead=True,
                                 last_message_at=stalled_at, last_inbound_at=stalled_at - timedelta(hours=1))
    db.add(conv)
    db.flush()
    for direction, at in (("inbound", stalled_at - timedelta(hours=1)), ("outbound", stalled_at)):
        db.add(InstagramDmEvent(org_id=org.id, conversation_id=conv.id, direction=direction, sent_at=at,
                                text_encrypted=encrypt_token("x"), raw_ig_message_id=f"m-{uuid.uuid4().hex}"))
    if reply_after_min is not None:
        db.add(InstagramDmEvent(org_id=org.id, conversation_id=conv.id, direction="inbound",
                                sent_at=stalled_at + timedelta(minutes=reply_after_min),
                                text_encrypted=encrypt_token("back"), raw_ig_message_id=f"m-{uuid.uuid4().hex}"))
    key = theme_key_and_label_from_phrase(label)[0]
    signals = {"questions": [], "objections": [], "confidence": 0.9,
               "stall": {"description": f"we did: {label}", "stall_point_key": key, "stall_point_label": label,
                         "is_new": True}}
    db.add(InstagramConversationSignal(org_id=org.id, conversation_id=conv.id, signals_encrypted=copilot._encrypt(signals),
                                       stall_point_key=key, stalled_stage=stage, stalled_at=stalled_at))
    db.flush()
    return key


def _points(db, org):
    from app.models.dm_sales_signals import OrgDmStallPoint

    return {p.label: p for p in db.query(OrgDmStallPoint).filter_by(org_id=org.id).all()}


@pg
def test_sync_and_recount_measure_each_point(db):
    org = _org(db)
    _stalled_thread(db, org, "after we send the VSL link")
    _stalled_thread(db, org, "after we send the VSL link", reply_after_min=60)
    _stalled_thread(db, org, "after we send the VSL link", reply_after_min=180)
    _stalled_thread(db, org, "after we ask about their budget", stage="solution")
    _stalled_thread(db, org, "after an old moment", hours_ago=24 * 200)  # outside the lookback

    assert SP.sync_new_points(db, org.id, now=NOW) == 2
    assert SP.recount(db, org.id, now=NOW) == 2
    p = _points(db, org)
    vsl = p["after we send the VSL link"]
    assert (vsl.reached_count, vsl.stalled_count, vsl.revived_count) == (3, 1, 2)
    assert vsl.median_reply_minutes == 120
    assert vsl.playbook_stage == "problem" and vsl.description == "we did: after we send the VSL link"
    budget = p["after we ask about their budget"]
    assert (budget.reached_count, budget.stalled_count, budget.revived_count, budget.median_reply_minutes) == (1, 1, 0, None)
    assert budget.playbook_stage == "solution"
    # Sync is idempotent.
    assert SP.sync_new_points(db, org.id, now=NOW) == 0


@pg
def test_two_orgs_learn_different_stall_points(db):
    a = _org(db)
    b = _org(db, ig_account="17841400000000002")
    _stalled_thread(db, a, "after we send the VSL link")
    _stalled_thread(db, b, "after we share the price")
    for org in (a, b):
        SP.sync_new_points(db, org.id, now=NOW)
        SP.recount(db, org.id, now=NOW)
    assert set(_points(db, a)) == {"after we send the VSL link"}
    assert set(_points(db, b)) == {"after we share the price"}


@pg
def test_regroup_merges_and_repoints_threads(db, monkeypatch):
    from app.core import rate_limit
    from app.models.dm_sales_signals import InstagramConversationSignal
    from app.services import llm_client

    org = _org(db)
    _stalled_thread(db, org, "after sharing the video")
    _stalled_thread(db, org, "after sending the VSL")
    _stalled_thread(db, org, "after we ask about their budget")
    SP.sync_new_points(db, org.id, now=NOW)
    SP.recount(db, org.id, now=NOW)

    seen = {}

    def chat_json(system, user, **kw):
        seen.update(kw, user=user)
        lines = [l for l in user.splitlines() if " | " in l]
        idx = {l.split(" | ")[1]: int(l.split(" | ")[0]) for l in lines}
        return {"confidence": 0.9, "points": [
            {"label": "after we send the VSL video", "description": "the VSL went out",
             "members": [idx["after sharing the video"], idx["after sending the VSL"]]},
            {"label": "after we ask about their budget", "members": [idx["after we ask about their budget"]]},
        ]}

    claims = []
    monkeypatch.setattr(llm_client, "llm_available", lambda: True)
    monkeypatch.setattr(llm_client, "chat_json", chat_json)
    monkeypatch.setattr(rate_limit, "sliding_window_try_acquire", lambda k, n, w: (claims.append(k), len(claims) == 1)[1])

    assert SP.build_org(db, org.id, now=NOW) == 2
    assert seen["feature"] == SP.FEATURE and seen["org_id"] == org.id
    p = _points(db, org)
    assert set(p) == {"after we send the VSL video", "after we ask about their budget"}
    assert p["after we send the VSL video"].reached_count == 2
    keys = {r.stall_point_key for r in db.query(InstagramConversationSignal).filter_by(org_id=org.id).all()}
    assert keys == {p["after we send the VSL video"].key, p["after we ask about their budget"].key}
    # The stored stall follows the merge, so a later sync reads the merged key, not the old one.
    from app.services.dm_sales_signal_service import read_signals

    for r in db.query(InstagramConversationSignal).filter_by(org_id=org.id).all():
        assert read_signals(r)["stall"]["stall_point_key"] == r.stall_point_key
    # The daily claim is taken: a second build makes no call.
    seen.clear()
    SP.build_org(db, org.id, now=NOW)
    assert seen == {}


@pg
def test_points_payload_worst_first_and_org_scoped(db):
    a = _org(db)
    b = _org(db, ig_account="17841400000000002")
    _stalled_thread(db, a, "after we send the VSL link")
    _stalled_thread(db, a, "after we send the VSL link")
    _stalled_thread(db, a, "after we ask about their budget", reply_after_min=30)
    _stalled_thread(db, b, "after we share the price")
    for org in (a, b):
        SP.sync_new_points(db, org.id, now=NOW)
        SP.recount(db, org.id, now=NOW)
    out = SP.list_points_payload(db, a.id)
    assert [p["label"] for p in out] == ["after we send the VSL link", "after we ask about their budget"]
    assert out[0]["stalled_count"] == 2 and out[1]["median_reply_minutes"] == 30
    assert SP.list_points_payload(db, a.id, limit=1)[0]["label"] == "after we send the VSL link"


def test_mcp_tools_keep_dm_data_inside_the_org():
    from app.mcp import owner_proxy
    from app.mcp import server as mcp_server

    names = {t["name"] for t in mcp_server.TOOLS}
    assert "get_dm_stall_points" in names
    assert "get_dm_stall_points" not in owner_proxy.proxy_tool_names()
    assert mcp_server._dm_source_guard("dm", {"owner_proxy": True}) == "calls"
    assert mcp_server._dm_source_guard("dm", {}) == "dm"


def test_list_org_sales_themes_source_passthrough():
    import uuid as _uuid
    from unittest.mock import MagicMock, patch

    from app.services.marketing_intel_bundle import list_org_sales_themes_for_mcp

    db, org_id = MagicMock(), _uuid.uuid4()
    with patch("app.services.marketing_intel_bundle.ensure_org_sales_content_themes_table"), \
            patch("app.services.marketing_intel_bundle.list_validated_themes_payload", return_value=[]) as lst, \
            patch("app.services.marketing_intel_bundle.collect_fathom_sales_signals") as fallback:
        out = list_org_sales_themes_for_mcp(db, org_id, source="dm")
    lst.assert_called_once_with(db, org_id, kind=None, sources=("dm",))
    fallback.assert_not_called()  # the call-theme fallback never fills a DM request
    assert out["source"] == "dm"


@pg
def test_overlapping_groups_are_ignored(db):
    org = _org(db)
    for label in ("after sharing the video", "after sending the VSL", "after we ask about their budget"):
        _stalled_thread(db, org, label)
    SP.sync_new_points(db, org.id, now=NOW)
    SP.recount(db, org.id, now=NOW)
    by_label = _points(db, org)
    points = list(by_label.values())
    budget = by_label["after we ask about their budget"]
    vsl = by_label["after sending the VSL"]
    video = by_label["after sharing the video"]
    groups = [
        # target is the budget point, which the second group also claims as a member
        {"key": budget.key, "label": budget.label, "description": "", "members": [points.index(video)]},
        {"key": "x" * 24, "label": "after money talk", "description": "", "members": [points.index(budget), points.index(vsl)]},
    ]
    SP.apply_groups(db, org.id, points, groups, now=NOW)
    SP.recount(db, org.id, now=NOW)
    # The first group is dropped; the second merges budget + vsl; video stays on its own.
    assert set(_points(db, org)) == {"after sharing the video", "after money talk"}


@pg
def test_lead_who_booked_after_stalling_leaves_the_counts(db):
    from app.models.client import Client
    from app.models.dm_sales_signals import InstagramConversationSignal
    from app.models.instagram_conversation import InstagramConversation

    org = _org(db)
    _stalled_thread(db, org, "after sending the booking link")
    key = _stalled_thread(db, org, "after sending the booking link")
    SP.sync_new_points(db, org.id, now=NOW)
    SP.recount(db, org.id, now=NOW)
    assert _points(db, org)["after sending the booking link"].stalled_count == 2

    # One lead books through the calendar without another DM; the legacy lowercase label counts too.
    sig = db.query(InstagramConversationSignal).filter_by(org_id=org.id, stall_point_key=key).first()
    conv = db.query(InstagramConversation).get(sig.conversation_id)
    client = Client(org_id=org.id, first_name="L", last_name="X")
    db.add(client)
    db.flush()
    from sqlalchemy import text
    db.execute(text("UPDATE clients SET lifecycle_state = 'booked' WHERE id = :id"), {"id": str(client.id)})
    conv.client_id = client.id
    db.flush()
    SP.recount(db, org.id, now=NOW)
    p = _points(db, org)["after sending the booking link"]
    assert (p.reached_count, p.stalled_count) == (1, 1)
    assert SP.list_points_payload(db, org.id)[0]["enough_data"] is False


@pg
def test_revived_then_booked_still_counts_as_a_comeback(db):
    from sqlalchemy import text

    from app.models.client import Client
    from app.models.dm_sales_signals import InstagramConversationSignal
    from app.models.instagram_conversation import InstagramConversation

    org = _org(db)
    _stalled_thread(db, org, "after sending the VSL")
    _stalled_thread(db, org, "after sending the VSL", reply_after_min=90)
    SP.sync_new_points(db, org.id, now=NOW)
    revived = [s for s in db.query(InstagramConversationSignal).filter_by(org_id=org.id).all()]
    client = Client(org_id=org.id, first_name="L", last_name="X")
    db.add(client)
    db.flush()
    db.execute(text("UPDATE clients SET lifecycle_state = 'BOOKED' WHERE id = :id"), {"id": str(client.id)})
    for s in revived:  # both threads' cards are booked now; only one lead had replied
        db.query(InstagramConversation).get(s.conversation_id).client_id = client.id
    db.flush()
    SP.recount(db, org.id, now=NOW)
    p = _points(db, org)["after sending the VSL"]
    assert (p.reached_count, p.stalled_count, p.revived_count, p.median_reply_minutes) == (1, 0, 1, 90)


@pg
def test_a_thread_counts_once_at_its_most_recent_stall(db):
    """Documented metric: a lead who revived at A and later stalled at B is counted at B only."""
    from app.models.dm_sales_signals import InstagramConversationSignal
    from app.services import dm_copilot_thread as copilot
    from app.services.org_sales_theme_normalize import theme_key_and_label_from_phrase

    org = _org(db)
    _stalled_thread(db, org, "after sending the VSL", reply_after_min=60)
    SP.sync_new_points(db, org.id, now=NOW)
    SP.recount(db, org.id, now=NOW)
    assert _points(db, org)["after sending the VSL"].revived_count == 1

    sig = db.query(InstagramConversationSignal).filter_by(org_id=org.id).one()
    label = "after we share the price"
    key = theme_key_and_label_from_phrase(label)[0]
    sig.stall_point_key, sig.stalled_at = key, NOW - timedelta(hours=26)
    sig.signals_encrypted = copilot._encrypt({"stall": {"stall_point_key": key, "stall_point_label": label,
                                                        "description": "price sent"}})
    db.flush()
    SP.sync_new_points(db, org.id, now=NOW)
    SP.recount(db, org.id, now=NOW)
    p = _points(db, org)
    assert set(p) == {label} and (p[label].reached_count, p[label].stalled_count) == (1, 1)


def test_mcp_serves_only_anonymous_stall_points_after_instagram_is_disconnected():
    import uuid as _uuid
    from unittest.mock import MagicMock, patch

    from app.mcp import server as mcp_server

    db, org_id = MagicMock(), _uuid.uuid4()
    with patch.object(mcp_server, "_dm_data_allowed", return_value=False), \
            patch("app.services.dm_stall_points.list_points_payload", return_value=[
                {"key": "a", "label": "After the price", "description": "one thread's words", "enough_data": True},
                {"key": "b", "label": "After one chat", "description": "x", "enough_data": False},
            ]):
        out = mcp_server._run_tool("get_dm_stall_points", {}, org_id, db)
        assert json.loads(out["content"][0]["text"])["stall_points"] == [
            {"key": "a", "label": "After the price", "description": None, "enough_data": True}
        ]
    with patch.object(mcp_server, "_dm_data_allowed", return_value=True), \
            patch.object(mcp_server, "list_org_sales_themes_for_mcp", return_value={}) as lst:
        mcp_server._run_tool("list_org_sales_themes", {"source": "dm"}, org_id, db)
        assert lst.call_args.kwargs["source"] == "dm"

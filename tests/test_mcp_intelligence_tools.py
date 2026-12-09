"""MCP Intelligence-tab tools (profile, offer ladder, email templates) and the notification
bell read.

The registration, gating and input checks run without a database. The read/write round
trips run on real Postgres when TEST_POSTGRES_URL is set (a DB migrated to head), inside
one outer transaction that is rolled back.
"""
from __future__ import annotations

import json
import os
import uuid
from datetime import date, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest

from app.mcp import intelligence_tools as it
from app.mcp import owner_proxy
from app.mcp import server as mcp_server
from app.mcp.safety import SERVER_INSTRUCTIONS

PG_URL = os.environ.get("TEST_POSTGRES_URL")
needs_pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")

ADMIN = {"role": "admin", "scope": "mcp"}
OWNER = {"role": "owner", "scope": "mcp"}
MEMBER = {"role": "member", "scope": "mcp"}


def _payload(result: dict):
    return json.loads(result["content"][0]["text"])


def _call(name, args, org_id, db, user_id, auth=ADMIN):
    return _payload(mcp_server._run_tool(name, args, org_id, db, user_id=user_id, auth_ctx=auth))


# ---------------------------------------------------------------- registration and gating
def test_tools_registered_with_write_annotations():
    by_name = {t["name"]: t for t in mcp_server.TOOLS}
    for name in it.INTELLIGENCE_TOOL_NAMES:
        assert name in by_name
    for name in ("list_notifications", "get_intelligence_bank"):
        assert by_name[name]["annotations"]["readOnlyHint"] is True
    for name in it.INTELLIGENCE_WRITE_TOOLS:
        ann = by_name[name]["annotations"]
        assert ann["readOnlyHint"] is False and ann["openWorldHint"] is False


def test_instructions_name_every_new_write_tool():
    for name in it.INTELLIGENCE_WRITE_TOOLS:
        assert name in SERVER_INSTRUCTIONS
    assert "list_notifications" in SERVER_INSTRUCTIONS


def test_owner_proxy_allows_notifications_but_no_intelligence_writes_or_bank():
    allowed = owner_proxy.proxy_tool_names()
    assert "list_notifications" in allowed
    assert "get_intelligence_bank" not in allowed
    assert not (allowed & it.INTELLIGENCE_WRITE_TOOLS)


@pytest.mark.parametrize("tool", sorted(it.INTELLIGENCE_WRITE_TOOLS))
def test_members_cannot_write(tool):
    db = MagicMock()
    out = _call(tool, {"kind": "email", "body": "x", "index": 0, "expected_title": ""},
                uuid.uuid4(), db, uuid.uuid4(), auth=MEMBER)
    assert out["error"] == "forbidden"
    db.query.assert_not_called()


def test_writes_refused_inside_owner_proxy_context():
    out = _call("update_intelligence_profile", {"business_description": "x"}, uuid.uuid4(), MagicMock(),
                uuid.uuid4(), auth={"role": "admin", "owner_proxy": True})
    assert out["error"] == "forbidden"


@pytest.mark.parametrize(
    "html",
    [
        "<p>Hi</p><script>alert(1)</script>",
        "<img src=x onerror=alert(1)>",
        "<a href='javascript:alert(1)'>go</a>",
        "<IFRAME src='https://evil.test'></IFRAME>",
        "<form action='https://evil.test'><input></form>",
        "<meta http-equiv='refresh' content='0;url=https://evil.test'>",
        "<a href=\"data:text/html,<b>x</b>\">x</a>",
    ],
)
def test_active_html_is_refused_before_any_db_access(html):
    db = MagicMock()
    out = _call("save_email_template", {"kind": "upsell_campaign", "html_template": html},
                uuid.uuid4(), db, uuid.uuid4(), auth=OWNER)
    assert out["error"] == "invalid_input" and "active content" in out["message"]
    db.query.assert_not_called()


def test_plain_branded_html_passes_the_active_content_check():
    html = ('<table style="width:100%"><tr><td><h1>Hi {{first_name}}</h1>'
            '<a href="https://cal.com/coach" style="color:#fff">Book a call</a>'
            '<img src="https://cdn.test/logo.png" alt="logo"></td></tr></table>')
    assert it._ACTIVE_HTML.search(html) is None


def test_input_checks_return_invalid_input():
    org, user = uuid.uuid4(), uuid.uuid4()
    cases = [
        ("update_intelligence_profile", {}),
        ("update_intelligence_profile", {"writing_style": "x" * 301}),
        ("update_intelligence_profile", {"asset_links": [{"label": "x", "url": "javascript:alert(1)"}]}),
        ("update_intelligence_profile", {"pipeline_priorities": "not a list"}),
        ("update_offer_ladder", {}),
        ("update_offer_ladder", {"upsells": {"name": "x"}}),
        ("save_email_template", {"kind": "newsletter", "body": "x"}),
        ("save_email_template", {"kind": "email"}),
        ("save_email_template", {"kind": "email", "body": "x", "format": "html"}),
        ("list_notifications", {"category": "everything"}),
    ]
    for tool, args in cases:
        out = _call(tool, args, org, MagicMock(), user, auth=OWNER)
        assert out["error"] == "invalid_input", (tool, args, out)


# ---------------------------------------------------------------- Postgres round trips
@pytest.fixture()
def db():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    try:
        with patch("app.services.content_angle_map.maybe_queue_initial_generation") as queue:
            session.angle_queue = queue
            yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


def _org_user(db, profile=None):
    from app.models.organization import Organization
    from app.models.user import User, UserRole

    org = Organization(id=uuid.uuid4(), name=f"mcp-intel-{uuid.uuid4().hex[:6]}")
    db.add(org)
    db.flush()
    user = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test",
                role=UserRole.OWNER, ai_profile=profile)
    db.add(user)
    # Commit releases only the test savepoint (the outer transaction still rolls back), so a
    # tool's rollback after refusing input cannot undo this setup.
    db.commit()
    return org, user


def _stored(db, user):
    db.expire_all()
    from app.models.user import User

    return db.query(User).filter(User.id == user.id).one().ai_profile


@needs_pg
def test_profile_update_changes_only_passed_fields_and_strips_hidden_text(db):
    org, user = _org_user(db, {
        "business_description": "Old", "target_audience": "Gym owners",
        "writing_samples": [{"kind": "email", "title": "T", "body": "B"}],
    })
    out = _call("update_intelligence_profile", {
        "business_description": "We coach gym owners​\U000E0041 to 7 figures",
        "mission_statement": "",
        "pipeline_priorities": ["Book calls", "  "],
        "asset_links": [{"label": "Site", "url": "https://coach.test"}],
    }, org.id, db, user.id)
    assert out["saved"] is True
    assert set(out["changed"]) == {"business_description", "pipeline_priorities", "asset_links"}
    saved = _stored(db, user)
    assert saved["business_description"] == "We coach gym owners to 7 figures"
    assert saved["target_audience"] == "Gym owners"  # untouched
    assert saved["writing_samples"] == [{"kind": "email", "title": "T", "body": "B"}]
    assert saved["pipeline_priorities"] == ["Book calls"]
    assert "mission_statement" not in saved
    db.angle_queue.assert_called_once_with(org.id)


@needs_pg
def test_offer_ladder_replaces_only_passed_sections_and_reports_dropped(db):
    org, user = _org_user(db, {"offer_ladder": {
        "core_offer": {"name": "Core", "promise": "Grow"},
        "referral_offer": {"incentive": "$200"},
    }})
    out = _call("update_offer_ladder", {
        "upsells": [{"name": "VIP", "promise": "Done with you", "price_terms": "$5k",
                     "triggers": ["hit goal early"]}],
        "objection_handlers": [{"objection": "Too pricey", "response": ""}],
        "referral_offer": None,
    }, org.id, db, user.id)
    ladder = _stored(db, user)["offer_ladder"]
    assert ladder["core_offer"]["name"] == "Core"  # left as it was
    assert ladder["upsells"][0]["name"] == "VIP" and ladder["upsells"][0]["triggers"] == ["hit goal early"]
    assert "referral_offer" not in ladder  # null cleared it
    assert "objection_handlers" not in ladder
    assert "objection_handlers" in out["not_saved"]
    assert out["offer_ladder"] == ladder


@pytest.mark.parametrize("auth", [ADMIN, OWNER])
@needs_pg
def test_templates_add_replace_delete_with_title_guard(db, auth):
    org, user = _org_user(db, {"writing_samples": [{"kind": "email", "title": "Voice", "body": "Hey"}]})
    added = _call("save_email_template", {
        "kind": "referral_campaign", "title": "Referral ask", "body": "Know anyone?",
        "html_template": "<p>Know anyone? <a href='https://cal.test'>Book</a></p>",
    }, org.id, db, user.id, auth=auth)
    assert added["action"] == "added" and added["index"] == 1
    assert added["template"]["format"] == "html" and added["template"]["used_by"].startswith("Referral")

    stale = _call("save_email_template", {"kind": "email", "body": "x", "index": 1,
                                          "expected_title": "Voice"}, org.id, db, user.id, auth=auth)
    assert stale["error"] == "invalid_input" and "Referral ask" in stale["message"]

    replaced = _call("save_email_template", {"kind": "referral_campaign", "title": "Referral v2",
                                             "body": "Who do you know?", "index": 1,
                                             "expected_title": "referral ask"}, org.id, db, user.id, auth=auth)
    assert replaced["action"] == "replaced"
    assert _stored(db, user)["writing_samples"][1] == {
        "kind": "referral_campaign", "title": "Referral v2", "body": "Who do you know?",
        "html_template": "", "format": "plain",
    }

    bank = _call("get_intelligence_bank", {"section": "templates"}, org.id, db, user.id)
    assert [t["title"] for t in bank["email_templates"]] == ["Voice", "Referral v2"]
    assert bank["template_slots_left"] == 10

    gone = _call("delete_email_template", {"index": 0, "expected_title": "Voice"}, org.id, db, user.id, auth=auth)
    assert gone["deleted"] is True and gone["template_count"] == 1
    assert [s["title"] for s in _stored(db, user)["writing_samples"]] == ["Referral v2"]


@needs_pg
def test_template_cap_is_enforced(db):
    samples = [{"kind": "email", "title": f"T{i}", "body": "b"} for i in range(it.MAX_TEMPLATES)]
    org, user = _org_user(db, {"writing_samples": samples})
    out = _call("save_email_template", {"kind": "email", "body": "one more"}, org.id, db, user.id)
    assert out["error"] == "invalid_input" and "at most 12" in out["message"]
    assert len(_stored(db, user)["writing_samples"]) == it.MAX_TEMPLATES


@needs_pg
def test_bank_reads_the_callers_own_profile_with_html_on_request(db):
    org, user = _org_user(db, {
        "writing_tone": "Friendly",
        "offer_ladder": {"core_offer": {"name": "Core", "promise": "Grow"}},
        "writing_samples": [{"kind": "upsell_campaign", "title": "Up", "html_template": "<p>Hi</p>"}],
    })
    short = _call("get_intelligence_bank", {}, org.id, db, user.id)
    assert short["profile"] == {"writing_tone": "Friendly"}
    assert short["offer_ladder"]["core_offer"]["name"] == "Core"
    assert short["email_templates"][0]["html_chars"] == 9 and "html_template" not in short["email_templates"][0]
    full = _call("get_intelligence_bank", {"section": "templates", "include_html": True}, org.id, db, user.id)
    assert full["email_templates"][0]["html_template"] == "<p>Hi</p>" and "profile" not in full


@needs_pg
def test_other_org_users_profile_is_never_touched(db):
    org, user = _org_user(db, {"business_description": "Mine"})
    other_org, other = _org_user(db, {"business_description": "Theirs"})
    _call("update_intelligence_profile", {"business_description": "Changed"}, org.id, db, user.id)
    assert _stored(db, other)["business_description"] == "Theirs"
    # A user with no profile row in the target org gets an error, not someone else's bank.
    out = _call("get_intelligence_bank", {}, other_org.id, db, user.id)
    assert out["error"] == "invalid_input"


@needs_pg
def test_list_notifications_matches_the_bell(db):
    from app.models.pipeline_notification import PipelineNotification

    org, user = _org_user(db)
    other_org, _ = _org_user(db)
    now = datetime.utcnow()

    def note(o, title, **kw):
        db.add(PipelineNotification(
            id=uuid.uuid4(), org_id=o.id, kind=kw.pop("kind", "went_cold"), title=title,
            transition_date=date.today(), created_at=kw.pop("created_at", now), **kw,
        ))

    note(org, "Normal new", priority="normal", category="pipeline")
    note(org, "High old", priority="high", category="pipeline", created_at=now - timedelta(days=2))
    note(org, "Ad alert", priority="normal", category="ads", kind="ads_alert", dedupe_key="a1",
         created_at=now - timedelta(hours=1))
    note(org, "Read one", priority="normal", category="payment", kind="payment_failed",
         dedupe_key="p1", read_at=now)
    note(org, "Snoozed", priority="normal", category="funnel", kind="funnel_lead",
         dedupe_key="f1", snoozed_until=now + timedelta(hours=5))
    note(other_org, "Other org", priority="high", category="pipeline")
    db.flush()

    out = _call("list_notifications", {}, org.id, db, user.id, auth=MEMBER)
    assert out["unread"] == 3 and out["high_priority_unread"] == 1
    assert [n["title"] for n in out["notifications"]] == ["High old", "Normal new", "Ad alert"]
    assert out["notifications"][0]["priority"] == "high"

    ads = _call("list_notifications", {"category": "ads"}, org.id, db, user.id, auth=MEMBER)
    assert [n["title"] for n in ads["notifications"]] == ["Ad alert"]

    everything = _call("list_notifications", {"include_read": True, "limit": 50}, org.id, db, user.id)
    assert {n["title"] for n in everything["notifications"]} == {
        "Normal new", "High old", "Ad alert", "Read one", "Snoozed"}
    capped = _call("list_notifications", {"include_read": True, "limit": 2}, org.id, db, user.id)
    assert capped["count"] == 2

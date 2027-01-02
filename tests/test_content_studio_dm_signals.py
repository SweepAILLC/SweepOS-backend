"""Content Studio gets DM questions, objections and stall points (PRD issues 12 and 13):
signals, the "DM signal:" citation, evidence on concepts with a link to the DM thread, and
the Instagram-connection gate. The model is never called here."""
import uuid

import pytest

from app.api.content_studio import _parse_bundle_dict
from app.services import content_studio_bundle as B
from tests.test_dm_sales_signal_service import ANSWER, NOW, STALLED, _thread, fakes  # noqa: F401  (fixtures)
from tests.test_instagram_dm_ingest import _encryption_key, _org, db, pg  # noqa: F401  (fixtures)


def _dm_theme(**over):
    t = {
        "theme_key": "dm_small_following",
        "label": "Does it work with a small following?",
        "kind": "question",
        "threads": 4,
        "sample_quotes": ["only have 2k followers, would this still work for me"],
    }
    t.update(over)
    return t


def _signals(**over):
    s = {
        "has_any": True,
        "themes": [],
        "insights": [],
        "active_client_insights": [],
        "meeting_summaries": [],
        "client_faq_themes": [],
        "sales_call_questions": [],
        "dm_themes": [_dm_theme()],
        "dm_stall_points": [],
    }
    s.update(over)
    return s


def _stage(stage="TOF", **concept):
    c = {
        "title": "You do not need a big following",
        "hook": "Small following? Here is why it does not matter.",
        "bullets": ["followers do not decide sales", "work with a small following"],
        "why_for_icp": "Answers the follower-count worry before the call.",
    }
    c.update(concept)
    return [{"id": stage, "concepts": [c]}]


def test_concept_built_on_a_dm_question_cites_a_dm_signal():
    stages = _stage()
    B._enforce_stage_signal_grounding(stages, _signals())
    why = stages[0]["concepts"][0]["why_for_icp"].lower()
    assert "dm signal:" in why and "fathom signal:" not in why


def test_model_written_dm_citation_is_kept():
    stages = _stage(why_for_icp='Built on it. DM signal: "Does it work with a small following?".')
    B._enforce_stage_signal_grounding(stages, _signals())
    assert stages[0]["concepts"][0]["why_for_icp"].count("DM signal:") == 1


def test_bof_uses_dm_objections_not_questions():
    pool = B._collect_stage_grounding_pool(
        _signals(dm_themes=[_dm_theme(), _dm_theme(theme_key="dm_price", label="Price is too high for me", kind="objection")]),
        "BOF",
    )
    texts = [p["text"] for p in pool]
    assert "Price is too high for me" in texts
    assert "Does it work with a small following?" not in texts
    assert all(p["source"] == "dm" for p in pool)


def test_evidence_links_a_dm_quote_to_its_thread_and_never_carries_a_handle():
    stages = _stage()
    quote = _dm_theme()["sample_quotes"][0]
    B._attach_concept_evidence(stages, _signals(), {("dm_small_following", quote): "thread-1"})
    (ev,) = stages[0]["concepts"][0]["evidence"]
    assert ev == {
        "source": "dm",
        "kind": "question",
        "label": "Does it work with a small following?",
        "quote": quote,
        "count": 4,
        "conversation_id": "thread-1",
    }


def test_evidence_mixes_calls_and_dms_and_skips_weak_matches():
    call_theme = {
        "theme_key": "c1",
        "label": "Worried a small following cannot sell",
        "distinct_client_count": 5,
        "occurrence_count": 6,
        "sample_quotes": ["my following is small, can I really sell from it"],
    }
    unrelated = {"theme_key": "c2", "label": "Payment plan options", "distinct_client_count": 3, "sample_quotes": []}
    stages = _stage()
    B._attach_concept_evidence(stages, _signals(themes=[call_theme, unrelated]), {})
    evidence = stages[0]["concepts"][0]["evidence"]
    assert {e["source"] for e in evidence} == {"call", "dm"}
    assert all(e["label"] != "Payment plan options" for e in evidence)
    assert next(e for e in evidence if e["source"] == "dm")["conversation_id"] is None  # no link known


def test_stall_point_evidence_has_a_count_and_no_quote():
    stall = {"key": "after_price", "label": "After we share the price", "stalled_count": 7, "reached_count": 9}
    stages = _stage(
        "MOF",
        title="What to say after you share the price",
        hook="The moment after you share the price decides the sale.",
        bullets=["after sharing the price", "keep the conversation going"],
    )
    B._attach_concept_evidence(stages, _signals(dm_themes=[], dm_stall_points=[stall]), {})
    (ev,) = stages[0]["concepts"][0]["evidence"]
    assert ev["kind"] == "stall_point" and ev["count"] == 7 and ev["quote"] is None


def test_bundle_parser_keeps_evidence_and_reads_old_bundles():
    concept = {"id": "c1", "title": "T", "evidence": [
        {"source": "dm", "kind": "question", "label": "L", "quote": "q", "count": 3, "conversation_id": "x"},
        {"source": "email", "label": "dropped"},
        "junk",
    ]}
    old = {"id": "c2", "title": "Old concept"}
    out = _parse_bundle_dict({"version": B.BUNDLE_VERSION, "stages": [{"id": "TOF", "concepts": [concept, old]}]})
    c1, c2 = out.stages[0].concepts
    assert [e.model_dump() for e in c1.evidence] == [
        {"source": "dm", "kind": "question", "label": "L", "quote": "q", "count": 3, "conversation_id": "x"}
    ]
    assert c2.evidence == []


def test_grounding_block_counts_dm_signals():
    block = B._stage_grounding_block(_signals(dm_stall_points=[{"label": "x"}]))
    assert "dm_themes=1" in block and "dm_stall_points=1" in block


# ----- Postgres: real themes from mined threads -------------------------------------------


def _mine_validated_dm_theme(db, org, fakes, n=3):
    from app.services import dm_sales_signal_service as S

    fakes.answer = ANSWER
    convs = [_thread(db, org, STALLED) for _ in range(n)]
    for c in convs:
        S.mine_thread(db, c, now=NOW)
    return convs


@pg
def test_signals_carry_validated_dm_themes_while_connected(db, fakes):
    from app.services.content_studio_fathom_context import collect_fathom_sales_signals

    org = _org(db)
    _mine_validated_dm_theme(db, org, fakes)
    sig = collect_fathom_sales_signals(db, org.id)
    (theme,) = sig["dm_themes"]
    assert theme["kind"] == "question" and theme["threads"] == 3
    assert theme["sample_quotes"] and "sam.fit" not in str(theme)
    assert sig["has_any"] is True
    assert "sales_call_questions" in sig


def _stall_point(db, org, label, *, reached):
    from datetime import datetime, timezone

    from app.models.dm_sales_signals import OrgDmStallPoint

    now = datetime.now(timezone.utc)
    p = OrgDmStallPoint(org_id=org.id, key=uuid.uuid4().hex[:24], label=label, description="one thread's words",
                        reached_count=reached, stalled_count=reached, first_seen_at=now, last_seen_at=now)
    db.add(p)
    db.flush()
    return p


@pg
def test_dashboard_hides_quotes_and_descriptions_while_disconnected(db, fakes):
    """The Sales Dashboard DMs tab: quotes and descriptions while connected, labels and counts
    after a disconnect, and the quotes again after a reconnect (they are hidden, not deleted)."""
    from types import SimpleNamespace

    from app.api.auth import get_my_org_sales_content_themes
    from app.api.instagram_dm import get_dm_stall_points
    from app.models.oauth_token import OAuthProvider, OAuthToken

    org = _org(db)
    user = SimpleNamespace(org_id=org.id, selected_org_id=org.id)
    _mine_validated_dm_theme(db, org, fakes)
    pattern, thin = _stall_point(db, org, "after the price", reached=4), _stall_point(db, org, "one chat", reached=1)

    def load():
        themes = get_my_org_sales_content_themes(detail=True, kind=None, source="dm", current_user=user, db=db)["themes"]
        points = get_dm_stall_points(limit=20, db=db, current_user=user)["stall_points"]
        return themes, {p["key"]: p for p in points}

    (theme,), points = load()
    assert theme["sample_quotes"] and points[pattern.key]["description"] and thin.key in points

    token = db.query(OAuthToken).filter(
        OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM)
    saved = {c.name: getattr(token.one(), c.key) for c in OAuthToken.__table__.columns}
    token.delete()
    db.flush()
    (after,), points = load()
    assert after["label"] == theme["label"] and after["distinct_client_count"] == 3 and after["sample_quotes"] == []
    assert points[pattern.key]["description"] is None and thin.key not in points
    pattern.stalled_count = 0  # all came back: sorts below the thin point, which must not use up the limit
    db.flush()
    [only] = get_dm_stall_points(limit=1, db=db, current_user=user)["stall_points"]
    assert only["key"] == pattern.key

    db.expunge_all()
    db.add(OAuthToken(**saved))
    db.flush()
    (back,), _ = load()
    assert back["sample_quotes"] == theme["sample_quotes"]


@pg
def test_a_learning_that_stopped_being_a_pattern_is_not_saved(db, fakes):
    from app.models.org_sales_content_theme import OrgSalesContentTheme
    from app.services.dm_sales_signal_service import dm_learnings_still_current

    org = _org(db)
    _mine_validated_dm_theme(db, org, fakes)
    theme = db.query(OrgSalesContentTheme).filter_by(org_id=org.id, source="dm").first()
    point = _stall_point(db, org, "after the price", reached=3)
    args = (db, org.id, [theme.theme_key], [point.key])
    assert dm_learnings_still_current(*args, as_patterns=True)
    theme.distinct_client_count = 2  # a thread was marked not a lead during the model call
    db.flush()
    assert not dm_learnings_still_current(*args, as_patterns=True)
    assert dm_learnings_still_current(*args)  # an adopted angle only needs it to exist


@pg
def test_disconnected_org_sends_only_anonymous_dm_learnings_to_content_studio(db, fakes):
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.services.content_studio_fathom_context import collect_fathom_sales_signals
    from app.services.dm_sales_signal_service import quote_threads

    org = _org(db)
    _mine_validated_dm_theme(db, org, fakes)
    _stall_point(db, org, "after the price", reached=4)
    db.query(OAuthToken).filter(OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).delete()
    db.flush()
    sig = collect_fathom_sales_signals(db, org.id)
    (theme,) = sig["dm_themes"]
    assert theme["label"] and theme["threads"] == 3 and theme["sample_quotes"] == []
    assert ("after the price", "") in [(p["label"], p["description"]) for p in sig["dm_stall_points"]]
    assert not any(p["description"] for p in sig["dm_stall_points"])
    assert sig["dm_account"] is None
    assert quote_threads(db, org.id, ["anything"]) == {}


@pg
def test_quote_threads_finds_the_thread_behind_each_sample_quote(db, fakes):
    from app.services.content_studio_fathom_context import collect_fathom_sales_signals
    from app.services.dm_sales_signal_service import quote_threads

    org = _org(db)
    convs = _mine_validated_dm_theme(db, org, fakes)
    other = _org(db, ig_account="17841400000000002")
    _mine_validated_dm_theme(db, other, fakes)
    (theme,) = collect_fathom_sales_signals(db, org.id)["dm_themes"]
    links = quote_threads(db, org.id, [theme["theme_key"]])
    assert links, "every stored sample quote maps to a thread"
    assert set(links.values()) <= {str(c.id) for c in convs}  # never another org's thread
    assert (theme["theme_key"], theme["sample_quotes"][0]) in links


def test_dm_only_signals_do_not_make_a_call_playbook():
    from app.services.content_studio_fathom_context import build_sales_playbook_for_studio

    signals = {"has_any": True, "has_call_signals": False, "dm_themes": [{"label": "x"}]}
    source, paragraphs = build_sales_playbook_for_studio(None, None, use_llm_synthesis=False, signals=signals)
    assert source == "default" and paragraphs


@pg
def test_owner_proxy_ideas_withhold_a_dm_grounded_bundle(db):
    from app.services import content_studio_service as css
    from app.services.instagram_mcp_bundle import get_marketing_ideas_for_mcp

    org = _org(db)
    css.upsert_generation(db, org.id, None, uuid.uuid4(),
                          {"version": 12, "dm_grounded": True, "batch_id": str(uuid.uuid4()),
                           "stages": [{"id": "TOF", "concepts": [{"why_for_icp": 'DM signal: "2k followers"'}]}]})
    assert get_marketing_ideas_for_mcp(db, org.id, allow_dm_grounded=False)["bundle"] is None
    assert get_marketing_ideas_for_mcp(db, org.id)["has_ideas"] is True


@pg
def test_disconnect_during_bundle_generation_saves_nothing(db, monkeypatch):
    from app.api import content_studio as api
    from app.db import session as db_session
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.models.user import User
    from app.services import content_studio_service as css
    from tests.test_instagram_dm_ingest import IG

    org = _org(db)
    user = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test")
    db.add(user)
    db.flush()
    monkeypatch.setattr(db, "close", lambda: None)
    monkeypatch.setattr(db_session, "SessionLocal", lambda: db)
    monkeypatch.setattr(api, "collect_fathom_sales_signals", lambda d, o: {"has_any": True, "dm_account": IG})
    monkeypatch.setattr(api, "llm_available", lambda: True)

    def draft_then_disconnect(d, o, urow, signals, fingerprint):
        db.query(OAuthToken).filter(OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).delete()
        db.flush()
        return {"version": 12, "dm_grounded": True, "batch_id": str(uuid.uuid4()), "stages": []}

    monkeypatch.setattr(api, "draft_content_studio_bundle_llm", draft_then_disconnect)
    api._regenerate_bundle_outside_session(org.id, user.id, "fp")
    assert css.get_latest_generation_row(db, org.id) is None


@pg
@pytest.mark.parametrize("deleted", [False, True])
def test_disconnected_bundle_is_kept_unless_the_learnings_were_deleted(db, fakes, monkeypatch, deleted):
    from app.api import content_studio as api
    from app.db import session as db_session
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.models.user import User
    from app.services import content_studio_service as css
    from app.services.dm_sales_signal_service import purge_org

    org = _org(db)
    _mine_validated_dm_theme(db, org, fakes)
    db.query(OAuthToken).filter(OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).delete()
    user = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test")
    db.add(user)
    db.flush()
    monkeypatch.setattr(db, "close", lambda: None)
    monkeypatch.setattr(db_session, "SessionLocal", lambda: db)
    monkeypatch.setattr(api, "llm_available", lambda: True)

    def draft(d, o, urow, signals, fingerprint):
        if deleted:
            purge_org(db, org.id)
        return {"version": 12, "dm_grounded": True, "batch_id": str(uuid.uuid4()), "stages": []}

    monkeypatch.setattr(api, "draft_content_studio_bundle_llm", draft)
    api._regenerate_bundle_outside_session(org.id, user.id, "fp")
    assert (css.get_latest_generation_row(db, org.id) is None) is deleted
    purge_org(db, org.id)  # a later Meta deletion request removes the stored ideas too
    assert css.get_latest_generation_row(db, org.id) is None


@pg
def test_mcp_themes_lose_dm_quotes_after_a_disconnect(db, fakes):
    from app.models.oauth_token import OAuthProvider, OAuthToken
    from app.services.marketing_intel_bundle import list_org_sales_themes_for_mcp

    org = _org(db)
    _mine_validated_dm_theme(db, org, fakes)
    assert list_org_sales_themes_for_mcp(db, org.id, source="dm")["themes"][0]["sample_quotes"]
    db.query(OAuthToken).filter(OAuthToken.org_id == org.id, OAuthToken.provider == OAuthProvider.INSTAGRAM_DM).delete()
    db.flush()
    (theme,) = list_org_sales_themes_for_mcp(db, org.id, source="dm")["themes"]
    assert theme["label"] and theme["distinct_client_count"] == 3 and theme["sample_quotes"] == []


def _regen_with_real_signals(db, org, monkeypatch, during_call):
    from app.api import content_studio as api
    from app.db import session as db_session
    from app.models.user import User
    from app.services.content_studio_fathom_context import collect_fathom_sales_signals

    user = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test")
    db.add(user)
    db.flush()
    signals = collect_fathom_sales_signals(db, org.id)
    assert signals["dm_themes"][0]["sample_quotes"]
    monkeypatch.setattr(db, "close", lambda: None)
    monkeypatch.setattr(db_session, "SessionLocal", lambda: db)
    monkeypatch.setattr(api, "collect_fathom_sales_signals", lambda d, o: signals)
    monkeypatch.setattr(api, "llm_available", lambda: True)

    def draft(d, o, urow, sig, fingerprint):
        during_call()
        return {"version": 12, "dm_grounded": True, "batch_id": str(uuid.uuid4()), "stages": []}

    monkeypatch.setattr(api, "draft_content_studio_bundle_llm", draft)
    api._regenerate_bundle_outside_session(org.id, user.id, "fp")


@pg
def test_a_thread_forgotten_during_bundle_generation_saves_nothing(db, fakes, monkeypatch):
    from app.services import content_studio_service as css
    from app.services import dm_sales_signal_service as S

    org = _org(db)
    convs = _mine_validated_dm_theme(db, org, fakes)
    _regen_with_real_signals(db, org, monkeypatch, lambda: [S.forget_thread(db, c) for c in convs])
    assert css.get_latest_generation_row(db, org.id) is None


@pg
def test_bundle_generation_with_its_quotes_intact_is_saved(db, fakes, monkeypatch):
    from app.services import content_studio_service as css

    org = _org(db)
    _mine_validated_dm_theme(db, org, fakes)
    _regen_with_real_signals(db, org, monkeypatch, lambda: None)
    assert css.get_latest_generation_row(db, org.id) is not None


@pg
def test_a_sample_rotated_out_by_mining_still_saves_the_bundle(db, fakes, monkeypatch):
    from app.models.org_sales_content_theme import OrgSalesContentTheme
    from app.services import content_studio_service as css

    org = _org(db)
    _mine_validated_dm_theme(db, org, fakes)

    def rotate():  # another thread's quote took the place of the one in the prompt
        for t in db.query(OrgSalesContentTheme).filter_by(org_id=org.id, source="dm"):
            t.sample_quotes = ["a newer prospect quote from another thread"]
        db.flush()

    _regen_with_real_signals(db, org, monkeypatch, rotate)
    assert css.get_latest_generation_row(db, org.id) is not None

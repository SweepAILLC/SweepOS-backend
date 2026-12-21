"""DM themes in org_sales_content_themes: counted once per thread, merged by label, taken
back on re-mine and delete, validated at 3 threads, and invisible to existing callers."""
import uuid
from datetime import datetime, timezone

from app.services import dm_sales_theme_writer as W
from tests.test_instagram_dm_ingest import IG, _encryption_key, _org, db, pg  # noqa: F401  (fixtures)

NOW = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)


def _signals(*items):
    """items: (kind, key, label, quote)."""
    out = {"questions": [], "objections": [], "stall": None, "confidence": 0.9}
    for kind, key, label, quote in items:
        out["questions" if kind == "question" else "objections"].append(
            {"key": key, "label": label, "quote": quote, "message_id": str(uuid.uuid4()), "confidence": 0.9})
    return out


def _row(db, org):
    from app.models.dm_sales_signals import InstagramConversationSignal
    from app.models.instagram_conversation import InstagramConversation

    conv = InstagramConversation(org_id=org.id, ig_thread_id=f"tw-{uuid.uuid4().hex[:8]}")
    db.add(conv)
    db.flush()
    row = InstagramConversationSignal(org_id=org.id, conversation_id=conv.id)
    db.add(row)
    db.flush()
    return row


def _themes(db, org, source="dm"):
    from app.models.org_sales_content_theme import OrgSalesContentTheme

    return {t.theme_key: t for t in db.query(OrgSalesContentTheme).filter_by(org_id=org.id, source=source).all()}


PRICE = ("objection", "k_price", "Too expensive right now", "too expensive for me")
SMALL = ("question", "k_small", "Does it work with a small following?", "only have 2k followers")


@pg
def test_counts_once_per_thread_and_merges_threads(db):
    org = _org(db)
    a, b = _row(db, org), _row(db, org)
    W.apply(db, a, current=_signals(PRICE, SMALL), now=NOW)
    W.apply(db, a, current=_signals(PRICE, SMALL), now=NOW)  # re-mine, same content: no double count
    W.apply(db, b, current=_signals(PRICE), now=NOW)
    t = _themes(db, org)
    assert t["k_price"].occurrence_count == 2 and t["k_price"].distinct_client_count == 2
    assert t["k_price"].kind == "objection" and t["k_small"].kind == "question"
    assert set(t["k_price"].contributing_client_ids) == {str(a.conversation_id), str(b.conversation_id)}
    assert t["k_price"].sample_quotes == ["too expensive for me"]
    assert a.theme_keys == ["k_price", "k_small"]


@pg
def test_remine_takes_back_what_the_thread_no_longer_says(db):
    org = _org(db)
    a, b = _row(db, org), _row(db, org)
    W.apply(db, a, current=_signals(PRICE, SMALL), now=NOW)
    W.apply(db, b, current=_signals(PRICE), now=NOW)
    prev = _signals(PRICE, SMALL)
    W.apply(db, a, current=_signals(SMALL), previous=prev, now=NOW)
    t = _themes(db, org)
    assert t["k_price"].occurrence_count == 1
    assert t["k_price"].contributing_client_ids == [str(b.conversation_id)]
    # Last supporter gone: the theme disappears.
    W.apply(db, a, current=_signals(), previous=_signals(SMALL), now=NOW)
    assert "k_small" not in _themes(db, org)


@pg
def test_near_duplicate_label_joins_existing_theme(db):
    org = _org(db)
    a, b = _row(db, org), _row(db, org)
    W.apply(db, a, current=_signals(("objection", "k1", "Program is too expensive right now", "too expensive")), now=NOW)
    W.apply(db, b, current=_signals(("objection", "k2", "Program too expensive for now right", "pricey")), now=NOW)
    t = _themes(db, org)
    assert set(t) == {"k1"} and t["k1"].occurrence_count == 2
    assert b.theme_keys == ["k1"]
    # Same words but a different kind stays separate.
    c = _row(db, org)
    W.apply(db, c, current=_signals(("question", "k3", "Program is too expensive right now?", "is it pricey")), now=NOW)
    assert "k3" in _themes(db, org)


@pg
def test_take_back_thread_on_delete(db):
    org = _org(db)
    a = _row(db, org)
    sig = _signals(PRICE)
    W.apply(db, a, current=sig, now=NOW)
    W.take_back_thread(db, a, sig)
    assert _themes(db, org) == {} and a.theme_keys == []


@pg
def test_dm_themes_validate_at_three_threads_and_stay_out_of_default_reads(db):
    from app.services.org_sales_theme_service import list_validated_theme_keys, list_validated_themes_payload

    org = _org(db)
    rows = [_row(db, org) for _ in range(3)]
    for r in rows[:2]:
        W.apply(db, r, current=_signals(PRICE), now=datetime.now(timezone.utc))
    assert list_validated_theme_keys(db, org.id, sources=["dm"]) == []
    W.apply(db, rows[2], current=_signals(PRICE), now=datetime.now(timezone.utc))
    assert list_validated_theme_keys(db, org.id, sources=["dm"]) == ["k_price"]
    assert [p["label"] for p in list_validated_themes_payload(db, org.id, sources=["dm"])] == ["Too expensive right now"]
    # Existing callers (default source) never see DM rows.
    assert list_validated_theme_keys(db, org.id) == []
    assert list_validated_themes_payload(db, org.id, detail=True) == []


@pg
def test_org_scoped(db):
    a_org = _org(db)
    b_org = _org(db, ig_account="17841400000000002")
    W.apply(db, _row(db, a_org), current=_signals(PRICE), now=NOW)
    W.apply(db, _row(db, b_org), current=_signals(PRICE), now=NOW)
    assert _themes(db, a_org)["k_price"].occurrence_count == 1
    assert _themes(db, b_org)["k_price"].occurrence_count == 1


@pg
def test_source_tag_only_when_dm_requested(db):
    from app.services.org_sales_theme_service import THEME_SOURCES, list_validated_themes_payload

    org = _org(db)
    for r in [_row(db, org) for _ in range(3)]:
        W.apply(db, r, current=_signals(PRICE), now=datetime.now(timezone.utc))
    [item] = list_validated_themes_payload(db, org.id, sources=THEME_SOURCES["all"])
    assert item["source"] == "dm"


@pg
def test_full_theme_does_not_count_unrecorded_threads(db, monkeypatch):
    monkeypatch.setattr(W.settings, "ORG_SALES_THEME_MAX_CONTRIBUTING_CLIENTS", 1, raising=False)
    org = _org(db)
    a, b = _row(db, org), _row(db, org)
    W.apply(db, a, current=_signals(PRICE), now=NOW)
    for _ in range(3):  # b re-mined three times while the theme is full
        W.apply(db, b, current=_signals(PRICE), previous=_signals(PRICE), now=NOW)
    assert _themes(db, org)["k_price"].occurrence_count == 1


def _stored(sig, written):
    """What store() keeps: the signals plus which quote the thread owns in which theme."""
    return {**sig, "theme_quotes": written}


@pg
def test_forget_after_near_duplicate_merge_removes_the_quote(db):
    org = _org(db)
    a, b = _row(db, org), _row(db, org)
    W.apply(db, a, current=_signals(("objection", "k1", "Program is too expensive right now", "too expensive")), now=NOW)
    sig_b = _signals(("objection", "k2", "Program too expensive for now right", "pricey"))
    written = W.apply(db, b, current=sig_b, now=NOW)
    assert written == {"k1": "pricey"}
    W.take_back_thread(db, b, _stored(sig_b, written))
    assert _themes(db, org)["k1"].sample_quotes == ["too expensive"]


@pg
def test_remine_with_a_new_quote_then_forget_leaves_nothing(db):
    org = _org(db)
    a, t = _row(db, org), _row(db, org)
    W.apply(db, a, current=_signals(PRICE), now=NOW)
    first = _signals(("objection", "k_price", "Too expensive right now", "cannot pay that"))
    w1 = W.apply(db, t, current=first, now=NOW)
    second = _signals(("objection", "k_price", "Too expensive right now", "I can't afford it"))
    w2 = W.apply(db, t, current=second, previous=_stored(first, w1), now=NOW)
    theme = _themes(db, org)["k_price"]
    assert theme.occurrence_count == 2 and "cannot pay that" not in theme.sample_quotes
    W.take_back_thread(db, t, _stored(second, w2))
    assert _themes(db, org)["k_price"].sample_quotes == ["too expensive for me"]

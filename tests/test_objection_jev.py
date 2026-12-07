"""Core objections on Jev: category questions, banding, theme keys, modes, cache, fallback."""
import os
import uuid
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from app.services import objection_jev as oj


def ans(p):
    return {"value": p, "confidence": abs(2 * p - 1), "probabilities": {}}


def answers(**cats):
    a = {f"category_{c}": ans(0.05) for c in oj.OBJECTION_CATEGORIES}
    a.update({f"category_{c}": ans(p) for c, p in cats.items()})
    a["resolved_on_call"] = ans(0.1)
    return a


PARTNER_A = {"objection_label": "need_partner", "surface_quote": "I'd need to run it by my wife first",
             "summary": "Wants spouse sign-off", "handled_well": False}
PARTNER_B = {"objection_label": "other", "surface_quote": "My husband handles all the money decisions",
             "summary": "Spouse controls budget", "handled_well": True}
UNCLEAR = {"objection_label": "think_about_it", "surface_quote": "Let me sit with it for a bit",
           "summary": "Vague stall"}


def test_questions_one_noul_per_category_plus_resolved():
    q = oj.questions()
    assert set(q) == {f"category_{c}" for c in oj.OBJECTION_CATEGORIES} | {"resolved_on_call"}
    assert all(v["type"] == "noul" for v in q.values())


def test_state_has_objection_fields_only():
    s = oj.build_state(dict(PARTNER_A, client_name="Dana Cole", steps_missed=["x"]))
    assert "wife" in s and "Wants spouse" in s and "Dana" not in s and "steps" not in s.lower()


@pytest.mark.parametrize("p,cat,unc", [(0.9, "price", None), (0.7, "price", None), (0.5, None, "price"),
                                       (0.29, None, None)])
def test_categorize_bands(p, cat, unc):
    r = oj.categorize(answers(price=p))
    assert (r["category"], r["uncertain_category"]) == (cat, unc)
    assert r["resolved_on_call"] is False


def test_categorize_picks_top_and_theme_key():
    r = oj.categorize(answers(price=0.75, partner_or_spouse=0.92))
    assert r["category"] == "partner_or_spouse"
    assert oj.theme_for(r["category"]) == ("cat:partner_or_spouse", "Partner or spouse")
    assert oj.theme_for(None) is None and oj.theme_for("nonsense") is None


def report(*items):
    return SimpleNamespace(id=uuid.uuid4(), org_id=uuid.uuid4(), status="complete", deal_closed=False,
                           report_json={"objection_handling_audit": {"objections": list(items)}})


def fake_ask(by_quote):
    def _ask(self, state, questions, **kw):
        for frag, a in by_quote.items():
            if frag in state:
                return a
        return None
    return _ask


ASKS = {"wife": answers(partner_or_spouse=0.9), "husband": answers(partner_or_spouse=0.85),
        "sit with it": answers(timing=0.5)}


def test_off_sends_nothing():
    with patch.object(oj, "mode", return_value="off"), patch.object(type(oj.KIT), "ask") as ask:
        assert oj.themes_for_report(MagicMock(), report(PARTNER_A), None) == [None]
    ask.assert_not_called()


def test_on_maps_categories_and_caches():
    row = report(PARTNER_A, PARTNER_B, UNCLEAR)
    with patch.object(oj, "mode", return_value="on"), \
            patch.object(type(oj.KIT), "ask", fake_ask(ASKS)) as _:
        out = oj.themes_for_report(MagicMock(), row, None)
    assert out == [("cat:partner_or_spouse", "Partner or spouse")] * 2 + [None]
    assert len(row.report_json[oj.REPORT_CACHE_KEY]) == 3
    with patch.object(oj, "mode", return_value="on"), patch.object(type(oj.KIT), "ask") as ask:
        assert oj.themes_for_report(MagicMock(), row, None) == out
    ask.assert_not_called()  # cached by state hash


def test_on_falls_back_when_jev_unavailable_or_broken():
    with patch.object(oj, "mode", return_value="on"), patch.object(type(oj.KIT), "ask", return_value=None):
        assert oj.themes_for_report(MagicMock(), report(PARTNER_A), None) == [None]
    with patch.object(oj, "mode", return_value="on"), patch.object(oj, "categorize", side_effect=RuntimeError):
        with patch.object(type(oj.KIT), "ask", return_value=answers(price=0.9)):
            assert oj.themes_for_report(MagicMock(), report(PARTNER_A), None) == [None]


def test_shadow_records_rows_and_keeps_hash_themes():
    db = MagicMock()
    with patch.object(oj, "mode", return_value="shadow"), patch.object(type(oj.KIT), "shadow_sampled", return_value=True), \
            patch.object(type(oj.KIT), "ask", fake_ask(ASKS)):
        out = oj.themes_for_report(db, report(PARTNER_A, PARTNER_B), None)
    assert out == [None, None]
    rows = [c.args[0] for c in db.add.call_args_list]
    assert [r.subject_type for r in rows] == ["call_library_objection"] * 2
    assert rows[0].jev_json["fields"] == {"category": "partner_or_spouse"}
    assert rows[0].llm_json["fields"] == {"category": "partner_or_spouse"}  # need_partner
    assert rows[1].llm_json["fields"] == {"category": None}  # "other" implies no category
    assert "wife" not in str(rows[0].jev_json)


# ------------------------------------------------- end to end on Postgres (themes table)

PG_URL = os.environ.get("TEST_POSTGRES_URL")


@pytest.fixture()
def db():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    s = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    try:
        yield s
    finally:
        s.close()
        outer.rollback()
        conn.close()
        engine.dispose()


@pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")
@pytest.mark.parametrize("m", ["on", "off"])
def test_partner_objections_share_one_theme_when_on(db, m):
    from app.models.org_sales_content_theme import OrgSalesContentTheme
    from app.models.organization import Organization
    from app.services.org_sales_theme_service import record_from_completed_call_library_report

    org = Organization(id=uuid.uuid4(), name=f"oj-{uuid.uuid4().hex[:6]}")
    db.add(org)
    db.flush()
    for items in ((PARTNER_A, UNCLEAR), (PARTNER_B,)):
        row = report(*items)
        row.org_id = org.id
        with patch.object(oj, "mode", return_value=m), patch.object(type(oj.KIT), "ask", fake_ask(ASKS)):
            record_from_completed_call_library_report(db, row, uuid.uuid4())
    themes = db.query(OrgSalesContentTheme).filter(OrgSalesContentTheme.org_id == org.id).all()
    keys = {t.theme_key: t for t in themes}
    if m == "on":
        assert len(themes) == 2
        partner = keys["cat:partner_or_spouse"]
        assert partner.occurrence_count == 2 and partner.distinct_client_count == 2
        assert partner.label == "Partner or spouse"
        assert partner.sample_quotes[0].startswith("My husband")  # handled_well quote first
        assert [k for k in keys if not k.startswith("cat:")]  # the unclear one kept its hash key
    else:
        assert len(themes) == 3 and not any(k.startswith("cat:") for k in keys)


def test_report_identity_redacts_client_and_coach():
    from app.services.typesafe_client import redact_identity

    client = SimpleNamespace(first_name="Jahdia", last_name="Smith", instagram=None)
    rec = SimpleNamespace(attendees_json=[{"name": "Kai Louie-Badua"}, {"name": "Jahdia Smith"}])
    db = MagicMock()
    db.query.return_value.filter.return_value.first.side_effect = [client, rec]
    row = SimpleNamespace(org_id=uuid.uuid4(), fathom_call_record_id=uuid.uuid4())
    ident = oj.report_identity(db, row, uuid.uuid4())
    text = redact_identity("Summary: Kai acknowledged Jahdia's limited funds.", ident)
    assert "Kai" not in text and "Jahdia" not in text and "Coach acknowledged Client's" in text

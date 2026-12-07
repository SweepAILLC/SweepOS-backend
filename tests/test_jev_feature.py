"""Shared Jev feature kit: compliance gate, cache, never-raising ask, shadow rows, retention, report."""
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import httpx
import pytest

from app.core.config import settings
from app.services import jev_feature as jf
from app.services import typesafe_client as ts
from app.services.typesafe_client import JevAnswer, JevResult, JevUnavailableError

KIT = jf.JevFeature("demo", "demo-v1", "JEV_TESTIMONIAL_MODE", "demo_jev")
ORG = uuid.UUID("00000000-0000-0000-0000-0000000000aa")


@pytest.fixture
def approved(monkeypatch):
    monkeypatch.setattr(settings, "JEV_API_KEY", "k", raising=False)
    monkeypatch.setattr(settings, "JEV_PROCESSING_APPROVED", True, raising=False)
    monkeypatch.setattr(settings, "JEV_ORG_OPT_OUT", "", raising=False)
    monkeypatch.setattr(settings, "JEV_TESTIMONIAL_MODE", "on", raising=False)


# ---------------------------------------------------------------- compliance gate


def test_key_without_approval_sends_nothing(monkeypatch, approved):
    monkeypatch.setattr(settings, "JEV_PROCESSING_APPROVED", False, raising=False)
    assert KIT.mode() == "off"
    with patch.object(ts, "_post") as post, pytest.raises(JevUnavailableError, match="not approved"):
        ts.ask("state", {"q": ts.noul("x")}, org_id=ORG, feature="demo", question_set_version="v", identity=ts.Identity())
    post.assert_not_called()


def test_opted_out_org_sends_nothing(monkeypatch, approved):
    monkeypatch.setattr(settings, "JEV_ORG_OPT_OUT", f" other , {str(ORG).upper()} ", raising=False)
    assert ts.org_opted_out(ORG) and not ts.org_opted_out(uuid.uuid4())
    with patch.object(ts, "_post") as post, pytest.raises(JevUnavailableError, match="opted out"):
        ts.ask("state", {"q": ts.noul("x")}, org_id=ORG, feature="demo", question_set_version="v", identity=ts.Identity())
    post.assert_not_called()
    # The kit turns the refusal into "no answer", so the rule path decides.
    assert KIT.ask("state", {"q": ts.noul("x")}, org_id=ORG, identity=ts.Identity()) is None


def test_approved_org_reaches_the_api(approved):
    body = {"model": "jev-1.13.0", "usage": {"input_tokens": 5}, "answers": {"q": {"type": "noul", "noul": 0.9}}}
    with patch.object(ts, "_post", return_value=httpx.Response(200, json=body)) as post, patch(
        "app.services.llm_usage.record_llm_usage"
    ):
        answers = KIT.ask("state", {"q": ts.noul("x")}, org_id=ORG, identity=ts.Identity())
    post.assert_called_once()
    assert answers["q"]["value"] == pytest.approx(0.9)


# ---------------------------------------------------------------- cache + calls


def test_cache_is_keyed_by_state_and_version():
    row = SimpleNamespace(meta={"other": 1})
    h = KIT.state_hash("wins: $10k month")
    KIT.store(row, h, {"q": {"value": 1}})
    assert KIT.cached(row, h) == {"q": {"value": 1}} and row.meta["other"] == 1
    assert KIT.cached(row, KIT.state_hash("wins: $12k month")) is None
    assert jf.JevFeature("demo", "demo-v2", "X", "demo_jev").state_hash("wins: $10k month") != h


def test_ask_never_raises():
    with patch("app.services.typesafe_client.ask", side_effect=RuntimeError("boom")):
        assert KIT.ask("s", {}, org_id=ORG, identity=None) is None
    with patch("app.services.typesafe_client.ask", side_effect=JevUnavailableError("slot")):
        assert KIT.ask("s", {}, org_id=ORG, identity=None) is None
    ok = JevResult(answers={"q": JevAnswer("noul", 0.8, 0.6, {})}, model="jev-1.13.0", input_tokens=3)
    with patch("app.services.typesafe_client.ask", return_value=ok):
        assert KIT.ask("s", {}, org_id=ORG, identity=None)["q"]["confidence"] == 0.6


def test_shadow_row_holds_answers_not_state():
    db = MagicMock()
    KIT.record_shadow(db, org_id=ORG, subject_type="client", subject_id="c1",
                      jev_json={"answers": {"q": {"value": 0.9}}, "decision": True},
                      baseline_json={"rule_decision": False})
    row = db.add.call_args[0][0]
    assert row.feature == "demo" and row.question_set_version == "demo-v1" and row.subject_id == "c1"
    assert "state" not in row.jev_json


def test_shadow_write_failure_does_not_raise():
    db = MagicMock()
    db.add.side_effect = RuntimeError("db down")
    KIT.record_shadow(db, org_id=ORG, subject_type="client", subject_id="c1", jev_json={}, baseline_json={})


def test_identity_lists_names_and_handle():
    ident = jf.client_identity(SimpleNamespace(first_name="Ana", last_name="Rivera", instagram="@anar"))
    assert list(ident.client_names) == ["Ana Rivera", "Ana", "Rivera"] and "@anar" in list(ident.other_terms)


@pytest.mark.parametrize("ans,ok", [({"value": 1, "confidence": 0.6}, True), ({"value": 1, "confidence": 0.59}, False),
                                    ({"value": None, "confidence": 0.9}, False), (None, False)])
def test_confident(ans, ok):
    assert jf.confident(ans) is ok


# ---------------------------------------------------------------- retention + report


def test_purge_uses_retention_days(monkeypatch):
    monkeypatch.setattr(settings, "JEV_SHADOW_RETENTION_DAYS", 0, raising=False)
    db = MagicMock()
    assert jf.purge_shadow_rows(db) == 0
    db.query.assert_not_called()
    monkeypatch.setattr(settings, "JEV_SHADOW_RETENTION_DAYS", 90, raising=False)
    db.query.return_value.filter.return_value.delete.return_value = 4
    assert jf.purge_shadow_rows(db, now=datetime(2026, 12, 7, tzinfo=timezone.utc)) == 4
    db.commit.assert_called_once()


def _row(feature, jev, base, sid="s"):
    return SimpleNamespace(feature=feature, org_id=ORG, subject_id=sid, question_set_version="v1", jev_json=jev, llm_json=base)


def test_report_agreement_histogram_and_disagreements():
    rows = [
        _row("testimonial", {"answers": {"results": {"confidence": 0.95}}, "decision": True}, {"rule_decision": True}),
        _row("testimonial", {"answers": {"results": {"confidence": 0.65}}, "decision": False}, {"rule_decision": True}, "s2"),
        _row("testimonial", {"answers": {"results": {"confidence": 0.3}}, "decision": None}, {"rule_decision": False}),
        _row("lead_score", {"answers": {"intent": {"confidence": 1.0}}}, {"deterministic_score": 40}),
    ]
    r = jf.shadow_report(rows)
    t = r["testimonial"]
    assert t["rows"] == 3 and t["compared"] == 2 and t["agreement_pct"] == 50.0 and t["jev_undecided"] == 1
    assert t["confidence_histogram"]["results"] == {"0.3": 1, "0.6": 1, "0.9": 1}
    assert t["disagreements"] == [{"org_id": str(ORG), "subject_id": "s2", "jev": False, "baseline": True}]
    assert r["lead_score"]["agreement_pct"] is None and r["lead_score"]["confidence_histogram"]["intent"] == {"0.9": 1}

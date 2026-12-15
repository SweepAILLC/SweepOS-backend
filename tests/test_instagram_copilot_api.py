"""DM copilot API: org scoping, cached read vs refresh, failure responses, checklist ticks,
suggestion variants, playbook read/edit/rebuild permissions, and pitch_ready on the list."""
import time
import uuid
from types import SimpleNamespace

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from app.api import instagram_copilot as C
from app.api import instagram_inbox as I
from app.api.deps import get_current_user, get_db, require_admin_or_owner
from app.services import dm_copilot_thread as T
from tests.test_dm_copilot_thread import _raw, llm  # noqa: F401  (fixture)
from tests.test_instagram_dm_ingest import IG, _encryption_key, _msg, _org, db, pg  # noqa: F401  (fixtures)

LEAD = "990000000000401"
BASE = "/instagram-dm/inbox"


def _client(db, org_id, *, admin=True):
    app = FastAPI()
    app.include_router(I.router, prefix=BASE)
    app.include_router(C.router, prefix=BASE)
    user = SimpleNamespace(org_id=org_id, selected_org_id=org_id, id=uuid.uuid4())
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user

    def admin_only():
        if not admin:
            raise HTTPException(status_code=403, detail="Admin or owner access required.")
        return user

    app.dependency_overrides[require_admin_or_owner] = admin_only
    return TestClient(app)


def _now_ms(minutes_ago: float = 0) -> int:
    return int((time.time() - minutes_ago * 60) * 1000)


def _thread_id(db, org):
    from app.models.instagram_conversation import InstagramConversation
    from app.services.instagram_dm_ingest import ingest_messaging_event as ingest

    ingest(db, org.id, IG, _msg("c1", "want to drop 10kg before my wedding", sender=LEAD, ts=_now_ms(60)))
    ingest(db, org.id, IG, _msg("c2", "congrats! when's the day?", sender=IG, recipient=LEAD, ts=_now_ms(50),
                                is_echo=True))
    return str(db.query(InstagramConversation).filter(InstagramConversation.org_id == org.id).one().id)


@pg
def test_get_is_instant_and_refresh_runs_the_model(db, llm):
    org = _org(db)
    tid = _thread_id(db, org)
    c = _client(db, org.id)
    first = c.get(f"{BASE}/threads/{tid}/copilot").json()
    assert first["stale"] and not first["has_analysis"] and first["summary"] == [] and llm["calls"] == []

    llm["reply"] = _raw()
    r = c.post(f"{BASE}/threads/{tid}/copilot/refresh")
    assert r.status_code == 200
    body = r.json()
    assert not body["stale"] and body["has_analysis"] and body["error"] is None
    assert body["summary"][0] == "Bride-to-be, wants 10kg off by June"
    assert [s["key"] for s in body["stages"]] == ["unaware", "problem", "solution", "product"]
    assert body["stages"][0]["items"][0]["met"] and body["stages"][0]["items"][0]["evidence_message_id"]
    assert body["suggestions"][0]["intent"] == "tried"
    assert not body["has_playbook"] and body["learning_voice"]
    assert len(llm["calls"]) == 1

    again = c.post(f"{BASE}/threads/{tid}/copilot/refresh").json()
    assert again["summary"] == body["summary"] and len(llm["calls"]) == 1  # unchanged thread: no call
    assert c.get(f"{BASE}/threads/{tid}/copilot").json()["summary"] == body["summary"]


@pg
def test_refresh_failures_return_the_stored_analysis_with_an_error(db, llm, monkeypatch):
    from app.services.instagram_dm_ingest import ingest_messaging_event as ingest

    org = _org(db)
    tid = _thread_id(db, org)
    c = _client(db, org.id)
    llm["reply"] = _raw()
    c.post(f"{BASE}/threads/{tid}/copilot/refresh")
    ingest(db, org.id, IG, _msg("c3", "june", sender=LEAD, ts=_now_ms(0)))

    llm["error"] = RuntimeError("timeout")
    r = c.post(f"{BASE}/threads/{tid}/copilot/refresh").json()
    assert r["error"] == "unavailable" and r["stale"] and r["summary"][0].startswith("Bride")

    llm["error"] = None
    monkeypatch.setattr(T, "_try_lock", lambda cid: False)
    busy = c.post(f"{BASE}/threads/{tid}/copilot/refresh").json()
    assert busy["error"] == "busy" and busy["summary"]


@pg
def test_another_org_gets_404_on_every_thread_endpoint(db, llm):
    org = _org(db)
    other = _org(db, ig_account="17841400000000996")
    tid = _thread_id(db, org)
    c = _client(db, other.id)
    assert c.get(f"{BASE}/threads/{tid}/copilot").status_code == 404
    assert c.post(f"{BASE}/threads/{tid}/copilot/refresh").status_code == 404
    assert c.put(f"{BASE}/threads/{tid}/copilot/items/unaware:0", json={"met": True}).status_code == 404
    assert c.post(f"{BASE}/threads/{tid}/copilot/suggestions", json={"text": "hi"}).status_code == 404
    assert llm["calls"] == []


@pg
def test_ticks_update_the_checklist_and_the_thread_list(db, llm):
    org = _org(db)
    tid = _thread_id(db, org)
    c = _client(db, org.id)
    llm["reply"] = _raw()
    c.post(f"{BASE}/threads/{tid}/copilot/refresh")
    for st in ("unaware", "problem", "solution", "product"):
        for i in range(2):
            r = c.put(f"{BASE}/threads/{tid}/copilot/items/{st}:{i}", json={"met": True})
    body = r.json()
    assert body["pitch_ready"] and all(s["met"] for s in body["stages"])
    assert body["stages"][3]["items"][1]["source"] == "rep"
    assert c.get(f"{BASE}/threads").json()["items"][0]["pitch_ready"] is True

    cleared = c.put(f"{BASE}/threads/{tid}/copilot/items/product:1", json={"met": None}).json()
    assert not cleared["pitch_ready"] and cleared["stages"][3]["items"][1]["source"] == "ai"
    assert c.get(f"{BASE}/threads").json()["items"][0]["pitch_ready"] is False
    assert c.put(f"{BASE}/threads/{tid}/copilot/items/bogus:1", json={"met": True}).status_code == 422
    assert c.put(f"{BASE}/threads/{tid}/copilot/items/{'x' * 40}", json={"met": True}).status_code == 422


@pg
def test_lead_toggle_off_and_closed_leads_spend_no_tokens(db, llm):
    from app.services.instagram_dm_ingest import ingest_messaging_event as ingest

    org = _org(db)
    tid = _thread_id(db, org)
    c = _client(db, org.id)
    llm["reply"] = _raw()
    c.post(f"{BASE}/threads/{tid}/copilot/refresh")
    for st in ("unaware", "problem", "solution", "product"):
        for i in range(2):
            c.put(f"{BASE}/threads/{tid}/copilot/items/{st}:{i}", json={"met": True})
    assert c.get(f"{BASE}/threads").json()["items"][0]["pitch_ready"] is True
    calls = len(llm["calls"])

    # Lead toggle off: stored summary stays readable, but nothing runs and nothing is offered.
    assert c.put(f"{BASE}/threads/{tid}/lead", json={"is_lead": False}).status_code == 200
    ingest(db, org.id, IG, _msg("c3", "june 12", sender=LEAD, ts=_now_ms(0)))
    got = c.get(f"{BASE}/threads/{tid}/copilot").json()
    assert got["paused"] == "not_lead" and not got["stale"] and got["suggestions"] == []
    assert not got["pitch_ready"] and got["summary"][0].startswith("Bride")
    forced = c.post(f"{BASE}/threads/{tid}/copilot/refresh?force=true").json()
    assert forced["paused"] == "not_lead" and forced["error"] is None
    assert c.post(f"{BASE}/threads/{tid}/copilot/suggestions", json={"text": "hi"}).status_code == 409
    assert c.get(f"{BASE}/threads?filter=not_leads").json()["items"][0]["pitch_ready"] is False
    assert len(llm["calls"]) == calls

    # Back on: the new message makes it stale again and a refresh runs the model.
    c.put(f"{BASE}/threads/{tid}/lead", json={"is_lead": True})
    back = c.get(f"{BASE}/threads/{tid}/copilot").json()
    assert back["paused"] is None and back["stale"]
    c.post(f"{BASE}/threads/{tid}/copilot/refresh")
    assert len(llm["calls"]) == calls + 1

    # Closed stage: paused the same way.
    assert c.put(f"{BASE}/threads/{tid}/stage", json={"stage": "closed"}).status_code == 200
    ingest(db, org.id, IG, _msg("c4", "paid!", sender=LEAD, ts=_now_ms(0)))
    closed = c.post(f"{BASE}/threads/{tid}/copilot/refresh?force=true").json()
    assert closed["paused"] == "closed" and not closed["stale"] and closed["suggestions"] == []
    assert c.post(f"{BASE}/threads/{tid}/copilot/suggestions", json={"text": "hi"}).status_code == 409
    assert c.get(f"{BASE}/threads").json()["items"][0]["pitch_ready"] is False
    assert len(llm["calls"]) == calls + 1

    # Moved back to an open stage: runs again.
    c.put(f"{BASE}/threads/{tid}/stage", json={"stage": "booked"})
    assert c.get(f"{BASE}/threads/{tid}/copilot").json()["paused"] is None


@pg
def test_variants_endpoint(db, llm, monkeypatch):
    from app.services import llm_client

    org = _org(db)
    tid = _thread_id(db, org)
    c = _client(db, org.id)
    llm["reply"] = {"suggestions": [{"text": "when's the wedding?", "intent": "rapport", "confidence": 0.9}]}
    r = c.post(f"{BASE}/threads/{tid}/copilot/suggestions", json={"text": "when is it?", "intent": "rapport"})
    assert r.status_code == 200 and r.json()["suggestions"][0]["text"] == "when's the wedding?"
    assert c.post(f"{BASE}/threads/{tid}/copilot/suggestions", json={"text": ""}).status_code == 422
    assert c.post(f"{BASE}/threads/{tid}/copilot/suggestions", json={"text": "x" * 700}).status_code == 422
    assert c.post(f"{BASE}/threads/{tid}/copilot/suggestions", json={"text": "   "}).status_code == 422
    monkeypatch.setattr(llm_client, "llm_available", lambda: False)
    assert c.post(f"{BASE}/threads/{tid}/copilot/suggestions", json={"text": "hi"}).status_code == 503


@pg
def test_playbook_read_edit_and_rebuild_permissions(db, llm):
    org = _org(db)
    member = _client(db, org.id, admin=False)
    pb = member.get(f"{BASE}/copilot/playbook").json()
    assert not pb["built"] and pb["source"] == "default" and pb["can_edit"] is False
    assert pb["playbook"]["stage_criteria"]["unaware"]

    assert member.put(f"{BASE}/copilot/playbook", json={"overrides": {}}).status_code == 403
    assert member.post(f"{BASE}/copilot/playbook/rebuild").status_code == 403

    admin = _client(db, org.id)
    r = admin.put(f"{BASE}/copilot/playbook", json={"overrides": {
        "offer": {"name": "Lean 90", "call_name": "game plan call"},
        "stage_criteria": {"problem": ["Names the pain"]},
        "evil": {"x": 1},
    }})
    assert r.status_code == 200
    body = r.json()
    assert body["overrides"] == {"offer": {"name": "Lean 90", "call_name": "game plan call"},
                                 "stage_criteria": {"problem": ["Names the pain"]}}
    assert body["playbook"]["offer"]["name"] == "Lean 90"
    assert body["playbook"]["stage_criteria"]["problem"] == ["Names the pain"]
    assert not body["built"]  # overrides alone do not count as a built playbook

    rb = admin.post(f"{BASE}/copilot/playbook/rebuild")
    assert rb.status_code == 202 and rb.json() == {"queued": True}
    assert llm["queued"][-1] == (str(org.id), True)

    # The thread call uses the coach's edits even before a build exists.
    tid = _thread_id(db, org)
    admin.post(f"{BASE}/threads/{tid}/copilot/refresh")
    assert '"name":"Lean 90"' in llm["calls"][-1]["system"]


@pg
def test_playbook_is_per_org(db, llm):
    org = _org(db)
    other = _org(db, ig_account="17841400000000995")
    _client(db, org.id).put(f"{BASE}/copilot/playbook", json={"overrides": {"offer": {"name": "Mine"}}})
    assert _client(db, other.id).get(f"{BASE}/copilot/playbook").json()["overrides"] == {}


def test_voice_sample_count_handles_missing_data():
    assert C._voice_samples(None) == 0
    assert C._voice_samples(SimpleNamespace(playbook={"voice": {"stats": {"sample_count": 7}}})) == 7
    assert C._voice_samples(SimpleNamespace(playbook={"voice": "bad"})) == 0


def test_routes_are_registered_on_the_app():
    from app.main import app

    paths = {r.path for r in app.routes}
    assert f"{BASE}/threads/{{thread_id}}/copilot" in paths
    assert f"{BASE}/copilot/playbook" in paths
    assert f"{BASE}/copilot/playbook/rebuild" in paths


@pg
def test_daily_allowance_caps_model_calls_per_org(db, llm, monkeypatch):
    from app.core.config import settings
    from app.services.instagram_dm_ingest import ingest_messaging_event as ingest

    monkeypatch.setattr(settings, "DM_COPILOT_MAX_CALLS_PER_DAY_PER_ORG", 1)
    org = _org(db)
    tid = _thread_id(db, org)
    c = _client(db, org.id)
    llm["reply"] = _raw()
    assert c.post(f"{BASE}/threads/{tid}/copilot/refresh").json()["error"] is None
    ingest(db, org.id, IG, _msg("c3", "june", sender=LEAD, ts=_now_ms(0)))
    capped = c.post(f"{BASE}/threads/{tid}/copilot/refresh").json()
    assert capped["error"] == "limit" and capped["summary"] and capped["stale"]
    r = c.post(f"{BASE}/threads/{tid}/copilot/suggestions", json={"text": "hi"})
    assert r.status_code == 429 and "Daily" in r.json()["detail"]
    assert len(llm["calls"]) == 1
    # The lock is released when the cap stops a read, so the next allowed read is not "busy".
    monkeypatch.setattr(settings, "DM_COPILOT_MAX_CALLS_PER_DAY_PER_ORG", 0)
    assert c.post(f"{BASE}/threads/{tid}/copilot/refresh").json()["error"] is None
    assert len(llm["calls"]) == 2


@pg
def test_variants_and_refresh_are_rate_limited_per_user(db, llm):
    org = _org(db)
    tid = _thread_id(db, org)
    c = _client(db, org.id)
    llm["reply"] = {"suggestions": [{"text": "when's the wedding?", "intent": "rapport", "confidence": 0.9}]}
    codes = [c.post(f"{BASE}/threads/{tid}/copilot/suggestions", json={"text": "when?"}).status_code for _ in range(11)]
    assert codes[:10] == [200] * 10 and codes[10] == 429
    llm["reply"] = _raw()
    codes = [c.post(f"{BASE}/threads/{tid}/copilot/refresh").status_code for _ in range(31)]
    assert codes[:30] == [200] * 30 and codes[30] == 429
    # Another user in the same org has their own allowance.
    assert _client(db, org.id).post(f"{BASE}/threads/{tid}/copilot/refresh").status_code == 200


def test_playbook_build_is_queued_once_per_window(monkeypatch):
    from app import long_jobs

    queued = []
    monkeypatch.setattr(long_jobs, "schedule_background_work", lambda fn, bt, *a: queued.append(a))
    monkeypatch.setattr(T.playbooks, "get_row", lambda db, org_id: None)
    org_id = uuid.uuid4()
    for _ in range(5):
        pb, built = T.org_playbook(None, org_id)
        assert not built and pb
    assert queued == [(str(org_id),)]

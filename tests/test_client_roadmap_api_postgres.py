"""Client roadmap API end to end against a real Postgres (migrated to head).

Runs when TEST_POSTGRES_URL is set, e.g.
    TEST_POSTGRES_URL=$DATABASE_URL pytest tests/test_client_roadmap_api_postgres.py
Everything runs in one outer transaction that is rolled back.
"""
import os
import uuid
from datetime import date, timedelta

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


@pytest.fixture()
def db():
    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    # autoflush off like app/db/session.py, so tests catch rows that are queued but not yet written.
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    try:
        yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


@pytest.fixture()
def world(db):
    from app.models.organization import Organization
    from app.models.user import User

    def org(tier):
        o = Organization(id=uuid.uuid4(), name=f"rm-test-{uuid.uuid4().hex[:6]}", consulting_tier=tier)
        db.add(o)
        db.flush()
        u = User(id=uuid.uuid4(), org_id=o.id, email=f"{uuid.uuid4().hex[:8]}@example.test")
        db.add(u)
        db.flush()
        return o, u

    a, ua = org("consulting")
    # Legacy tier value from before migration 125: must still count as consulting.
    b, ub = org("core_consulting")
    n, un = org(None)
    return {"a": (a, ua), "b": (b, ub), "none": (n, un)}


def _app(db, user):
    from app.api import client_roadmap as api
    from app.api.deps import get_current_user, require_admin
    from app.db.session import get_db

    app = FastAPI()
    app.include_router(api.portal_router, prefix="/portal")
    app.include_router(api.admin_router, prefix="/admin")
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    app.dependency_overrides[require_admin] = lambda: user
    return TestClient(app)


# Months follow the calendar; starting on the 1st keeps every month whole.
START = date.today().replace(day=1)


def _months_ago(n: int) -> date:
    """The 1st of the month ``n`` months before this one."""
    from app.services import client_roadmap as rm

    return rm.add_months(date.today().replace(day=1), -n)


@pytest.fixture()
def mid_month(monkeypatch):
    """Today is the 15th, for tests that need past days in this month: on the 1st there are none."""
    from app.services import client_roadmap_view as view

    monkeypatch.setattr(view, "org_today", lambda db, org_id: START.replace(day=15))


def _build(db, world, publish=True):
    org, user = world["a"]
    coach = _app(db, user)
    base = f"/admin/organizations/{org.id}/roadmap"
    r = coach.put(
        base,
        json={
            "start_date": START.isoformat(),
            "baseline_monthly_revenue_cents": 4_000_000,
            "target_monthly_revenue_cents": 10_000_000,
            "aov_cents": 400_000,
            "rates": {"closePct": 25, "showPct": 70, "bookCallPct": 50},
        },
    )
    assert r.status_code == 200, r.text
    r = coach.post(f"{base}/apply-template", json={"template_key": "sweep_scaling_flow_v1"})
    assert r.status_code == 200, r.text
    if publish:
        assert coach.post(f"{base}/publish").json()["status"] == "published"
    return org, user, coach, base


def test_coach_builds_and_client_sees_roadmap(db, world):
    org, user, coach, base = _build(db, world)
    client = _app(db, user)
    v = client.get("/portal/roadmap").json()
    assert v["roadmap"]["status"] == "published"
    assert [m["phase_name"] for m in v["months"]][:2] == ["Foundation", "Demand"]
    assert v["months"][-1]["revenue_goal_cents"] == 10_000_000
    assert v["months"][0]["state"] == "current"
    assert v["week"]["tasks"], "current week has template tasks"
    assert v["week"]["targets"]["closes"] is not None
    assert v["header"]["required_inputs"]["new_clients"] == 25.0
    # Legacy funnel-specific rate keys are stored under the generic chain.
    assert v["roadmap"]["rates"] == {"closePct": 25.0, "showPct": 70.0, "leadToBookPct": 50.0}
    # 25 closes / 25% close = 100 qualified = 100 taken / 70% show / 50% book.
    assert v["header"]["required_inputs"]["leads"] == round(100 / 0.7 / 0.5, 1)
    assert set(v["week"]["actuals"]) >= {"leads", "qualified", "calls_booked", "calls_taken", "closes", "revenue_cents"}
    assert v["pacing"]["status"] in {"ahead", "on_track", "behind"}
    # SOP links resolve to titles
    linked = [t for w in [v["week"]] for t in w["tasks"] if t["resource_doc_id"]]
    for t in linked:
        assert t["resource"] is None or t["resource"]["title"]


def test_draft_is_hidden_from_client(db, world):
    org, user, coach, base = _build(db, world, publish=False)
    client = _app(db, user)
    assert client.get("/portal/roadmap").json() == {"roadmap": None}
    wk = coach.get(base).json()["week"]
    assert client.patch(f"/portal/roadmap/weeks/{wk['week_start']}", json={"client_note": "x"}).status_code == 404


def test_other_org_cannot_read_or_touch(db, world):
    org, user, coach, base = _build(db, world)
    task_id = coach.get(base).json()["week"]["tasks"][0]["id"]
    _, ub = world["b"]
    other = _app(db, ub)
    assert other.get("/portal/roadmap").json() == {"roadmap": None}
    assert other.patch(f"/portal/roadmap/tasks/{task_id}", json={"completed": True}).status_code == 404


def test_non_consulting_org_is_blocked(db, world):
    _, un = world["none"]
    assert _app(db, un).get("/portal/roadmap").status_code == 403


def test_client_task_permissions(db, world):
    org, user, coach, base = _build(db, world)
    client = _app(db, user)
    wk = client.get("/portal/roadmap").json()["week"]
    coach_task = wk["tasks"][0]["id"]

    # tick a coach task: allowed; edit it: forbidden; delete it: forbidden
    assert client.patch(f"/portal/roadmap/tasks/{coach_task}", json={"completed": True}).status_code == 200
    assert client.patch(f"/portal/roadmap/tasks/{coach_task}", json={"title": "hack"}).status_code == 403
    assert client.delete(f"/portal/roadmap/tasks/{coach_task}").status_code == 403

    # own task: create, edit, delete
    r = client.post("/portal/roadmap/tasks", json={"week_start": wk["week_start"], "title": "My task"})
    assert r.status_code == 201
    mine = r.json()["id"]
    assert client.patch(f"/portal/roadmap/tasks/{mine}", json={"title": "Renamed"}).status_code == 200
    v = client.get("/portal/roadmap").json()["week"]
    assert any(t["id"] == mine and t["source"] == "client" and t["title"] == "Renamed" for t in v["tasks"])
    assert any(t["id"] == coach_task and t["completed"] for t in v["tasks"])
    assert v["progress"]["tasks_done"] >= 1
    assert client.delete(f"/portal/roadmap/tasks/{mine}").status_code == 204

    # bad week
    assert client.post("/portal/roadmap/tasks", json={"week_start": "2001-01-01", "title": "x"}).status_code == 422


def test_client_cannot_send_coach_fields(db, world):
    org, user, coach, base = _build(db, world)
    client = _app(db, user)
    wk = client.get("/portal/roadmap").json()["week"]["week_start"]
    assert client.patch(f"/portal/roadmap/weeks/{wk}", json={"focus": "x"}).status_code == 422
    r = client.patch(f"/portal/roadmap/weeks/{wk}", json={"client_note": "Felt good", "completed": True})
    assert r.status_code == 200
    v = client.get("/portal/roadmap").json()["week"]
    assert v["client_note"] == "Felt good" and v["completed"]


def test_goal_done_toggle(db, world):
    org, user, coach, base = _build(db, world)
    client = _app(db, user)
    goal = client.get("/portal/roadmap").json()["months"][0]["intangible_goals"][0]
    assert client.patch(f"/portal/roadmap/months/1/goals/{goal['id']}", json={"done": True}).status_code == 200
    assert client.get("/portal/roadmap").json()["months"][0]["intangible_goals"][0]["done"] is True
    assert client.patch("/portal/roadmap/months/1/goals/nope", json={"done": True}).status_code == 404


def test_reapplying_template_keeps_client_tasks(db, world):
    org, user, coach, base = _build(db, world)
    client = _app(db, user)
    wk = client.get("/portal/roadmap").json()["week"]["week_start"]
    client.post("/portal/roadmap/tasks", json={"week_start": wk, "title": "Keep me"})
    coach.post(f"{base}/apply-template", json={"template_key": "sweep_scaling_flow_v1"})
    titles = [t["title"] for t in client.get("/portal/roadmap").json()["week"]["tasks"]]
    assert "Keep me" in titles


def test_coach_task_doc_validation_and_overrides(db, world):
    org, user, coach, base = _build(db, world)
    wk = coach.get(base).json()["week"]["week_start"]
    bad = coach.post(f"{base}/tasks", json={"week_start": wk, "title": "x", "resource_doc_id": "not-a-doc"})
    assert bad.status_code == 422
    ok = coach.post(f"{base}/tasks", json={"week_start": wk, "title": "ICP", "resource_doc_id": "defining-your-icp"})
    assert ok.status_code == 201
    before = coach.get(base).json()["week"]["targets"]["calls_booked"]
    # Weekly targets always follow the month goal: old clients may still send overrides, they're ignored.
    assert coach.put(f"{base}/weeks/{wk}", json={"target_overrides": {"calls_booked": 12}}).status_code == 200
    w = coach.get(base).json()["week"]
    assert w["targets"]["calls_booked"] == before and w["target_overrides"] == {}
    assert coach.put(f"{base}/weeks/{wk}", json={"target_overrides": {"bogus": 1}}).status_code == 422
    assert coach.put(f"{base}/months/2", json={"revenue_goal_cents": 1, "rate_overrides": {"closePct": 30}}).status_code == 200
    m2 = coach.get(base).json()["months"][1]
    # An upcoming month runs at the one monthly goal; a per-month goal doesn't stick.
    assert m2["revenue_goal_cents"] == 10_000_000 and m2["rate_overrides"] == {"closePct": 30.0}


def test_pacing_reads_kpi_cash(db, world, monkeypatch):
    from app.api import client_roadmap as api_mod
    from app.models.org_kpi_daily_entry import OrgKpiDailyEntry
    from app.services import client_roadmap_view as view_mod

    # Pin "today" 21 days into the month so the planned-to-date amount doesn't
    # depend on the calendar day the suite runs.
    pinned = START + timedelta(days=20)
    monkeypatch.setattr(view_mod, "org_today", lambda db, org_id: pinned)
    monkeypatch.setattr(api_mod, "org_today", lambda db, org_id: pinned)
    org, user, coach, base = _build(db, world)
    # Goal is $100k every month; ~$70k is planned 21 days in, so $90k is ahead.
    db.add(OrgKpiDailyEntry(org_id=org.id, entry_date=START + timedelta(days=3), cash_collected=90_000, calls_booked=6))
    db.flush()
    v = coach.get(base).json()
    assert v["pacing"]["actual_to_date_cents"] == 9_000_000
    assert v["pacing"]["basis"] == "cash_collected"
    assert v["pacing"]["status"] == "ahead"
    assert v["header"]["current_monthly_revenue_cents"] == 9_000_000


def test_actuals_do_not_double_count_per_host_rows(db, world, mid_month):
    """Calendar sync writes org totals to the org row and per-host counts to each
    closer's row; the roadmap must fold them, not sum them."""
    from app.models.org_kpi_daily_entry import OrgKpiDailyEntry

    org, user, coach, base = _build(db, world)
    day = START + timedelta(days=1)
    db.add(OrgKpiDailyEntry(org_id=org.id, entry_date=day, cash_collected=1_000, calls_booked=4, calls_taken=3, closes=1, offers_made=1))
    # Same calls again on the closer's row, plus the setter EOD activity that row logged.
    db.add(OrgKpiDailyEntry(org_id=org.id, entry_date=day, rep_user_id=user.id, calls_booked=4, calls_taken=3, closes=1, offers_made=2, new_conversations=5))
    db.flush()
    v = coach.get(f"{base}?week={day.isoformat()}").json()
    a = v["week"]["actuals"]
    assert a["calls_booked"] == 4
    assert a["calls_taken"] == 3
    assert a["closes"] == 1
    assert a["qualified"] == 3  # offers: org row + setter EOD
    assert a["leads"] == 5
    assert v["pacing"]["actual_to_date_cents"] == 100_000


def test_month_to_date_builds_week_by_week_and_resets_each_month(db, world, mid_month):
    from app.models.org_kpi_daily_entry import OrgKpiDailyEntry

    org, user, coach, base = _build(db, world)
    weeks = coach.get(base).json()["weeks"]
    m1 = [w for w in weeks if w["month_index"] == 1]
    m2_first = next(w for w in weeks if w["month_index"] == 2)
    # One booked call in each of month 1's first two weeks (both are in the past; week 1 can
    # start on the Monday before the program does).
    for w in m1[:2]:
        db.add(OrgKpiDailyEntry(org_id=org.id, entry_date=max(date.fromisoformat(w["week_start"]), START), calls_booked=1))
    db.flush()

    def mtd(week_start):
        return coach.get(f"{base}?week={week_start}").json()["week"]["month_to_date"]

    first, second = mtd(m1[0]["week_start"]), mtd(m1[1]["week_start"])
    assert first["actuals"]["calls_booked"] == 1
    assert second["actuals"]["calls_booked"] == 2  # grows week by week
    assert first["month_targets"] == second["month_targets"]  # same monthly cap all month
    assert first["weeks_in_month"] == len(m1)
    assert second["targets_to_date"]["calls_booked"] > first["targets_to_date"]["calls_booked"]
    last = mtd(m1[-1]["week_start"])
    assert last["targets_to_date"] == last["month_targets"]
    assert mtd(m2_first["week_start"])["actuals"]["calls_booked"] == 0  # new month starts over


def test_duration_change_syncs_months(db, world):
    org, user, coach, base = _build(db, world)
    assert len(coach.put(base, json={"duration_months": 3}).json()["months"]) == 3
    assert len(coach.put(base, json={"duration_months": 4}).json()["months"]) == 4


def test_end_date_sets_program_dates_and_allows_partial_months(db, world):
    from app.services import client_roadmap as rm

    org, user, coach, base = _build(db, world)
    db.refresh(org)
    assert org.program_start_date == START
    assert org.program_end_date == rm.roadmap_end(START, 6)  # default 6 months

    # Extend by three weeks (e.g. a pause): a seventh, partial month appears.
    new_end = rm.roadmap_end(START, 6) + timedelta(days=21)
    v = coach.put(base, json={"end_date": new_end.isoformat()}).json()
    db.refresh(org)
    assert org.program_end_date == new_end
    assert v["roadmap"]["end_date"] == new_end.isoformat()
    assert v["roadmap"]["duration_months"] == 7
    assert v["months"][-1]["end"] == new_end.isoformat()
    assert v["weeks"][-1]["week_start"] <= new_end.isoformat() <= v["weeks"][-1]["week_end"]

    assert coach.put(base, json={"end_date": (START - timedelta(days=1)).isoformat()}).status_code == 422


def test_client_card_dates_drive_the_roadmap(db, world):
    from app.services import client_roadmap as rm
    from app.services.client_roadmap_view import sync_roadmap_to_program

    org, user, coach, base = _build(db, world)
    # Coach shortens the program on the client card (admin org update).
    org.program_end_date = rm.roadmap_end(START, 3) - timedelta(days=10)
    sync_roadmap_to_program(db, org)
    db.flush()
    v = coach.get(base).json()
    assert v["roadmap"]["end_date"] == org.program_end_date.isoformat()
    assert len(v["months"]) == 3
    assert v["months"][-1]["end"] == org.program_end_date.isoformat()


def test_changing_goal_rescales_only_current_and_future_months(db, world, mid_month):
    org, user = world["a"]
    coach = _app(db, user)
    base = f"/admin/organizations/{org.id}/roadmap"
    start = _months_ago(2)  # months 1-2 are over
    v = coach.put(base, json={"start_date": start.isoformat(), "baseline_monthly_revenue_cents": 1_000_000, "target_monthly_revenue_cents": 3_000_000}).json()
    # Created with starting content, no template step needed.
    assert v["months"][0]["phase_name"] and v["months"][0]["phase_name"] != "Month 1"
    # One goal, every month.
    assert [m["revenue_goal_cents"] for m in v["months"]] == [3_000_000] * len(v["months"])
    past = [m["revenue_goal_cents"] for m in v["months"][:2]]
    wk_before = v["week"]["targets"]["revenue_cents"]
    v = coach.put(base, json={"target_monthly_revenue_cents": 5_000_000}).json()
    goals = [m["revenue_goal_cents"] for m in v["months"]]
    assert goals[:2] == past
    assert goals[2:] == [5_000_000] * (len(goals) - 2)
    # The current week's targets follow the new goal.
    assert v["week"]["targets"]["revenue_cents"] > wk_before
    # The baseline is just the starting point; it doesn't move the goals.
    v = coach.put(base, json={"baseline_monthly_revenue_cents": 2_500_000}).json()
    assert [m["revenue_goal_cents"] for m in v["months"]] == goals


def test_months_report_cash_collected(db, world):
    from app.models.org_kpi_daily_entry import OrgKpiDailyEntry

    org, user = world["a"]
    coach = _app(db, user)
    base = f"/admin/organizations/{org.id}/roadmap"
    start = _months_ago(1)  # month 1 is over, month 2 in progress
    coach.put(base, json={"start_date": start.isoformat(), "target_monthly_revenue_cents": 3_000_000})
    for d, cash in ((start, 1000), (start + timedelta(days=10), 500), (date.today(), 250)):
        db.add(OrgKpiDailyEntry(org_id=org.id, entry_date=d, cash_collected=cash))
    db.flush()
    months = coach.get(base).json()["months"]
    assert months[0]["state"] == "completed" and months[0]["cash_collected_cents"] == 150_000
    assert months[1]["cash_collected_cents"] == 25_000
    assert all(m["cash_collected_cents"] is None for m in months[2:])


def test_month_without_a_row_runs_at_the_goal(db, world):
    from app.models.client_roadmap import ClientRoadmapMonth

    org, user = world["a"]
    coach = _app(db, user)
    base = f"/admin/organizations/{org.id}/roadmap"
    coach.put(base, json={"start_date": START.isoformat(), "target_monthly_revenue_cents": 2_000_000})
    # The program end moved out a month on the client card without a re-sync.
    org.program_end_date = org.program_end_date + timedelta(days=31)
    db.flush()
    n_rows = db.query(ClientRoadmapMonth).filter(ClientRoadmapMonth.org_id == org.id).count()
    months = coach.get(base).json()["months"]
    assert len(months) == n_rows + 1
    assert months[-1]["revenue_goal_cents"] == 2_000_000


def test_paid_leads_by_day_matches_full_funnel_scan(db, world):
    """The narrow paid-leads query must count exactly what the full funnel scan does,
    including opt-ins dated before their row (GHL import) and abandoned forms."""
    from datetime import datetime, timezone

    from app.models.client import Client
    from app.services.kpi_integration_sync import collect_funnel_facts, paid_leads_by_day

    org, _ = world["a"]
    org.timezone = "UTC"  # expected days below are UTC dates
    ws, we = date(2026, 3, 1), date(2026, 3, 31)

    def utc(*a):
        return datetime(*a, tzinfo=timezone.utc)

    def add(channel, created, opted=None, pending=False):
        db.add(
            Client(
                id=uuid.uuid4(),
                org_id=org.id,
                email=f"{uuid.uuid4().hex[:8]}@example.test",
                source_channel=channel,
                created_at=created,
                opted_in_at=opted,
                meta={"prospect": {"opt_in_pending": True}} if pending else {},
            )
        )

    add("paid", datetime(2026, 3, 5, 12))  # created in window
    add("paid", datetime(2026, 3, 31, 23, 59))  # last minute of the window
    add("paid", datetime(2026, 2, 1), utc(2026, 3, 10, 9))  # tagged paid later, opted in during window
    add("paid", datetime(2026, 4, 2), utc(2026, 3, 12))  # imported after, opt-in dated in window
    add("paid", datetime(2026, 3, 6), utc(2026, 4, 3))  # row in window, opt-in after it
    add("paid", datetime(2026, 3, 7), pending=True)  # abandoned form
    add("organic", datetime(2026, 3, 8))
    add("paid", datetime(2026, 2, 27))  # before window
    db.flush()

    expected: dict = {}
    for ts in collect_funnel_facts(db, org.id, ws, we, "paid", None).opt_ins.values():
        expected[ts.date()] = expected.get(ts.date(), 0) + 1
    got = paid_leads_by_day(db, org.id, ws, we)
    assert got == expected
    assert sum(got.values()) == 4


def test_content_model_turns_new_clients_into_posts_and_views(db, world):
    from datetime import datetime as _dt

    from app.models.instagram_media import InstagramMedia
    from app.models.instagram_story import InstagramStory
    from app.services import content_attribution as ca

    ca._rate_cache.clear()
    org, user, coach, base = _build(db, world)
    # No posts or stories at all: no content rates and no expected numbers, even generic ones.
    v = coach.get(base).json()
    cm = v["header"]["content_model"]
    assert cm["available"] == {"posts": False, "stories": False}
    assert cm["sources"] == {
        "organicPct": "starter", "postsPerClient": "no_data", "viewsPerClient": "no_data", "storiesPerClient": "no_data"
    }
    req = v["header"]["required_inputs"]
    assert req["posts"] is None and req["views"] is None and req["stories"] is None
    assert v["week"]["targets"]["posts"] is None and v["week"]["targets"]["stories"] is None

    # A coach rate still prints nothing while the org has no content of that kind.
    ca._rate_cache.clear()
    rates = {**v["roadmap"]["rates"], "postsPerClient": 4, "viewsPerClient": 2000, "storiesPerClient": 10, "organicPct": 50}
    v = coach.put(base, json={"rates": rates}).json()
    assert v["header"]["required_inputs"]["posts"] is None and v["header"]["required_inputs"]["stories"] is None

    # A post arrives: posts and views targets appear from the coach's rates; stories stay hidden.
    day = date.fromisoformat(v["week"]["week_start"])
    at = _dt.combine(max(day, START), _dt.min.time())
    db.add(InstagramMedia(org_id=org.id, ig_media_id="cm1", posted_at=at, views=1234, metrics_settled=True))
    db.flush()
    ca._rate_cache.clear()
    v = coach.get(base).json()
    assert v["header"]["content_model"]["sources"] == {
        "organicPct": "coach", "postsPerClient": "coach", "viewsPerClient": "coach", "storiesPerClient": "no_data"
    }
    assert v["header"]["required_inputs"]["posts"] == 50.0  # 25 x 50% x 4
    assert v["header"]["required_inputs"]["views"] == 25_000
    assert v["header"]["required_inputs"]["stories"] is None

    # A story arrives: its target appears and its views join the post views.
    db.add(InstagramStory(org_id=org.id, ig_media_id="st1", posted_at=at, views=300, insights_status="ok"))
    db.flush()
    ca._rate_cache.clear()
    v = coach.get(f"{base}?week={day.isoformat()}").json()
    assert v["header"]["required_inputs"]["stories"] == 125.0  # 25 x 50% x 10
    w = v["week"]
    assert w["actuals"]["posts"] == 1 and w["actuals"]["stories"] == 1 and w["actuals"]["views"] == 1234 + 300
    assert w["month_to_date"]["actuals"]["stories"] >= 1
    assert w["month_to_date"]["month_targets"]["stories"] is not None


def test_roadmap_still_loads_when_content_data_fails(db, world, monkeypatch):
    from app.services import content_attribution as ca

    org, user, coach, base = _build(db, world)
    ca._rate_cache.clear()

    def boom(*a, **k):
        raise RuntimeError("instagram table unavailable")

    monkeypatch.setattr(ca, "content_rates_from_history", boom)
    monkeypatch.setattr(ca, "_weekly_posts", boom)
    r = coach.get(base)
    assert r.status_code == 200, r.text
    v = r.json()
    # Unknown content: nothing expected is printed, and the roadmap still loads.
    assert v["header"]["content_model"]["available"] == {"posts": False, "stories": False}
    assert v["header"]["required_inputs"]["posts"] is None
    assert v["week"]["actuals"]["posts"] == 0


def test_content_failure_does_not_undo_a_coach_edit(db, world, monkeypatch):
    """The content lookup fails after the coach's change is flushed in the same request:
    the change must survive (savepoint, not a full rollback)."""
    from app.services import content_attribution as ca

    org, user, coach, base = _build(db, world)
    ca._rate_cache.clear()

    def boom(*a, **k):
        from sqlalchemy import text

        db.execute(text("SELECT * FROM table_that_does_not_exist"))

    monkeypatch.setattr(ca, "content_rates_from_history", boom)
    r = coach.put(base, json={"title": "Edited by coach"})
    assert r.status_code == 200, r.text
    assert r.json()["roadmap"]["title"] == "Edited by coach"
    monkeypatch.undo()
    ca._rate_cache.clear()
    assert coach.get(base).json()["roadmap"]["title"] == "Edited by coach"


def test_stale_future_goals_follow_the_monthly_goal_on_read(db, world):
    """A published roadmap still holding old ramped goals: opening it (coach or client)
    brings the current and future months up to the goal; finished months keep theirs."""
    from app.models.client_roadmap import ClientRoadmapMonth

    org, user = world["a"]
    coach = _app(db, user)
    base = f"/admin/organizations/{org.id}/roadmap"
    start = _months_ago(1)  # month 1 over, month 2 current
    coach.put(base, json={"start_date": start.isoformat(), "target_monthly_revenue_cents": 3_000_000})
    assert coach.post(f"{base}/publish").json()["status"] == "published"
    rows = db.query(ClientRoadmapMonth).filter(ClientRoadmapMonth.org_id == org.id).order_by(ClientRoadmapMonth.month_index).all()
    for i, m in enumerate(rows):  # simulate the old ramp
        m.revenue_goal_cents = 500_000 * (i + 1)
    db.flush()

    goals = [m["revenue_goal_cents"] for m in _app(db, user).get("/portal/roadmap").json()["months"]]
    assert goals[0] == 500_000
    assert goals[1:] == [3_000_000] * (len(goals) - 1)
    db.expire_all()
    assert [m.revenue_goal_cents for m in rows][1:] == [3_000_000] * (len(rows) - 1)
    # Coach view agrees.
    assert [m["revenue_goal_cents"] for m in coach.get(base).json()["months"]] == goals


def test_mid_month_start_opens_and_closes_with_partial_months(db, world):
    """Months are calendar months: a program that starts on the 15th opens with the rest
    of that month and closes with the first days of its last month. Those partial months
    are named by their dates, need their days' share of the goal, and the full months
    between are numbered from 1."""
    from app.services import client_roadmap as rm

    org, user = world["a"]
    coach = _app(db, user)
    base = f"/admin/organizations/{org.id}/roadmap"
    start = _months_ago(2).replace(day=15)
    v = coach.put(base, json={"start_date": start.isoformat(), "target_monthly_revenue_cents": 3_100_000}).json()
    end = rm.roadmap_end(start, 6)
    assert v["roadmap"]["end_date"] == end.isoformat()
    months = v["months"]
    assert len(months) == 7
    lead, tail = months[0], months[-1]
    assert lead["kind"] == "lead_in" and lead["number"] is None
    assert lead["start"] == start.isoformat() and lead["end"] == rm.month_end(start).isoformat()
    assert lead["label"].startswith(f"{start:%b} 15")
    assert tail["kind"] == "tail" and tail["end"] == end.isoformat()
    assert tail["start"] == end.replace(day=1).isoformat()
    assert [m["number"] for m in months[1:-1]] == [1, 2, 3, 4, 5]
    assert [m["label"] for m in months[1:-1]] == [f"Month {i}" for i in range(1, 6)]
    assert all(m["start"].endswith("-01") for m in months[1:])
    # One monthly goal; the partial months need their days' share of it.
    assert {m["revenue_goal_cents"] for m in months} == {3_100_000}
    days = (rm.month_end(start) - start).days + 1
    assert lead["period_goal_cents"] == round(3_100_000 * days / rm.month_end(start).day)
    assert all(m["period_goal_cents"] == 3_100_000 for m in months[1:-1])
    assert tail["period_goal_cents"] < 3_100_000
    # Every month holds at least one week, and weeks fall in their Monday's month.
    for m in months:
        assert any(w["month_index"] == m["month_index"] for w in v["weeks"])


def test_views_actuals_count_story_views_only_when_the_target_does(db, world, monkeypatch):
    """A views target built from post views alone is compared with post views alone: adding
    story views to the actuals would make every story-posting org look ahead of target."""
    from datetime import datetime as _dt

    from app.models.instagram_media import InstagramMedia
    from app.models.instagram_story import InstagramStory
    from app.services import content_attribution as ca

    ca._rate_cache.clear()
    org, user, coach, base = _build(db, world)
    v = coach.get(base).json()
    day = date.fromisoformat(v["week"]["week_start"])
    at = _dt.combine(max(day, START), _dt.min.time())
    db.add(InstagramMedia(org_id=org.id, ig_media_id="vb1", posted_at=at, views=1000, metrics_settled=True))
    db.add(InstagramStory(org_id=org.id, ig_media_id="vbs1", posted_at=at, views=300, insights_status="ok"))
    db.flush()
    ca._rate_cache.clear()

    # History measured post views per client but no story views per client yet (no organic
    # client since capture began): the views target is posts-only, and so are the actuals.
    real = ca.content_rates_from_history

    def posts_only(*a, **k):
        h = dict(real(*a, **k))
        h.update({"viewsPerClient": 500.0, "views_include_stories": False})
        return h

    monkeypatch.setattr(ca, "content_rates_from_history", posts_only)
    v = coach.get(f"{base}?week={day.isoformat()}").json()
    cm = v["header"]["content_model"]
    assert cm["sources"]["viewsPerClient"] == "history" and cm["views_basis"] == "posts"
    assert v["week"]["actuals"]["views"] == 1000 and v["week"]["actuals"]["stories"] == 1

    # Once story views per client are measured, both sides count them.
    def with_stories(*a, **k):
        h = dict(real(*a, **k))
        h.update({"viewsPerClient": 800.0, "views_include_stories": True})
        return h

    monkeypatch.setattr(ca, "content_rates_from_history", with_stories)
    v = coach.get(f"{base}?week={day.isoformat()}").json()
    assert v["header"]["content_model"]["views_basis"] == "posts_and_stories"
    assert v["week"]["actuals"]["views"] == 1300
    ca._rate_cache.clear()

"""Weekly org report facts: windows, horizon gates and accuracy of each section."""
import uuid
from datetime import date

from app.services import org_report_facts as F


def _card(key, value, kind="int", aggregation="sum", tier=None, label=None):
    return {"key": key, "label": label or key, "value": value, "kind": kind, "aggregation": aggregation, "tier": tier}


def _snap(days, cards, flags=None):
    return {"days_with_data": days, "cards": cards, "flags": flags or []}


def _fn(cur, base):
    calls = []

    def fn(db, org_id, *, start, end, include_flags, include_series):
        calls.append((start, end, include_flags))
        return cur if include_flags else base

    fn.calls = calls
    return fn


PERIOD = F.period_ending_yesterday(date(2026, 12, 10))
ORG = uuid.uuid4()


def test_period_ends_yesterday_and_baseline_is_prior_four_weeks():
    assert (PERIOD.start, PERIOD.end) == (date(2026, 12, 3), date(2026, 12, 9))
    assert (PERIOD.baseline_start, PERIOD.baseline_end) == (date(2026, 11, 5), date(2026, 12, 2))


def test_period_across_month_and_year_boundary():
    p = F.period_ending_yesterday(date(2027, 1, 2))
    assert (p.start, p.end) == (date(2026, 12, 26), date(2027, 1, 1))
    assert F.fmt_range(p.start, p.end) == "Dec 26 to Jan 1"


def test_kpi_section_queries_both_windows():
    fn = _fn(_snap(7, [_card("closes", 2)]), _snap(20, [_card("closes", 4)]))
    F.kpi_section(None, ORG, PERIOD, snapshot_fn=fn)
    assert fn.calls == [("2026-12-03", "2026-12-09", True), ("2026-11-05", "2026-12-02", False)]


def test_kpi_sum_cards_compare_per_week_with_pct_only_on_real_bases():
    cur = _snap(7, [_card("total_leads", 28, label="Total Leads"), _card("cash_collected", 1383, "currency", label="Cash")])
    base = _snap(28, [_card("total_leads", 18), _card("cash_collected", 300, "currency")])
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(cur, base))
    assert s.status == F.OK
    leads, cash = s.facts[0], s.facts[1]
    assert leads.data["baseline"] == 4.5 and "per week" in leads.text and "(+522%)" in leads.text
    # $75/week is below the $100 base: both numbers shown, no runaway percentage.
    assert cash.data["baseline"] == 75 and cash.data["delta_pct"] is None and "%" not in cash.text


def test_rates_use_window_totals_and_points():
    cur = _snap(7, [
        _card("calls_booked", 4), _card("calls_taken", 2), _card("closes", 1),
        _card("closing_rate_pct", 0.0, "pct", "avg", tier="weak", label="Close %"),
        _card("show_up_pct", 80.0, "pct", "avg", label="Show-up %"),
        _card("convo_to_booking_pct", 0.0, "pct", "avg", label="Convo→Book"),
    ])
    base = _snap(28, [
        _card("calls_booked", 8), _card("calls_taken", 8), _card("closes", 2),
        _card("closing_rate_pct", 10.0, "pct", "avg"), _card("show_up_pct", 90.0, "pct", "avg"),
        _card("convo_to_booking_pct", 13.3, "pct", "avg"),
    ])
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(cur, base))
    by = {f.data["key"]: f for f in s.facts}
    close = by["closing_rate_pct"]
    assert close.data["value"] == 50.0 and close.data["tier"] is None  # 1 close / 2 calls, not the 0% daily mean
    assert close.data["baseline"] == 25.0 and "(+25.0 pts)" in close.text
    assert by["show_up_pct"].data["value"] == 50.0
    convo = by["convo_to_booking_pct"]
    assert convo.data["daily_average"] and "average of daily rates" in convo.text and "(-13.3 pts)" in convo.text


def test_ratio_rate_cards_pass_through_with_tier():
    # The snapshot's current shape: rates are already window ratios and keep their tier.
    cur = _snap(7, [
        _card("calls_booked", 4), _card("calls_taken", 2), _card("closes", 1),
        _card("closing_rate_pct", 50.0, "pct", "ratio", tier="strong", label="Close %"),
        _card("convo_to_booking_pct", 7.3, "pct", "ratio", tier="okay", label="Convo → Booking %"),
    ])
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(cur, _snap(0, [])))
    by = {f.data["key"]: f for f in s.facts}
    assert by["closing_rate_pct"].data["value"] == 50.0 and by["closing_rate_pct"].data["tier"] == "strong"
    convo = by["convo_to_booking_pct"]
    assert convo.data["tier"] == "okay" and not convo.data["daily_average"]
    assert "average of daily rates" not in convo.text


def test_rate_with_no_calls_is_dropped_not_zero():
    cur = _snap(7, [_card("calls_booked", 0), _card("calls_taken", 0), _card("closes", 0),
                    _card("closing_rate_pct", 0.0, "pct", "avg"), _card("show_up_pct", 0.0, "pct", "avg")])
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(cur, _snap(0, [])))
    keys = {f.data["key"] for f in s.facts}
    assert "closing_rate_pct" not in keys and "show_up_pct" not in keys


def test_no_baseline_means_no_comparison_and_a_note():
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(_snap(6, [_card("closes", 2)]), _snap(3, [_card("closes", 1)])))
    assert s.status == F.OK
    assert "vs" not in s.facts[0].text and s.facts[0].data["baseline"] is None
    assert "No comparison yet" in s.horizon.note and s.extra["baseline_window"] is None


def test_few_days_is_partial_and_explains():
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(_snap(3, [_card("closes", 2)]), _snap(28, [])))
    assert s.status == F.PARTIAL
    assert "3 of 7 days" in s.horizon.note and s.horizon.days_with_data == 3


def test_no_entries_is_insufficient_with_reason():
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(_snap(0, [_card("closes", None)]), _snap(0, [])))
    assert s.status == F.INSUFFICIENT and "No KPI entries for Dec 3 to Dec 9" in s.reason


def test_snapshot_error_or_exception_degrades_to_insufficient():
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn({"error": "bad"}, {}))
    assert s.status == F.INSUFFICIENT

    def boom(*a, **k):
        raise RuntimeError("db down")

    class _Db:
        rolled = False

        def rollback(self):
            _Db.rolled = True

    s = F.kpi_section(_Db(), ORG, PERIOD, snapshot_fn=boom)
    assert s.status == F.INSUFFICIENT and _Db.rolled


def test_flags_sorted_by_severity_and_capped():
    flags = [{"severity": "info", "message": f"info {i}"} for i in range(4)]
    flags += [{"severity": "critical", "message": "crit", "window_start": "2026-12-01", "window_end": "2026-12-09"}]
    flags += [{"severity": "watch", "message": ""}]  # empty message dropped
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(_snap(7, [_card("closes", 1)], flags), _snap(0, [])))
    flag_facts = [f for f in s.facts if f.kind == "kpi_flag"]
    assert len(flag_facts) == F.KPI_MAX_FLAGS  # the empty flag is dropped before the cap, not counted in it
    assert flag_facts[0].data["severity"] == "critical" and "2026-12-01 to 2026-12-09" in flag_facts[0].text


def test_fact_ids_are_unique_and_prefixed():
    cards = [_card(f"k{i}", i + 1) for i in range(5)]
    s = F.kpi_section(None, ORG, PERIOD, snapshot_fn=_fn(_snap(7, cards, [{"severity": "watch", "message": "m"}]), _snap(0, [])))
    assert [f.id for f in s.facts] == [f"K{i}" for i in range(1, 7)]


# ----- Leads (Postgres) -------------------------------------------------------------------

import os  # noqa: E402
from datetime import datetime, timedelta  # noqa: E402

import pytest  # noqa: E402

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


@pytest.fixture()
def db():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    try:
        yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


def _org(db, **kw):
    from app.models.organization import Organization

    o = Organization(id=uuid.uuid4(), name=f"rf-{uuid.uuid4().hex[:6]}", timezone="UTC", **kw)
    db.add(o)
    db.flush()
    return o


NOW = datetime(2026, 12, 10, 12, 0)


def _lead(db, org, state="cold_lead", score=None, band=None, pin=None, idle_days=10, **kw):
    from app.models.client import Client

    c = Client(id=uuid.uuid4(), org_id=org.id, first_name=kw.pop("first_name", "Ana"), last_name="Rivera",
               email=kw.pop("email", f"{uuid.uuid4().hex[:6]}@lead.test"), phone=kw.pop("phone", "+1 555 555 0100"),
               instagram=kw.pop("instagram", "@ana.r"), lifecycle_state=state, lead_score=score,
               lead_score_band=band, lead_priority_override=pin,
               last_activity_at=NOW - timedelta(days=idle_days), meta={}, **kw)
    db.add(c)
    db.flush()
    return c


def _event(db, org, client, kind="went_cold", day=date(2026, 12, 5), priority="high", **kw):
    from app.models.pipeline_notification import PipelineNotification

    e = PipelineNotification(org_id=org.id, client_id=client.id, kind=kind, priority=priority,
                             title="t", transition_date=day, **kw)
    db.add(e)
    db.flush()
    return e


@pg
def test_leads_events_in_window_and_still_due(db):
    org = _org(db)
    due = _lead(db, org, "cold_lead", score=40)
    moved_on = _lead(db, org, "booked", score=60)  # went cold, then rebooked: not due
    old = _lead(db, org, "cold_lead")
    snoozed = _lead(db, org, "cold_lead")
    _event(db, org, due)
    _event(db, org, moved_on)
    _event(db, org, old, day=date(2026, 11, 20))  # before the period
    _event(db, org, snoozed, snoozed_until=NOW + timedelta(days=1))
    s = F.leads_section(db, org.id, PERIOD, now=NOW)
    assert s.status == F.OK
    assert [f.data["client_id"] for f in s.facts] == [str(due.id)]
    assert "went cold on Dec 5" in s.facts[0].text


@pg
def test_leads_text_carries_no_contact_details(db):
    org = _org(db)
    c = _lead(db, org, "cold_lead", score=72, band="high", first_name="Zelda", email="zelda@lead.test",
              phone="+1 555 555 0199", instagram="zelda.ig")
    _event(db, org, c)
    f = F.leads_section(db, org.id, PERIOD, now=NOW).facts[0]
    for secret in ("Zelda", "Rivera", "zelda@lead.test", "5550199", "zelda.ig"):
        assert secret not in f.text
    assert f.data["email"] == "zelda@lead.test" and f.data["phone"] == "+15555550199"
    assert f.data["instagram"] == "zelda.ig" and f.data["name"] == "Zelda Rivera"


@pg
def test_quiet_high_score_leads_and_pins(db):
    org = _org(db)
    high_quiet = _lead(db, org, "engaged", score=85, band="high", idle_days=5)
    _lead(db, org, "engaged", score=90, band="high", idle_days=1)  # active: no nudge needed
    _lead(db, org, "engaged", score=95, band="high", pin="low", idle_days=9)  # pinned low
    pinned = _lead(db, org, "no_show", score=20, band="low", pin="HIGH", idle_days=9)
    _lead(db, org, "engaged", score=99, band="high", idle_days=9)
    dead = _lead(db, org, "dead", score=99, band="high", idle_days=9)
    s = F.leads_section(db, org.id, PERIOD, now=NOW)
    got = [f.data["client_id"] for f in s.facts]
    assert str(high_quiet.id) in got and str(pinned.id) in got and str(dead.id) not in got
    assert all("gone quiet" in f.text for f in s.facts)
    assert len(got) == 3  # 99, 85 and the pinned 20; not the active one, not the pinned-low one
    pinned_text = next(f.text for f in s.facts if f.data["client_id"] == str(pinned.id))
    assert "pinned high priority by the team (lead score 20)" in pinned_text and "(low)" not in pinned_text


@pg
def test_quiet_no_close_lead_is_listed(db):
    """A high-score lead whose sales call didn't close sits in No Close; the report still nudges it."""
    org = _org(db)
    lead = _lead(db, org, "no_close", score=88, band="high", idle_days=5)
    s = F.leads_section(db, org.id, PERIOD, now=NOW)
    assert [f.data["client_id"] for f in s.facts] == [str(lead.id)]


@pg
def test_events_rank_before_quiet_leads_and_cap(db):
    org = _org(db)
    for i in range(8):
        _event(db, org, _lead(db, org, "cold_lead", score=i), priority="high" if i % 2 else "normal")
    for i in range(6):
        _lead(db, org, "engaged", score=80 + i, band="high")
    s = F.leads_section(db, org.id, PERIOD, now=NOW)
    assert len(s.facts) == F.LEADS_MAX and "more in the pipeline board" in s.horizon.note
    kinds = [f.data["event"] for f in s.facts]
    assert kinds[:8] == ["went_cold"] * 8 and kinds[8:] == [None, None]
    high_first = [f.data["lead_score"] for f in s.facts[:4]]
    assert high_first == [7, 5, 3, 1]  # high-priority events, best score first


@pg
def test_leads_are_org_scoped(db):
    a, b = _org(db), _org(db)
    theirs = _lead(db, b, "cold_lead")
    _event(db, b, theirs)
    _lead(db, b, "engaged", score=90, band="high")
    s = F.leads_section(db, a.id, PERIOD, now=NOW)
    assert s.status == F.INSUFFICIENT and "No leads need a follow-up" in s.reason


@pg
def test_lead_without_contact_details(db):
    org = _org(db)
    c = _lead(db, org, "cold_lead", email=None, phone="n/a", instagram="https://evil.com/x")
    _event(db, org, c)
    f = F.leads_section(db, org.id, PERIOD, now=NOW).facts[0]
    assert (f.data["email"], f.data["phone"], f.data["instagram"]) == (None, None, None)


# ----- Content (stubbed sources) ----------------------------------------------------------


def _angle(name, score, organic=0, paid=0, **kw):
    return {"id": str(uuid.uuid4()), "name": name, "overall_score": score, "organic_samples": organic,
            "paid_samples": paid, "scored_at": "2026-12-08T10:00:00", **kw}


@pytest.fixture()
def content_env(monkeypatch):
    from app.services import content_growth, messaging_matrix_service

    env = {"matrix": True, "intel": True, "angles": [], "gallery": {}}
    monkeypatch.setattr(F, "has_matrix_access", lambda db, org_id: env["matrix"])
    monkeypatch.setattr(F, "marketing_intel_enabled", lambda db, org_id: env["intel"])
    monkeypatch.setattr(messaging_matrix_service, "list_matrix",
                        lambda db, org_id, **kw: {"angles": env["angles"], "tagged_items": 40})

    def gallery(db, org_id, *, window, sort, tier, limit, **kw):
        env.setdefault("windows", []).append(window)
        return env["gallery"].get(tier, {"items": [], "ranked": 0})

    monkeypatch.setattr(content_growth, "build_gallery", gallery)
    return env


def test_matrix_winners_need_samples_and_score(content_env):
    content_env["angles"] = [
        _angle("Proof stacking", 82, organic=3, paid=2, promise="Clients see results in 30 days",
               awareness_stage="problem aware", persona="new coach"),
        _angle("Lucky one-off", 95, organic=1),  # great score, one post: not a winner
        _angle("Almost", 59.9, organic=4),
        _angle("Flop", 31, paid=5),
        _angle("Unscored", None, organic=9),
    ]
    s = F.content_section(None, ORG, now=NOW)
    assert s.status == F.OK and s.extra["source"] == "matrix"
    assert [f.data["name"] for f in s.facts] == ["Proof stacking", "Flop"]
    win = s.facts[0]
    assert win.id == "M1" and "Winning angle" in win.text and "over 5 posts and ads" in win.text
    assert "problem aware" in win.text and "promise: Clients see results in 30 days" in win.text
    assert s.facts[1].data["role"] == "weak"
    assert "last refreshed 2026-12-08" in s.horizon.note and "days ago" not in s.horizon.note


def test_matrix_without_winner_explains(content_env):
    content_env["angles"] = [_angle("Almost", 59, organic=4), _angle("Thin", 90, organic=1)]
    s = F.content_section(None, ORG, now=NOW)
    assert s.status == F.INSUFFICIENT and "1 of 2 angles have enough samples" in s.reason


def test_matrix_stale_scores_are_called_out(content_env):
    content_env["angles"] = [_angle("Proof", 80, organic=3, scored_at="2026-10-01T00:00:00")]
    s = F.content_section(None, ORG, now=NOW)
    assert "70 days ago" in s.horizon.note


def test_empty_matrix_falls_back_to_organic(content_env):
    content_env["gallery"] = {
        "top": {"ranked": 12, "items": [{"id": "p1", "rank": 1, "format_bucket": "reel", "posted_at": "2026-12-01T10:00:00",
                                         "hook_text": "Stop posting daily", "views": 12000, "saved": 340, "shares": 51,
                                         "engagement_rate_pct": 6.25, "permalink": "https://instagram.com/p/abc",
                                         "growth": {"drove_growth": True}, "metrics_settled": False}]},
        "under": {"ranked": 12, "items": [{"id": "p9", "rank": 12, "caption": "Monday vibes", "views": 300}]},
    }
    s = F.content_section(None, ORG, now=NOW)
    assert s.status == F.OK and s.extra["source"] == "organic"
    top, under = s.facts
    assert top.id == "P1" and "rank 1 of 12" in top.text and "views 12,000" in top.text
    assert "engagement 6.2%" in top.text or "engagement 6.3%" in top.text
    assert "drove follower growth" in top.text and "metrics still settling" in top.text
    assert "instagram.com" not in top.text and top.data["permalink"] == "https://instagram.com/p/abc"
    assert under.data["role"] == "underperforming" and 'hook "Monday vibes"' in under.text
    start, end = content_env["windows"][0]
    assert (end - start).days == F.ORGANIC_DAYS


def test_marketing_intel_off_hides_section(content_env):
    content_env["matrix"] = False
    content_env["intel"] = False
    assert F.content_section(None, ORG, now=NOW).status == F.UNAVAILABLE


def test_content_failure_degrades(monkeypatch, content_env):
    from app.services import messaging_matrix_service

    def boom(*a, **k):
        raise RuntimeError("x")

    monkeypatch.setattr(messaging_matrix_service, "list_matrix", boom)

    class _Db:
        def rollback(self):
            pass

    s = F.content_section(_Db(), ORG, now=NOW)
    assert s.status == F.INSUFFICIENT and "could not be loaded" in s.reason


@pg
def test_organic_reasons_name_last_post_or_ask_to_connect(db, monkeypatch):
    from app.models.instagram_media import InstagramMedia

    monkeypatch.setattr(F, "has_matrix_access", lambda db, org_id: False)
    monkeypatch.setattr(F, "marketing_intel_enabled", lambda db, org_id: True)
    org = _org(db)
    s = F.content_section(db, org.id, now=NOW)
    assert s.status == F.INSUFFICIENT and "Connect Instagram" in s.reason
    db.add(InstagramMedia(org_id=org.id, ig_media_id=uuid.uuid4().hex, posted_at=datetime(2026, 8, 13, 14, 0)))
    db.flush()
    s = F.content_section(db, org.id, now=NOW)
    assert "0 Instagram posts in the last 28 days" in s.reason and "Aug 13, 2026" in s.reason


# ----- Ads (Postgres) ---------------------------------------------------------------------


def _ads_org(db, monkeypatch, currency=None, synced=None):
    from app.models.meta_ad_account import MetaAdAccount

    monkeypatch.setattr(F, "marketing_intel_enabled", lambda db, org_id: True)
    org = _org(db)
    db.add(MetaAdAccount(org_id=org.id, meta_ad_account_id="act_1", currency=currency, last_synced_at=synced or NOW))
    db.flush()
    return org


def _spend(db, org, day, cents, results=1, level="campaign", entity="c1", impressions=1000, clicks=20):
    from app.models.meta_ad_insight_daily import MetaAdInsightDaily

    db.add(MetaAdInsightDaily(org_id=org.id, level=level, entity_id=entity, date=day, spend_cents=cents,
                              results=results, impressions=impressions, clicks=clicks))
    db.flush()


def _alert(db, org, entity="c1", level="campaign", evaluated=NOW, status="open", severity="critical", kind="creative_fatigue"):
    from app.models.meta_ad_alert import MetaAdAlert

    db.add(MetaAdAlert(org_id=org.id, level=level, entity_id=entity, alert_type=kind, severity=severity,
                       status=status, recommended_action="Refresh the ads taking the spend.",
                       metrics_snapshot={"entity_name": "VSL 1", "evidence": "CPR up 40% over 7 days"},
                       last_evaluated_at=evaluated))
    db.flush()


@pg
def test_ads_hidden_without_account_or_marketing_intel(db, monkeypatch):
    org = _org(db)
    monkeypatch.setattr(F, "marketing_intel_enabled", lambda db, org_id: True)
    assert F.ads_section(db, org.id, PERIOD, now=NOW).status == F.UNAVAILABLE
    org2 = _ads_org(db, monkeypatch)
    monkeypatch.setattr(F, "marketing_intel_enabled", lambda db, org_id: False)
    assert F.ads_section(db, org2.id, PERIOD, now=NOW).status == F.UNAVAILABLE


@pg
def test_ads_no_spend_names_last_spend_and_stale_sync(db, monkeypatch):
    org = _ads_org(db, monkeypatch, synced=NOW - timedelta(days=4))
    _spend(db, org, date(2026, 12, 1), 5000)
    s = F.ads_section(db, org.id, PERIOD, now=NOW)
    assert s.status == F.INSUFFICIENT
    assert "No ad spend Dec 3 to Dec 9 (last spend Dec 1)." in s.reason and "last synced 4 days ago" in s.reason


@pg
def test_ads_few_spend_days_is_insufficient(db, monkeypatch):
    org = _ads_org(db, monkeypatch)
    for d in (3, 4, 5, 6):
        _spend(db, org, date(2026, 12, d), 5000)
    s = F.ads_section(db, org.id, PERIOD, now=NOW)
    assert s.status == F.INSUFFICIENT and "4 of 7 days" in s.reason and s.horizon.days_with_data == 4


@pg
def test_ads_totals_count_one_level_and_compare(db, monkeypatch):
    org = _ads_org(db, monkeypatch)
    for d in range(3, 10):
        _spend(db, org, date(2026, 12, d), 10000, results=2)
        _spend(db, org, date(2026, 12, d), 10000, results=2, level="adset", entity="s1")  # not double counted
    for d in range(5, 33):
        _spend(db, org, date(2026, 11, 5) + timedelta(days=d - 5), 5000, results=1)
    s = F.ads_section(db, org.id, PERIOD, now=NOW)
    assert s.status == F.OK
    t = s.facts[0]
    assert t.data["current"]["spend_cents"] == 70000 and t.data["current"]["results"] == 14
    assert "Ad spend $700" in t.text and "cost per result $50" in t.text and "CTR 2.00%" in t.text
    assert "prior 4 weeks per week: spend $350, 7.0 results" in t.text
    assert s.horizon.note is None


@pg
def test_ads_alerts_only_for_live_fresh_entities(db, monkeypatch):
    org = _ads_org(db, monkeypatch, currency="EUR")
    for d in range(3, 10):
        _spend(db, org, date(2026, 12, d), 10000)
    _alert(db, org)  # live, fresh: kept
    _alert(db, org, entity="c-paused")  # entity did not spend: dropped
    _alert(db, org, evaluated=NOW - timedelta(days=20), kind="pullback_watch")  # stale: dropped
    _alert(db, org, status="resolved", kind="scale_ready")  # resolved: never loaded
    s = F.ads_section(db, org.id, PERIOD, now=NOW)
    alerts = [f for f in s.facts if f.kind == "ad_alert"]
    assert [a.data["alert_type"] for a in alerts] == ["creative_fatigue"]
    assert 'creative fatigue on campaign "VSL 1": CPR up 40% over 7 days' in alerts[0].text
    assert "700 EUR" in s.facts[0].text
    assert "2 older ads alerts left out" in s.horizon.note and "No comparison yet" in s.horizon.note


# ----- Roadmap and SOPs (stubbed view) ----------------------------------------------------


def _task(title, done=False, rid=None, rtitle=None, due=None):
    return {"id": uuid.uuid4(), "title": title, "description": None, "completed": done, "due_date": due,
            "resource_doc_id": rid, "resource": {"resource_id": rid, "title": rtitle} if rid else None}


def _week(start, tasks, focus="", targets=None, actuals=None):
    return {"week_start": start, "week_end": start + timedelta(days=6), "focus": focus, "tasks": tasks,
            "targets": targets or {}, "actuals": actuals or {}}


@pytest.fixture()
def roadmap_env(monkeypatch):
    from app.services import client_roadmap_view as v

    env = {"access": True, "roadmap": object(), "visible": {"sop-vsl", "sop-kpi"},
           "start": date(2026, 10, 5), "end": date(2027, 4, 4), "weeks": {}, "pacing": {}}
    monkeypatch.setattr(F, "has_matrix_access", lambda db, org_id: env["access"])
    monkeypatch.setattr(v, "get_roadmap", lambda db, org_id, published_only: env["roadmap"] if published_only else None)
    monkeypatch.setattr(v, "doc_is_visible", lambda db, org_id, rid: rid in env["visible"])

    def view(db, roadmap, week=None, today=None, **kw):
        ws = week or date(2026, 12, 7)
        wk = env["weeks"].get(ws) or _week(ws, [])
        return {"roadmap": {"start_date": env["start"], "end_date": env["end"], "title": "Scale to 30k",
                            "target_monthly_revenue_cents": 3_000_000},
                "pacing": env["pacing"], "week": wk}

    monkeypatch.setattr(v, "build_view", view)
    return env


TODAY = date(2026, 12, 10)


def test_roadmap_hidden_for_non_consulting_or_unpublished(roadmap_env):
    roadmap_env["access"] = False
    assert F.roadmap_section(None, ORG, org_today=TODAY).status == F.UNAVAILABLE
    roadmap_env["access"], roadmap_env["roadmap"] = True, None
    assert F.roadmap_section(None, ORG, org_today=TODAY).status == F.UNAVAILABLE


def test_roadmap_ended(roadmap_env):
    roadmap_env["end"] = date(2026, 11, 30)
    s = F.roadmap_section(None, ORG, org_today=TODAY)
    assert s.status == F.INSUFFICIENT and "ended on Nov 30, 2026" in s.reason


def test_sop_only_when_attached_and_visible(roadmap_env):
    roadmap_env["pacing"] = {"status": "on_track", "reason": "$9,000 collected vs $8,500 planned to date.", "run_rate_cents": 900000}
    roadmap_env["weeks"][date(2026, 12, 7)] = _week(date(2026, 12, 7), [
        _task("Script your VSL", rid="sop-vsl", rtitle="How To Create a VSL", due=date(2026, 12, 9)),
        _task("Record the VSL", rid="sop-vsl", rtitle="How To Create a VSL"),  # same SOP: one link
        _task("Post daily", rid="sop-locked", rtitle="Locked SOP"),  # not visible to the org
        _task("Done already", done=True, rid="sop-kpi"),
        _task("No SOP task"),
    ], focus="Script and record your VSL.")
    roadmap_env["weeks"][date(2026, 11, 30)] = _week(date(2026, 11, 30), [
        _task("Review KPIs", rid="sop-kpi", rtitle="KPI Review"), _task("Finished", done=True)],
        targets={"revenue_cents": 200000, "closes": 1}, actuals={"revenue_cents": 50000, "closes": 0})
    s = F.roadmap_section(None, ORG, org_today=TODAY)
    assert s.status == F.OK
    kinds = [f.kind for f in s.facts]
    assert kinds == ["pacing", "week_targets", "week_focus", "task", "task", "task", "task", "task", "sop", "sop"]
    pacing, targets = s.facts[0], s.facts[1]
    assert "on track" in pacing.text and "Last 30 days $9,000 vs $30,000 monthly target" in pacing.text
    assert "cash collected $500 of $2,000, closes 0 of 1" in targets.text and "Nov 30 to Dec 6" in targets.text
    tasks = [f for f in s.facts if f.kind == "task"]
    assert [t.data["title"] for t in tasks] == ["Script your VSL", "Record the VSL", "Post daily", "No SOP task", "Review KPIs"]
    assert tasks[0].data["sop"] == tasks[1].data["sop"] == "S1" and "(due Dec 9)" in tasks[0].text
    assert tasks[2].data["sop"] is None and "SOP" not in tasks[2].text  # locked doc never linked
    assert tasks[4].data["when"] == "unfinished from last week" and tasks[4].data["sop"] == "S2"
    sops = [f for f in s.facts if f.kind == "sop"]
    assert [(x.id, x.data["resource_id"], x.data["task_fact"]) for x in sops] == [
        ("S1", "sop-vsl", tasks[0].id), ("S2", "sop-kpi", tasks[4].id)]


def test_roadmap_without_attached_sops_has_no_sop_facts(roadmap_env):
    roadmap_env["weeks"][date(2026, 12, 7)] = _week(date(2026, 12, 7), [_task("Call 10 leads")])
    s = F.roadmap_section(None, ORG, org_today=TODAY)
    assert not [f for f in s.facts if f.kind == "sop"]


def test_roadmap_first_week_has_no_previous_week(roadmap_env):
    roadmap_env["start"] = date(2026, 12, 7)
    roadmap_env["weeks"][date(2026, 11, 30)] = _week(date(2026, 11, 30), [_task("Should not appear")])
    s = F.roadmap_section(None, ORG, org_today=TODAY)
    assert all("Should not appear" not in f.text for f in s.facts)


def test_roadmap_not_started_and_empty(roadmap_env):
    roadmap_env["start"] = date(2027, 1, 4)
    s = F.roadmap_section(None, ORG, org_today=TODAY)
    assert s.facts[0].text == "Roadmap starts Jan 4, 2027."
    roadmap_env["start"] = date(2026, 10, 5)
    s = F.roadmap_section(None, ORG, org_today=TODAY)
    assert s.status == F.INSUFFICIENT and "Nothing on the roadmap" in s.reason


def test_roadmap_task_caps(roadmap_env):
    roadmap_env["weeks"][date(2026, 12, 7)] = _week(date(2026, 12, 7), [_task(f"t{i}") for i in range(9)])
    roadmap_env["weeks"][date(2026, 11, 30)] = _week(date(2026, 11, 30), [_task(f"old{i}") for i in range(9)])
    tasks = [f for f in F.roadmap_section(None, ORG, org_today=TODAY).facts if f.kind == "task"]
    assert len(tasks) == F.ROADMAP_TASKS_MAX + F.ROADMAP_CARRIED_MAX

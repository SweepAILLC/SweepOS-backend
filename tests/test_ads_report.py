"""Daily report against Postgres: what the facts say, what gets flagged, how it is
rendered, and that each channel is sent once. One rolled-back transaction per test; no
network call leaves the test."""
import os
import uuid
from datetime import date, datetime, timedelta, timezone

import pytest

from app.services import ads_report_facts as F
from app.services import ads_report_render as V

PG_URL = os.environ.get("TEST_POSTGRES_URL")
needs_pg = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")

NOW = datetime(2026, 12, 30, 15, 0)  # 9:00 AM in Chicago
TODAY = date(2026, 12, 30)
DAY = date(2026, 12, 29)


# ----- pure ---------------------------------------------------------------------------------


def test_event_counts_take_one_action_type_per_event():
    from app.services.meta_ads_sync_service import _extract_event_counts

    got = _extract_event_counts({"actions": [
        {"action_type": "lead", "value": "4"},
        {"action_type": "offsite_conversion.fb_pixel_lead", "value": "4"},
        {"action_type": "link_click", "value": "90"},
    ]})
    assert got["leads"] == 4 and got["link_clicks"] == 90
    assert got["registrations"] == 0  # synced and did not happen, which is not "unknown"
    assert set(_extract_event_counts({}).values()) == {0}


def _meta(**kw):
    base = {"spend_cents": 0, "impressions": 0, "clicks": 0, "results": 0, "link_clicks": 0, "landing_page_views": 0,
            "leads": 0, "registrations": 0, "schedules": 0, "messaging_conversations": 0}
    return {**base, **kw}


def test_metrics_never_show_zero_for_unknown():
    m = F.metrics_for(_meta(spend_cents=10000, impressions=5000, clicks=100, results=5, link_clicks=50,
                            registrations=None), None, "meta")["values"]
    assert m["cpm"] == 2000 and m["ctr"] == 2.0 and m["conversion"] == 10.0 and m["cost_per_result"] == 2000
    assert m["cost_per_registration"] is None and m["cpl"] is None and m["cpa"] is None
    assert F.metrics_for(_meta(spend_cents=100, results=9, link_clicks=3), None, "meta")["values"]["conversion"] is None
    assert all(v is None for v in F.metrics_for(_meta(), None, "meta")["values"].values())


def test_cpl_and_cost_per_call_follow_the_chosen_source():
    meta = _meta(spend_cents=10000, leads=10, schedules=5)
    counts = {"leads": 4, "booked_calls": 2, "live_calls": 1, "deals_closed": 1, "cash_cents": 0}
    sweep = F.metrics_for(meta, counts, "sweep")["values"]
    assert (sweep["cpl"], sweep["cost_per_schedule"], sweep["cpa"]) == (2500, 5000, 10000)
    from_meta = F.metrics_for(meta, counts, "meta")["values"]
    assert (from_meta["cpl"], from_meta["cost_per_schedule"]) == (1000, 2000)


def test_best_and_worst_need_enough_spend_and_events():
    def row(spend, results):
        return {"spend_cents": spend, **F.metrics_for(_meta(spend_cents=spend, impressions=1000, results=results), None, "meta")}

    rows = [row(10000, 10), row(10000, 4), row(10000, 1), row(300, 3)]
    F.mark_best_worst(rows)
    assert rows[0]["marks"]["cost_per_result"] == "best"
    assert rows[1]["marks"]["cost_per_result"] == "worst"
    assert "cost_per_result" not in rows[2]["marks"]  # one result is luck
    assert rows[3]["marks"] == {}  # three dollars of spend


def test_money():
    assert [F.money(c) for c in (None, 0, 850, 800, 124000)] == ["-", "$0", "$8.50", "$8", "$1,240"]
    assert F.money(850, "EUR") == "EUR 8.50"


def test_pack_embeds_respects_discord_limits_and_loses_nothing():
    lines = [f"line {i} " + "x" * 300 for i in range(60)]
    messages = V.pack_embeds([("A", lines), ("Empty", []), ("B", ["short"])])
    for m in messages:
        assert len(m) <= 10 and sum(len(e["title"]) + len(e["description"]) for e in m) <= 6000
        assert all(0 < len(e["description"]) <= 4096 for e in m)
    text = "\n".join(e["description"] for m in messages for e in m)
    assert all(ln in text for ln in lines) and "short" in text
    assert "Empty" not in {e["title"] for m in messages for e in m}


# ----- Postgres -----------------------------------------------------------------------------


@pytest.fixture()
def db(monkeypatch):
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    if not PG_URL:
        pytest.skip("TEST_POSTGRES_URL not set")
    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    monkeypatch.setattr(session, "commit", session.flush)
    monkeypatch.setattr(session, "rollback", lambda: None)
    try:
        yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


class World:
    """One org with a connected account: a campaign that sells and one that only collects leads."""

    def __init__(self, db, settings=None):
        from app.models.meta_ad import MetaAd
        from app.models.meta_ad_account import MetaAdAccount
        from app.models.meta_ad_set import MetaAdSet
        from app.models.meta_campaign import MetaCampaign
        from app.models.oauth_token import OAuthProvider, OAuthToken
        from app.models.organization import Organization

        self.db = db
        self.org = Organization(id=uuid.uuid4(), name="Rep & Co", timezone="America/Chicago",
                                notification_settings={"ads_report": settings} if settings else None)
        db.add(self.org)
        db.flush()
        oid = self.org.id
        db.add(OAuthToken(org_id=oid, provider=OAuthProvider.META_ADS, account_id="act_1", access_token="x"))
        self.account = MetaAdAccount(org_id=oid, meta_ad_account_id="act_1", account_name="Acct", currency="USD",
                                     last_synced_at=NOW, full_synced_at=NOW, targets_follow_planner=False)
        db.add(self.account)
        db.flush()
        self.ids = {}
        for key, name in (("win", "Winner <b>"), ("lose", "Loser_1")):
            c = MetaCampaign(org_id=oid, ad_account_id=self.account.id, meta_campaign_id=f"c-{key}", name=name,
                             status="ACTIVE", effective_status="ACTIVE", daily_budget_cents=5000)
            db.add(c)
            db.flush()
            s = MetaAdSet(org_id=oid, campaign_id=c.id, meta_adset_id=f"s-{key}", name=f"{key} set", effective_status="ACTIVE")
            db.add(s)
            db.flush()
            ad_id = f"12021000000000{len(self.ids)}"
            db.add(MetaAd(org_id=oid, ad_set_id=s.id, meta_ad_id=ad_id, name=f"{key} ad",
                          effective_status="ACTIVE"))
            self.ids[key] = ad_id
        db.flush()

    def spend(self, key, day, cents, **counts):
        from app.models.meta_ad_insight_daily import MetaAdInsightDaily

        counts = {**_meta(), "impressions": 1000, "clicks": 50, **counts, "spend_cents": cents}
        for level, eid in (("campaign", f"c-{key}"), ("adset", f"s-{key}"), ("ad", self.ids[key])):
            self.db.add(MetaAdInsightDaily(org_id=self.org.id, level=level, entity_id=eid,
                                           date=day, **counts))
        self.db.flush()

    def lead(self, key, day, name="Lee", **kw):
        from app.models.client import Client

        at = datetime(day.year, day.month, day.day, 18)
        c = Client(id=uuid.uuid4(), org_id=self.org.id, first_name=name, last_name="Test",
                   email=f"{uuid.uuid4().hex[:8]}@example.test", created_at=at, opted_in_at=at,
                   meta={"prospect": {"utm": {"content": self.ids[key]}}} if key else {},
                   **{"lifecycle_state": "engaged", "source_channel": "paid", **kw})
        self.db.add(c)
        self.db.flush()
        return c

    def call(self, client, at, **kw):
        from app.models.client_checkin import ClientCheckIn

        row = ClientCheckIn(org_id=self.org.id, client_id=client.id, event_id=uuid.uuid4().hex, provider="calcom",
                            start_time=at.replace(tzinfo=timezone.utc), attendee_email=client.email, is_sales_call=True,
                            **{"completed": False, "cancelled": False, "no_show": False, **kw})
        self.db.add(row)
        self.db.flush()

    def build(self, day=TODAY):
        return F.build_facts(self.db, self.org, day, now=NOW)


@needs_pg
def test_no_account_or_no_spend(db):
    w = World(db)
    assert w.build()["has_ads"] is False
    from app.models.oauth_token import OAuthToken

    db.query(OAuthToken).filter(OAuthToken.org_id == w.org.id).delete()
    f = w.build()
    from app.services import ads_report_render as R

    assert f["has_ads"] is f["ads_connected"] is False and not R.has_content(f)


@needs_pg
def test_turn_off_blames_the_campaign_once_and_keeps_the_seller(db):
    w = World(db)
    w.account.target_cpr_cents = 5000
    for i in range(4):
        w.spend("win", DAY - timedelta(days=i), 10000, results=5, leads=5, registrations=5)
        w.spend("lose", DAY - timedelta(days=i), 90000, results=5, leads=5, registrations=5)
    for i in range(3):
        c = w.lead("win", DAY - timedelta(days=2), name=f"Buyer{i}")
        w.call(c, datetime(2026, 12, 29, 16 + i), completed=i == 0, no_show=i == 1)
        w.lead("lose", DAY - timedelta(days=2), name=f"Quiet{i}")
    f = w.build()
    assert f["source"] == "sweep"
    assert [(x["level"], x["id"]) for x in f["turn_off"]] == [("campaign", "c-lose")]
    # The typed target is per result, so the bar is the selling campaign's cost per call: $400 / 3.
    assert f["turn_off"][0]["why"] == "3 leads and not one call, at 27.0x what a call costs in the campaigns that book them"
    assert [c["id"] for c in f["staying_on"]] == ["c-win"]
    calls = f["calls_yesterday"]
    assert (calls["booked"], calls["showed"], calls["no_show"], calls["unmarked"], calls["from_ads"]) == (3, 1, 1, 1, 3)
    assert calls["no_shows"][0]["name"].startswith("Buyer1")
    assert calls["no_shows"][0]["note"] is None  # this org has no Fathom, so nothing is claimed
    assert {lv["level"]: len(lv["rows"]) for lv in f["levels"]} == {"campaign": 2, "adset": 2, "ad": 2}
    names = [x["name"] for x in f["follow_ups"]["items"]]
    assert any(n.startswith("Quiet") for n in names)
    assert f["lead_quality"]["total"] == 6 and f["lead_quality"]["booked"] == 3


@needs_pg
def test_leads_without_ad_tags_never_flag_an_ad_for_no_calls(db):
    w = World(db)
    for i in range(4):
        w.spend("win", DAY - timedelta(days=i), 90000, results=5, leads=5)
    for _ in range(4):
        w.call(w.lead(None, DAY - timedelta(days=1)), datetime(2026, 12, 29, 17), completed=True)
    f = w.build()
    assert f["source"] == "meta" and f["turn_off"] == []
    assert f["campaigns"][0]["roas"] is None  # unknown, not 0.00x


@needs_pg
def test_event_totals_are_unknown_when_part_of_the_window_predates_them(db):
    w = World(db)
    w.spend("win", DAY, 10000, registrations=5, results=5)
    w.spend("win", DAY - timedelta(days=1), 10000, results=5, link_clicks=None, landing_page_views=None, leads=None,
            registrations=None, schedules=None, messaging_conversations=None)
    row = w.build()["levels"][0]["rows"][0]
    assert row["values"]["cost_per_registration"] is None and row["values"]["cost_per_result"] == 2000


@needs_pg
def test_other_orgs_numbers_never_leak_in(db):
    a, b = World(db), World(db)
    b.spend("win", DAY, 77700, results=3)
    b.lead("win", DAY)
    assert a.build()["has_ads"] is False
    a.spend("win", DAY, 100, results=1)
    f = a.build()
    assert f["scoreboard"]["spend_cents"] == 100 and f["lead_quality"]["total"] == 0 and f["month"]["spend_cents"] == 100


@needs_pg
def test_a_previous_ad_account_stays_out_of_every_number(db):
    from app.models.meta_ad_account import MetaAdAccount
    from app.models.meta_campaign import MetaCampaign

    w = World(db)
    old = MetaAdAccount(org_id=w.org.id, meta_ad_account_id="act_old", currency="EUR")
    db.add(old)
    db.flush()
    db.query(MetaCampaign).filter(MetaCampaign.org_id == w.org.id, MetaCampaign.meta_campaign_id == "c-lose").update(
        {MetaCampaign.ad_account_id: old.id})
    w.spend("lose", DAY - timedelta(days=5), 99900, results=9)
    w.spend("win", DAY, 1000, results=1)
    f = w.build()
    assert f["since"] == DAY.isoformat() and f["currency"] == "USD"
    assert f["scoreboard"]["spend_cents"] == f["month"]["spend_cents"] == 1000
    assert all([r["id"] for r in lv["rows"]] == [x] for lv, x in zip(f["levels"], ("c-win", "s-win", w.ids["win"])))


@needs_pg
def test_month_to_date_on_the_first_covers_the_finished_month(db):
    w = World(db)
    w.spend("win", date(2026, 11, 30), 5000, results=1)
    w.spend("win", date(2026, 12, 1), 900, results=1)
    m = w.build(date(2026, 12, 1))["month"]
    assert (m["start"], m["end"], m["spend_cents"]) == ("2026-11-01", "2026-11-30", 5000)
    assert m["show_up_pct"] is None and m["aov_cents"] is None and m["conversion_pct"] is None


@needs_pg
def test_render_escapes_names_and_keeps_contact_details_out_of_discord(db):
    w = World(db)
    w.spend("win", DAY, 10000, results=5, leads=5)
    lead = w.lead("win", DAY, name="<i>Mo</i> @everyone", phone="+15550001111", instagram="mo_ig")
    f = w.build()
    subject, body = V.render_email(f, w.org.name)
    assert "Winner &lt;b&gt;" in body and "<i>Mo" not in body
    assert lead.email in body and "Rep & Co Ads Recap: Wed, Dec 30" in subject
    text = "\n".join(e["description"] for m in V.render_discord(f, w.org.name) for e in m)
    assert "\\@everyone" in text and str(lead.id) in text
    for secret in (lead.email, "5550001111", "mo_ig", "mo\\_ig"):
        assert secret not in text


@needs_pg
def test_calls_still_ahead_protect_a_campaign(db):
    w = World(db)
    w.account.target_cpr_cents = 5000
    for key in ("win", "lose"):
        w.spend(key, DAY, 90000, results=4, leads=4)
    for i in range(3):
        w.call(w.lead("win", DAY - timedelta(days=1)), datetime(2026, 12, 29, 16 + i), completed=True)
    ahead = w.lead("lose", DAY - timedelta(days=1))
    w.call(ahead, datetime(2027, 1, 2, 18))
    f = w.build()
    assert f["turn_off"] == [] and f["scoreboard"]["upcoming"] == 1
    assert "1 more coming up" in V.render_email(f, "X")[1]


@needs_pg
def test_evening_activity_lands_on_the_orgs_own_day(db):
    from app.models.client import Client

    w = World(db)
    w.spend("win", DAY, 10000, results=5)
    lead = w.lead("win", DAY)
    evening = datetime(2026, 12, 30, 2)  # 8 PM on Dec 29 in Chicago
    db.query(Client).filter(Client.id == lead.id).update({"created_at": evening, "opted_in_at": evening})
    w.call(lead, evening, completed=True, sale_closed=True)
    f = w.build()
    assert f["lead_quality"]["total"] == 1 and f["calls_yesterday"]["booked"] == f["scoreboard"]["calls"] == 1
    assert [(c["date"], c["new"]) for c in f["closes"]["items"]] == [("2026-12-29", True)]
    assert w.build(TODAY + timedelta(days=1))["closes"]["items"][0]["new"] is False


@needs_pg
def test_follower_and_reach_campaigns_are_not_judged_as_lead_campaigns(db):
    from app.models.meta_ad_set import MetaAdSet

    w = World(db)
    w.account.target_cpr_cents = 1000
    db.query(MetaAdSet).filter(MetaAdSet.org_id == w.org.id, MetaAdSet.meta_adset_id == "s-lose").update(
        {"optimization_goal": "PROFILE_AND_PAGE_ENGAGEMENT"})
    w.spend("win", DAY, 10000, results=5, link_clicks=50)
    w.spend("lose", DAY, 10000, results=3500, link_clicks=10)
    f = w.build()
    week = f["account"]["week"]
    assert week["events"]["cost_per_result"] == 5 and week["values"]["cost_per_result"] == 2000
    assert week["values"]["conversion"] == 10.0 and f["tracking_gap"] is None
    assert all("cost_per_result" not in r["marks"] for lv in f["levels"] for r in lv["rows"])
    db.expire_all()
    from app.models.meta_ad_insight_daily import MetaAdInsightDaily as I
    db.query(I).filter(I.org_id == w.org.id, I.entity_id.in_(["c-lose", "s-lose", w.ids["lose"]])).update({"results": None})
    f = w.build()
    assert f["turn_off"] == []
    assert "not a lead campaign" in V.render_email(f, "X")[1]


@needs_pg
def test_an_ad_in_a_paused_ad_set_is_not_flagged(db):
    from app.models.meta_ad_set import MetaAdSet

    w = World(db)
    w.account.target_cpr_cents = 1000
    w.spend("lose", DAY, 90000)
    assert [x["level"] for x in w.build()["turn_off"]] == ["campaign"]
    db.query(MetaAdSet).filter(MetaAdSet.org_id == w.org.id).update({"effective_status": "PAUSED"})
    db.expire_all()
    f = w.build()
    assert not any(x["level"] in ("adset", "ad") for x in f["turn_off"])
    assert not any(r["active"] for lv in f["levels"][1:] for r in lv["rows"])


def _synced(w, key, day, objective, goal, spend, actions):
    """Rows as the sync stores them: campaign rows know the objective, the others the ad set's goal."""
    from app.models.meta_ad_set import MetaAdSet
    from app.models.meta_campaign import MetaCampaign
    from app.services.meta_ads_sync_service import _upsert_insight_row

    w.db.query(MetaCampaign).filter(MetaCampaign.org_id == w.org.id, MetaCampaign.meta_campaign_id == f"c-{key}").update(
        {"objective": objective})
    w.db.query(MetaAdSet).filter(MetaAdSet.org_id == w.org.id, MetaAdSet.meta_adset_id == f"s-{key}").update(
        {"optimization_goal": goal})
    raw = {"spend": str(spend), "impressions": "1000", "clicks": "50",
           "actions": [{"action_type": k, "value": str(v)} for k, v in actions.items()]}
    for level, eid, g in (("campaign", f"c-{key}", None), ("adset", f"s-{key}", goal), ("ad", w.ids[key], goal)):
        _upsert_insight_row(w.db, w.org.id, level=level, entity_id=eid, day=day, raw=raw, objective=objective,
                            **({"optimization_goal": g} if g else {}))
    w.db.flush()
    w.db.expire_all()


DM = "onsite_conversion.messaging_conversation_started_7d"


@needs_pg
@pytest.mark.parametrize("objective,goal,actions,results", [
    ("OUTCOME_LEADS", "CONVERSATIONS", {DM: 40, "link_click": 100}, 40),
    ("OUTCOME_SALES", "OFFSITE_CONVERSIONS", {"offsite_conversion.fb_pixel_lead": 40, "link_click": 100}, 40),
    ("OUTCOME_ENGAGEMENT", "CONVERSATIONS", {"post_engagement": 800, DM: 20, "link_click": 100}, 20),
])
def test_campaign_results_are_what_its_ad_sets_were_bought_for(db, objective, goal, actions, results):
    w = World(db)
    w.account.target_cpr_cents = 1000
    _synced(w, "win", DAY, objective, goal, 400, actions)
    f = w.build()
    assert f["turn_off"] == []
    assert {r["events"]["cost_per_result"] for lv in f["levels"] for r in lv["rows"]} == {results}
    week = f["account"]["week"]["values"]
    assert week["cost_per_result"] == 40000 // results and week["conversion"] == results
    assert (f["tracking_gap"] or {"results": results})["results"] == results


@needs_pg
def test_a_campaign_with_nothing_tracked_is_flagged(db):
    w = World(db)
    w.account.target_cpr_cents = 1000
    _synced(w, "lose", DAY, "OUTCOME_LEADS", "CONVERSATIONS", 400, {"link_click": 100})
    assert [(x["id"], x["why"][:29]) for x in w.build()["turn_off"]] == [("c-lose", "no results tracked at all, at")]


def _pay(w, client, at, cents):
    from app.models.manual_payment import ManualPayment

    w.db.add(ManualPayment(org_id=w.org.id, client_id=client.id, amount_cents=cents,
                           payment_date=at.replace(tzinfo=timezone.utc)))
    w.db.flush()


@needs_pg
def test_payments_reach_roas_aov_closes_and_the_scale_pick(db):
    from app.models.meta_ad_set import MetaAdSet

    w = World(db)
    for key in ("win", "lose"):
        w.spend(key, DAY, 10000, results=5)
    for i in range(2):
        c = w.lead("win", DAY - timedelta(days=2), name=f"Buyer{i}")
        w.call(c, datetime(2026, 12, 29, 16 + i), completed=True)
        _pay(w, c, datetime(2026, 12, 30, 1), 30000)  # 7 PM on Dec 29 in Chicago
    _pay(w, c, datetime(2026, 12, 30, 2), 5000)  # a second payment: cash, not a new customer
    f = w.build()
    assert f["scoreboard"]["cash_cents"] == 65000 and f["scoreboard"]["roas"] == 3.25
    assert {r["id"]: r["cash_cents"] for r in f["campaigns"]} == {"c-win": 65000, "c-lose": 0}
    m = f["month"]
    assert (m["cash_cents"], m["aov_cents"], m["new_orders"], m["closed"], m["close_pct"]) == (65000, 30000, 2, 2, 100.0)
    assert f["closes"]["total"] == 2 and all(x["new"] for x in f["closes"]["items"])
    tree = F.Structure(db, w.org.id, w.account.id)
    launch = F._insight_sums(db, w.org.id, tree, DAY, DAY)
    attr = F.attribute(db, w.org.id, tree, DAY - timedelta(days=6), DAY)
    assert [p["id"] for p in F.scale(tree, launch, launch, attr, 2.0, {}, [])["picks"]] == ["s-win"]
    assert F.scale(tree, launch, launch, attr, 9.0, {}, [])["picks"] == []
    assert [p["why"] for p in F.scale(tree, launch, launch, attr, 9.0, {"s-lose": "steady"}, [])["picks"]] == ["steady"]
    db.query(MetaAdSet).filter(MetaAdSet.org_id == w.org.id).update({"learning_stage": "LEARNING"})
    db.expire_all()
    learning = F.Structure(db, w.org.id, w.account.id)
    assert F.scale(learning, launch, launch, attr, 2.0, {}, [])["picks"] == []


@needs_pg
def test_a_close_on_the_first_counts_for_an_org_west_of_utc(db):
    w = World(db)
    w.spend("win", date(2026, 12, 1), 1000, results=1)
    c = w.lead("win", date(2026, 12, 1))
    w.call(c, datetime(2026, 12, 1, 16), completed=True, sale_closed=True)
    late = w.lead("win", date(2026, 12, 1))
    w.call(late, datetime(2026, 12, 3, 3), completed=True, sale_closed=True)  # still Dec 2 in Chicago
    m = w.build(date(2026, 12, 2))["month"]
    assert (m["taken"], m["closed"], m["close_pct"]) == (1, 1, 100.0)
    assert w.build(date(2026, 12, 3))["month"]["closed"] == 2


@needs_pg
def test_only_rejected_ads_that_could_be_running_are_listed(db):
    from app.models.meta_ad import MetaAd
    from app.models.meta_campaign import MetaCampaign

    w = World(db)
    w.spend("win", DAY, 1000, results=1)
    db.query(MetaAd).filter(MetaAd.org_id == w.org.id).update({"effective_status": "DISAPPROVED"})
    db.query(MetaCampaign).filter(MetaCampaign.org_id == w.org.id, MetaCampaign.meta_campaign_id == "c-lose").update(
        {"effective_status": "PAUSED"})
    db.expire_all()
    assert w.build()["rejected"] == ["win ad"]


@needs_pg
def test_a_purchase_campaign_shows_its_purchases_not_a_few_leads(db):
    w = World(db)
    _synced(w, "win", DAY, "OUTCOME_SALES", "VALUE", 1000,
            {"purchase": 50, "offsite_conversion.fb_pixel_purchase": 50, "lead": 2, "link_click": 300})
    (line,) = w.build()["campaigns"]
    assert (line["events"], line["event_label"], line["cost_cents"]) == (50, "results", 2000)


@needs_pg
def test_no_show_notes_use_fathom_only_where_the_org_has_it(db):
    from app.models.fathom_call_record import FathomCallRecord

    w = World(db)
    w.spend("win", DAY, 1000, results=1)
    for i, hour in enumerate((16, 20)):
        c = w.lead("win", DAY, name=f"Miss{i}")
        w.call(c, datetime(2026, 12, 29, hour), no_show=True)
        if not i:
            db.add(FathomCallRecord(org_id=w.org.id, client_id=c.id, fathom_recording_id=uuid.uuid4().int >> 70,
                                    meeting_at=datetime(2026, 12, 29, hour, 5, tzinfo=timezone.utc)))
    db.flush()
    notes = [n["note"] for n in w.build()["calls_yesterday"]["no_shows"]]
    assert notes == ["Fathom has a recording around this time, so check it", "no Fathom recording"]


@needs_pg
def test_what_meta_stops_returning_is_archived(db, monkeypatch):
    from app.models.meta_ad import MetaAd
    from app.models.meta_ad_set import MetaAdSet
    from app.models.meta_campaign import MetaCampaign
    from app.services import ads_signal_engine
    from app.services import meta_ads_sync_service as M

    w = World(db)
    for key in ("win", "lose"):
        w.spend(key, DAY, 30000, link_clicks=9)
    adset = db.query(MetaAdSet).filter(MetaAdSet.org_id == w.org.id, MetaAdSet.meta_adset_id == "s-win").one()
    db.add(MetaAd(org_id=w.org.id, ad_set_id=adset.id, meta_ad_id="gone", name="Deleted ad", effective_status="DISAPPROVED"))
    db.flush()
    other = World(db)
    assert w.build()["rejected"] == ["Deleted ad"]

    def rows(*items, complete=True):
        out = M.mac.Rows(items)
        out.complete = complete
        return out

    campaigns = rows({"id": "c-win", "effective_status": "ACTIVE"}, complete=False)
    ads = rows({"id": w.ids["win"], "effective_status": "ACTIVE"}, complete=False)
    monkeypatch.setattr(M.mac, "access_token_for_org", lambda *_a: "x")
    monkeypatch.setattr(M.mac, "list_campaigns", lambda **_k: campaigns)
    monkeypatch.setattr(M.mac, "list_ad_sets", lambda *, campaign_id, token: rows(
        {"id": campaign_id.replace("c-", "s-"), "effective_status": "ACTIVE"}))
    monkeypatch.setattr(M.mac, "list_ads", lambda *, ad_set_id, token: ads if ad_set_id == "s-win" else rows())
    monkeypatch.setattr(M.mac, "get_insights", lambda **_k: rows())
    seen_by_alerts = []
    monkeypatch.setattr(ads_signal_engine, "evaluate_org_alerts", lambda *_a: seen_by_alerts.append({
        m: s for m, s in db.query(MetaAd.meta_ad_id, MetaAd.effective_status).filter(MetaAd.org_id == w.org.id)}))

    def statuses(world):
        return {c.meta_campaign_id: c.effective_status for c in db.query(MetaCampaign).filter(
            MetaCampaign.org_id == world.org.id).populate_existing()}

    # Cut short, so a missing row proves nothing and the report will sync again.
    w.account.full_synced_at = None
    assert M.sync_meta_ads_for_org(db, w.org.id, full=True)["complete"] is False
    assert w.account.full_synced_at is None
    assert statuses(w)["c-lose"] == "ACTIVE" and w.build()["rejected"] == ["Deleted ad"]

    campaigns.complete = ads.complete = True
    assert M.sync_meta_ads_for_org(db, w.org.id, full=True)["complete"]
    assert w.account.full_synced_at is not None
    # The alert rules read each ad's own status, so what sat under the campaign is over as well.
    assert seen_by_alerts[-1] == {w.ids["win"]: "ACTIVE", w.ids["lose"]: "ARCHIVED", "gone": "ARCHIVED"}
    assert statuses(w) == {"c-win": "ACTIVE", "c-lose": "ARCHIVED"}
    assert statuses(other) == {"c-win": "ACTIVE", "c-lose": "ACTIVE"}
    db.expire_all()
    f = w.build()
    assert f["rejected"] == [] and f["scoreboard"]["daily_budget_cents"] == 5000
    assert "c-lose" not in {x["id"] for x in f["turn_off"]}

    # A light sync never lists ads, so it moves the general stamp and not the one the report trusts.
    w.account.full_synced_at = w.account.last_synced_at = None
    assert M.sync_meta_ads_for_org(db, w.org.id)["complete"] is False
    assert w.account.full_synced_at is None and w.account.last_synced_at is not None

    # Out of time: the same.
    clock = iter(range(0, 10**6, 60))
    with monkeypatch.context() as m:
        m.setattr(M.time, "monotonic", lambda: next(clock))
        assert M.sync_meta_ads_for_org(db, w.org.id, full=True)["complete"] is False
    assert w.account.full_synced_at is None

    campaigns.append({"id": "c-lose", "effective_status": "ACTIVE"})  # restored on Meta
    M.sync_meta_ads_for_org(db, w.org.id, full=True)
    assert statuses(w)["c-lose"] == "ACTIVE"


@needs_pg
def test_a_campaign_archived_after_the_last_sync_still_gets_its_last_day(db, monkeypatch):
    from app.models.meta_ad_insight_daily import MetaAdInsightDaily
    from app.services import ads_signal_engine
    from app.services import meta_ads_sync_service as M

    w = World(db)
    today = datetime.now(timezone.utc).date()
    w.spend("lose", today - timedelta(days=1), 1000)
    asked = []

    def rows(*items):
        out = M.mac.Rows(items)
        out.complete = True
        return out

    def insights(*, object_id, level, **_k):
        asked.append((object_id, level))
        if fail and object_id == "c-lose":
            raise M.MetaAdsApiError("gone")
        return rows({"date_start": str(today - timedelta(days=1)), "spend": "500"}) if (
            object_id, level) == ("c-lose", "campaign") else rows()

    monkeypatch.setattr(M.mac, "access_token_for_org", lambda *_a: "x")
    monkeypatch.setattr(M.mac, "list_campaigns", lambda **_k: rows({"id": "c-win", "effective_status": "ACTIVE"}))
    monkeypatch.setattr(M.mac, "list_ad_sets", lambda **_k: rows({"id": "s-win", "effective_status": "ACTIVE"}))
    monkeypatch.setattr(M.mac, "list_ads", lambda **_k: rows({"id": w.ids["win"], "effective_status": "ACTIVE"}))
    monkeypatch.setattr(M.mac, "get_insights", insights)
    monkeypatch.setattr(ads_signal_engine, "evaluate_org_alerts", lambda *_a: None)

    fail = True  # an unreadable deleted campaign does not stop the sync, but it is not whole either
    assert M.sync_meta_ads_for_org(db, w.org.id, full=True)["complete"] is False
    fail = False
    assert M.sync_meta_ads_for_org(db, w.org.id, full=True)["complete"] is True  # archived already, spent this week
    assert ("c-win", "campaign") in asked
    spent = db.query(MetaAdInsightDaily.spend_cents).filter(
        MetaAdInsightDaily.org_id == w.org.id, MetaAdInsightDaily.level == "campaign",
        MetaAdInsightDaily.entity_id == "c-lose").scalar()
    assert spent == 50000

    db.query(MetaAdInsightDaily).filter(MetaAdInsightDaily.org_id == w.org.id).update({"date": today - timedelta(days=20)})
    asked.clear()
    M.sync_meta_ads_for_org(db, w.org.id, full=True)
    assert "c-lose" not in {i for i, _ in asked}


@pytest.mark.parametrize("pages,ids,complete", [
    ([{"data": [{"id": "1"}]}], ["1"], True),
    ([{"data": [{"id": "1"}], "paging": {"next": "https://x/2"}}, {"data": [{"id": "2"}]}], ["1", "2"], True),
    ([{"data": [{"id": "1"}], "paging": {"next": "https://x/2"}}, None], ["1"], False),
    ([{"data": [{"id": "1"}], "paging": {"next": "https://x/2"}}] * 20, ["1"] * 11, False),
    ([{}], [], False),
    ([{"data": []}], [], True),
])
def test_a_meta_list_says_whether_it_is_whole(monkeypatch, pages, ids, complete):
    import httpx

    from app.services import meta_ads_client as C

    left = list(pages)

    def get(_url, **_kw):
        page = left.pop(0)
        return httpx.Response(500, json={}) if page is None else httpx.Response(200, json=page)

    monkeypatch.setattr(C.httpx, "get", get)
    rows = C.list_ads(ad_set_id="s", token="t")
    assert [r["id"] for r in rows] == ids and rows.complete is complete


def test_as_of_converts_times_that_carry_a_zone():
    from zoneinfo import ZoneInfo

    chicago = ZoneInfo("America/Chicago")
    assert V.as_of("2026-12-29T12:10:00", chicago) == V.as_of("2026-12-29T07:10:00-05:00", chicago) == "Dec 29, 6:10 AM"


@pytest.mark.parametrize("codes,expected", [
    ([200], (True, None)), ([429, 200], (True, None)), ([429, 429], (False, "HTTP 429")), ([403], (False, "HTTP 403"))])
def test_discord_post_retries_a_rate_limit_once(monkeypatch, codes, expected):
    from types import SimpleNamespace

    import httpx

    from app.services import discord_notify as D

    left, sent = list(codes), []

    def post(url, headers, json):
        sent.append((url, json))
        return httpx.Response(left.pop(0), json={"retry_after": 0.1})

    monkeypatch.setattr(D, "bot_configured", lambda: True)
    monkeypatch.setattr(D, "_bot_headers", lambda: {})
    monkeypatch.setattr(D, "_get_client", lambda: SimpleNamespace(post=post))
    monkeypatch.setattr(D.time, "sleep", lambda _s: None)
    monkeypatch.setattr(D, "get_channel_mapping", lambda *_a: SimpleNamespace(channel_id="42"))
    assert D.send_discord_embeds(None, uuid.uuid4(), "ads_daily_report", [{"title": "A"}]) == expected
    assert len(sent) == len(codes) and sent[0][0].endswith("/channels/42/messages")
    monkeypatch.setattr(D, "get_channel_mapping", lambda *_a: None)
    assert D.send_discord_embeds(None, uuid.uuid4(), "ads_daily_report", [{}])[0] is False and len(sent) == len(codes)


# ----- settings and sending -------------------------------------------------------------------


def _bare(bag=None, tz="America/Chicago"):
    from types import SimpleNamespace

    return SimpleNamespace(id=uuid.uuid4(), name="Acme", timezone=tz, notification_settings=bag)


def test_on_by_default_and_follows_what_the_org_chose_for_the_old_emails():
    from app.services import ads_report as R

    assert R.get_settings(_bare()) == {"enabled": True, "send_hour": 8, "weekday": 0, "high_priority_only": True,
                                       "email_enabled": True, "recipients": []}
    old = {"pipeline_followups": {"enabled": False, "send_hour": 6, "high_priority_only": False}}
    cfg = R.get_settings(_bare(old))
    assert (cfg["enabled"], cfg["send_hour"], cfg["high_priority_only"]) == (True, 6, False)
    old["org_report"] = {"enabled": False, "weekday": 4, "send_hour": "x"}
    cfg = R.get_settings(_bare(old))
    assert (cfg["enabled"], cfg["weekday"], cfg["send_hour"]) == (True, 4, 6)
    off = _bare({**old, "ads_report": {"enabled": False, "weekday": 99, "send_hour": True}})
    cfg = R.get_settings(off)  # its own settings win, and junk is ignored or clamped
    assert (cfg["enabled"], cfg["weekday"], cfg["send_hour"]) == (False, 6, 6) and R.due_date(off, NOW) is None


def test_due_only_in_the_hours_after_the_send_time():
    from app.services import ads_report as R

    org = _bare()  # 8 AM in Chicago is 14:00 UTC
    assert R.due_date(org, datetime(2026, 12, 30, 13, 59)) is None
    assert R.due_date(org, datetime(2026, 12, 30, 14, 0)) == TODAY
    assert R.due_date(org, datetime(2026, 12, 30, 19, 59)) == TODAY
    assert R.due_date(org, datetime(2026, 12, 30, 20, 0)) is None  # an evening deploy sends nothing until tomorrow
    assert R.due_date(_bare(tz="Not/AZone"), datetime(2026, 12, 30, 9)) == TODAY


def test_turning_on_late_starts_tomorrow():
    from app.services import ads_report as R

    org = _bare({"ads_report": {"enabled": False}, "funnel_leads": {"x": 1}})
    R.merge_settings(org, {"enabled": True}, now=NOW)  # 9 AM, after the 8 AM send
    assert org.notification_settings["funnel_leads"] == {"x": 1}
    assert R.due_date(org, NOW) is None
    assert R.due_date(org, NOW + timedelta(days=1)) == TODAY + timedelta(days=1)
    assert R.due_date(org, NOW + timedelta(hours=22)) is None  # 7 AM tomorrow
    for bad in ({"recipients": ["not an email"]}, {"weekday": 7}, {"send_hour": -1}):
        with pytest.raises(ValueError):
            R.merge_settings(org, bad, now=NOW)
    assert R.merge_settings(org, {"recipients": [" A@b.test", "a@b.test"]}, now=NOW)["recipients"] == ["a@b.test"]


@pytest.fixture()
def sending(db, monkeypatch):
    """An enabled org with spend, a Discord channel, and fakes in place of Brevo and Discord."""
    from app.models.ads_daily_report import AdsDailyReport
    from app.services import ads_report as R
    from app.services import discord_notify, funnel_lead_notifications

    w = World(db, {"enabled": True, "send_hour": 8, "weekday": 0, "recipients": ["a@b.test"]})
    w.spend("win", DAY, 10000, results=5)
    w.R, w.emails, w.posts, w.discord_ok, w.email_ok = R, [], [], [], True
    monkeypatch.setattr(funnel_lead_notifications, "_brevo_configured", lambda: True)
    monkeypatch.setattr(R, "NEW_CLAIMS_WITHOUT_QUEUE", 1000)  # the database may hold other orgs, all due too
    monkeypatch.setattr(R, "NEW_CLAIMS_PER_PASS", 1000)
    monkeypatch.setattr(R, "send_html", lambda s, b, to: w.emails.append(to) or (len(to) if w.email_ok else 0))
    monkeypatch.setattr(discord_notify, "get_channel_mapping", lambda *_a: object())

    def post(_db, _org, _event, embeds):
        result = w.discord_ok.pop(0) if w.discord_ok else (True, None)
        if result[0]:
            w.posts.append(embeds)
        return result

    monkeypatch.setattr(discord_notify, "send_discord_embeds", post)
    w.queue = []

    def flush(now):
        w.queue.clear()
        R.flush_due_ads_reports(db, now=now, schedule=lambda rid, n: w.queue.append((rid, n)))
        return [q for q in w.queue if db.get(AdsDailyReport, q[0]).org_id == w.org.id]

    w.flush = flush
    w.row = lambda: db.query(AdsDailyReport).filter(AdsDailyReport.org_id == w.org.id).populate_existing().one()
    return w


@needs_pg
def test_claimed_once_and_a_job_queued_twice_sends_once(db, sending):
    w = sending
    (job,) = w.flush(NOW)
    assert w.flush(NOW + timedelta(minutes=1)) == []
    assert w.R.run_report(db, *job, now=NOW) == "sent"
    assert w.R.run_report(db, *job, now=NOW) is None
    row = w.row()
    assert (row.email_status, row.discord_status, row.status) == ("sent", "sent", "sent")
    assert w.emails == [["a@b.test"]] and len(w.posts) == len(row.discord_messages)
    assert w.flush(NOW + timedelta(hours=2)) == []


@needs_pg
def test_discord_retry_continues_without_a_second_email(db, sending):
    w = sending
    w.discord_ok = [(False, "HTTP 503")]
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "generated"
    assert w.emails and not w.posts and w.row().discord_status == "pending"
    (job,) = w.flush(NOW + timedelta(minutes=10))
    assert w.R.run_report(db, *job, now=NOW) == "sent"
    assert len(w.emails) == 1 and len(w.posts) == len(w.row().discord_messages)


@needs_pg
def test_lost_channel_does_not_retry_and_email_still_goes(db, sending):
    w = sending
    w.discord_ok = [(False, "HTTP 403")]
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "sent"
    row = w.row()
    assert row.discord_status == "failed" and "HTTP 403" in row.error and len(w.emails) == 1


@needs_pg
def test_gives_up_after_the_last_try(db, sending):
    w = sending
    w.email_ok = False
    (job,) = w.flush(NOW)
    now = NOW
    for _ in range(w.R.MAX_RUNS):
        w.R.run_report(db, *job, now=now)
        now += timedelta(hours=1)
        got = w.flush(now)
        job = got[0] if got else job
    row = w.row()
    assert row.email_status == "failed" and row.discord_status == "sent" and row.run_no == w.R.MAX_RUNS
    assert len(w.posts) == len(row.discord_messages)


@needs_pg
def test_a_crash_on_the_last_try_is_settled_by_the_next_pass(db, sending):
    w = sending
    (job,) = w.flush(NOW)
    row = w.row()
    row.run_no, row.status, row.email_status, row.next_attempt_at = w.R.MAX_RUNS, "generated", "sent", NOW
    db.flush()
    assert w.flush(NOW + timedelta(minutes=1)) == []
    row = w.row()
    assert (row.status, row.email_status, row.discord_status) == ("sent", "sent", "failed")
    assert row.error == "stopped before it was finished" and row.next_attempt_at is None


@needs_pg
def test_a_report_that_cannot_be_built_retries_then_fails(db, sending, monkeypatch):
    w = sending

    def broken(*_a, **_k):
        raise ValueError("bad row")

    monkeypatch.setattr(w.R, "build", broken)
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "pending"
    assert w.row().next_attempt_at.replace(tzinfo=None) == NOW + timedelta(minutes=5)
    for n in range(1, w.R.MAX_RUNS):
        db.expire_all()  # as a real commit does
        state = w.R.run_report(db, job[0], n, now=NOW)
    row = w.row()
    assert state == row.status == "failed" and row.error == "build failed: ValueError"
    assert w.emails == [] and w.posts == []


@needs_pg
def test_stale_numbers_are_synced_or_dated(db, sending, monkeypatch):
    from app.services import meta_ads_sync_service
    from app.services.meta_ads_client import MetaAdsApiError

    w = sending
    w.account.full_synced_at = datetime(2026, 12, 29, 12, 10)
    db.flush()

    def fail(*_a, **_k):
        raise MetaAdsApiError("meta down")

    monkeypatch.setattr(meta_ads_sync_service, "sync_meta_ads_for_org", fail)
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "sent"
    assert "Meta could not be reached, so ad numbers are as of Dec 29, 6:10 AM" in w.row().html

    def ours(*_a, **_k):
        raise RuntimeError("our bug")

    monkeypatch.setattr(meta_ads_sync_service, "sync_meta_ads_for_org", ours)
    assert w.R.refresh_ads(db, w.org, TODAY).startswith("The ad numbers could not be refreshed, so")


@needs_pg
def test_an_expired_connection_is_named_even_when_there_is_no_spend(db, sending, monkeypatch):
    from app.services import meta_ads_sync_service
    from app.services.meta_ads_client import MetaAdsAuthError

    w = sending
    w.account.full_synced_at = datetime(2026, 12, 29, 12, 10)
    db.flush()

    def expired(*_a, **_k):
        raise MetaAdsAuthError("expired")

    monkeypatch.setattr(meta_ads_sync_service, "sync_meta_ads_for_org", expired)
    later = NOW + timedelta(days=20)
    (job,) = w.flush(later)
    assert w.R.run_report(db, *job, now=later) == "skipped"
    assert "no ads, calls" in w.row().error and "needs to be reconnected" in w.row().error


@needs_pg
def test_its_own_sync_lists_ads_and_says_when_it_ran_short(db, sending, monkeypatch):
    from app.services import meta_ads_sync_service

    w, calls = sending, []
    w.account.full_synced_at = datetime(2026, 12, 30, 6, 30)  # 12:30 AM: an account further west is still on Dec 29
    db.flush()
    monkeypatch.setattr(meta_ads_sync_service, "sync_meta_ads_for_org",
                        lambda _db, _org, **kw: calls.append(kw) or {"complete": len(calls) > 1})
    assert "may be incomplete" in w.R.refresh_ads(db, w.org, TODAY)
    assert w.R.refresh_ads(db, w.org, TODAY) is None
    assert calls == [{"full": True}] * 2
    w.account.full_synced_at = datetime(2026, 12, 30, 10)
    db.flush()
    assert w.R.refresh_ads(db, w.org, TODAY) is None and len(calls) == 2


@needs_pg
def test_turned_off_between_tries_sends_nothing_more(db, sending):
    w = sending
    w.discord_ok = [(False, "HTTP 503")]
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "generated"
    (job,) = w.flush(NOW + timedelta(minutes=10))
    w.R.merge_settings(w.org, {"enabled": False}, now=NOW)
    db.flush()
    assert w.R.run_report(db, *job, now=NOW) == "sent"  # the email had gone out
    assert w.row().discord_status == "skipped" and not w.posts and len(w.emails) == 1


@needs_pg
def test_a_partly_delivered_email_is_recorded(db, sending, monkeypatch):
    w = sending
    w.R.merge_settings(w.org, {"recipients": ["a@b.test", "c@b.test"]}, now=NOW)
    db.flush()
    monkeypatch.setattr(w.R, "send_html", lambda *_a: 1)
    w.discord_ok = [(False, "HTTP 503")]
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "generated"
    (job,) = w.flush(NOW + timedelta(minutes=10))
    assert w.R.run_report(db, *job, now=NOW) == "sent"
    assert w.row().error == "email reached 1 of 2 recipients"


def _no_recent_spend(w):
    from app.models.meta_ad_insight_daily import MetaAdInsightDaily

    w.db.query(MetaAdInsightDaily).filter(MetaAdInsightDaily.org_id == w.org.id).update(
        {MetaAdInsightDaily.date: DAY - timedelta(days=40)})


def _cold(w, name, day=DAY, priority="high", state="cold_lead"):
    """A lead whose card an automation moved to Cold on `day`."""
    from app.models.pipeline_notification import PipelineNotification, PipelineNotificationKind

    c = w.lead(None, DAY - timedelta(days=30), name=name, source_channel="organic", lifecycle_state=state)
    w.db.add(PipelineNotification(org_id=w.org.id, client_id=c.id, kind=PipelineNotificationKind.WENT_COLD,
                                  priority=priority, title="went cold", transition_date=day))
    w.db.flush()
    return c


@needs_pg
def test_an_org_with_nothing_to_say_is_skipped(db, sending):
    w = sending
    _no_recent_spend(w)
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "skipped"
    assert not w.emails and not w.posts and w.row().error == "no ads, calls, follow-ups or activity this month"


@needs_pg
def test_nothing_is_built_for_an_org_nobody_would_hear_about(db, sending, monkeypatch):
    from app.services import discord_notify

    w = sending
    monkeypatch.setattr(discord_notify, "get_channel_mapping", lambda *_a: None)
    w.R.merge_settings(w.org, {"email_enabled": False}, now=NOW)
    db.flush()
    monkeypatch.setattr(w.R, "build", lambda *_a, **_k: pytest.fail("built"))
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "skipped"
    assert "nowhere to send it" in w.row().error


@needs_pg
def test_empty_sections_are_left_out(db, sending):
    w = sending
    _no_recent_spend(w)
    db.delete(w.account)  # no ads connected at all
    _cold(w, "Quiet")
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "sent"
    row = w.row()
    embeds = [e for m in row.discord_messages for e in m]
    assert [e["title"] for e in embeds] == ["Rep & Co Daily Recap: Wed, Dec 30 · Follow up with"]
    text = embeds[0]["description"]
    for part in (row.html, text):
        assert "Quiet Test" in part
        for empty in ("Scoreboard", "calendar", "no-shows", "Month to Date", "ads", "Ads", "ROAS", "This week"):
            assert empty not in part


@needs_pg
def test_a_report_with_only_a_note_or_a_week_still_renders(db, sending, monkeypatch):
    from app.services import ads_report_render as render

    w = sending
    _no_recent_spend(w)
    f = w.R.facts_mod.build_facts(db, w.org, TODAY, now=NOW)
    assert not render.has_content(f)
    week = {"html": "<p>Roadmap starts Jan 5.</p>", "lines": []}
    ((embed,),) = render.render_discord(f, "Acme", None, week)
    assert "Acme Daily Recap" in embed["title"] and "Open your pipeline" in embed["description"]

    w.spend("win", date(2026, 12, 2), 50000)  # older than a week: only the note is news
    monkeypatch.setattr(w.R, "refresh_ads", lambda *_a: "The Meta connection has expired.")
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "sent"
    assert "connection has expired" in w.row().html
    assert "connection has expired" in w.row().discord_messages[0][0]["description"]


@needs_pg
def test_the_old_weekly_email_of_the_same_morning_is_not_repeated(db, sending, weekly_llm):
    from app.models.org_report import OrgReport

    w = sending
    w.R.merge_settings(w.org, {"weekday": TODAY.weekday()}, now=NOW)
    db.flush()
    assert "This week (" in w.R.build(db, w.org, TODAY, now=NOW)["html"]
    db.add(OrgReport(org_id=w.org.id, period_start=TODAY - timedelta(days=7), period_end=TODAY - timedelta(days=1), status="sent"))
    db.flush()
    assert "This week (" not in (w.R.build(db, w.org, TODAY, now=NOW).get("html") or "")


@needs_pg
def test_without_recent_ads_the_rest_still_goes_out(db, sending):
    w = sending
    _no_recent_spend(w)
    lead = _cold(w, "Quiet")
    w.call(lead, datetime(2026, 12, 29, 17), no_show=True)
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "sent"
    row = w.row()
    text = "\n".join(e["title"] + "\n" + e["description"] for m in row.discord_messages for e in m)
    assert "Rep & Co Daily Recap: Wed, Dec 30" in row.subject and "ROAS" not in row.subject
    for part in (row.html, text):
        assert "1 booked" in part and "Quiet Test" in part and "went cold" in part and "no-shows" in part
        assert "Month to Date" in part and "No ad spend in the last 7 days, so ads are left out." in part
        for ads_only in ("Campaigns", "Turn off?", "Lead quality", "Cost comparison", "from ads", "ROAS"):
            assert ads_only not in part
    assert lead.email in row.html and lead.email not in text


@needs_pg
def test_follow_ups_honour_the_priority_setting_and_show_the_newest_first(db):
    w, other = World(db), World(db)
    w.spend("win", DAY, 10000, results=5)
    _cold(w, "Older", DAY - timedelta(days=3))
    _cold(w, "Morning", TODAY)  # moved today, before the report
    _cold(w, "Normal", priority="normal")
    _cold(w, "Rebooked", state="active")
    _cold(other, "Stranger")

    def names(high_only):
        f = F.build_facts(db, w.org, TODAY, now=NOW, high_only=high_only)
        return [x["name"].split()[0] for x in f["follow_ups"]["items"]]

    assert names(True) == ["Morning", "Older"]
    assert names(False) == ["Morning", "Older", "Normal"]


@pytest.fixture()
def weekly_llm(monkeypatch):
    """Two sections with data and a model that answers; returns the calls it got."""
    from app.services import org_report, org_report_ai
    from app.services.org_report_facts import OK, UNAVAILABLE, Fact, Section

    calls = []
    monkeypatch.setattr(org_report, "build_sections", lambda *_a, **_k: [
        Section("kpis", OK, extra={"baseline_window": "Nov 25 to Dec 22"}, facts=[Fact("K1", "kpi", "K1: 9 calls", {
            "label": "Calls <b>", "value": 9.0, "kind": "int", "aggregation": "sum", "baseline": 6.0, "delta_pct": 50.0})]),
        Section("leads", UNAVAILABLE), Section("content", UNAVAILABLE), Section("roadmap", UNAVAILABLE)])

    def generate(_sections, **_kw):
        calls.append(1)
        return ({"action_items": [{"title": "Fix <it>", "detail": "Now", "facts": ["K1"], "sops": []}]},
                {"prompt_version": "v9", "model": "m", "error": None, "dropped": {}})

    monkeypatch.setattr(org_report_ai, "generate", generate)
    return calls


@needs_pg
def test_the_weekly_part_comes_on_the_chosen_day_only(db, sending, weekly_llm):
    w = sending
    assert "This week (" not in w.R.build(db, w.org, TODAY, now=NOW)["html"] and not weekly_llm
    w.R.merge_settings(w.org, {"weekday": 2}, now=NOW)  # Dec 30 is a Wednesday
    db.flush()
    w.discord_ok = [(False, "HTTP 503")]
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "generated"
    (job,) = w.flush(NOW + timedelta(minutes=10))
    assert w.R.run_report(db, *job, now=NOW) == "sent"
    row = w.row()
    assert len(weekly_llm) == 1 and len(w.emails) == 1  # a retry sends what was built
    assert "This week (Dec 23 to Dec 29)" in row.html and "Fix &lt;it&gt;" in row.html and "+50%" in row.html
    assert row.html.index("Scoreboard") < row.html.index("This week (")
    text = "\n".join(e["description"] for m in row.discord_messages for e in m)
    assert "Fix \\<it\\>: Now" in text and "(+50% vs the prior 4 weeks)" in text
    assert row.facts["week"]["ai"]["prompt_version"] == "v9"


@needs_pg
def test_a_missed_weekly_part_comes_the_day_after_and_only_then(db, sending, weekly_llm):
    from app.models.org_report import OrgReport

    w = sending
    w.R.merge_settings(w.org, {"weekday": 1}, now=NOW)  # Tuesday; TODAY is Wednesday
    db.flush()

    def has_week(day=TODAY):
        return "This week (" in w.R.build(db, w.org, day, now=NOW)["html"]

    assert has_week() and not has_week(TODAY + timedelta(days=1))
    (job,) = w.flush(NOW)
    w.R.run_report(db, *job, now=NOW)
    row = w.row()
    row.report_date = TODAY - timedelta(days=1)  # Tuesday's report had it
    db.flush()
    assert not has_week()
    row.facts = {k: v for k, v in row.facts.items() if k != "week"}
    db.flush()
    assert has_week()
    row.facts, row.status = {**row.facts, "week": {}}, "failed"
    old = OrgReport(org_id=w.org.id, period_start=DAY - timedelta(days=7), period_end=DAY - timedelta(days=1), status="failed")
    db.add(old)
    db.flush()
    assert has_week()  # neither reached anyone
    old.status = "sent"
    db.flush()
    assert not has_week()  # the old weekly email went out yesterday


@needs_pg
def test_stale_ad_data_is_not_called_no_spend(db, sending, monkeypatch):
    w = sending
    _no_recent_spend(w)
    w.spend("win", date(2026, 12, 2), 50000)
    _cold(w, "Quiet")
    monkeypatch.setattr(w.R, "refresh_ads", lambda *_a: "The Meta connection has expired.")
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "sent"
    html = w.row().html
    assert "No ad data for the last 7 days" in html and "No ad spend" not in html and "ROAS" not in html


@needs_pg
def test_a_broken_weekly_part_does_not_stop_the_daily_one(db, sending, monkeypatch):
    from app.services import org_report

    w = sending
    w.R.merge_settings(w.org, {"weekday": 2}, now=NOW)
    db.flush()
    monkeypatch.setattr(org_report, "build_sections", lambda *_a, **_k: 1 / 0)
    (job,) = w.flush(NOW)
    assert w.R.run_report(db, *job, now=NOW) == "sent" and "This week (" not in w.row().html


@needs_pg
def test_claims_are_capped_without_the_queue(db, sending, monkeypatch):
    from app.models.ads_daily_report import AdsDailyReport

    w = sending
    monkeypatch.setattr(w.R, "NEW_CLAIMS_WITHOUT_QUEUE", 2)
    monkeypatch.setattr(w.R, "long_jobs_enabled", lambda: False)
    before = db.query(AdsDailyReport).count()
    for _ in range(3):
        World(db)
    w.flush(NOW)
    assert db.query(AdsDailyReport).count() == before + 2


@needs_pg
def test_losing_an_insert_race_keeps_the_rest_of_the_sync(db, monkeypatch):
    from app.models.meta_ad_insight_daily import MetaAdInsightDaily as I
    from app.services.meta_ads_sync_service import _upsert_insight_row

    w = World(db)
    w.spend("win", DAY, 100)
    w.account.account_name = "changed by this sync"
    real, hidden = db.query, []

    def query(*a):  # the first look misses the row another sync has just written
        q = real(*a)
        if a == (I,) and not hidden:
            hidden.append(1)
            return q.filter(I.entity_id == "nothing")
        return q

    monkeypatch.setattr(db, "query", query)
    _upsert_insight_row(db, w.org.id, level="campaign", entity_id="c-win", day=DAY, raw={"spend": "7"})
    rows = real(I).filter(I.org_id == w.org.id, I.level == "campaign").all()
    assert [r.spend_cents for r in rows] == [700] and w.account.account_name == "changed by this sync"


# ----- API ------------------------------------------------------------------------------------


def _client(db, org, role, selected=None):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.api import ads_reports
    from app.api.deps import get_current_user
    from app.db.session import get_db
    from app.models.user import User, UserRole

    u = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test", role=getattr(UserRole, role))
    db.add(u)
    db.flush()
    if selected:
        u.selected_org_id = selected
    app = FastAPI()
    app.include_router(ads_reports.router, prefix="/ads-reports")
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: u
    return TestClient(app)


@needs_pg
def test_api_roles_validation_and_merge(db):
    w = World(db)
    w.org.notification_settings = {"funnel_leads": {"recipients": ["keep@b.test"]}}
    db.flush()
    member, admin = _client(db, w.org, "MEMBER"), _client(db, w.org, "ADMIN")
    r = member.get("/ads-reports/settings")
    assert r.status_code == 200 and r.json()["enabled"] is True and r.json()["ads_connected"] is True
    assert member.patch("/ads-reports/settings", json={"enabled": True}).status_code == 403
    assert member.post("/ads-reports/test").status_code == 403
    assert member.get("/ads-reports/latest").status_code == 403
    r = admin.patch("/ads-reports/settings", json={"enabled": True, "send_hour": 7, "recipients": ["X@b.test"]})
    assert r.status_code == 200, r.text
    assert (r.json()["enabled"], r.json()["send_hour"], r.json()["recipients"]) == (True, 7, ["x@b.test"])
    assert w.org.notification_settings["funnel_leads"] == {"recipients": ["keep@b.test"]}
    assert admin.get("/ads-reports/settings").json()["recipients"] == ["x@b.test"]
    assert member.get("/ads-reports/settings").json()["recipients"] == []  # other people's addresses
    assert admin.patch("/ads-reports/settings", json={"send_hour": 24}).status_code == 422
    assert admin.patch("/ads-reports/settings", json={"recipients": ["nope"]}).status_code == 400
    assert admin.get("/ads-reports/latest").json() is None


@needs_pg
def test_api_test_send_and_active_org(db, sending, monkeypatch):
    from app.services import discord_notify, org_report

    w, other = sending, World(db)
    monkeypatch.setattr(discord_notify, "bot_configured", lambda: True)
    monkeypatch.setattr(org_report, "send_html", lambda s, _b, to: w.emails.append((s, to)) or len(to))
    admin = _client(db, w.org, "ADMIN")
    w.discord_ok = [(False, "HTTP 503")]
    r = admin.post("/ads-reports/test").json()
    assert r["success"] is False and "1 email recipient" in r["message"] and "Failed: Discord" in r["message"]
    r = admin.post("/ads-reports/test").json()
    assert r["success"] is True and w.emails[-1][0].startswith("[Test]") and w.posts[0][0]["title"].startswith("[Test]")
    monkeypatch.setattr(discord_notify, "get_channel_mapping", lambda *_a: None)
    w.R.merge_settings(w.org, {"email_enabled": False}, now=NOW)
    db.flush()
    assert "Nowhere to send it" in admin.post("/ads-reports/test").json()["message"]
    # A member of another org who switched to this one sees this one's settings.
    guest = _client(db, other.org, "MEMBER", selected=w.org.id)
    assert guest.get("/ads-reports/settings").json()["enabled"] is True


@needs_pg
def test_old_settings_routes_change_the_one_report(db, sending):
    """The settings page from before the merge keeps working until browsers load the new one."""
    from app.api import org_reports, pipeline_notifications

    w = sending
    admin, member = _client(db, w.org, "ADMIN"), _client(db, w.org, "MEMBER")
    for c in (admin, member):
        c.app.include_router(org_reports.router, prefix="/org-reports")
        c.app.include_router(pipeline_notifications.router, prefix="/pipeline-notifications")
    r = admin.patch("/org-reports/settings", json={"weekday": 3, "send_hour": 9})
    assert r.status_code == 200 and (r.json()["weekday"], r.json()["send_hour"], r.json()["enabled"]) == (3, 9, True)
    r = admin.patch("/pipeline-notifications/settings", json={"high_priority_only": False})
    assert r.json() == {"enabled": True, "high_priority_only": False, "send_hour": 9}
    got = admin.get("/ads-reports/settings").json()
    assert (got["weekday"], got["high_priority_only"], got["recipients"]) == (3, False, ["a@b.test"])
    for path in ("/org-reports", "/pipeline-notifications"):
        assert member.get(f"{path}/settings").status_code == 200
        assert member.patch(f"{path}/settings", json={"enabled": False}).status_code == 403
    assert member.post("/org-reports/test").status_code == member.post("/pipeline-notifications/settings/test").status_code == 403
    assert admin.get("/org-reports/latest").json() is None

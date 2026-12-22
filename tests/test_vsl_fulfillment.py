"""Native fulfillment VSL delivery: tiers, triggers, cooldown, dispatch, redirect."""
from __future__ import annotations

import uuid
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from app.core.consulting import CONSULTING, DFY, RETAINER
from app.models.client import LifecycleState
from app.models.vsl_fulfillment import (
    VslFulfillmentPath,
    VslTouchKind,
    VslTriggerReason,
)
from app.services import vsl_fulfillment as vf


def _org(**kwargs):
    defaults = dict(
        id=uuid.uuid4(),
        name="Acme Coaching",
        consulting_tier=CONSULTING,
        program_start_date=date(2026, 1, 1),
        program_end_date=date(2026, 6, 30),
    )
    defaults.update(kwargs)
    return SimpleNamespace(**defaults)


def _client(**kwargs):
    defaults = dict(
        id=uuid.uuid4(),
        org_id=uuid.uuid4(),
        email="client@example.com",
        first_name="Alex",
        last_name="Example",
        lifecycle_state=LifecycleState.ACTIVE,
        meta={"discord_channel_id": "chan-private-1"},
        program_start_date=datetime(2026, 1, 1),
        program_end_date=datetime(2026, 6, 30),
    )
    defaults.update(kwargs)
    return SimpleNamespace(**defaults)


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------


def test_path_for_offer_tier():
    assert vf.path_for_offer_tier(CONSULTING) == VslFulfillmentPath.CONSULTING_TO_DFY.value
    assert vf.path_for_offer_tier(DFY) == VslFulfillmentPath.DFY_TO_RETAINER.value
    assert vf.path_for_offer_tier(RETAINER) is None
    assert vf.path_for_offer_tier(None) is None
    assert vf.path_for_offer_tier("pro_consulting") == VslFulfillmentPath.CONSULTING_TO_DFY.value


def test_vsl_url_for_path_noop_when_unset(monkeypatch):
    monkeypatch.setattr(vf.settings, "VSL_FULFILLMENT_CONSULTING_TO_DFY_URL", None)
    monkeypatch.setattr(vf.settings, "VSL_FULFILLMENT_DFY_TO_RETAINER_URL", "  ")
    assert vf.vsl_url_for_path(VslFulfillmentPath.CONSULTING_TO_DFY.value) is None
    assert vf.vsl_url_for_path(VslFulfillmentPath.DFY_TO_RETAINER.value) is None


def test_vsl_url_for_path_reads_settings(monkeypatch):
    monkeypatch.setattr(
        vf.settings, "VSL_FULFILLMENT_CONSULTING_TO_DFY_URL", "https://vsl.example/dfy"
    )
    assert vf.vsl_url_for_path(VslFulfillmentPath.CONSULTING_TO_DFY.value) == "https://vsl.example/dfy"


def test_pacing_big_month_requires_day_10_and_thresholds():
    # Day 9 — blocked
    now = datetime(2026, 3, 9, 12, 0, 0)
    assert vf.pacing_big_month(4000.0, 2000.0, now=now) is False
    # Day 15 — projected = 5000/15*31 ≈ 10333; prior 2000 * 1.3 = 2600 → pass
    now = datetime(2026, 3, 15, 12, 0, 0)
    assert vf.pacing_big_month(5000.0, 2000.0, now=now) is True
    # Projected under $5k floor
    assert vf.pacing_big_month(1000.0, 100.0, now=now) is False
    # Projected under 130% of prior
    assert vf.pacing_big_month(5000.0, 10000.0, now=now) is False


def test_insight_win_signal():
    assert vf._insight_has_win_signal({"wins": ["closed 10k"], "opportunity_tags": []})
    assert vf._insight_has_win_signal({"wins": [], "opportunity_tags": ["upsell"]})
    assert vf._insight_has_win_signal({"wins": [], "opportunity_tags": ["testimonial"]})
    assert not vf._insight_has_win_signal({"wins": [], "opportunity_tags": ["referral"]})
    assert not vf._insight_has_win_signal({})


def test_cycle_key_prefers_program_end():
    org = _org(program_end_date=date(2026, 6, 30), program_start_date=date(2026, 1, 1))
    assert vf.cycle_key_for(org) == "end:2026-06-30"
    org2 = _org(program_end_date=None, program_start_date=date(2026, 1, 1))
    assert vf.cycle_key_for(org2) == "start:2026-01-01"
    org3 = _org(program_end_date=None, program_start_date=None)
    assert vf.cycle_key_for(org3) == "open"


def test_days_until_and_program_day():
    org = _org(program_start_date=date(2026, 1, 1), program_end_date=date(2026, 4, 1))
    assert vf.days_until_program_end(org, today=date(2026, 3, 2)) == 30
    assert vf.days_until_program_end(org, today=date(2026, 3, 18)) == 14
    assert vf.program_day_number(org, today=date(2026, 2, 14)) == 45


# ---------------------------------------------------------------------------
# Guardrails / cooldown
# ---------------------------------------------------------------------------


def test_is_active_paying_requires_lifecycle_and_payment():
    db = MagicMock()
    client = _client(lifecycle_state=LifecycleState.ENGAGED)
    with patch(
        "app.services.client_automation.client_has_recorded_payment", return_value=True
    ):
        assert vf.is_active_paying_client(db, client) is False

    client = _client(lifecycle_state=LifecycleState.ACTIVE)
    with patch(
        "app.services.client_automation.client_has_recorded_payment", return_value=False
    ):
        assert vf.is_active_paying_client(db, client) is False

    client = _client(lifecycle_state=LifecycleState.OFFBOARDING)
    with patch(
        "app.services.client_automation.client_has_recorded_payment", return_value=True
    ):
        assert vf.is_active_paying_client(db, client) is True


def test_can_send_touch_cooldown_and_max_two():
    db = MagicMock()
    org_id = uuid.uuid4()
    path = VslFulfillmentPath.CONSULTING_TO_DFY.value
    cycle = "end:2026-06-30"
    now = datetime(2026, 3, 15)

    with patch.object(vf, "touches_in_cycle", return_value=[]), patch.object(
        vf, "cooldown_blocks", return_value=True
    ):
        ok, why = vf.can_send_touch(
            db, org_id=org_id, path=path, cycle_key=cycle, touch_kind="initial", now=now
        )
        assert ok is False
        assert "cooldown" in why

    initial = SimpleNamespace(
        touch_kind="initial", clicked_at=None, booked_at=None, created_at=now
    )
    with patch.object(vf, "touches_in_cycle", return_value=[initial]), patch.object(
        vf, "cooldown_blocks", return_value=False
    ):
        ok, _ = vf.can_send_touch(
            db, org_id=org_id, path=path, cycle_key=cycle, touch_kind="initial", now=now
        )
        assert ok is False
        ok, why = vf.can_send_touch(
            db, org_id=org_id, path=path, cycle_key=cycle, touch_kind="t14_nudge", now=now
        )
        assert ok is True

    clicked = SimpleNamespace(
        touch_kind="initial", clicked_at=now, booked_at=None, created_at=now
    )
    with patch.object(vf, "touches_in_cycle", return_value=[clicked]):
        ok, why = vf.can_send_touch(
            db, org_id=org_id, path=path, cycle_key=cycle, touch_kind="t14_nudge", now=now
        )
        assert ok is False
        assert "clicked" in why


# ---------------------------------------------------------------------------
# deliver_vsl
# ---------------------------------------------------------------------------


def test_deliver_vsl_noop_without_url(monkeypatch):
    monkeypatch.setattr(vf.settings, "VSL_FULFILLMENT_CONSULTING_TO_DFY_URL", None)
    db = MagicMock()
    assert (
        vf.deliver_vsl(
            db,
            client=_client(),
            org=_org(),
            path=VslFulfillmentPath.CONSULTING_TO_DFY.value,
            trigger_reason=VslTriggerReason.WIN_LOGGED.value,
        )
        is None
    )


def test_deliver_vsl_suppresses_wrong_tier(monkeypatch):
    monkeypatch.setattr(
        vf.settings, "VSL_FULFILLMENT_CONSULTING_TO_DFY_URL", "https://vsl.example/dfy"
    )
    db = MagicMock()
    # Path 1 must not fire for DFY orgs
    row = vf.deliver_vsl(
        db,
        client=_client(),
        org=_org(consulting_tier=DFY),
        path=VslFulfillmentPath.CONSULTING_TO_DFY.value,
        trigger_reason=VslTriggerReason.WIN_LOGGED.value,
    )
    assert row is None
    # Retainer suppressed
    monkeypatch.setattr(
        vf.settings, "VSL_FULFILLMENT_DFY_TO_RETAINER_URL", "https://vsl.example/ret"
    )
    row = vf.deliver_vsl(
        db,
        client=_client(),
        org=_org(consulting_tier=RETAINER),
        path=VslFulfillmentPath.DFY_TO_RETAINER.value,
        trigger_reason=VslTriggerReason.OFFBOARDING_T30.value,
    )
    assert row is None


def test_deliver_vsl_suppresses_non_paying(monkeypatch):
    monkeypatch.setattr(
        vf.settings, "VSL_FULFILLMENT_CONSULTING_TO_DFY_URL", "https://vsl.example/dfy"
    )
    db = MagicMock()
    with patch.object(vf, "is_active_paying_client", return_value=False):
        assert (
            vf.deliver_vsl(
                db,
                client=_client(),
                org=_org(),
                path=VslFulfillmentPath.CONSULTING_TO_DFY.value,
                trigger_reason=VslTriggerReason.WIN_LOGGED.value,
            )
            is None
        )


def test_deliver_vsl_happy_path_multi_channel(monkeypatch):
    monkeypatch.setattr(
        vf.settings, "VSL_FULFILLMENT_CONSULTING_TO_DFY_URL", "https://vsl.example/dfy"
    )
    monkeypatch.setattr(vf.settings, "BACKEND_PUBLIC_URL", "https://api.example.com")

    db = MagicMock()
    # flush assigns notice.id
    def _flush():
        for call in db.add.call_args_list:
            obj = call.args[0]
            if getattr(obj, "title", None) and not getattr(obj, "id", None):
                obj.id = uuid.uuid4()

    db.flush.side_effect = _flush
    # ON CONFLICT insert returns an id
    db.execute.return_value.scalar.return_value = uuid.uuid4()

    client = _client()
    org = _org()

    with patch.object(vf, "is_active_paying_client", return_value=True), patch.object(
        vf, "can_send_touch", return_value=(True, "ok")
    ), patch.object(vf, "_dispatch_discord", return_value=True) as discord, patch.object(
        vf, "_dispatch_email", return_value=True
    ) as email:
        row = vf.deliver_vsl(
            db,
            client=client,
            org=org,
            path=VslFulfillmentPath.CONSULTING_TO_DFY.value,
            trigger_reason=VslTriggerReason.WIN_LOGGED.value,
        )

    assert row is not None
    assert row.path == VslFulfillmentPath.CONSULTING_TO_DFY.value
    assert row.trigger_reason == VslTriggerReason.WIN_LOGGED.value
    assert row.touch_kind == VslTouchKind.INITIAL.value
    assert row.target_vsl_url == "https://vsl.example/dfy"
    assert row.click_token
    discord.assert_called_once()
    email.assert_called_once()
    # OwnerOrgNotice created with CTA
    notice = db.add.call_args.args[0]
    assert notice.cta_url.endswith(f"/r/vsl/{row.click_token}")
    assert notice.cta_label


def test_deliver_vsl_idempotent_conflict(monkeypatch):
    monkeypatch.setattr(
        vf.settings, "VSL_FULFILLMENT_CONSULTING_TO_DFY_URL", "https://vsl.example/dfy"
    )
    db = MagicMock()

    def _flush():
        for call in db.add.call_args_list:
            obj = call.args[0]
            if getattr(obj, "title", None) and not getattr(obj, "id", None):
                obj.id = uuid.uuid4()

    db.flush.side_effect = _flush
    db.execute.return_value.scalar.return_value = None  # conflict → nothing inserted

    with patch.object(vf, "is_active_paying_client", return_value=True), patch.object(
        vf, "can_send_touch", return_value=(True, "ok")
    ), patch.object(vf, "_dispatch_discord") as discord:
        row = vf.deliver_vsl(
            db,
            client=_client(),
            org=_org(),
            path=VslFulfillmentPath.CONSULTING_TO_DFY.value,
            trigger_reason=VslTriggerReason.WIN_LOGGED.value,
        )
    assert row is None
    discord.assert_not_called()
    db.delete.assert_called_once()  # orphan notice removed


# ---------------------------------------------------------------------------
# Triggers
# ---------------------------------------------------------------------------


def test_on_call_insight_win_path1():
    db = MagicMock()
    insight_id = uuid.uuid4()
    client_id = uuid.uuid4()
    insight = SimpleNamespace(
        id=insight_id,
        status="complete",
        insight_json={"wins": ["hit 12k month"], "opportunity_tags": ["upsell"]},
    )
    client = _client(id=client_id)
    org = _org(consulting_tier=CONSULTING)

    db.query.return_value.filter.return_value.first.side_effect = [insight, client]

    with patch(
        "app.services.client_org_link.linked_org_for_client", return_value=org
    ), patch.object(vf, "deliver_vsl", return_value=SimpleNamespace(id=uuid.uuid4())) as deliver:
        out = vf.on_call_insight_win(
            db, org_id=uuid.uuid4(), client_id=client_id, insight_id=insight_id
        )
    assert out is not None
    deliver.assert_called_once()
    assert deliver.call_args.kwargs["path"] == VslFulfillmentPath.CONSULTING_TO_DFY.value
    assert deliver.call_args.kwargs["trigger_reason"] == VslTriggerReason.WIN_LOGGED.value


def test_on_call_insight_win_path2_requires_day_45():
    db = MagicMock()
    insight = SimpleNamespace(
        id=uuid.uuid4(),
        status="complete",
        insight_json={"wins": ["big win"], "opportunity_tags": []},
    )
    client = _client()
    org = _org(
        consulting_tier=DFY,
        program_start_date=date(2026, 1, 1),
    )
    db.query.return_value.filter.return_value.first.side_effect = [insight, client]

    with patch(
        "app.services.client_org_link.linked_org_for_client", return_value=org
    ), patch.object(vf, "program_day_number", return_value=30), patch.object(
        vf, "deliver_vsl"
    ) as deliver:
        assert (
            vf.on_call_insight_win(
                db, org_id=uuid.uuid4(), client_id=client.id, insight_id=insight.id
            )
            is None
        )
        deliver.assert_not_called()

    db.query.return_value.filter.return_value.first.side_effect = [insight, client]
    with patch(
        "app.services.client_org_link.linked_org_for_client", return_value=org
    ), patch.object(vf, "program_day_number", return_value=50), patch.object(
        vf, "deliver_vsl", return_value=SimpleNamespace(id=uuid.uuid4())
    ) as deliver:
        out = vf.on_call_insight_win(
            db, org_id=uuid.uuid4(), client_id=client.id, insight_id=insight.id
        )
    assert out is not None
    assert deliver.call_args.kwargs["trigger_reason"] == VslTriggerReason.MILESTONE_ROI_WIN.value


def test_maybe_deliver_offboarding_t30_and_t14():
    db = MagicMock()
    client = _client()
    org = _org(consulting_tier=CONSULTING)
    with patch.object(vf, "deliver_vsl", return_value=SimpleNamespace(id=1)) as deliver:
        vf.maybe_deliver_offboarding_date(db, client=client, org=org, days_left=30)
        assert deliver.call_args.kwargs["touch_kind"] == VslTouchKind.INITIAL.value
        assert deliver.call_args.kwargs["trigger_reason"] == VslTriggerReason.OFFBOARDING_T30.value

        vf.maybe_deliver_offboarding_date(db, client=client, org=org, days_left=14)
        assert deliver.call_args.kwargs["touch_kind"] == VslTouchKind.T14_NUDGE.value
        assert deliver.call_args.kwargs["trigger_reason"] == VslTriggerReason.OFFBOARDING_T14.value

        assert vf.maybe_deliver_offboarding_date(db, client=client, org=org, days_left=20) is None


def test_maybe_deliver_pacing_and_roi(monkeypatch):
    db = MagicMock()
    client = _client()
    org_c = _org(consulting_tier=CONSULTING)
    org_d = _org(consulting_tier=DFY, program_start_date=date(2026, 1, 1))

    with patch.object(vf, "org_mtd_and_prior_30d_cash_usd", return_value=(6000.0, 2000.0)), patch.object(
        vf, "pacing_big_month", return_value=True
    ), patch.object(vf, "deliver_vsl", return_value=SimpleNamespace(id=1)) as deliver:
        assert vf.maybe_deliver_pacing(db, client=client, org=org_c) is not None
        assert deliver.call_args.kwargs["trigger_reason"] == VslTriggerReason.PACING_BIG_MONTH.value

    with patch.object(vf, "org_cash_since_usd", return_value=12000.0), patch.object(
        vf, "deliver_vsl", return_value=SimpleNamespace(id=2)
    ) as deliver:
        assert vf.maybe_deliver_roi_cash(db, client=client, org=org_d) is not None
        assert deliver.call_args.kwargs["trigger_reason"] == VslTriggerReason.MILESTONE_ROI_CASH.value

    with patch.object(vf, "org_cash_since_usd", return_value=500.0), patch.object(
        vf, "deliver_vsl"
    ) as deliver:
        assert vf.maybe_deliver_roi_cash(db, client=client, org=org_d) is None
        deliver.assert_not_called()


# ---------------------------------------------------------------------------
# Discord / ops / redirect
# ---------------------------------------------------------------------------


def test_dispatch_discord_prefers_private_channel():
    db = MagicMock()
    client = _client(meta={"discord_channel_id": "priv-99"})
    org = _org()
    with patch(
        "app.services.discord_notify.send_discord_to_channel", return_value=(True, None)
    ) as to_chan, patch(
        "app.services.discord_notify.send_discord_event"
    ) as event:
        ok = vf._dispatch_discord(
            db,
            client=client,
            org=org,
            title="t",
            description="d",
            tracked_url="https://api/r/vsl/x",
            cta_label="Watch",
        )
    assert ok is True
    to_chan.assert_called_once()
    assert to_chan.call_args.args[0] == "priv-99"
    event.assert_not_called()


def test_record_vsl_click_pings_ops_once():
    db = MagicMock()
    token = "tok-abc"
    row = SimpleNamespace(
        id=uuid.uuid4(),
        click_token=token,
        target_vsl_url="https://vsl.example/dfy",
        clicked_at=None,
        org_id=uuid.uuid4(),
        client_id=uuid.uuid4(),
        offer_tier=CONSULTING,
        path=VslFulfillmentPath.CONSULTING_TO_DFY.value,
        trigger_reason=VslTriggerReason.WIN_LOGGED.value,
    )
    db.query.return_value.filter.return_value.first.side_effect = [
        row,
        _org(id=row.org_id, name="Acme"),
        _client(id=row.client_id),
    ]

    with patch("app.services.discord_notify.post_ops_webhook", return_value=(True, None)) as ping:
        out = vf.record_vsl_click(db, token)
    assert out is row
    assert row.clicked_at is not None
    ping.assert_called_once()
    assert "Acme" in ping.call_args.kwargs["description"]

    # Second click: no re-ping
    row.clicked_at = datetime.utcnow()
    db.query.return_value.filter.return_value.first.side_effect = [row]
    with patch("app.services.discord_notify.post_ops_webhook") as ping2:
        vf.record_vsl_click(db, token)
    ping2.assert_not_called()


def test_redirect_endpoint_302(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.api.vsl_redirect import router
    from app.db.session import get_db

    app = FastAPI()
    app.include_router(router)

    delivery = SimpleNamespace(
        target_vsl_url="https://vsl.example/watch",
        click_token="abc",
    )

    def _override_db():
        yield MagicMock()

    app.dependency_overrides[get_db] = _override_db

    with patch(
        "app.services.vsl_fulfillment.record_vsl_click", return_value=delivery
    ):
        client = TestClient(app)
        resp = client.get("/r/vsl/abc", follow_redirects=False)
    assert resp.status_code == 302
    assert resp.headers["location"] == "https://vsl.example/watch"


def test_redirect_endpoint_404_unknown():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.api.vsl_redirect import router
    from app.db.session import get_db

    app = FastAPI()
    app.include_router(router)

    def _override_db():
        yield MagicMock()

    app.dependency_overrides[get_db] = _override_db

    with patch("app.services.vsl_fulfillment.record_vsl_click", return_value=None):
        client = TestClient(app)
        resp = client.get("/r/vsl/missing", follow_redirects=False)
    assert resp.status_code == 404


def test_fulfillment_vsl_is_registered_discord_event():
    from app.services.discord_notify import EVENT_TYPES, is_event_type_known

    assert is_event_type_known("fulfillment_vsl")
    assert any(e["key"] == "fulfillment_vsl" for e in EVENT_TYPES)


def test_get_vsl_settings_public(monkeypatch):
    monkeypatch.setattr(
        vf.settings, "VSL_FULFILLMENT_CONSULTING_TO_DFY_URL", "https://a.example"
    )
    monkeypatch.setattr(vf.settings, "VSL_FULFILLMENT_DFY_TO_RETAINER_URL", None)
    monkeypatch.setattr(vf.settings, "DISCORD_SWEEP_OPS_WEBHOOK", "https://discord.com/api/webhooks/x")
    out = vf.get_vsl_settings_public()
    assert out["consulting_to_dfy_url"] == "https://a.example"
    assert out["dfy_to_retainer_url"] is None
    assert out["ops_webhook_configured"] is True

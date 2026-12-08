"""upsert_funnel_lead: shared by POST /funnels/leads and GHL lead intake (GHL-4).

Lookups, lifecycle, cache and notification side effects are patched so each
test pins one attribution rule."""
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException

from app.models.client import Client
from app.models.funnel import Funnel
from app.schemas.funnel import FunnelLeadIn
from app.services import funnel_leads as fl

ORG = uuid.uuid4()
OPTED = datetime(2026, 9, 14, 16, 30, tzinfo=timezone.utc)


def _funnel() -> Funnel:
    return Funnel(id=uuid.uuid4(), org_id=ORG, name="GHL VSL", source="ghl")


def _lead(funnel: Funnel, **kw) -> FunnelLeadIn:
    return FunnelLeadIn(funnel_id=funnel.id, **kw)


def _client(**kw) -> Client:
    base = dict(id=uuid.uuid4(), org_id=ORG, email="ada@example.com", source_channel="organic", meta=None)
    base.update(kw)
    return Client(**base)


@contextmanager
def _env(*, by_ghl=None, by_email=None, by_phone=None, by_ig=None, by_ref=None):
    """Patch lookups + side effects; yields the notify mock."""
    with patch.object(fl, "find_client_by_ghl_contact_id", return_value=by_ghl) as g, patch.object(
        fl, "find_client_by_email", return_value=by_email
    ), patch.object(fl, "find_client_by_phone", return_value=by_phone), patch.object(
        fl, "find_client_by_instagram", return_value=by_ig
    ), patch.object(fl, "find_client_by_prospect_ref", return_value=by_ref), patch.object(
        fl, "invalidate_health_score_cache"
    ), patch.object(fl, "_notify") as notify, patch(
        "app.services.client_automation.apply_automatic_lifecycle_for_client"
    ), patch("app.services.client_automation.apply_funnel_lead_lifecycle"):
        notify.ghl_lookup = g
        yield notify


class TestDefaultsMatchFunnelsLeadsEndpoint:
    def test_new_client_is_paid_tagged_and_notified(self):
        f, db = _funnel(), MagicMock()
        with _env() as notify:
            r = fl.upsert_funnel_lead(db, f, _lead(f, email="new@example.com", name="Ada Lovelace"))
        assert r.created and r.tagged_now and not r.duplicate
        c = r.client
        assert (c.first_name, c.last_name) == ("Ada", "Lovelace")
        assert c.source_channel == "paid" and c.source_funnel_id == f.id
        assert c.opted_in_at is None  # created_at carries the date for Sweep pages
        assert c.meta["prospect"]["funnel_id"] == str(f.id)
        notify.assert_called_once()
        assert notify.call_args.kwargs["is_new_client"] is True

    def test_existing_organic_client_keeps_first_touch(self):
        f, existing = _funnel(), _client()
        with _env(by_email=existing) as notify:
            r = fl.upsert_funnel_lead(MagicMock(), f, _lead(f, email="ada@example.com"))
        assert not r.created and not r.tagged_now
        assert existing.source_channel == "organic" and existing.source_funnel_id is None
        assert existing.meta["prospect"]["funnel_id"] == str(f.id)  # still listed on the Leads tab
        notify.assert_called_once()

    def test_legacy_row_without_channel_takes_this_funnel(self):
        f, existing = _funnel(), _client(source_channel=None)
        with _env(by_email=existing):
            r = fl.upsert_funnel_lead(MagicMock(), f, _lead(f, email="ada@example.com"))
        assert r.tagged_now and existing.source_funnel_id == f.id and existing.source_channel == "paid"

    def test_nothing_to_identify_a_new_client_is_400(self):
        f = _funnel()
        with _env(), pytest.raises(HTTPException) as exc:
            fl.upsert_funnel_lead(MagicMock(), f, _lead(f))
        assert exc.value.status_code == 400


class TestPartialSubmitDedupe:
    """Direct POST /funnels/leads path (no opted_in_at, no GHL) — a visitor
    completing a multi-step funnel resends the lead with more answers filled
    in each time. Each arrival must merge data, but only the first should
    queue a notification."""

    def test_second_partial_submit_same_funnel_is_deduped_but_merges_answers(self):
        f = _funnel()
        with _env() as notify1:
            r1 = fl.upsert_funnel_lead(
                MagicMock(),
                f,
                _lead(f, email="partial@example.com", quiz_answers={"step1": "yes"}),
            )
        assert r1.created and not r1.duplicate
        notify1.assert_called_once()
        assert notify1.call_args.kwargs["is_new_client"] is True

        client = r1.client
        with _env(by_email=client) as notify2:
            r2 = fl.upsert_funnel_lead(
                MagicMock(),
                f,
                _lead(
                    f,
                    email="partial@example.com",
                    quiz_answers={"step1": "yes", "step2": "no"},
                ),
            )
        assert not r2.created and r2.duplicate
        notify2.assert_not_called()
        assert client.meta["prospect"]["quiz_answers"] == {"step1": "yes", "step2": "no"}
        assert client.meta["prospect"]["funnel_id"] == str(f.id)

    def test_third_partial_submit_keeps_first_captured_at(self):
        f = _funnel()
        with _env() as notify:
            r1 = fl.upsert_funnel_lead(MagicMock(), f, _lead(f, email="p2@example.com"))
        first_captured_at = r1.client.meta["prospect"]["captured_at"]

        client = r1.client
        for i, step in enumerate(("step2", "step3")):
            with _env(by_email=client) as notify_n:
                fl.upsert_funnel_lead(
                    MagicMock(), f, _lead(f, email="p2@example.com", quiz_answers={step: "ok"})
                )
            if i == 0:
                # Quiz answers arrive: partial -> complete, one Discord-only ping.
                notify_n.assert_called_once()
                assert notify_n.call_args.kwargs["stage"] == "complete"
                assert notify_n.call_args.kwargs["discord_only"] is True
            else:
                notify_n.assert_not_called()

        assert client.meta["prospect"]["captured_at"] == first_captured_at
        assert client.meta["prospect"]["quiz_answers"] == {"step3": "ok"}

    def test_webhook_partial_without_email_rejoins_the_first_step(self):
        """Step 2 of a webhook form often sends only the new field plus the
        same submission id. It must update the step-1 client, not create another."""
        f = _funnel()
        with _env():
            r1 = fl.upsert_funnel_lead(
                MagicMock(),
                f,
                _lead(f, email="partial@example.com", source="webhook", opt_in_data={"goal": "leads"}),
                external_id="sub_abc123",
            )
        assert r1.created and not r1.duplicate
        client = r1.client
        assert client.meta["prospect"]["external_id"] == "sub_abc123"

        with _env(by_ref=client) as notify:
            r2 = fl.upsert_funnel_lead(
                MagicMock(),
                f,
                _lead(f, phone="+15551212", source="webhook", opt_in_data={"budget": "2k"}),
                external_id="sub_abc123",
                opted_in_at=OPTED + timedelta(days=3),
            )
        assert r2.client is client and r2.duplicate and not r2.created
        # Email-only partial -> email+phone complete: separate Discord ping.
        notify.assert_called_once()
        assert notify.call_args.kwargs["stage"] == "complete"
        assert notify.call_args.kwargs["discord_only"] is True
        assert client.email == "partial@example.com"
        assert client.phone == "+15551212"
        assert client.meta["prospect"]["opt_in_data"] == {"goal": "leads", "budget": "2k"}
        assert client.meta["prospect"]["captured_at"] != (OPTED + timedelta(days=3)).isoformat()

    def test_full_submit_after_contactless_opt_in_notifies_once(self):
        """Opt-in step sends only an Instagram handle; the full form adds email and
        phone. They merge into one client, but the full submission still pings."""
        f = _funnel()
        with _env() as notify1:
            r1 = fl.upsert_funnel_lead(
                MagicMock(), f, _lead(f, instagram="lizpatnode", source="quiz", quiz_answers={"q1": "a"})
            )
        notify1.assert_called_once()
        client = r1.client

        with _env(by_ig=client) as notify2:
            r2 = fl.upsert_funnel_lead(
                MagicMock(),
                f,
                _lead(f, email="liz@example.com", phone="+18025550100", instagram="lizpatnode", source="quiz"),
            )
        assert r2.client is client and r2.duplicate and not r2.created
        notify2.assert_called_once()
        assert notify2.call_args.kwargs["is_new_client"] is True
        assert client.email == "liz@example.com"

        # A retry of the full submission is a plain duplicate again.
        with _env(by_email=client) as notify3:
            fl.upsert_funnel_lead(
                MagicMock(), f, _lead(f, email="liz@example.com", instagram="lizpatnode", source="quiz")
            )
        notify3.assert_not_called()

    def test_ref_match_does_not_merge_a_different_email(self):
        f = _funnel()
        existing = _client(email="ada@example.com", meta={"prospect": {"external_id": "sub_abc123", "funnel_id": str(f.id)}})
        with _env(by_ref=existing) as notify:
            r = fl.upsert_funnel_lead(
                MagicMock(),
                f,
                _lead(f, email="other@example.com", source="webhook"),
                external_id="sub_abc123",
            )
        assert r.created and r.client is not existing
        notify.assert_called_once()

    def test_different_funnel_for_same_client_is_not_deduped(self):
        """A client who already completed funnel A gets a fresh notification
        when they separately opt in to unrelated funnel B."""
        f_a, f_b = _funnel(), _funnel()
        with _env() as notify_a:
            r1 = fl.upsert_funnel_lead(MagicMock(), f_a, _lead(f_a, email="multi@example.com"))
        notify_a.assert_called_once()

        client = r1.client
        with _env(by_email=client) as notify_b:
            r2 = fl.upsert_funnel_lead(MagicMock(), f_b, _lead(f_b, email="multi@example.com"))
        assert not r2.duplicate
        notify_b.assert_called_once()


class TestGhlOptions:
    def test_match_prefers_ghl_contact_id_over_email(self):
        f, by_id, by_email = _funnel(), _client(), _client(email="other@example.com")
        with _env(by_ghl=by_id, by_email=by_email) as notify:
            r = fl.upsert_funnel_lead(
                MagicMock(), f, _lead(f, email="other@example.com"), ghl_contact_id="ghl_1", opted_in_at=OPTED
            )
        assert r.client is by_id
        notify.ghl_lookup.assert_called_once()
        assert notify.ghl_lookup.call_args.args[1:] == (ORG, "ghl_1")

    def test_new_ghl_client_keeps_submission_dates(self):
        f = _funnel()
        with _env():
            r = fl.upsert_funnel_lead(
                MagicMock(), f, _lead(f, email="new@example.com"), ghl_contact_id="ghl_2", opted_in_at=OPTED
            )
        c = r.client
        assert c.opted_in_at == OPTED
        assert c.created_at == datetime(2026, 9, 14, 16, 30)  # naive UTC column
        assert c.meta["ghl_contact_id"] == "ghl_2"
        assert c.meta["prospect"]["captured_at"] == OPTED.isoformat()

    def test_reattributes_unattributed_client(self):
        # Made by the manual contact sync or a booking before the opt-in arrived.
        f, existing = _funnel(), _client(meta={"ghl_contact_id": "ghl_3"})
        with _env(by_ghl=existing):
            r = fl.upsert_funnel_lead(
                MagicMock(), f, _lead(f), ghl_contact_id="ghl_3", opted_in_at=OPTED, reattribute=True
            )
        assert r.tagged_now
        assert (existing.source_channel, existing.source_funnel_id, existing.opted_in_at) == ("paid", f.id, OPTED)

    def test_reattribute_never_overrides_another_funnel(self):
        f, other = _funnel(), uuid.uuid4()
        existing = _client(source_channel="paid", source_funnel_id=other, opted_in_at=OPTED)
        with _env(by_email=existing):
            r = fl.upsert_funnel_lead(MagicMock(), f, _lead(f, email="ada@example.com"), opted_in_at=OPTED, reattribute=True)
        assert not r.tagged_now and existing.source_funnel_id == other

    def test_reattribute_skips_paid_client_without_funnel(self):
        existing = _client(source_channel="paid")
        f = _funnel()
        with _env(by_email=existing):
            r = fl.upsert_funnel_lead(MagicMock(), f, _lead(f, email="ada@example.com"), opted_in_at=OPTED, reattribute=True)
        assert not r.tagged_now and existing.source_funnel_id is None

    def test_second_arrival_for_same_funnel_is_duplicate(self):
        # Webhook already tagged this person; the reconcile pull delivers the same submission.
        f = _funnel()
        first_capture = "2026-09-14T16:30:00+00:00"
        existing = _client(
            source_channel="paid",
            source_funnel_id=f.id,
            opted_in_at=OPTED,
            meta={"ghl_contact_id": "ghl_4", "prospect": {"funnel_id": str(f.id), "captured_at": first_capture}},
        )
        later = datetime(2026, 9, 15, tzinfo=timezone.utc)
        with _env(by_ghl=existing) as notify:
            r = fl.upsert_funnel_lead(
                MagicMock(),
                f,
                _lead(f, opt_in_data={"goal": "scale"}),
                utm={"source": "facebook"},
                ghl_contact_id="ghl_4",
                opted_in_at=later,
                reattribute=True,
            )
        assert r.duplicate and not r.tagged_now
        notify.assert_not_called()
        assert existing.opted_in_at == OPTED
        assert existing.meta["prospect"]["captured_at"] == first_capture
        assert existing.meta["prospect"]["opt_in_data"] == {"goal": "scale"}
        assert existing.meta["prospect"]["utm"] == {"source": "facebook"}

    def test_returning_lead_outside_dedupe_window_is_not_duplicate_and_notifies(self):
        # A real returning opt-in weeks later must not be swallowed as the same
        # submission re-delivered by the webhook/reconcile-pull pair.
        f = _funnel()
        first_capture = "2026-09-14T16:30:00+00:00"
        existing = _client(
            source_channel="paid",
            source_funnel_id=f.id,
            opted_in_at=OPTED,
            meta={"ghl_contact_id": "ghl_5", "prospect": {"funnel_id": str(f.id), "captured_at": first_capture}},
        )
        much_later = OPTED + timedelta(days=30)
        with _env(by_ghl=existing) as notify:
            r = fl.upsert_funnel_lead(
                MagicMock(),
                f,
                _lead(f),
                ghl_contact_id="ghl_5",
                opted_in_at=much_later,
            )
        assert not r.duplicate
        notify.assert_called_once()
        assert existing.meta["prospect"]["captured_at"] == much_later.isoformat()

    def test_notify_false_suppresses_notification(self):
        f = _funnel()
        with _env() as notify:
            fl.upsert_funnel_lead(MagicMock(), f, _lead(f, email="n@example.com"), opted_in_at=OPTED, notify=False)
        notify.assert_not_called()

    def test_existing_ghl_contact_id_is_not_overwritten(self):
        f, existing = _funnel(), _client(meta={"ghl_contact_id": "original"})
        with _env(by_email=existing):
            fl.upsert_funnel_lead(MagicMock(), f, _lead(f, email="ada@example.com"), ghl_contact_id="different")
        assert existing.meta["ghl_contact_id"] == "original"


def test_ghl_contact_lookup_is_org_scoped():
    """The query filters on org_id and meta->>'ghl_contact_id' (index from 097)."""
    db = MagicMock()
    fl.find_client_by_ghl_contact_id(db, ORG, "ghl_9")
    (org_clause, contact_clause), _ = db.query.return_value.filter.call_args
    assert "org_id" in str(org_clause)
    compiled = str(contact_clause.compile(compile_kwargs={"literal_binds": True}))
    assert "ghl_contact_id" in compiled
    assert fl.find_client_by_ghl_contact_id(db, ORG, "") is None


class TestPartialCapture:
    """FunnelLeadIn.partial: abandoned-form captures before the visitor submits."""

    def test_new_partial_is_pending_and_pings_discord_only(self):
        f = _funnel()
        with _env() as notify:
            r = fl.upsert_funnel_lead(MagicMock(), f, _lead(f, email="new@example.com", partial=True))
        prospect = r.client.meta["prospect"]
        assert prospect[fl.PARTIAL_PENDING_KEY] is True and prospect[fl.OPT_IN_PENDING_KEY] is True
        assert r.client.opted_in_at is None
        notify.assert_called_once()
        assert notify.call_args.kwargs["discord_only"] is True
        assert notify.call_args.kwargs["stage"] == "partial"

    def test_second_partial_with_phone_stays_quiet(self):
        f = _funnel()
        existing = _client(source_channel="paid", source_funnel_id=f.id, meta={"prospect": {
            "funnel_id": str(f.id), "captured_at": datetime.now(timezone.utc).isoformat(),
            "notified_stage": "partial", fl.PARTIAL_PENDING_KEY: True, fl.OPT_IN_PENDING_KEY: True,
        }})
        with _env(by_email=existing) as notify:
            r = fl.upsert_funnel_lead(
                MagicMock(), f, _lead(f, email="ada@example.com", phone="5551234567", partial=True)
            )
        notify.assert_not_called()  # email + phone typed is still not a submitted form
        assert r.client.meta["prospect"][fl.OPT_IN_PENDING_KEY] is True

    def test_submit_completes_the_partial(self):
        f = _funnel()
        existing = _client(source_channel="paid", source_funnel_id=f.id, phone="5551234567", meta={"prospect": {
            "funnel_id": str(f.id), "captured_at": datetime.now(timezone.utc).isoformat(),
            "notified_stage": "partial", fl.PARTIAL_PENDING_KEY: True, fl.OPT_IN_PENDING_KEY: True,
        }})
        with _env(by_email=existing) as notify:
            r = fl.upsert_funnel_lead(MagicMock(), f, _lead(f, email="ada@example.com", phone="5551234567"))
        prospect = r.client.meta["prospect"]
        assert fl.PARTIAL_PENDING_KEY not in prospect and fl.OPT_IN_PENDING_KEY not in prospect
        assert r.client.opted_in_at is not None  # counts from the submission
        notify.assert_called_once()
        kw = notify.call_args.kwargs
        assert kw.get("discord_only", False) is False and kw["stage"] == "complete" and kw["is_new_client"] is True

    def test_partial_never_uncounts_an_earlier_opt_in(self):
        f = _funnel()
        opted = datetime(2026, 8, 1, tzinfo=timezone.utc)
        existing = _client(source_channel="paid", source_funnel_id=f.id, opted_in_at=opted, meta={"prospect": {
            "funnel_id": str(f.id), "captured_at": opted.isoformat(),
        }})
        with _env(by_email=existing) as notify:
            r = fl.upsert_funnel_lead(MagicMock(), f, _lead(f, email="ada@example.com", partial=True))
        assert fl.OPT_IN_PENDING_KEY not in r.client.meta["prospect"]
        assert r.client.opted_in_at == opted
        assert notify.call_args.kwargs["discord_only"] is True

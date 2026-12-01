"""Closeloop client: URL → subdomain validation (SSRF guard) and stats fetch/parse."""
from datetime import date

import httpx
import pytest

from app.services.closeloop_client import (
    CloseloopApiError,
    CloseloopConfigError,
    fetch_day,
    fetch_stats,
    parse_dashboard_subdomain,
    parse_stats_payload,
    stats_url,
)

SAMPLE = {
    "range": {"from": "2026-11-28", "to": "2026-11-28"},
    "platform": "all",
    "total_leads": 4,
    "ai_active": 2,
    "handed_off": 2,
    "invited": 1,
    "booked": 1,
    "showed_up": 0,
    "conversations": 2,
    "lead_quality": 5.0,
    "generated_at": "2026-12-01T00:01:34Z",
}


class TestParseDashboardSubdomain:
    @pytest.mark.parametrize(
        "raw",
        [
            "knightnakanishi",
            "knightnakanishi.closeloopdm.com",
            "https://knightnakanishi.closeloopdm.com",
            "https://KnightNakanishi.closeloopdm.com/api/public/stats",
            "  http://knightnakanishi.closeloopdm.com/dashboard?x=1  ",
            "https://knightnakanishi.closeloopdm.com./",
        ],
    )
    def test_accepts_dashboard_pastes(self, raw):
        assert parse_dashboard_subdomain(raw) == "knightnakanishi"

    @pytest.mark.parametrize(
        "raw",
        [
            "",
            "   ",
            "https://localhost/api/public/stats",
            "http://127.0.0.1",
            "http://169.254.169.254/latest/meta-data",
            "https://closeloopdm.com",
            "https://knight.closeloopdm.com.evil.io",
            "https://evilcloseloopdm.com",
            "https://a.b.closeloopdm.com",
            "https://user@knight.closeloopdm.com",
            "https://knight.closeloopdm.com@evil.io",
            "https://knight.closeloopdm.com:8443",
            "ftp://knight.closeloopdm.com",
            "file:///etc/passwd",
            "https://-bad.closeloopdm.com",
            "knight closeloop",
        ],
    )
    def test_rejects_everything_else(self, raw):
        with pytest.raises(CloseloopConfigError):
            parse_dashboard_subdomain(raw)

    def test_stats_url_is_rebuilt_on_fixed_host(self):
        assert stats_url("knight") == "https://knight.closeloopdm.com/api/public/stats"
        with pytest.raises(CloseloopConfigError):
            stats_url("evil.io/x")


class TestParseStatsPayload:
    def test_parses_counts_and_quality(self):
        out = parse_stats_payload(SAMPLE)
        assert out["total_leads"] == 4
        assert out["conversations"] == 2
        assert out["lead_quality"] == 5.0

    def test_null_quality(self):
        assert parse_stats_payload({**SAMPLE, "lead_quality": None})["lead_quality"] is None

    def test_error_payload(self):
        with pytest.raises(CloseloopApiError, match="rejected"):
            parse_stats_payload({"error": "from/to must be YYYY-MM-DD"})

    def test_missing_key(self):
        bad = dict(SAMPLE)
        del bad["booked"]
        with pytest.raises(CloseloopApiError, match="booked"):
            parse_stats_payload(bad)

    def test_wrong_type(self):
        with pytest.raises(CloseloopApiError):
            parse_stats_payload({**SAMPLE, "booked": "7"})
        with pytest.raises(CloseloopApiError):
            parse_stats_payload([SAMPLE])


def _client(handler):
    return httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=False)


class TestFetch:
    def test_fetch_day_sends_inclusive_window(self):
        seen = {}

        def handler(request):
            seen["url"] = str(request.url)
            return httpx.Response(200, json=SAMPLE)

        out = fetch_day("knight", date(2026, 11, 28), client=_client(handler))
        assert out["total_leads"] == 4
        assert seen["url"] == "https://knight.closeloopdm.com/api/public/stats?from=2026-11-28&to=2026-11-28"

    def test_all_time_has_no_params(self):
        seen = {}

        def handler(request):
            seen["url"] = str(request.url)
            return httpx.Response(200, json=SAMPLE)

        fetch_stats("knight", client=_client(handler))
        assert seen["url"] == "https://knight.closeloopdm.com/api/public/stats"

    def test_http_error_status(self):
        with pytest.raises(CloseloopApiError) as ei:
            fetch_day("knight", date(2026, 11, 28), client=_client(lambda r: httpx.Response(404)))
        assert ei.value.status_code == 404

    def test_redirect_not_followed(self):
        handler = lambda r: httpx.Response(302, headers={"Location": "http://169.254.169.254/"})
        with pytest.raises(CloseloopApiError) as ei:
            fetch_day("knight", date(2026, 11, 28), client=_client(handler))
        assert ei.value.status_code == 302

    def test_non_json(self):
        with pytest.raises(CloseloopApiError, match="non-JSON"):
            fetch_day("knight", date(2026, 11, 28), client=_client(lambda r: httpx.Response(200, text="<html>")))

    def test_network_error(self):
        def handler(request):
            raise httpx.ConnectError("boom")

        with pytest.raises(CloseloopApiError, match="reach"):
            fetch_day("knight", date(2026, 11, 28), client=_client(handler))

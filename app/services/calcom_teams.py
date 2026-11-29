"""Cal.com team + organization support: team event types and team-level webhooks.

Why this exists: Cal.com's ``GET /v2/event-types?username=`` only returns a user's personal
event types, and a user-level webhook (``POST /v2/webhooks``) does not fire for team
(collective / round-robin / managed) bookings. Without this module those bookings never
create check-ins, so they can't be flagged as sales calls or matched to closer Fathom calls.

Two account shapes are supported and auto-detected from ``GET /v2/teams``:

* ``teams``        - Teams plan. Team event types come from ``/v2/teams/{teamId}/event-types``.
                     Cal.com exposes no team-wide webhook, so one webhook is registered per
                     team event type (``/v2/teams/{teamId}/event-types/{id}/webhooks``).
* ``organization`` - Organizations plan. One org-level webhook
                     (``/v2/organizations/{orgId}/webhooks``) covers every team booking link.

All functions take a plain bearer token and use ``httpx.Client`` so they can be unit tested
with a fake client. Nothing here raises on API failure; callers get empty lists / error
summaries so a Cal.com hiccup never breaks the personal-event flow.
"""
from __future__ import annotations

import logging
from typing import Any, Optional

import httpx

LOG = logging.getLogger("app.calcom_teams")

CALCOM_API = "https://api.cal.com/v2"
TEAMS_API_VERSION = "2024-08-13"
TEAM_EVENT_TYPES_API_VERSION = "2026-06-12"
WEBHOOKS_API_VERSION = "2024-08-13"

SCOPE_AUTO = "auto"
SCOPE_TEAMS = "teams"
SCOPE_ORGANIZATION = "organization"
VALID_SCOPES = (SCOPE_AUTO, SCOPE_TEAMS, SCOPE_ORGANIZATION)


def _headers(token: str, version: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "cal-api-version": version,
    }


def _data_list(resp: Any) -> list[dict]:
    """``data`` array of a Cal.com v2 response, tolerating ``{data: {items: []}}``."""
    try:
        body = resp.json()
    except Exception:
        return []
    data = body.get("data") if isinstance(body, dict) else None
    if isinstance(data, dict):
        data = data.get("items") or data.get("teams") or []
    return [row for row in (data or []) if isinstance(row, dict)]


def list_teams(client: httpx.Client, token: str) -> list[dict]:
    """Teams (and the org, when ``isOrganization``) visible to the token's user."""
    try:
        resp = client.get(f"{CALCOM_API}/teams", headers=_headers(token, TEAMS_API_VERSION))
    except httpx.HTTPError as exc:
        LOG.warning("calcom_teams: list teams failed: %s", exc)
        return []
    if resp.status_code != 200:
        LOG.info("calcom_teams: GET /teams HTTP %s", resp.status_code)
        return []
    return _data_list(resp)


def detect_scope(teams: list[dict], requested: str = SCOPE_AUTO) -> dict[str, Any]:
    """Resolve account shape. ``requested`` forces ``teams`` or ``organization``.

    Returns ``{"mode", "org_id", "teams"}`` where ``teams`` are the real (non-org) teams.
    ``mode`` is ``None`` when there is nothing to do (no teams and no org).
    """
    requested = (requested or SCOPE_AUTO).strip().lower()
    if requested not in VALID_SCOPES:
        requested = SCOPE_AUTO
    org_rows = [t for t in teams if t.get("isOrganization")]
    plain = [t for t in teams if not t.get("isOrganization")]
    org_id = org_rows[0].get("id") if org_rows else None

    if requested == SCOPE_ORGANIZATION or (requested == SCOPE_AUTO and org_id is not None):
        if org_id is None:
            return {"mode": None, "org_id": None, "teams": plain}
        return {"mode": SCOPE_ORGANIZATION, "org_id": org_id, "teams": plain}
    if plain:
        return {"mode": SCOPE_TEAMS, "org_id": None, "teams": plain}
    return {"mode": None, "org_id": org_id, "teams": plain}


def _org_teams(client: httpx.Client, token: str, org_id: Any) -> list[dict]:
    try:
        resp = client.get(
            f"{CALCOM_API}/organizations/{org_id}/teams",
            headers=_headers(token, TEAMS_API_VERSION),
        )
    except httpx.HTTPError as exc:
        LOG.warning("calcom_teams: list org teams failed: %s", exc)
        return []
    return _data_list(resp) if resp.status_code == 200 else []


def _team_event_types_url(scope: dict[str, Any], team_id: Any) -> str:
    if scope["mode"] == SCOPE_ORGANIZATION:
        return f"{CALCOM_API}/organizations/{scope['org_id']}/teams/{team_id}/event-types"
    return f"{CALCOM_API}/teams/{team_id}/event-types"


def _team_rows(client: httpx.Client, token: str, scope: dict[str, Any]) -> list[dict]:
    """Teams whose event types we read. In org mode, every team in the org."""
    if scope["mode"] == SCOPE_ORGANIZATION:
        rows = _org_teams(client, token, scope["org_id"]) or scope["teams"]
        return [r for r in rows if not r.get("isOrganization")]
    return scope["teams"]


def fetch_team_event_types(client: httpx.Client, token: str, scope: dict[str, Any]) -> list[dict]:
    """Every team event type for the resolved scope, tagged with team name and id."""
    if not scope.get("mode"):
        return []
    out: list[dict] = []
    for team in _team_rows(client, token, scope):
        team_id = team.get("id")
        if team_id is None:
            continue
        try:
            resp = client.get(
                _team_event_types_url(scope, team_id),
                headers=_headers(token, TEAM_EVENT_TYPES_API_VERSION),
            )
        except httpx.HTTPError as exc:
            LOG.warning("calcom_teams: team %s event types failed: %s", team_id, exc)
            continue
        if resp.status_code != 200:
            LOG.info("calcom_teams: team %s event types HTTP %s", team_id, resp.status_code)
            continue
        for et in _data_list(resp):
            out.append({**et, "teamId": et.get("teamId", team_id), "teamName": team.get("name")})
    return out


def _upsert_webhook(
    client: httpx.Client,
    token: str,
    *,
    collection_url: str,
    destination: str,
    triggers: list[str],
    secret: str,
) -> str:
    """Create or update the webhook pointing at ``destination``. Returns created|updated|failed."""
    headers = _headers(token, WEBHOOKS_API_VERSION)
    body = {"subscriberUrl": destination, "triggers": triggers, "active": True, "secret": secret}
    existing_id: Optional[str] = None
    try:
        listed = client.get(collection_url, headers=headers)
        if listed.status_code == 200:
            for hook in _data_list(listed):
                if str(hook.get("subscriberUrl") or "").rstrip("/") == destination.rstrip("/"):
                    existing_id = str(hook.get("id"))
                    break
        if existing_id:
            resp = client.patch(f"{collection_url}/{existing_id}", headers=headers, json=body)
            return "updated" if resp.status_code in (200, 201) else "failed"
        resp = client.post(collection_url, headers=headers, json=body)
        return "created" if resp.status_code in (200, 201) else "failed"
    except httpx.HTTPError as exc:
        LOG.warning("calcom_teams: webhook upsert %s failed: %s", collection_url, exc)
        return "failed"


def register_team_webhooks(
    token: str,
    destination: str,
    triggers: list[str],
    secret: str,
    *,
    requested_scope: str = SCOPE_AUTO,
    client: Optional[httpx.Client] = None,
) -> dict[str, Any]:
    """Make sure team bookings reach ``destination``. Idempotent; safe to call repeatedly.

    Reuses the org's existing webhook ``secret`` so the one signature check in the
    Cal.com handler verifies user-level, team-level and org-level deliveries alike.
    """
    owns = client is None
    http = client or httpx.Client(timeout=15.0)
    summary: dict[str, Any] = {
        "mode": None,
        "created": 0,
        "updated": 0,
        "failed": 0,
        "teams": 0,
    }
    try:
        scope = detect_scope(list_teams(http, token), requested_scope)
        summary["mode"] = scope["mode"]
        if not scope["mode"]:
            return summary

        if scope["mode"] == SCOPE_ORGANIZATION:
            summary["teams"] = len(_team_rows(http, token, scope))
            outcome = _upsert_webhook(
                http,
                token,
                collection_url=f"{CALCOM_API}/organizations/{scope['org_id']}/webhooks",
                destination=destination,
                triggers=triggers,
                secret=secret,
            )
            summary[outcome] += 1
            return summary

        event_types = fetch_team_event_types(http, token, scope)
        summary["teams"] = len({et.get("teamId") for et in event_types})
        for et in event_types:
            if et.get("id") is None or et.get("teamId") is None:
                continue
            outcome = _upsert_webhook(
                http,
                token,
                collection_url=f"{CALCOM_API}/teams/{et['teamId']}/event-types/{et['id']}/webhooks",
                destination=destination,
                triggers=triggers,
                secret=secret,
            )
            summary[outcome] += 1
        return summary
    finally:
        if owns:
            http.close()

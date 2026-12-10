"""MCP Brevo contact tools (list_brevo_lists, sync_clients_to_brevo, get_brevo_import_status).

Brevo HTTP calls and the org token lookup are mocked; no database or network needed.
"""
from __future__ import annotations

import json
import uuid
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import httpx
import pytest

from app.mcp import brevo_tools as bt
from app.mcp import owner_proxy
from app.mcp import server as mcp_server
from app.mcp.safety import SERVER_INSTRUCTIONS
from app.services.brevo_client import BrevoNotConnectedError

ADMIN = {"role": "admin", "scope": "mcp"}
MEMBER = {"role": "member", "scope": "mcp"}
HEADERS = {"api-key": "k"}
LISTS_PAGE = {"lists": [{"id": 7, "name": "Clients", "folderId": 1, "uniqueSubscribers": 3}], "count": 1}


def _payload(result: dict):
    return json.loads(result["content"][0]["text"])


def _call(name, args, auth=ADMIN):
    result = mcp_server._run_tool(name, args, uuid.uuid4(), MagicMock(), user_id=uuid.uuid4(), auth_ctx=auth)
    return result, _payload(result)


class FakeBrevo:
    """Routes httpx.request(method, url, ...) to canned responses and records calls."""

    def __init__(self, import_status=200):
        self.calls = []
        self.import_status = import_status
        self.next_process = 100

    def __call__(self, method, url, headers=None, timeout=None, params=None, json=None):
        path = url.replace(bt.BREVO_API, "")
        self.calls.append((method, path, json))
        req = httpx.Request(method, url)
        if method == "GET" and path == "/contacts/lists":
            return httpx.Response(200, json=LISTS_PAGE, request=req)
        if method == "GET" and path == "/contacts/folders":
            return httpx.Response(200, json={"folders": [{"id": 3, "name": "Other"}]}, request=req)
        if method == "POST" and path == "/contacts/folders":
            return httpx.Response(201, json={"id": 9}, request=req)
        if method == "POST" and path == "/contacts/lists":
            return httpx.Response(201, json={"id": 55}, request=req)
        if method == "POST" and path == "/contacts/import":
            if self.import_status >= 400:
                return httpx.Response(self.import_status, json={"message": "nope"}, request=req)
            self.next_process += 1
            return httpx.Response(202, json={"processId": self.next_process}, request=req)
        if method == "GET" and path.startswith("/processes/"):
            return httpx.Response(200, json={"id": 101, "status": "completed", "name": "import"}, request=req)
        return httpx.Response(404, json={"message": "unexpected"}, request=req)

    def imports(self):
        return [body for method, path, body in self.calls if path == "/contacts/import"]


def _contacts(n):
    return {
        "contacts": [{"email": f"c{i}@x.com", "attributes": {"FIRSTNAME": "C"}} for i in range(n)],
        "clients_matched": n + 1,
        "skipped_no_email": 1,
        "skipped_duplicate_email": 0,
        "truncated": False,
    }


@pytest.fixture
def brevo():
    fake = FakeBrevo()
    with patch.object(bt, "get_brevo_auth_headers", return_value=HEADERS), patch.object(
        bt.httpx, "request", side_effect=fake
    ):
        yield fake


# ---------------------------------------------------------------- registration and gating
def test_registration_and_annotations():
    by_name = {t["name"]: t for t in mcp_server.TOOLS}
    sync = by_name["sync_clients_to_brevo"]["annotations"]
    assert sync["readOnlyHint"] is False and sync["openWorldHint"] is True
    assert "sync_clients_to_brevo" in mcp_server._AUDITED_WRITE_TOOLS
    assert "sync_clients_to_brevo" in SERVER_INSTRUCTIONS
    for name in ("list_brevo_lists", "get_brevo_import_status"):
        assert by_name[name]["annotations"]["readOnlyHint"] is True


def test_not_available_through_owner_proxy():
    assert not (owner_proxy.proxy_tool_names() & bt.BREVO_TOOL_NAMES)
    out = bt.run_brevo_tool("list_brevo_lists", {}, uuid.uuid4(), MagicMock(), auth_ctx={"owner_proxy": True})
    assert _payload(out)["error"] == "forbidden"


def test_sync_needs_admin(brevo):
    result, body = _call("sync_clients_to_brevo", {"list_id": 7, "confirm_sync": True}, auth=MEMBER)
    assert result.get("isError") and body["error"] == "forbidden"
    assert brevo.calls == []


@pytest.mark.parametrize(
    "args,code",
    [
        ({}, "list_required"),
        ({"list_id": 7, "new_list_name": "x"}, "invalid_arguments"),
        ({"list_id": "abc"}, "invalid_list_id"),
        ({"list_id": -1}, "invalid_list_id"),
        ({"new_list_name": "x" * 121}, "invalid_list_name"),
        ({"list_id": 7, "lifecycle_states": ["vip"]}, "invalid_lifecycle_states"),
        ({"list_id": 999}, "list_not_found"),
    ],
)
def test_sync_argument_errors(brevo, args, code):
    with patch.object(bt, "_collect_contacts", return_value=_contacts(2)):
        result, body = _call("sync_clients_to_brevo", args)
    assert result.get("isError") and body["error"] == code
    assert brevo.imports() == []


# ---------------------------------------------------------------- behaviour
def test_preview_sends_nothing(brevo):
    with patch.object(bt, "_collect_contacts", return_value=_contacts(3)) as collect:
        _, body = _call("sync_clients_to_brevo", {"list_id": 7, "lifecycle_states": ["active"]})
    assert body["preview"] is True
    assert body["contacts_to_push"] == 3 and body["skipped_no_email"] == 1
    assert body["list_name"] == "Clients" and body["lifecycle_states"] == ["active"]
    assert body["sample_emails"] == ["c0@x.com", "c1@x.com", "c2@x.com"]
    assert [s.value for s in collect.call_args.args[2]] == ["active"]
    assert brevo.imports() == []


def test_confirmed_sync_batches_into_list(brevo):
    n = bt.IMPORT_BATCH + 5
    with patch.object(bt, "_collect_contacts", return_value=_contacts(n)):
        _, body = _call("sync_clients_to_brevo", {"list_id": 7, "confirm_sync": True})
    imports = brevo.imports()
    assert [len(b["jsonBody"]) for b in imports] == [bt.IMPORT_BATCH, 5]
    assert all(b["listIds"] == [7] and b["updateExistingContacts"] is True for b in imports)
    assert all(b["emptyContactsAttributes"] is False for b in imports)
    assert body["success"] is True and body["contacts_sent"] == n and body["process_ids"] == [101, 102]


def test_new_list_created_in_sweepos_folder(brevo):
    with patch.object(bt, "_collect_contacts", return_value=_contacts(2)):
        _, body = _call("sync_clients_to_brevo", {"new_list_name": "All clients", "confirm_sync": True})
    posts = [(p, b) for m, p, b in brevo.calls if m == "POST"]
    assert posts[0] == ("/contacts/folders", {"name": "SweepOS"})
    assert posts[1] == ("/contacts/lists", {"name": "All clients", "folderId": 9})
    assert brevo.imports()[0]["listIds"] == [55]
    assert body["list_id"] == 55 and body["new_list"] is True


def test_preview_of_new_list_creates_nothing(brevo):
    with patch.object(bt, "_collect_contacts", return_value=_contacts(2)):
        _, body = _call("sync_clients_to_brevo", {"new_list_name": "All clients"})
    assert body["preview"] is True
    assert [c for c in brevo.calls if c[0] == "POST"] == []


def test_auth_failure_stops_after_first_batch():
    fake = FakeBrevo(import_status=401)
    with patch.object(bt, "get_brevo_auth_headers", return_value=HEADERS), patch.object(
        bt.httpx, "request", side_effect=fake
    ), patch.object(bt, "_collect_contacts", return_value=_contacts(bt.IMPORT_BATCH * 2)):
        _, body = _call("sync_clients_to_brevo", {"list_id": 7, "confirm_sync": True})
    assert len(fake.imports()) == 1
    assert body["success"] is False and body["contacts_sent"] == 0
    assert body["contacts_not_sent"] == bt.IMPORT_BATCH * 2


def test_not_connected():
    with patch.object(bt, "get_brevo_auth_headers", side_effect=BrevoNotConnectedError("Brevo not connected for org")):
        result, body = _call("list_brevo_lists", {})
    assert result.get("isError") and body["error"] == "brevo_not_connected"


def test_list_lists_and_import_status(brevo):
    _, lists = _call("list_brevo_lists", {})
    assert lists["lists"] == [{"id": 7, "name": "Clients", "folder_id": 1, "contact_count": 3}]
    _, status = _call("get_brevo_import_status", {"process_id": 101})
    assert status == {"process_id": 101, "status": "completed", "name": "import"}
    _, bad = _call("get_brevo_import_status", {"process_id": "x"})
    assert bad["error"] == "invalid_process_id"


def test_collect_contacts_dedupes_and_skips_missing_email():
    rows = [
        SimpleNamespace(email="A@X.com", emails=None, first_name="Ann", last_name=" Lee "),
        SimpleNamespace(email=None, emails=["a@x.com"], first_name="Dup", last_name=None),
        SimpleNamespace(email=None, emails=None, first_name="No", last_name="Mail"),
        SimpleNamespace(email="bad", emails=["b@y.com"], first_name="", last_name=None),
    ]
    db = MagicMock()
    db.query.return_value.filter.return_value.order_by.return_value.limit.return_value.all.return_value = rows
    out = bt._collect_contacts(db, uuid.uuid4(), None)
    assert out["contacts"] == [
        {"email": "a@x.com", "attributes": {"FIRSTNAME": "Ann", "LASTNAME": "Lee"}},
        {"email": "b@y.com"},
    ]
    assert out["skipped_no_email"] == 1 and out["skipped_duplicate_email"] == 1
    assert out["clients_matched"] == 4 and out["truncated"] is False


# ---------------------------------------------------------------- rate limits
def test_brevo_429_is_retried_with_reset_header():
    responses = [
        httpx.Response(429, headers={"x-sib-ratelimit-reset": "2"}, json={"message": "slow"}),
        httpx.Response(429, json={"message": "slow"}),
        httpx.Response(202, json={"processId": 5}),
    ]
    sleeps = []
    with patch.object(bt.httpx, "request", side_effect=responses), patch.object(bt.time, "sleep", sleeps.append):
        assert bt._request("POST", "/contacts/import", HEADERS, json={}) == {"processId": 5}
    assert sleeps == [2.0, 2.0]  # reset header, then exponential fallback (2**1)


def test_brevo_429_gives_up_after_max_retries():
    sleeps = []
    always = httpx.Response(429, headers={"retry-after": "999"}, json={"message": "slow"})
    with patch.object(bt.httpx, "request", return_value=always), patch.object(bt.time, "sleep", sleeps.append):
        with pytest.raises(bt._BrevoError) as exc:
            bt._request("GET", "/contacts/lists", HEADERS)
    assert exc.value.status_code == 429
    assert sleeps == [bt.MAX_RETRY_WAIT] * bt.MAX_RETRIES  # capped wait


def test_sync_is_rate_limited_as_an_mcp_write(brevo):
    from app.mcp import limits

    ctx = {"role": "admin", "user_id": str(uuid.uuid4())}
    org = uuid.uuid4()
    with patch.object(limits.settings, "MCP_WRITES_PER_MINUTE", 2), patch(
        "app.mcp.audit.record_write"
    ) as audit, patch.object(bt, "_collect_contacts", return_value=_contacts(1)):
        outs = [
            _payload(
                mcp_server._handle_jsonrpc(
                    {"id": i, "method": "tools/call",
                     "params": {"name": "sync_clients_to_brevo", "arguments": {"list_id": 7}}},
                    org, MagicMock(), user_id=None, auth_ctx=ctx,
                )["result"]
            )
            for i in range(3)
        ]
    assert [o.get("preview") for o in outs[:2]] == [True, True]
    assert outs[2]["error"] == "rate_limited"
    assert audit.call_count == 3
    assert len([c for c in brevo.calls if c[1] == "/contacts/lists"]) == 2  # 3rd never reached Brevo

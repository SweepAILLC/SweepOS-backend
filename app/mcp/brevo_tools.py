"""
MCP tools for the org's Brevo contacts: list Brevo lists, push SweepOS clients into Brevo,
and check how a push is going.

sync_clients_to_brevo upserts every matching client (primary email, FIRSTNAME, LASTNAME)
through Brevo's bulk import (POST /v3/contacts/import), which runs asynchronously on
Brevo's side and returns a process id per batch. Brevo requires every import to land in
a list, so the caller names an existing list_id or a new_list_name.

Gating: sync_clients_to_brevo is an open-world write (contacts leave SweepOS), so it is
audited and rate limited by app/mcp/server.py (_run_write_tool), needs an org owner or
admin, refuses the owner proxy, and does nothing until confirm_sync=true; without it the
call returns a preview. The two read tools touch the org's Brevo account with its stored
token, so owner_proxy keeps them out of owner_query_organization.
"""
from __future__ import annotations

import logging
import time
import uuid
from typing import Any, Dict, List, Optional

import httpx
from sqlalchemy.orm import Session

from app.models.client import Client, LifecycleState, lifecycle_state_in
from app.services.brevo_client import BrevoNotConnectedError, get_brevo_auth_headers
from app.services.brevo_mcp_bundle import _client_recipient_email

logger = logging.getLogger(__name__)

BREVO_API = "https://api.brevo.com/v3"
IMPORT_BATCH = 2000  # contacts per POST /contacts/import; well under Brevo's 8 MB body cap
MAX_CLIENTS = 50_000
PREVIEW_SAMPLE = 5
MAX_LIST_NAME = 120
_FOLDER_NAME = "SweepOS"
MAX_RETRIES = 3  # retries on Brevo 429 per request
MAX_RETRY_WAIT = 10.0
_STATES = [s.value for s in LifecycleState]

BREVO_TOOLS: List[Dict[str, Any]] = [
    {
        "name": "list_brevo_lists",
        "description": (
            "List the contact lists in this org's Brevo account (id, name, folder, contact "
            "count). Call before sync_clients_to_brevo so the user can pick a list."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "sync_clients_to_brevo",
        "description": (
            "Push SweepOS clients into the org's Brevo account as contacts (email, first and "
            "last name), creating new contacts and updating existing ones, and add them to one "
            "Brevo list. Give list_id (from list_brevo_lists) or new_list_name. Optionally "
            "filter by lifecycle_states. Call first without confirm_sync to get a preview "
            "(how many clients, how many lack an email); set confirm_sync=true only after the "
            "user approves that preview. Org owners and admins only. Brevo imports run in the "
            "background: check them with get_brevo_import_status."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "list_id": {"type": "integer", "description": "Existing Brevo list id"},
                "new_list_name": {
                    "type": "string",
                    "description": "Create a Brevo list with this name and import into it",
                },
                "lifecycle_states": {
                    "type": "array",
                    "items": {"type": "string", "enum": _STATES},
                    "description": "Only clients in these pipeline stages. Omit for every client.",
                },
                "confirm_sync": {
                    "type": "boolean",
                    "description": "Must be true after the user approves the preview",
                },
            },
        },
    },
    {
        "name": "get_brevo_import_status",
        "description": "Status of a Brevo contact import started by sync_clients_to_brevo.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "process_id": {"type": "integer", "description": "process_id from sync_clients_to_brevo"}
            },
            "required": ["process_id"],
        },
    },
]

BREVO_TOOL_NAMES = frozenset(t["name"] for t in BREVO_TOOLS)
BREVO_WRITE_TOOLS = frozenset({"sync_clients_to_brevo"})


def _result(payload: Any) -> dict:
    from app.mcp.server import _text_result

    return _text_result(payload)


def _err(code: str, message: str, **extra: Any) -> dict:
    out = _result({"error": code, "message": message, **extra})
    out["isError"] = True
    return out


def _is_admin(auth_ctx: Optional[dict]) -> bool:
    role = str((auth_ctx or {}).get("role") or "").lower().rsplit(".", 1)[-1]
    return role in ("owner", "admin")


def _brevo_message(response: httpx.Response) -> str:
    try:
        body = response.json()
        return str(body.get("message") or body.get("code") or response.text)[:500]
    except Exception:
        return response.text[:500]


class _BrevoError(Exception):
    def __init__(self, message: str, status_code: Optional[int] = None):
        super().__init__(message)
        self.status_code = status_code


def _retry_wait(response: httpx.Response, attempt: int) -> float:
    """Seconds to wait after a 429: Brevo's reset header when present, else 1, 2, 4 s."""
    for name in ("retry-after", "x-sib-ratelimit-reset"):
        try:
            return min(max(float(response.headers[name]), 0.5), MAX_RETRY_WAIT)
        except (KeyError, ValueError):
            continue
    return float(min(2**attempt, MAX_RETRY_WAIT))


def _request(method: str, path: str, headers: Dict[str, str], **kwargs: Any) -> Dict[str, Any]:
    attempt = 0
    while True:
        try:
            response = httpx.request(method, f"{BREVO_API}{path}", headers=headers, timeout=60.0, **kwargs)
        except httpx.RequestError as exc:
            raise _BrevoError(f"Network error contacting Brevo: {exc}") from exc
        if response.status_code != 429 or attempt >= MAX_RETRIES:
            break
        wait = _retry_wait(response, attempt)
        logger.info("brevo 429 on %s %s; retrying in %.1fs", method, path, wait)
        time.sleep(wait)
        attempt += 1
    if response.status_code >= 400:
        raise _BrevoError(
            f"Brevo HTTP {response.status_code}: {_brevo_message(response)}", response.status_code
        )
    if not response.content:
        return {}
    try:
        return response.json()
    except ValueError:
        return {}


# --------------------------------------------------------------------------- lists
def _fetch_lists(headers: Dict[str, str]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    offset = 0
    while True:
        page = _request("GET", "/contacts/lists", headers, params={"limit": 50, "offset": offset})
        rows = page.get("lists") or []
        for row in rows:
            if isinstance(row, dict):
                out.append(
                    {
                        "id": row.get("id"),
                        "name": row.get("name"),
                        "folder_id": row.get("folderId"),
                        "contact_count": row.get("uniqueSubscribers", row.get("totalSubscribers")),
                    }
                )
        offset += len(rows)
        if not rows or offset >= int(page.get("count") or 0) or offset >= 1000:
            return out


def _list_brevo_lists(db: Session, org_id: uuid.UUID, user_id: Optional[uuid.UUID]) -> dict:
    headers = get_brevo_auth_headers(db, org_id, user_id=user_id)
    lists = _fetch_lists(headers)
    return _result({"connected": True, "lists": lists, "count": len(lists)})


def _sweep_folder_id(headers: Dict[str, str]) -> int:
    page = _request("GET", "/contacts/folders", headers, params={"limit": 50, "offset": 0})
    for folder in page.get("folders") or []:
        if isinstance(folder, dict) and str(folder.get("name") or "").strip().lower() == _FOLDER_NAME.lower():
            return int(folder["id"])
    created = _request("POST", "/contacts/folders", headers, json={"name": _FOLDER_NAME})
    return int(created["id"])


# --------------------------------------------------------------------------- sync
def _parse_states(raw: Any) -> Optional[List[LifecycleState]]:
    if raw in (None, [], ""):
        return None
    if not isinstance(raw, list):
        raise ValueError("lifecycle_states must be a list")
    states: List[LifecycleState] = []
    for item in raw:
        try:
            states.append(LifecycleState(str(item).strip().lower()))
        except ValueError:
            raise ValueError(f"unknown lifecycle state {item!r}; valid: {', '.join(_STATES)}")
    return states


def _collect_contacts(
    db: Session, org_id: uuid.UUID, states: Optional[List[LifecycleState]]
) -> Dict[str, Any]:
    from app.services.checkin_sync import not_calendar_placeholder

    # The calendar placeholder is an internal holder, never a contact to send to Brevo.
    query = db.query(Client).filter(Client.org_id == org_id, not_calendar_placeholder())
    if states:
        query = query.filter(lifecycle_state_in(*states))
    clients = query.order_by(Client.created_at.asc()).limit(MAX_CLIENTS + 1).all()
    truncated = len(clients) > MAX_CLIENTS
    contacts: List[Dict[str, Any]] = []
    seen: set = set()
    no_email = 0
    duplicates = 0
    for client in clients[:MAX_CLIENTS]:
        email = _client_recipient_email(client)
        if not email:
            no_email += 1
            continue
        if email in seen:
            duplicates += 1
            continue
        seen.add(email)
        attributes: Dict[str, str] = {}
        if client.first_name and str(client.first_name).strip():
            attributes["FIRSTNAME"] = str(client.first_name).strip()[:100]
        if client.last_name and str(client.last_name).strip():
            attributes["LASTNAME"] = str(client.last_name).strip()[:100]
        contact: Dict[str, Any] = {"email": email}
        if attributes:
            contact["attributes"] = attributes
        contacts.append(contact)
    return {
        "contacts": contacts,
        "clients_matched": min(len(clients), MAX_CLIENTS),
        "skipped_no_email": no_email,
        "skipped_duplicate_email": duplicates,
        "truncated": truncated,
    }


def _sync_clients_to_brevo(
    db: Session,
    org_id: uuid.UUID,
    args: Dict[str, Any],
    *,
    user_id: Optional[uuid.UUID],
    auth_ctx: Optional[dict],
) -> dict:
    if not _is_admin(auth_ctx):
        return _err("forbidden", "Only org owners and admins can push clients to Brevo.")

    raw_list_id = args.get("list_id")
    new_list_name = str(args.get("new_list_name") or "").strip()
    if raw_list_id not in (None, "") and new_list_name:
        return _err("invalid_arguments", "Give list_id or new_list_name, not both.")
    list_id: Optional[int] = None
    if raw_list_id not in (None, ""):
        try:
            list_id = int(raw_list_id)
        except (TypeError, ValueError):
            list_id = 0
        if list_id <= 0:
            return _err("invalid_list_id", "list_id must be a Brevo list id (positive integer).")
    if list_id is None and not new_list_name:
        return _err(
            "list_required",
            "Brevo imports need a list. Ask the user to pick one from list_brevo_lists "
            "(list_id) or name a new one (new_list_name).",
        )
    if len(new_list_name) > MAX_LIST_NAME:
        return _err("invalid_list_name", f"new_list_name is limited to {MAX_LIST_NAME} characters.")

    try:
        states = _parse_states(args.get("lifecycle_states"))
    except ValueError as exc:
        return _err("invalid_lifecycle_states", str(exc))

    headers = get_brevo_auth_headers(db, org_id, user_id=user_id)

    if list_id is not None:
        known = {row["id"]: row for row in _fetch_lists(headers)}
        if list_id not in known:
            return _err(
                "list_not_found",
                f"Brevo list {list_id} does not exist in this account. Call list_brevo_lists.",
            )
        target = {"list_id": list_id, "list_name": known[list_id].get("name"), "new_list": False}
    else:
        target = {"list_id": None, "list_name": new_list_name, "new_list": True}

    collected = dict(_collect_contacts(db, org_id, states))
    contacts = collected.pop("contacts")
    summary = {
        **target,
        "lifecycle_states": [s.value for s in states] if states else "all",
        "contacts_to_push": len(contacts),
        **collected,
        "batches": (len(contacts) + IMPORT_BATCH - 1) // IMPORT_BATCH,
    }

    if not args.get("confirm_sync"):
        return _result(
            {
                "preview": True,
                **summary,
                "sample_emails": [c["email"] for c in contacts[:PREVIEW_SAMPLE]],
                "instruction": (
                    "Nothing was sent. Show the user this preview; call again with "
                    "confirm_sync=true only after they approve it. Existing Brevo contacts "
                    "with these emails get their first and last name updated."
                ),
            }
        )

    if not contacts:
        return _result({"success": True, "contacts_sent": 0, **summary, "message": "No clients with an email to push."})

    if target["new_list"]:
        folder_id = _sweep_folder_id(headers)
        created = _request("POST", "/contacts/lists", headers, json={"name": new_list_name, "folderId": folder_id})
        summary["list_id"] = int(created["id"])

    process_ids: List[int] = []
    failed_batches: List[Dict[str, Any]] = []
    sent = 0
    for start in range(0, len(contacts), IMPORT_BATCH):
        batch = contacts[start : start + IMPORT_BATCH]
        body = {
            "jsonBody": batch,
            "listIds": [summary["list_id"]],
            "updateExistingContacts": True,
            "emptyContactsAttributes": False,
        }
        try:
            resp = _request("POST", "/contacts/import", headers, json=body)
        except _BrevoError as exc:
            logger.warning("brevo import batch failed org=%s start=%s: %s", org_id, start, exc)
            failed_batches.append({"first_index": start, "size": len(batch), "error": str(exc)})
            if exc.status_code in (401, 403):
                break  # every later batch would fail the same way
            continue
        sent += len(batch)
        if resp.get("processId") is not None:
            process_ids.append(int(resp["processId"]))

    return _result(
        {
            "success": sent == len(contacts),
            **summary,
            "contacts_sent": sent,
            "contacts_not_sent": len(contacts) - sent,
            "process_ids": process_ids,
            "failed_batches": failed_batches,
            "message": (
                "Brevo is importing in the background; call get_brevo_import_status with each "
                "process_id to see when it finishes."
            ),
        }
    )


def _import_status(db: Session, org_id: uuid.UUID, args: Dict[str, Any], user_id: Optional[uuid.UUID]) -> dict:
    try:
        process_id = int(args.get("process_id"))
    except (TypeError, ValueError):
        return _err("invalid_process_id", "process_id must be an integer from sync_clients_to_brevo.")
    headers = get_brevo_auth_headers(db, org_id, user_id=user_id)
    proc = _request("GET", f"/processes/{process_id}", headers)
    return _result({"process_id": process_id, "status": proc.get("status"), "name": proc.get("name")})


# --------------------------------------------------------------------------- dispatch
def run_brevo_tool(
    name: str,
    args: Dict[str, Any],
    org_id: uuid.UUID,
    db: Session,
    *,
    user_id: Optional[uuid.UUID] = None,
    auth_ctx: Optional[dict] = None,
) -> dict:
    if (auth_ctx or {}).get("owner_proxy"):
        return _err("forbidden", "Brevo tools cannot run through owner_query_organization.")
    try:
        if name == "list_brevo_lists":
            return _list_brevo_lists(db, org_id, user_id)
        if name == "sync_clients_to_brevo":
            return _sync_clients_to_brevo(db, org_id, args or {}, user_id=user_id, auth_ctx=auth_ctx)
        if name == "get_brevo_import_status":
            return _import_status(db, org_id, args or {}, user_id)
    except BrevoNotConnectedError as exc:
        return _err("brevo_not_connected", f"{exc}. Connect Brevo in SweepOS → Integrations.")
    except _BrevoError as exc:
        return _err("brevo_error", str(exc), status_code=exc.status_code)
    return _err("unknown_tool", name)

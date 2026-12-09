"""
Audit log for MCP write tools.

Every call to a write tool (anything not readOnlyHint) lands in audit_logs as an
mcp_tool_write event: who (user, org, OAuth client), which tool, the arguments, the
outcome, and for Intelligence writes the values the call replaced, so a bad agent write
can be traced and undone. Rate-limited write attempts are recorded too.

Written in its own session so a tool's rollback can't drop the row, and a failure here
never fails the tool call.
"""
from __future__ import annotations

import hashlib
import json
import logging
import uuid
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)

# Per-value caps on what is stored. Intelligence writes keep their full text (up to the
# tool's own caps) so they can be undone; other tools keep a digest of long strings.
MAX_STRING_CHARS = 4_000
MAX_SECTION_CHARS = 64_000
FULL_TEXT_TOOLS = frozenset(
    {"update_intelligence_profile", "update_offer_ladder", "save_email_template", "delete_email_template"}
)


def _digest(text: str) -> Dict[str, Any]:
    return {"_omitted": True, "chars": len(text), "sha256": hashlib.sha256(text.encode("utf-8")).hexdigest()}


def _shorten(value: Any) -> Any:
    if isinstance(value, str):
        return _digest(value) if len(value) > MAX_STRING_CHARS else value
    if isinstance(value, list):
        return [_shorten(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _shorten(v) for k, v in value.items()}
    return value


def _section(value: Any, keep_full: bool) -> Any:
    if value is None:
        return None
    value = value if keep_full else _shorten(value)
    text = json.dumps(value, default=str, ensure_ascii=False)
    return value if len(text) <= MAX_SECTION_CHARS else _digest(text)


def outcome_of(result: Any) -> Dict[str, Any]:
    """ok / error from an MCP tools/call result, with the error code and message."""
    if not isinstance(result, dict):
        return {"outcome": "error", "error": "no_result"}
    parts = result.get("content") or []
    text = next((p.get("text") for p in parts if isinstance(p, dict) and p.get("type") == "text"), None)
    parsed: Any = None
    if isinstance(text, str):
        try:
            parsed = json.loads(text)
        except ValueError:
            parsed = None
    if isinstance(parsed, dict) and parsed.get("error"):
        return {"outcome": "error", "error": str(parsed.get("error"))[:200],
                "message": str(parsed.get("message") or "")[:500]}
    if result.get("isError"):
        return {"outcome": "error", "error": "tool_error", "message": (text or "")[:500]}
    return {"outcome": "ok"}


def _client_name(db, grant_id: Optional[str]) -> Optional[str]:
    if not grant_id:
        return None
    try:
        from app.models.mcp_oauth import McpOAuthClient, McpOAuthGrant

        grant = db.query(McpOAuthGrant).filter(McpOAuthGrant.id == uuid.UUID(str(grant_id))).first()
        if grant is None:
            return None
        client = db.query(McpOAuthClient).filter(McpOAuthClient.client_id == grant.client_id).first()
        return (client.client_name if client else None) or grant.client_id
    except Exception:
        return None


def record_write(
    *,
    tool: str,
    org_id: uuid.UUID,
    user_id: Optional[uuid.UUID],
    auth_ctx: Optional[dict],
    arguments: Any,
    outcome: Dict[str, Any],
    before: Optional[Dict[str, Any]] = None,
    request_meta: Optional[dict] = None,
) -> None:
    from app.core.audit import log_security_event
    from app.db.session import SessionLocal
    from app.models.audit_log import AuditEventType

    keep_full = tool in FULL_TEXT_TOOLS
    meta = request_meta or {}
    ctx = auth_ctx or {}
    db = None
    try:
        db = SessionLocal()
        details: Dict[str, Any] = {
            "tool": tool,
            "client": _client_name(db, ctx.get("grant_id")),
            "grant_id": ctx.get("grant_id"),
            "role": ctx.get("role"),
            **outcome,
            "arguments": _section(arguments, keep_full),
        }
        if before is not None:
            details["before"] = _section(before, keep_full)
        log_security_event(
            db,
            AuditEventType.MCP_TOOL_WRITE,
            org_id=org_id,
            user_id=user_id,
            resource_type="mcp_tool",
            resource_id=tool,
            ip_address=meta.get("ip"),
            user_agent=(meta.get("user_agent") or "")[:500] or None,
            details=details,
        )
    except Exception:
        logger.warning("mcp write audit failed tool=%s org=%s", tool, org_id, exc_info=True)
    finally:
        if db is not None:
            db.close()

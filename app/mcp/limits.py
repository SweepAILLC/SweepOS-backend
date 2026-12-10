"""
Rate limits for the MCP endpoint.

AI clients (Claude, ChatGPT, Cursor) reach /mcp from their providers' shared egress IPs,
so a per-IP limit would make every user of one client share a single bucket. Requests
that carry an MCP bearer token are instead limited per connection (user + org) and per
org, and write tools get a tighter budget of their own. Requests without a token still
fall under the per-IP global throttle (app/middleware/global_rate_limit.py).

Backed by app.core.rate_limit.sliding_window_try_acquire: Redis when REDIS_URL is set
(shared across workers), in-memory per process otherwise. Refused attempts are not
counted, so a client that waits out Retry-After gets through.
"""
from __future__ import annotations

import logging
import uuid
from typing import Optional

from app.core.config import settings
from app.core.rate_limit import sliding_window_try_acquire

logger = logging.getLogger(__name__)

MINUTE = 60
HOUR = 3600


def _principal(ctx: dict, org_id: uuid.UUID) -> str:
    return f"{ctx.get('user_id') or ctx.get('sub') or 'anon'}:{org_id}"


def _acquire(key: str, limit: int, window: int) -> bool:
    if limit <= 0:
        return True
    return sliding_window_try_acquire(key, limit, window)


def check_requests(ctx: dict, org_id: uuid.UUID, messages: int = 1) -> Optional[int]:
    """Count JSON-RPC messages against the connection and org budgets.

    Returns None when allowed, else the seconds to wait before retrying."""
    who = _principal(ctx, org_id)
    for _ in range(max(1, messages)):
        if not _acquire(f"mcp:conn:{who}", settings.MCP_REQUESTS_PER_MINUTE, MINUTE):
            logger.warning("mcp rate limit: connection %s over %s/min", who, settings.MCP_REQUESTS_PER_MINUTE)
            return MINUTE
        if not _acquire(f"mcp:org:{org_id}", settings.MCP_ORG_REQUESTS_PER_MINUTE, MINUTE):
            logger.warning("mcp rate limit: org %s over %s/min", org_id, settings.MCP_ORG_REQUESTS_PER_MINUTE)
            return MINUTE
    return None


def _check_sop_write(ctx: dict, tool: str) -> Optional[int]:
    """Extra budget for the global SOP library: per user, whatever org the token is for."""
    from app.mcp.sop_tools import SOP_DESTRUCTIVE_TOOLS, SOP_TOOL_NAMES

    if tool not in SOP_TOOL_NAMES:
        return None
    user = ctx.get("user_id") or ctx.get("sub") or "anon"
    if not _acquire(f"mcp:sop:h:{user}", settings.MCP_SOP_WRITES_PER_HOUR, HOUR):
        logger.warning("mcp sop limit: user %s over %s writes/hour (%s)", user, settings.MCP_SOP_WRITES_PER_HOUR, tool)
        return HOUR
    if tool in SOP_DESTRUCTIVE_TOOLS and not _acquire(
        f"mcp:sop:del:h:{user}", settings.MCP_SOP_DELETES_PER_HOUR, HOUR
    ):
        logger.warning("mcp sop limit: user %s over %s deletes/hour", user, settings.MCP_SOP_DELETES_PER_HOUR)
        return HOUR
    return None


def check_write(ctx: dict, org_id: uuid.UUID, tool: str) -> Optional[int]:
    """Count one write-tool call. Returns None when allowed, else seconds to wait."""
    who = _principal(ctx, org_id)
    retry = _check_sop_write(ctx, tool)
    if retry is not None:
        return retry
    if not _acquire(f"mcp:write:m:{who}", settings.MCP_WRITES_PER_MINUTE, MINUTE):
        logger.warning("mcp write limit: %s over %s/min (%s)", who, settings.MCP_WRITES_PER_MINUTE, tool)
        return MINUTE
    if not _acquire(f"mcp:write:h:{who}", settings.MCP_WRITES_PER_HOUR, HOUR):
        logger.warning("mcp write limit: %s over %s/hour (%s)", who, settings.MCP_WRITES_PER_HOUR, tool)
        return HOUR
    return None

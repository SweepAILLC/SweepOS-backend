"""A slow MCP tool call must not hold the event loop.

mcp_endpoint is async; its tool work (database, provider APIs, LLM calls) runs on the
thread pool. If it ran on the loop, every other request on the worker, web app
included, would wait for the slowest tool.
"""
from __future__ import annotations

import asyncio
import time
import uuid
from unittest.mock import patch

import httpx
import pytest
from fastapi import FastAPI

from app.core.config import settings
from app.mcp import server as mcp_server


def test_slow_tool_does_not_block_other_requests(monkeypatch):
    monkeypatch.setattr(settings, "REDIS_URL", None, raising=False)
    ctx = {"user_id": str(uuid.uuid4()), "org_id": str(uuid.uuid4()), "role": "owner"}

    def slow_tool(*args, **kwargs):
        time.sleep(1.0)
        return mcp_server._text_result({"ok": True})

    app = FastAPI()
    app.include_router(mcp_server.router)

    @app.get("/ping")
    async def ping():
        return {"pong": True}

    async def scenario():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            call = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                    "params": {"name": "get_kpi_snapshot", "arguments": {}}}
            t0 = time.perf_counter()
            slow = asyncio.create_task(client.post("/mcp", json=call, headers={"Authorization": "Bearer good"}))
            await asyncio.sleep(0.1)  # the tool call is now running (or, if blocking, holding the loop)
            fast = await client.get("/ping")
            ping_secs = time.perf_counter() - t0
            res = await slow
            return fast, ping_secs, res

    with patch.object(mcp_server, "verify_mcp_access_token", return_value=ctx), \
            patch.object(mcp_server, "_run_tool", side_effect=slow_tool), \
            patch.object(mcp_server, "SessionLocal"):
        fast, ping_secs, res = asyncio.run(scenario())

    assert fast.status_code == 200
    assert ping_secs < 0.5, f"/ping answered after {ping_secs:.2f}s, behind the slow tool"
    assert res.status_code == 200 and "ok" in res.json()["result"]["content"][0]["text"]

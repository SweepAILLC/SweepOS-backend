"""
Context budget for MCP tool results.

A tool result lands in the AI client's context window, so an oversized one crowds out the
conversation and an AI reading a half-cut JSON string guesses at the rest. fit_result()
keeps every result under a character budget while staying valid JSON: it repeatedly
halves the largest list (or cuts the largest long string) and records what was dropped
under "_truncated", with a note telling the model how to get the rest.

Lists keep their leading items, so tools should return rows most-relevant first (newest,
highest spend, ...).
"""
from __future__ import annotations

import json
from typing import Any, Dict, List, Optional, Tuple

# ~4 characters per token: 40k chars is roughly 10k tokens.
DEFAULT_BUDGET_CHARS = 40_000

# Tools whose job is to return one long document page. Their own paging keeps a page
# under ~60k chars; the budget only has to leave room for the metadata around it.
LARGE_BUDGET_CHARS = 72_000
LARGE_BUDGET_TOOLS = {
    "get_call_transcript",
    "get_instagram_post",
    "get_resource_doc",
    "get_org_resource_library_item",
    "fetch",
}

_MIN_STRING_CUT = 1_500  # never shorten strings below this length
_MAX_PASSES = 200

TRUNCATION_NOTE = (
    "Result shortened to fit the context budget. Lists keep their first items (the most "
    "relevant or recent). Narrow the filters, lower the limit, or page with offset/page "
    "to see the rest."
)


def dumps(value: Any) -> str:
    """Compact JSON: no spaces after separators (saves ~10-15% on large payloads)."""
    return json.dumps(value, default=str, separators=(",", ":"), ensure_ascii=False)


def budget_for(tool_name: Optional[str]) -> int:
    return LARGE_BUDGET_CHARS if tool_name in LARGE_BUDGET_TOOLS else DEFAULT_BUDGET_CHARS


def _candidates(node: Any, path: str, out: List[Tuple[int, str, Any, Any, Any]], parent=None, key=None) -> int:
    """Collect shrinkable nodes as (size, path, node, parent, key); returns node size."""
    if isinstance(node, dict):
        size = 2
        for k, v in node.items():
            if k in ("_truncated", "_note"):
                size += len(dumps(v)) + len(k) + 4
                continue
            size += _candidates(v, f"{path}.{k}" if path else str(k), out, node, k) + len(str(k)) + 4
        return size
    if isinstance(node, list):
        size = 2
        for i, v in enumerate(node):
            size += _candidates(v, f"{path}[{i}]", out, node, i) + 1
        if len(node) > 1:
            out.append((size, path or "items", node, parent, key))
        return size
    if isinstance(node, str):
        size = len(node) + 2
        if len(node) > _MIN_STRING_CUT:
            out.append((size, path or "text", node, parent, key))
        return size
    return len(dumps(node))


def shrink(payload: Any, budget: int) -> Any:
    """Return payload (a JSON-able value) shrunk to fit budget, with truncation notes."""
    if len(dumps(payload)) <= budget:
        return payload
    root: Dict[str, Any] = dict(payload) if isinstance(payload, dict) else {"items": payload}
    notes: Dict[str, str] = {}
    totals: Dict[str, int] = {}
    reserve = 600  # room for the notes themselves
    for _ in range(_MAX_PASSES):
        if len(dumps(root)) + reserve <= budget:
            break
        found: List[Tuple[int, str, Any, Any, Any]] = []
        _candidates(root, "", found)
        if not found:
            break
        _, path, node, parent, key = max(found, key=lambda c: c[0])
        if parent is None:
            break
        totals.setdefault(path, len(node))
        if isinstance(node, list):
            keep = max(1, len(node) // 2)
            parent[key] = node[:keep]
            notes[path] = f"{keep} of {totals[path]}"
        else:
            keep = max(_MIN_STRING_CUT, len(node) // 2)
            if keep >= len(node):
                break
            parent[key] = node[:keep] + " …[cut]"
            notes[path] = f"{keep} of {totals[path]} chars"
    root["_truncated"] = notes
    root["_note"] = TRUNCATION_NOTE
    if len(dumps(root)) > budget:
        return {
            "error": "result_too_large",
            "_note": "This result could not be shortened enough. Narrow the filters or lower the limit.",
            "_truncated": notes,
        }
    return root


def fit_result(tool_name: Optional[str], result: Any) -> Any:
    """Apply the budget to an MCP tools/call result ({"content": [{"type": "text", ...}]}).

    Also strips hidden / direction-changing characters (app.mcp.safety.clean_text) from
    every text part, so third-party text can't smuggle instructions past the reader."""
    from app.mcp.safety import clean_text

    if not isinstance(result, dict):
        return result
    content = result.get("content")
    if not isinstance(content, list):
        return result
    budget = budget_for(tool_name)
    for part in content:
        if not isinstance(part, dict) or part.get("type") != "text":
            continue
        text = part.get("text")
        if isinstance(text, str):
            text = part["text"] = clean_text(text)
        if not isinstance(text, str) or len(text) <= budget:
            continue
        try:
            parsed = json.loads(text)
        except ValueError:
            part["text"] = text[: budget - 40] + "\n…[cut to fit the context budget]"
            continue
        part["text"] = dumps(shrink(parsed, budget))
    return result

"""Per-connection Meta rate-limit guard, shared by web and worker processes.

Meta's rule when a limit is hit is to stop calling until access returns: further calls
extend the block. Both Graph clients (Instagram Login on graph.instagram.com, Facebook
Login on graph.facebook.com) ask this guard before every call made with a connection's
token and report what Meta said afterwards:

- A throttle error (BUC 80002/80006/..., user 17, custom 613) cools that connection down
  for Meta's `estimated_time_to_regain_access`, or 5 minutes doubling per repeat (cap 1 h).
- App-wide throttle (code 4) cools every connection for a minute.
- Usage headers at 95%+ of a cap cool the connection down before Meta has to.
- Conversations API calls are paced to Meta's 2 per second per account.

The key is a hash of the access token: one key per connected account, no token stored.
State lives in Redis when REDIS_URL is set (shared across processes), else in memory.
"""

from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
from typing import Any, Dict, Optional, Tuple

logger = logging.getLogger(__name__)

APP_KEY = "app"
DEFAULT_COOLDOWN_SEC = 300.0
MAX_COOLDOWN_SEC = 3600.0
APP_COOLDOWN_SEC = 60.0
HIGH_USAGE_PCT = 95.0
CONVERSATIONS_MIN_INTERVAL_SEC = 0.5  # Meta: 2 calls/second per professional account
PACE_MAX_WAIT_SEC = 5.0

APP_THROTTLE_CODES = {4}
ACCOUNT_THROTTLE_CODES = {17, 32, 613, 80000, 80001, 80002, 80003, 80004, 80005, 80006, 80008, 80009, 80014}

_mem_lock = threading.Lock()
_mem_until: Dict[str, float] = {}
_mem_strikes: Dict[str, Tuple[int, float]] = {}
_mem_pace: Dict[str, float] = {}


def account_key(access_token: Optional[str]) -> Optional[str]:
    if not access_token:
        return None
    return hashlib.sha256(access_token.encode()).hexdigest()[:24]


def _redis():
    try:
        from app.core.rate_limit import _get_redis

        return _get_redis()
    except Exception:
        return None


def _cool_key(key: str) -> str:
    return f"meta_rl:cool:{key}"


def blocked_for(key: Optional[str]) -> float:
    """Seconds this connection (or the whole app) must still wait; 0 when free."""
    now = time.time()
    keys = [APP_KEY] + ([key] if key else [])
    r = _redis()
    if r is not None:
        try:
            vals = r.mget([_cool_key(k) for k in keys])
            return max([float(v) - now for v in vals if v] + [0.0])
        except Exception:
            logger.warning("meta_rate_guard: redis read failed; using memory")
    with _mem_lock:
        return max([_mem_until.get(k, 0.0) - now for k in keys] + [0.0])


def _label(key: str) -> str:
    return "the app" if key == APP_KEY else "a connection"


def _cool(key: str, seconds: float, reason: str) -> None:
    seconds = max(1.0, min(seconds, MAX_COOLDOWN_SEC))
    until = time.time() + seconds
    logger.warning("meta_rate_guard: cooling %s for %ds (%s)", _label(key), seconds, reason)
    r = _redis()
    if r is not None:
        try:
            # Never shorten an existing, longer cool-down.
            cur = r.get(_cool_key(key))
            if not cur or float(cur) < until:
                r.set(_cool_key(key), str(until), ex=int(seconds) + 1)
            return
        except Exception:
            logger.warning("meta_rate_guard: redis write failed; using memory")
    with _mem_lock:
        _mem_until[key] = max(_mem_until.get(key, 0.0), until)


def _next_backoff(key: str) -> float:
    """5 min, doubling for each throttle within the last hour, capped at 1 h."""
    r = _redis()
    strikes = 1
    if r is not None:
        try:
            sk = f"meta_rl:strikes:{key}"
            strikes = int(r.incr(sk))
            r.expire(sk, int(MAX_COOLDOWN_SEC))
        except Exception:
            r = None
    if r is None:
        with _mem_lock:
            n, ts = _mem_strikes.get(key, (0, 0.0))
            n = n + 1 if time.time() - ts < MAX_COOLDOWN_SEC else 1
            _mem_strikes[key] = (n, time.time())
            strikes = n
    return min(DEFAULT_COOLDOWN_SEC * (2 ** (strikes - 1)), MAX_COOLDOWN_SEC)


def _usage(headers: Any) -> Tuple[float, float]:
    """(highest usage percent, longest regain seconds) from Meta's usage headers."""
    pct, regain = 0.0, 0.0
    for name in ("x-app-usage", "x-business-use-case-usage"):
        try:
            raw = headers.get(name)
        except Exception:
            raw = None
        if not raw:
            continue
        try:
            parsed = json.loads(raw)
        except Exception:
            continue
        entries = []
        if isinstance(parsed, dict):
            if "call_count" in parsed:
                entries.append(parsed)
            for v in parsed.values():
                if isinstance(v, dict):
                    entries.append(v)
                elif isinstance(v, list):
                    entries.extend(x for x in v if isinstance(x, dict))
        for e in entries:
            for f in ("call_count", "total_time", "total_cputime"):
                try:
                    pct = max(pct, float(e.get(f) or 0))
                except (TypeError, ValueError):
                    pass
            try:
                regain = max(regain, float(e.get("estimated_time_to_regain_access") or 0) * 60)
            except (TypeError, ValueError):
                pass
    return pct, regain


def record_response(key: Optional[str], headers: Any, error_code: Optional[int]) -> None:
    """Call after every Meta response made with a connection's token."""
    pct, regain = _usage(headers)
    if error_code in APP_THROTTLE_CODES:
        _cool(APP_KEY, max(regain, APP_COOLDOWN_SEC), f"app throttle code {error_code}")
        return
    if not key:
        return
    if error_code in ACCOUNT_THROTTLE_CODES:
        _cool(key, regain or _next_backoff(key), f"throttle code {error_code}")
    elif regain > 0:
        _cool(key, regain, "Meta reports time to regain access")
    elif pct >= HIGH_USAGE_PCT:
        _cool(key, DEFAULT_COOLDOWN_SEC, f"usage at {pct:.0f}% of Meta's cap")


def pace_conversations(key: Optional[str]) -> bool:
    """Space Conversations API calls 0.5 s apart per account. False if no slot within 5 s."""
    if not key:
        return True
    deadline = time.monotonic() + PACE_MAX_WAIT_SEC
    r = _redis()
    while True:
        if r is not None:
            try:
                if r.set(f"meta_rl:pace:conv:{key}", "1", px=int(CONVERSATIONS_MIN_INTERVAL_SEC * 1000), nx=True):
                    return True
            except Exception:
                r = None
                continue
        else:
            with _mem_lock:
                last = _mem_pace.get(key, 0.0)
                now = time.monotonic()
                if now - last >= CONVERSATIONS_MIN_INTERVAL_SEC:
                    _mem_pace[key] = now
                    return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.1)


def _reset_for_tests() -> None:
    with _mem_lock:
        _mem_until.clear()
        _mem_strikes.clear()
        _mem_pace.clear()

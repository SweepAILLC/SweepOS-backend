"""
Minimal LLM HTTP client: Gemini (Google AI) or OpenAI chat completions.
Used for Fathom sentiment and AI health score. No extra deps beyond httpx.
"""
from __future__ import annotations

import json
import logging
import re
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

import httpx

from app.core.config import settings
from app.core.llm_budget import consume_llm_budget
from app.core.llm_exceptions import LLMBudgetExceededError, LLMSlotUnavailableError
from app.core.prompt_security import sanitize_llm_user_payload

logger = logging.getLogger(__name__)


def _resolve_provider_and_key() -> Tuple[str, Optional[str]]:
    prov = (settings.LLM_PROVIDER or "auto").lower()
    model = (settings.HEALTH_SCORE_LLM_MODEL or "").lower()
    gk = settings.GOOGLE_API_KEY or settings.LLM_API_KEY
    ok = settings.OPENAI_API_KEY
    if prov == "gemini":
        return "gemini", gk
    if prov == "openai":
        return "openai", ok or settings.LLM_API_KEY
    # auto: model name hints (gpt → OpenAI; gemini → Google)
    if "gpt" in model and ok:
        return "openai", ok
    if "gemini" in model and gk:
        return "gemini", gk
    if settings.OPENAI_API_KEY:
        return "openai", settings.OPENAI_API_KEY
    if gk:
        return "gemini", gk
    return "none", None


def llm_available() -> bool:
    _, key = _resolve_provider_and_key()
    return bool(key)


def chat_json(
    system_prompt: str,
    user_prompt: str,
    *,
    temperature: float = 0.0,
    timeout: float = 60.0,
    org_id: Optional[uuid.UUID] = None,
    model: Optional[str] = None,
    max_tokens: Optional[int] = None,
    max_input_chars: Optional[int] = None,
    min_user_chars: int = 0,
    feature: str = "unknown",
    prompt_version: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Single-turn chat; request JSON object in response. Parses first JSON object from text.

    org_id: when set, enforces per-org LLM budget (drops call if over limit — callers should handle failure).
    prompt_version: e.g. "v1.0" — LLM.md requires every prompt versioned and logged for traceability.
    """
    provider, api_key = _resolve_provider_and_key()
    if not api_key:
        raise RuntimeError("No LLM API key configured")

    if org_id is not None and not consume_llm_budget(org_id):
        raise LLMBudgetExceededError(str(org_id))

    from app.core.llm_slot import acquire_llm_slot, release_llm_slot

    if not acquire_llm_slot():
        raise LLMSlotUnavailableError()

    try:
        return _chat_json_after_budget(
            system_prompt,
            user_prompt,
            provider=provider,
            api_key=api_key,
            temperature=temperature,
            timeout=timeout,
            org_id=org_id,
            model=model,
            max_tokens=max_tokens,
            max_input_chars=max_input_chars,
            min_user_chars=min_user_chars,
            feature=feature,
            prompt_version=prompt_version,
        )
    finally:
        release_llm_slot()


def _chat_json_after_budget(
    system_prompt: str,
    user_prompt: str,
    *,
    provider: str,
    api_key: str,
    temperature: float,
    timeout: float,
    org_id,
    model,
    max_tokens,
    max_input_chars,
    min_user_chars: int,
    feature: str,
    prompt_version: Optional[str] = None,
) -> Dict[str, Any]:
    max_total = int(
        max_input_chars
        if max_input_chars is not None
        else getattr(settings, "LLM_MAX_INPUT_CHARS_TOTAL", 48000)
    )
    system_prompt, user_prompt = sanitize_llm_user_payload(
        system_prompt,
        user_prompt,
        max_total,
        min_user_chars=min_user_chars,
    )

    if provider == "gemini":
        parsed, usage = _gemini_generate_json(
            api_key, system_prompt, user_prompt, temperature, timeout, model=model
        )
    else:
        parsed, usage = _openai_chat_json(
            api_key,
            system_prompt,
            user_prompt,
            temperature,
            timeout,
            model=model,
            max_tokens=max_tokens,
        )

    if org_id is not None and usage:
        try:
            from app.services.llm_usage import record_llm_usage

            record_llm_usage(
                org_id=org_id,
                provider=provider,
                model=usage.get("model") or model,
                feature=feature,
                prompt_version=prompt_version,
                prompt_tokens=int(usage.get("prompt_tokens") or 0),
                completion_tokens=int(usage.get("completion_tokens") or 0),
                total_tokens=int(usage.get("total_tokens") or 0),
            )
        except Exception:
            logger.exception("llm usage hook failed")
    return parsed


def _gemini_generate_json(
    api_key: str,
    system: str,
    user: str,
    temperature: float,
    timeout: float,
    *,
    model: Optional[str] = None,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    model_name = (model or settings.HEALTH_SCORE_LLM_MODEL or "").strip()
    if not model_name.startswith("models/"):
        model_id = f"models/{model_name}"
    else:
        model_id = model_name
    url = f"https://generativelanguage.googleapis.com/v1beta/{model_id}:generateContent"
    body = {
        "systemInstruction": {"parts": [{"text": system}]},
        "contents": [{"role": "user", "parts": [{"text": user}]}],
        "generationConfig": {
            "temperature": temperature,
            "responseMimeType": "application/json",
        },
    }
    data = _post_with_retries(
        lambda c: c.post(url, params={"key": api_key}, json=body),
        timeout=timeout,
    )
    text = ""
    try:
        parts = data["candidates"][0]["content"]["parts"]
        text = "".join(p.get("text", "") for p in parts)
    except (KeyError, IndexError, TypeError):
        text = json.dumps(data)
    usage_meta = data.get("usageMetadata") or {}
    usage = {
        "model": model_name,
        "prompt_tokens": int(usage_meta.get("promptTokenCount") or 0),
        "completion_tokens": int(usage_meta.get("candidatesTokenCount") or 0),
        "total_tokens": int(usage_meta.get("totalTokenCount") or 0),
    }
    return _parse_json_object(text), usage


def _openai_chat_json(
    api_key: str,
    system: str,
    user: str,
    temperature: float,
    timeout: float,
    *,
    model: Optional[str] = None,
    max_tokens: Optional[int] = None,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    model_name = (model or settings.HEALTH_SCORE_LLM_MODEL or "").strip()
    url = "https://api.openai.com/v1/chat/completions"
    headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
    body = {
        "model": model_name,
        "temperature": temperature,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
    }
    if max_tokens and max_tokens > 0:
        # max_completion_tokens: the GPT-5 family rejects max_tokens with a 400
        # ("Unsupported parameter"), and every current chat model accepts this one.
        body["max_completion_tokens"] = int(max_tokens)
    data = _post_with_retries(
        lambda c: c.post(url, headers=headers, json=body),
        timeout=timeout,
    )
    try:
        choice = data["choices"][0]
        finish_reason = choice.get("finish_reason")
        text = choice["message"]["content"] or "{}"
    except (KeyError, IndexError, TypeError) as e:
        logger.warning("openai response shape unexpected model=%s err=%s", model_name, e)
        raise ValueError(f"LLM response missing choices: {e}")
    if finish_reason == "length":
        logger.warning(
            "openai response truncated (finish_reason=length) model=%s len=%s — increase max_tokens",
            model_name,
            len(text),
        )
    usage_raw = data.get("usage") or {}
    usage = {
        "model": model_name,
        "prompt_tokens": int(usage_raw.get("prompt_tokens") or 0),
        "completion_tokens": int(usage_raw.get("completion_tokens") or 0),
        "total_tokens": int(usage_raw.get("total_tokens") or 0),
    }
    try:
        return _parse_json_object(text), usage
    except ValueError:
        logger.warning(
            # Length only: the output can quote clients and leads verbatim (unredacted).
            "openai JSON parse failed model=%s finish=%s content_len=%d",
            model_name,
            finish_reason,
            len(text or ""),
        )
        raise


def _parse_json_object(text: str) -> Dict[str, Any]:
    text = text.strip()
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass
    m = re.search(r"\{[\s\S]*\}", text)
    if m:
        try:
            return json.loads(m.group(0))
        except json.JSONDecodeError:
            pass
    raise ValueError("LLM did not return valid JSON")


_RETRYABLE_STATUS = frozenset({429, 503, 502})


def _post_with_retries(post_fn, *, timeout: float, max_attempts: int = 3) -> Any:
    """POST with exponential backoff on transient errors (cost + provider stability)."""
    last_exc: Exception | None = None
    for attempt in range(max_attempts):
        try:
            with httpx.Client(timeout=timeout) as client:
                r = post_fn(client)
                if r.status_code in _RETRYABLE_STATUS and attempt < max_attempts - 1:
                    time.sleep(min(0.5 * (2 ** attempt), 8))
                    continue
                r.raise_for_status()
                return r.json()
        except httpx.TimeoutException as e:
            last_exc = e
            if attempt < max_attempts - 1:
                time.sleep(min(1.0 * (2 ** attempt), 10))
                continue
            raise RuntimeError(f"LLM request timed out after {timeout}s") from e
        except httpx.ConnectError as e:
            last_exc = e
            if attempt < max_attempts - 1:
                time.sleep(min(1.0 * (2 ** attempt), 10))
                continue
            raise RuntimeError("LLM provider connection failed") from e
        except httpx.HTTPStatusError as e:
            last_exc = e
            status = e.response.status_code if e.response is not None else "?"
            if e.response is not None and e.response.status_code in _RETRYABLE_STATUS and attempt < max_attempts - 1:
                time.sleep(min(0.5 * (2 ** attempt), 8))
                continue
            body_head = ""
            try:
                body_head = e.response.text[:300] if e.response is not None else ""
            except Exception:
                pass
            logger.warning("LLM HTTP %s error (non-retryable): %s", status, body_head)
            raise
    raise RuntimeError("LLM request exhausted retries") from last_exc


def truncate_for_tokens(text: Optional[str], max_chars: int = 12000) -> str:
    if not text:
        return ""
    t = text.strip()
    if len(t) <= max_chars:
        return t
    return t[: max_chars - 3] + "..."

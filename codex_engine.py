"""
codex_engine.py -- OpenAI Responses API compatibility & turn-compaction engine for XingChi & Codex.
"""

from __future__ import annotations

import asyncio
import copy
import json
import logging
import os
from pathlib import Path
import time
from typing import Any, Dict, List, Optional, Tuple

import httpx
from fastapi import Request, Response
from fastapi.responses import JSONResponse, StreamingResponse

logger = logging.getLogger("xingchi-proxy.codex")

UPSTREAM_URL = os.environ.get("XINGCHI_UPSTREAM", "https://api.xingchiapi.com").rstrip("/")
API_KEY = os.environ.get("XINGCHI_CODEX_API_KEY") or os.environ.get("XINGCHI_API", "")

MAX_ASSISTANT_TURNS = int(os.environ.get("CODEX_MAX_ASSISTANT_TURNS", os.environ.get("MAX_ASSISTANT_TURNS", "50")))
PRESERVE_RECENT_ASSISTANT_TURNS = int(
    os.environ.get("CODEX_PRESERVE_RECENT_ASSISTANT_TURNS", os.environ.get("PRESERVE_RECENT_ASSISTANT_TURNS", "25"))
)

_HTTP_CLIENT: Optional[httpx.AsyncClient] = None
MODELS_CACHE_TTL_S = float(os.environ.get("CODEX_MODELS_CACHE_TTL_S", "300"))
MODELS_UPSTREAM_TIMEOUT_S = float(os.environ.get("CODEX_MODELS_UPSTREAM_TIMEOUT_S", "2.5"))
_MODELS_CACHE: dict[str, Any] = {"fetched_at": 0.0, "payload": None}
_MODELS_CACHE_LOCK = asyncio.Lock()


def reset_models_cache_for_tests() -> None:
    _MODELS_CACHE["fetched_at"] = 0.0
    _MODELS_CACHE["payload"] = None

_STATS: dict[str, int] = {
    "total_requests": 0,
    "compacted_requests": 0,
    "retried_turn_limit_errors": 0,
    "successful_requests": 0,
    "failed_requests": 0,
}


def get_http_client() -> httpx.AsyncClient:
    global _HTTP_CLIENT
    if _HTTP_CLIENT is None or _HTTP_CLIENT.is_closed:
        limits = httpx.Limits(max_keepalive_connections=50, max_connections=100, keepalive_expiry=60.0)
        timeout = httpx.Timeout(300.0, connect=15.0)
        _HTTP_CLIENT = httpx.AsyncClient(limits=limits, timeout=timeout)
    return _HTTP_CLIENT


async def close_http_client() -> None:
    global _HTTP_CLIENT
    if _HTTP_CLIENT is not None and not _HTTP_CLIENT.is_closed:
        try:
            await _HTTP_CLIENT.aclose()
        except Exception:
            pass
    _HTTP_CLIENT = None


def is_assistant_turn(item: dict) -> bool:
    if not isinstance(item, dict):
        return False
    role = item.get("role")
    item_type = item.get("type")
    if role == "assistant":
        return True
    if item_type in ("function_call", "reasoning", "thought"):
        return True
    if isinstance(item_type, str) and ("assistant" in item_type.lower() or "call" in item_type.lower()):
        return True
    return False


def extract_text_from_content(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for p in content:
            if isinstance(p, dict):
                if p.get("type") in ("input_text", "output_text", "text"):
                    parts.append(p.get("text", ""))
            elif isinstance(p, str):
                parts.append(p)
        return "\n".join(parts)
    return str(content) if content else ""


def compact_conversation_turns(
    raw_input: List[dict],
    max_assistant_turns: int = MAX_ASSISTANT_TURNS,
    preserve_recent: int = PRESERVE_RECENT_ASSISTANT_TURNS,
) -> Tuple[List[dict], bool, int, int]:
    if not raw_input or not isinstance(raw_input, list):
        return raw_input, False, 0, 0

    assistant_indices = [i for i, item in enumerate(raw_input) if is_assistant_turn(item)]
    total_assistant = len(assistant_indices)
    if total_assistant <= max_assistant_turns:
        return raw_input, False, total_assistant, total_assistant

    keep_count = min(preserve_recent, total_assistant)
    cutoff_assistant_idx = assistant_indices[-keep_count]

    new_input: List[dict] = []
    older_recap_buffer: List[str] = []

    def flush_recap() -> None:
        if older_recap_buffer:
            recap_text = "\n\n".join(older_recap_buffer)
            new_input.append({
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": f"[Context from prior conversation turns]:\n{recap_text}"}],
            })
            older_recap_buffer.clear()

    for i in range(cutoff_assistant_idx):
        item = raw_input[i]
        if not isinstance(item, dict):
            continue
        item_type = item.get("type")
        role = item.get("role")

        if i == 0 and (role in ("user", "developer", "system") or item_type == "message"):
            new_input.append(item)
            continue

        if is_assistant_turn(item) or role == "assistant":
            text = extract_text_from_content(item.get("content"))
            if text:
                older_recap_buffer.append(f"Assistant: {text.strip()}")
            elif item_type == "function_call":
                fn_name = item.get("name", "tool")
                fn_args = item.get("arguments", "{}")
                if isinstance(fn_args, dict):
                    fn_args = json.dumps(fn_args)
                older_recap_buffer.append(f"Called tool `{fn_name}` with args: {fn_args}")
            continue

        if role == "user":
            text = extract_text_from_content(item.get("content"))
            if text:
                older_recap_buffer.append(f"User: {text.strip()}")
            continue

        if item_type == "function_call_output" or "output" in item:
            call_id = item.get("call_id", "")
            out = item.get("output", "")
            if isinstance(out, str) and len(out) > 500:
                out = out[:500] + "... [truncated historical output]"
            older_recap_buffer.append(f"Tool `{call_id}` returned: {out}")
            continue

        if role in ("system", "developer"):
            flush_recap()
            new_input.append(item)
            continue

        flush_recap()
        if not (is_assistant_turn(item) or item.get("role") == "assistant"):
            new_input.append(item)

    flush_recap()
    for i in range(cutoff_assistant_idx, len(raw_input)):
        new_input.append(raw_input[i])

    new_assistant_count = sum(1 for item in new_input if is_assistant_turn(item))
    logger.info("Codex turn compaction: %d -> %d assistant turns", total_assistant, new_assistant_count)
    return new_input, True, total_assistant, new_assistant_count


def _read_custom_models() -> list[dict[str, Any]]:
    custom_catalog_path = Path.home() / ".codex" / "custom-models.json"
    if not custom_catalog_path.exists():
        return []
    try:
        with open(custom_catalog_path, "r", encoding="utf-8") as f:
            models = json.load(f).get("models", [])
            return models if isinstance(models, list) else []
    except Exception as e:
        logger.warning("Failed to read custom-models.json: %s", e)
        return []


def _with_custom_models(payload: Dict[str, Any], cached_models: list[dict[str, Any]]) -> Dict[str, Any]:
    merged = copy.deepcopy(payload)
    if cached_models:
        merged["models"] = cached_models
    return merged


async def list_models(request: Request) -> JSONResponse:
    cached_models = _read_custom_models()
    now = time.monotonic()
    cached_payload = _MODELS_CACHE.get("payload")
    if cached_payload is not None and (now - float(_MODELS_CACHE.get("fetched_at", 0.0))) < MODELS_CACHE_TTL_S:
        return JSONResponse(status_code=200, content=_with_custom_models(cached_payload, cached_models))

    auth = request.headers.get("authorization") or (f"Bearer {API_KEY}" if API_KEY else "")
    headers: dict[str, str] = {
        "Authorization": auth,
    }
    incoming_ua = request.headers.get("user-agent")
    if incoming_ua:
        headers["User-Agent"] = incoming_ua
    originator = request.headers.get("originator")
    if originator:
        headers["originator"] = originator

    async with _MODELS_CACHE_LOCK:
        now = time.monotonic()
        cached_payload = _MODELS_CACHE.get("payload")
        if cached_payload is not None and (now - float(_MODELS_CACHE.get("fetched_at", 0.0))) < MODELS_CACHE_TTL_S:
            return JSONResponse(status_code=200, content=_with_custom_models(cached_payload, cached_models))

        try:
            client = get_http_client()
            resp = await client.get(f"{UPSTREAM_URL}/v1/models", headers=headers, timeout=MODELS_UPSTREAM_TIMEOUT_S)
            if resp.status_code == 200:
                data = resp.json()
                _MODELS_CACHE["payload"] = data
                _MODELS_CACHE["fetched_at"] = time.monotonic()
                return JSONResponse(status_code=200, content=_with_custom_models(data, cached_models))
        except Exception as e:
            logger.warning("Upstream Codex /models fetch failed: %s", e)

        if cached_payload is not None:
            return JSONResponse(status_code=200, content=_with_custom_models(cached_payload, cached_models))

    fallback: Dict[str, Any] = {
        "object": "list",
        "data": [
            {"id": "gpt-6.3-astra", "object": "model", "context_window": 1048576},
            {"id": "gpt-6.1-sol", "object": "model", "context_window": 272000},
            {"id": "gpt-6-astra", "object": "model", "context_window": 272000},
            {"id": "gpt-5.5", "object": "model", "context_window": 272000},
        ],
    }
    return JSONResponse(status_code=200, content=_with_custom_models(fallback, cached_models))


async def handle_responses(request: Request) -> Response:
    _STATS["total_requests"] += 1
    body_bytes = await request.body()
    try:
        req_json = json.loads(body_bytes.decode("utf-8"))
    except Exception:
        _STATS["failed_requests"] += 1
        return JSONResponse(status_code=400, content={"error": "Invalid JSON"})

    raw_input = req_json.get("input", [])
    compacted_input, was_compacted, _, _ = compact_conversation_turns(
        raw_input, max_assistant_turns=MAX_ASSISTANT_TURNS, preserve_recent=PRESERVE_RECENT_ASSISTANT_TURNS
    )
    if was_compacted:
        _STATS["compacted_requests"] += 1
        req_json["input"] = compacted_input

    auth_header = request.headers.get("authorization")
    token = API_KEY
    if auth_header and "bearer" in auth_header.lower():
        extracted = auth_header.split(None, 1)[1].strip()
        if extracted and not extracted.startswith("local-") and extracted != "dummy":
            token = extracted

    upstream_headers: dict[str, str] = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "text/event-stream",
    }
    for hdr_in, hdr_out in (
        ("user-agent", "User-Agent"),
        ("originator", "originator"),
        ("session_id", "session_id"),
        ("conversation_id", "conversation_id"),
    ):
        val = request.headers.get(hdr_in)
        if val:
            upstream_headers[hdr_out] = val
    client = get_http_client()

    async def call_upstream(payload: dict) -> httpx.Response:
        req = client.build_request(
            "POST",
            f"{UPSTREAM_URL}/v1/responses",
            content=json.dumps(payload).encode("utf-8"),
            headers=upstream_headers,
            timeout=300.0,
        )
        return await client.send(req, stream=True)

    resp = await call_upstream(req_json)
    if resp.status_code == 400:
        err_bytes = await resp.aread()
        err_text = err_bytes.decode("utf-8", errors="ignore")
        await resp.aclose()
        if any(m in err_text for m in ("session_turn_limit_exceeded", "105 轮", "100 轮", "达到上限", "model turns")):
            for keep_n in (15, 8):
                _STATS["retried_turn_limit_errors"] += 1
                _STATS["compacted_requests"] += 1
                agg_input, _, _, _ = compact_conversation_turns(raw_input, max_assistant_turns=1, preserve_recent=keep_n)
                req_json["input"] = agg_input
                resp = await call_upstream(req_json)
                if resp.status_code != 400:
                    break
                retry_bytes = await resp.aread()
                await resp.aclose()
                if not any(m in retry_bytes.decode("utf-8", errors="ignore") for m in ("session_turn_limit_exceeded", "105 轮", "100 轮", "达到上限", "model turns")):
                    _STATS["failed_requests"] += 1
                    return Response(content=retry_bytes, status_code=400, media_type="application/json")
        else:
            _STATS["failed_requests"] += 1
            return Response(content=err_bytes, status_code=400, media_type=resp.headers.get("content-type", "application/json"))

    if resp.status_code != 200:
        err_body = await resp.aread()
        await resp.aclose()
        _STATS["failed_requests"] += 1
        return Response(content=err_body, status_code=resp.status_code, media_type=resp.headers.get("content-type", "application/json"))

    _STATS["successful_requests"] += 1

    async def sse_stream():
        try:
            async for chunk in resp.aiter_raw():
                yield chunk
        finally:
            await resp.aclose()

    return StreamingResponse(
        sse_stream(),
        status_code=200,
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )

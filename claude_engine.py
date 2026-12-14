"""
claude_engine.py -- Local Anthropic Messages API compatibility & resilience engine for XingChi.

Fixes transport and gateway instability (HTTP 502/503/504, broken/empty SSE
streams, pre-commit transient SSE errors, and multi-worker thundering-herd
bursts) between Claude Code and https://api.xingchiapi.com.

Hard guarantees
---------------
  * Model selection is NEVER rewritten (no automatic model fallback).
  * Client headers (User-Agent, x-app, anthropic-beta, x-api-key, etc.) are
    forwarded untouched apart from hop-by-hop headers and Accept-Encoding.
  * SSE payload bytes are NEVER rewritten; non-Anthropic junk frames are
    dropped whole.
  * Once a content byte has been forwarded to Claude Code, a request is NEVER
    replayed so output/tool calls cannot be duplicated.
  * Credentials, prompts, and model output are NEVER logged or served by
    diagnostic endpoints.
  * Loopback bind (127.0.0.1) by default unless --host is explicitly passed.
"""

from __future__ import annotations

import argparse
import asyncio
import codecs
import copy
import hashlib
import ipaddress
import json
import os
import random
import re
import secrets
import socket
import sys
import time
from collections import OrderedDict, deque
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime, parsedate_tz
from pathlib import Path
from typing import Any, AsyncIterator, Mapping, Optional
from urllib.parse import unquote_plus, urlsplit


def _load_env() -> None:
    """Populate unset os.environ keys from an adjacent .env file if present."""
    env_path = Path(__file__).resolve().parent / ".env"
    if not env_path.is_file():
        return
    try:
        with env_path.open("r", encoding="utf-8") as fh:
            for raw_line in fh:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, val = line.split("=", 1)
                key = key.strip()
                val = val.strip().strip("\"'")
                if key:
                    os.environ.setdefault(key, val)
    except OSError:
        pass


_load_env()

import httpx
from fastapi import Request
from fastapi.responses import HTMLResponse, JSONResponse, Response, StreamingResponse

# ----------------------------------------------------------------------------
# Resilient DNS, TCP Keep-Alive, and Windows Proactor Teardown Guards
# ----------------------------------------------------------------------------

_ORIG_GETADDRINFO = socket.getaddrinfo
_ORIG_SOCKET_INIT = socket.socket.__init__
DYNAMIC_DNS_CACHE: dict[str, list[tuple[Any, ...]]] = {}


def _rewrite_addr_port(sockaddr: tuple[Any, ...], port: Any) -> tuple[Any, ...]:
    if len(sockaddr) <= 2:
        return (sockaddr[0], port)
    return (sockaddr[0], port, *sockaddr[2:])


def _resilient_getaddrinfo(host: Any, port: Any, *args: Any, **kwargs: Any) -> list[tuple[Any, ...]]:
    host_str = host.decode("utf-8", errors="ignore") if isinstance(host, (bytes, bytearray)) else str(host or "")
    host_lower = host_str.strip().lower()
    try:
        records = _ORIG_GETADDRINFO(host, port, *args, **kwargs)
        if records and host_lower and host_lower not in ("localhost", "127.0.0.1", "::1"):
            DYNAMIC_DNS_CACHE[host_lower] = records
        return records
    except socket.gaierror:
        cached = DYNAMIC_DNS_CACHE.get(host_lower)
        if cached:
            bump("dns_fallback_hits")
            log(f"[DNS Fallback] Reusing cached IPs for {host_lower}")
            try:
                num_port = int(port)
            except (TypeError, ValueError):
                num_port = port
            return [(f, t, p, c, _rewrite_addr_port(sa, num_port)) for (f, t, p, c, sa) in cached]
        raise


def _install_network_guards() -> None:
    if socket.getaddrinfo is not _resilient_getaddrinfo:
        socket.getaddrinfo = _resilient_getaddrinfo

    def _keepalive_socket_init(self: socket.socket, *args: Any, **kwargs: Any) -> None:
        _ORIG_SOCKET_INIT(self, *args, **kwargs)
        try:
            if self.family in (socket.AF_INET, socket.AF_INET6) and self.type == socket.SOCK_STREAM:
                self.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                if hasattr(socket, "TCP_KEEPIDLE"):
                    self.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 30)
                if hasattr(socket, "TCP_KEEPINTVL"):
                    self.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 10)
                if hasattr(socket, "TCP_KEEPCNT"):
                    self.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 3)
        except OSError:
            pass

    if socket.socket.__init__ is not _keepalive_socket_init:
        socket.socket.__init__ = _keepalive_socket_init  # type: ignore[method-assign]


def _install_proactor_teardown_guard() -> None:
    """Guard Windows Proactor teardown against benign WinError 10054 during shutdown()."""
    if sys.platform != "win32":
        return
    try:
        import asyncio.proactor_events as _proactor_events
    except ImportError:
        return
    transport_cls = getattr(_proactor_events, "_ProactorBasePipeTransport", None)
    if transport_cls is None or getattr(transport_cls, "_xingchi_teardown_guarded", False):
        return
    orig_call_connection_lost = transport_cls._call_connection_lost

    def _safe_call_connection_lost(self: Any, exc: Any) -> None:
        if getattr(self, "_called_connection_lost", False):
            return
        try:
            orig_call_connection_lost(self, exc)
        except OSError:
            if getattr(self, "_called_connection_lost", False):
                raise
            sock = getattr(self, "_sock", None)
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
            self._sock = None
            server = getattr(self, "_server", None)
            if server is not None:
                server._detach()
                self._server = None
            self._called_connection_lost = True

    transport_cls._call_connection_lost = _safe_call_connection_lost
    transport_cls._xingchi_teardown_guarded = True


_install_network_guards()
_install_proactor_teardown_guard()

# ----------------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------------

UPSTREAM = os.environ.get("XINGCHI_UPSTREAM", "https://api.xingchiapi.com").rstrip("/")
_UPSTREAM_SPLIT = urlsplit(UPSTREAM)
UPSTREAM_SAFE = f"{_UPSTREAM_SPLIT.scheme}://{_UPSTREAM_SPLIT.netloc}" if _UPSTREAM_SPLIT.netloc else UPSTREAM
DEFAULT_LISTEN_HOST = "127.0.0.1"


def is_loopback_host(host: str) -> bool:
    cleaned = (host or "").strip().strip("[]")
    if cleaned.lower() in ("", "localhost", "127.0.0.1", "::1"):
        return True
    try:
        return ipaddress.ip_address(cleaned).is_loopback
    except ValueError:
        return False


def _extract_uvicorn_bind_overrides(argv: list[str], default_host: str, default_port: int) -> tuple[str, int]:
    if not argv:
        return default_host, default_port
    exe_name = Path(argv[0]).name.lower()
    if "uvicorn" not in exe_name and "proxy:app" not in argv[1:]:
        return default_host, default_port
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--host", default=default_host)
    parser.add_argument("--port", type=int, default=default_port)
    try:
        known, _ = parser.parse_known_args(argv[1:])
    except SystemExit:
        return default_host, default_port
    host = (known.host or "").strip() or default_host
    port = known.port if 1 <= known.port <= 65535 else default_port
    return host, port


LISTEN_HOST, PORT = _extract_uvicorn_bind_overrides(
    sys.argv,
    DEFAULT_LISTEN_HOST,
    int(os.environ.get("PROXY_PORT", "8790")),
)

MAX_ATTEMPTS = max(1, int(os.environ.get("PROXY_MAX_ATTEMPTS", "5")))
BACKOFF_BASE_MS = max(50, int(os.environ.get("PROXY_BACKOFF_BASE_MS", "750")))
BACKOFF_MAX_MS = max(BACKOFF_BASE_MS, int(os.environ.get("PROXY_BACKOFF_MAX_MS", "8000")))

PRIME_TIMEOUT_S = float(os.environ.get("PROXY_PRIME_TIMEOUT_S", "120"))
CONNECT_TIMEOUT_S = float(os.environ.get("PROXY_CONNECT_TIMEOUT_S", "15"))
READ_TIMEOUT_S = float(os.environ.get("PROXY_READ_TIMEOUT_S", "600"))
SSE_HEARTBEAT_INTERVAL_S = float(os.environ.get("PROXY_SSE_HEARTBEAT_S", "15"))

STREAM_MODE = os.environ.get("PROXY_STREAM_MODE", "normal").strip().lower()
if STREAM_MODE not in ("normal", "reliable"):
    STREAM_MODE = "normal"
RELIABLE_MAX_BYTES = int(os.environ.get("PROXY_RELIABLE_MAX_BYTES", str(16 * 1024 * 1024)))
MAX_IMAGES_PER_REQUEST = int(os.environ.get("PROXY_MAX_IMAGES", "35"))
MAX_ASSISTANT_TURNS = int(os.environ.get("PROXY_MAX_ASSISTANT_TURNS", "70"))
COMPACT_STRIDE = max(1, int(os.environ.get("PROXY_COMPACT_STRIDE", "35")))

FIVE_XX_COOLDOWN_S = float(os.environ.get("PROXY_5XX_COOLDOWN_S", "1.2"))
SSE_RATE_LIMIT_MAX_ATTEMPTS = int(os.environ.get("PROXY_SSE_RATE_LIMIT_MAX_ATTEMPTS", "6"))
RATE_LIMIT_BASE_DELAY_S = float(os.environ.get("PROXY_RATE_LIMIT_BASE_S", "2.0"))
RATE_LIMIT_MAX_DELAY_S = float(os.environ.get("PROXY_RATE_LIMIT_MAX_DELAY_S", "15.0"))
MAX_RATE_LIMIT_WAIT_S = float(os.environ.get("PROXY_MAX_RATE_LIMIT_WAIT_S", "45.0"))
RECOVERY_STAGGER_S = float(os.environ.get("PROXY_RECOVERY_STAGGER_S", "0.5"))
RETRY_429 = os.environ.get("PROXY_RETRY_429", "0") not in ("0", "", "false", "False")
DEFAULT_RETRY_AFTER_S = int(os.environ.get("PROXY_RETRY_AFTER_S", "15"))
VERBOSE = os.environ.get("PROXY_VERBOSE", "0") not in ("0", "", "false", "False")
MAX_RECOVERY_CHECKPOINTS = int(os.environ.get("PROXY_MAX_RECOVERY_CHECKPOINTS", "32"))
EVENT_BUFFER = max(50, int(os.environ.get("PROXY_EVENT_BUFFER", "600")))

COMMIT_EVENTS = {"content_block_start", "content_block_delta"}
JUNK_TYPE_MARKERS = ("billing", "usage_summary", "credit", "quota", "balance")
TRANSIENT_5XX_STATUSES = frozenset({500, 502, 503, 504, 520, 521, 522, 524})
TRANSIENT_SSE_ERROR_TYPES = frozenset({"upstream_error", "api_error", "overloaded_error", "server_error"})
PERMANENT_SSE_ERROR_TYPES = frozenset({"invalid_request_error", "authentication_error", "permission_error", "not_found_error"})

CONTENT_BLOCKED_MARKERS = (
    "content-blocked", "content_blocked", "content blocked",
    "blocked by content policy", "content policy violation",
    "content_filter", "content_policy", "flagged by moderation",
)
SATURATION_MARKERS = (
    "all providers are saturated", "providers are saturated",
    "no available provider", "provider capacity", "all channels are busy",
)
SESSION_HEADER_CANDIDATES = ("x-session-id", "x-claude-session-id", "anthropic-session-id", "x-conversation-id")
NULLABLE_STRIP_KEYS = (
    "metadata", "system", "tools", "tool_choice", "stop_sequences",
    "temperature", "top_p", "top_k", "thinking", "service_tier",
)

HOP_BY_HOP = frozenset({
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailer", "transfer-encoding", "upgrade", "host", "content-length", "accept-encoding",
})
STRIP_RESPONSE_HEADERS = HOP_BY_HOP | {"content-encoding", "date"}
SENSITIVE_QUERY_KEYS = frozenset({
    "api_key", "apikey", "key", "access_token", "refresh_token", "id_token",
    "token", "auth", "authorization", "secret", "client_secret", "password",
    "passwd", "pwd", "signature", "sig", "credential", "credentials",
})

# ----------------------------------------------------------------------------
# Stats & Diagnostic Event Ring Buffer
# ----------------------------------------------------------------------------

STATS: dict[str, int] = {
    "total_requests": 0,
    "successful_requests": 0,
    "empty_200_responses": 0,
    "malformed_streams": 0,
    "retries": 0,
    "retries_successful": 0,
    "upstream_5xx": 0,
    "upstream_502": 0,
    "upstream_4xx": 0,
    "upstream_400": 0,
    "upstream_401": 0,
    "upstream_403": 0,
    "upstream_429": 0,
    "upstream_429_saturated": 0,
    "upstream_other_4xx": 0,
    "upstream_refusals": 0,
    "upstream_400_content_blocked": 0,
    "dropped_sse_frames": 0,
    "post_commit_failures": 0,
    "client_disconnects": 0,
    "local_404_responses": 0,
    "failed_requests": 0,
    "retry_after_added": 0,
    "rate_limit_converted": 0,
    "sse_rate_limits_caught": 0,
    "sse_upstream_errors_retried": 0,
    "rate_limit_wait_ms_total": 0,
    "dns_fallback_hits": 0,
    "images_pruned_total": 0,
    "compacted_requests": 0,
    "turn_limit_retries": 0,
    "recovery_checkpoints_saved": 0,
    "recovery_checkpoint_hits": 0,
    "recovery_checkpoint_misses": 0,
    "content_blocked_events": 0,
    "content_blocked_sessions": 0,
    "reliable_stream_requests": 0,
    "reliable_stream_completed": 0,
    "reliable_stream_retry_attempts": 0,
    "reliable_stream_recovered": 0,
    "reliable_stream_exhausted": 0,
    "reliable_stream_buffer_limit_exceeded": 0,
    "reliable_stream_bytes_buffered": 0,
    "reliable_stream_client_disconnects": 0,
}

_STARTED_AT = time.time()
_EVENTS: deque[dict[str, Any]] = deque(maxlen=EVENT_BUFFER)
_EVENT_SEQ = 0

_SECRET_MASKS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"tail=\.\.\.[^\s>]{1,8}"), "tail=...****"),
    (re.compile(r"sk-ant-[A-Za-z0-9_\-]{4,}"), "sk-ant-****"),
    (re.compile(r"(?<!\w)sk-[A-Za-z0-9_\-]{16,}"), "sk-****"),
    (re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._\-]{4,}"), "Bearer ****"),
    (re.compile(r"(?i)(?<!\w)(api[-_]?key|access[-_]?token|refresh[-_]?token|authorization|token|secret|password)=([^&\s\"']+)"), r"\1=****"),
)
_EVENT_KINDS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"^(?:GET|POST|PUT|PATCH|DELETE|OPTIONS) \S+ ->"), "request"),
    (re.compile(r"^(?:final failure|all \d+ attempts failed|non-transient failure|no credential|post-commit|HTTP 5\d\d)"), "fail"),
    (re.compile(r"^(?:retrying in|invalid response|discarding unusable|client disconnected|forwarding upstream HTTP|HTTP 4\d\d|rate limit|upstream sent pre-commit|\[DNS Fallback\]|pruned )"), "warn"),
    (re.compile(r"^(?:HTTP 2\d\d|stream complete|buffered stream complete|valid Anthropic SSE|forwarding stream|non-stream response OK|recovered on attempt)"), "ok"),
)


def bump(key: str, n: int = 1) -> None:
    STATS[key] = STATS.get(key, 0) + n


def mask_secrets(msg: str) -> str:
    for pattern, repl in _SECRET_MASKS:
        msg = pattern.sub(repl, msg)
    return msg


def record_event(msg: str) -> None:
    global _EVENT_SEQ
    if msg.startswith("=========="):
        return
    text = mask_secrets(msg)
    kind = "info"
    for pat, label in _EVENT_KINDS:
        if pat.match(text):
            kind = label
            break
    _EVENT_SEQ += 1
    _EVENTS.append({"seq": _EVENT_SEQ, "t": round(time.time(), 3), "kind": kind, "text": text})


def log(msg: str) -> None:
    ts = time.strftime("%H:%M:%S")
    print(f"[{ts}] [xingchi-claude-proxy] {mask_secrets(msg)}", flush=True)
    record_event(msg)


def vlog(msg: str) -> None:
    if VERBOSE:
        log(msg)


def redact_query(query: str) -> str:
    if not query:
        return ""
    parts = []
    for seg in query.split("&"):
        if "=" in seg:
            k, v = seg.split("=", 1)
            if unquote_plus(k).strip().lower() in SENSITIVE_QUERY_KEYS and v:
                parts.append(f"{k}=****")
                continue
        parts.append(seg)
    return "&".join(parts)


# ----------------------------------------------------------------------------
# SSE Parsing & Framing
# ----------------------------------------------------------------------------


class SSEFramer:
    SEPARATOR = "\n\n"

    def __init__(self) -> None:
        self._decode = codecs.getincrementaldecoder("utf-8")(errors="replace").decode
        self._carry = ""

    def feed(self, chunk: bytes) -> list[str]:
        self._carry += self._decode(chunk).replace("\r\n", "\n")
        if self.SEPARATOR not in self._carry:
            return []
        pieces = self._carry.split(self.SEPARATOR)
        self._carry = pieces.pop()
        return [p for p in pieces if p.strip()]

    def flush(self) -> Optional[str]:
        remainder, self._carry = self._carry, ""
        return remainder if remainder.strip() else None


def split_trailing_frames(remainder: str) -> list[str]:
    frames: list[str] = []
    current: list[str] = []
    for line in remainder.split("\n"):
        if line.startswith("event:") and any(l.startswith("data:") for l in current):
            frames.append("\n".join(current))
            current = []
        current.append(line)
    if current:
        frames.append("\n".join(current))
    return [f for f in frames if f.strip()]


def encode_frame(text: str) -> bytes:
    return (text.rstrip("\n") + SSEFramer.SEPARATOR).encode("utf-8")


def parse_frame(frame: str) -> tuple[str, Optional[Any], bool]:
    event_name = ""
    data_lines: list[str] = []
    for line in frame.split("\n"):
        if line.startswith("event:"):
            event_name = line[6:].strip()
        elif line.startswith("data:"):
            data_lines.append(line[5:].lstrip())
    raw_data = "\n".join(data_lines).strip()
    if not raw_data:
        return event_name, None, False
    if raw_data == "[DONE]":
        return event_name or "[DONE]", None, False
    try:
        parsed = json.loads(raw_data)
    except (json.JSONDecodeError, ValueError):
        return event_name, None, False
    if isinstance(parsed, dict):
        event_name = parsed.get("type") or event_name
    return event_name, parsed, True


def drop_reason(event_type: str, data: Any, parseable: bool) -> Optional[str]:
    if event_type == "[DONE]":
        return "openai_style_done_sentinel"
    if not parseable and data is None:
        return "empty_or_unparseable_frame" if not event_type else "non_json_data"
    if data is None:
        return "data_null"
    if not isinstance(data, dict):
        return "data_not_an_object"
    lowered = (event_type or "").lower()
    for marker in JUNK_TYPE_MARKERS:
        if marker in lowered:
            return f"non_anthropic_metadata:{marker}"
    if not event_type:
        return "missing_event_type"
    return None


def error_frame(message: str, err_type: str = "api_error") -> bytes:
    payload = {"type": "error", "error": {"type": err_type, "message": message}}
    return f"event: error\ndata: {json.dumps(payload)}\n\n".encode("utf-8")


# ----------------------------------------------------------------------------
# Request Preparation & Image Pruning
# ----------------------------------------------------------------------------


def resolve_api_key() -> str:
    for var in ("XINGCHI_API_KEY", "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"):
        val = os.environ.get(var)
        if val and val.strip():
            return val.strip()
    return ""


def build_upstream_headers(client_headers: dict[str, str]) -> dict[str, str]:
    """Forward Claude Code's headers faithfully while normalizing hop-by-hop & encoding."""
    headers = {k: v for k, v in client_headers.items() if k.lower() not in HOP_BY_HOP}
    headers["accept-encoding"] = "identity"
    lower = {k.lower() for k in headers}
    if "x-api-key" not in lower and "authorization" not in lower:
        api_key = resolve_api_key()
        if api_key:
            headers["x-api-key"] = api_key
    if "anthropic-version" not in lower:
        headers["anthropic-version"] = "2023-06-01"
    return headers


def sanitize_body(body: bytes) -> tuple[bytes, list[str], bool]:
    if not body:
        return body, [], False
    try:
        data = json.loads(body.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
        return body, [], False
    if not isinstance(data, dict):
        return body, [], False
    stream_requested = data.get("stream") is True
    stripped = [k for k in NULLABLE_STRIP_KEYS if k in data and data[k] is None]
    if not stripped:
        return body, [], stream_requested
    for k in stripped:
        del data[k]
    return json.dumps(data).encode("utf-8"), stripped, stream_requested


def is_anthropic_image_block(part: Any) -> bool:
    if not isinstance(part, dict):
        return False
    ptype = str(part.get("type", "")).lower()
    return ptype in ("image", "image_url", "input_image", "computer_screenshot") or "image_url" in part


def prune_excess_images_body(body: bytes, max_images: int) -> tuple[bytes, int]:
    if not body or max_images <= 0:
        return body, 0
    try:
        data = json.loads(body.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
        return body, 0
    if not isinstance(data, dict) or not isinstance(data.get("messages"), list):
        return body, 0

    refs: list[tuple[int, int, Optional[int]]] = []
    for mi, msg in enumerate(data["messages"]):
        if not isinstance(msg, dict) or not isinstance(msg.get("content"), list):
            continue
        for pi, part in enumerate(msg["content"]):
            if is_anthropic_image_block(part):
                refs.append((mi, pi, None))
            elif isinstance(part, dict) and str(part.get("type", "")).lower() == "tool_result":
                nested = part.get("content")
                if isinstance(nested, list):
                    for ni, sub in enumerate(nested):
                        if is_anthropic_image_block(sub):
                            refs.append((mi, pi, ni))
    if len(refs) <= max_images:
        return body, 0

    clean = copy.deepcopy(data)
    to_prune = len(refs) - max_images
    placeholder = {"type": "text", "text": "[Historical screenshot omitted: request exceeded image limit]"}
    for mi, pi, ni in refs[:to_prune]:
        if ni is None:
            clean["messages"][mi]["content"][pi] = placeholder
        else:
            clean["messages"][mi]["content"][pi]["content"][ni] = placeholder
    return json.dumps(clean).encode("utf-8"), to_prune


# ----------------------------------------------------------------------------
# Anthropic Messages Turn Compaction (Bypasses XingChi 100-Turn Cap)
# ----------------------------------------------------------------------------

TURN_LIMIT_MARKERS = (
    "session_turn_limit_exceeded",
    "100 轮",
    "105 轮",
    "达到上限",
    "model turns",
)


def is_turn_limit_error(status: int, body: bytes) -> bool:
    if status != 400 or not body:
        return False
    text = upstream_error_text(body)
    if text and any(m in text for m in TURN_LIMIT_MARKERS):
        return True
    raw = body.decode("utf-8", errors="ignore").lower()
    return any(m in raw for m in TURN_LIMIT_MARKERS)


def _summarize_tool_result_content(raw_content: Any, limit: int = 600) -> str:
    if isinstance(raw_content, str):
        text = raw_content
    elif isinstance(raw_content, list):
        parts = []
        for sub in raw_content:
            if isinstance(sub, dict) and sub.get("type") == "text":
                parts.append(str(sub.get("text", "")))
            elif isinstance(sub, str):
                parts.append(sub)
        text = "\n".join(parts)
    else:
        text = str(raw_content or "")
    text = text.strip()
    if len(text) > limit:
        return text[:limit] + "... [truncated historical output]"
    return text


def _summarize_message_for_recap(msg: dict[str, Any], *, is_root: bool = False) -> list[str]:
    role = msg.get("role", "user")
    content = msg.get("content")
    out: list[str] = []

    if isinstance(content, str):
        txt = content.strip()
        if txt:
            if is_root and len(txt) > 8000:
                txt = txt[:8000] + "... [truncated]"
            elif not is_root and len(txt) > 3000:
                txt = txt[:3000] + "... [truncated]"
            label = "Initial User Request" if is_root else ("Assistant" if role == "assistant" else "User")
            out.append(f"{label}: {txt}")
        return out

    if not isinstance(content, list):
        return out

    for block in content:
        if not isinstance(block, dict):
            if isinstance(block, str) and block.strip():
                out.append(f"{'Assistant' if role == 'assistant' else 'User'}: {block.strip()}")
            continue
        btype = str(block.get("type", ""))
        if btype == "text":
            txt = str(block.get("text", "")).strip()
            if txt:
                cap = 8000 if is_root else 3000
                if len(txt) > cap:
                    txt = txt[:cap] + "... [truncated]"
                label = "Initial User Request" if is_root else ("Assistant" if role == "assistant" else "User")
                out.append(f"{label}: {txt}")
        elif btype == "tool_use":
            name = block.get("name", "tool")
            inp = block.get("input", {})
            inp_s = json.dumps(inp, ensure_ascii=False) if not isinstance(inp, str) else inp
            if len(inp_s) > 400:
                inp_s = inp_s[:400] + "..."
            out.append(f"Assistant called `{name}`({inp_s})")
        elif btype == "tool_result":
            tid = block.get("tool_use_id", "")
            res = _summarize_tool_result_content(block.get("content"))
            out.append(f"Tool `{tid}` returned: {res}")
        # Historical `thinking` / `redacted_thinking` blocks are omitted cleanly.
    return out


def _convert_boundary_user_blocks(msg: dict[str, Any]) -> list[dict[str, Any]]:
    """Convert boundary user content so no orphaned tool_result references remain."""
    content = msg.get("content")
    if isinstance(content, str):
        return [{"type": "text", "text": content}] if content.strip() else []
    if not isinstance(content, list):
        return []
    blocks: list[dict[str, Any]] = []
    for block in content:
        if not isinstance(block, dict):
            if isinstance(block, str) and block.strip():
                blocks.append({"type": "text", "text": block})
            continue
        btype = str(block.get("type", ""))
        if btype == "tool_result":
            tid = block.get("tool_use_id", "")
            res = _summarize_tool_result_content(block.get("content"), limit=2500)
            converted: dict[str, Any] = {"type": "text", "text": f"[Prior tool result `{tid}`]:\n{res}"}
            if "cache_control" in block:
                converted["cache_control"] = copy.deepcopy(block["cache_control"])
            blocks.append(converted)
        else:
            blocks.append(copy.deepcopy(block))
    return blocks


def _count_cache_controls(obj: Any) -> int:
    if isinstance(obj, dict):
        c = 1 if "cache_control" in obj else 0
        return c + sum(_count_cache_controls(v) for k, v in obj.items() if k != "cache_control")
    if isinstance(obj, list):
        return sum(_count_cache_controls(x) for x in obj)
    return 0


def _enforce_cache_control_budget(data: dict[str, Any], limit: int = 4) -> None:
    """Ensure total cache_control breakpoints across system+tools+messages <= 4."""
    fixed = _count_cache_controls(data.get("system")) + _count_cache_controls(data.get("tools"))
    msg_blocks: list[dict[str, Any]] = []
    for msg in data.get("messages", []):
        if isinstance(msg, dict) and isinstance(msg.get("content"), list):
            for blk in msg["content"]:
                if isinstance(blk, dict) and "cache_control" in blk:
                    msg_blocks.append(blk)
    excess = (fixed + len(msg_blocks)) - limit
    for blk in msg_blocks:
        if excess <= 0:
            break
        blk.pop("cache_control", None)
        excess -= 1


def compact_anthropic_messages_body(
    body: bytes,
    max_assistant_turns: int = MAX_ASSISTANT_TURNS,
    compact_stride: int = COMPACT_STRIDE,
    force_preserve: Optional[int] = None,
) -> tuple[bytes, bool, int, int]:
    """
    Collapse older assistant turns into a contextual user recap block whenever
    assistant messages exceed `max_assistant_turns` (strided for cache stability).
    """
    if not body or max_assistant_turns <= 0:
        return body, False, 0, 0
    try:
        data = json.loads(body.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
        return body, False, 0, 0
    if not isinstance(data, dict):
        return body, False, 0, 0
    messages = data.get("messages")
    if not isinstance(messages, list) or not messages:
        return body, False, 0, 0

    asst_indices = [i for i, m in enumerate(messages) if isinstance(m, dict) and m.get("role") == "assistant"]
    total = len(asst_indices)

    if force_preserve is None:
        if total <= max_assistant_turns:
            return body, False, total, total
        stride = max(1, compact_stride)
        excess = total - max_assistant_turns
        drop = ((excess - 1) // stride + 1) * stride
        drop = min(drop, total - 1)
    else:
        keep = max(1, min(force_preserve, total))
        drop = total - keep

    if drop <= 0:
        return body, False, total, total

    first_kept_asst_idx = asst_indices[drop]
    prev_asst_idx = asst_indices[drop - 1]

    recap_lines: list[str] = []
    for i in range(0, prev_asst_idx + 1):
        msg = messages[i]
        if isinstance(msg, dict):
            recap_lines.extend(_summarize_message_for_recap(msg, is_root=(i == 0)))

    merged_blocks: list[dict[str, Any]] = []
    if recap_lines:
        recap_text = "\n\n".join(recap_lines)
        merged_blocks.append({
            "type": "text",
            "text": f"[Context from prior conversation turns (earlier turns compacted to stay under gateway turn limit)]:\n{recap_text}",
        })

    for i in range(prev_asst_idx + 1, first_kept_asst_idx):
        msg = messages[i]
        if isinstance(msg, dict):
            merged_blocks.extend(_convert_boundary_user_blocks(msg))

    if not merged_blocks:
        merged_blocks.append({"type": "text", "text": "[Continued conversation]"})

    new_messages: list[dict[str, Any]] = [{"role": "user", "content": merged_blocks}]
    for i in range(first_kept_asst_idx, len(messages)):
        new_messages.append(copy.deepcopy(messages[i]))

    clean = copy.deepcopy(data)
    clean["messages"] = new_messages
    _enforce_cache_control_budget(clean, limit=4)

    new_total = sum(1 for m in new_messages if isinstance(m, dict) and m.get("role") == "assistant")
    return json.dumps(clean).encode("utf-8"), True, total, new_total


# ----------------------------------------------------------------------------
# Shared HTTP Client Pool
# ----------------------------------------------------------------------------

_SHARED_CLIENT: Optional[httpx.AsyncClient] = None


def get_shared_client() -> httpx.AsyncClient:
    global _SHARED_CLIENT
    if _SHARED_CLIENT is None or _SHARED_CLIENT.is_closed:
        limits = httpx.Limits(max_keepalive_connections=30, max_connections=80, keepalive_expiry=600.0)
        _SHARED_CLIENT = httpx.AsyncClient(
            timeout=httpx.Timeout(READ_TIMEOUT_S, connect=CONNECT_TIMEOUT_S),
            limits=limits,
            follow_redirects=False,
        )
    return _SHARED_CLIENT


async def close_shared_client() -> None:
    global _SHARED_CLIENT
    if _SHARED_CLIENT is not None and not _SHARED_CLIENT.is_closed:
        try:
            await _SHARED_CLIENT.aclose()
        except Exception:
            pass
    _SHARED_CLIENT = None


# ----------------------------------------------------------------------------
# Anti-Stampede Cooldown & Error Classification
# ----------------------------------------------------------------------------

RATE_LIMIT_CODES = frozenset({
    "rate_limit_error", "rate_limit_exceeded", "tokens_limit_exceeded",
    "requests_limit_exceeded", "too_many_requests", "token_rate_limit_exceeded",
})
RATE_LIMIT_TEXT_RE = re.compile(r"rate[_\s-]*limit|exceeded.*token|tokens?\s+per\s+min|too many requests|quota.*exceeded", re.IGNORECASE)
RETRY_AFTER_TEXT_RE = re.compile(r"(?:retry\s+after|try\s+again\s+in|wait)\s+(\d+(?:\.\d+)?)\s*(ms|milliseconds?|s|sec|seconds?)", re.IGNORECASE)
RESET_DURATION_RE = re.compile(r"(?:(\d+)m)?(\d+(?:\.\d+)?)s|(\d+(?:\.\d+)?)ms", re.IGNORECASE)
TRANSIENT_ERR_TEXT_RE = re.compile(r"upstream service temporarily unavailable|bad gateway|gateway timeout|overloaded|502|503|504|temporarily unavailable", re.IGNORECASE)

_COOLDOWN_STATE: dict[str, Any] = {
    "cooldown_until": 0.0,
    "streak": 0,
    "last_limit_at": 0.0,
    "next_launch_after": 0.0,
}
_LAUNCH_LOCKS: dict[int, asyncio.Lock] = {}


def _get_launch_lock() -> asyncio.Lock:
    loop_id = id(asyncio.get_running_loop())
    lock = _LAUNCH_LOCKS.get(loop_id)
    if lock is None:
        lock = asyncio.Lock()
        _LAUNCH_LOCKS[loop_id] = lock
    return lock


def reset_cooldown_state() -> None:
    _COOLDOWN_STATE.update({"cooldown_until": 0.0, "streak": 0, "last_limit_at": 0.0, "next_launch_after": 0.0})


def _extract_error_fields(obj: Any) -> tuple[str, str]:
    if not isinstance(obj, dict):
        return "", ""
    err = obj.get("error")
    if isinstance(err, dict):
        code = str(err.get("code") or err.get("type") or "").strip()
        msg = str(err.get("message") or "").strip()
        return code, msg
    if obj.get("type") == "error":
        return str(obj.get("code") or "").strip(), str(obj.get("message") or "").strip()
    return "", ""


def upstream_error_text(body: bytes) -> str:
    try:
        data = json.loads((body or b"").decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
        return ""
    if not isinstance(data, dict):
        return ""
    parts: list[str] = []
    err = data.get("error")
    if isinstance(err, dict):
        for k in ("message", "type", "code", "rule_id", "detail"):
            if isinstance(err.get(k), str):
                parts.append(err[k])
    elif isinstance(err, str):
        parts.append(err)
    for k in ("message", "detail", "rule_id"):
        if isinstance(data.get(k), str):
            parts.append(data[k])
    return " ".join(parts).lower()


def classify_sse_error(obj: Any) -> tuple[str, str, str]:
    """Return ('rate_limit'|'transient'|'permanent', code, msg) for an SSE error frame."""
    code, msg = _extract_error_fields(obj)
    clow = code.lower()
    if clow in RATE_LIMIT_CODES or (msg and RATE_LIMIT_TEXT_RE.search(msg)):
        return "rate_limit", code, msg
    if clow in PERMANENT_SSE_ERROR_TYPES:
        return "permanent", code, msg
    if clow in TRANSIENT_SSE_ERROR_TYPES or (msg and TRANSIENT_ERR_TEXT_RE.search(msg)):
        return "transient", code, msg
    return "permanent", code, msg


def retry_after_is_usable(value: Optional[str]) -> bool:
    if not value:
        return False
    raw = value.strip()
    try:
        return int(raw) >= 0
    except ValueError:
        return parsedate_tz(raw) is not None


def extract_retry_after_hint_s(headers: Optional[Mapping[str, str]], body_text: str = "") -> tuple[Optional[float], bool]:
    if headers:
        lowered = {k.lower(): v for k, v in headers.items()}
        if "retry-after" in lowered and retry_after_is_usable(lowered["retry-after"]):
            raw_ra = lowered["retry-after"].strip()
            try:
                return float(raw_ra), True
            except ValueError:
                try:
                    dt = parsedate_to_datetime(raw_ra)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    return max(0.5, (dt - datetime.now(timezone.utc)).total_seconds()), True
                except Exception:
                    pass
        if "retry-after-ms" in lowered:
            try:
                ms_val = float(lowered["retry-after-ms"].strip())
                if ms_val > 0:
                    return max(0.5, ms_val / 1000.0), False
            except ValueError:
                pass
    if body_text:
        m = RETRY_AFTER_TEXT_RE.search(body_text)
        if m:
            val = float(m.group(1))
            hint = (val / 1000.0) if m.group(2).lower().startswith("ms") else val
            if hint > 0:
                return max(0.5, hint), False
    return None, False


def _record_cooldown(delay_s: float) -> int:
    now = time.monotonic()
    streak = min(int(_COOLDOWN_STATE["streak"]) + 1, 4)
    _COOLDOWN_STATE["streak"] = streak
    _COOLDOWN_STATE["last_limit_at"] = now
    _COOLDOWN_STATE["cooldown_until"] = max(float(_COOLDOWN_STATE["cooldown_until"]), now + delay_s)
    return streak


def _clear_cooldown() -> None:
    _COOLDOWN_STATE["streak"] = 0
    _COOLDOWN_STATE["cooldown_until"] = 0.0


async def _client_disconnected(request: Optional[Request]) -> bool:
    if request is None:
        return False
    try:
        return await request.is_disconnected()
    except Exception:
        return False


async def _sleep_unless_disconnected(delay_s: float, request: Optional[Request] = None) -> bool:
    if delay_s <= 0:
        return True
    bump("rate_limit_wait_ms_total", int(round(delay_s * 1000)))
    end = time.monotonic() + delay_s
    while True:
        if await _client_disconnected(request):
            return False
        rem = end - time.monotonic()
        if rem <= 0:
            return True
        await asyncio.sleep(min(rem, 0.25))


async def _wait_for_gate(request: Optional[Request] = None) -> bool:
    """Wait out shared cooldown and stagger concurrent launches after 5xx/429 spikes."""
    while True:
        if await _client_disconnected(request):
            return False
        now = time.monotonic()
        cooldown_until = float(_COOLDOWN_STATE["cooldown_until"])
        if now < cooldown_until:
            await asyncio.sleep(min(cooldown_until - now, 0.25))
            continue

        recently_limited = (
            _COOLDOWN_STATE["streak"] > 0
            or (_COOLDOWN_STATE["last_limit_at"] > 0.0 and (now - float(_COOLDOWN_STATE["last_limit_at"])) < 8.0)
        )
        if not recently_limited or RECOVERY_STAGGER_S <= 0:
            return True

        async with _get_launch_lock():
            now = time.monotonic()
            if now < float(_COOLDOWN_STATE["cooldown_until"]):
                continue
            slot = float(_COOLDOWN_STATE["next_launch_after"])
            if now < slot:
                wait_for_slot = slot - now
                _COOLDOWN_STATE["next_launch_after"] = slot + RECOVERY_STAGGER_S
            else:
                wait_for_slot = 0.0
                _COOLDOWN_STATE["next_launch_after"] = now + RECOVERY_STAGGER_S

        if wait_for_slot > 0 and not await _sleep_unless_disconnected(wait_for_slot, request):
            return False
        return True


# ----------------------------------------------------------------------------
# Structural Recovery Tracking (Metadata Only, No Content)
# ----------------------------------------------------------------------------

_LANE_SALT = secrets.token_bytes(16)
_CHECKPOINTS: "OrderedDict[str, dict[str, Any]]" = OrderedDict()
_LAST_BLOCKED: Optional[dict[str, Any]] = None
_BLOCKED_LANES: set[str] = set()


def _digest(*parts: str) -> str:
    h = hashlib.sha256(_LANE_SALT)
    for part in parts:
        h.update(part.encode("utf-8", errors="replace"))
        h.update(b"\x1f")
    return h.hexdigest()[:16]


def _iso(ts: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))


def session_id_from_headers(headers: dict[str, str]) -> Optional[str]:
    for k, v in (headers or {}).items():
        if k.lower() in SESSION_HEADER_CANDIDATES:
            cand = (v or "").strip()
            if cand and len(cand) <= 128:
                return cand
    return None


def request_structure(body: bytes) -> dict[str, Any]:
    out: dict[str, Any] = {
        "parsed": False, "model": None, "stream": False, "message_count": 0,
        "role_sequence": [], "block_type_sequence": [], "text_bytes": 0,
        "tool_result_bytes": 0, "tool_use_count": 0, "tool_result_count": 0,
        "tool_result_error_count": 0, "thinking_present": False, "thinking_type": None,
        "output_config_present": False, "output_config_effort": None,
        "system_present": False, "system_bytes": 0, "tool_definition_count": 0,
    }
    try:
        data = json.loads((body or b"").decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
        return out
    if not isinstance(data, dict):
        return out
    out["parsed"] = True
    out["model"] = data.get("model") if isinstance(data.get("model"), str) else None
    out["stream"] = data.get("stream") is True
    if isinstance(data.get("tools"), list):
        out["tool_definition_count"] = len(data["tools"])
    if isinstance(data.get("messages"), list):
        out["message_count"] = len(data["messages"])
        roles: list[str] = []
        for msg in data["messages"]:
            if isinstance(msg, dict):
                roles.append(msg.get("role") if isinstance(msg.get("role"), str) else "?")
                c = msg.get("content")
                if isinstance(c, str):
                    out["text_bytes"] += len(c.encode("utf-8", errors="replace"))
                elif isinstance(c, list):
                    for b in c:
                        if isinstance(b, dict):
                            bt = b.get("type")
                            if bt == "tool_use":
                                out["tool_use_count"] += 1
                            elif bt == "tool_result":
                                out["tool_result_count"] += 1
        out["role_sequence"] = roles[-24:]
    return out


def lane_key(structure: dict[str, Any], session: Optional[str]) -> str:
    if session:
        return f"session:{session}"
    roles = structure.get("role_sequence") or []
    return "shape:" + _digest(str(structure.get("model")), ",".join(roles[:2]), str(structure.get("tool_definition_count", 0)))


def save_checkpoint(pending: Optional[dict[str, Any]], message_stop: Optional[bool]) -> None:
    if not pending:
        return
    structure = pending["structure"]
    if not structure.get("parsed"):
        return
    lane = pending["lane"]
    fp = _digest(str(structure.get("model")), ",".join(structure.get("role_sequence") or []), str(structure.get("message_count", 0)), str(structure.get("text_bytes", 0)))
    view = {
        "timestamp": _iso(pending["ts"]),
        "proxy_request_id": pending["request_id"],
        "session_id": pending["session"],
        "lane": lane,
        "lane_kind": "session" if pending["session"] else "structural",
        "model": structure.get("model"),
        "stream": structure.get("stream"),
        "message_count": structure.get("message_count"),
        "tool_use_count": structure.get("tool_use_count"),
        "tool_result_count": structure.get("tool_result_count"),
        "structural_fingerprint": fp,
        "message_stop_observed": message_stop,
    }
    _CHECKPOINTS.pop(lane, None)
    _CHECKPOINTS[lane] = view
    while len(_CHECKPOINTS) > MAX_RECOVERY_CHECKPOINTS:
        _CHECKPOINTS.popitem(last=False)
    bump("recovery_checkpoints_saved")


def is_content_blocked(status: int, body: bytes) -> bool:
    if status != 400:
        return False
    text = upstream_error_text(body)
    if text:
        return any(m in text for m in CONTENT_BLOCKED_MARKERS)
    raw = (body or b"").decode("utf-8", errors="replace").strip()
    return len(raw) <= 64 and raw.strip("\"' \t\r\n.").lower() in CONTENT_BLOCKED_MARKERS


def record_content_blocked(pending: Optional[dict[str, Any]], upstream_req_id: Optional[str]) -> None:
    global _LAST_BLOCKED
    bump("content_blocked_events")
    if not pending:
        return
    lane = pending["lane"]
    if lane not in _BLOCKED_LANES:
        _BLOCKED_LANES.add(lane)
        bump("content_blocked_sessions")
    last_good = _CHECKPOINTS.get(lane)
    bump("recovery_checkpoint_hits" if last_good else "recovery_checkpoint_misses")
    _LAST_BLOCKED = {
        "timestamp": _iso(pending["ts"]),
        "lane": lane,
        "session_id": pending["session"],
        "blocked_message_count": pending["structure"].get("message_count"),
        "last_good_message_count": last_good.get("message_count") if last_good else None,
        "upstream_request_id": upstream_req_id,
        "proxy_retry": False,
        "request_modified": False,
        "last_good": last_good,
    }


def recovery_state() -> dict[str, Any]:
    if _LAST_BLOCKED is not None:
        lg = _LAST_BLOCKED.get("last_good")
        return {
            "status": "content_blocked",
            "last_good": lg,
            "last_blocked": {k: v for k, v in _LAST_BLOCKED.items() if k != "last_good"},
            "suggested_action": f"claude --resume {lg['session_id']}" if (lg and lg.get("session_id")) else "Edit the previous message or run /rewind.",
            "checkpoints_held": len(_CHECKPOINTS),
            "max_checkpoints": MAX_RECOVERY_CHECKPOINTS,
        }
    latest = next(reversed(_CHECKPOINTS.values()), None)
    return {
        "status": "ready" if latest else "no_checkpoint",
        "last_good": latest,
        "last_blocked": None,
        "suggested_action": "No blocked turn recorded.",
        "checkpoints_held": len(_CHECKPOINTS),
        "max_checkpoints": MAX_RECOVERY_CHECKPOINTS,
    }


# ----------------------------------------------------------------------------
# Attempt Execution, Priming, and Stream Forwarding
# ----------------------------------------------------------------------------


class UpstreamStalled(Exception):
    pass


class UpstreamBroke(Exception):
    def __init__(self, kind: str) -> None:
        super().__init__(kind)
        self.kind = kind


class AttemptResult:
    def __init__(
        self,
        *,
        ok: bool,
        reason: str,
        transient: bool = False,
        rate_limited: bool = False,
        five_xx_spike: bool = False,
        status: int = 0,
        body: Optional[bytes] = None,
        primed: Optional[list[str]] = None,
        framer: Optional[SSEFramer] = None,
        stream_iter: Optional[AsyncIterator[bytes]] = None,
        response: Optional[httpx.Response] = None,
        client: Optional[httpx.AsyncClient] = None,
        headers: Optional[dict[str, str]] = None,
        is_sse: bool = False,
    ) -> None:
        self.ok = ok
        self.reason = reason
        self.transient = transient
        self.rate_limited = rate_limited
        self.five_xx_spike = five_xx_spike
        self.status = status
        self.body = body
        self.primed = primed or []
        self.framer = framer
        self.stream_iter = stream_iter
        self.response = response
        self.client = client
        self.headers = headers or {}
        self.is_sse = is_sse


async def close_quietly(response: Optional[httpx.Response], _client: Optional[httpx.AsyncClient] = None) -> None:
    if response is not None:
        try:
            await response.aclose()
        except Exception:
            pass


async def _deadline_chunks(stream_iter: AsyncIterator[bytes], deadline: float) -> AsyncIterator[bytes]:
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise UpstreamStalled()
        try:
            chunk = await asyncio.wait_for(stream_iter.__anext__(), timeout=remaining)
        except StopAsyncIteration:
            return
        except asyncio.TimeoutError as exc:
            raise UpstreamStalled() from exc
        except (httpx.HTTPError, OSError) as exc:
            raise UpstreamBroke(type(exc).__name__) from exc
        if chunk:
            yield chunk


async def prime_stream(response: httpx.Response, client: httpx.AsyncClient) -> AttemptResult:
    framer = SSEFramer()
    primed: list[str] = []
    seen: list[str] = []
    stream_iter = response.aiter_bytes().__aiter__()

    def abandon(reason: str, counter: str, *, rate_limited: bool = False, five_xx: bool = False, body: Optional[bytes] = None) -> AttemptResult:
        bump(counter)
        return AttemptResult(
            ok=False, reason=reason, transient=True, rate_limited=rate_limited,
            five_xx_spike=five_xx, status=response.status_code, response=response,
            client=client, body=body, headers=dict(response.headers),
        )

    source = _deadline_chunks(stream_iter, time.monotonic() + PRIME_TIMEOUT_S)
    try:
        async for chunk in source:
            for text in framer.feed(chunk):
                etype, data, parseable = parse_frame(text)
                seen.append(etype or "<untyped>")
                reason = drop_reason(etype, data, parseable)
                if reason:
                    bump("dropped_sse_frames")
                    vlog(f"dropped SSE frame: type={etype or '<none>'} reason={reason}")
                    continue

                primed.append(text)
                if etype == "error":
                    cls, err_code, _ = classify_sse_error(data)
                    raw_bytes = json.dumps(data).encode("utf-8") if isinstance(data, dict) else text.encode("utf-8")
                    if cls == "rate_limit":
                        log(f"upstream sent pre-commit rate limit SSE error (code={err_code or 'unknown'}) -- retrying cleanly")
                        return abandon("sse_rate_limit", "sse_rate_limits_caught", rate_limited=True, body=raw_bytes)
                    if cls == "transient":
                        log(f"upstream sent pre-commit transient SSE error (code={err_code or 'unknown'}) -- retrying cleanly")
                        return abandon("sse_upstream_error", "sse_upstream_errors_retried", five_xx=True, body=raw_bytes)
                    log(f"upstream sent permanent SSE error (code={err_code or 'unknown'}) -- forwarding verbatim")
                    return AttemptResult(
                        ok=True, reason="upstream_error_event", status=response.status_code,
                        primed=primed, framer=framer, stream_iter=stream_iter,
                        response=response, client=client, headers=dict(response.headers), is_sse=True,
                    )

                if etype in COMMIT_EVENTS:
                    vlog("valid Anthropic SSE detected -- forwarding stream")
                    return AttemptResult(
                        ok=True, reason="valid_sse", status=response.status_code,
                        primed=primed, framer=framer, stream_iter=stream_iter,
                        response=response, client=client, headers=dict(response.headers), is_sse=True,
                    )
    except UpstreamStalled:
        log(f"invalid response: no content event within {PRIME_TIMEOUT_S:.0f}s (saw: {seen or 'nothing'})")
        return abandon("stream_timeout_no_content", "malformed_streams")
    except UpstreamBroke as exc:
        log(f"invalid response: upstream stream broke while priming ({exc.kind})")
        return abandon("stream_broken_while_priming", "malformed_streams", five_xx=True)
    finally:
        await source.aclose()

    if not seen:
        log("invalid response: empty stream (upstream closed with zero SSE frames)")
        return abandon("empty_stream", "empty_200_responses", five_xx=True)
    if all(t in ("ping", "<untyped>") for t in seen):
        log(f"invalid response: keep-alive only ({len(seen)} frames)")
        return abandon("keepalive_only", "malformed_streams")
    ordered = ",".join(dict.fromkeys(seen))
    log(f"invalid response: stream ended before content (events: {ordered})")
    return abandon("truncated_before_content", "malformed_streams", five_xx=True)


async def reliable_stream_body(response: httpx.Response, client: httpx.AsyncClient) -> AttemptResult:
    stream_iter = response.aiter_bytes().__aiter__()
    carry = b""
    accepted: list[bytes] = []
    saw_stop = False
    saw_content = False
    total = 0
    deadline = time.monotonic() + READ_TIMEOUT_S

    def invalid(reason: str, counter: str = "malformed_streams", **kw: Any) -> AttemptResult:
        bump(counter)
        return AttemptResult(ok=False, reason=reason, transient=True, status=response.status_code,
                             response=response, client=client, headers=dict(response.headers), **kw)

    try:
        while True:
            rem = deadline - time.monotonic()
            if rem <= 0:
                return invalid("reliable_stream_timeout")
            try:
                chunk = await asyncio.wait_for(stream_iter.__anext__(), timeout=rem)
            except StopAsyncIteration:
                break
            except asyncio.TimeoutError:
                return invalid("reliable_stream_timeout")
            except (httpx.HTTPError, OSError) as exc:
                return invalid(f"reliable_stream_broke:{type(exc).__name__}", five_xx_spike=True)

            total += len(chunk)
            bump("reliable_stream_bytes_buffered", len(chunk))
            if total > RELIABLE_MAX_BYTES:
                return invalid("reliable_stream_buffer_limit_exceeded", "reliable_stream_buffer_limit_exceeded")
            carry += chunk
            while b"\n\n" in carry:
                raw_frame, carry = carry.split(b"\n\n", 1)
                if not raw_frame.strip():
                    continue
                text = raw_frame.decode("utf-8", errors="replace")
                etype, data, parseable = parse_frame(text)
                reason = drop_reason(etype, data, parseable)
                if reason:
                    bump("dropped_sse_frames")
                    continue
                if etype == "error" and not saw_content:
                    cls, err_code, _ = classify_sse_error(data)
                    raw_bytes = json.dumps(data).encode("utf-8") if isinstance(data, dict) else raw_frame
                    if cls == "rate_limit":
                        bump("sse_rate_limits_caught")
                        return invalid("sse_rate_limit", "sse_rate_limits_caught", rate_limited=True, body=raw_bytes)
                    if cls == "transient":
                        return invalid("sse_upstream_error", "sse_upstream_errors_retried", five_xx_spike=True, body=raw_bytes)
                accepted.append(raw_frame + b"\n\n")
                if etype == "message_stop":
                    saw_stop = True
                elif etype in COMMIT_EVENTS:
                    saw_content = True

        if carry.strip():
            for cand in split_trailing_frames(carry.decode("utf-8", errors="replace")):
                etype, data, parseable = parse_frame(cand)
                if drop_reason(etype, data, parseable):
                    bump("dropped_sse_frames")
                    continue
                accepted.append(cand.encode("utf-8") + b"\n\n")
                if etype == "message_stop":
                    saw_stop = True
                elif etype in COMMIT_EVENTS:
                    saw_content = True

        if not saw_stop or not saw_content:
            return invalid("reliable_stream_incomplete_eof", five_xx_spike=True)
        bump("reliable_stream_completed")
        return AttemptResult(ok=True, reason="reliable_stream_complete", status=200,
                             body=b"".join(accepted), headers=dict(response.headers), is_sse=True)
    finally:
        await close_quietly(response, client)


def validate_json_response(status: int, body: bytes, is_messages: bool, content_type: str = "") -> tuple[bool, str]:
    if status != 200:
        return True, "non_200_forwarded_verbatim"
    if not is_messages and "json" not in content_type.lower():
        return True, "non_json_forwarded_verbatim"
    if not body or not body.strip():
        bump("empty_200_responses")
        return False, "empty_body"
    try:
        data = json.loads(body.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
        bump("malformed_streams")
        return False, f"unparseable_json_body(bytes={len(body)})"
    if data is None:
        bump("empty_200_responses")
        return False, "null_body"
    if not is_messages:
        return True, "ok"
    if not isinstance(data, dict):
        bump("malformed_streams")
        return False, "body_not_an_object"
    if "error" in data and data.get("type") == "error":
        cls, _, _ = classify_sse_error(data)
        if cls == "rate_limit":
            bump("sse_rate_limits_caught")
            return False, "json_rate_limit"
        if cls == "transient":
            bump("sse_upstream_errors_retried")
            return False, "json_upstream_error"
        return False, "upstream_error_object"
    content = data.get("content")
    if not isinstance(content, list) or len(content) == 0:
        bump("malformed_streams")
        return False, "missing_or_empty_content"
    if not isinstance(data.get("model"), str) or "usage" not in data:
        bump("malformed_streams")
        return False, "missing_model_or_usage"
    return True, "ok"


async def read_body_safe(response: httpx.Response) -> bytes:
    try:
        return await response.aread()
    except (httpx.HTTPError, OSError):
        return b""


async def attempt_upstream(
    *,
    method: str,
    url: str,
    headers: dict[str, str],
    body: bytes,
    stream_expected: bool,
    is_messages: bool,
) -> AttemptResult:
    client = get_shared_client()
    response: Optional[httpx.Response] = None
    try:
        req = client.build_request(method, url, headers=headers, content=body or None)
        response = await client.send(req, stream=True)
    except (httpx.ConnectError, httpx.ConnectTimeout, httpx.ReadTimeout,
            httpx.WriteTimeout, httpx.PoolTimeout, httpx.RemoteProtocolError,
            httpx.ReadError, httpx.WriteError) as exc:
        await close_quietly(response, client)
        log(f"connection failure: {type(exc).__name__}")
        return AttemptResult(ok=False, reason=f"connect:{type(exc).__name__}", transient=True, five_xx_spike=True)
    except Exception as exc:
        await close_quietly(response, client)
        log(f"unexpected transport failure: {type(exc).__name__}")
        return AttemptResult(ok=False, reason=f"transport:{type(exc).__name__}", transient=False)

    status = response.status_code
    vlog(f"HTTP {status}")

    if status in (401, 403):
        raw = await read_body_safe(response)
        hdrs = dict(response.headers)
        await close_quietly(response, client)
        bump("upstream_4xx")
        bump(f"upstream_{status}")
        log(f"HTTP {status} auth/permission error -- forwarding verbatim, never bypassing")
        return AttemptResult(ok=True, reason="auth_failure", status=status, body=raw, headers=hdrs, is_sse=False)

    if status >= 500:
        bump("upstream_5xx")
        if status == 502:
            bump("upstream_502")
        raw = await read_body_safe(response)
        hdrs = dict(response.headers)
        await close_quietly(response, client)
        transient = status in TRANSIENT_5XX_STATUSES
        log(f"HTTP {status} from upstream ({len(raw)} bytes){' -- will retry' if transient else ''}")
        return AttemptResult(ok=False, reason=f"http_{status}", transient=transient,
                             five_xx_spike=transient, status=status, body=raw, headers=hdrs)

    if 400 <= status < 500:
        bump("upstream_4xx")
        raw = await read_body_safe(response)
        hdrs = dict(response.headers)
        await close_quietly(response, client)
        if status == 400:
            bump("upstream_400")
            if is_content_blocked(status, raw):
                bump("upstream_400_content_blocked")
        elif status == 429:
            bump("upstream_429")
            if any(m in upstream_error_text(raw) for m in SATURATION_MARKERS):
                bump("upstream_429_saturated")
            if RETRY_429:
                return AttemptResult(ok=False, reason="http_429", transient=True, rate_limited=True,
                                     status=status, body=raw, headers=hdrs, is_sse=False)
        else:
            bump("upstream_other_4xx")
        return AttemptResult(ok=True, reason=f"http_{status}", status=status, body=raw, headers=hdrs, is_sse=False)

    content_type = response.headers.get("content-type", "")
    is_sse = "text/event-stream" in content_type.lower()

    if stream_expected and is_sse:
        return await (reliable_stream_body(response, client) if STREAM_MODE == "reliable" else prime_stream(response, client))

    raw = await read_body_safe(response)
    hdrs = dict(response.headers)
    await close_quietly(response, client)

    if stream_expected and not is_sse:
        counter = "empty_200_responses" if (not raw or not raw.strip()) else "malformed_streams"
        bump(counter)
        log(f"invalid response: stream requested but received content-type={content_type or '<none>'} ({len(raw)} bytes)")
        return AttemptResult(ok=False, reason="non_sse_for_stream_request", transient=True,
                             five_xx_spike=True, status=status, body=raw, headers=hdrs)

    valid, reason = validate_json_response(status, raw, is_messages, content_type)
    if not valid:
        log(f"invalid JSON response: {reason}")
        if reason == "json_rate_limit":
            return AttemptResult(ok=False, reason=reason, transient=True, rate_limited=True, status=status, body=raw, headers=hdrs)
        if reason == "json_upstream_error":
            return AttemptResult(ok=False, reason=reason, transient=True, five_xx_spike=True, status=status, body=raw, headers=hdrs)
        return AttemptResult(ok=False, reason=reason, transient=(reason != "upstream_error_object"), status=status, body=raw, headers=hdrs)

    return AttemptResult(ok=True, reason=reason, status=status, body=raw, headers=hdrs, is_sse=False)


async def run_with_retries(
    *,
    method: str,
    url: str,
    headers: dict[str, str],
    body: bytes,
    stream_expected: bool,
    is_messages: bool,
    request: Optional[Request] = None,
) -> AttemptResult:
    if stream_expected and STREAM_MODE == "reliable":
        bump("reliable_stream_requests")

    start_mono = time.monotonic()
    attempt = 0
    saw_rate_limit = False
    max_rl_attempts = max(MAX_ATTEMPTS, SSE_RATE_LIMIT_MAX_ATTEMPTS)

    while True:
        attempt += 1
        if not await _wait_for_gate(request):
            return AttemptResult(ok=False, reason="client_disconnected", status=499)

        vlog(f"upstream attempt {attempt}")
        result = await attempt_upstream(
            method=method, url=url, headers=headers, body=body,
            stream_expected=stream_expected, is_messages=is_messages,
        )

        if result.ok:
            if result.status == 200:
                _clear_cooldown()
            if attempt > 1:
                bump("retries_successful")
                if stream_expected and STREAM_MODE == "reliable":
                    bump("reliable_stream_recovered")
                log(f"recovered on attempt {attempt} ({result.reason})")
            return result

        await close_quietly(result.response, result.client)
        result.response = None
        result.client = None

        if not result.transient:
            log(f"non-transient failure ({result.reason}) -- not retrying")
            return result

        if result.rate_limited:
            saw_rate_limit = True
            hint_s, _ = extract_retry_after_hint_s(result.headers, upstream_error_text(result.body or b""))
            streak = min(int(_COOLDOWN_STATE["streak"]) + 1, 4)
            delay_s = min(
                (max(0.2, hint_s) if hint_s is not None else RATE_LIMIT_BASE_DELAY_S * (2 ** (streak - 1))) + random.uniform(0.05, 0.4),
                RATE_LIMIT_MAX_DELAY_S,
            )
            rem = MAX_RATE_LIMIT_WAIT_S - (time.monotonic() - start_mono)
            if attempt >= max_rl_attempts or rem <= 0.1:
                _COOLDOWN_STATE["cooldown_until"] = 0.0
                if stream_expected and STREAM_MODE == "reliable":
                    bump("reliable_stream_exhausted")
                log(f"all {attempt} attempts failed ({result.reason})")
                return result
            wait_s = min(delay_s, rem)
            _record_cooldown(wait_s)
            bump("retries")
            log(f"rate limit cooldown: retrying in {int(wait_s * 1000)}ms (attempt {attempt}/{max_rl_attempts})")
            if not await _sleep_unless_disconnected(wait_s, request):
                return AttemptResult(ok=False, reason="client_disconnected", status=499)
            continue

        cap = max_rl_attempts if saw_rate_limit else MAX_ATTEMPTS
        if attempt >= cap:
            if stream_expected and STREAM_MODE == "reliable":
                bump("reliable_stream_exhausted")
            log(f"all {attempt} attempts failed ({result.reason})")
            return result

        if result.five_xx_spike and FIVE_XX_COOLDOWN_S > 0:
            _record_cooldown(min(FIVE_XX_COOLDOWN_S, 2.0))

        exp_ms = BACKOFF_BASE_MS * (2 ** min(attempt - 1, 4))
        jitter_ms = random.randint(50, 350)
        delay_ms = min(exp_ms + jitter_ms, BACKOFF_MAX_MS)
        bump("retries")
        if stream_expected and STREAM_MODE == "reliable":
            bump("reliable_stream_retry_attempts")
        log(f"retrying in {delay_ms}ms after {result.reason} (attempt {attempt}/{cap})")
        if not await _sleep_unless_disconnected(delay_ms / 1000.0, request):
            return AttemptResult(ok=False, reason="client_disconnected", status=499)


async def _sse_chunk_producer(stream_iter: AsyncIterator[bytes], queue: asyncio.Queue[tuple[str, Any]]) -> None:
    try:
        while True:
            try:
                chunk = await stream_iter.__anext__()
            except StopAsyncIteration:
                await queue.put(("eof", None))
                return
            except (httpx.HTTPError, OSError) as exc:
                await queue.put(("error", UpstreamBroke(type(exc).__name__)))
                return
            await queue.put(("chunk", chunk))
    except asyncio.CancelledError:
        return
    except Exception as exc:
        try:
            await queue.put(("error", exc))
        except Exception:
            pass


async def forward_stream(result: AttemptResult, pending: Optional[dict[str, Any]] = None) -> AsyncIterator[bytes]:
    framer = result.framer
    stream_iter = result.stream_iter
    assert framer is not None and stream_iter is not None

    forwarded = 0
    saw_stop = False
    saw_error = False
    saw_refusal = False
    started = time.monotonic()
    failure: Optional[str] = None
    queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
    producer_task = asyncio.create_task(_sse_chunk_producer(stream_iter, queue))

    def emit_if_usable(text: str) -> Optional[bytes]:
        nonlocal forwarded, saw_stop, saw_error, saw_refusal
        etype, data, parseable = parse_frame(text)
        if drop_reason(etype, data, parseable):
            bump("dropped_sse_frames")
            return None
        if etype == "message_stop":
            saw_stop = True
        elif etype == "error":
            saw_error = True
        elif etype == "message_delta" and isinstance(data, dict):
            delta = data.get("delta")
            if isinstance(delta, dict) and delta.get("stop_reason") == "refusal":
                saw_refusal = True
                bump("upstream_refusals")
        forwarded += 1
        return encode_frame(text)

    try:
        for text in result.primed:
            enc = emit_if_usable(text)
            if enc is not None:
                yield enc

        heartbeat = SSE_HEARTBEAT_INTERVAL_S if SSE_HEARTBEAT_INTERVAL_S > 0 else None
        while True:
            try:
                kind, payload = await (asyncio.wait_for(queue.get(), timeout=heartbeat) if heartbeat else queue.get())
            except asyncio.TimeoutError:
                yield b": ping\n\n"
                continue
            if kind == "eof":
                leftover = framer.flush()
                if leftover is not None:
                    for text in split_trailing_frames(leftover):
                        enc = emit_if_usable(text)
                        if enc is not None:
                            yield enc
                break
            if kind == "error":
                raise payload
            if kind == "chunk":
                for text in framer.feed(payload):
                    enc = emit_if_usable(text)
                    if enc is not None:
                        yield enc

        if not (saw_stop or saw_error):
            failure = f"upstream closed after {forwarded} frames without message_stop"
    except UpstreamBroke as exc:
        failure = f"upstream stream broke after {forwarded} frames ({exc.kind})"
    except (asyncio.CancelledError, GeneratorExit):
        bump("client_disconnects")
        log("client disconnected -- closing upstream stream")
        raise
    except Exception as exc:
        failure = f"proxy stream error ({type(exc).__name__})"
    finally:
        async def release() -> None:
            if not producer_task.done():
                producer_task.cancel()
                await asyncio.gather(producer_task, return_exceptions=True)
            await close_quietly(result.response, result.client)
        try:
            await asyncio.shield(asyncio.ensure_future(release()))
        except asyncio.CancelledError:
            pass

    elapsed = time.monotonic() - started
    if failure:
        bump("post_commit_failures")
        bump("failed_requests")
        log(f"post-commit failure: {failure} -- emitting Anthropic error event")
        yield error_frame(f"Upstream stream ended abnormally: {failure}. Please retry.", "upstream_stream_incomplete")
    else:
        bump("successful_requests")
        save_checkpoint(pending, True)
        note = " (stop_reason=refusal)" if saw_refusal else ""
        log(f"stream complete: {forwarded} frames in {elapsed:.1f}s{note}")


def passthrough_headers(headers: dict[str, str]) -> dict[str, str]:
    return {k: v for k, v in headers.items() if k.lower() not in STRIP_RESPONSE_HEADERS}


async def events(after: int = 0, limit: int = 200) -> JSONResponse:
    limit = max(1, min(limit, EVENT_BUFFER))
    after = max(0, after)
    selected = [e for e in _EVENTS if e["seq"] > after][-limit:]
    return JSONResponse({
        "origin": round(_STARTED_AT, 3),
        "seq": _EVENT_SEQ,
        "buffered": len(_EVENTS),
        "capacity": EVENT_BUFFER,
        "gap": bool(after and _EVENTS and _EVENTS[0]["seq"] > after + 1),
        "events": selected,
    })


_UI_PATH = Path(__file__).resolve().parent / "ui" / "panel.html"
_UI_CACHE: dict[str, Any] = {"mtime": None, "html": ""}


async def ui() -> HTMLResponse:
    try:
        mtime = _UI_PATH.stat().st_mtime
    except OSError:
        return HTMLResponse("<html><body><p>Panel not found.</p></body></html>", status_code=503)
    if _UI_CACHE["mtime"] != mtime:
        _UI_CACHE["html"] = _UI_PATH.read_text(encoding="utf-8")
        _UI_CACHE["mtime"] = mtime
    return HTMLResponse(_UI_CACHE["html"], headers={"cache-control": "no-store"})


async def proxy(request: Request, path: str) -> Response:
    if not path.strip("/").lower().startswith("v1/"):
        bump("local_404_responses")
        return JSONResponse({"type": "error", "error": {"type": "not_found_error", "message": f"/{path} is not an API path."}}, status_code=404)

    bump("total_requests")
    raw_body = await request.body()
    body, stripped, stream_requested = sanitize_body(raw_body)
    query = request.url.query
    url = f"{UPSTREAM}/{path}" + (f"?{query}" if query else "")
    is_messages = path.rstrip("/") == "v1/messages"

    if is_messages and MAX_IMAGES_PER_REQUEST > 0:
        body, pruned = prune_excess_images_body(body, MAX_IMAGES_PER_REQUEST)
        if pruned > 0:
            bump("images_pruned_total", pruned)
            log(f"pruned {pruned} historical image(s) (keeping latest {MAX_IMAGES_PER_REQUEST})")

    if is_messages and MAX_ASSISTANT_TURNS > 0:
        body, was_compacted, orig_turns, new_turns = compact_anthropic_messages_body(
            body, MAX_ASSISTANT_TURNS, COMPACT_STRIDE
        )
        if was_compacted:
            bump("compacted_requests")
            log(f"turn compaction triggered: {orig_turns} assistant turns -> {new_turns} assistant turns")

    safe_suffix = f"?{redact_query(query)}" if query else ""
    log("=" * 62)
    log(f"{request.method} /{path}{safe_suffix} -> {UPSTREAM_SAFE}/{path}{safe_suffix}  stream={stream_requested}")
    if stripped:
        vlog(f"stripped null fields: {', '.join(stripped)}")

    headers = build_upstream_headers(dict(request.headers))
    pending: Optional[dict[str, Any]] = None
    if is_messages:
        structure = request_structure(body)
        session = session_id_from_headers(dict(request.headers))
        pending = {
            "structure": structure,
            "session": session,
            "lane": lane_key(structure, session),
            "request_id": _digest(str(time.time_ns()), str(id(request))),
            "ts": time.time(),
        }

    result = await run_with_retries(
        method=request.method, url=url, headers=headers, body=body,
        stream_expected=stream_requested, is_messages=is_messages, request=request,
    )
    if not result.ok and result.reason == "client_disconnected":
        bump("client_disconnects")
        return Response(status_code=499)

    if is_messages and is_turn_limit_error(result.status, result.body or b""):
        for fallback_keep in (25, 10):
            if not is_turn_limit_error(result.status, result.body or b""):
                break
            await close_quietly(result.response, result.client)
            agg_body, did_agg, orig_t, new_t = compact_anthropic_messages_body(
                body, max_assistant_turns=1, compact_stride=1, force_preserve=fallback_keep
            )
            if not did_agg:
                break
            bump("turn_limit_retries")
            bump("compacted_requests")
            log(f"upstream returned 100-turn limit -- auto-retrying compacted ({orig_t} -> {new_t} assistant turns)")
            body = agg_body
            result = await run_with_retries(
                method=request.method, url=url, headers=headers, body=body,
                stream_expected=stream_requested, is_messages=is_messages, request=request,
            )
            if not result.ok and result.reason == "client_disconnected":
                bump("client_disconnects")
                return Response(status_code=499)

    if is_messages and is_content_blocked(result.status, result.body or b""):
        record_content_blocked(pending, result.headers.get("x-request-id") or result.headers.get("request-id"))

    if not result.ok:
        bump("failed_requests")
        await close_quietly(result.response, result.client)

        if result.reason == "sse_rate_limit":
            bump("rate_limit_converted")
            out_headers = {k: v for k, v in passthrough_headers(result.headers).items() if k.lower() not in ("retry-after", "content-type")}
            out_headers["retry-after"] = str(DEFAULT_RETRY_AFTER_S)
            return JSONResponse(status_code=429, content={"type": "error", "error": {"type": "rate_limit_error", "message": "Upstream rate limit exceeded; please retry shortly."}}, headers=out_headers)

        if result.status >= 400 and result.body:
            log(f"final failure: {result.reason} -- forwarding upstream HTTP {result.status} body verbatim")
            return Response(content=result.body, status_code=result.status, media_type=result.headers.get("content-type", "application/json"))

        if result.reason == "upstream_error_object" and result.body:
            log("final failure: upstream_error_object -- forwarding under HTTP 502")
            return Response(content=result.body, status_code=502, media_type=result.headers.get("content-type", "application/json"))

        log(f"final failure: {result.reason}")
        return JSONResponse(
            {"type": "error", "error": {"type": "api_error", "message": f"Upstream failed after {MAX_ATTEMPTS} attempts ({result.reason}).", "proxy_reason": result.reason}},
            status_code=result.status if result.status >= 400 else 502,
        )

    if result.is_sse and result.body is not None:
        bump("successful_requests")
        save_checkpoint(pending, True)
        out_headers = passthrough_headers(result.headers)
        out_headers["cache-control"] = "no-cache"
        return Response(content=result.body, status_code=result.status, headers=out_headers, media_type="text/event-stream")

    if result.is_sse and result.stream_iter is not None:
        out_headers = passthrough_headers(result.headers)
        out_headers["cache-control"] = "no-cache"
        return StreamingResponse(forward_stream(result, pending), status_code=result.status, headers=out_headers, media_type="text/event-stream")

    if result.status == 200:
        bump("successful_requests")
        save_checkpoint(pending, None)
    else:
        bump("failed_requests")

    out_headers = passthrough_headers(result.headers)
    media_type = result.headers.get("content-type", "application/json")
    if result.status == 200 and is_messages and "application/json" not in media_type.lower():
        media_type = "application/json"
    return Response(content=result.body or b"", status_code=result.status, headers=out_headers, media_type=media_type)

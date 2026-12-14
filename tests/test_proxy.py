import json
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import claude_engine as ce  # noqa: E402
import codex_engine as xe  # noqa: E402
import model_discovery as md  # noqa: E402
import proxy as p  # noqa: E402


class _FakeResp:
    def __init__(self, status_code: int, headers: dict[str, str], chunks: list[bytes]) -> None:
        self.status_code = status_code
        self.headers = httpx.Headers(headers)
        self._chunks = chunks

    async def aread(self) -> bytes:
        return b"".join(self._chunks)

    def json(self) -> Any:
        return json.loads(b"".join(self._chunks).decode("utf-8"))

    async def aiter_bytes(self):
        for c in self._chunks:
            yield c

    async def aiter_raw(self):
        for c in self._chunks:
            yield c

    async def aclose(self) -> None:
        return None


class _FakeClient:
    def __init__(self, script: list[tuple[int, dict[str, str], list[bytes]]]) -> None:
        self.script = list(script)
        self.requests: list[dict[str, Any]] = []
        self.is_closed = False

    def build_request(self, method: str, url: str, headers=None, content=None, timeout=None):
        body = content or b""
        self.requests.append({"method": method, "url": url, "headers": dict(headers or {}), "body": body})
        return httpx.Request(method, url, headers=headers, content=body)

    async def send(self, request: httpx.Request, stream: bool = False):
        status, hdrs, chunks = self.script.pop(0)
        return _FakeResp(status, hdrs, chunks)

    async def get(self, url: str, headers=None, timeout=None):
        self.requests.append({"method": "GET", "url": url, "headers": dict(headers or {}), "body": b""})
        status, hdrs, chunks = self.script.pop(0)
        return _FakeResp(status, hdrs, chunks)

    async def aclose(self) -> None:
        self.is_closed = True


@pytest.fixture(autouse=True)
def _reset_state(monkeypatch: pytest.MonkeyPatch) -> None:
    ce.reset_cooldown_state()
    xe.reset_models_cache_for_tests()
    md._reset_cache_for_tests()
    monkeypatch.setattr(ce, "BACKOFF_BASE_MS", 1)
    monkeypatch.setattr(ce, "BACKOFF_MAX_MS", 5)
    monkeypatch.setattr(ce, "FIVE_XX_COOLDOWN_S", 0.0)
    monkeypatch.setattr(ce, "RECOVERY_STAGGER_S", 0.0)


def _valid_claude_sse(text: str = "ok") -> list[bytes]:
    return [
        'event: message_start\ndata: {"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","content":[],"model":"claude-opus-5-5","stop_reason":null,"usage":{"input_tokens":1,"output_tokens":0}}}\n\n'.encode(),
        'event: content_block_start\ndata: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}\n\n'.encode(),
        f'event: content_block_delta\ndata: {{"type":"content_block_delta","index":0,"delta":{{"type":"text_delta","text":"{text}"}}}}\n\n'.encode(),
        'event: message_delta\ndata: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}\n\n'.encode(),
        'event: message_stop\ndata: {"type":"message_stop"}\n\n'.encode(),
    ]


def test_unified_health_and_stats() -> None:
    client = TestClient(p.app)
    r = client.get("/_health")
    assert r.status_code == 200
    d = r.json()
    assert d["proxy"] == "xingchi-proxy"
    assert d["model_fallback"] is False
    assert d["claude"]["endpoint"] == "/v1/messages"
    assert d["codex"]["endpoint"] == "/v1/responses"

    s = client.get("/_stats")
    assert s.status_code == 200
    assert "codex" in s.json()


def test_claude_messages_502_recovery_and_turn_compaction(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _FakeClient([
        (502, {"content-type": "application/json"}, [b'502']),
        (200, {"content-type": "text/event-stream"}, _valid_claude_sse("claude-ok")),
    ])
    monkeypatch.setattr(ce, "_SHARED_CLIENT", fake)

    msgs = []
    for i in range(85):
        msgs.append({"role": "user", "content": [{"type": "text", "text": f"u {i}"}]})
        msgs.append({"role": "assistant", "content": [{"type": "text", "text": f"a {i}"}]})
    msgs.append({"role": "user", "content": [{"type": "text", "text": "go"}]})

    client = TestClient(p.app)
    r = client.post(
        "/v1/messages",
        headers={"x-api-key": "sk-claude-test", "x-app": "cli"},
        json={"model": "claude-opus-5-5", "max_tokens": 32, "stream": True, "messages": msgs},
    )
    assert r.status_code == 200
    assert b"claude-ok" in r.content
    assert len(fake.requests) == 2
    sent = json.loads(fake.requests[0]["body"])
    assert sum(1 for m in sent["messages"] if m["role"] == "assistant") == 50


def test_codex_responses_turn_compaction_and_ua_passthrough(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _FakeClient([
        (200, {"content-type": "text/event-stream"}, [b'data: {"type":"response.completed"}\n\n']),
    ])
    monkeypatch.setattr(xe, "_HTTP_CLIENT", fake)

    items = [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "start"}]}]
    for i in range(60):
        items.append({"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": f"reply {i}"}]})

    client = TestClient(p.app)
    r = client.post(
        "/v1/responses",
        headers={"authorization": "Bearer sk-codex-test", "user-agent": "codex_cli_rs/0.177.4", "originator": "codex_cli_rs"},
        json={"model": "gpt-6.3-astra", "input": items, "stream": True},
    )
    assert r.status_code == 200
    assert fake.requests[0]["headers"]["User-Agent"] == "codex_cli_rs/0.177.4"
    assert fake.requests[0]["headers"]["originator"] == "codex_cli_rs"
    sent = json.loads(fake.requests[0]["body"])
    assert sum(1 for it in sent["input"] if xe.is_assistant_turn(it)) == 25


def test_models_route_dispatches_claude_vs_codex(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_claude = _FakeClient([
        (200, {"content-type": "application/json"}, [b'{"data":[{"id":"claude-opus-5-5"}]}']),
    ])
    fake_codex = _FakeClient([
        (200, {"content-type": "application/json"}, [b'{"object":"list","data":[{"id":"gpt-6.1-sol"}]}']),
    ])
    monkeypatch.setattr(ce, "_SHARED_CLIENT", fake_claude)
    monkeypatch.setattr(xe, "_HTTP_CLIENT", fake_codex)

    client = TestClient(p.app)
    r_claude = client.get("/v1/models", headers={"x-api-key": "sk-claude"})
    assert r_claude.status_code == 200
    assert r_claude.json()["data"][0]["id"] == "claude-opus-5-5"
    assert len(fake_claude.requests) == 1

    r_codex = client.get("/v1/models?client_version=0.172.0", headers={"authorization": "Bearer sk-codex"})
    assert r_codex.status_code == 200
    assert r_codex.json()["data"][0]["id"] == "gpt-6.1-sol"
    assert len(fake_codex.requests) == 1

    # Second Codex /v1/models call within TTL uses in-memory cache without blocking on upstream
    r_codex_cached = client.get("/v1/models?client_version=0.177.4", headers={"authorization": "Bearer sk-codex"})
    assert r_codex_cached.status_code == 200
    assert r_codex_cached.json()["data"][0]["id"] == "gpt-6.1-sol"
    assert len(fake_codex.requests) == 1


def test_codex_telemetry_and_model_discovery_panel(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(md.Path, "home", lambda: tmp_path)
    for var in ("XINGCHI_API_KEY", "XINGCHI_CODEX_API_KEY", "XINGCHI_API", "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("XINGCHI_API_KEY", "sk-discovery-secret-test")
    monkeypatch.setattr(md, "_read_local_catalog", lambda: {
        "gpt-6.1-sol": {"id": "gpt-6.1-sol", "display_name": "GPT-6.1 Sol", "context_window": 272000, "description": ""},
        "custom-local-only": {"id": "custom-local-only", "display_name": "Custom Local", "context_window": 128000, "description": ""},
    })
    fake = _FakeClient([
        (200, {"content-type": "application/json"}, [b'{"data":[{"id":"gpt-6.1-sol","owned_by":"openai","display_name":"GPT-6.1 Sol"}]}']),
        (200, {"content-type": "application/json"}, [b'{"data":[{"id":"gpt-6.1-sol","owned_by":"openai","display_name":"GPT-6.1 Sol"},{"id":"claude-opus-5-5","owned_by":"anthropic"}]}']),
    ])
    monkeypatch.setattr(ce, "_SHARED_CLIENT", fake)

    fake_codex = _FakeClient([
        (200, {"content-type": "text/event-stream"}, [b'data: {"type":"response.completed"}\n\n']),
    ])
    monkeypatch.setattr(xe, "_HTTP_CLIENT", fake_codex)

    client = TestClient(p.app)
    h = client.get("/_health").json()
    assert h["stream_mode"] == ce.STREAM_MODE

    before_req = client.get("/_stats").json()["total_requests"]
    r_codex = client.post(
        "/v1/responses",
        headers={"authorization": "Bearer sk-codex-live"},
        json={"model": "gpt-6.1-sol", "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "ping"}]}], "stream": True},
    )
    assert r_codex.status_code == 200
    stats_after = client.get("/_stats").json()
    assert stats_after["total_requests"] == before_req + 1
    assert stats_after["codex"]["http_requests"] >= 1
    assert stats_after["codex"]["http_successful"] >= 1
    evs = client.get("/_events").json()["events"]
    assert any("[codex]" in ev["text"] and typeof_seconds(ev) for ev in evs)

    md._reset_cache_for_tests()
    m1 = client.get("/_models")
    assert m1.status_code == 200
    d1 = m1.json()
    assert d1["status"] == "ok"
    assert d1["upstream_count"] == 1
    assert d1["cached"] is False
    assert "sk-discovery-secret-test" not in m1.text

    m2 = client.get("/_models")
    assert m2.json()["cached"] is True
    assert len(fake.requests) == 1

    m3 = client.get("/_models?refresh=1")
    d3 = m3.json()
    assert d3["cached"] is False
    assert d3["upstream_count"] == 2
    assert len(fake.requests) == 2

    ui_html = client.get("/_ui").text
    assert "Model discovery" in ui_html
    assert "/_models" in ui_html


def typeof_seconds(ev: dict[str, Any]) -> bool:
    return isinstance(ev.get("seconds"), (int, float))

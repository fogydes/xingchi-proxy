# XingChi Unified Proxy

Local loopback compatibility and resilience proxy for `https://api.xingchiapi.com` (`http://127.0.0.1:8790`), serving both **Claude Code** (`/v1/messages`) and **Codex** (`/v1/responses`, `/v1/models`) through one process and live telemetry dashboard.

## Features

- **Claude Code (`/v1/messages`)**
  - Retries `502`/`503`/`504` and pre-commit SSE stream errors with exponential backoff and cross-worker stagger.
  - Strided conversation turn compaction (`70` max / `35` stride) and historical image pruning (`35` latest) with cache-prefix preservation and no automatic model fallback.
  - SSE `: ping` keepalives during long upstream pauses.
- **Codex (`/v1/responses`, `/v1/models`)**
  - Caller `User-Agent`, `originator`, `session_id`, and `conversation_id` passthrough.
  - Turn compaction (`50` max / `25` preserved) plus reactive retry on upstream turn-limit errors.
  - 300s in-memory TTL cache with lock deduplication and `2.5s` upstream timeout on `/v1/models`, overlaid with `~/.codex/custom-models.json` so Codex never falls back to stale `Unknown model` limits.
- **Monitoring UI (`/_ui`) & Discovery (`/_models`)**
  - Real-time request metrics, live event stream, recovery checkpoints, and merged upstream + local model catalog without exposing credentials.

## Setup

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env
```

Point your clients at `http://127.0.0.1:8790`:

- **Claude Code** (`~/.claude/settings.json`):
  - `"ANTHROPIC_BASE_URL": "http://127.0.0.1:8790"`
- **Codex** (`~/.codex/config.toml`):
  - `base_url = "http://127.0.0.1:8790/v1"`
  - `model_catalog_url = "http://127.0.0.1:8790/v1/models"`

## Running & Tests

- Foreground / Background: `.\start-proxy.ps1` or `.\start-proxy.ps1 -Background`
- Windows logon autostart: `.\install-autostart.ps1` (`XingChiProxy` scheduled task) / `.\uninstall-autostart.ps1`
- Endpoints: `/_health`, `/_stats`, `/_recovery`, `/_events`, `/_models`, `/_ui`
- Tests: `.\.venv\Scripts\python.exe -m pytest tests\test_proxy.py -v`

# AGENTS.md — agy-monitor (Antigravity / Zed ACP Usage Monitor)

> **Project Goal:** Local token-usage / performance dashboard for **Google Antigravity** (Desktop IDE default, **T3 Code**, Zed ACP, standalone CLI). Architecture is adapted from [`yanhy2000/mCode-monitor`](https://github.com/yanhy2000/mCode-monitor), with UI layout inspired by [`yiyanwannian/zcode-monitor`](https://github.com/yiyanwannian/zcode-monitor).

## 1. Architecture
- **Data backend — `app/node/api.py`**: zero-dependency Python 3.8+ CLI. Reads `conversations/**/*.db` through the SQLite `backup` API (lock-free read-only snapshot, WAL copy fallback), decodes the `gen_metadata` Protobuf blobs by hand, joins `*.meta` / `conversation_summaries.db` / `brain/*/transcript*.jsonl`, and enriches/supplements T3 Code sessions from `~/.t3/userdata/statev2.sqlite` + `~/.t3/userdata/providers/antigravity/*/antigravity-acp`. Prints one line of JSON to stdout. A single unreadable DB is skipped, never fatal.
- **Web server — `app/node/server.mjs`**: zero-dependency Node.js (`node:http`). Serves `/dashboard`, `/echarts.min.js`, `/api/data` (spawns `api.py`, serial queue, 2s cache, cancel on client disconnect), `/api/prefs` (atomic persistence), `/api/health`.
- **Client — `app/client/index.html` + `echarts.min.js`**: single-file HTML/CSS/JS dashboard; placeholders `__VERSION__`, `__CARD_IDS__`, `__KPI_KEYS__` are injected by the server (keep them in sync with `PREF_CARDS` / `PREF_KPIS` in `server.mjs`).
- **Launcher — `scripts/launch.mjs`** (+ `start-monitor.bat`): starts the server detached, waits for `/api/health`, opens an Edge/Chrome `--app` window; `--stop` kills the pid it recorded in `%TEMP%\agy-monitor`.

Zed has no extension WebView API, so the dashboard runs as a standalone local web app opened in a small app window that can be docked next to Zed. The `usage-query` agent skill from the original plan was **dropped** — do not re-add it.

## 2. Data sources & schema
See [`docs/DATA_SCHEMA.md`](docs/DATA_SCHEMA.md) for the verified Protobuf & JSONL field mappings against `~/.gemini/antigravity-acp`.

Known quirk: Gemini models report content/thinking split (`F4.9 + F4.10 == F4.3`); Claude models report only `F4.10 == F4.3` with no `F4.9`. `normalize_thinking_split()` in `api.py` detects this per model and treats such models as "unsplit".

## 3. Conventions
- Keep **zero third-party dependencies** (Python stdlib, Node built-ins).
- Console/stdout must stay UTF-8 (`api.py` and `server.mjs` already force this).
- **Do not write `.ps1` launchers that hide windows / spawn background processes**: antivirus heuristics flag them as trojan downloaders. Use Node for process management.
- Tests: `npm test` (Python `unittest` + Node `node --test`). Add tests with every behavior change.
- Source files are UTF-8 with CRLF in places; when scripting edits, preserve the existing line endings.

# agy-gw — High-Performance Rust Antigravity CLI (`agy acp`) Gateway

## Goal
Build a clean, fast, low-memory, production-grade Rust gateway (`agy-gw`) that turns Google's official Antigravity CLI (`agy acp`) into a standard Anthropic Messages API (`/v1/messages`, plus `/v1/models` and `/healthz`) suitable for Claude Code, Magpie Custom Provider, and `claude-model-router`.

## Core Architectural Advantages over `opencode-agy-cli-auth` (13k-line JS)
1. **3-in-1 Single Native Binary** (`agy-gw`):
   - `agy-gw serve [flags]` — HTTP server + ACP process pool + local TCP control server + log watcher.
   - `agy-gw nc` (also triggered automatically when `argv[0]` basename is `nc`) — stdio MCP server shim that `agy acp --ide-mcp-port <port>` spawns via `PATH`.
   - `agy-gw gate [patterns...]` — ultra-fast (<2ms) stateless `PreToolUse` hook reading stdin JSON and returning `{"decision":"allow"|"deny"}`.
2. **True Single-Process Multi-Session Multiplexing**:
   - Empirically verified on `agy 1.5.25`:
     - `initialize` takes ~0.4s (132 MB RSS).
     - First `session/new` boots `agy`'s internal backend (~4.6s, 179 MB RSS).
     - **Subsequent `session/new` on the SAME process takes ~10ms (+7 MB RSS)** and concurrent `session/prompt` calls run in parallel!
     - **Every MCP `tools/call` from `agy 1.5.25` includes `params._meta["antigravity.google/conversation_id"]`, which equals the exact ACP `sessionId`!**
   - Therefore:
     - **Stateless/Tool-less Pool**: 1 pre-warmed (already completed initial `session/new` boot!) `agy acp` worker multiplexes ALL tool-less requests concurrently across `sessionId`s (10ms open, ~200-250 MB total RAM).
     - **Tool-Bearing Pool**: Grouped by canonical tool-catalog hash (`tool_sig`). All concurrent sessions sharing the same tool set (e.g., multiple Claude Code tabs) share ONE already-booted `agy acp` process! Each `tools/call` routes directly to the matching parked turn via `params._meta["antigravity.google/conversation_id"]` (with fallback to single active turn if `_meta` is absent on older `agy`).
     - Pool size bounded by `--max-procs` (default `4`, configurable via `AGY_GW_MAX_PROCS`), with LRU eviction of idle workers and detached parked turns.
3. **True Pre-Warming (Warm Boot)**:
   - When a worker starts (or on `--prewarm` at startup, default `true` for 1 stateless worker), run `initialize` + one bootstrap `session/new` (no prompt sent, 0 quota consumed!) so the internal backend is already booted before the first user request arrives. Subsequent requests hit the 10ms `session/new` path!
4. **Hot-Reloadable External `cloak.toml`**:
   - Rewrite rules that prevent Google's fake `429 Resource has been exhausted` on third-party agent prompts live in an external `cloak.toml` (with embedded default fallback) and hot-reload on file mtime change without recompiling.
   - Also defuse/restore `agy` slash commands (`/goal`, `/plan`, `/learn`, etc.) with `U+2060` (word joiner) so prompts mentioning `/plan` don't trigger `agy`'s slash-command hydration.

---

## Verified Wire Protocols (`agy 1.5.25`)

### 1. Spawning `agy acp`
```text
<agy_path> acp \
  --log-file <worker_log_path> \
  --ide-mcp-port <control_port> \
  --disable-telemetry \
  --include-default-customizations=false
```
- `cwd`: worker isolated workspace directory (`<state_dir>/workspaces/<worker_id>`).
- Workspace files written atomically before spawn:
  - `AGENTS.md`: concise bridge instructions telling the model to act as a helpful assistant using only the provided tools and never calling built-in agy workspace tools.
  - `.agents/skills.json`: `{"exclude": ["agy-customizations","antigravity-guide","antigravity_guide","automation","conversations","generative_ui","mcp-app-development","migrate-agent-settings","migrate-workflows","native_swarm","permissioned-github","plugin","run-workflow","swarm","swarm_monitor","swarm_narrator","swarm_pane","ui-plugin-navigation"]}`
  - `.agents/hooks.json`:
    ```json
    {
      "agy-gw-gate": {
        "PreToolUse": [
          {
            "matcher": "*",
            "hooks": [
              {
                "type": "command",
                "command": "'<abs_path_to_agy_gw>' gate 'mcp_ide-tools_*'",
                "timeout": 10
              }
            ]
          }
        ]
      }
    }
    ```
- `PATH` prepended with `<shim_dir>` containing a symlink (or copy on fallback) named `nc` pointing to `<abs_path_to_agy_gw>`.
- Env vars passed to `agy acp`:
  - `AGY_GW_CONTROL_PORT=<port>`
  - `AGY_GW_TOKEN=<per-worker-random-hex-token>`
  - `AGY_CLI_DISABLE_AUTO_UPDATE=true`
  - `--gemini-dir <state_dir>/agy-home` by default: a private, persistent home for ACP sessions that links only the file-based OAuth token, if present. When isolation is disabled and `~/.gemini/config/config.json` has `gateway.enabled == true`, use a temporary mirror with `gateway` and `models` stripped from its config to avoid recursion.

### 2. Fake `nc` Shim (`agy-gw nc` / `argv[0] == "nc"`) ↔ Control Server (`127.0.0.1:<port>`)
- Reads newline-delimited JSON-RPC 2.0 from stdin (from `agy`), writes NDJSON to stdout (to `agy`).
- Handles locally:
  - `server/discover` -> `{"jsonrpc":"2.0","id":id,"result":{}}`
  - `initialize` -> `{"jsonrpc":"2.0","id":id,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{"listChanged":true}},"serverInfo":{"name":"agy-gw","version":"0.1.0"}}}`
  - `notifications/*` (no `id`) -> ignore (except `notifications/cancelled` which cancels an in-flight `tools/call` control socket).
- Maintains one persistent TCP `watch` connection to `127.0.0.1:AGY_GW_CONTROL_PORT`:
  - Sends `{"token":"...","kind":"watch"}\n`.
  - When server pushes `{"event":"tools_changed"}\n`, writes `{"jsonrpc":"2.0","method":"notifications/tools/list_changed"}\n` to stdout.
- `tools/list`: opens control TCP request `{"token":"...","kind":"list"}\n`, forwards JSON result back to `agy`. Every tool MUST include `_meta: {"antigravity/alwaysLoad": true}` so `agy` never defers it.
- `tools/call`: extracts:
  - `session_id`: `params._meta["antigravity.google/conversation_id"]` (Option<String>)
  - `name`: `params.name`
  - `arguments`: `params.arguments` (default `{}`)
  - Opens control TCP request `{"token":"...","kind":"call","session_id":...,"name":...,"arguments":...}\n` and **waits** for the single-line JSON response from `serve`, then replies to `agy` over stdout.

### 3. ACP JSON-RPC (`agy acp` stdin/stdout NDJSON)
- Client -> `agy`:
  - `initialize`: `{"protocolVersion":1,"clientInfo":{"name":"agy-gw","version":"0.1.0"},"clientCapabilities":{}}`
  - `session/new`: `{"cwd":"<ws>","mcpServers":[]}` -> `{ sessionId, models: { availableModels: [{ modelId, name }], currentModelId } }`
  - `session/resume`: `{"sessionId":"<id>","cwd":"<ws>","mcpServers":[]}`
  - `session/set_model`: `{"sessionId":"<id>","modelId":"<model_id>"}`
  - `session/prompt`: `{"sessionId":"<id>","prompt":[...]}` (content blocks: `{"type":"text","text":"..."}`, `{"type":"image","data":"<b64>","mimeType":"image/png"}`)
  - `session/cancel` (notification): `{"sessionId":"<id>"}`
- `agy` -> Client:
  - Notification `session/update`:
    - `params.sessionId`
    - `params.update.sessionUpdate`:
      - `"agent_thought_chunk"` -> `params.update.content.text`
      - `"agent_message_chunk"` -> `params.update.content.text`
      - `"available_commands_update"` -> update known slash commands for defusing
      - `"tool_call"` / `"tool_call_update"` -> informational (can capture `toolCallId` if desired)
  - Server Request `session/request_permission`:
    - Inspect `params.toolCall.name` (or `params.toolCall.title`): if starts with `"mcp_ide-tools_"`, pick the option in `params.options` where `kind` or `optionId` contains `"allow"` (prefer `allow_once`/`allow`) and respond `{"jsonrpc":"2.0","id":id,"result":{"outcome":{"outcome":"selected","optionId":allow_id}}}`. Otherwise respond `{"jsonrpc":"2.0","id":id,"result":{"outcome":{"outcome":"cancelled"}}}`.
  - Response to `session/prompt`:
    - `{ stopReason, usage: { inputTokens, outputTokens, cachedReadTokens, cachedWriteTokens, thoughtTokens, totalTokens } }`
    - **IMPORTANT**: `outputTokens` ALREADY includes `thoughtTokens` — do NOT add them together!

---

## Core Functional Requirements

### A. HTTP Endpoints (Axum)
1. `GET /healthz` -> JSON stats: uptime, active workers, total sessions, parked turns, warm status, `agy` binary & version, RSS/process count.
2. `GET /v1/models` -> Anthropic/OpenAI-compatible model list discovered from `agy acp` `availableModels` (cached, refreshable), supporting both bare IDs (`gemini-4-hydrogen-high`) and optional prefix stripping (e.g. `agy-cli/gemini-4-hydrogen-high` -> `gemini-4-hydrogen-high`). Also map model + `thinking` / effort suffix cleanly (if requested model is `gemini-4-hydrogen` without level, default to `high` or honor `x-magpie-effort` / `output_config.effort` header/field).
3. `POST /v1/messages` -> Full Anthropic Messages API:
   - Optional bearer / `x-api-key` auth check when `--api-key` / `AGY_GW_API_KEY` is configured (default: no auth on `127.0.0.1`).
   - Supports **both** `stream: true` (Anthropic SSE: `message_start`, `content_block_start`, `content_block_delta` for `thinking_delta` / `text_delta` / `input_json_delta`, `content_block_stop`, `message_delta`, `message_stop`) AND `stream: false` (buffered JSON `Message` response).
   - **System prompt handling**:
     - NEVER use `systemPrompt.append` (triggers Google 429).
     - Cloak system prompt with `cloak.toml` rules + defuse slash commands, wrap in `<external_system_instructions>\n...\n</external_system_instructions>` at the start of the first user turn.
     - Compute session identity hash from the **uncloaked** original system prompt + message prefix so multi-turn matching is stable.
   - **Conversation Session Reuse & Turn Parking**:
     - Maintain in-memory + persisted (`sessions.json`) mapping of conversation lineage (prefix hash of canonical messages + system prompt + model/tool bucket) -> `(worker_id, session_id, expected_messages_len)`.
     - **Case 1: Parked Tool Turn Continuation** — incoming request ends with `role: "user"` containing `tool_result` blocks matching parked `tool_use_id`(s) of an active in-flight ACP turn!
       - Deliver each `tool_result` (text + inline base64 images if any) back into the waiting MCP control socket(s) of that parked turn.
       - Attach the new HTTP response stream to that SAME in-flight ACP turn and stream the model's continuation!
       - **150s MCP Keepalive Deadline** (`AGY_GW_IDE_CALL_DEADLINE_MS`, default `150_000`): if a client tool hasn't returned before 150s (agy hard-times-out MCP calls at 180s), reply to `agy` with `"Tool is still running in the client; wait or poll again."` and if the model immediately re-invokes the identical call, coalesce it onto the pending client result instead of re-emitting to the client!
     - **Case 2: Same Conversation Next User Turn** — incoming request extends a known idle session by 1 new user message:
       - If the session's worker is still alive, switch model in-place (`session/set_model` if changed) and send ONLY the new user message via `session/prompt` (hits Google prompt cache!).
       - If the worker was evicted/restarted, call `session/resume` on a compatible worker in the same workspace dir (if resumable), else fall back to Case 3.
     - **Case 3: New Conversation / Forked / Edited History**:
       - Acquire (or spawn) a booted worker for the tool bucket, open a fresh `session/new` (~10ms on booted worker!).
       - Render conversation history + `<external_system_instructions>` + current turn.
       - **128 KiB Prompt Chunking**: since `agy` truncates single prompts > 128 KiB, if rendered prompt > 112 KiB (`AGY_GW_MAX_PROMPT_BYTES`), split older history into <= 112 KiB seed chunks and send earlier chunks cancelling on first update (or truncate gracefully with explicit notice if single turn exceeds budget).
   - **Tool Schema Adaptation**:
     - Accept Anthropic `tools` array (`name`, `description`, `input_schema`).
     - Ensure `inputSchema` is valid JSON Schema object (`type: "object"`, `properties`, `required` array), strip unsupported keys if needed, enforce tool description budget so `agy` doesn't reject oversized tool catalogs.
     - Add `_meta: {"antigravity/alwaysLoad": true}` to every tool returned in `tools/list`.
     - Restore any defused slash commands (`/⁠plan` -> `/plan`) in tool call arguments before sending `tool_use` back to the client!
     - Batch adjacent tool calls arriving within a small window (30ms `TOOL_BATCH_WINDOW_MS`) into one Anthropic response when possible, and emit clean `toolu_...` IDs.
   - **Log Watcher (`sir_flash_lite` 429 Fast-Fail)**:
     - Tail each worker's `--log-file` asynchronously; if `Monitor sir_flash_lite FINISHED: ... (code 429|RESOURCE_EXHAUSTED)` or upstream 429 retry loop appears during an active turn, send `session/cancel` and immediately return HTTP `429` (with `retry-after` if reset duration parsed) instead of waiting 2.5 minutes for `agy`'s silent retries.
   - **Graceful Shutdown & Cleanup**:
     - On `SIGINT`/`SIGTERM`, terminate all child `agy` processes cleanly and remove temporary shim/ephemeral files (keeping persisted `sessions.json` and workspaces for `session/resume`).

### B. `POST /v1/messages/count_tokens`
- Provide a lightweight fast local approximation endpoint (returns `{"input_tokens": N}`) so Claude Code / Anthropic SDKs that call `count_tokens` never get 404.

### C. CLI & Config
- `agy-gw serve`:
  - `--listen` / `AGY_GW_LISTEN` (default `127.0.0.1:3435`)
  - `--agy-path` / `AGY_PATH` (auto-discover `AGY_PATH`, `PATH`, `~/.gemini/bin/agy`, `~/.local/bin/agy`, `/opt/homebrew/bin/agy`)
  - `--cloak-config` / `AGY_GW_CLOAK_CONFIG` (default `<state_dir>/cloak.toml`, auto-seeded with defaults if missing, hot-reloaded)
  - `--state-dir` / `AGY_GW_STATE_DIR` (default `~/.local/state/agy-gw`)
  - `--gemini-dir` / `AGY_GW_GEMINI_DIR` (default `<state_dir>/agy-home`; custom path or case-insensitive opt-out `default`, `off`, `false`, `0`, `none`)
  - `--max-procs` / `AGY_GW_MAX_PROCS` (default `4`)
  - `--idle-secs` / `AGY_GW_IDLE_SECS` (default `180`)
  - `--api-key` / `AGY_GW_API_KEY` (optional)
  - `--no-prewarm` (default prewarms 1 stateless worker)
  - `--allow-thinking` / `AGY_GW_THINKING` (default `true`)
- `agy-gw nc` (and `argv[0]` ending in `/nc` or `nc`)
- `agy-gw gate [patterns...]`
- `agy-gw models` (quick CLI helper to print models from `agy`)

---

## Code Organization & Quality Bar
- Clean modular Rust crate layout (`src/`):
  - `main.rs` — CLI dispatch (`argv[0] == "nc"` fast path FIRST before heavy runtime init for `nc` and `gate`!)
  - `config.rs` — CLI args, env vars, `agy` binary discovery, gateway-free gemini dir handling
  - `cloak.rs` — `cloak.toml` parser, hot-reload watcher, invisible-char-resilient matching, paragraph rewrites, slash-command defuse/restore
  - `gate.rs` — ultra-fast synchronous `PreToolUse` hook (no tokio runtime startup needed!)
  - `nc_shim.rs` — lightweight MCP stdio <-> TCP control proxy (fast startup, proper cancellation & `watch` channel)
  - `acp.rs` — typed ACP JSON-RPC client over child stdio (`initialize`, `session/new`, `session/resume`, `session/set_model`, `session/prompt`, `session/cancel`, `session/request_permission`)
  - `pool.rs` — two-tier worker pool (stateless multiplexed + tool-bucketed multiplexed), warm boot, session store (`sessions.json`), turn parking, 150s MCP keepalive, log tailing for 429 fast-fail
  - `anthropic.rs` — Anthropic Messages types, request parsing, prompt rendering, 112 KiB chunking, SSE streaming & non-streaming response synthesis, token usage mapping
  - `server.rs` — Axum HTTP router (`/healthz`, `/v1/models`, `/v1/messages`, `/v1/messages/count_tokens`), optional auth middleware, graceful shutdown
- **Testing**:
  - Comprehensive unit tests covering `cloak` (all 14 turned-away patterns + invisible chars + user-turn rules + slash command defuse/restore), `gate` allow/deny, `anthropic` SSE framing & usage math (`outputTokens` already includes `thoughtTokens`), tool-schema normalization, and mock-ACP integration tests (simulating `agy acp` + fake `nc` + concurrent multi-session tool parking!).
  - Zero `unwrap()` on untrusted network/stdio inputs, zero panics in background tasks, clean error mapping to Anthropic JSON error envelopes (`rate_limit_error`, `invalid_request_error`, `api_error`, `overloaded_error`).

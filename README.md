# agy-gw

An Anthropic Messages-compatible HTTP bridge for the Antigravity CLI's ACP interface. Builds on Unix with Rust 1.85.0 (edition 2021).

```sh
cargo build --release --locked
target/release/agy-gw serve --agy-path /path/to/agy
curl http://127.0.0.1:3435/healthz
curl http://127.0.0.1:3435/v1/models
```

Use `AGY_GW_API_KEY` with `x-api-key` or `Authorization: Bearer …`; an API key is required for non-loopback listeners. Run `agy-gw serve --help` for options. `GET /v1/models?refresh=true` refreshes model discovery. `POST /v1/messages/count_tokens` is a local estimate and does not prompt `agy`.

Tool-less sessions share a warm subprocess. Sessions with the same initial client tool catalog likewise share one subprocess. When the gateway returns `tool_use`, append that assistant message and send one `tool_result` per ID in a new user message to resume the parked ACP turn. The continuation may update its tool catalog (for example, after Claude Code `ToolSearch`); the gateway notifies `agy` to refresh the list, while each turn can only call its own tools. Text alongside tool results is appended to the last result. The process pool can evict detached turns under pressure; only completed sessions are persisted. `--state-dir` holds `sessions.json`, reusable workspaces, and the editable `cloak.toml`. Run one gateway per state directory.

`agy` uses a private, persistent `<state_dir>/agy-home` by default so conversations can resume after a gateway restart. The gateway does not copy or link personal Gemini customizations; it only links `antigravity-cli/antigravity-oauth-token` if present as a regular file in `~/.gemini`. Set `--gemini-dir PATH` or `AGY_GW_GEMINI_DIR=PATH` to use another directory (relative paths resolve from the gateway's startup directory). Set either to `default`, `off`, `false`, `0`, or `none` (case-insensitive) to use AGY's normal home, unless its gateway is enabled, in which case `agy-gw` uses a temporary gateway-free mirror to avoid recursion.

The bridge supports text, thinking streams, and client-side tools with inline base64 images. Anthropic server tools are not advertised to ACP; unsupported history blocks are represented by placeholders, not executed or fetched. Responses echo the requested model name even when ACP uses a resolved model ID. ACP does not expose Anthropic sampling settings, exact `max_tokens` limits, forced tool choice, or native Anthropic thinking signatures. Streaming input usage is estimated until ACP returns final usage. If an upstream rate limit arrives before the response starts, the gateway returns HTTP 429; after SSE starts, it sends an `error` event instead. ACP bootstrap failures log the last 8 KiB of subprocess stderr locally; the HTTP error does not include that output.

Run `cargo test --locked` for unit and integration tests. The integration fixture requires Python 3, binds only localhost, and starts fake ACP workers under temporary `HOME` and state directories.

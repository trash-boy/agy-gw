# opencode-agy-gw-auth

Magpie / OpenCode provider plugin backed by **`agy-gw`** (a 6 MB Rust gateway for Antigravity CLI `agy acp`).

## Why `agy-gw`?

Compared with the 13.5k-line JS `opencode-agy-cli-auth` plugin:
- **Single-process multi-session ACP multiplexing**: all stateless chats share 1 pre-booted `agy acp` process; concurrent tool-using chats with identical catalogs share 1 process via `_meta["antigravity.google/conversation_id"]` routing (**50–80% lower RSS memory** under concurrency).
- **True warm pre-boot**: completes `initialize` + bootstrap `session/new` (0 quota) at startup so new sessions open in **~10 ms** instead of 2.6–4.6 s.
- **Native 3-in-1 binary (`serve` / `nc` / `gate`)**: `PreToolUse` hook runs in **~5 ms** vs ~59 ms for Node.
- **Isolated persistent `--gemini-dir`**: avoids loading personal `~/.gemini` bloat (~9.4k input tokens vs ~17.8k) while preserving `session/resume` across restarts.
- **Hot-reloadable `cloak.toml`**: update prompt-cloaking rules at runtime without rebuilding or restarting.

## Install into Magpie

### From local folder (ready now)
```bash
magpie plugin add /path/to/agy-gw/plugin
magpie plugin login agy-gw
```

### Two Login Modes
1. **本机自动托管 `agy-gw`** — Automatically spawns and supervises the bundled/local `agy-gw` binary using your machine's signed-in `agy` CLI (`agy >= 1.5.19`).
2. **连接已有 `agy-gw` 地址（隧道 / 远端）** — Connects to an existing `agy-gw` server (e.g. `http://127.0.0.1:3435|sk-agy-gw-...` over SSH reverse tunnel from a devbox).

## Plugin Options

Configure via Magpie UI (**Providers › Antigravity (agy-gw Rust)**) or CLI:

```bash
magpie plugin options agy-gw '{"maxProcs":4,"idleSecs":180,"prewarm":true,"thinking":true}'
```

| Option | Default | Description |
| --- | --- | --- |
| `maxProcs` | `4` | Max concurrent `agy acp` worker processes |
| `idleSecs` | `180` | Idle worker retirement timeout (seconds) |
| `prewarm` | `true` | Pre-boot 1 stateless `agy acp` worker on startup |
| `thinking` | `true` | Emit Anthropic `thinking` blocks |
| `geminiDir` | `""` | Custom `--gemini-dir` (empty = `<state_dir>/agy-home`, `"default"` = `~/.gemini`) |
| `agyHome` | `""` | HOME for the spawned `agy-gw`/`agy` (agy reads its Google sign-in only from `$HOME/.gemini`) |
| `agyPath` | `""` | Override `agy` binary path |
| `binPath` | `""` | Override `agy-gw` binary path |

## Supported Models

Discovered dynamically from `agy acp` (e.g. `agy-gw/gemini-4-hydrogen-{low,medium,high,xhigh}`), with `1,048,576` context window, streaming SSE, thinking blocks, inline base64 images, and full MCP client tool bridging.

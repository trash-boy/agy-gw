import { execFile, spawn } from "node:child_process"
import { randomBytes } from "node:crypto"
import fs from "node:fs"
import net from "node:net"
import os from "node:os"
import path from "node:path"
import { fileURLToPath } from "node:url"
import { promisify } from "node:util"

const execFileAsync = promisify(execFile)
const PKG_DIR = path.dirname(fileURLToPath(import.meta.url))
export const PROVIDER_ID = "agy-gw"
const DEFAULT_CONTEXT = 1_048_576
const DEFAULT_OUTPUT = 65_536
const LOCAL_BASE_SENTINEL = "http://127.0.0.1:3435"

const FALLBACK_MODELS = [
  { id: "gemini-4-hydrogen-high", name: "Gemini 4 Hydrogen (High)" },
  { id: "gemini-4-hydrogen-xhigh", name: "Gemini 4 Hydrogen (XHigh)" },
  { id: "gemini-4-hydrogen-medium", name: "Gemini 4 Hydrogen (Medium)" },
  { id: "gemini-4-hydrogen-low", name: "Gemini 4 Hydrogen (Low)" },
]

function isExecutable(file) {
  try {
    const st = fs.statSync(file)
    if (!st.isFile()) return false
    if (process.platform === "win32") return true
    return (st.mode & 0o111) !== 0
  } catch {
    return false
  }
}

export function findBinary(explicit = "") {
  const candidates = []
  if (explicit) candidates.push(explicit)
  if (process.env.AGY_GW_BIN) candidates.push(process.env.AGY_GW_BIN)
  const suffix = process.platform === "win32" ? ".exe" : ""
  const platName = `agy-gw-${process.platform}-${process.arch}${suffix}`
  candidates.push(path.join(PKG_DIR, "bin", platName))
  candidates.push(path.join(PKG_DIR, "bin", `agy-gw${suffix}`))
  candidates.push(path.resolve(PKG_DIR, "..", "target", "release", `agy-gw${suffix}`))
  const home = os.homedir()
  if (home) {
    candidates.push(path.join(home, ".local", "bin", `agy-gw${suffix}`))
    candidates.push(path.join(home, ".cargo", "bin", `agy-gw${suffix}`))
  }
  const envPath = process.env.PATH || ""
  for (const dir of envPath.split(path.delimiter)) {
    if (dir) candidates.push(path.join(dir, `agy-gw${suffix}`))
  }
  for (const candidate of candidates) {
    if (candidate && isExecutable(candidate)) return candidate
  }
  return null
}

export function findAgy(explicit = "") {
  const candidates = []
  if (explicit) candidates.push(explicit)
  if (process.env.AGY_PATH) candidates.push(process.env.AGY_PATH)
  const suffix = process.platform === "win32" ? ".exe" : ""
  const envPath = process.env.PATH || ""
  for (const dir of envPath.split(path.delimiter)) {
    if (dir) candidates.push(path.join(dir, `agy${suffix}`))
  }
  const home = os.homedir()
  if (home) {
    candidates.push(path.join(home, ".gemini", "bin", `agy${suffix}`))
    candidates.push(path.join(home, ".local", "bin", `agy${suffix}`))
  }
  candidates.push(`/opt/homebrew/bin/agy${suffix}`)
  for (const candidate of candidates) {
    if (candidate && isExecutable(candidate)) return candidate
  }
  return null
}

function allocatePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer()
    srv.unref()
    srv.on("error", reject)
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address()
      const port = typeof addr === "object" && addr ? addr.port : 0
      srv.close((err) => (err ? reject(err) : resolve(port)))
    })
  })
}

export function parseRemoteCredential(raw) {
  const text = String(raw ?? "").trim()
  if (!text) return null
  let baseUrl = text
  let apiKey = ""
  const sep = text.indexOf("|")
  if (sep >= 0) {
    baseUrl = text.slice(0, sep).trim()
    apiKey = text.slice(sep + 1).trim()
  }
  if (!/^https?:\/\//i.test(baseUrl)) baseUrl = `http://${baseUrl}`
  const parsed = new URL(baseUrl)
  return {
    baseUrl: parsed.origin + parsed.pathname.replace(/\/+$/, ""),
    apiKey,
  }
}

export function modelEntry(id, name = id) {
  const family = id.replace(/-(?:minimal|low|medium|high|xhigh|max)$/i, "")
  const output = /^gemini-4-carbon$/i.test(family) ? 262_144 : DEFAULT_OUTPUT
  return {
    id,
    name,
    tool_call: true,
    reasoning: true,
    limit: { context: DEFAULT_CONTEXT, output },
    modalities: { input: ["text", "image"], output: ["text"] },
  }
}

export function buildModelsMap(list) {
  const entries = (Array.isArray(list) && list.length ? list : FALLBACK_MODELS).map((m) => [
    m.id,
    modelEntry(m.id, m.name || m.display_name || m.id),
  ])
  return Object.fromEntries(entries)
}

export function parseAgyUsageJson(raw) {
  const parsed = JSON.parse(raw)
  const groups = parsed?.command?.data?.groups
  if (!Array.isArray(groups)) {
    return { error: "Unexpected agy usage output", windows: [] }
  }
  const windows = []
  for (const group of groups) {
    const groupName = group?.name || "Antigravity"
    for (const bucket of group?.buckets || []) {
      const rem = typeof bucket?.remaining_fraction === "number" ? bucket.remaining_fraction : null
      const usedPercent = rem === null ? null : Math.max(0, Math.min(100, Math.round((1 - rem) * 100)))
      windows.push({
        name: `${groupName} · ${bucket?.name || bucket?.window || "Quota"}`,
        usedPercent,
        remainingPercent: rem === null ? null : Math.max(0, Math.min(100, Math.round(rem * 100))),
        resetAt: bucket?.reset_time || undefined,
      })
    }
  }
  return { windows }
}

class ManagedGateway {
  constructor(getOptions) {
    this.getOptions = getOptions
    this.child = null
    this.baseUrl = null
    this.apiKey = null
    this.starting = null
    this.stderrTail = ""
  }

  async ensureStarted() {
    if (this.child && this.child.exitCode === null && this.baseUrl) {
      return { baseUrl: this.baseUrl, apiKey: this.apiKey }
    }
    if (!this.starting) {
      this.starting = this.#start().finally(() => {
        this.starting = null
      })
    }
    return this.starting
  }

  async #start() {
    const opts = this.getOptions() || {}
    const bin = findBinary(opts.binPath)
    if (!bin) {
      throw new Error(
        "agy-gw binary not found. Place it in plugin/bin/ or PATH, or set AGY_GW_BIN / options.binPath."
      )
    }
    const agy = findAgy(opts.agyPath)
    if (!agy) {
      throw new Error("agy CLI not found. Install Antigravity CLI (agy) or set AGY_PATH / options.agyPath.")
    }
    const port = await allocatePort()
    const apiKey = `sk-agy-gw-managed-${randomBytes(16).toString("hex")}`
    const stateDir =
      process.env.AGY_GW_STATE_DIR ||
      path.join(process.env.XDG_STATE_HOME || path.join(os.homedir(), ".local", "state"), "agy-gw")

    const args = [
      "serve",
      "--listen",
      `127.0.0.1:${port}`,
      "--agy-path",
      agy,
      "--state-dir",
      stateDir,
      "--max-procs",
      String(opts.maxProcs ?? 4),
      "--idle-secs",
      String(opts.idleSecs ?? 180),
    ]
    if (opts.prewarm === false) args.push("--no-prewarm")
    if (opts.thinking === false) args.push("--allow-thinking=false")
    if (opts.geminiDir) args.push("--gemini-dir", String(opts.geminiDir))

    const child = spawn(bin, args, {
      stdio: ["ignore", "ignore", "pipe"],
      windowsHide: true,
      // agy reads its Google sign-in only from $HOME/.gemini, so an account
      // kept in its own home (e.g. agy-cli's per-account folders) needs HOME
      env: { ...process.env, ...(opts.agyHome ? { HOME: String(opts.agyHome) } : {}), AGY_GW_API_KEY: apiKey },
    })
    this.stderrTail = ""
    child.stderr?.setEncoding("utf8")
    child.stderr?.on("data", (chunk) => {
      this.stderrTail = (this.stderrTail + chunk).slice(-4096)
    })
    child.once("exit", () => {
      if (this.child === child) {
        this.child = null
        this.baseUrl = null
      }
    })

    const baseUrl = `http://127.0.0.1:${port}`
    const deadline = Date.now() + 60_000
    while (Date.now() < deadline) {
      if (child.exitCode !== null) {
        throw new Error(`agy-gw exited prematurely (code=${child.exitCode}): ${this.stderrTail.trim()}`)
      }
      try {
        const res = await fetch(`${baseUrl}/healthz`, { signal: AbortSignal.timeout(1500) })
        if (res.ok) {
          this.child = child
          this.baseUrl = baseUrl
          this.apiKey = apiKey
          return { baseUrl, apiKey }
        }
      } catch {}
      await new Promise((r) => setTimeout(r, 120))
    }
    this.stop()
    throw new Error(`agy-gw did not become ready within 60s: ${this.stderrTail.trim()}`)
  }

  stop() {
    const child = this.child
    this.child = null
    this.baseUrl = null
    this.apiKey = null
    if (child && child.exitCode === null) {
      try {
        child.kill("SIGTERM")
      } catch {}
    }
  }
}

async function fetchCatalog(baseUrl, apiKey, refresh = false) {
  const headers = {}
  if (apiKey) headers["x-api-key"] = apiKey
  const url = `${baseUrl}/v1/models${refresh ? "?refresh=true" : ""}`
  const res = await fetch(url, { headers, signal: AbortSignal.timeout(15_000) })
  if (!res.ok) throw new Error(`GET ${url} failed with HTTP ${res.status}`)
  const body = await res.json()
  return Array.isArray(body?.data) ? body.data : []
}

async function resolveEndpoint(auth, managed) {
  const meta = auth?.metadata || {}
  if (meta.mode === "remote" && meta.baseUrl) {
    return { mode: "remote", baseUrl: meta.baseUrl, apiKey: meta.apiKey || "" }
  }
  if (typeof auth?.key === "string" && auth.key !== "local-managed" && auth.key.includes("://")) {
    const parsed = parseRemoteCredential(auth.key)
    if (parsed) return { mode: "remote", baseUrl: parsed.baseUrl, apiKey: parsed.apiKey }
  }
  const local = await managed.ensureStarted()
  return { mode: "local", baseUrl: local.baseUrl, apiKey: local.apiKey }
}

// Magpie and OpenCode pass a plugin's options as the second argument;
// ctx.options is kept for callers that put them on the input.
export async function AgyGwPlugin(ctx = {}, pluginOptions = {}) {
  const getOptions = () => ({ ...(ctx?.options || {}), ...(pluginOptions || {}) })
  const managed = new ManagedGateway(getOptions)
  let usageCache = null
  let modelsCache = null

  const cleanup = () => managed.stop()
  process.once("exit", cleanup)
  process.once("SIGINT", cleanup)
  process.once("SIGTERM", cleanup)

  return {
    config: async (cfg) => {
      cfg.provider ??= {}
      cfg.provider[PROVIDER_ID] ??= {
        name: "Antigravity (agy-gw Rust)",
        npm: "@ai-sdk/anthropic",
        api: `${LOCAL_BASE_SENTINEL}/v1`,
        models: buildModelsMap(modelsCache),
      }
    },

    provider: {
      id: PROVIDER_ID,
      // Magpie calls models(given, { auth, signal, refresh }); older
      // OpenCode-style hosts pass a getAuth function first.
      models: async (given, opts = {}) => {
        try {
          const auth = typeof given === "function" ? await given() : (opts?.auth ?? null)
          const ep = await resolveEndpoint(auth, managed)
          const list = await fetchCatalog(ep.baseUrl, ep.apiKey, opts?.refresh === true)
          if (list.length) modelsCache = list
          return buildModelsMap(list)
        } catch (err) {
          // tell Magpie this is not the account's list, so it keeps the last good one
          const out = buildModelsMap(modelsCache)
          out[Symbol.for("magpie.fellBack")] = true
          out[Symbol.for("magpie.fellBackWhy")] = String(err?.message || err)
          return out
        }
      },
    },

    auth: {
      provider: PROVIDER_ID,
      maxConcurrency: 16,
      methods: [
        {
          type: "api",
          label: "本机自动托管 agy-gw（复用本机 agy 登录）",
          async authorize() {
            try {
              const ep = await managed.ensureStarted()
              const list = await fetchCatalog(ep.baseUrl, ep.apiKey, false)
              if (list.length) modelsCache = list
              return {
                type: "success",
                key: "local-managed",
                metadata: { mode: "local", models: list.length },
              }
            } catch (err) {
              return { type: "failed", error: String(err?.message || err) }
            }
          },
        },
        {
          type: "api",
          label: "连接已有 agy-gw 地址（隧道 / 远端，格式: http://127.0.0.1:3435|api-key）",
          placeholder: "http://127.0.0.1:3435|sk-agy-gw-...",
          async authorize(inputs) {
            try {
              const raw = typeof inputs === "string" ? inputs : inputs?.key || inputs?.apiKey || ""
              const parsed = parseRemoteCredential(raw)
              if (!parsed) return { type: "failed", error: "Please enter an agy-gw URL (optionally followed by |api-key)" }
              const healthRes = await fetch(`${parsed.baseUrl}/healthz`, {
                signal: AbortSignal.timeout(5_000),
              })
              if (!healthRes.ok) {
                return { type: "failed", error: `agy-gw /healthz returned HTTP ${healthRes.status}` }
              }
              const list = await fetchCatalog(parsed.baseUrl, parsed.apiKey, false)
              if (list.length) modelsCache = list
              return {
                type: "success",
                key: raw,
                metadata: {
                  mode: "remote",
                  baseUrl: parsed.baseUrl,
                  apiKey: parsed.apiKey,
                },
              }
            } catch (err) {
              return { type: "failed", error: String(err?.message || err) }
            }
          },
        },
      ],

      async loader(getAuth) {
        const auth = typeof getAuth === "function" ? await getAuth() : null
        const ep = await resolveEndpoint(auth, managed)
        return {
          baseURL: `${ep.baseUrl}/v1`,
          apiKey: ep.apiKey || "agy-gw",
          async fetch(input, init) {
            const live = ep.mode === "local" ? await managed.ensureStarted() : ep
            const parsedIn = new URL(String(input))
            const target = new URL(parsedIn.pathname + parsedIn.search, live.baseUrl)
            const headers = new Headers(init?.headers)
            headers.delete("authorization")
            if (live.apiKey) headers.set("x-api-key", live.apiKey)
            return fetch(target.toString(), { ...init, headers })
          },
        }
      },

      async usage(getAuth) {
        const auth = typeof getAuth === "function" ? await getAuth() : null
        const meta = auth?.metadata || {}
        if (meta.mode === "remote" && meta.baseUrl) {
          try {
            const res = await fetch(`${meta.baseUrl}/healthz`, { signal: AbortSignal.timeout(5_000) })
            if (!res.ok) return { error: `Remote agy-gw HTTP ${res.status}`, windows: [] }
            const h = await res.json()
            const rssMb = typeof h.rss_bytes === "number" ? `${(h.rss_bytes / 1024 / 1024).toFixed(0)} MB` : ""
            return {
              plan: `agy-gw remote (${h.active_workers ?? 0} workers${rssMb ? `, ${rssMb}` : ""})`,
              windows: [],
            }
          } catch (err) {
            return { error: String(err?.message || err), windows: [] }
          }
        }
        if (usageCache && Date.now() - usageCache.at < 60_000) return usageCache.value
        const agy = findAgy(getOptions()?.agyPath)
        if (!agy) return { error: "agy CLI not found on this host", windows: [] }
        try {
          const { stdout } = await execFileAsync(agy, ["usage", "--output-format", "json"], {
            timeout: 45_000,
            env: {
              ...process.env,
              ...(getOptions()?.agyHome ? { HOME: String(getOptions().agyHome) } : {}),
              AGY_CLI_DISABLE_AUTO_UPDATE: "true",
            },
          })
          const value = parseAgyUsageJson(stdout)
          usageCache = { at: Date.now(), value }
          return value
        } catch (err) {
          return { error: `agy usage failed: ${String(err?.message || err)}`, windows: [] }
        }
      },
    },

    // Helper for tests & explicit teardown
    dispose: cleanup,
  }
}

export default { id: PROVIDER_ID, server: AgyGwPlugin }

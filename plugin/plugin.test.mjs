import assert from "node:assert/strict"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"
import test from "node:test"
import { fileURLToPath } from "node:url"
import pluginDefault, {
  AgyGwPlugin,
  PROVIDER_ID,
  parseAgyUsageJson,
  parseRemoteCredential,
} from "./index.mjs"

const DIR = path.dirname(fileURLToPath(import.meta.url))
const REPO = path.resolve(DIR, "..")
const FAKE_AGY = path.join(REPO, "tests", "fake_agy.py")

test("exports OpenCode v1 plugin descriptor and parses helpers", () => {
  assert.equal(pluginDefault.id, PROVIDER_ID)
  assert.equal(typeof pluginDefault.server, "function")

  assert.deepEqual(parseRemoteCredential("http://127.0.0.1:3435|sk-test-123"), {
    baseUrl: "http://127.0.0.1:3435",
    apiKey: "sk-test-123",
  })
  assert.deepEqual(parseRemoteCredential("127.0.0.1:3435/"), {
    baseUrl: "http://127.0.0.1:3435",
    apiKey: "",
  })

  const usage = parseAgyUsageJson(
    JSON.stringify({
      command: {
        name: "usage",
        data: {
          groups: [
            {
              name: "Gemini Models",
              buckets: [
                {
                  id: "gemini-weekly",
                  name: "Weekly Limit Remaining",
                  remaining_fraction: 0.77,
                  reset_time: "2026-12-13T09:52:09Z",
                },
              ],
            },
          ],
        },
      },
    })
  )
  assert.equal(usage.windows.length, 1)
  assert.equal(usage.windows[0].usedPercent, 23)
  assert.equal(usage.windows[0].remainingPercent, 77)
  assert.equal(usage.windows[0].resetAt, "2026-12-13T09:52:09Z")
})

test("local managed mode boots agy-gw with fake_agy, discovers models, and serves /v1/messages", async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "agy-gw-plugin-test-"))
  const mockAgy = path.join(tmp, "agy")
  fs.copyFileSync(FAKE_AGY, mockAgy)
  fs.chmodSync(mockAgy, 0o700)

  const prevTrace = process.env.MOCK_TRACE
  const prevState = process.env.AGY_GW_STATE_DIR
  process.env.MOCK_TRACE = path.join(tmp, "trace.log")
  process.env.AGY_GW_STATE_DIR = path.join(tmp, "state")

  const hooks = await AgyGwPlugin({
    options: { agyPath: mockAgy, maxProcs: 2, idleSecs: 30, prewarm: true },
  })
  try {
    const cfg = {}
    await hooks.config(cfg)
    assert.equal(cfg.provider[PROVIDER_ID].npm, "@ai-sdk/anthropic")

    const authRes = await hooks.auth.methods[0].authorize()
    assert.equal(authRes.type, "success", JSON.stringify(authRes))
    assert.equal(authRes.metadata.mode, "local")
    assert.ok(authRes.metadata.models >= 2)

    const authObj = { type: "api", key: authRes.key, metadata: authRes.metadata }
    const models = await hooks.provider.models(async () => authObj)
    assert.ok(models["gemini-4-hydrogen-high"], Object.keys(models).join(","))
    assert.equal(models["gemini-4-hydrogen-high"].limit.context, 1_048_576)

    const loaded = await hooks.auth.loader(async () => authObj)
    const res = await loaded.fetch(`${loaded.baseURL}/messages`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        model: "gemini-4-hydrogen-low",
        max_tokens: 64,
        messages: [{ role: "user", content: "hello plugin" }],
      }),
    })
    assert.equal(res.status, 200)
    const body = await res.json()
    assert.equal(body.stop_reason, "end_turn")
    assert.ok(body.content.some((b) => b.type === "text" && b.text === "answer"))

    // Verify remote mode against the same running local agy-gw baseURL
    const remoteAuth = await hooks.auth.methods[1].authorize(
      `${loaded.baseURL.replace(/\/v1$/, "")}|${loaded.apiKey}`
    )
    assert.equal(remoteAuth.type, "success", JSON.stringify(remoteAuth))
    assert.equal(remoteAuth.metadata.mode, "remote")

    const remoteUsage = await hooks.auth.usage(async () => ({
      type: "api",
      key: remoteAuth.key,
      metadata: remoteAuth.metadata,
    }))
    assert.match(remoteUsage.plan, /agy-gw remote/)
  } finally {
    hooks.dispose()
    if (prevTrace === undefined) delete process.env.MOCK_TRACE
    else process.env.MOCK_TRACE = prevTrace
    if (prevState === undefined) delete process.env.AGY_GW_STATE_DIR
    else process.env.AGY_GW_STATE_DIR = prevState
    fs.rmSync(tmp, { recursive: true, force: true })
  }
})

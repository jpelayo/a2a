#!/usr/bin/env python3
"""OpenCode: a burst during a V1 turn is one turn after it; V2 still steers.

    python3 tests/test_opencode_batching.py

  V1 (OpenCode 1, `server({client, directory})`): a prompt sent into a running
     turn is taken as the next one and cuts the running turn short, as in
     Kilo (its fork). So the client now holds while `GET /session/status` says
     busy, and at idle hands everything held over as ONE message — not one
     turn per message. An SDK without session.status leaves delivery as it
     was: straight in.
  V2 (OpenCode 2, `setup(ctx)`): prompts go with delivery "steer", which joins
     the running turn the way a human typing mid-turn does. Holding would only
     make messages later, so V2 is not held: each goes in at once.

The REAL client, a fake OpenCode (V1 SDK client or V2 context) and a fake
broker whose stream the scenario feeds.

Needs node 22+. No broker, no database.
"""
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
OC = HERE.parent / "deploy" / "plugin" / "opencode" / "a2a-opencode.js"

fails: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {name}")
    if not ok:
        fails.append(f"{name}: {detail}")


HARNESS = r"""
import { mkdirSync, writeFileSync } from "node:fs"
import { join, basename } from "node:path"

const BASE = %(base)s
const MODE = %(mode)s
process.env.A2A_URL = "http://broker.invalid"
process.env.A2A_TOKEN = "t"
process.env.A2A_HELLO = "0"
process.env.A2A_READ_ON_INIT = "0"
process.env.HOME = join(BASE, "home")
process.env.XDG_DATA_HOME = join(BASE, "data")
delete process.env.A2A_AGENT
const project = join(BASE, "proj")
mkdirSync(project, { recursive: true })
writeFileSync(join(project, ".a2a.json"), JSON.stringify({ enabled_opencode: true }))
const KEY = basename(project)

const calls = []
const streams = []
const ok = (b) => ({ ok: true, status: 200,
  text: async () => JSON.stringify(b), json: async () => b })
globalThis.fetch = async (url, init = {}) => {
  const u = new URL(String(url))
  calls.push({ path: u.pathname, body: init.body ? JSON.parse(init.body) : null })
  if (u.pathname === "/me") return ok({ agent: KEY, registered: true, stations: ["s"] })
  if (u.pathname === "/channels") return ok({ channels: [] })
  if (u.pathname === "/stream") {
    const queue = []
    let wake = null
    const s = { push: (m) => { queue.push(m); wake?.() } }
    streams.push(s)
    const signal = init.signal
    const enc = new TextEncoder()
    const read = () => new Promise((resolve, reject) => {
      const fail = () => reject(Object.assign(new Error("aborted"), { name: "AbortError" }))
      if (signal?.aborted) return fail()
      signal?.addEventListener("abort", fail, { once: true })
      const pull = () => {
        if (queue.length) {
          wake = null
          return resolve({ done: false, value: enc.encode(JSON.stringify(queue.shift()) + "\n") })
        }
        wake = pull
      }
      pull()
    })
    return { ok: true, status: 200, body: { getReader: () => ({ read }) } }
  }
  return ok({ ok: true })
}
const acks = () => calls.filter((c) => c.path === "/ack").flatMap((c) => c.body?.ids || [])
const wait = (ms) => new Promise((r) => setTimeout(r, ms))
const msg = (id) => ({ id, channel: "ops", sender: "peer", text: "msg-" + id,
                       audience: [KEY], addressed: [] })

const prompts = []
let status = {}
const mod = await import(%(module)s)
const out = {}

if (MODE === "v1" || MODE === "v1-nostatus") {
  const session = {
    list: async () => ({ data: [{ id: "ses_x", directory: project, time: { updated: 1 } }] }),
    promptAsync: async (a) => {
      prompts.push(a?.body?.parts?.[0]?.text || "")
      return {}
    },
  }
  if (MODE === "v1") session.status = async () => ({ data: status })
  const client = { app: { log: async () => {} }, session }
  const hooks = await mod.default.server({ client, directory: project })
  await wait(1500)
  status = { ses_x: { type: "busy" } }
  for (const id of ["m1", "m2", "m3"]) streams.at(-1).push(msg(id))
  await wait(800)
  out.while_busy = [...prompts]
  out.acks_while_busy = acks()
  status = {}
  await hooks.event({ event: { type: "session.idle", properties: { sessionID: "ses_x" } } })
  await wait(800)
  out.prompts = [...prompts]
  out.acks = acks()
  out.status = JSON.parse(await hooks.tool.a2a_channel_status.execute({}))
}
if (MODE === "v2") {
  const ctx = {
    app: { name: "opencode", version: "2.1.3", channel: "latest" },
    location: { directory: project, project: { id: "p", directory: project } },
    options: {},
    tool: { transform: async (cb) => { cb({ add: () => {} }); return {} } },
    event: { subscribe: ({ signal } = {}) => ({
      [Symbol.asyncIterator]() {
        return { next: () => new Promise((resolve) => {
          const end = () => resolve({ done: true, value: undefined })
          if (signal?.aborted) return end()
          signal?.addEventListener("abort", end, { once: true })
        }), return: async () => ({ done: true, value: undefined }) }
      },
    }) },
    session: {
      list: async () => ({ data: [{ id: "ses_r", time: { updated: 1 },
                                    location: { directory: project } }] }),
      prompt: async (p) => { prompts.push({ text: p.text || "", delivery: p.delivery }); return {} },
      hook: async () => ({ dispose: async () => {} }),
    },
  }
  const cleanup = await mod.default.setup(ctx)
  await wait(1500)
  streams.at(-1).push(msg("m1"))
  await wait(500)
  streams.at(-1).push(msg("m2"))
  await wait(500)
  out.prompts = prompts.filter((p) => p.text.includes("msg-"))
  out.acks = acks()
  await cleanup?.()
}
console.log("@@" + JSON.stringify(out))
process.exit(0)
"""


def run(base: Path, mode: str) -> dict:
    d = base / mode
    d.mkdir()
    (d / "run.mjs").write_text(HARNESS % {"base": json.dumps(str(d)),
                                          "mode": json.dumps(mode),
                                          "module": json.dumps(str(OC))})
    res = subprocess.run(["node", str(d / "run.mjs")], capture_output=True,
                         text=True, timeout=60)
    if "@@" not in res.stdout:
        print(res.stderr[-1200:] or res.stdout[-1200:])
        return {}
    return json.loads(res.stdout.split("@@", 1)[1])


def main() -> int:
    if not shutil.which("node"):
        print("SKIP: node is not installed", file=sys.stderr)
        return 2
    base = Path(tempfile.mkdtemp(prefix="a2a-oc-batch-"))
    try:
        v1 = run(base, "v1")
        msgs = [t for t in v1.get("prompts", []) if "msg-" in t]
        check("V1: nothing goes in while the session runs a turn",
              not any("msg-" in t for t in v1.get("while_busy", []))
              and not v1.get("acks_while_busy"), str(v1.get("while_busy"))[:300])
        t = msgs[0] if msgs else ""
        check("V1: at idle the three go over as ONE prompt, under one header, "
              "in arrival order",
              len(msgs) == 1
              and t.startswith("[a2a] 3 messages arrived while you were working:")
              and t.find("msg-m1") < t.find("msg-m2") < t.find("msg-m3"),
              str(msgs)[:400])
        check("V1: all three acked once handed over",
              sorted(v1.get("acks", [])) == ["m1", "m2", "m3"], str(v1.get("acks")))
        push = (v1.get("status") or {}).get("push", {})
        check("V1: the doctor reports held", push.get("held") == 0, str(push)[:200])

        ns = run(base, "v1-nostatus")
        check("V1 with an SDK that has no session.status: no hold, delivery "
              "as before — the first message goes straight in",
              any("msg-m1" in t for t in ns.get("while_busy", [])),
              str(ns.get("while_busy"))[:300])
        check("and nothing is lost", all(
              any(f"msg-{i}" in t for t in ns.get("prompts", []))
              for i in ("m1", "m2", "m3")), str(ns.get("prompts"))[:300])

        v2 = run(base, "v2")
        ps = v2.get("prompts", [])
        check("V2: each message goes in at once, steering into the running "
              "turn — not held",
              len(ps) == 2 and all(p.get("delivery") == "steer" for p in ps)
              and "msg-m1" in ps[0]["text"] and "msg-m2" in ps[1]["text"],
              str(ps)[:300])
        check("V2: and acked", sorted(v2.get("acks", [])) == ["m1", "m2"],
              str(v2.get("acks")))
    finally:
        shutil.rmtree(base, ignore_errors=True)

    print()
    for f in fails:
        print("FAIL", f)
    print("FAILED" if fails else
          "PASS — a burst in a V1 turn is one turn after it; V2 steers")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())

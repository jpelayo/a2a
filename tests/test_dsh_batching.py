#!/usr/bin/env python3
"""dsh: a burst during a turn is one follow-up after it, and a refusal loses
nothing.

    python3 tests/test_dsh_batching.py

dsh's agent.followup() queues a turn behind a running one, and a turn claims
ONE queued follow-up (agent-loop inbox.ts: `claim` takes next-turn 0..1). So a
burst handed over one by one during a turn was a turn per message afterwards.
The client now holds while the agent's status is "running" and, at the idle
that agent/status announces, hands everything held over as ONE follow-up.

Also fixed: drain() shifted a message off the queue BEFORE handing it over, so
a refusal lost it from the queue while its id stayed in `seen`. Now it is taken
off only once the agent has it, and a refused hand-off is retried.

The REAL package (copied to a temp folder) in a fake dsh Host with one agent,
and a fake broker whose stream the scenario feeds.

Needs node. No broker, no database.
"""
import json
import re
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
DSH_DIR = HERE.parent / "deploy" / "plugin" / "dsh"

fails: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {name}")
    if not ok:
        fails.append(f"{name}: {detail}")


HOST = r"""
import { mkdirSync, writeFileSync } from "node:fs"
import { join, basename } from "node:path"

const job = JSON.parse(process.argv[2])
process.env.A2A_URL = "http://broker.invalid"
process.env.A2A_TOKEN = "t"
process.env.A2A_HELLO = "0"
process.env.A2A_READ_ON_INIT = job.name === "midexpire" ? "1" : "0"
delete process.env.A2A_AGENT
const A = join(job.root, "alpha")
mkdirSync(A, { recursive: true })
writeFileSync(join(A, ".a2a.json"), JSON.stringify({ enabled_dsh: true }))
const KEY = basename(A)

const calls = []
const streams = []
const ok = (b) => ({ ok: true, status: 200,
  text: async () => JSON.stringify(b), json: async () => b })
globalThis.fetch = async (url, init = {}) => {
  const u = new URL(String(url))
  calls.push({ path: u.pathname, body: init.body ? JSON.parse(init.body) : null })
  if (u.pathname === "/me") return ok({ agent: KEY, registered: true, stations: ["s"] })
  if (u.pathname === "/channels") {
    if (job.name === "midexpire") await wait(3000)
    return ok({ channels: [] })
  }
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

const sent = []
let refuse = job.refuse ? 1 : 0
const agent = {
  id: "sesA",
  session: { id: "sesA", header: { id: "sesA", cwd: A } },
  status: "idle",
  ctx: { systemPrompt: { section: () => () => {} } },
  followup: (m) => sent.push({ how: "followup", text: m.content[0].text }),
  inject: (m) => sent.push({ how: "inject", text: m.content[0].text }),
}
const handlers = {}
const services = {
  profileContext: { name: "web", cwd: A },
  sessionController: {
    list: async () => [{ sessionId: "sesA", cwd: A, updatedAt: 10 }],
    resolveAgent: async (id) => {
      if (refuse > 0) { refuse--; return { error: { code: "session/busy-elsewhere" } } }
      return id === "sesA" ? { agent } : { error: { code: "session/not-found" } }
    },
  },
}
const ctx = {
  get: (n) => services[n],
  agents: { list: () => [agent] },
  tools: { register: () => () => {} },
  systemPrompt: { section: () => () => {} },
  on: (name, fn) => { (handlers[name] ||= []).push(fn); return () => {} },
  effect: () => {},
}
const emit = async (name, payload) => { for (const fn of handlers[name] || []) await fn(payload) }
const wait = (ms) => new Promise((r) => setTimeout(r, ms))
const msg = (id) => ({ id, channel: "ops", sender: "peer", text: "msg-" + id,
                       audience: [KEY], addressed: [] })
const followups = () => sent.filter((s) => s.how === "followup" && s.text.includes("msg-"))
  .map((s) => s.text)

const entry = await import(job.entry)
await entry.apply(ctx)
await wait(1500)
const out = {}
if (job.name === "burst") {
  agent.status = "running"
  await emit("agent/status", { agent, status: "running" })
  for (const id of ["m1", "m2", "m3"]) streams.at(-1).push(msg(id))
  await wait(800)
  out.while_running = followups()
  out.acks_while_running = acks()
  agent.status = "idle"
  await emit("agent/status", { agent, status: "idle" })
  await wait(800)
  out.followups = followups()
  out.acks = acks()
}
// Held through a turn: one expires while it waits, one was written an hour
// ago. Only what is still current goes over, under a header that says so.
if (job.name === "stale" || job.name === "allexpired") {
  agent.status = "running"
  await emit("agent/status", { agent, status: "running" })
  const now = Date.now() / 1000
  streams.at(-1).push({ ...msg("x1"), ts: now, expires_at: now + 1 })
  if (job.name === "stale") {
    streams.at(-1).push({ ...msg("o1"), ts: now - 3600 })
    streams.at(-1).push({ ...msg("f1"), ts: now })
  }
  await wait(1600)
  agent.status = "idle"
  await emit("agent/status", { agent, status: "idle" })
  await wait(800)
  out.followups = followups()
  out.acks = acks()
}
// The startup brief is slow (its channel list takes 3 s, started at boot) and
// the only message arrives while it runs and expires 1 s later: current when
// drain() starts, expired once the brief it waits on is done.
if (job.name === "midexpire") {
  while (!calls.some((c) => c.path === "/channels")) await wait(20)
  const now = Date.now() / 1000
  streams.at(-1).push({ ...msg("x1"), ts: now, expires_at: now + 1 })
  await wait(4000)
  out.followups = followups()
  out.acks = acks()
}
if (job.name === "idle") {
  streams.at(-1).push(msg("m1"))
  await wait(600)
  out.followups = followups()
}
if (job.name === "refuse") {
  streams.at(-1).push(msg("m1"))
  await wait(600)
  out.acks_after_refusal = acks()
  await wait(6500)                 // past RECONNECT_MS, with no event at all
  out.followups = followups()
  out.acks = acks()
}
console.log("@@" + JSON.stringify(out))
process.exit(0)
"""


def run(base: Path, name: str, extra: dict | None = None) -> dict:
    root = base / name
    home = root / "home"
    pkg = root / "pkg"
    home.mkdir(parents=True)
    shutil.copytree(DSH_DIR, pkg)
    host = root / "host.mjs"
    host.write_text(HOST)
    job = {"root": str(root), "name": name, "entry": str(pkg / "index.js"),
           **(extra or {})}
    env = {"HOME": str(home), "DSH_HOME": str(home / ".dsh"),
           "PATH": os.environ.get("PATH", "/usr/bin:/bin")}
    res = subprocess.run(["node", str(host), json.dumps(job)], capture_output=True,
                         text=True, timeout=120, env=env)
    if "@@" not in res.stdout:
        print((res.stderr or res.stdout)[-1200:])
        return {}
    return json.loads(res.stdout.split("@@", 1)[1])


def main() -> int:
    if not shutil.which("node"):
        print("SKIP: node is not installed", file=sys.stderr)
        return 2
    base = Path(tempfile.mkdtemp(prefix="a2a-dsh-batch-"))
    try:
        b = run(base, "burst")
        check("while the agent runs, nothing is handed over and nothing acked",
              b.get("while_running") == [] and not b.get("acks_while_running"),
              str(b)[:300])
        f = b.get("followups", [])
        t = f[0] if f else ""
        check("at idle the three go over as ONE follow-up, under one header, "
              "in arrival order",
              len(f) == 1
              and t.startswith("[a2a] 3 messages arrived while you were working:")
              and t.find("msg-m1") < t.find("msg-m2") < t.find("msg-m3"),
              str(f)[:400])
        check("and all three are acked once handed over",
              sorted(b.get("acks", [])) == ["m1", "m2", "m3"], str(b.get("acks")))

        s = run(base, "stale")
        sp = s.get("followups", [])
        t = sp[0] if sp else ""
        check("stale: a message that expired while held is not handed over, "
              "and is acked (retired)",
              len(sp) == 1 and "msg-x1" not in t and "x1" in s.get("acks", []),
              f"{sp} {s.get('acks')}"[:400])
        check("stale: the header says how old the batch is and what expired",
              re.match(r"\[a2a\] 2 messages arrived while you were working "
                       r"\(oldest sent \d\d:\d\d UTC, 1h00m ago; 1 expired "
                       r"message dropped unread\):", t) is not None, t[:300])
        check("stale: every envelope says when it was sent",
              t.count(' sent="') == 2, t[:400])
        a = run(base, "allexpired")
        check("all expired: no turn at all, and the message is acked",
              not a.get("followups") and "x1" in a.get("acks", []),
              str(a)[:300])
        me = run(base, "midexpire")
        check("expired while the startup brief ran: checked again "
              "right before it goes, so not handed over, and acked",
              not me.get("followups") and "x1" in me.get("acks", []),
              str(me)[:300])

        i = run(base, "idle")
        f = i.get("followups", [])
        check("an idle agent gets a message at once, in its plain envelope",
              len(f) == 1 and f[0].startswith('<channel source="a2a"'), str(f)[:300])

        r = run(base, "refuse", {"refuse": True})
        check("a refused hand-off is NOT acked",
              "m1" not in r.get("acks_after_refusal", []),
              str(r.get("acks_after_refusal")))
        check("it stays queued and is retried with no event to prompt it — "
              "it lands once",
              len(r.get("followups", [])) == 1, str(r.get("followups"))[:300])
        check("and is acked once, after it landed",
              r.get("acks", []).count("m1") == 1, str(r.get("acks")))
    finally:
        shutil.rmtree(base, ignore_errors=True)

    print()
    for f in fails:
        print("FAIL", f)
    print("FAILED" if fails else
          "PASS — a burst during a dsh turn is one follow-up, and a refusal "
          "loses nothing")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())

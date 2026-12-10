#!/usr/bin/env python3
"""Kilo: a burst is one turn, and a turn Kilo's reload cut short is resumed.

    python3 tests/test_kilocode_batching.py

  batching   messages that arrive while the session runs a turn are held and
             handed over as ONE message at the next idle, under one header,
             in arrival order, at most 20 at a time. Handed over one by one,
             each was a turn of its own and the last was answered long after.

  resume     Kilo disposes every plugin instance on a config or auth change and
             makes new ones in the same process. A turn running then ends
             "Aborted" ("Interrupted" in the TUI). If a2a started it, its
             message was already acked, so nothing brought it back and the
             session sat idle. Now the instance being disposed notes the open
             turn, and the next one in the same process nudges the session
             once. Kilo sends session.error and session.idle for the aborted
             turn BEFORE it unloads the plugin, so the resume case runs in
             that order; 0.7.0 took that idle for a normal end and noted
             nothing. A turn that ended at idle, or by the human's Esc (error
             and idle with no unload in the next 2 s), is not resumed, nor is
             an old note or another process's.

The REAL client in a Worker with KILO_PROCESS_ROLE=worker (Kilo's TUI server,
the only Kilo process that receives), a fake Kilo SDK client and a fake broker.

Needs node 22+. No broker, no database.
"""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
KILO = HERE.parent / "deploy" / "plugin" / "kilocode" / "a2a-kilocode.js"

fails: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {name}")
    if not ok:
        fails.append(f"{name}: {detail}")


SCENARIO = r"""
import { parentPort, workerData } from "node:worker_threads"
import { mkdirSync, writeFileSync, existsSync, readFileSync } from "node:fs"
import { join, basename } from "node:path"

const job = workerData
process.env.A2A_URL = "http://broker.invalid"
process.env.A2A_TOKEN = "t"
process.env.A2A_HELLO = "0"
process.env.A2A_READ_ON_INIT = "0"
delete process.env.A2A_AGENT
const HOME = process.env.HOME
const project = join(HOME, "proj")
mkdirSync(project, { recursive: true })
writeFileSync(join(project, ".a2a.json"), JSON.stringify({ enabled_kilocode: true }))
const KEY = basename(project)
const NOTE = join(process.env.XDG_DATA_HOME, "kilo", "a2a-interrupted.json")

// --- fake broker ------------------------------------------------------------
const calls = []
const streams = []
const ok = (b) => ({ ok: true, status: 200,
  text: async () => JSON.stringify(b), json: async () => b })
globalThis.fetch = async (url, init = {}) => {
  const u = new URL(String(url))
  calls.push({ method: init.method || "GET", path: u.pathname,
               body: init.body ? JSON.parse(init.body) : null })
  if (u.pathname === "/me") return ok({ agent: KEY, registered: true, stations: ["s"] })
  if (u.pathname === "/healthz") return ok({ ok: true, clients: "0" })
  if (u.pathname === "/channels") {
    if (job.name === "midexpire") await wait(2000)
    return ok({ channels: [] })
  }
  if (u.pathname === "/stream") {
    const queue = []
    let wake = null
    const s = { open: true, push: (m) => { queue.push(m); wake?.() } }
    streams.push(s)
    const signal = init.signal
    const enc = new TextEncoder()
    const read = () => new Promise((resolve, reject) => {
      const fail = () => { s.open = false; reject(Object.assign(new Error("aborted"), { name: "AbortError" })) }
      if (signal?.aborted) return fail()
      signal?.addEventListener("abort", fail, { once: true })
      // One line per read; a push while nobody reads just queues it.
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

// --- fake Kilo SDK client -----------------------------------------------------
const prompts = []
let status = {}
const logs = []
const client = {
  app: { log: async (a) => { logs.push(a?.body?.message || "") } },
  session: {
    list: async () => ({ data: [{ id: "ses_x", directory: project, time: { updated: 1 } }] }),
    status: async () => ({ data: status }),
    promptAsync: async (a) => {
      prompts.push({ id: a?.path?.id, text: a?.body?.parts?.[0]?.text || "" })
      return {}
    },
  },
}
const busy = () => { status = { ses_x: { type: "busy" } } }
const idle = async (hooks) => {
  status = {}
  await hooks.event({ event: { type: "session.idle", properties: { sessionID: "ses_x" } } })
  await wait(600)
}
const wait = (ms) => new Promise((r) => setTimeout(r, ms))
const msg = (id) => ({ id, channel: "ops", sender: "peer", text: "msg-" + id,
                       audience: [KEY], addressed: [] })
const PROC = { pid: process.pid, started: Date.now() - process.uptime() * 1000 }

const mod = await import(job.plugin)
const start = async () => {
  const h = await mod.default.server({ client, directory: project })
  await wait(1500)
  return h
}
const out = { name: job.name }
const texts = () => prompts.map((p) => p.text)

if (job.name === "burst") {
  const h = await start()
  busy()
  for (const id of ["m1", "m2", "m3"]) streams.at(-1).push(msg(id))
  await wait(800)
  out.while_busy = texts()
  out.acks_while_busy = acks()
  await idle(h)
  out.prompts = texts()
  out.acks = acks()
  out.status = JSON.parse(await h.tool.a2a_channel_status.execute({}))
}
if (job.name === "one") {
  const h = await start()
  busy()
  streams.at(-1).push(msg("m1"))
  await wait(600)
  await idle(h)
  out.prompts = texts()
}
if (job.name === "cap") {
  const h = await start()
  busy()
  for (let i = 0; i < 25; i++) streams.at(-1).push(msg("c" + i))
  await wait(1000)
  await idle(h)
  out.first = texts()
  await idle(h)
  out.prompts = texts()
  out.acks = acks()
}
// Held through a turn: one expires while it waits, one was written an hour
// ago. Only what is still current goes over, under a header that says so.
if (job.name === "stale" || job.name === "allexpired") {
  const h = await start()
  busy()
  const now = Date.now() / 1000
  streams.at(-1).push({ ...msg("x1"), ts: now, expires_at: now + 1 })
  if (job.name === "stale") {
    streams.at(-1).push({ ...msg("o1"), ts: now - 3600 })
    streams.at(-1).push({ ...msg("f1"), ts: now })
  }
  await wait(1600)
  await idle(h)
  out.prompts = texts()
  out.acks = acks()
}
// The startup brief is slow (its channel list takes 2 s) and the only message
// arrives while it runs and expires 1 s later: current when drain() starts,
// expired once the brief it waits on is done.
if (job.name === "midexpire") {
  process.env.A2A_READ_ON_INIT = "1"
  const h = await mod.default.server({ client, directory: project })
  while (!streams.length || !logs.some((l) => l.startsWith("startup brief")))
    await wait(20)
  const now = Date.now() / 1000
  streams.at(-1).push({ ...msg("x1"), ts: now, expires_at: now + 1 })
  await wait(4000)
  out.prompts = texts()
  out.acks = acks()
  h.dispose()
}
// Kilo's own order when it disposes mid-turn (its log, 2026-12-06): the turn
// is aborted, session.error and session.idle reach this instance, and only
// then is it unloaded, all within milliseconds. A human Esc is the same
// error and idle with no unload after them.
const abort = async (hooks) => {
  await hooks.event({ event: { type: "session.error", properties: {
    sessionID: "ses_x", error: { name: "MessageAbortedError" } } } })
  status = {}
  await hooks.event({ event: { type: "session.idle", properties: { sessionID: "ses_x" } } })
}
if (job.name === "resume") {
  const h = await start()
  streams.at(-1).push(msg("m1"))           // idle: straight in, a turn of ours
  await wait(600)
  busy()                                   // that turn is running...
  await abort(h)                           // ...when Kilo aborts it
  h.dispose()                              // ...and disposes us
  out.note_written = existsSync(NOTE)
  out.note = out.note_written ? JSON.parse(readFileSync(NOTE, "utf8")) : null
  status = {}                              // the abort leaves the session idle
  const before = prompts.length
  const h2 = await start()                 // the new instance, same process
  await wait(500)
  out.after = prompts.slice(before).map((p) => ({ id: p.id, text: p.text }))
  out.note_left = existsSync(NOTE)
  out.status = JSON.parse(await h2.tool.a2a_channel_status.execute({}))
  h2.dispose()
}
if (job.name === "finished") {
  const h = await start()
  streams.at(-1).push(msg("m1"))
  await wait(600)
  await idle(h)                            // the turn ended (or the human's Esc)
  h.dispose()
  out.note_written = existsSync(NOTE)
  const before = prompts.length
  const h2 = await start()
  out.after = prompts.slice(before).map((p) => p.text)
  h2.dispose()
}
if (job.name === "esc") {
  const h = await start()
  streams.at(-1).push(msg("m1"))
  await wait(600)
  busy()
  await abort(h)                           // the human pressed Esc
  await wait(2500)                         // no unload follows
  h.dispose()                              // a later, unrelated reload
  out.note_written = existsSync(NOTE)
  const before = prompts.length
  const h2 = await start()
  out.after = prompts.slice(before).map((p) => p.text)
  h2.dispose()
}
if (job.name === "old" || job.name === "other" || job.name === "foreign") {
  mkdirSync(join(process.env.XDG_DATA_HOME, "kilo"), { recursive: true })
  const rec = { session: "ses_x", ids: ["m1"], at: Date.now(), proc: PROC }
  if (job.name === "old") rec.at = Date.now() - 120_000
  if (job.name === "other") rec.proc = { pid: 1, started: 1 }
  if (job.name === "foreign") rec.session = "ses_elsewhere"
  writeFileSync(NOTE, JSON.stringify({ [KEY]: rec }))
  const h = await start()
  out.after = texts()
  out.note_left = existsSync(NOTE)
  h.dispose()
}
parentPort.postMessage(out)
process.exit(0)
"""

DRIVER = r"""
import { Worker } from "node:worker_threads"
const jobs = JSON.parse(process.argv[2])
const out = {}
for (const job of jobs) {
  out[job.name] = await new Promise((resolve) => {
    const w = new Worker(job.script, { workerData: job, env: job.env })
    w.once("message", resolve)
    w.once("error", (e) => resolve({ error: String(e) }))
    w.once("exit", (c) => resolve({ error: `exited ${c} without reporting` }))
  })
}
console.log("@@" + JSON.stringify(out))
process.exit(0)
"""


def main() -> int:
    if not shutil.which("node"):
        print("SKIP: node is not installed", file=sys.stderr)
        return 2
    base = Path(tempfile.mkdtemp(prefix="a2a-kilo-batch-"))
    try:
        scenario = base / "scenario.mjs"
        scenario.write_text(SCENARIO)
        driver = base / "driver.mjs"
        driver.write_text(DRIVER)
        jobs = []
        for name in ("burst", "one", "cap", "resume", "esc", "finished",
                     "old", "other", "foreign", "stale", "allexpired",
                     "midexpire"):
            home = base / name
            home.mkdir()
            jobs.append({"name": name, "script": str(scenario),
                         "plugin": str(KILO), "env": {
                             "HOME": str(home),
                             "XDG_DATA_HOME": str(home / ".local" / "share"),
                             "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                             "KILO_PROCESS_ROLE": "worker"}})
        res = subprocess.run(["node", str(driver), json.dumps(jobs)],
                             capture_output=True, text=True, timeout=240)
        if "@@" not in res.stdout:
            print(res.stderr[-1500:] or res.stdout[-1500:])
            check("the scenarios ran", False, "no output")
            return 1
        r = json.loads(res.stdout.split("@@", 1)[1])
        for name, o in r.items():
            if o.get("error"):
                check(f"{name}: ran", False, o["error"])

        # --- batching --------------------------------------------------------
        b = r.get("burst", {})
        msgs = [t for t in b.get("prompts", []) if "msg-" in t]
        check("burst: nothing goes in while the session runs a turn",
              not any("msg-" in t for t in b.get("while_busy", []))
              and not b.get("acks_while_busy"), str(b.get("while_busy"))[:300])
        check("burst: at idle the three go over as ONE prompt",
              len(msgs) == 1, str(b.get("prompts"))[:400])
        t = msgs[0] if msgs else ""
        check("burst: under one header, in arrival order, each in its envelope",
              t.startswith("[a2a] 3 messages arrived while you were working:")
              and t.find("msg-m1") < t.find("msg-m2") < t.find("msg-m3")
              and t.count('<channel source="a2a"') == 3, t[:300])
        check("burst: all three acked once handed over",
              sorted(b.get("acks", [])) == ["m1", "m2", "m3"], str(b.get("acks")))
        push = (b.get("status") or {}).get("push", {})
        check("burst: the doctor reports held and last_resume",
              push.get("held") == 0 and "last_resume" in push, str(push)[:300])

        one = [t for t in r.get("one", {}).get("prompts", []) if "msg-" in t]
        check("one held message is exactly its envelope, with no header",
              len(one) == 1 and one[0].startswith('<channel source="a2a"')
              and "messages arrived" not in one[0], str(one)[:300])

        c = r.get("cap", {})
        first = [t for t in c.get("first", []) if "msg-" in t]
        allp = [t for t in c.get("prompts", []) if "msg-" in t]
        check("cap: 25 held, the first hand-off carries 20",
              len(first) == 1 and first[0].startswith("[a2a] 20 messages"),
              str(first)[:200])
        check("cap: the other 5 go at the next idle",
              len(allp) == 2 and allp[1].startswith("[a2a] 5 messages")
              and "msg-c24" in allp[1], str(allp)[-300:])
        check("cap: all 25 acked, none twice",
              sorted(c.get("acks", [])) == sorted(f"c{i}" for i in range(25)),
              str(c.get("acks")))

        # --- stale and expired ------------------------------------------------
        s = r.get("stale", {})
        sp = [t for t in s.get("prompts", []) if "msg-" in t]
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
        a = r.get("allexpired", {})
        check("all expired: no turn at all, and the message is acked",
              not any("msg-" in p for p in a.get("prompts", []))
              and "x1" in a.get("acks", []), str(a)[:300])
        me = r.get("midexpire", {})
        check("expired while the startup brief ran: checked again "
              "right before it goes, so not handed over, and acked",
              not any("msg-x1" in p for p in me.get("prompts", []))
              and "x1" in me.get("acks", []), str(me)[:300])

        # --- resume ----------------------------------------------------------
        rs = r.get("resume", {})
        note = (rs.get("note") or {})
        rec = next(iter(note.values()), {}) if note else {}
        check("resume: disposed in a turn of ours, the note is written",
              rs.get("note_written") and rec.get("session") == "ses_x"
              and rec.get("ids") == ["m1"], str(note)[:300])
        after = rs.get("after", [])
        check("resume: the next instance nudges that session once",
              len([a for a in after if "interrupted when Kilo reloaded" in a["text"]]) == 1
              and all(a["id"] == "ses_x" for a in after), str(after)[:300])
        check("resume: and the note is gone", rs.get("note_left") is False,
              str(rs.get("note_left")))
        lr = ((rs.get("status") or {}).get("push") or {}).get("last_resume") or {}
        check("resume: the doctor shows it",
              lr.get("session") == "ses_x" and lr.get("messages") == 1, str(lr))

        e = r.get("esc", {})
        check("esc: error and idle with no unload after them leave no note",
              e.get("note_written") is False, str(e)[:200])
        check("esc: and no nudge",
              not any("interrupted" in t for t in e.get("after", [])),
              str(e.get("after"))[:200])

        f = r.get("finished", {})
        check("a turn that ended at idle leaves no note",
              f.get("note_written") is False, str(f)[:200])
        check("and no nudge",
              not any("interrupted" in t for t in f.get("after", [])),
              str(f.get("after"))[:200])
        for name, why in (("old", "a note older than a minute"),
                          ("other", "another process's note"),
                          ("foreign", "a session that is not a root of this project")):
            o = r.get(name, {})
            check(f"{why}: no nudge",
                  not any("interrupted" in t for t in o.get("after", [])),
                  str(o.get("after"))[:200])
            check(f"{why}: and the note is cleared", o.get("note_left") is False,
                  str(o)[:200])
    finally:
        shutil.rmtree(base, ignore_errors=True)

    print()
    for f in fails:
        print("FAIL", f)
    print("FAILED" if fails else
          "PASS — a burst is one Kilo turn, and a turn cut short by a reload "
          "is carried on")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())

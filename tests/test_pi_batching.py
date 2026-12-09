#!/usr/bin/env python3
"""Messages that arrive while Pi works go over TOGETHER when it stops.

    python3 tests/test_pi_batching.py

Each a2a message used to be handed to Pi as its own follow-up. Pi's
`followUpMode` defaults to "one-at-a-time", so a burst that arrived during a
run became one turn per message afterwards, and the last was answered long
after it came. The client now holds what arrives while Pi is busy and hands it
over as ONE message when the run settles.

The REAL extension (`deploy/plugin/pi/index.ts`, run by node's type stripping)
against a fake Pi that keeps Pi's own rules: `ctx.isIdle()` is false while a
run is active, `agent_settled` is the final idle, and sendMessage while running
queues a follow-up. The broker is faked in the same process, so the test pushes
stream lines whenever the scenario says and sees every ack.

Needs node 22+. No broker, no database.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
PI = HERE.parent / "deploy" / "plugin" / "pi" / "index.ts"

fails: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {name}")
    if not ok:
        fails.append(f"{name}: {detail}")


HARNESS = r'''
import http from "node:http"

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

const events = {}
const turns = []          // one entry per turn STARTED
const queued = []         // handed over while a run was active
const context = []        // appended with no turn
const acks = []           // every id the client acked, in order
let running = false

const ctx = { isIdle: () => !running }
const emit = async (name, ev) => {
  for (const h of events[name] || []) await h(ev || { type: name }, ctx)
}
// A run the human started: Pi marks itself busy and says so.
const humanRun = async () => { running = true; await emit("agent_start") }
// The run ends and nothing is left to continue: Pi's final idle.
const settle = async () => { running = false; await emit("agent_settled") }

const pi = {
  on: (e, h) => { (events[e] ||= []).push(h) },
  registerTool: () => {},
  ui: { notify: () => {} },
  sendUserMessage: () => { throw new Error("not used") },
  sendMessage: (msg, opts) => {
    const text = String(msg.content)
    if (running) { queued.push(text); return }
    if (opts && opts.triggerTurn) {
      running = true
      turns.push(text)
      void emit("agent_start")
      return
    }
    context.push(text)
  },
}

let stream = null
const line = (id, text) => JSON.stringify(
  { id, channel: "ops", sender: "peer", text }) + "\n"
const push = (...ids) => { for (const id of ids) stream.write(line(id, "msg-" + id)) }
// A line with extra fields (ts, expires_at), epoch seconds as the broker sends.
const pushMsg = (id, extra) => stream.write(JSON.stringify(
  { id, channel: "ops", sender: "peer", text: "msg-" + id, ...extra }) + "\n")
const nowS = () => Date.now() / 1000

const server = http.createServer((req, res) => {
  if (req.url.startsWith("/stream")) {
    res.writeHead(200, { "Content-Type": "text/plain" })
    stream = res
    return
  }
  let body = ""
  req.on("data", (c) => { body += c })
  req.on("end", () => {
    if (req.url.startsWith("/ack")) {
      try { acks.push(...(JSON.parse(body).ids || [])) } catch {}
    }
    const out = req.url.startsWith("/channels")
      ? { channels: [] }
      : { agent: "probe", registered: true, stations: ["s"], ok: true }
    res.writeHead(200, { "Content-Type": "application/json" })
    res.end(JSON.stringify(out))
  })
})
await new Promise((r) => server.listen(0, "127.0.0.1", r))
process.env.A2A_URL = `http://127.0.0.1:${server.address().port}`

const mod = await import("./index.ts")
mod.default(pi)
await emit("session_start")
for (let i = 0; i < 50 && !stream; i++) await sleep(50)
await sleep(200)

const snap = () => JSON.parse(JSON.stringify({ turns, queued, acks }))
const marks = {}

SCENARIO

console.log("@@" + JSON.stringify({ turns, queued, context, acks, marks }))
process.exit(0)
'''


def run(tmp: Path, name: str, scenario: str) -> dict:
    work = tmp / name
    (work / "node_modules" / "typebox").mkdir(parents=True, exist_ok=True)
    (work / "node_modules" / "typebox" / "package.json").write_text(
        json.dumps({"name": "typebox", "version": "0.0.0", "type": "module",
                    "main": "index.js"}))
    (work / "node_modules" / "typebox" / "index.js").write_text(
        "export const Type = new Proxy({}, "
        "{ get: () => (...a) => ({ a }) });\n")
    shutil.copy(PI, work / "index.ts")
    (work / ".a2a.json").write_text('{"enabled_pi": true}')
    (work / "run.mjs").write_text(HARNESS.replace("SCENARIO", scenario))
    env = dict(os.environ, A2A_TOKEN="tok", A2A_AGENT="probe",
               A2A_HELLO="0", A2A_READ_ON_INIT="0", HOME=str(work))
    proc = subprocess.run(["node", "run.mjs"], cwd=work, env=env,
                          capture_output=True, text=True, timeout=90)
    out = next((l for l in proc.stdout.splitlines() if l.startswith("@@")), "")
    if not out:
        print(proc.stdout[-400:])
        print(proc.stderr[-800:])
        return {}
    return json.loads(out[2:])


def main() -> int:
    if not shutil.which("node"):
        print("SKIP: node is not installed", file=sys.stderr)
        return 2
    tmp = Path(tempfile.mkdtemp(prefix="a2a-pi-batch-"))

    # --- a burst during a run: one hand-off when it settles -----------------
    out = run(tmp, "burst", """
      await humanRun()
      push("m1", "m2", "m3")
      await sleep(400)
      marks.during = snap()
      await settle()
      await sleep(400)
    """)
    during = out.get("marks", {}).get("during", {})
    check("while Pi works, nothing is handed over and nothing is acked",
          during.get("turns") == [] and during.get("queued") == []
          and not set(during.get("acks", [])) & {"m1", "m2", "m3"},
          str(during)[:300])
    turns = out.get("turns", [])
    check("when the run settles, the three go over as ONE turn",
          len(turns) == 1 and out.get("queued") == [], str(out)[:400])
    t = turns[0] if turns else ""
    check("under one header, in arrival order",
          t.startswith("[a2a] 3 messages arrived while you were working:")
          and t.find("msg-m1") < t.find("msg-m2") < t.find("msg-m3"),
          t[:300])
    check("each in its usual envelope",
          t.count('<channel source="a2a"') == 3, t[:300])
    check("and all three are acked once handed over",
          {"m1", "m2", "m3"} <= set(out.get("acks", [])),
          str(out.get("acks")))

    # --- one message during a run: today's envelope, no header -------------
    out = run(tmp, "one", """
      await humanRun()
      push("m1")
      await sleep(300)
      await settle()
      await sleep(300)
    """)
    turns = out.get("turns", [])
    check("a single held message is exactly its envelope, with no header",
          len(turns) == 1 and turns[0].startswith('<channel source="a2a"')
          and "messages arrived" not in turns[0], str(turns)[:300])

    # --- idle: straight in --------------------------------------------------
    out = run(tmp, "idle", """
      push("m1")
      await sleep(300)
    """)
    turns = out.get("turns", [])
    check("a message to an idle Pi starts its turn at once",
          len(turns) == 1 and "msg-m1" in turns[0], str(out)[:300])
    check("and is acked", "m1" in out.get("acks", []), str(out.get("acks")))

    # --- the cap: 20 per hand-off, the rest at the next settle -------------
    ids = ", ".join(f'"c{i}"' for i in range(25))
    out = run(tmp, "cap", f"""
      await humanRun()
      push({ids})
      await sleep(500)
      await settle()
      await sleep(300)
      marks.first = snap()
      await settle()
      await sleep(300)
    """)
    first = out.get("marks", {}).get("first", {}).get("turns", [])
    turns = out.get("turns", [])
    check("25 held: the first hand-off carries 20",
          len(first) == 1 and first[0].startswith("[a2a] 20 messages"),
          str(first)[:200])
    check("and the other 5 go over when that turn settles",
          len(turns) == 2 and turns[1].startswith("[a2a] 5 messages")
          and "msg-c24" in turns[1], str(turns)[-300:])
    check("all 25 acked, none twice",
          sorted(out.get("acks", [])) == sorted(f"c{i}" for i in range(25)),
          str(out.get("acks")))

    # --- a quit while holding: left on the broker ---------------------------
    out = run(tmp, "shutdown", """
      await humanRun()
      push("m1", "m2")
      await sleep(300)
      await emit("session_shutdown", { type: "session_shutdown", reason: "quit" })
      await sleep(300)
    """)
    check("held messages are NOT acked when Pi quits, so the broker replays "
          "them to the next session",
          not {"m1", "m2"} & set(out.get("acks", []))
          and out.get("turns") == [], str(out)[:300])

    # --- a settle this instance missed: the safety net ----------------------
    out = run(tmp, "missed", """
      await humanRun()
      push("m1", "m2")
      await sleep(300)
      running = false          // idle, but agent_settled never reached us
      await sleep(6500)
    """)
    turns = out.get("turns", [])
    check("an idle Pi whose settle was missed still gets the held messages, "
          "together, within seconds",
          len(turns) == 1 and turns[0].startswith("[a2a] 2 messages"),
          str(out)[:300])

    # --- held past its deadline: dropped unread, acked, said so -------------
    out = run(tmp, "expired", """
      await humanRun()
      pushMsg("e1", { ts: nowS(), expires_at: nowS() + 1 })
      pushMsg("f1", { ts: nowS() })
      pushMsg("f2", { ts: nowS() })
      await sleep(1600)
      await settle()
      await sleep(400)
    """)
    turns = out.get("turns", [])
    t = turns[0] if turns else ""
    check("a message that expired while held is not handed over",
          len(turns) == 1 and "msg-e1" not in t and "msg-f1" in t
          and "msg-f2" in t, str(out)[:400])
    check("the header says it was dropped",
          t.startswith("[a2a] 2 messages arrived while you were working "
                       "(1 expired message dropped unread):"), t[:200])
    check("and the expired one is acked, so the broker retires it",
          {"e1", "f1", "f2"} <= set(out.get("acks", [])),
          str(out.get("acks")))

    out = run(tmp, "all-expired", """
      await humanRun()
      pushMsg("e1", { ts: nowS(), expires_at: nowS() + 1 })
      await sleep(1600)
      await settle()
      await sleep(400)
    """)
    check("when everything held expired, no turn starts — but it is acked",
          out.get("turns") == [] and "e1" in out.get("acks", []),
          str(out)[:300])

    # --- an old batch says how old --------------------------------------------
    out = run(tmp, "old", """
      await humanRun()
      pushMsg("o1", { ts: nowS() - 7500 })
      pushMsg("o2", { ts: nowS() - 60 })
      await sleep(300)
      await settle()
      await sleep(400)
    """)
    turns = out.get("turns", [])
    t = turns[0] if turns else ""
    import re
    check("an old batch says when its oldest was sent and how long ago",
          re.match(r"\[a2a\] 2 messages arrived while you were working "
                   r"\(oldest sent \d\d:\d\d UTC, 2h05m ago\):", t) is not None,
          t[:200])
    check("every envelope carries when it was sent",
          t.count(' sent="') == 2 and re.search(
              r'sent="\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z"', t) is not None,
          t[:400])

    print()
    for f in fails:
        print("FAIL", f)
    print("FAILED" if fails else
          "PASS — a burst during a run is one turn when Pi stops")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())

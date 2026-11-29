#!/usr/bin/env python3
"""Claude Code's project switch: `enabled_claudecode` in <project>/.a2a.json.

    python3 tests/test_claudecode_switch.py

Unlike the other clients, a missing key means ON: Claude Code runs this client
only where the user enabled the plugin and launched with channels, which is
the opt-in. So a start that finds the key missing WRITES it as true (merged,
the other keys kept), and false turns a2a off for that project only:

  off       no stream, no greeting, no checks, no brief at the handshake —
            not one request to the broker while the session sits there
  the tool  enable_a2a_here switches either way, live; turning on hands the
            brief over in its reply; turning off closes the stream, and a
            line read after that is neither pushed nor acked, so the broker's
            replay delivers it once the project is on again
  sign-up   a propose_me the broker takes turns it on
  careful   a file that is not JSON is never overwritten; a folder that
            cannot be written, or a key that is not a boolean, leaves a2a on;
            with no broker configured nothing is written; fix=true changes
            neither the file nor the switch

Runs the real a2a-channel.py over stdio, in temp project folders, against the
fake broker of test_project_gate.py.
"""
import json
import os
import queue
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from test_project_gate import FakeBroker  # noqa: E402

CHANNEL = (HERE.parent / "deploy" / "plugin" / "a2a" / "server"
           / "a2a-channel.py")
KEY = "enabled_claudecode"
AGENT = "sw-agent"

fails: list[str] = []
TMP: list[Path] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {name}")
    if not ok:
        fails.append(f"{name}: {detail}")


class Client:
    """The real client as a process, with its stdout read on a thread."""

    def __init__(self, fb: FakeBroker | None, contents=None, raw=None,
                 token="t", readonly=False):
        self.proj = Path(tempfile.mkdtemp(prefix="a2a-ccsw-")).resolve()
        TMP.append(self.proj)
        self.file = self.proj / ".a2a.json"
        if raw is not None:
            self.file.write_text(raw)
        elif contents is not None:
            self.file.write_text(json.dumps(contents))
        store = self.proj / "store"
        store.mkdir()
        if readonly:
            self.proj.chmod(0o500)
        env = dict(os.environ, A2A_URL=fb.url if fb else "",
                   A2A_TOKEN=token, A2A_AGENT=AGENT, A2A_HELLO="1",
                   A2A_READ_ON_INIT="0", A2A_IDENTITY_STORE=str(store),
                   A2A_AGENT_DIR=str(self.proj),
                   A2A_LOG_FILE=str(store / "c.log"), A2A_STREAM_TIMEOUT="5",
                   PYTHONDONTWRITEBYTECODE="1")
        env.pop("A2A_CLIENT_VERSION", None)
        env.pop("A2A_CATCHUP", None)
        self.p = subprocess.Popen(
            [sys.executable, "-B", str(CHANNEL)], env=env, text=True,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, bufsize=1)
        self.out: queue.Queue = queue.Queue()
        self.seen: list[dict] = []
        threading.Thread(target=self._read, daemon=True).start()
        self.n = 100
        self.init = self.call_raw("initialize",
                                  {"protocolVersion": "2024-11-05"})
        self.say({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def _read(self):
        for line in self.p.stdout:
            if line.strip():
                self.out.put(json.loads(line))

    def say(self, obj):
        self.p.stdin.write(json.dumps(obj) + "\n")
        self.p.stdin.flush()

    def _drain(self, timeout=0.0):
        end = time.time() + timeout
        while True:
            left = end - time.time()
            try:
                self.seen.append(self.out.get(timeout=max(left, 0.01)))
            except queue.Empty:
                if time.time() >= end:
                    return

    def call_raw(self, method, params):
        self.n += 1
        mid = self.n
        self.say({"jsonrpc": "2.0", "id": mid, "method": method,
                  "params": params})
        end = time.time() + 15
        while time.time() < end:
            self._drain(0.1)
            for m in self.seen:
                if m.get("id") == mid:
                    return m.get("result") or {}
        return {}

    def tool(self, name, args=None) -> tuple[bool, dict]:
        r = self.call_raw("tools/call", {"name": name,
                                         "arguments": args or {}})
        text = (r.get("content") or [{}])[0].get("text") or "{}"
        try:
            body = json.loads(text)
        except ValueError:
            body = {"text": text}
        return not r.get("isError"), body

    def notes(self) -> list[str]:
        self._drain(0)
        return [m["params"]["content"] for m in self.seen
                if m.get("method") == "notifications/claude/channel"]

    def wait(self, pred, timeout=8.0) -> bool:
        end = time.time() + timeout
        while time.time() < end:
            if pred():
                return True
            self._drain(0.1)
        return pred()

    def doctor(self, fix=False) -> dict:
        return self.tool("a2a_channel_status", {"fix": fix})[1]

    def switch(self) -> dict:
        return next((c for c in self.doctor().get("checks") or []
                     if c.get("check") == "switch"), {})

    def close(self):
        try:
            self.p.stdin.close()
            self.p.wait(timeout=10)
        except Exception:
            self.p.kill()
        if self.proj.stat().st_mode & 0o200 == 0:
            self.proj.chmod(0o700)


def msg(i: str) -> dict:
    return {"id": i, "text": f"hello {i}", "channel": "dm", "sender": "peer",
            "kind": "dm", "audience": [AGENT], "addressed": [AGENT]}


def main() -> int:
    # --- 1. no file: written as true, and a2a runs ---------------------------
    fb = FakeBroker()
    c = Client(fb)
    check("1. no file: created as {enabled_claudecode: true}",
          c.wait(lambda: c.file.exists())
          and json.loads(c.file.read_text()) == {KEY: True},
          c.file.read_text() if c.file.exists() else "missing")
    check("1. and a2a runs: the greeting is sent and the stream opens",
          c.wait(lambda: fb.streams >= 1
                 and any("channel online" in n for n in c.notes())),
          f"streams={fb.streams} notes={c.notes()}")
    check("1. the brief is at the handshake",
          "You are a2a agent" in (c.init.get("instructions") or ""))
    check("1. the tool is listed",
          any(t.get("name") == "enable_a2a_here"
              for t in c.call_raw("tools/list", {}).get("tools") or []))
    sw = c.switch()
    check("1. the doctor's switch is true and names the file",
          sw.get("ok") is True and str(c.file) in (sw.get("detail") or ""),
          str(sw))
    c.close()
    fb.close()

    # --- 2. other keys are kept -----------------------------------------------
    fb = FakeBroker()
    other = {"enabled_codex": False, "read_on_init": True, "catchup": 3}
    c = Client(fb, contents=other)
    check("2. a file with other keys keeps them, and gains the key",
          c.wait(lambda: json.loads(c.file.read_text()).get(KEY) is True)
          and json.loads(c.file.read_text()) == dict(other, **{KEY: True}),
          c.file.read_text())
    c.close()
    fb.close()

    # --- 3. false: off, and silent --------------------------------------------
    fb = FakeBroker()
    c = Client(fb, contents={KEY: False})
    c._drain(2.0)
    check("3. off: not one request reached the broker while it sat there",
          fb.calls == [], str(fb.calls))
    check("3. off: no greeting, no notice of any kind", c.notes() == [],
          str(c.notes()))
    brief = c.init.get("instructions") or ""
    check("3. off: the handshake carries the one-line note, not the brief",
          "a2a is off in this project" in brief
          and "You are a2a agent" not in brief, brief[:120])
    check("3. off: the file is left as it was",
          json.loads(c.file.read_text()) == {KEY: False}, c.file.read_text())
    doc = c.doctor()
    sw = next(x for x in doc["checks"] if x["check"] == "switch")
    check("3. off: the doctor's switch is false, for the human, and it is "
          "the next step",
          sw["ok"] is False and sw["who"] == "human"
          and "enable_a2a_here(enabled=true)" in sw["do"]
          and doc["next_step"] == sw["do"], str(sw))
    skipped = {x["check"]: x for x in doc["checks"]
               if x["check"] in ("push_host", "stream")}
    check("3. off: push_host and stream are skipped, not failing",
          all(x["ok"] is None for x in skipped.values())
          and len(skipped) == 2, str(skipped))
    check("3. off: the doctor's call opened no stream", fb.streams == 0,
          str(fb.streams))

    # --- 4. the tool turns it on, live ----------------------------------------
    ok, out = c.tool("enable_a2a_here", {"enabled": True})
    check("4. enable_a2a_here(true): written, and the reply carries the brief",
          ok and out.get("enabled") is True
          and "You are a2a agent" in (out.get("instructions") or "")
          and json.loads(c.file.read_text()) == {KEY: True}, str(out)[:200])
    check("4. and the stream opens and greets, with no restart",
          c.wait(lambda: fb.streams >= 1
                 and any("channel online" in n for n in c.notes())),
          f"streams={fb.streams}")
    fb.live.put(msg("m1"))
    check("4. a message is pushed and acked",
          c.wait(lambda: any("hello m1" in n for n in c.notes())
                 and "m1" in fb.acked), f"{c.notes()} acked={fb.acked}")

    # --- 5. the tool turns it off, live ---------------------------------------
    fb.quiet.set()                 # no keepalives: the next line is ours
    ok, out = c.tool("enable_a2a_here", {"enabled": False})
    check("5. enable_a2a_here(false): written",
          ok and out.get("enabled") is False
          and json.loads(c.file.read_text()) == {KEY: False}, str(out))
    streams = fb.streams
    fb.live.put(msg("m2"))
    c._drain(2.0)
    check("5. a line read after off is neither pushed nor acked",
          not any("hello m2" in n for n in c.notes())
          and "m2" not in fb.acked, f"{c.notes()} acked={fb.acked}")
    check("5. and no new stream is opened while off",
          fb.streams == streams, f"{fb.streams} vs {streams}")
    fb.quiet.clear()
    ok, out = c.tool("enable_a2a_here", {"enabled": True})
    check("5. on again: the broker's replay delivers what waited, and it is "
          "acked", c.wait(lambda: any("hello m2" in n for n in c.notes())
                          and "m2" in fb.acked), f"acked={fb.acked}")
    check("5. on again: the session already has the brief (the tool gave "
          "it in 4), so it is not handed over twice",
          ok and "instructions" not in out, str(out)[:200])
    greetings = sum("channel online" in n for n in c.notes())
    check("5. the greeting is said once per process, not per switch",
          greetings == 1, str(greetings))
    c.close()
    fb.close()

    # --- 6. a file that is not JSON -------------------------------------------
    fb = FakeBroker()
    raw = '{"enabled_codex": true,  oops'
    c = Client(fb, raw=raw)
    check("6. not JSON: a2a runs (on)", c.wait(lambda: fb.streams >= 1),
          str(fb.streams))
    check("6. and the file is left byte for byte", c.file.read_text() == raw,
          c.file.read_text())
    sw = c.switch()
    check("6. the doctor says why",
          sw.get("ok") is True and "not valid JSON" in (sw.get("detail") or ""),
          str(sw))
    ok, out = c.tool("enable_a2a_here", {"enabled": False})
    check("6. and the tool refuses to overwrite it",
          not ok and c.file.read_text() == raw, str(out))
    c.close()
    fb.close()

    # --- 7. no broker configured ----------------------------------------------
    c = Client(None)
    c._drain(1.0)
    check("7. no broker url: nothing is written", not c.file.exists())
    c.close()
    fb = FakeBroker()
    c = Client(fb, token="")
    c._drain(1.0)
    check("7. no token: nothing is written", not c.file.exists())
    c.close()
    fb.close()

    # --- 8. signing up turns it on --------------------------------------------
    fb = FakeBroker()
    c = Client(fb, contents={KEY: False})
    ok, out = c.tool("propose_me", {"note": "test"})
    check("8. off, then a propose_me the broker takes: on, and says so",
          ok and out.get("enabled") is True
          and json.loads(c.file.read_text()) == {KEY: True}, str(out)[:200])
    check("8. and the stream opens", c.wait(lambda: fb.streams >= 1),
          str(fb.streams))
    c.close()
    fb.close()
    fb = FakeBroker()
    fb.refuse.add("/me/proposals")
    c = Client(fb, contents={KEY: False})
    ok, out = c.tool("propose_me", {"note": "test"})
    check("8. a refused propose_me changes nothing",
          not ok and json.loads(c.file.read_text()) == {KEY: False},
          str(out))
    c.close()
    fb.close()

    # --- 9. fix=true is not a switch ------------------------------------------
    fb = FakeBroker()
    c = Client(fb)
    c.wait(lambda: fb.streams >= 1)
    before = c.file.read_bytes()
    c.doctor(fix=True)
    check("9. fix=true on a healthy client: the file and the switch unchanged",
          c.file.read_bytes() == before and c.switch().get("ok") is True)
    c.close()
    fb.close()
    fb = FakeBroker()
    c = Client(fb, contents={KEY: False})
    c.doctor(fix=True)
    c._drain(1.0)
    check("9. fix=true while off turns nothing on",
          json.loads(c.file.read_text()) == {KEY: False}
          and fb.streams == 0 and c.switch().get("ok") is False)
    c.close()
    fb.close()

    # --- 10. careful cases ----------------------------------------------------
    fb = FakeBroker()
    c = Client(fb, contents={KEY: "yes"})
    check("10. a key that is not a boolean: on, and left alone",
          c.wait(lambda: fb.streams >= 1)
          and json.loads(c.file.read_text()) == {KEY: "yes"}
          and "not true or false" in (c.switch().get("detail") or ""))
    c.close()
    fb.close()
    if os.geteuid() != 0:          # root writes anywhere
        fb = FakeBroker()
        c = Client(fb, readonly=True)
        check("10. a folder that cannot be written: on, and the doctor says "
              "so", c.wait(lambda: fb.streams >= 1) and not c.file.exists()
              and "could not write" in (c.switch().get("detail") or ""))
        c.close()
        fb.close()

    for d in TMP:
        shutil.rmtree(d, ignore_errors=True)
    print()
    for f in fails:
        print("FAIL", f)
    print("FAILED" if fails else
          "PASS — Claude Code's project switch: on by default, off when set")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())

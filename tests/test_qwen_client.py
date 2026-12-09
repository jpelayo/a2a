#!/usr/bin/env python3
"""The Qwen Code client, without Qwen and without a database.

    python3 tests/test_qwen_client.py

Runs the REAL MCP server as qwen does — its child, started in the project —
against a fake broker and a fake Qwen session: a registry record named after
this test's pid (the client's parent, as qwen is) and a UNIX-socket inbox that
checks the auth line and the frame as Qwen's protocol defines them
(cross-session-protocol.md) and answers with delivery_status receipts to the
client's own inbox.

  the ack rule    a message is acked only on `delivered` (or `denied`); held,
                  dropped, misaddressed or unanswered messages stay unacked;
  the receipts    dropped -> sent again later, folded with the rest;
                  misaddressed -> sent again at once, to the record re-read;
                  no receipt -> the SAME msgId sent again; refused -> nothing
                  more is sent; a receipt that does not present the client's
                  own token is ignored;
  gathering       a burst becomes one frame, one turn;
  no empty turns  Qwen re-runs a cancelled peer turn without limit, so a
                  session's start sends none, frames carry no brief (it is
                  the MCP instructions, or enable_a2a_here's reply), a taken
                  id rides on the next tool result, and the opt-in catch-up
                  goes once per Qwen session id, never on an MCP restart;
  the brake       over BRAKE_N turns a window, messages wait unacked and go
                  as one merged frame;
  the log         every frame sent and every receipt;
  the input file  a qwen watching dualOutput.inputFile (set before it
                  started) gets each batch as one submit line there — a user
                  message, which Esc cancels for good — acked once written,
                  the file emptied when idle; set later, the inbox, and the
                  doctor says to restart;
  the token       the session's own (child) when its socket is the record's,
                  else the controller grant, else the published token
                  (held, and the doctor says so);
  send-only       no record of its own: no stream claimed, doctor says why;
  the switch      off: no stream, no socket;
  the doctor      fix=true leaves a healthy client exactly as it was.

Pure python3 stdlib.
"""
import json
import os
import queue as _queue
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

PLUGIN = Path(__file__).resolve().parent.parent / "deploy" / "plugin" / "qwen"
CLIENT = PLUGIN / "a2a-qwen.py"
MANIFEST = PLUGIN / "qwen-extension.json"
MSGID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")

fails: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {name}")
    if not ok:
        fails.append(f"{name}: {detail}")


def wait_for(pred, timeout=10.0, step=0.05):
    end = time.time() + timeout
    while time.time() < end:
        try:
            if pred():
                return True
        except Exception:
            pass
        time.sleep(step)
    return False


def msg(mid, text="hello", channel="dm", sender="alice"):
    return {"id": mid, "channel": channel, "sender": sender, "text": text,
            "audience": ["proj-qwen"], "addressed": [], "expires_at": None}


class Broker:
    """Just enough broker: /me, /healthz, /stream (lines pushed by the test,
    keepalives in between), /ack, /channels, /me/state."""

    def __init__(self):
        # One queue per stream connection, and push() feeds the newest: a
        # stream a closed client left behind must not eat a later line.
        self.lines: "_queue.Queue[str]" = _queue.Queue()
        self.acked = []
        self.streams = 0
        # Channels to list (a catch-up has something to ask about), and
        # fields added to /me (a collision).
        self.channels = []
        self.me_extra = {}
        outer = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.0"

            def log_message(self, *a):
                pass

            def _json(self, obj, code=200):
                body = json.dumps(obj).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                if self.path.startswith("/stream"):
                    mine = _queue.Queue()
                    outer.lines = mine
                    outer.streams += 1
                    self.send_response(200)
                    self.send_header("Content-Type", "application/x-ndjson")
                    self.end_headers()
                    try:
                        while True:
                            try:
                                line = mine.get(timeout=0.3)
                            except _queue.Empty:
                                line = ""
                            self.wfile.write((line + "\n").encode())
                            self.wfile.flush()
                    except (BrokenPipeError, ConnectionResetError, OSError):
                        return
                if self.path == "/me":
                    return self._json({"agent": self.headers.get("X-A2A-Agent"),
                                       "registered": True,
                                       "stations": ["default"],
                                       **outer.me_extra})
                if self.path == "/healthz":
                    return self._json({"ok": True, "clients": ""})
                if self.path == "/channels":
                    return self._json({"channels": outer.channels})
                return self._json({"error": "nope"}, 404)

            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(n) or b"{}")
                if self.path == "/ack":
                    outer.acked += body.get("ids") or []
                    return self._json({"acked": len(body.get("ids") or [])})
                return self._json({"ok": True})

        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.srv.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.srv.server_address[1]}"
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def push(self, m):
        self.lines.put(json.dumps(m))

    def close(self):
        self.srv.shutdown()


class FakeQwen:
    """A Qwen session as the protocol describes it: its record in
    <home>/sessions/<pid>.json and its inbox socket. `policy(frame, kind)`
    picks the receipt for each frame: a status, or None for no receipt."""

    def __init__(self, home: Path, pid: int, session_id="s-1",
                 controllers=()):
        self.home = home
        self.pid = pid
        self.session_id = session_id
        self.dir = tempfile.mkdtemp(prefix="qs-", dir="/tmp")
        self.path = os.path.join(self.dir, f"{pid}.sock")
        self.peer_token = secrets.token_hex(32)
        self.child_token = secrets.token_hex(32)
        self.controllers = set(controllers)
        self.frames = []          # (kind, frame) in arrival order
        self.rejected = []        # why a connection was turned away
        self.policy = lambda frame, kind: (
            "delivered" if kind in ("child", "controller") else "held")
        self.srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.srv.bind(self.path)
        self.srv.listen(16)
        threading.Thread(target=self._serve, daemon=True).start()
        self.write_record()

    def write_record(self, **over):
        rec = {"schemaVersion": 1, "pid": self.pid, "procStart": None,
               "pidNs": None, "sessionId": self.session_id,
               "cwd": "/somewhere", "name": "proj-ab", "startedAt": 1,
               "qwenVersion": "0.29.5", "kind": "tui",
               "ipcPath": self.path, "ipcToken": self.peer_token}
        rec.update(over)
        d = self.home / "sessions"
        d.mkdir(parents=True, exist_ok=True)
        (d / f"{self.pid}.json").write_text(json.dumps(rec))

    def _serve(self):
        while True:
            try:
                conn, _ = self.srv.accept()
            except OSError:
                return
            threading.Thread(target=self._read, args=(conn,),
                             daemon=True).start()

    def _read(self, conn):
        data = b""
        conn.settimeout(5)
        try:
            while True:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                data += chunk
        except Exception:
            pass
        lines = [l for l in data.split(b"\n") if l.strip()]
        conn.close()
        if not lines:
            return
        try:
            auth = json.loads(lines[0])
        except ValueError:
            self.rejected.append("first line is not json")
            return
        tok = auth.get("token")
        if auth != {"msgV": 1, "type": "auth", "token": tok}:
            self.rejected.append(f"bad auth line {auth}")
            return
        kind = ("child" if tok == self.child_token else
                "controller" if tok in self.controllers else
                "peer" if tok == self.peer_token else None)
        if kind is None:
            self.rejected.append("unknown token")
            return
        for raw in lines[1:]:
            f = json.loads(raw)
            ok = (f.get("msgV") == 1 and f.get("type") == "user"
                  and MSGID.match(f.get("msgId") or "")
                  and isinstance(f.get("from"), str)
                  and isinstance(f.get("replyToken"), str)
                  and (f.get("message") or {}).get("role") == "user"
                  and bool((f.get("message") or {}).get("content")))
            if not ok:
                self.rejected.append(f"bad frame {f}")
                continue
            self.frames.append((kind, f))
            if f.get("toSessionId") != self.session_id:
                status = "misaddressed"
            else:
                status = self.policy(f, kind)
            if status:
                self.receipt(f, status)

    def receipt(self, f, status, token=None, **extra):
        body = {"msgV": 1, "msgId": secrets.token_hex(8), "type": "control",
                "action": "delivery_status", "status": status,
                "origMsgId": f["msgId"], "from": self.path,
                "reason": f"test: {status}", **extra}
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(5)
        try:
            s.connect(f["from"])
            s.sendall((json.dumps({"msgV": 1, "type": "auth",
                                   "token": token or f["replyToken"]})
                       + "\n" + json.dumps(body) + "\n").encode())
            s.shutdown(socket.SHUT_WR)
        finally:
            s.close()

    def ids(self, frame):
        # The brief's own example envelope says id="MSGID"; it is not one.
        return [i for i in re.findall(
            r'<channel source="a2a"[^>]*?\sid="([^"]+)"',
            frame["message"]["content"]) if i != "MSGID"]

    def close(self):
        try:
            self.srv.close()
        finally:
            shutil.rmtree(self.dir, ignore_errors=True)


class Client:
    """The real MCP server as a process, spoken to over stdio."""

    def __init__(self, broker, project, qhome, home, env_extra=None):
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("A2A_", "QWEN_"))}
        env.update(A2A_URL=broker.url, A2A_TOKEN="a2a_st_test",
                   QWEN_HOME=str(qhome), HOME=str(home),
                   A2A_QWEN_GATHER="0.6", A2A_QWEN_RECEIPT="1.5",
                   A2A_QWEN_RETRY="1", PYTHONDONTWRITEBYTECODE="1",
                   # The brake is checked on its own client (section 16):
                   # here a minute holds far more turns than a real one.
                   A2A_QWEN_BRAKE="1000")
        env.update(env_extra or {})
        self.proc = subprocess.Popen(
            [sys.executable, "-B", "-I", str(CLIENT)], cwd=str(project),
            env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True, bufsize=1)
        self.n = 0
        self.init = self.rpc("initialize", {
            "protocolVersion": "2025-06-18",
            "clientInfo": {"name": "qwen-code", "version": "0.29.5"}})

    def rpc(self, method, params=None):
        self.n += 1
        self.proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": self.n,
                                          "method": method,
                                          "params": params or {}}) + "\n")
        self.proc.stdin.flush()
        while True:
            line = self.proc.stdout.readline()
            if not line:
                raise RuntimeError("client exited: "
                                   + (self.proc.stderr.read() or "")[-400:])
            out = json.loads(line)
            if out.get("id") == self.n:
                return out

    def call_all(self, tool, args=None):
        """Every text block of a tool result."""
        res = self.rpc("tools/call", {"name": tool,
                                      "arguments": args or {}})["result"]
        return [c["text"] for c in res["content"]]

    def call(self, tool, args=None):
        return self.call_all(tool, args)[0]

    def status(self, fix=False):
        return json.loads(self.call("a2a_channel_status",
                                    {"fix": True} if fix else {}))

    def close(self):
        try:
            self.proc.stdin.close()
            self.proc.wait(timeout=15)
        except Exception:
            self.proc.kill()
        return self.proc.returncode


def project(root: Path, name: str, on=True) -> Path:
    p = root / name
    p.mkdir(parents=True)
    if on:
        (p / ".a2a.json").write_text(json.dumps({"enabled_qwen": True}))
    return p


def push_host(st):
    return next(c for c in st["checks"] if c["check"] == "push_host")


def main() -> int:
    root = Path(tempfile.mkdtemp(prefix="a2a-qwen-"))
    home = root / "home"
    home.mkdir()
    me = os.getpid()
    broker = Broker()
    clients, fakes = [], []

    def spawn(name, qhome, fake=None, child=True, extra=None, on=True):
        env = dict(extra or {})
        if fake is not None and child:
            env.update(QWEN_CODE_MESSAGING_TOKEN=fake.child_token,
                       QWEN_CODE_MESSAGING_SOCKET=fake.path,
                       QWEN_CODE_SESSION_ID=fake.session_id)
        c = Client(broker, project(root, name, on=on), qhome, home, env)
        clients.append(c)
        return c

    try:
        # --- the manifest Qwen loads ----------------------------------------
        man = json.loads(MANIFEST.read_text())
        srv = (man.get("mcpServers") or {}).get("a2a") or {}
        check("the manifest is a Qwen extension named a2a whose one MCP "
              "server runs a2a-qwen.py from the extension folder, with no "
              "bytecode written there",
              man.get("name") == "a2a" and srv.get("command") == "python3"
              and "-B" in srv.get("args", [])
              and srv.get("args", [])[-1] == "${extensionPath}${/}a2a-qwen.py",
              str(man))
        check("and it ships no context file: Qwen would load it in every "
              "project, also where a2a is off",
              "contextFileName" not in man
              and not (PLUGIN / "QWEN.md").exists()
              and not (PLUGIN / "AGENTS.md").exists(), str(man))

        # --- 1. the child token, delivered, acked ----------------------------
        # Channels to list, and pending mail would be found: the start of a
        # session still sends NO turn (read_on_init is off by default here).
        broker.channels = [{"name": "ops", "members": ["proj"]}]
        q1 = root / "q1"
        fake = FakeQwen(q1, me)
        fakes.append(fake)
        c = spawn("proj", q1, fake)
        check("on: initialize carries the brief as MCP instructions",
              "a2a agent" in (c.init["result"].get("instructions") or ""),
              str(c.init)[:200])
        check("on: the stream is claimed once the session's inbox is found",
              wait_for(lambda: broker.streams >= 1), str(broker.streams))
        check("on: the start of a session sends no turn — no catch-up note, "
              "no brief (Qwen re-runs a cancelled peer turn without limit)",
              not wait_for(lambda: len(fake.frames) > 0, timeout=1.5),
              str(fake.frames[:1]))
        broker.push(msg("m1", "first"))
        check("a message reaches the session as one frame",
              wait_for(lambda: len(fake.frames) == 1), str(fake.frames))
        kind, f = fake.frames[0]
        check("with the session's own (child) token, addressed to its "
              "session id, receipts to the client's own inbox",
              kind == "child" and f["toSessionId"] == "s-1"
              and os.path.exists(f["from"]) and len(f["replyToken"]) == 64,
              str((kind, {k: f[k] for k in ("toSessionId", "from")})))
        check("the first frame is the envelope alone: the brief is the MCP "
              "instructions, never part of a turn",
              f["message"]["content"].startswith('<channel source="a2a"')
              and f["message"]["content"].endswith(">first</channel>")
              and "You are a2a agent" not in f["message"]["content"]
              and fake.ids(f) == ["m1"], f["message"]["content"][:120])
        check("delivered -> acked on the broker",
              wait_for(lambda: "m1" in broker.acked), str(broker.acked))
        check("fromMode is not asserted (nothing is claimed that the client "
              "is not)", "fromMode" not in f, str(f))

        # --- 2. a burst is one frame ----------------------------------------
        for i in (2, 3, 4):
            broker.push(msg(f"m{i}", f"burst {i}"))
        check("a burst arrives as ONE frame — one turn, not three",
              wait_for(lambda: len(fake.frames) == 2)
              and not wait_for(lambda: len(fake.frames) > 2, timeout=1.5),
              str(len(fake.frames)))
        f = fake.frames[1][1]
        check("headed with how many, every envelope in arrival order, no "
              "brief",
              f["message"]["content"].startswith(
                  "[a2a] 3 messages arrived while you were working:")
              and "You are a2a agent" not in f["message"]["content"]
              and fake.ids(f) == ["m2", "m3", "m4"], f["message"]["content"][:80])
        check("and all three are acked",
              wait_for(lambda: {"m2", "m3", "m4"} <= set(broker.acked)),
              str(broker.acked))

        # --- 3. held: not acked until released --------------------------------
        fake.policy = lambda frame, kind: "held"
        broker.push(msg("m5"))
        check("held: the frame went", wait_for(lambda: len(fake.frames) == 3))
        held = fake.frames[2][1]
        time.sleep(0.8)
        check("held -> NOT acked", "m5" not in broker.acked, str(broker.acked))
        st = c.status()
        check("and the doctor counts it as held in /peers",
              st["push"]["held_in_peers"] == 1, str(st["push"]))
        fake.receipt(held, "delivered", token="0" * 64)
        time.sleep(0.6)
        check("a receipt that does not present the client's token is ignored",
              "m5" not in broker.acked, str(broker.acked))
        fake.receipt(held, "delivered")
        check("released (delivered) -> acked",
              wait_for(lambda: "m5" in broker.acked), str(broker.acked))

        # --- 4. dropped: sent again later, as a new frame ---------------------
        fake.policy = lambda frame, kind: (
            "dropped" if "m6" in fake.ids(frame) and
            sum("m6" in fake.ids(x) for _, x in fake.frames) == 1
            else "delivered")
        broker.push(msg("m6"))
        check("dropped -> sent again after the retry wait, with a new msgId",
              wait_for(lambda: sum("m6" in fake.ids(x)
                                   for _, x in fake.frames) == 2, timeout=8),
              str([fake.ids(x) for _, x in fake.frames]))
        two = [x for _, x in fake.frames if "m6" in fake.ids(x)]
        check("(two different msgIds: a settled id is never re-used)",
              len(two) == 2 and two[0]["msgId"] != two[1]["msgId"])
        check("and acked once delivered",
              wait_for(lambda: "m6" in broker.acked), str(broker.acked))

        # --- 5. misaddressed: the record is re-read, sent again at once -------
        fake.session_id = "s-2"
        fake.write_record(sessionId="s-2")
        fake.policy = lambda frame, kind: "delivered"
        broker.push(msg("m7"))
        check("after /clear (a new session id in the record) the frame goes "
              "to the new id",
              wait_for(lambda: any("m7" in fake.ids(x) for _, x in fake.frames))
              and [x for _, x in fake.frames
                   if "m7" in fake.ids(x)][-1]["toSessionId"] == "s-2")
        check("and is acked", wait_for(lambda: "m7" in broker.acked))
        fake.session_id = "s-3"          # the record still says s-2
        n0 = len(fake.frames)
        broker.push(msg("m8"))
        check("misaddressed -> not acked, sent again",
              wait_for(lambda: len(fake.frames) >= n0 + 2, timeout=6)
              and "m8" not in broker.acked)
        fake.write_record(sessionId="s-3")
        check("and once the record is right it lands and is acked",
              wait_for(lambda: "m8" in broker.acked, timeout=8),
              str(broker.acked))

        # --- 6. no receipt: the same msgId again ------------------------------
        seen = {}

        def silent_once(frame, kind):
            seen[frame["msgId"]] = seen.get(frame["msgId"], 0) + 1
            return None if seen[frame["msgId"]] == 1 else "delivered"
        fake.policy = silent_once
        broker.push(msg("m9"))
        check("no receipt -> the SAME frame sent again after the receipt "
              "wait (the session repeats its verdict, so no double turn)",
              wait_for(lambda: 2 in seen.values(), timeout=8), str(seen))
        check("and acked once delivered",
              wait_for(lambda: "m9" in broker.acked), str(broker.acked))
        fake.policy = lambda frame, kind: "delivered"

        # --- 7. the doctor on a healthy client --------------------------------
        st = c.status()
        ph = push_host(st)
        check("doctor: push_host ok, naming the child token",
              ph["ok"] is True and "token: child" in (ph["detail"] or ""),
              str(ph))
        check("doctor: the session block names the record found",
              (st["push"]["session"] or {}).get("session_id") == "s-3"
              and st["push"]["session"]["levels_up"] == 1, str(st["push"]))
        before = {k: v for k, v in st.items() if k != "push"}
        fx = c.status(fix=True)
        check("fix=true on a healthy client fixes nothing and changes "
              "nothing", fx["fixed"] == []
              and {k: v for k, v in fx.items() if k not in ("push",)}
              == dict(before, fixed=[]), str(fx["fixed"]))
        check("its log is in QWEN_HOME, never in the extension folder",
              st["log_file"].startswith(str(q1)), st["log_file"])
        logged = Path(st["log_file"]).read_text()
        check("the log says every frame sent, with its message ids, and every "
              "receipt",
              re.search(r"frame \w{8} sent to s-1: 1 message\(s\) \[m1\]",
                        logged) is not None
              and re.search(r"frame \w{8} sent to s-1: 3 message\(s\) "
                            r"\[m2, m3, m4\]", logged) is not None
              and "receipt delivered for frame" in logged
              and "receipt held for frame" in logged
              and "receipt dropped for frame" in logged
              and "receipt misaddressed for frame" in logged, logged[-1500:])
        check("the doctor shows the brake, not holding anything",
              st["push"]["brake"]["holding"] is False
              and st["push"]["brake"]["times"] == 0
              and st["push"]["catch_up"] is False, str(st["push"]))
        own = st["push"]["own_inbox"]
        c.close()
        clients.remove(c)
        check("on exit its own inbox socket is removed",
              own and not os.path.exists(own), str(own))
        streams_before = broker.streams

        # --- 8. refused: nothing more is sent ---------------------------------
        q2 = root / "q2"
        fake2 = FakeQwen(q2, me)
        fakes.append(fake2)
        fake2.policy = lambda frame, kind: "refused"
        streams_before = broker.streams
        c = spawn("proj-refused", q2, fake2)
        wait_for(lambda: broker.streams > streams_before)
        broker.push(msg("r1"))
        check("refused: the frame went once",
              wait_for(lambda: len(fake2.frames) == 1))
        time.sleep(1.0)
        broker.push(msg("r2"))
        check("refused -> nothing acked, nothing more sent",
              not wait_for(lambda: len(fake2.frames) > 1, timeout=2.5)
              and "r1" not in broker.acked, str(len(fake2.frames)))
        ph = push_host(c.status())
        check("and the doctor says the session refuses peers",
              ph["ok"] is False and "refuses peer messages" in ph["do"],
              str(ph))
        c.close()
        clients.remove(c)

        # --- 9. the controller grant beats the published token ----------------
        q3 = root / "q3"
        ctl = "qpc_" + secrets.token_hex(32)
        fake3 = FakeQwen(q3, me, controllers=[ctl])
        fakes.append(fake3)
        (q3 / "a2a-controller.json").write_text(json.dumps(
            {"id": "c1", "label": "a2a", "token": ctl, "createdAt": "x"}))
        sb = broker.streams
        c = spawn("proj-ctl", q3, fake3, child=False)
        wait_for(lambda: broker.streams > sb)
        broker.push(msg("c1"))
        check("no child token: the controller grant is presented and "
              "delivered",
              wait_for(lambda: len(fake3.frames) == 1)
              and fake3.frames[0][0] == "controller"
              and wait_for(lambda: "c1" in broker.acked),
              str(fake3.frames[:1]))
        check("doctor: push_host ok, naming the controller token",
              "token: controller" in (push_host(c.status())["detail"] or ""))
        c.close()
        clients.remove(c)

        # --- 10. only the published token: held, and the doctor says so -------
        q4 = root / "q4"
        fake4 = FakeQwen(q4, me)
        fakes.append(fake4)
        sb = broker.streams
        c = spawn("proj-peer", q4, fake4, child=False)
        wait_for(lambda: broker.streams > sb)
        broker.push(msg("p1"))
        check("only the published token: presented as a peer, held, not "
              "acked",
              wait_for(lambda: len(fake4.frames) == 1)
              and fake4.frames[0][0] == "peer"
              and not wait_for(lambda: "p1" in broker.acked, timeout=1))
        ph = push_host(c.status())
        check("doctor: push_host fails for the user, pointing at /peers and "
              "the installer's controller step",
              ph["ok"] is False and ph["who"] == "user"
              and "/peers" in ph["do"] and "controllers" in ph["do"], str(ph))
        c.close()
        clients.remove(c)

        # --- 11. a child token for ANOTHER socket is not used -----------------
        q5 = root / "q5"
        fake5 = FakeQwen(q5, me)
        fakes.append(fake5)
        sb = broker.streams
        c = spawn("proj-other", q5, fake5, child=False, extra={
            "QWEN_CODE_MESSAGING_TOKEN": fake5.child_token,
            "QWEN_CODE_MESSAGING_SOCKET": "/tmp/elsewhere.sock"})
        wait_for(lambda: broker.streams > sb)
        broker.push(msg("o1"))
        check("a child token whose socket is not the record's is never "
              "presented to it",
              wait_for(lambda: len(fake5.frames) == 1)
              and fake5.frames[0][0] == "peer", str(fake5.frames[:1]))
        c.close()
        clients.remove(c)

        # --- 12. no record of its own: send-only -------------------------------
        q6 = root / "q6"
        q6.mkdir()
        sb = broker.streams
        c = spawn("proj-none", q6)
        time.sleep(1.5)
        st = c.status()
        ph = push_host(st)
        check("no session record: the stream is never claimed",
              broker.streams == sb, str(broker.streams))
        check("and the doctor says why, for the user",
              ph["ok"] is False and "no Qwen session record" in ph["do"],
              str(ph))
        check("tools still work (whoami answers)",
              '"registered": true' in c.call("whoami"))
        c.close()
        clients.remove(c)

        # --- 13. off: no stream, no socket ------------------------------------
        q7 = root / "q7"
        fake7 = FakeQwen(q7, me)
        fakes.append(fake7)
        sb = broker.streams
        c = spawn("proj-off", q7, fake7, on=False)
        check("off: no brief in initialize",
              "instructions" not in c.init["result"], str(c.init))
        time.sleep(1.5)
        st = c.status()
        check("off: no stream", broker.streams == sb, str(broker.streams))
        check("off: no inbox socket of its own",
              st["push"]["own_inbox"] is None, str(st["push"]))
        check("off: the switch check is the next step, for the human",
              st["next_step"] and "enable_a2a_here" in st["next_step"],
              str(st["next_step"]))
        out = json.loads(c.call("enable_a2a_here", {"enabled": True}))
        check("enable_a2a_here writes enabled_qwen and connects with no "
              "restart",
              out.get("enabled") is True
              and json.loads(Path(out["file"]).read_text())
              .get("enabled_qwen") is True
              and wait_for(lambda: broker.streams > sb), str(out))
        check("and its reply carries the brief, which this session's "
              "instructions did not (it started with a2a off)",
              (out.get("brief") or "").startswith("You are a2a agent")
              and "brief" in out.get("next_step", ""), str(out)[:300])
        check("turning it on sends no turn by itself",
              not wait_for(lambda: len(fake7.frames) > 0, timeout=1.5),
              str(fake7.frames[:1]))
        broker.push(msg("e1", "after enable"))
        check("and the first message after it is the envelope alone",
              wait_for(lambda: len(fake7.frames) == 1)
              and fake7.frames[0][1]["message"]["content"].startswith(
                  '<channel source="a2a"'), str(fake7.frames[:1]))
        again = json.loads(c.call("enable_a2a_here", {"enabled": True}))
        check("a second enable does not repeat the brief",
              "brief" not in again, str(again)[:200])
        c.close()
        clients.remove(c)

        # --- 14. read_on_init: one catch-up per Qwen SESSION ------------------
        q8 = root / "q8"
        fake8 = FakeQwen(q8, me, session_id="s-c1")
        fakes.append(fake8)
        on_init = {"A2A_READ_ON_INIT": "1"}
        sb = broker.streams
        c = spawn("proj-catch", q8, fake8, extra=on_init)
        check("read_on_init on: one catch-up note at the start of a session",
              wait_for(lambda: len(fake8.frames) == 1)
              and not wait_for(lambda: len(fake8.frames) > 1, timeout=1.0),
              str(len(fake8.frames)))
        note = fake8.frames[0][1]["message"]["content"] if fake8.frames else ""
        check("it names the channels to read, and carries no brief and no "
              "message",
              "read_channel" in note and "#ops" in note
              and "You are a2a agent" not in note and fake8.ids(
                  fake8.frames[0][1]) == [], note[:200])
        check("and the stream is claimed", wait_for(
            lambda: broker.streams > sb), str(broker.streams))
        c.close()
        clients.remove(c)
        sb = broker.streams
        c = spawn("proj-catch-again", q8, fake8, extra=on_init)
        wait_for(lambda: broker.streams > sb)
        check("the same Qwen session starting a2a again (an MCP restart, a "
              "resume) gets no second catch-up",
              not wait_for(lambda: len(fake8.frames) > 1, timeout=1.5),
              str(len(fake8.frames)))
        logf = Path(c.status()["log_file"])
        check("and the log says why",
              "catch-up already asked in session s-c1" in logf.read_text(),
              logf.read_text()[-600:])
        c.close()
        clients.remove(c)
        fake8.session_id = "s-c2"
        fake8.write_record(sessionId="s-c2")
        c = spawn("proj-catch-new", q8, fake8, extra=on_init)
        check("a new Qwen session (/clear, /new) gets its own catch-up",
              wait_for(lambda: len(fake8.frames) == 2)
              and fake8.frames[1][1]["toSessionId"] == "s-c2",
              str(len(fake8.frames)))
        try:
            done = json.loads((q8 / "a2a-catchup.json").read_text())
        except Exception:
            done = {}
        check("both sessions are recorded in QWEN_HOME",
              {"s-c1", "s-c2"} <= set(done), str(done))
        c.close()
        clients.remove(c)

        # --- 15. a taken id: never a turn, said on the next tool result ------
        q9 = root / "q9"
        fake9 = FakeQwen(q9, me)
        fakes.append(fake9)
        broker.me_extra = {"this_agent": {"agent_id": "proj-coll",
                                          "client": "other", "bound": True,
                                          "bound_to_me": True},
                           "refused": "belongs to another client"}
        sb = broker.streams
        c = spawn("proj-coll", q9, fake9, extra=on_init)
        wait_for(lambda: broker.streams > sb)
        check("a collision sends no turn, even with read_on_init on",
              not wait_for(lambda: len(fake9.frames) > 0, timeout=1.5),
              str(fake9.frames[:1]))
        first = c.call_all("whoami")
        check("the next a2a tool result carries the notice as a second "
              "block, offering the new agent, its own answer first",
              len(first) == 2 and '"registered": true' in first[0]
              and "already used by another client" in first[1]
              and '"proj-coll-qwen"' in first[1], str(first)[:400])
        check("once: the result after it is the tool's answer alone",
              len(c.call_all("whoami")) == 1)
        cl = next(x for x in c.status()["checks"] if x["check"] == "client")
        check("and the doctor still says it",
              cl["ok"] is False and "already used by another client"
              in (cl["do"] or ""), str(cl))
        broker.me_extra = {}
        c.close()
        clients.remove(c)

        # --- 16. the brake: a burst of turns waits and goes merged -----------
        q10 = root / "q10"
        fake10 = FakeQwen(q10, me)
        fakes.append(fake10)
        sb = broker.streams
        c = spawn("proj-brake", q10, fake10, extra={
            "A2A_QWEN_BRAKE": "2", "A2A_QWEN_BRAKE_WINDOW": "6"})
        wait_for(lambda: broker.streams > sb)
        broker.push(msg("b1"))
        wait_for(lambda: "b1" in broker.acked)
        broker.push(msg("b2"))
        check("brake: two turns go as usual",
              wait_for(lambda: "b2" in broker.acked)
              and len(fake10.frames) == 2, str(len(fake10.frames)))
        broker.push(msg("b3"))
        check("a third within the window is held back, not sent",
              not wait_for(lambda: len(fake10.frames) > 2, timeout=1.5),
              str(len(fake10.frames)))
        broker.push(msg("b4"))
        time.sleep(0.3)
        st = c.status()
        check("and the doctor says the brake is holding",
              st["push"]["brake"]["holding"] is True
              and st["push"]["brake"]["times"] == 1
              and st["push"]["waiting"] == 2, str(st["push"]))
        check("held messages are not acked while they wait",
              "b3" not in broker.acked and "b4" not in broker.acked,
              str(broker.acked))
        check("when the window allows, they go as ONE frame, in order",
              wait_for(lambda: len(fake10.frames) == 3, timeout=10)
              and fake10.ids(fake10.frames[2][1]) == ["b3", "b4"],
              str([fake10.ids(x) for _, x in fake10.frames]))
        check("and both are acked",
              wait_for(lambda: {"b3", "b4"} <= set(broker.acked)),
              str(broker.acked))
        logged = Path(st["log_file"]).read_text()
        check("the log says when the brake held and let go",
              "brake: 2 turns in 6s" in logged and "brake released" in logged,
              logged[-800:])
        c.close()
        clients.remove(c)

        # --- 17. Qwen's input file: user messages, which Esc cancels --------
        # The qwen here is this test process; it "started" long before the
        # installer's note (since: 1970), so the setting is in effect.
        setting = ('{\n  // set by the a2a installer\n  "dualOutput": '
                   '{"inputFile": ".qwen/a2a-input.jsonl"}\n}\n')
        q11 = root / "q11"
        fake11 = FakeQwen(q11, me)
        fakes.append(fake11)
        (q11 / "settings.json").write_text(setting)
        (q11 / "a2a-input.json").write_text(json.dumps(
            {"value": ".qwen/a2a-input.jsonl", "since": 1}))
        sb = broker.streams
        c = spawn("proj-file", q11, fake11, extra={
            "A2A_QWEN_INPUT_SETTLE": "0", "A2A_QWEN_INPUT_IDLE": "3"})
        wait_for(lambda: broker.streams > sb)
        # As the client names it: its cwd, symlinks resolved (/var on macOS
        # is /private/var).
        inp = (Path(os.path.realpath(root / "proj-file")) / ".qwen"
               / "a2a-input.jsonl")

        def lines():
            if not inp.exists():
                return []
            return [json.loads(x) for x in inp.read_text().splitlines()
                    if x.strip()]
        broker.push(msg("f1", "by file"))
        got = lines() if wait_for(lambda: len(lines()) == 1) else lines()
        check("input file: the message is one submit line in the project's "
              ".qwen/a2a-input.jsonl, the envelope alone",
              len(got) == 1 and got[0].get("type") == "submit"
              and got[0]["text"].startswith('<channel source="a2a"')
              and 'id="f1"' in got[0]["text"], str(got)[:300])
        check("and nothing goes through the inbox", fake11.frames == [],
              str(fake11.frames[:1]))
        check("acked once written: there is no receipt to wait for",
              wait_for(lambda: "f1" in broker.acked), str(broker.acked))
        check("the file is private (0600)",
              inp.exists() and inp.stat().st_mode & 0o777 == 0o600)
        broker.push(msg("f2"))
        broker.push(msg("f3"))
        check("a burst is ONE line, headed with how many",
              wait_for(lambda: len(lines()) == 2)
              and lines()[1]["text"].startswith(
                  "[a2a] 2 messages arrived while you were working:")
              and wait_for(lambda: {"f2", "f3"} <= set(broker.acked)),
              str(lines())[:300])
        # Stale: one expired before the courier got to it (it can expire in
        # this queue — a busy session, the brake, a retry), one sent long ago.
        now = time.time()
        old = now - 6300                   # 1h45m ago
        broker.push(dict(msg("x1", "expired"), ts=now - 5,
                         expires_at=now - 1))
        broker.push(dict(msg("x2", "old one"), ts=old))
        broker.push(dict(msg("x3", "fresh"), ts=now))
        hhmm = time.strftime("%H:%M", time.gmtime(old))
        stale = lines()[2]["text"] if wait_for(
            lambda: len(lines()) == 3) else ""
        check("an expired message is not handed over; the line says how old "
              "the oldest is and that one expired",
              stale.startswith(
                  f"[a2a] 2 messages arrived while you were working (oldest "
                  f"sent {hhmm} UTC, 1h45m ago; 1 expired message dropped "
                  f"unread):")
              and "expired</channel>" not in stale and "old one" in stale,
              stale[:300])
        check("every envelope says when it was sent",
              stale.count(' sent="') == 2, stale[:400])
        check("the expired one is acked unread, so the broker retires it",
              wait_for(lambda: {"x1", "x2", "x3"} <= set(broker.acked)),
              str(broker.acked))
        st = c.status()
        check("the doctor counts it", st["push"].get("expired_dropped") == 1,
              str(st["push"])[:300])
        check("doctor: route input_file, and push_host ok naming the file",
              st["push"]["route"] == "input_file"
              and st["push"]["input_file"] == str(inp)
              and push_host(st)["ok"] is True
              and "input file" in (push_host(st)["detail"] or ""),
              str(st["push"]))
        check("emptied once nothing was written for a while, so message "
              "bodies do not stay on disk",
              wait_for(lambda: inp.stat().st_size == 0, timeout=8),
              str(inp.stat().st_size))
        logged = Path(st["log_file"]).read_text()
        check("the log says the route and every line written",
              "delivering through Qwen's input file" in logged
              and f"written to {inp}: 1 message(s) [f1]" in logged, logged[-800:])
        c.close()
        clients.remove(c)

        # --- 18. set after this qwen started: the inbox, and the doctor says
        # restart -------------------------------------------------------------
        q12 = root / "q12"
        fake12 = FakeQwen(q12, me)
        fakes.append(fake12)
        (q12 / "settings.json").write_text(setting)
        (q12 / "a2a-input.json").write_text(json.dumps(
            {"value": ".qwen/a2a-input.jsonl", "since": time.time()}))
        sb = broker.streams
        c = spawn("proj-late", q12, fake12, extra={
            "A2A_QWEN_INPUT_SETTLE": "0"})
        wait_for(lambda: broker.streams > sb)
        broker.push(msg("l1"))
        check("a qwen started before the setting does not watch the file: "
              "the message goes through the inbox, nothing is written",
              wait_for(lambda: len(fake12.frames) == 1)
              and not (root / "proj-late" / ".qwen").exists()
              and wait_for(lambda: "l1" in broker.acked),
              str(fake12.frames[:1]))
        st = c.status()
        check("doctor: route inbox, saying to restart qwen",
              st["push"]["route"] == "inbox"
              and "restart qwen" in (st["push"]["route_note"] or "")
              and "restart qwen" in (push_host(st)["detail"] or ""),
              str(st["push"]))
        c.close()
        clients.remove(c)
    finally:
        for c in clients:
            c.close()
        for f in fakes:
            f.close()
        broker.close()
        shutil.rmtree(root, ignore_errors=True)

    print()
    for f in fails:
        print("FAIL", f)
    print("FAILED" if fails else "PASS — the Qwen client delivers by receipt")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())

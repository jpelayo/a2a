#!/usr/bin/env python3
"""The Hermes bot plugin, without Hermes and without a database.

    python3 tests/test_hermes_client.py

The real plugin file is imported and register()ed against a fake PluginContext
— the surface it uses: register_tool, register_hook, on_unload,
get_config/set_config, profile_name, inject_message, and the manager's
has_gateway_message_injector — with Hermes's session variables stubbed as a
ContextVar, as gateway.session_context keeps them. The broker is the counting
FakeBroker from test_project_gate.py, which replays what is unacked on every
new connection, as the real one does.

What is pinned, and why each matters:

  silence     no route, no gateway, or no id → ZERO broker requests. The
              plugin loads into the CLI, TUI and cron processes of the bot
              too, and delivery is a destructive read.
  one owner   a2a is pinned to the chat it is asked for in, by the user who
              asked; nobody else in that group can use the tools or move it.
  lifecycle   a message is acked only once a turn has SHOWN it — never on
              inject_message's True, which means scheduled, not run.
  recovery    refused → re-offered; accepted but never seen → the stream is
              reopened and the broker sends it again; a failed ack retries on
              its own clock.
  isolation   two profiles in one process share nothing.
  desktop     a conversation in the Hermes desktop app is a route too: queued
              by its session key in the app's backend only; closed in the app
              → nothing goes in, nothing is lost, and it all arrives when the
              conversation is open again (a turn there, or the peek); a key
              Hermes rotates by compressing is followed by the app's id.
  tui         a conversation tagged "tui" is the same kind of route: Hermes
              tags a bot's own chat so on a gateway the app reaches by URL.
  host        only the process whose session table holds the conversation
              (or where a turn of it ran) streams; HERMES_DESKTOP is no sign.
  cloned      settings and a baked id copied from another bot — Hermes
              clones config.yaml and the plugins folder — are ignored: the
              clone starts off, under its own name, and turns on where asked.

Contract with Hermes itself — that these names and signatures exist — is
tests/test_hermes_contract.py, against a Hermes checkout.
"""
import contextlib
import contextvars
import importlib.util
import json
import os
import re
import sqlite3
import sys
import tempfile
import threading
import time
import types
from pathlib import Path

sys.dont_write_bytecode = True        # nothing lands in plugin/hermes/

HERE = Path(__file__).resolve().parent
PLUGIN = HERE.parent / "deploy" / "plugin"
CLIENT = PLUGIN / "hermes" / "__init__.py"
MANIFEST = PLUGIN / "hermes" / "plugin.yaml"
CODEX = PLUGIN / "codex" / "a2a-codex.py"

sys.path.insert(0, str(HERE))
from test_project_gate import FakeBroker  # noqa: E402

fails: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {name}")
    if not ok:
        fails.append(f"{name}: {detail}")


def settle():
    """Let a stream handler orphaned by the last reconnect die on its next
    keepalive write. Once the broker goes quiet it writes nothing, and a
    survivor would take the next live line meant for the live connection."""
    time.sleep(0.6)


def until(cond, secs=5.0):
    end = time.time() + secs
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.03)
    return bool(cond())


# --- Hermes, stubbed -----------------------------------------------------------
# A gateway turn binds its session as ContextVars; so does this stub, so a
# turn simulated in one thread is invisible to every other — as in Hermes.
_TURN: contextvars.ContextVar = contextvars.ContextVar("turn", default={})
_HOME: contextvars.ContextVar = contextvars.ContextVar("home", default="")
VAR = {"HERMES_SESSION_PLATFORM": "platform",
       "HERMES_SESSION_CHAT_ID": "chat_id",
       "HERMES_SESSION_CHAT_TYPE": "chat_type",
       "HERMES_SESSION_THREAD_ID": "thread_id",
       "HERMES_SESSION_USER_ID": "user_id",
       "HERMES_SESSION_SCOPE_ID": "scope_id",
       # What a turn in the desktop app binds instead: no platform, no user.
       "HERMES_SESSION_SOURCE": "source",
       "HERMES_SESSION_KEY": "session_key",
       "HERMES_UI_SESSION_ID": "ui"}

gateway = types.ModuleType("gateway")
session_context = types.ModuleType("gateway.session_context")
session_context.get_session_env = (
    lambda name, default="": _TURN.get().get(VAR.get(name, name)) or default)
session_context.session_is_messaging_surface = (
    lambda: _TURN.get().get("platform") not in (None, "", "cli", "tui",
                                                "local"))
gateway.session_context = session_context
hermes_constants = types.ModuleType("hermes_constants")
hermes_constants.get_hermes_home = lambda: _HOME.get()
# Cron: the running job (PluginContext.current_cron_execution(), a
# CronExecution with job_id) and the job store (cron.jobs.get_job), whose
# `origin` is the chat a job was created in — None when created at the
# machine (tools/cronjob_job_args.py _origin_from_env).
_CRON: contextvars.ContextVar = contextvars.ContextVar("cron", default=None)
JOBS: dict = {}
cron_pkg = types.ModuleType("cron")
cron_jobs = types.ModuleType("cron.jobs")
cron_jobs.get_job = lambda job_id: JOBS.get(job_id)
cron_pkg.jobs = cron_jobs
sys.modules.update({"gateway": gateway,
                    "gateway.session_context": session_context,
                    "hermes_constants": hermes_constants,
                    "cron": cron_pkg, "cron.jobs": cron_jobs})


def in_turn(chat: dict, fn, *a, **kw):
    """Run fn as part of a gateway turn in `chat`."""
    def inner():
        _TURN.set(dict(chat))
        return fn(*a, **kw)
    return contextvars.copy_context().run(inner)


# What Hermes's cron scope binds: platform, chat and user deliberately EMPTY
# (cron/scheduler.py _CronRunScope), and the cron marker.
CRON_TURN = {"platform": "", "chat_id": "", "chat_type": "", "thread_id": "",
             "user_id": "", "scope_id": "", "HERMES_CRON_SESSION": "1"}


def in_cron(job_id: str, fn, *a, **kw):
    """Run fn as part of a cron run of job `job_id`."""
    def inner():
        _TURN.set(dict(CRON_TURN))
        _CRON.set(types.SimpleNamespace(job_id=job_id, job_name=job_id))
        return fn(*a, **kw)
    return contextvars.copy_context().run(inner)


class Manager:
    def __init__(self, gateway=True, tui=False):
        self.has_gateway_message_injector = gateway
        # The desktop app's backend publishes this one instead.
        self.has_tui_message_injector = tui


class FakeState:
    """Hermes's PluginState (PluginContext.state): one plugin's JSON key/value
    store at <profile>/plugin-data/<plugin>/state.json — kept in a dict here,
    its folder under the profile home register() runs in."""

    def __init__(self, data: dict):
        self.data = data

    @property
    def data_dir(self):
        return (Path(_HOME.get() or tempfile.gettempdir()) / "plugin-data"
                / "agent-plugin-a2a-test")

    def get(self, key, default=None):
        return json.loads(json.dumps(self.data.get(key, default)))

    def set(self, key, value):
        self.data[key] = json.loads(json.dumps(value))


class Ctx:
    """The PluginContext surface the plugin uses, and nothing else.

    `config` is the plugin's section of config.yaml — where a bot set up
    before the plugin kept its own state had its settings, now only read.
    `saved` is the plugin's own state (ctx.state). plugin_state=False is a
    Hermes without one."""

    def __init__(self, profile, gateway=True, config=None, allowed=True,
                 tui=False, state=None, plugin_state=True):
        self.profile_name = profile
        self._manager = Manager(gateway, tui)
        self.allowed = allowed
        self.tools: dict = {}
        self.hooks: dict = {}
        self.unload: list = []
        self.config: dict = dict(config or {})
        self.config_writes: list = []
        self.saved: dict = dict(state or {})
        if plugin_state:
            self.state = FakeState(self.saved)
        # (content, origin) for a chat; (content, {"session_key": K}) for an
        # app conversation.
        self.injected: list[tuple[str, dict]] = []
        self.inject_result = True
        self.on_inject = None
        # The app conversations open in the app: Hermes's TUI host accepts a
        # session_key only when a live session has it.
        self.live_keys: set = set()

    def register_tool(self, name, toolset, schema, handler, check_fn=None,
                      requires_env=None, is_async=False, description="",
                      emoji="", override=False):
        self.tools[name] = {"schema": schema, "handler": handler,
                            "check_fn": check_fn, "toolset": toolset}

    def register_hook(self, name, cb):
        self.hooks.setdefault(name, []).append(cb)

    def on_unload(self, cb):
        self.unload.append(cb)

    def get_config(self, key, default=None):
        return json.loads(json.dumps(self.config.get(key, default)))

    def set_config(self, key, value):
        self.config_writes.append(key)
        self.config[key] = json.loads(json.dumps(value))

    def inject_message(self, content, role="user", *, session_key=None,
                       origin=None):
        if session_key is not None:
            if session_key not in self.live_keys:
                return False                 # no live session has that key
            where = {"session_key": session_key}
        else:
            where = dict(origin or {})
        self.injected.append((content, where))
        if self.on_inject:
            self.on_inject(content, where)
        return self.inject_result

    def _gateway_injection_allowed(self):
        return self.allowed

    def current_cron_execution(self):
        return _CRON.get()

    # -- driving it, as Hermes would --
    def call(self, tool, chat, args=None):
        out = in_turn(chat, self.tools[tool]["handler"], args or {})
        try:
            return json.loads(out)
        except (TypeError, ValueError):
            return out

    def cron_call(self, tool, job_id, args=None):
        """A tool call made by the agent of a cron run of `job_id`."""
        out = in_cron(job_id, self.tools[tool]["handler"], args or {})
        try:
            return json.loads(out)
        except (TypeError, ValueError):
            return out

    def turn(self, chat, session_id, user_message="", first=False, end=True):
        """A turn in `chat`: what every pre_llm_call hook returns. With end
        (the default) the turn also finishes, as Hermes ends every run:
        on_session_end. end=False leaves it running."""
        out = [in_turn(chat, cb, session_id=session_id, task_id="t",
                       turn_id="u", user_message=user_message,
                       conversation_history=[], is_first_turn=first,
                       model="m",
                       platform=chat.get("platform") or chat.get("source"),
                       parent_session_id=None,
                       sender_id=chat.get("user_id"))
               for cb in self.hooks.get("pre_llm_call", [])]
        if end:
            self.end_turn(chat, session_id)
        return out

    def end_turn(self, chat, session_id, interrupted=False):
        """The end of a run in `chat`: on_session_end, completed or not."""
        for cb in self.hooks.get("on_session_end", []):
            in_turn(chat, cb, session_id=session_id, completed=not interrupted,
                    interrupted=interrupted, model="m",
                    platform=chat.get("platform") or chat.get("source"))

    def ids_injected(self):
        return [m for c, _ in self.injected
                for m in re.findall(r'\sid="([^"]+)"', c)]


_n = 0


def load(url, token="t"):
    """A fresh copy of the plugin module, as Hermes imports one per profile."""
    global _n
    _n += 1
    os.environ["A2A_URL"], os.environ["A2A_TOKEN"] = url, token
    spec = importlib.util.spec_from_file_location(f"hermes_a2a_{_n}", CLIENT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.GATE_POLL_S = 0.05
    mod.RECONNECT_S = 0.1
    mod.UNREGISTERED_S = 0.2
    mod.ACK_RETRY_MIN_S = 0.05
    mod.ACK_RETRY_MAX_S = 0.2
    return mod


def start(mod, ctx, home=None):
    """register(ctx) the way Hermes calls it: under the profile's home — a
    fresh one unless given (a restart of the same bot)."""
    home = home or tempfile.mkdtemp(prefix="a2a-hermes-home-")

    def inner():
        _HOME.set(home)
        return mod.register(ctx)
    return contextvars.copy_context().run(inner)


def stop(ctx):
    for cb in ctx.unload:
        cb()


GROUP = {"platform": "x", "chat_id": "-100", "chat_type": "group",
         "thread_id": "", "user_id": "alice", "scope_id": ""}
ALICE = GROUP
BOB = dict(GROUP, user_id="bob")
TOPIC = dict(GROUP, thread_id="7")
ELSEWHERE = dict(GROUP, chat_id="-200")
CLI = {"platform": "cli", "chat_id": "", "chat_type": "", "thread_id": "",
       "user_id": "alice", "scope_id": ""}
ON = {"enabled": True, "route": GROUP,
      "owner": {"platform": "x", "user_id": "alice"}}
# Conversations in the Hermes desktop app: a key, and the app's own id.
DESK = {"source": "desktop", "session_key": "20261013_120000_aaaaaa",
        "ui": "a1b2c3d4"}
DESK2 = {"source": "desktop", "session_key": "20261013_120500_bbbbbb",
         "ui": "e5f6a7b8"}
TUI = {"source": "tui", "session_key": "20261013_121000_eeeeee",
       "ui": "0a0b0c0d"}
DESK_ROUTE = {"surface": "desktop", "session_key": DESK["session_key"],
              "ui_session_id": DESK["ui"], "source": "desktop"}
DESK_ON = {"enabled": True, "route": DESK_ROUTE}
TUI_ROUTE = {"surface": "desktop", "session_key": TUI["session_key"],
             "ui_session_id": TUI["ui"], "source": "tui"}
# A chat on a Hermes that runs its chats in a gateway: what gateway/run.py
# _set_session_env binds for a local session. Platform "local", the session id
# as the chat id, a route key, and NO source and NO app id. `surface` is what
# hermes_cli.plugin_session.session_surface() answers from the session's policy.
GW_ID = "20261106_090000_gggggg"
GW_KEY = f"agent:main:local:dm:{GW_ID}"
GW = {"platform": "local", "chat_id": GW_ID, "chat_type": "dm",
      "user_id": "owner", "session_key": GW_KEY, "surface": "desktop"}
GW_TUI = dict(GW, surface="tui")
GW_CLI = dict(GW, surface="cli")
GW_ACP = dict(GW, surface="acp")
# A turn with no session policy: session_surface() falls back to the platform.
GW_BARE = dict(GW, surface="")
GW_OTHER = dict(GW, chat_id="20261106_091000_hhhhhh",
                session_key="agent:main:local:dm:20261106_091000_hhhhhh")
GW_ROUTE = {"surface": "desktop", "session_key": GW_ID, "ui_session_id": "",
            "source": "desktop", "gateway_key": GW_KEY}


def msg(i, text="hello"):
    return {"id": i, "channel": "ops", "sender": "peer", "text": text,
            "audience": ["bot"], "addressed": []}


def main() -> int:
    codex_src = CODEX.read_text()
    codex_tools = re.findall(r'^    \("([a-z_][a-z0-9_]*)",',
                             codex_src[codex_src.index("TOOLS = ["):], re.M)
    manifest_tools = re.findall(
        r"^  - ([a-z0-9_]+)$",
        MANIFEST.read_text().split("provides_tools:", 1)[1]
        .split("provides_hooks:", 1)[0], re.M)

    # --- registration -------------------------------------------------------
    fb = FakeBroker()
    mod = load(fb.url)
    ctx = Ctx("bot")
    start(mod, ctx)
    check("registers the shared vocabulary — the same tools as Codex, so an "
          "agent need not know which harness answered",
          sorted(ctx.tools) == sorted(codex_tools),
          f"only hermes: {sorted(set(ctx.tools) - set(codex_tools))}; "
          f"missing: {sorted(set(codex_tools) - set(ctx.tools))}")
    check("and plugin.yaml declares exactly what is registered",
          sorted(manifest_tools) == sorted(ctx.tools), str(manifest_tools))
    check("hooks pre_llm_call (acks and the brief) and registers an "
          "on_unload", "pre_llm_call" in ctx.hooks and ctx.unload,
          f"{ctx.hooks} {ctx.unload}")
    check("no tool carries a check_fn — Hermes caches availability per "
          "profile, so hiding per chat could hide the route chat's tools; "
          "the handler is the gate",
          all(t["check_fn"] is None for t in ctx.tools.values()), "")
    time.sleep(0.5)
    check("SILENT with no route: zero broker requests — the plugin loads in "
          "every chat and process of the bot, and nobody has asked",
          fb.calls == [], str(fb.calls))
    st = ctx.call("a2a_channel_status", ALICE)
    check("asked what is wrong, it says a2a is off first, and leaves the "
          "decision to the user",
          "a2a is off" in (st.get("next_step") or "")
          and "enable_a2a_here" in st["next_step"]
          and "user" in st["next_step"], str(st.get("next_step")))
    refused = ctx.call("list_channels", ALICE)
    check("while off, the tools refuse — no route, no owner",
          "a2a is off" in str(refused.get("error")), str(refused))
    os.environ["A2A_CODEX_SOCK"] = ""
    # Codex's identity store and log, kept out of the real ~/.codex.
    os.environ["CODEX_HOME"] = tempfile.mkdtemp(prefix="a2a-hermes-cx-")
    spec = importlib.util.spec_from_file_location("hermes_vs_codex", CODEX)
    cx = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cx)
    cx.api = lambda m, p, body=None, timeout=30: (
        {"agent": "x", "stations": ["s"], "registered": True} if p == "/me"
        else {"channels": []})
    cx_status = json.loads(cx._status({}))
    check("a2a_channel_status answers with the same top-level keys as "
          "Codex's, so an agent reading it need not know its harness",
          sorted(st) == sorted(cx_status),
          f"hermes {sorted(st)} vs codex {sorted(cx_status)}")
    check("and the push block carries the fields that say whether delivery "
          "is alive",
          {"enabled", "stream_connected", "stale", "last_error",
           "delivered_this_session"} <= set(st["push"]), str(st["push"]))
    stop(ctx)
    fb.close()

    # --- no credentials -----------------------------------------------------
    mod0 = load("", token="")
    c0 = Ctx("bot")
    start(mod0, c0)
    check("no url or token: ONLY a2a_channel_status is registered, no hook, "
          "no thread", list(c0.tools) == ["a2a_channel_status"]
          and not c0.hooks and not c0.unload, str(list(c0.tools)))
    st = c0.call("a2a_channel_status", ALICE)
    check("and it says what is missing and how to get it",
          "no broker url or token" in (st.get("next_step") or "")
          and "reinstall" in st["next_step"], str(st.get("next_step")))

    # --- no gateway, generic profile, injection not allowed -----------------
    for label, ctxkw in (
            ("a route but NO gateway in this process (CLI, TUI, cron)",
             dict(profile="bot", gateway=False)),
            ("a route but the gateway may not inject for this plugin",
             dict(profile="bot", allowed=False)),
            ("the DEFAULT profile, whose name is no agent id",
             dict(profile="default"))):
        fb = FakeBroker()
        m = load(fb.url)
        c = Ctx(config=ON, **ctxkw)
        start(m, c)
        time.sleep(0.5)
        check(f"{label} → zero broker requests, the stream never claimed",
              fb.calls == [], str(fb.calls))
        st = c.call("a2a_channel_status", ALICE)
        step = st.get("next_step") or ""
        # The default profile's fix is the installer, which asks for an id.
        want = {"profile": "allow_gateway_injection",
                "default": "/install | python3"}
        key = ("default" if ctxkw.get("profile") == "default"
               else "profile" if ctxkw.get("allowed") is False else None)
        if key:
            check(f"  and status names the fix ({want[key]})",
                  want[key] in step, step)
        else:
            check("  and status says this process is not the gateway",
                  "not the bot's gateway" in step, step)
        stop(c)
        fb.close()

    # --- pinning and the owner ------------------------------------------------
    fb = FakeBroker()
    mod = load(fb.url)
    ctx = Ctx("bot")
    start(mod, ctx)
    out = ctx.call("enable_a2a_here", CLI, {"enabled": True})
    check("enabling from the CLI is refused — a2a runs in a messaging chat",
          "error" in out and not ctx.saved.get("enabled"), str(out))
    out = ctx.call("enable_a2a_here", dict(GROUP, user_id=""),
                   {"enabled": True})
    check("enabling from a turn with no user id is refused — nobody could "
          "own it", "error" in out and not ctx.saved.get("enabled"), str(out))
    out = ctx.call("enable_a2a_here", ALICE, {"enabled": True})
    check("alice says 'enable a2a here' in the group: on, and the route is "
          "EXACTLY that turn's session", out.get("enabled") is True
          and ctx.saved.get("route") == GROUP
          and ctx.saved.get("enabled") is True, str(ctx.saved))
    check("and alice is its owner",
          ctx.saved.get("owner") == {"platform": "x", "user_id": "alice"},
          str(ctx.saved.get("owner")))
    check("it connects at once, no restart",
          until(lambda: any(c == "/stream" for c in fb.calls), 3),
          str(fb.calls))

    check("two chats are one route only if chat AND thread match",
          mod.same_chat(GROUP, dict(GROUP, user_id="bob", chat_type="x"))
          and not mod.same_chat(GROUP, TOPIC)
          and not mod.same_chat(GROUP, ELSEWHERE), "")

    before = len(fb.calls)
    gated = sorted(set(ctx.tools) - mod.UNGATED)
    bob_out = {t: ctx.call(t, BOB, {"name": "ops", "text": "x", "to": "y",
                                    "ids": ["z"], "uri": "md://x",
                                    "new_id": "evil", "agent_id": "y",
                                    "broadcast_id": "b", "bid": "claim",
                                    "channel": "ops", "filename": "a.md",
                                    "content": "c"})
               for t in gated}
    check("bob, IN THE SAME GROUP, is refused by every a2a tool — he cannot "
          "drive this bot's a2a identity",
          all("only the user who turned a2a on" in str(v.get("error"))
              for v in bob_out.values()),
          str({k: v for k, v in bob_out.items()
               if "only the user" not in str(v.get("error"))}))
    check("and none of his calls reached the broker",
          fb.calls[before:] == [], str(fb.calls[before:]))
    for label, chat in (("another thread of the same group", TOPIC),
                        ("another chat", ELSEWHERE)):
        out = ctx.call("list_channels", chat)
        check(f"alice herself is refused in {label}",
              "error" in out, str(out))
    out = ctx.call("list_channels", ALICE)
    check("alice, in the route chat, gets through",
          isinstance(out, dict) and "error" not in out, str(out))
    out = ctx.call("enable_a2a_here", BOB, {"enabled": False})
    check("bob cannot turn it off", "error" in out
          and ctx.saved.get("enabled") is True, str(out))
    out = ctx.call("enable_a2a_here", dict(ELSEWHERE, user_id="bob"),
                   {"enabled": True})
    check("nor move it to his own chat", "error" in out
          and ctx.saved.get("route") == GROUP, str(out))

    # --- lifecycle: reserved → scheduled → observed → acked ------------------
    until(lambda: mod_state(ctx_inst(ctx))["connected"], 3)
    fb.live.put(msg("m1", "first"))
    check("a message is injected into the route chat, as that chat's turn",
          until(lambda: "m1" in ctx.ids_injected())
          and ctx.injected[-1][1].get("chat_id") == "-100"
          and ctx.injected[-1][1].get("user_id") == "alice",
          str(ctx.injected[-1:]))
    time.sleep(0.4)
    check("NOT acked on inject_message's True — scheduled is not run",
          "m1" not in fb.acked, str(fb.acked))
    out = ctx.call("enable_a2a_here", dict(ELSEWHERE), {"enabled": True})
    check("moving the route is refused while a message is still settling",
          "settling" in str(out.get("error")) and ctx.saved["route"] == GROUP,
          str(out))
    out = ctx.call("enable_a2a_here", ALICE, {"enabled": False})
    check("and so is turning it off", "settling" in str(out.get("error"))
          and ctx.saved["enabled"] is True, str(out))
    content = ctx.injected[-1][0]
    ctx.turn(dict(BOB, user_id="alice", chat_id="-999"), "s-other", content)
    time.sleep(0.3)
    check("a turn in ANOTHER chat quoting the envelope does not count",
          "m1" not in fb.acked, str(fb.acked))
    ctx.turn(GROUP, "s1", content)
    check("the turn that carries it is seen, and the message acked",
          until(lambda: "m1" in fb.acked), str(fb.acked))
    check("  as the id it arrived under",
          ("/ack", "bot") in fb.agents, str(fb.agents[-4:]))

    # --- the race: the turn starts before inject_message returns -----------
    inst = ctx_inst(ctx)
    ctx.on_inject = lambda content, origin: ctx.turn(origin, "s-race",
                                                    content)
    fb.live.put(msg("m2", "racing"))
    check("a turn that fires pre_llm_call BEFORE inject_message returns is "
          "still seen and acked — the id was reserved first",
          until(lambda: "m2" in fb.acked), str(fb.acked))
    ctx.on_inject = None

    # --- refused injection ------------------------------------------------------
    ctx.inject_result = False
    streams = fb.streams
    fb.live.put(msg("m3", "refused"))
    check("a refused injection releases the reservation and acks nothing",
          until(lambda: "m3" in ctx.ids_injected())
          and until(lambda: "m3" not in inst.deliveries)
          and "m3" not in fb.acked, str(inst.deliveries))
    check("the stream is reopened, so the broker offers it again",
          until(lambda: fb.streams > streams)
          and until(lambda: ctx.ids_injected().count("m3") >= 2),
          f"streams {streams}→{fb.streams}")
    ctx.inject_result = True
    check("and once the gateway accepts, it is injected again",
          until(lambda: inst.deliveries.get("m3", {}).get("state")
                == "scheduled"), str(inst.deliveries.get("m3")))
    ctx.turn(GROUP, "s1", ctx.injected[-1][0])
    check("  and acked when seen", until(lambda: "m3" in fb.acked),
          str(fb.acked))

    # --- an ack that fails retries on its own clock ---------------------------
    settle()
    fb.quiet.set()                             # no keepalives, no new lines
    fb.fail_acks = 2
    fb.live.put(msg("m4", "flaky ack"))
    until(lambda: "m4" in ctx.ids_injected())
    ctx.turn(GROUP, "s1", ctx.injected[-1][0])
    check("a failed ack is retried with NO further message arriving",
          until(lambda: "m4" in fb.acked) and fb.fail_acks == 0,
          f"acked={fb.acked} fail_acks={fb.fail_acks}")
    fb.quiet.clear()

    # --- the brief: once per session, route chat only ---------------------------
    first = ctx.turn(GROUP, "s-new", "hi")
    again = ctx.turn(GROUP, "s-new", "and again")
    other = ctx.turn(dict(ELSEWHERE), "s-elsewhere", "hi", first=True)
    second = ctx.turn(GROUP, "s-newer", "hi")
    check("a new session in the route chat is briefed",
          "ADDRESSING IS AN ARGUMENT" in str(first), str(first)[:80])
    check("once — not on its next turn", again == [None], str(again)[:80])
    check("never in another chat of the bot", other == [None],
          str(other)[:80])
    check("and the next session is briefed again",
          "ADDRESSING IS AN ARGUMENT" in str(second), str(second)[:80])
    check("the brief says a chat reply does not reach the other agent",
          "NOT the agent that wrote" in str(first), "")

    # --- rename: in flight is acked as the id that owns it --------------------
    fb.me_agents = ["other"]
    fb.live.put(msg("m5", "before adopting"))
    until(lambda: "m5" in ctx.ids_injected())
    until(lambda: inst.deliveries.get("m5", {}).get("state") == "scheduled")
    out = ctx.call("rename_me", ALICE, {"new_id": "other"})
    check("rename_me to an id this token already owns ADOPTS it",
          out.get("adopted") is True and ctx.saved.get("agent") == "other",
          str(out))
    check("the stream reconnects as the new id",
          until(lambda: ("/stream", "other") in fb.agents), str(fb.agents[-5:]))
    ctx.turn(GROUP, "s1", [c for c, _ in ctx.injected if 'id="m5"' in c][0])
    check("a message that arrived before adopting is acked as the OLD id — "
          "the old agent still exists and the receipt is its",
          until(lambda: "m5" in fb.acked)
          and ("/ack", "bot") in fb.agents[-8:], str(fb.agents[-8:]))
    fb.me_agents = []
    settle()
    fb.quiet.set()
    fb.live.put(msg("m6", "before renaming"))
    until(lambda: "m6" in ctx.ids_injected())
    until(lambda: inst.deliveries.get("m6", {}).get("state") == "scheduled")
    out = ctx.call("rename_me", ALICE, {"new_id": "renamed"})
    ctx.turn(GROUP, "s1", [c for c, _ in ctx.injected if 'id="m6"' in c][0])
    check("after a real RENAME (the receipts move with it) it is acked as "
          "the NEW id",
          until(lambda: "m6" in fb.acked)
          and ("/ack", "renamed") in fb.agents, str(fb.agents[-8:]))
    fb.quiet.clear()

    # --- off stops what is running ----------------------------------------------
    check("after the rename the stream reconnects as the new id",
          until(lambda: ("/stream", "renamed") in fb.agents),
          str(fb.agents[-5:]))
    until(lambda: inst.state["connected"])
    settle()
    fb.quiet.set()                    # the next line on the wire is m7
    out = ctx.call("enable_a2a_here", ALICE, {"enabled": False})
    check("alice turns it off (nothing settling)",
          out.get("enabled") is False and ctx.saved["enabled"] is False,
          str(out))
    fb.live.put(msg("m7", "after off"))
    check("the stream closes", until(lambda: not inst.state["connected"]),
          str(inst.state))
    time.sleep(0.4)
    check("and a message arriving after that is neither injected nor acked",
          "m7" not in ctx.ids_injected() and "m7" not in fb.acked,
          str(ctx.ids_injected()))
    fb.quiet.clear()
    streams = fb.streams
    ctx.call("enable_a2a_here", ALICE, {"enabled": True})
    check("on again: the broker hands that same message over",
          until(lambda: "m7" in ctx.ids_injected())
          and fb.streams > streams, str(ctx.ids_injected()))
    ctx.turn(GROUP, "s1", ctx.injected[-1][0])
    until(lambda: "m7" in fb.acked)

    # --- accepted but never seen: reopen, the broker sends it again ----------
    mod.T_UNSEEN = 0.5
    streams = fb.streams
    fb.live.put(msg("m8", "lost in a queue"))
    check("a message the gateway accepted and no turn ever showed is taken "
          "back: the stream is reopened and the broker re-sends it, and it is "
          "injected again",
          until(lambda: ctx.ids_injected().count("m8") >= 2, 6)
          and fb.streams > streams,
          f"injected {ctx.ids_injected().count('m8')}x, streams "
          f"{streams}→{fb.streams}")
    for c, _ in [x for x in ctx.injected if 'id="m8"' in x[0]]:
        ctx.turn(GROUP, "s1", c)            # both copies end up seen
    check("  and, seen twice, it is acked ONCE",
          until(lambda: "m8" in fb.acked) and fb.acked.count("m8") == 1,
          str(fb.acked))
    mod.T_UNSEEN = 480.0

    # --- unload ------------------------------------------------------------------
    threads = list(inst._threads)
    stop(ctx)
    check("unload stops both threads",
          until(lambda: not any(t.is_alive() for t in threads), 5),
          str([t.name for t in threads if t.is_alive()]))
    fb.close()

    # --- two bots in one process share nothing -----------------------------------
    fa, fbb = FakeBroker(), FakeBroker()
    ma, mb = load(fa.url), load(fbb.url)
    ca = Ctx("alpha", config=ON)
    cb = Ctx("beta", config=dict(ON, route=ELSEWHERE))
    ia, ib = start(ma, ca), start(mb, cb)
    check("two profiles stream as two ids",
          until(lambda: ("/stream", "alpha") in fa.agents
                and ("/stream", "beta") in fbb.agents),
          f"{fa.agents} / {fbb.agents}")
    fa.live.put(msg("a1", "for alpha"))
    check("a message for one is injected into its own route only",
          until(lambda: "a1" in ca.ids_injected())
          and ca.injected[-1][1]["chat_id"] == "-100"
          and not cb.injected and "a1" not in ib.deliveries,
          f"{ca.injected} / {cb.injected}")
    check("and their switches, routes and delivery tables are separate",
          ia.route != ib.route and ia.deliveries is not ib.deliveries, "")
    stop(ca)
    stop(cb)
    fa.close()
    fbb.close()

    served_artifact()
    desktop()
    gateway_chats()
    hold()
    serve_and_gateway()
    tui_route()
    cloned()
    own_state()
    doctor()
    cron()
    propose()
    collision()

    print()
    for f in fails:
        print("FAIL", f)
    print("FAILED" if fails else
          "PASS — one chat or one app conversation, nothing acked until a "
          "turn has seen it")
    return 1 if fails else 0


def _no_tui_gateway():
    for name in ("tui_gateway.server", "tui_gateway"):
        sys.modules.pop(name, None)


def hold_in_table(sessions: dict):
    """Hermes's session table in THIS process (tui_gateway.server._sessions,
    runtime id → record), holding `sessions` — what the injector matches a
    session_key against, and what the plugin reads to know it serves one."""
    srv = types.ModuleType("tui_gateway.server")
    srv._sessions_lock = threading.Lock()
    srv._sessions = dict(sessions)
    pkg = types.ModuleType("tui_gateway")
    pkg.server = srv
    sys.modules.update({"tui_gateway": pkg, "tui_gateway.server": srv})
    return srv


def desktop() -> None:
    """A conversation in the Hermes DESKTOP APP as the route.

    The app's backend (`hermes serve`, HERMES_DESKTOP set) publishes Hermes's
    TUI/desktop injector, which queues text on a live session by its key. The
    fake Ctx accepts a key only while it is in `live_keys` — open in the app.
    """
    saved = os.environ.get("HERMES_DESKTOP")
    os.environ["HERMES_DESKTOP"] = "1"
    try:
        _desktop_route()
        _desktop_hosts()
        _desktop_owner()
    finally:
        _no_tui_gateway()
        if saved is None:
            os.environ.pop("HERMES_DESKTOP", None)
        else:
            os.environ["HERMES_DESKTOP"] = saved


class FakeGateway:
    """A Hermes that runs its chats in a gateway, as the plugin's client sees
    it: discovery (which starts nothing), Hermes's own client library, and the
    chat receipt it writes into the bot's state.db. Hermes takes plugin
    messages only for a LOADED chat, so opening one puts its key in `live_keys`
    — and a chat from before the gateway has no receipt until then."""

    def __init__(self, ctx, home):
        self.ctx, self.home = ctx, home
        self.calls: list = []
        self.state = "ready"
        self.refuse = ""            # session.resume refuses with this
        self.moved: dict = {}       # an id Hermes answers under another
        self.connects: list = []

    def discover(self, home):
        self.calls.append(("discover", Path(home).name))
        return types.SimpleNamespace(state=self.state, endpoint="endpoint")

    @contextlib.asynccontextmanager
    async def connect(self, endpoint=None):
        self.connects.append(endpoint)
        yield self

    async def rpc(self, method, **params):
        self.calls.append((method, params))
        if method != "session.resume":
            return {"detached": True}
        if self.refuse:
            raise RuntimeError(self.refuse)
        sid = self.moved.get(params["session_id"], params["session_id"])
        key = f"agent:main:local:dm:{sid}"
        con = sqlite3.connect(Path(self.home) / "state.db")
        con.execute("CREATE TABLE IF NOT EXISTS state_meta "
                    "(key TEXT PRIMARY KEY, value TEXT)")
        con.execute("INSERT OR REPLACE INTO state_meta VALUES (?, ?)",
                    (f"gateway.local_policy.v1:{sid}",
                     json.dumps({"session_id": sid, "route": key})))
        con.commit()
        con.close()
        self.ctx.live_keys = set(self.ctx.live_keys) | {key}
        return {"session_id": sid, "subscription_id": "sub-1"}

    def rpcs(self):
        return [c for c in self.calls if c[0] != "discover"]


def gateway_hermes(on: bool):
    """Launch on a Hermes that runs its chats in a gateway, or one that does
    not: the modules that tell, and the ones it opens a chat with."""
    names = ("hermes_cli", "hermes_cli.plugin_session",
             "hermes_cli.gateway_runtime_cli", "hermes_cli.gateway_client",
             "hermes_cli.gateway_runtime")
    for name in names:
        sys.modules.pop(name, None)
    if not on:
        return
    pkg = types.ModuleType("hermes_cli")
    pkg.__path__ = []
    pkg.__version__ = "0.23.0"
    surface = types.ModuleType("hermes_cli.plugin_session")
    surface.session_surface = lambda: (_TURN.get().get("surface")
                                       or _TURN.get().get("platform") or "")
    ensure = types.ModuleType("hermes_cli.gateway_runtime_cli")
    ensure.cmd_gateway_ensure = lambda args: 0
    sys.modules.update({
        "hermes_cli": pkg, "hermes_cli.plugin_session": surface,
        "hermes_cli.gateway_runtime_cli": ensure,
        "hermes_cli.gateway_client": types.ModuleType("hermes_cli.gateway_client"),
        "hermes_cli.gateway_runtime":
            types.ModuleType("hermes_cli.gateway_runtime")})


def on_gateway(state=None, gateway=True, home=None):
    """A bot launched on a gateway Hermes: (broker, plugin, ctx, gateway)."""
    fb = FakeBroker()
    mod = load(fb.url)
    mod.PEEK_S = 0.3
    ctx = Ctx("bot", gateway=gateway, tui=False, state=state)
    home = home or tempfile.mkdtemp(prefix="a2a-hermes-home-")
    gw = FakeGateway(ctx, home)
    sys.modules["hermes_cli.gateway_client"].connect_gateway = gw.connect
    sys.modules["hermes_cli.gateway_runtime"].discover_gateway_endpoint = (
        gw.discover)
    start(mod, ctx, home)
    return fb, mod, ctx, gw


def gateway_chats() -> None:
    """A Hermes that runs its chats in a gateway (v0.23.0, some v0.22.x).

    Desktop runs `hermes gateway ensure`, so a chat's turns run in the gateway
    process: its injector, no TUI injector, and turns that look like GW above.
    The stubs live only here, so every other scenario in this file is an
    older Hermes.
    """
    hermes_constants.set_hermes_home_override = lambda path: path
    hermes_constants.reset_hermes_home_override = lambda token: None
    gateway_hermes(True)
    try:
        _gateway_chat()
        _gateway_working_bot()
        _gateway_closed()
        _gateway_restart()
        _any_hermes()
    finally:
        gateway_hermes(False)
    _older_dashboard()


def _gateway_chat() -> None:
    fb, mod, ctx, gw = on_gateway()
    ctx.live_keys = {GW_KEY}
    inst = ctx_inst(ctx)

    for name, turn in (("the classic CLI", GW_CLI), ("an editor (ACP)", GW_ACP),
                       ("a turn whose client Hermes did not name", GW_BARE)):
        out = ctx.call("enable_a2a_here", turn, {"enabled": True})
        check(f"gateway: {name} runs in the gateway too, and a2a cannot be "
              "turned on there", "error" in out and not ctx.saved.get("route"),
              str(out))

    out = ctx.call("enable_a2a_here", GW, {"enabled": True})
    check("gateway: 'enable a2a here' in a chat is accepted — it would refuse "
          "every chat otherwise, since no session source is bound",
          out.get("enabled") is True, str(out))
    check("gateway: the route holds the chat's own id, and the key the "
          "gateway delivers by", ctx.saved.get("route") == GW_ROUTE,
          str(ctx.saved.get("route")))
    check("gateway: the stream opens with no TUI injector at all",
          until(lambda: "/stream" in fb.calls), str(fb.calls))
    check("gateway: and no hold: nothing stays attached to the chat",
          inst.hold["held"] is False and gw.connects == [], str(inst.hold))

    fb.live.put(msg("g1"))
    check("gateway: a message goes in by the gateway's key, with nothing "
          "opened: the chat is loaded",
          until(lambda: "g1" in ctx.ids_injected())
          and ctx.injected[-1][1] == {"session_key": GW_KEY}
          and gw.rpcs() == [], f"{ctx.injected[-1:]} {gw.rpcs()}")
    content = ctx.injected[-1][0]
    ctx.turn(GW_OTHER, "s9", content)
    time.sleep(0.3)
    check("gateway: a turn in another chat does not count",
          "g1" not in fb.acked, str(fb.acked))
    ctx.turn(GW, "s1", content)
    check("gateway: a turn in the route shows it: acked",
          until(lambda: "g1" in fb.acked), str(fb.acked))

    fb.live.put(msg("g2"))
    until(lambda: "g2" in ctx.ids_injected())
    ctx.turn(GW_BARE, "s1", ctx.injected[-1][0])
    check("gateway: a turn with no named client is still the route's, so an "
          "injected message is never left unacked",
          until(lambda: "g2" in fb.acked), str(fb.acked))

    for name, turn in (("Desktop", GW), ("a TUI on the same chat", GW_TUI)):
        who = ctx.call("whoami", turn)
        check(f"gateway: the a2a tools work from {name}",
              "error" not in json.dumps(who)[:40], str(who)[:200])
    for name, turn in (("the classic CLI", dict(GW_CLI, chat_id="c",
                                                session_key="k")),
                       ("another chat", GW_OTHER)):
        who = ctx.call("whoami", turn)
        check(f"gateway: and refuse from {name}",
              isinstance(who, dict) and "error" in who, str(who)[:200])

    st = ctx.call("a2a_channel_status", GW)
    check("gateway: the doctor reports the Hermes version and the path",
          st["push"].get("hermes") == {"version": "0.23.0", "path": "gateway"},
          str(st["push"].get("hermes")))
    host = next(c for c in st["checks"] if c["check"] == "push_host")
    check("gateway: and finds delivery healthy", host["ok"] is True, str(host))
    stop(ctx)
    settle()
    fb.close()


def _gateway_working_bot() -> None:
    """The case that matters most: a bot set up on an older Hermes, whose
    route is all it has, after Hermes was updated. Nobody opens it, nobody
    types, and nobody says "enable a2a here"."""
    saved = {"surface": "desktop", "session_key": GW_ID,
             "ui_session_id": "a1b2", "source": "desktop"}
    fb, mod, ctx, gw = on_gateway({"enabled": True, "route": saved})
    check("working bot: the stream opens with no turn and nobody there",
          until(lambda: "/stream" in fb.calls), str(fb.calls))
    fb.live.put(msg("w1"))
    check("working bot: a message reaches it, by the key the gateway gave the "
          "chat", until(lambda: "w1" in ctx.ids_injected())
          and ctx.injected[-1][1] == {"session_key": GW_KEY},
          str(ctx.injected[-1:]))
    check("working bot: it opened the chat as `hermes sessions adopt` does: "
          "resume without history, then a plain detach, which arms no close",
          gw.rpcs() == [("session.resume", {"session_id": GW_ID,
                                            "omit_messages": True}),
                        ("session.detach", {"session_id": GW_ID,
                                            "subscription_id": "sub-1"})],
          str(gw.rpcs()))
    check("working bot: it dialled a gateway it discovered, and never one it "
          "would have to start", gw.connects == ["endpoint"], str(gw.connects))
    check("working bot: the route keeps what it had and gains the key",
          ctx.saved.get("route") == dict(saved, gateway_key=GW_KEY),
          str(ctx.saved.get("route")))
    ctx.turn(GW, "s1", ctx.injected[-1][0])
    check("working bot: and the turn it started acks it",
          until(lambda: "w1" in fb.acked), str(fb.acked))
    stop(ctx)
    settle()
    fb.close()

    fb, mod, ctx, gw = on_gateway({"enabled": True, "route": saved})
    gw.moved = {GW_ID: "20261106_099999_tiptip"}
    until(lambda: "/stream" in fb.calls)
    fb.live.put(msg("w2"))
    check("working bot: a chat Hermes answers under another id is followed",
          until(lambda: "w2" in ctx.ids_injected())
          and ctx.saved["route"]["session_key"] == "20261106_099999_tiptip",
          str(ctx.saved.get("route")))
    stop(ctx)
    settle()
    fb.close()


def _gateway_closed() -> None:
    """Hermes closes a chat nobody views, then refuses plugin messages into
    it (gateway/run_plugin_injection.py _plugin_local_session)."""
    fb, mod, ctx, gw = on_gateway({"enabled": True, "route": GW_ROUTE})
    inst = ctx_inst(ctx)
    until(lambda: "/stream" in fb.calls)
    fb.live.put(msg("c1", "while it was closed"))
    check("closed: a chat Hermes closed is opened again and delivered, with "
          "nobody there", until(lambda: "c1" in ctx.ids_injected())
          and inst._closed_since is None, str(ctx.ids_injected()))
    stop(ctx)
    settle()
    fb.close()

    fb, mod, ctx, gw = on_gateway({"enabled": True, "route": GW_ROUTE})
    inst = ctx_inst(ctx)
    gw.refuse = "launch_credentials_unavailable"
    until(lambda: "/stream" in fb.calls)
    fb.live.put(msg("c2"))
    check("refused: what Hermes will not open counts as closed: nothing "
          "delivered, nothing acked",
          until(lambda: inst._closed_since is not None)
          and "c2" not in ctx.ids_injected() and "c2" not in fb.acked,
          f"{ctx.ids_injected()} {fb.acked}")
    st = ctx.call("a2a_channel_status", GW)
    check("refused: the doctor says why",
          "launch_credentials_unavailable" in (st.get("next_step") or ""),
          str(st.get("next_step")))
    gw.refuse = ""
    check("refused: the peek delivers once Hermes opens it, with no turn",
          until(lambda: "c2" in ctx.ids_injected()), str(ctx.ids_injected()))
    stop(ctx)
    settle()
    fb.close()

    fb, mod, ctx, gw = on_gateway({"enabled": True, "route": GW_ROUTE})
    inst = ctx_inst(ctx)
    gw.state = "starting"
    until(lambda: "/stream" in fb.calls)
    fb.live.put(msg("c3"))
    check("not ready: a gateway still starting is left alone, never dialled "
          "or started", until(lambda: inst._closed_since is not None)
          and gw.connects == [], str(gw.connects))
    stop(ctx)
    settle()
    fb.close()


def _gateway_restart() -> None:
    fb, mod, ctx, gw = on_gateway({"enabled": True, "route": GW_ROUTE})
    ctx.live_keys = {GW_KEY}
    check("restart: a saved route opens its stream with no turn",
          until(lambda: "/stream" in fb.calls), str(fb.calls))
    stop(ctx)
    settle()
    fb.close()

    fb, mod, ctx, gw = on_gateway({"enabled": True, "route": GW_ROUTE},
                                  gateway=False)
    time.sleep(0.3)
    check("restart: and no process but the gateway takes it",
          "/stream" not in fb.calls, str(fb.calls))
    st = ctx.call("a2a_channel_status", GW)
    host = next(c for c in st["checks"] if c["check"] == "push_host")
    check("restart: that process says the gateway delivers it",
          host["ok"] is False and "gateway" in (host["do"] or ""), str(host))
    stop(ctx)
    fb.close()


def _any_hermes() -> None:
    """ONE saved state, launched on whichever Hermes: a gateway one, an older
    one, a gateway one again. Nobody does anything between them."""
    home = tempfile.mkdtemp(prefix="a2a-hermes-home-")
    fb, mod, ctx, gw = on_gateway({"enabled": True, "route": {
        "surface": "desktop", "session_key": GW_ID, "ui_session_id": "a1b2",
        "source": "desktop"}}, home=home)
    until(lambda: "/stream" in fb.calls)
    fb.live.put(msg("v1"))
    check("any Hermes: on a gateway, by the gateway's key",
          until(lambda: "v1" in ctx.ids_injected())
          and ctx.injected[-1][1] == {"session_key": GW_KEY},
          str(ctx.injected[-1:]))
    ctx.turn(GW, "s1", ctx.injected[-1][0])
    until(lambda: "v1" in fb.acked)
    stop(ctx)
    settle()
    fb.close()
    saved = dict(ctx.saved)

    gateway_hermes(False)
    fb = FakeBroker()
    mod = load(fb.url)
    old = Ctx("bot", gateway=False, tui=True, state=saved)
    old.live_keys = {GW_ID}
    start(mod, old, home)
    old.turn({"source": "desktop", "session_key": GW_ID, "ui": "a1b2"}, "s2",
             "hello")
    check("any Hermes: on an older one the same route opens its stream",
          until(lambda: "/stream" in fb.calls), str(fb.calls))
    fb.live.put(msg("v2"))
    check("any Hermes: and delivers by the conversation's own key",
          until(lambda: "v2" in old.ids_injected())
          and old.injected[-1][1] == {"session_key": GW_ID},
          str(old.injected[-1:]))
    stop(old)
    settle()
    fb.close()
    saved = dict(old.saved)

    gateway_hermes(True)
    fb, mod, ctx, gw = on_gateway(saved, home=home)
    ctx.live_keys = {GW_KEY}
    until(lambda: "/stream" in fb.calls)
    fb.live.put(msg("v3"))
    check("any Hermes: back on a gateway it needs nothing opened, and nobody "
          "said 'enable a2a here' at any point",
          until(lambda: "v3" in ctx.ids_injected())
          and ctx.injected[-1][1] == {"session_key": GW_KEY}
          and gw.rpcs() == [], f"{ctx.injected[-1:]} {gw.rpcs()}")
    stop(ctx)
    settle()
    fb.close()

    gateway_hermes(False)
    fb = FakeBroker()
    mod = load(fb.url)
    plain = Ctx("bot", gateway=True, tui=False, state=saved)
    start(mod, plain, home)
    time.sleep(0.3)
    check("any Hermes: a messaging gateway on a Hermes without `gateway "
          "ensure` never takes a conversation it cannot reach",
          "/stream" not in fb.calls, str(fb.calls))
    stop(plain)
    fb.close()
    gateway_hermes(True)


def _older_dashboard() -> None:
    """A Hermes that had not split hermes_cli.web_server_app out (v0.21.7):
    its dashboard's lifespan lives in hermes_cli.web_server, and the hold must
    work there too, or the floor would have to rise."""
    srv = hold_in_table({})
    srv._methods = {"session.resume": lambda *a: None}
    mod = load("http://127.0.0.1:1")
    try:
        check("floor: no dashboard modules, no dashboard",
              mod._dashboard_server() is None)
        sys.modules["hermes_cli.web_server"] = types.ModuleType(
            "hermes_cli.web_server")
        check("floor: hermes_cli.web_server counts as one",
              mod._dashboard_server() is srv)
    finally:
        sys.modules.pop("hermes_cli.web_server", None)
        _no_tui_gateway()


def _desktop_route() -> None:
    fb = FakeBroker()
    mod = load(fb.url)
    mod.PEEK_S = 0.3
    key = DESK["session_key"]
    ctx = Ctx("bot", gateway=False, tui=True)
    ctx.live_keys = {key}
    start(mod, ctx)
    inst = ctx_inst(ctx)
    time.sleep(0.3)
    check("desktop: off until asked — no broker request", fb.calls == [],
          str(fb.calls))

    out = ctx.call("enable_a2a_here", DESK, {"enabled": True})
    check("desktop: 'enable a2a here' in an app conversation is accepted, "
          "with no user id — the app is the bot's operator",
          out.get("enabled") is True, str(out))
    check("desktop: it pins that conversation by its key and by the app's id "
          "for it", ctx.saved.get("route") == DESK_ROUTE,
          str(ctx.saved.get("route")))
    check("desktop: and the app's backend opens the stream at once",
          until(lambda: "/stream" in fb.calls), str(fb.calls))

    # --- delivery, by key -------------------------------------------------
    fb.live.put(msg("d1"))
    check("desktop: a message is queued on the conversation by its KEY — "
          "never by origin, which is the gateway's",
          until(lambda: "d1" in ctx.ids_injected())
          and ctx.injected[-1][1] == {"session_key": key},
          str(ctx.injected[-1:]))
    content = ctx.injected[-1][0]
    ctx.turn(DESK2, "s9", content)
    time.sleep(0.3)
    check("desktop: a turn in ANOTHER app conversation does not count",
          "d1" not in fb.acked, str(fb.acked))
    ctx.turn(DESK, "s1", content)
    check("desktop: a turn in the route conversation shows it: acked",
          until(lambda: "d1" in fb.acked), str(fb.acked))

    # --- the tools ----------------------------------------------------------
    check("desktop: the a2a tools work in the route conversation",
          "error" not in json.dumps(ctx.call("whoami", DESK))[:40],
          str(ctx.call("whoami", DESK))[:200])
    other = ctx.call("whoami", DESK2)
    chat = ctx.call("whoami", GROUP)
    check("desktop: and refuse in another conversation and in a messaging "
          "chat", isinstance(other, dict) and "error" in other
          and isinstance(chat, dict) and "error" in chat,
          f"{other} / {chat}")

    # --- the brief: once per conversation session ----------------------------
    first = ctx.turn(DESK, "s5", "hello")
    again = ctx.turn(DESK, "s5", "hello")
    check("desktop: the brief comes once per session, here too",
          first and first[0] and "context" in first[0]
          and again == [None], f"{first} / {again}")

    # --- closed in the app: nothing goes in, nothing is lost -------------------
    settle()
    fb.quiet.set()
    ctx.live_keys = set()
    fb.live.put(msg("d2", "while you were away"))
    check("closed: the app refuses it, so it is neither delivered nor acked",
          until(lambda: inst._closed_since is not None)
          and "d2" not in ctx.ids_injected() and "d2" not in fb.acked,
          f"{ctx.ids_injected()} {fb.acked}")
    st = ctx.call("a2a_channel_status", DESK)
    check("closed: status says to open the conversation, and that messages "
          "wait", "not open in the Hermes app" in (st.get("next_step") or ""),
          str(st.get("next_step")))
    streams = fb.streams
    time.sleep(0.8)
    check("closed: the stream stays shut, so the broker keeps new messages "
          "undelivered", fb.streams == streams and not inst.state["connected"],
          f"streams {streams}→{fb.streams}")
    # One past the broker's replay window: only the peek still has it.
    fb.aged.append(msg("d3", "from long ago"))
    ctx.live_keys = {key}
    ctx.turn(DESK, "s1", "back again")
    check("reopened: a turn there shows it open, and what waited arrives — "
          "including one the stream would never offer again",
          until(lambda: {"d2", "d3"} <= set(ctx.ids_injected())),
          str(ctx.ids_injected()))
    for c, _ in [x for x in ctx.injected if 'id="d2"' in x[0]
                 or 'id="d3"' in x[0]]:
        ctx.turn(DESK, "s1", c)
    check("reopened: each is acked once",
          until(lambda: {"d2", "d3"} <= set(fb.acked))
          and fb.acked.count("d2") == 1 and fb.acked.count("d3") == 1,
          str(fb.acked))

    # Closed again, then opened with no turn at all: the peek notices.
    # (Keepalives on for a moment, so the handler of the stream closed above
    # dies on a write instead of taking the next line.)
    fb.quiet.clear()
    settle()
    fb.quiet.set()
    ctx.live_keys = set()
    fb.live.put(msg("d4"))
    check("closed again: a message arriving meanwhile is refused",
          until(lambda: inst._closed_since is not None, 3)
          and "d4" not in ctx.ids_injected(), str(ctx.ids_injected()))
    ctx.live_keys = {key}
    check("reopened: with no turn, the periodic peek finds it open",
          until(lambda: "d4" in ctx.ids_injected(), 4),
          str(ctx.ids_injected()))
    ctx.turn(DESK, "s1", [c for c, _ in ctx.injected if 'id="d4"' in c][0])
    until(lambda: "d4" in fb.acked)

    # --- Hermes compresses the conversation: its key rotates ----------------
    new_key = "20261013_130000_cccccc"
    srv = types.ModuleType("tui_gateway.server")
    srv._sessions_lock = threading.Lock()
    srv._sessions = {DESK["ui"]: {"session_key": new_key}}
    pkg = types.ModuleType("tui_gateway")
    pkg.server = srv
    sys.modules.update({"tui_gateway": pkg, "tui_gateway.server": srv})
    ctx.live_keys = {new_key}
    fb.quiet.clear()
    settle()
    fb.quiet.set()
    fb.live.put(msg("d5"))
    check("compressed: the conversation's new key is found by the app's id, "
          "and the message goes in under it",
          until(lambda: "d5" in ctx.ids_injected())
          and ctx.injected[-1][1] == {"session_key": new_key}
          and (ctx.saved.get("route") or {}).get("session_key") == new_key,
          f"{ctx.injected[-1:]} {ctx.saved.get('route')}")
    ctx.turn(dict(DESK, session_key=new_key), "s1", ctx.injected[-1][0])
    check("compressed: a turn under the new key acks it",
          until(lambda: "d5" in fb.acked), str(fb.acked))
    newer = dict(DESK, session_key="20261013_140000_dddddd")
    ctx.turn(newer, "s1", "x")
    check("compressed: a turn under yet another key, same app id, is followed",
          (ctx.saved.get("route") or {}).get("session_key")
          == newer["session_key"], str(ctx.saved.get("route")))
    _no_tui_gateway()
    stop(ctx)
    fb.close()


def _desktop_hosts() -> None:
    """Exactly one process may hold a bot's stream: the gateway for a chat,
    the app's backend for an app conversation."""
    fb = FakeBroker()
    mod = load(fb.url)
    for label, kw, env, cfg in (
            ("an app route in the bot's GATEWAY",
             dict(gateway=True, tui=False), "1", DESK_ON),
            ("an app route in a TUI process (no HERMES_DESKTOP)",
             dict(gateway=False, tui=True), "", DESK_ON),
            ("a chat route in the APP's backend",
             dict(gateway=False, tui=True), "1", ON)):
        os.environ["HERMES_DESKTOP"] = env
        fb.calls.clear()
        c = Ctx("bot", config=cfg, **kw)
        start(mod, c)
        time.sleep(0.4)
        check(f"host: {label} → zero broker requests", fb.calls == [],
              str(fb.calls))
        stop(c)

    # The backend is the process that SERVES the conversation, whatever its
    # environment says: HERMES_DESKTOP alone left a backend started any other
    # way holding the stream for nobody, and saying nothing about it.
    os.environ["HERMES_DESKTOP"] = ""
    fb.calls.clear()
    c = Ctx("bot", gateway=False, tui=True, config=DESK_ON)
    start(mod, c)
    time.sleep(0.4)
    check("host: the desktop injector with NO HERMES_DESKTOP and no turn of "
          "the conversation yet → still nothing", fb.calls == [],
          str(fb.calls))
    c.turn(TUI, "s-tui")
    time.sleep(0.4)
    check("host: a turn of ANOTHER conversation there (a tui one) does not "
          "make it the route's host", fb.calls == [], str(fb.calls))
    c.turn(DESK, "s-desk")
    check("host: a turn of the route conversation there DOES — the stream "
          "opens at once", until(lambda: "/stream" in fb.calls, 3),
          str(fb.calls))
    held = ctx_inst(c).log_file.read_text().count(
        "not streaming here: this process does not serve")
    check("host: while it waited, it said why in the log — once, not on "
          "every poll", held == 1, f"{held} lines")
    stop(c)

    # Hermes's session table in this process holding the conversation is
    # the same fact, known before any turn: a backend restarted under an
    # open conversation streams without waiting for someone to type.
    fb.calls.clear()
    srv = types.ModuleType("tui_gateway.server")
    srv._sessions_lock = threading.Lock()
    srv._sessions = {DESK["ui"]: {"session_key": DESK["session_key"]}}
    pkg = types.ModuleType("tui_gateway")
    pkg.server = srv
    sys.modules.update({"tui_gateway": pkg, "tui_gateway.server": srv})
    c = Ctx("bot", gateway=False, tui=True, config=DESK_ON)
    start(mod, c)
    check("host: the conversation in THIS process's session table, no turn "
          "and no HERMES_DESKTOP → the stream opens",
          until(lambda: "/stream" in fb.calls, 3), str(fb.calls))
    stop(c)
    _no_tui_gateway()

    fb.calls.clear()
    c = Ctx("bot", gateway=True, tui=False, config=DESK_ON)
    start(mod, c)
    c.turn(DESK, "s-gw")
    time.sleep(0.4)
    check("host: the GATEWAY, even with a route turn, never holds an app "
          "route — it has no desktop injector", fb.calls == [], str(fb.calls))
    stop(c)

    # HERMES_DESKTOP is inherited by every shell the app opens, its terminal
    # pane included (hermes_cli/process_identity.py), so it is no sign: a
    # `hermes --tui` there has the injector and the variable, and not the
    # conversation. It used to take the stream on the variable alone.
    os.environ["HERMES_DESKTOP"] = "1"
    fb.calls.clear()
    c = Ctx("bot", gateway=False, tui=True, config=DESK_ON)
    start(mod, c)
    time.sleep(0.4)
    check("host: HERMES_DESKTOP and the injector, but the conversation not in "
          "this process's table and no turn of it here → zero requests",
          fb.calls == [], str(fb.calls))
    stop(c)

    # The table holding it by KEY under another app id — the injector's own
    # match (inject_tui_session_message) — is the conversation being here.
    fb.calls.clear()
    hold_in_table({"ffff0000": {"session_key": DESK["session_key"]}})
    c = Ctx("bot", gateway=False, tui=True, config=DESK_ON)
    start(mod, c)
    check("host: the conversation in this process's table by its key → the "
          "stream opens", until(lambda: "/stream" in fb.calls, 3),
          str(fb.calls))
    stop(c)
    _no_tui_gateway()
    fb.close()


def _desktop_owner() -> None:
    fb = FakeBroker()
    mod = load(fb.url)
    c = Ctx("bot", gateway=True, tui=True, config=ON)
    c.live_keys = {DESK["session_key"]}
    start(mod, c)
    out = c.call("enable_a2a_here", DESK, {"enabled": True})
    check("owner: the app takes a2a from a chat",
          out.get("enabled") is True
          and (c.saved.get("route") or {}).get("surface") == "desktop",
          str(out))
    check("owner: and the chat's owner is kept, to move it back later",
          c.saved.get("owner") == {"platform": "x", "user_id": "alice"},
          str(c.saved.get("owner")))
    out = c.call("enable_a2a_here", BOB, {"enabled": True})
    check("owner: someone else in the chat cannot take it",
          "error" in out, str(out))
    out = c.call("enable_a2a_here", ALICE, {"enabled": True})
    check("owner: the chat's owner can move it back to their chat",
          out.get("enabled") is True and c.saved.get("route") == GROUP,
          str(out))
    stop(c)

    c = Ctx("bot", gateway=True, tui=True)
    c.live_keys = {DESK["session_key"]}
    start(mod, c)
    c.call("enable_a2a_here", DESK, {"enabled": True})
    out = c.call("enable_a2a_here", BOB, {"enabled": True})
    check("owner: on in the app with no chat owner, nobody in a chat can "
          "take it", "error" in out and "Hermes app" in out["error"],
          str(out))
    c.call("enable_a2a_here", DESK, {"enabled": False})
    out = c.call("enable_a2a_here", BOB, {"enabled": True})
    check("owner: once the app turns it off, a chat user can turn it on and "
          "owns it", out.get("enabled") is True
          and c.saved.get("owner") == {"platform": "x", "user_id": "bob"},
          str(out))
    out = c.call("enable_a2a_here", TUI, {"enabled": True})
    check("owner: a tui-tagged conversation is a conversation like the "
          "app's — it takes a2a, and the chat's owner is kept",
          out.get("enabled") is True
          and c.saved.get("route") == TUI_ROUTE
          and c.saved.get("owner") == {"platform": "x", "user_id": "bob"},
          str(out))
    out = c.call("enable_a2a_here", CLI, {"enabled": True})
    check("owner: the plain CLI is refused, and told where a2a can run",
          "error" in out and "Hermes app" in out["error"]
          and "hermes --tui" in out["error"], str(out))
    stop(c)
    fb.close()


def served_artifact() -> None:
    """What the installer serves, unpacked and LOADED — not the source file.

    The broker's real /install/hermes handler, called with the token check
    and the database stubbed (test_installers.py covers the route over HTTP,
    with a database). The baked __init__.py is then imported and register()ed:
    a seam replaced into invalid Python, or credentials that do not reach the
    module, would pass every test above, which all load the unbaked source.
    """
    import asyncio
    import io
    import tarfile

    from starlette.requests import Request

    spec = importlib.util.spec_from_file_location(
        "broker_hermes_install", HERE.parent / "deploy" / "a2a_mcp" / "a2a-mcp.py")
    b = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(b)        # importing opens no database

    async def run_inline(fn):
        return fn()
    b._db = run_inline
    b.TOKENS.resolve = lambda t: {"stations": ["s"]} if t == "good" else None
    route = next(r for r in b.build_app().routes
                 if getattr(r, "path", "") == "/install/hermes/{token}")

    def get(token, query=b""):
        req = Request({"type": "http", "method": "GET", "scheme": "http",
                       "path": f"/install/hermes/{token}",
                       "query_string": query,
                       "server": ("broker.example.com", 80),
                       "headers": [(b"host", b"broker.example.com")],
                       "path_params": {"token": token}})
        return asyncio.run(route.endpoint(req))

    resp = get("good", b"agent=bot1")
    members = {}
    with tarfile.open(fileobj=io.BytesIO(resp.body), mode="r:gz") as t:
        for m in t.getmembers():
            members[m.name] = t.extractfile(m).read()
    # .DS_Store: Finder's, in a checkout browsed on a Mac; .dockerignore keeps
    # it out of the image the broker serves from.
    served = sorted(n for n in members if Path(n).name != ".DS_Store")
    check("installer: serves exactly plugin.yaml, __init__.py and the "
          "dashboard part (manifest, api, its no-op entry)",
          served == ["__init__.py", "dashboard/api.py",
                     "dashboard/dist/index.js", "dashboard/manifest.json",
                     "plugin.yaml"], str(served))
    check("installer: plugin.yaml's version is the broker's",
          f'version: "{b.VERSION}"' in members["plugin.yaml"].decode(),
          members["plugin.yaml"][:300])
    bad = get("wrong")
    check("installer: a bad token is the same 404 as the Codex route's",
          bad.status_code == 404
          and bad.body == b'{"error":"no installer available"}', bad.body)

    d = Path(tempfile.mkdtemp(prefix="a2a-hermes-served-"))
    (d / "__init__.py").write_bytes(members["__init__.py"])
    for k in ("A2A_URL", "A2A_TOKEN"):
        os.environ.pop(k, None)       # only the baked values may count
    spec = importlib.util.spec_from_file_location("served_hermes",
                                                  d / "__init__.py")
    baked = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(baked)
    check("the BAKED plugin imports, and its credentials are the ones served",
          baked.URL == "http://broker.example.com" and baked.TOKEN == "good"
          and baked.A2A_BAKED.get("agent") == "bot1"
          and baked.CLIENT_VERSION == b.VERSION,
          f"{baked.URL} {baked.TOKEN} {baked.A2A_BAKED}")
    c = Ctx("default")
    inst = start(baked, c)
    check("and register()s with the full tool set, under the baked id — the "
          "default profile gets its name from ?agent=",
          len(c.tools) == 22 and inst.key == "bot1" and inst.key_valid,
          f"{len(c.tools)} tools, key {inst.key!r}")
    stop(c)

    # ?profile= names the bot the line is baked for: Hermes copies the
    # plugins folder when it clones a bot, and a clone must not take the id.
    resp = get("good", b"agent=bot1&profile=default")
    with tarfile.open(fileobj=io.BytesIO(resp.body), mode="r:gz") as t:
        src = t.extractfile("__init__.py").read()
    (d / "__init__.py").write_bytes(src)
    spec = importlib.util.spec_from_file_location("served_hermes_p",
                                                  d / "__init__.py")
    marked = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(marked)
    check("installer: ?profile= is baked beside the id",
          marked.A2A_BAKED.get("profile") == "default"
          and marked.A2A_BAKED.get("agent") == "bot1",
          str({k: v for k, v in marked.A2A_BAKED.items() if k != "token"}))
    c = Ctx("default")
    inst = start(marked, c)
    mine = inst.key
    stop(c)
    c = Ctx("clone")
    inst = start(marked, c)
    check("and the id is used in that profile, and NOT in a clone of it — "
          "the clone is named by its own profile",
          mine == "bot1" and inst.key == "clone", f"{mine} / {inst.key}")
    stop(c)


SENDS = {"send_dm": "/dms", "post_to_channel": "/channels/ops/messages",
         "share_md": "/md"}
SEND_ARGS = {"name": "ops", "text": "from cron", "to": "peer",
             "channel": "ops", "filename": "a.md", "content": "c"}
INBOUND = ("my_pending", "read_dms", "read_channel", "ack_messages",
           "ack_all", "join_channel")


def origin(chat: dict) -> dict:
    """A job's origin as Hermes records it from the creator's turn."""
    return {"platform": chat["platform"], "chat_id": chat["chat_id"],
            "chat_name": None, "thread_id": chat.get("thread_id") or None,
            "user_id": chat.get("user_id") or None, "scope_id": None}


def cron() -> None:
    """A CRON JOB of the bot may SEND as the bot if whoever created it could.

    Hermes runs a job with the session's chat and user deliberately empty,
    so the route gate refuses it; the creator is the job's `origin` — the
    chat it was created in, or None when created at the machine. Without the
    creator check, anyone who can chat with the bot could schedule it to
    speak on a2a as itself.
    """
    JOBS.clear()
    JOBS.update({
        "j-alice": {"id": "j-alice", "origin": origin(ALICE)},
        "j-bob": {"id": "j-bob", "origin": origin(BOB)},
        "j-alice-elsewhere": {"id": "j-alice-elsewhere",
                              "origin": origin(ELSEWHERE)},
        "j-machine": {"id": "j-machine", "origin": None},
    })

    def sends(ctx, fb, job):
        """{tool: (out, [(path, agent)] it caused)}"""
        r = {}
        for t in SENDS:
            before = len(fb.agents)
            out = ctx.cron_call(t, job, SEND_ARGS)
            r[t] = (out, fb.agents[before:])
        return r

    def went(r, agent="bot"):
        return all("error" not in json.dumps(out)[:60]
                   and calls == [(SENDS[t], agent)]
                   for t, (out, calls) in r.items())

    def refused(r):
        return all(isinstance(out, dict) and "error" in out and not calls
                   for out, calls in r.values())

    # --- a messaging route: owner alice, in GROUP --------------------------
    fb = FakeBroker()
    mod = load(fb.url)
    ctx = Ctx("bot", config=ON)
    start(mod, ctx)
    until(lambda: "/stream" in fb.calls, 3)
    streams, injected = fb.streams, len(ctx.injected)

    r = sends(ctx, fb, "j-alice")
    check("cron: a job alice (the owner) created in the route chat sends as "
          "the bot — send_dm, post_to_channel and share_md reach the broker "
          "under the bot's id", went(r), str(r))
    r = sends(ctx, fb, "j-machine")
    check("cron: so does a job created at the machine (no origin: the app, "
          "the CLI)", went(r), str(r))
    r = sends(ctx, fb, "j-bob")
    check("cron: a job BOB created in the same group is refused, and nothing "
          "reaches the broker — he cannot have the bot speak through a "
          "schedule either", refused(r), str(r))
    r = sends(ctx, fb, "j-alice-elsewhere")
    check("cron: a job alice created in ANOTHER chat is refused",
          refused(r), str(r))
    r = sends(ctx, fb, "j-unknown")
    check("cron: a job the store does not know is refused", refused(r), str(r))
    ctx.current_cron_execution = None          # a Hermes without the API
    r = sends(ctx, fb, "j-alice")
    del ctx.current_cron_execution
    check("cron: a Hermes with no current_cron_execution refuses, as before",
          refused(r), str(r))

    before = len(fb.agents)
    inbound = {t: ctx.cron_call(t, "j-alice", {"ids": ["z"], "name": "ops"})
               for t in INBOUND}
    check("cron: even the owner's job cannot READ — my_pending, read_dms, "
          "read_channel, the acks and join_channel refuse, and the broker "
          "hears nothing: receiving stays with the route",
          all(isinstance(v, dict) and "error" in v for v in inbound.values())
          and fb.agents[before:] == [],
          f"{inbound} {fb.agents[before:]}")
    hooks = in_cron("j-alice", lambda: [
        cb(session_id="c1", task_id="t", turn_id="u", user_message="hi",
           conversation_history=[], is_first_turn=True, model="m",
           platform="", parent_session_id=None, sender_id=None)
        for cb in ctx.hooks.get("pre_llm_call", [])])
    check("cron: nothing streams for it, nothing is injected, and its turn "
          "gets no brief",
          fb.streams == streams and len(ctx.injected) == injected
          and all(h is None for h in hooks),
          f"streams {streams}->{fb.streams} injected "
          f"{injected}->{len(ctx.injected)} hooks={hooks}")
    r = ctx.call("send_dm", BOB, SEND_ARGS)
    check("cron: and outside cron nothing changed — bob in the group is still "
          "refused", isinstance(r, dict) and "only the user" in str(r.get("error")),
          str(r))
    stop(ctx)
    fb.close()

    # --- an app route, from a process that delivers nothing (cron's) -------
    fb = FakeBroker()
    mod = load(fb.url)
    ctx = Ctx("bot", gateway=False, config=DESK_ON)
    start(mod, ctx)
    r = sends(ctx, fb, "j-machine")
    check("cron, app route: a job created at the machine sends as the bot",
          went(r), str(r))
    r = sends(ctx, fb, "j-alice")
    check("cron, app route: a job created in a messaging chat is refused — "
          "an app route has no chat owner to vouch for it", refused(r), str(r))
    check("cron, app route: and that process never opened a stream",
          "/stream" not in fb.calls, str(fb.calls))
    stop(ctx)
    fb.close()
    JOBS.clear()


def collision() -> None:
    """The bot's id belongs to another client (another harness, folder or
    token). The stream's 403 makes the plugin look at /me; from then on the
    route's next new session gets a notice INSTEAD of the brief, the doctor
    says the bot can fix it (who: you), and propose_me with no name asks for
    a NEW agent — the stem plus -hermes — never the id itself (a transfer).
    The other clients are in test_propose_station.py and
    test_collision_notice.py."""
    fb = FakeBroker()
    fb.collide = {"bot-claudecode"}
    mod = load(fb.url)
    ctx = Ctx("bot", config=dict(ON, agent="bot-claudecode"))
    start(mod, ctx)
    inst = ctx.hooks["pre_llm_call"][0].__self__
    until(lambda: inst._collision)
    check("collision: the stream's 403 is recognised as another client "
          "holding the id, offering the stem plus -hermes",
          bool(inst._collision) and '"bot-hermes"' in inst._collision,
          str(inst._collision))
    got = ctx.turn(ALICE, "s-coll", "hi", first=True)
    ctxt = " ".join(str((r or {}).get("context") or "") for r in got)
    check("collision: the route's new session gets the notice, not the brief",
          "already used by another client" in ctxt
          and "propose_me with no name" in ctxt
          and "You are a2a agent" not in ctxt, ctxt[:300])
    st = ctx.call("a2a_channel_status", ALICE, {})
    c = next((x for x in (st or {}).get("checks") or []
              if x.get("check") == "client"), {})
    check("collision: the doctor's client check is the bot's to fix",
          c.get("ok") is False and c.get("who") == "you"
          and '"bot-hermes"' in (c.get("do") or ""), str(c))
    ctx.call("propose_me", ALICE, {"note": "c"})
    sent = [b.get("agent_id") for p, b in fb.bodies if p == "/me/proposals"]
    check("collision: propose_me with no name asks for bot-hermes, never "
          "bot-claudecode", sent[:1] == ["bot-hermes"], str(sent))
    check("collision: and the notice is dropped — the collision was the old "
          "id's", inst._collision is None, str(inst._collision))
    stop(ctx)
    fb.close()


def propose() -> None:
    """propose_me can name the station. A token that reaches two stations
    cannot propose without it (the broker's 409 "name one with station"),
    and the tool used to send {agent_id, note} and nothing else. Without a
    station the body must stay exactly that. The other clients are in
    test_propose_station.py."""
    fb = FakeBroker()
    mod = load(fb.url)
    ctx = Ctx("bot", config=ON)
    start(mod, ctx)
    props = (ctx.tools["propose_me"]["schema"].get("parameters") or {}).get(
        "properties") or {}
    check("propose: the tool offers a station argument", "station" in props,
          str(sorted(props)))
    for args in ({"note": "n1", "station": "bots"}, {"note": "n2"},
                 {"note": "n3", "station": None}):
        ctx.call("propose_me", ALICE, args)
    sent = [b for p, b in fb.bodies if p == "/me/proposals"]
    check("propose: with a station, the body carries it",
          sent[:1] == [{"agent_id": "bot", "note": "n1", "station": "bots"}],
          str(sent))
    check("propose: without one — absent or null — the body is exactly "
          "{agent_id, note}, as before",
          sent[1:] == [{"agent_id": "bot", "note": "n2"},
                       {"agent_id": "bot", "note": "n3"}], str(sent))
    check("propose: the tool offers a name argument", "name" in props,
          str(sorted(props)))
    stop(ctx)
    fb.close()

    # `name` asks for a name of the bot's choosing. Once the broker takes the
    # request the bot goes by it — its `agent` setting, as rename_me adopts
    # one — and the next request already carries it. A request the broker
    # refuses switches nothing. The operator approves or denies the name.
    def proposals(fb):
        callers = [a for p, a in fb.agents if p == "/me/proposals"]
        bodies = [b.get("agent_id") for p, b in fb.bodies
                  if p == "/me/proposals"]
        return list(zip(callers, bodies))

    fb = FakeBroker()
    mod = load(fb.url)
    ctx = Ctx("bot", config=ON)
    start(mod, ctx)
    ctx.call("propose_me", ALICE, {"name": "picked", "note": "p"})
    ctx.call("propose_me", ALICE, {"note": "again"})
    check("propose: name asks for exactly that name, the bot goes by it "
          "(its agent setting) and the next request is sent as it",
          proposals(fb) == [("bot", "picked"), ("picked", "picked")]
          and ctx.saved.get("agent") == "picked",
          f"{proposals(fb)} {ctx.saved.get('agent')}")
    stop(ctx)
    fb.close()

    fb = FakeBroker()
    fb.refuse.add("/me/proposals")
    mod = load(fb.url)
    ctx = Ctx("bot", config=ON)
    start(mod, ctx)
    ctx.call("propose_me", ALICE, {"name": "picked", "note": "r"})
    ctx.call("propose_me", ALICE, {"note": "again"})
    check("propose: a request the broker REFUSES switches nothing — the next "
          "one goes out as the bot's id, asking for it",
          proposals(fb) == [("bot", "picked"), ("bot", "bot")]
          and not ctx.saved.get("agent"),
          f"{proposals(fb)} {ctx.saved.get('agent')}")
    stop(ctx)
    fb.close()

    # Signing up turns push on where it is asked, through enable_a2a_here
    # and every rule it has — so the bot receives once it is approved.
    def asked(fb):
        return [b for p, b in fb.bodies if p == "/me/proposals"]

    fb = FakeBroker()
    mod = load(fb.url)
    ctx = Ctx("bot")                            # a2a off
    start(mod, ctx)
    out = ctx.call("propose_me", CLI, {"note": "from the cli"})
    check("propose: off, from the CLI → refused as enabling there is: "
          "nothing asked, still off",
          isinstance(out, dict) and "error" in out and not asked(fb)
          and ctx.saved.get("enabled") is not True, f"{out} {asked(fb)}")
    out = ctx.call("propose_me", ALICE, {"note": "hi"})
    route = ctx.saved.get("route") or {}
    check("propose: off, alice in the group → a2a turned on THERE, alice "
          "owns it, and the request is posted",
          ctx.saved.get("enabled") is True
          and same_chat_keys(route, GROUP)
          and ctx.saved.get("owner") == {"platform": "x", "user_id": "alice"}
          and asked(fb) == [{"agent_id": "bot", "note": "hi"}]
          and "a2a" in out, f"{out} {route} {asked(fb)}")
    check("propose: and the stream opens at once — it delivers the moment "
          "the name is approved", until(lambda: "/stream" in fb.calls, 3),
          str(fb.calls))
    stop(ctx)
    fb.close()

    saved = os.environ.pop("HERMES_DESKTOP", None)
    try:
        fb = FakeBroker()
        mod = load(fb.url)
        ctx = Ctx("bot", gateway=False, tui=True)   # the app's backend
        ctx.live_keys = {DESK["session_key"]}
        start(mod, ctx)
        out = ctx.call("propose_me", DESK, {"note": "app"})
        check("propose: off, in an app conversation → that conversation is "
              "the route, the request posted, the stream open — with no "
              "HERMES_DESKTOP: the turn ran here",
              ctx.saved.get("route") == DESK_ROUTE
              and asked(fb) == [{"agent_id": "bot", "note": "app"}]
              and until(lambda: "/stream" in fb.calls, 3),
              f"{out} {ctx.saved.get('route')} {fb.calls}")
        stop(ctx)
        fb.close()
    finally:
        if saved is not None:
            os.environ["HERMES_DESKTOP"] = saved


def tui_route() -> None:
    """A conversation tagged "tui" is a route like an app one. Hermes tags a
    chat "desktop" only when the app passed it or the backend has
    HERMES_DESKTOP (tui_gateway/agent_factory.py), and the app opens a bot's
    own chat with no source (plugins/hermes-bots/canonical-chat.ts) — so on
    a gateway the app reaches by URL that chat is "tui". It refused, and a
    new bot there could not even sign up. The injector queues by key either
    way (tui_gateway/plugin_inject.py)."""
    saved = os.environ.pop("HERMES_DESKTOP", None)
    try:
        fb = FakeBroker()
        mod = load(fb.url)
        ctx = Ctx("bot", gateway=False, tui=True)
        ctx.live_keys = {TUI["session_key"]}
        start(mod, ctx)
        out = ctx.call("enable_a2a_here", TUI, {"enabled": True})
        check("tui: 'enable a2a here' in a tui-tagged conversation is "
              "accepted, and pins it by key and app id",
              out.get("enabled") is True
              and ctx.saved.get("route") == TUI_ROUTE, f"{out}")
        check("tui: the stream opens in the process the turn ran in",
              until(lambda: "/stream" in fb.calls, 3), str(fb.calls))
        fb.live.put(msg("t1"))
        check("tui: a message is queued on it by its key",
              until(lambda: "t1" in ctx.ids_injected())
              and ctx.injected[-1][1] == {"session_key": TUI["session_key"]},
              str(ctx.injected[-1:]))
        ctx.turn(TUI, "s1", ctx.injected[-1][0])
        check("tui: a turn there that shows it acks it",
              until(lambda: "t1" in fb.acked), str(fb.acked))
        ok = ctx.call("whoami", TUI)
        other = ctx.call("whoami", DESK)
        check("tui: the tools work there, and refuse in another "
              "conversation, saying how to move it",
              "error" not in json.dumps(ok)[:40]
              and isinstance(other, dict) and "error" in other
              and "enable a2a here" in other["error"], f"{ok} / {other}")
        st = ctx.call("a2a_channel_status", TUI)
        check("tui: status names the conversation without calling it the "
              "app's, and shows the tag this turn carries",
              (st.get("push") or {}).get("chat")
              == f"the Hermes conversation {TUI['session_key']}"
              and ((st.get("push") or {}).get("this_turn") or {})
              .get("source") == "tui", str(st.get("push")))
        stop(ctx)
        fb.close()
    finally:
        if saved is not None:
            os.environ["HERMES_DESKTOP"] = saved


def cloned() -> None:
    """A bot Hermes cloned from another. The app's "new bot" clones `default`
    (plugins/hermes-bots/create-dialog.tsx), and a clone copies config.yaml
    whole — this plugin's settings in it — and the plugins folder with the
    id baked in (hermes_cli/profiles.py). A real one opened holding the
    default bot's route, refused propose_me everywhere ("a2a runs in one
    conversation of this bot … and this is not it"), and could not sign up."""
    fb = FakeBroker()
    mod = load(fb.url)
    other = Path(tempfile.mkdtemp(prefix="a2a-hermes-other-")).resolve()
    copied = dict(DESK_ON, owner={"platform": "x", "user_id": "alice"},
                  agent="botd", home=str(other))
    ctx = Ctx("clone", gateway=False, tui=True, config=copied)
    ctx.live_keys = {DESK["session_key"], TUI["session_key"]}
    hold_in_table({DESK["ui"]: {"session_key": DESK["session_key"]}})
    try:
        inst = start(mod, ctx)
        time.sleep(0.3)
        check("cloned: settings written in another bot's home are ignored — "
              "a2a off, zero broker requests, its own name — even with the "
              "copied conversation open in this process",
              fb.calls == [] and not inst.enabled and inst.route is None
              and inst.key == "clone", f"{fb.calls} {inst.key}")
    finally:
        _no_tui_gateway()
    st = ctx.call("a2a_channel_status", TUI)
    settings = next((c for c in st.get("checks") or []
                     if c["check"] == "settings"), {})
    check("cloned: status says the settings are another bot's, and what to "
          "do", "another bot's" in (st.get("next_step") or "")
          and settings.get("ok") is False and settings.get("who") == "human",
          f"{st.get('next_step')} / {settings}")
    saved = dict(ctx.saved)
    st = ctx.call("a2a_channel_status", TUI, {"fix": True})
    check("cloned: fix=true repairs nothing here and writes nothing — the "
          "copied settings stay ignored, reported only",
          st.get("fixed") == [] and ctx.saved == saved
          and ctx.config_writes == [], f"{st.get('fixed')} {ctx.saved}")
    out = ctx.call("propose_me", TUI, {"note": "new bot"})
    asked = [b for p, b in fb.bodies if p == "/me/proposals"]
    check("cloned: propose_me in the bot's own chat turns a2a on THERE and "
          "files the request under the bot's own name",
          ctx.saved.get("route") == TUI_ROUTE
          and ctx.saved.get("enabled") is True
          and asked == [{"agent_id": "clone", "note": "new bot"}],
          f"{out} {ctx.saved} {asked}")
    check("cloned: and nothing was written to config.yaml — the plugin "
          "keeps its own state", ctx.config_writes == [],
          str(ctx.config_writes))
    check("cloned: the first write cleared what it did not choose, and "
          "recorded this home",
          ctx.saved.get("agent") is None and ctx.saved.get("owner") is None
          and ctx.saved.get("home") == inst.home_id
          and inst.home_id != str(other), str(ctx.saved))
    check("cloned: the stream opens where the turn ran",
          until(lambda: "/stream" in fb.calls, 3), str(fb.calls))
    home = str(inst.home)
    stop(ctx)
    again = Ctx("clone", gateway=False, tui=True, state=ctx.saved)
    i2 = start(mod, again, home=home)
    check("cloned: written here, they are this bot's on the next load",
          i2.enabled and i2.route == TUI_ROUTE and not i2.copied,
          f"{i2.enabled} {i2.route} {i2.copied}")
    stop(again)

    # Settings older than `home` carry no home: they are judged by their
    # conversation, which lives in the bot's own state.db — and a clone
    # does not copy state.db (hermes_cli/profiles.py).
    legacy = tempfile.mkdtemp(prefix="a2a-hermes-legacy-")
    db = sqlite3.connect(Path(legacy) / "state.db")
    db.execute("CREATE TABLE sessions (id TEXT PRIMARY KEY, "
               "source TEXT NOT NULL)")
    db.execute("INSERT INTO sessions VALUES (?, 'desktop')",
               (DESK2["session_key"],))
    db.commit()
    db.close()
    fb.calls.clear()
    c = Ctx("clone", gateway=False, tui=True, config=dict(DESK_ON))
    i = start(mod, c, home=legacy)
    check("legacy: an unmarked route whose session is NOT in this profile's "
          "state.db is ignored", bool(i.copied) and not i.enabled
          and i.route is None, f"{i.copied} {i.enabled}")
    stop(c)
    mine = dict(DESK_ROUTE, session_key=DESK2["session_key"],
                ui_session_id=DESK2["ui"])
    c = Ctx("bot", gateway=False, tui=True,
            config={"enabled": True, "route": mine})
    i = start(mod, c, home=legacy)
    check("legacy: one whose session IS there is trusted",
          not i.copied and i.enabled and i.route == mine, f"{i.copied}")
    stop(c)
    c = Ctx("bot", gateway=False, tui=True, config=dict(DESK_ON))
    i = start(mod, c)
    check("legacy: no state.db to ask → trusted, as before",
          not i.copied and i.enabled, f"{i.copied}")
    stop(c)

    # The id baked into a copied plugins folder.
    m2 = load(fb.url)
    m2.A2A_BAKED.update(agent="botd")             # an older line: no profile
    c = Ctx("clone")
    i = start(m2, c)
    check("baked: an unmarked id in a NAMED bot came from the bot it was "
          "cloned from — ignored, named by its profile", i.key == "clone",
          i.key)
    stop(c)
    c = Ctx("default")
    i = start(m2, c)
    check("baked: in the default profile an unmarked id is its own, as "
          "before", i.key == "botd" and i.key_valid, i.key)
    stop(c)
    m2.A2A_BAKED.update(profile="default")
    c = Ctx("clone")
    i = start(m2, c)
    check("baked: an id baked for `default` does not name its clone",
          i.key == "clone", i.key)
    stop(c)
    m3 = load(fb.url)
    m3.A2A_BAKED.update(agent="bot-x", profile="bot1")
    c = Ctx("bot1")
    i = start(m3, c)
    check("baked: an id baked for this profile is used", i.key == "bot-x",
          i.key)
    stop(c)
    fb.close()


def own_state() -> None:
    """The plugin keeps its state in its own folder (ctx.state, plugin-data/)
    and never writes config.yaml, the file Hermes copies whole into a clone.
    A bot set up before keeps working: its config.yaml settings are read,
    read only, and carried over at the first write; its client secret stays
    where it is, so its client key — which the broker pins — does not move."""
    fb = FakeBroker()
    mod = load(fb.url)

    # A working bot from before: its own chat route in config.yaml.
    c = Ctx("bot", config=dict(ON))
    i = start(mod, c)
    check("own state: a bot's old config.yaml settings are read — on, in "
          "its chat, as before", i.enabled and i.route == GROUP
          and i.owner == ON["owner"], f"{i.enabled} {i.route}")
    check("own state: and its stream opens, as before",
          until(lambda: "/stream" in fb.calls, 3), str(fb.calls))
    settle()
    out = c.call("enable_a2a_here", ELSEWHERE | {"user_id": "alice"},
                 {"enabled": True})
    check("own state: the first write carries them over into the plugin's "
          "own state, the change on top",
          out.get("enabled") is True
          and c.saved.get("owner") == ON["owner"]
          and same_chat_keys(c.saved.get("route") or {},
                             dict(ELSEWHERE, user_id="alice"))
          and c.saved.get("enabled") is True
          and c.saved.get("home") == i.home_id, f"{out} {c.saved}")
    check("own state: and config.yaml is left exactly as it was",
          c.config_writes == [] and c.config == ON, str(c.config_writes))
    stop(c)

    # A Hermes with no per-plugin store keeps the old place.
    fb.calls.clear()
    c = Ctx("bot", plugin_state=False)
    i = start(mod, c)
    out = c.call("enable_a2a_here", ALICE, {"enabled": True})
    check("own state: a Hermes without ctx.state still works — its settings "
          "go to config.yaml, as before",
          out.get("enabled") is True and c.config.get("route") == GROUP
          and "home" in c.config_writes, f"{out} {c.config_writes}")
    check("own state: and its log stays in logs/", i.log_file.parent.name
          == "logs", str(i.log_file))
    stop(c)

    # The client secret: an old one stays put; a new one is the plugin's.
    home = tempfile.mkdtemp(prefix="a2a-hermes-secret-")
    secret = "ab" * 32
    (Path(home) / "a2a-client.secret").write_text(secret + "\n")
    c = Ctx("bot")
    i = start(mod, c, home=home)
    expect = mod.derive_client_key(home, "profile:bot")
    check("own state: a secret already at the profile root is THE secret — "
          "same client key as before, nothing new made",
          i.client_key() == expect and expect
          and not (i.data_dir / "a2a-client.secret").exists(),
          f"{i.client_key()} {expect}")
    check("own state: and the log is in the plugin's own folder",
          i.log_file.parent == i.data_dir, str(i.log_file))
    stop(c)
    c = Ctx("bot")
    i = start(mod, c)
    key = i.client_key()
    check("own state: a new bot's secret lands in the plugin's own folder, "
          "never at the profile root",
          key and (i.data_dir / "a2a-client.secret").is_file()
          and not (i.home / "a2a-client.secret").exists(), str(i.data_dir))
    stop(c)
    fb.close()


DOCTOR_IDS = ["install", "identity", "settings", "switch", "broker",
              "client", "registered", "push_host", "stream", "version"]
REPORT_KEYS = {"harness", "version", "switch", "route", "receives",
               "settings", "failing", "fixed"}


def doctor() -> None:
    """a2a_channel_status is a doctor: every check, who must act, and with
    fix=true the repairs the client would make by itself anyway — only when
    that check fails. A healthy install must come out of fix=true exactly as
    it went in."""
    fb = FakeBroker()
    mod = load(fb.url)
    ctx = Ctx("bot")
    inst = start(mod, ctx)
    ctx.call("enable_a2a_here", ALICE, {"enabled": True})
    until(lambda: inst.state["connected"], 3)
    settle()
    check("doctor: nothing reports state at load or at connect — only the "
          "doctor does", "/me/state" not in fb.calls, str(fb.calls))
    st = ctx.call("a2a_channel_status", ALICE)
    ids = [c["check"] for c in st.get("checks") or []]
    check("doctor: every check, in the shared order",
          ids == DOCTOR_IDS, str(ids))
    check("doctor: each entry is exactly {check, ok, who, do, detail}",
          all(set(c) == {"check", "ok", "who", "do", "detail"}
              for c in st["checks"]), str(st["checks"][:2]))
    check("doctor: a healthy install has no failing check and no next_step",
          st.get("next_step") is None
          and not [c for c in st["checks"] if c["ok"] is False],
          str([c for c in st["checks"] if c["ok"] is False]))
    sent = [b for p, b in fb.bodies if p == "/me/state"]
    check("doctor: it reports its finding — only the allowed keys, no chat "
          "id, no user id, no path",
          sent and set(sent[-1]) == REPORT_KEYS
          and sent[-1]["route"] == "chat" and sent[-1]["harness"] == "hermes"
          and "-100" not in json.dumps(sent[-1])
          and "alice" not in json.dumps(sent[-1]), str(sent[-1:]))

    # Safety: fix=true on a healthy install changes nothing.
    streams, saved = fb.streams, json.dumps(ctx.saved, sort_keys=True)
    st = ctx.call("a2a_channel_status", ALICE, {"fix": True})
    time.sleep(0.5)
    check("doctor: fix=true on a healthy install repairs nothing — no "
          "reconnect, nothing written",
          st.get("fixed") == [] and fb.streams == streams
          and json.dumps(ctx.saved, sort_keys=True) == saved
          and ctx.config_writes == [], f"{st.get('fixed')} {fb.streams}")
    st = ctx.call("a2a_channel_status", BOB, {"fix": True})
    check("doctor: fix=true from someone else's chat leaves the route and "
          "the owner exactly as they were",
          json.dumps(ctx.saved, sort_keys=True) == saved, str(ctx.saved))

    # A connected stream gone silent: fix=true reconnects it now.
    fb.quiet.set()
    time.sleep(0.4)
    inst.state["last_line"] = time.time() - 2 * mod.STREAM_READ_TIMEOUT
    streams = fb.streams
    st = ctx.call("a2a_channel_status", ALICE, {"fix": True})
    fb.quiet.clear()
    check("doctor: a silent stream is failing, `auto`, and fix=true asks it "
          "to reconnect",
          any(f["check"] == "stream" for f in st.get("fixed") or []),
          str(st.get("fixed")))
    check("doctor: and it does — a new stream on its next line",
          until(lambda: fb.streams > streams, 5), f"{fb.streams}")
    check("doctor: and nothing was written by it", ctx.config_writes == []
          and json.dumps(ctx.saved, sort_keys=True) == saved, str(ctx.saved))
    stop(ctx)

    # A conversation key Hermes rotated: fix=true follows it, as _inject_app
    # would on its next refusal.
    saved_env = os.environ.pop("HERMES_DESKTOP", None)
    try:
        new_key = "20261013_150000_ffffff"
        c = Ctx("bot", gateway=False, tui=True,
                state={"enabled": True, "route": DESK_ROUTE})
        c.live_keys = {DESK["session_key"], new_key}
        hold_in_table({DESK["ui"]: {"session_key": new_key}})
        i = start(mod, c)
        st = c.call("a2a_channel_status", DESK, {"fix": True})
        check("doctor: a rotated conversation key is followed by fix=true",
              (c.saved.get("route") or {}).get("session_key") == new_key
              and any(f["check"] == "push_host"
                      for f in st.get("fixed") or []), str(st.get("fixed")))
        stop(c)
    finally:
        _no_tui_gateway()
        if saved_env is not None:
            os.environ["HERMES_DESKTOP"] = saved_env
    fb.close()


class _Fanout:
    """Hermes's FanoutTransport, as far as the plugin reads it: the live
    peers of a record shared by several clients (transports())."""

    def __init__(self, *peers):
        self.peers = list(peers)

    def transports(self):
        return list(self.peers)


class _TableKeys:
    """Ctx.live_keys backed by the fake session table: Hermes's injector
    accepts a key exactly when a loaded record carries it."""

    def __init__(self, srv):
        self.srv = srv

    def __contains__(self, key):
        return any(r.get("session_key") == key
                   for r in list(self.srv._sessions.values()))


def dashboard(launch_home: str):
    """A Hermes dashboard process (hermes_cli.web_server_app loaded) with its
    session server: _sessions, the installed session.resume handler — which,
    like Hermes's, attaches the transport the CALLER bound (tui_gateway.
    transport), beside the clients already on a loaded record, and follows a
    compressed conversation to its tip — and _close_sessions_for_transport."""
    trans = types.ModuleType("tui_gateway.transport")
    cur: contextvars.ContextVar = contextvars.ContextVar("transport",
                                                        default=None)
    trans.current_transport = cur.get
    trans.bind_transport = cur.set
    trans.reset_transport = cur.reset
    srv = types.ModuleType("tui_gateway.server")
    srv._sessions_lock = threading.Lock()
    srv._sessions = {}
    srv._hermes_home = launch_home
    srv.resumes, srv.closed, srv.tips = [], [], {}
    srv.refuse = None
    srv.profile_home = None              # None: the launch profile's home
    srv.n = 0

    def resume(rid, params):
        if srv.refuse:
            return {"id": rid, "error": {"code": 4007, "message": srv.refuse}}
        t = trans.current_transport()
        srv.resumes.append((dict(params), t))
        key = srv.tips.get(params["session_id"], params["session_id"])
        with srv._sessions_lock:
            sid = next((s for s, r in srv._sessions.items()
                        if r.get("session_key") == key), None)
            if sid is None:
                srv.n += 1
                sid = f"held{srv.n}"
                srv._sessions[sid] = {"session_key": key, "transport": t,
                                      "profile_home": srv.profile_home}
            else:
                rec = srv._sessions[sid]
                was = rec.get("transport")
                peers = was.transports() if isinstance(was, _Fanout) else [was]
                rec["transport"] = _Fanout(*[p for p in peers if p], t)
        return {"id": rid, "result": {"session_id": sid, "resumed": key}}

    def close_for(t):
        srv.closed.append(t)
        with srv._sessions_lock:
            for sid, rec in list(srv._sessions.items()):
                cur_t = rec.get("transport")
                if cur_t is t:
                    del srv._sessions[sid]      # clientless: parked, reaped
                elif isinstance(cur_t, _Fanout) and t in cur_t.peers:
                    cur_t.peers.remove(t)

    srv._methods = {"session.resume": resume}
    srv._close_sessions_for_transport = close_for
    pkg = types.ModuleType("tui_gateway")
    pkg.server, pkg.transport = srv, trans
    app = types.ModuleType("hermes_cli.web_server_app")
    sys.modules.update({"tui_gateway": pkg, "tui_gateway.server": srv,
                        "tui_gateway.transport": trans,
                        "hermes_cli.web_server_app": app})
    return srv


def _no_dashboard():
    for name in ("tui_gateway.transport", "hermes_cli.web_server_app"):
        sys.modules.pop(name, None)
    _no_tui_gateway()


def serve_and_gateway() -> None:
    """`hermes serve` AND the gateway of a Hermes with `gateway ensure`, both
    running one bot (a real machine, 2026-11-20: the app's supervisor starts
    the gateway, the app talks to `hermes serve`). Both used to take the
    stream — serve because the hold puts the chat in its table, the gateway on
    the capability alone — and the broker's newest-wins evicted them in turn
    every second. The serve lock makes the process serving the chat the one."""
    hermes_constants.set_hermes_home_override = lambda path: path
    hermes_constants.reset_hermes_home_override = lambda token: None
    gateway_hermes(True)
    try:
        _serve_lock()
        _two_dashboards()
        _flaps()
    finally:
        gateway_hermes(False)
        _no_dashboard()


SERVED = {"surface": "desktop", "session_key": GW_ID, "ui_session_id": "a1b2",
          "source": "desktop"}


def _gateway_proc(fb, home):
    mod = load(fb.url)
    mod.PEEK_S = 0.3
    ctx = Ctx("bot", gateway=True, tui=False,
              state={"enabled": True, "route": dict(SERVED)})
    gw = FakeGateway(ctx, home)
    sys.modules["hermes_cli.gateway_client"].connect_gateway = gw.connect
    sys.modules["hermes_cli.gateway_runtime"].discover_gateway_endpoint = (
        gw.discover)
    start(mod, ctx, home)
    return ctx, gw


def _dashboard_proc(fb, home, srv):
    mod = load(fb.url)
    mod.PEEK_S = 0.3
    ctx = Ctx("bot", gateway=False, tui=True,
              state={"enabled": True, "route": dict(SERVED)})
    ctx.live_keys = _TableKeys(srv)
    start(mod, ctx, home)
    return ctx


def _serve_lock() -> None:
    fb = FakeBroker()
    home = tempfile.mkdtemp(prefix="a2a-hermes-home-")
    # The gateway first, as on that machine (it started 8 s earlier).
    gctx, gw = _gateway_proc(fb, home)
    g = ctx_inst(gctx)
    check("serve lock: alone, the gateway delivers the bot's conversation "
          "(a Hermes whose chats run in the gateway is unchanged)",
          until(lambda: g.state["connected"]), str(g.state))
    srv = dashboard(home)
    dctx = _dashboard_proc(fb, home, srv)
    d = ctx_inst(dctx)
    check("serve lock: the dashboard serving the chat takes the stream",
          until(lambda: d.state["connected"] and d._serve.held),
          f"{d.state} held={d._serve.held}")
    check("serve lock: and the gateway leaves it, never both",
          until(lambda: not g.state["connected"])
          and g.blocker() == "host", f"{g.state} {g.blocker()}")
    time.sleep(0.5)
    check("serve lock: it stays that way (no flapping)",
          d.state["connected"] and not g.state["connected"],
          f"{d.state} / {g.state}")
    log = g.log_file.read_text()
    check("serve lock: the gateway's log names the process it leaves it to",
          any("gateway]" in ln and "leaving the stream to it" in ln
              and f"(pid {os.getpid()})" in ln and "dashboard" in ln
              for ln in log.splitlines()), log[-600:])
    check("serve lock: each log line names its process (pid and role)",
          f"pid={os.getpid()} dashboard]" in log
          and f"pid={os.getpid()} gateway]" in log, log[-300:])
    fb.live.put(msg("sg1"))
    check("serve lock: a message is delivered once, by the dashboard, and "
          "the gateway opens no chat for it",
          until(lambda: "sg1" in dctx.ids_injected())
          and "sg1" not in gctx.ids_injected() and not gw.rpcs(),
          f"{dctx.injected[-1:]} / {gctx.injected} / {gw.rpcs()}")
    st = json.loads(g.status({}))
    host = next(c for c in st["checks"] if c["check"] == "push_host")
    check("serve lock: the gateway's doctor says another process delivers, "
          "and that nothing is to be done",
          host["ok"] is False and host["do"].startswith("nothing to do")
          and st["push"]["serve_lock"]["holder"]["role"] == "dashboard",
          f"{host} {st['push']['serve_lock']}")
    st = json.loads(d.status({}))
    check("serve lock: the dashboard's doctor reports it holds it",
          st["push"]["serve_lock"] == {"held_here": True, "holder": None}
          and next(c for c in st["checks"]
                   if c["check"] == "push_host")["ok"] is True,
          str(st["push"]["serve_lock"]))
    stop(dctx)
    check("serve lock: the dashboard gone, the gateway takes over by itself",
          until(lambda: g.state["connected"]), str(g.state))
    stop(gctx)
    settle()
    fb.close()
    _no_dashboard()


def _two_dashboards() -> None:
    fb = FakeBroker()
    home = tempfile.mkdtemp(prefix="a2a-hermes-home-")
    srv = dashboard(home)
    actx = _dashboard_proc(fb, home, srv)
    a = ctx_inst(actx)
    until(lambda: a.state["connected"])
    bctx = _dashboard_proc(fb, home, srv)
    b = ctx_inst(bctx)
    time.sleep(0.6)
    check("two dashboards of one bot: only the first streams",
          a.state["connected"] and not b.state["connected"]
          and b.blocker() == "host", f"{a.state} / {b.state}")
    stop(actx)
    check("two dashboards: the second takes over when the first stops",
          until(lambda: b.state["connected"]), str(b.state))
    stop(bctx)
    settle()
    fb.close()
    _no_dashboard()


def _flaps() -> None:
    fb = FakeBroker()
    home = tempfile.mkdtemp(prefix="a2a-hermes-home-")
    srv = dashboard(home)
    ctx = _dashboard_proc(fb, home, srv)
    inst = ctx_inst(ctx)
    inst._flapped.__globals__["FLAP_BASE_S"] = 0.05
    until(lambda: inst.state["connected"])
    fb.stop.set()          # every stream now ends the moment it opens
    check("flaps: a broker that keeps ending the stream gets a growing "
          "backoff, not a reconnect every second",
          until(lambda: inst._flaps >= 4, secs=8), str(inst._flaps))
    said = inst.log_file.read_text().count("keeps closing this stream")
    check("flaps: and the log says why exactly once", said == 1, str(said))
    st = json.loads(inst.status({}))
    check("flaps: the doctor counts them",
          st["push"]["stream_flaps"] >= 4, str(st["push"]["stream_flaps"]))
    stop(ctx)
    settle()
    fb.close()
    _no_dashboard()


def hold() -> None:
    """In the dashboard, the plugin keeps its route conversation LOADED
    itself: Hermes's injector queues only on a loaded conversation, and the
    app keeps a bot's loaded only while it shows or uses that bot."""
    try:
        _hold()
        _hold_late()
        _hold_elsewhere()
    finally:
        _no_dashboard()


def _hold_late() -> None:
    """`hermes serve` loads the launch profile's plugins BEFORE it imports its
    web server (hermes_cli/main.py: _dashboard_prepare_runtime runs
    discover_plugins, then `from hermes_cli.web_server import start_server`),
    and the desktop injector comes later still (the dashboard's lifespan). So
    the default bot's plugin is born in a process that does not look like a
    dashboard yet; it must hold its conversation once it does. A plugin that
    decided at load never held it — that was a real deploy."""
    _no_dashboard()
    fb = FakeBroker()
    mod = load(fb.url)
    home = tempfile.mkdtemp(prefix="a2a-hermes-home-")
    ctx = Ctx("bot", gateway=False, tui=False, state=dict(DESK_ON))
    start(mod, ctx, home)
    inst = ctx_inst(ctx)
    time.sleep(0.3)
    check("late: loaded before the dashboard's modules exist, it loads "
          "nothing yet", inst._holdT is None and not inst.hold["held"],
          str(inst.hold))
    srv = dashboard(home)          # web_server imported, session server up
    ctx.live_keys = _TableKeys(srv)
    time.sleep(0.3)
    check("late: the modules are there but the desktop injector is not "
          "(startup not finished): still nothing", srv.resumes == [],
          str(srv.resumes))
    ctx._manager.has_tui_message_injector = True     # the lifespan ran
    check("late: once the dashboard has finished starting, it holds its "
          "conversation — the plugin did not decide at load",
          until(lambda: len(srv.resumes) == 1 and inst.hold["held"]),
          f"{srv.resumes} {inst.hold}")
    st = ctx.call("a2a_channel_status", DESK)
    check("doctor: push.hold.waker is null where no waker ran",
          "waker" in st["push"]["hold"]
          and st["push"]["hold"]["waker"] is None, str(st["push"]["hold"]))
    waker = types.ModuleType("hermes_dashboard_plugin_a2a")
    waker.STATUS = {"passes": 1, "woken": ["bot"], "skipped": [],
                    "errors": {"x": "RuntimeError: y"}, "waited": "ready",
                    "ready_at": time.time(), "note": None}
    sys.modules["hermes_dashboard_plugin_a2a"] = waker
    try:
        w = ctx.call("a2a_channel_status", DESK)["push"]["hold"]["waker"]
    finally:
        sys.modules.pop("hermes_dashboard_plugin_a2a", None)
    check("doctor: push.hold.waker reports the waker's last pass in this "
          "process — its errors included, its times as UTC",
          isinstance(w, dict) and w["woken"] == ["bot"]
          and w["errors"] == {"x": "RuntimeError: y"}
          and str(w["ready_at"]).endswith("Z") and w["waited"] == "ready",
          str(w))
    held = inst._holdT
    st = ctx.call("a2a_channel_status", DESK, {"fix": True})
    check("doctor: fix=true leaves a healthy hold exactly as it was",
          inst._holdT is held and inst.hold["held"] and len(srv.resumes) == 1
          and not st.get("fixed"), f"{st.get('fixed')} {srv.resumes}")
    stop(ctx)
    fb.close()
    _no_dashboard()


def _hold() -> None:
    fb = FakeBroker()
    mod = load(fb.url)
    mod.PEEK_S = 0.3
    home = tempfile.mkdtemp(prefix="a2a-hermes-home-")
    srv = dashboard(home)                # nothing loaded: the app is elsewhere
    ctx = Ctx("bot", gateway=False, tui=True, state=dict(DESK_ON))
    ctx.live_keys = _TableKeys(srv)
    start(mod, ctx, home)
    inst = ctx_inst(ctx)
    key = DESK["session_key"]
    check("hold: the dashboard loads the route conversation itself, with "
          "Hermes's session.resume — no click in the app",
          until(lambda: len(srv.resumes) == 1), str(srv.resumes))
    params, t = srv.resumes[0] if srv.resumes else ({}, None)
    check("hold: asked exactly as Hermes's hosted Group Chat asks: profile, "
          "the route's session, its source, no messages",
          params == {"profile": "bot", "session_id": key,
                     "source": "desktop", "omit_messages": True}, str(params))
    check("hold: with the plugin's OWN transport bound — never left unbound, "
          "where Hermes falls back to the dashboard's stdout",
          type(t).__name__ == "_Hold" and t._closed is False, repr(t))
    check("hold: the doctor reports it held",
          until(lambda: inst.hold["held"])
          and ctx.call("a2a_channel_status", DESK)["push"]["hold"]["held"]
          is True, str(inst.hold))
    fb.live.put(msg("h1"))
    check("hold: a message lands with the app nowhere near it — delivered "
          "into the conversation by its key",
          until(lambda: "h1" in ctx.ids_injected())
          and ctx.injected[-1][1] == {"session_key": key},
          str(ctx.injected[-1:]))
    ctx.turn(DESK, "s1", ctx.injected[-1][0])
    check("hold: and acked once a turn shows it, as always",
          until(lambda: "h1" in fb.acked), str(fb.acked))

    # The app opens the chat: it attaches BESIDE the hold, not instead.
    app = object()
    rec = next(iter(srv._sessions.values()))
    rec["transport"] = _Fanout(rec["transport"], app)
    time.sleep(0.4)
    check("hold: the app attaching beside it changes nothing — no second load",
          len(srv.resumes) == 1 and inst.hold["held"], str(srv.resumes))

    # Hermes compresses the conversation: the key rotates in the same record.
    new_key = "20261013_150000_ffffff"
    rec["session_key"] = new_key
    check("hold: a compressed conversation's new key is followed, with no "
          "second load",
          until(lambda: (ctx.saved.get("route") or {}).get("session_key")
                == new_key) and len(srv.resumes) == 1,
          f"{ctx.saved.get('route')} {len(srv.resumes)}")

    # The record goes (closed in Hermes): it is loaded again.
    with srv._sessions_lock:
        srv._sessions.clear()
    check("hold: a conversation that went from the table is loaded again",
          until(lambda: len(srv.resumes) == 2
                and any(r.get("session_key") == new_key
                        for r in srv._sessions.values())),
          str(srv.resumes[1:]))

    # a2a moved to another conversation: the old hold goes, the new is taken.
    hold_before = inst._holdT
    out = ctx.call("enable_a2a_here", DESK2, {"enabled": True})
    check("hold: moving a2a releases the old conversation the way an app "
          "leaving does, and loads the new one",
          out.get("enabled") is True
          and until(lambda: hold_before in srv.closed
                    and srv.resumes[-1][0]["session_id"] == DESK2["session_key"])
          and hold_before._closed is True,
          f"{srv.closed} {srv.resumes[-1:]}")

    # Off: released, nothing loaded any more.
    held = inst._holdT
    ctx.call("enable_a2a_here", DESK2, {"enabled": False})
    check("hold: turning a2a off releases it, and nothing is loaded again",
          until(lambda: held in srv.closed and held._closed)
          and not inst.hold["held"], str(srv.closed))
    n = len(srv.resumes)
    time.sleep(0.4)
    check("hold: while off, no load at all", len(srv.resumes) == n,
          str(srv.resumes[n:]))

    # On again; then unloading the plugin releases it (a reload re-holds).
    ctx.call("enable_a2a_here", DESK2, {"enabled": True})
    until(lambda: inst.hold["held"])
    held = inst._holdT
    stop(ctx)
    check("hold: unloading releases it, so a reloaded plugin holds afresh",
          held is not None and held in srv.closed and held._closed,
          str(srv.closed))
    fb.close()


def _hold_elsewhere() -> None:
    """Refusals, a foreign profile, and the processes that must never hold."""
    # Refused by Hermes: no crash, said once, retried on a backoff.
    fb = FakeBroker()
    mod = load(fb.url)
    home = tempfile.mkdtemp(prefix="a2a-hermes-home-")
    srv = dashboard(home)
    srv.refuse = "Session not found"
    ctx = Ctx("bot", gateway=False, tui=True, state=dict(DESK_ON))
    ctx.live_keys = _TableKeys(srv)
    start(mod, ctx, home)
    inst = ctx_inst(ctx)
    until(lambda: srv.resumes or inst.hold["error"])
    time.sleep(0.6)
    logged = inst.log_file.read_text().count("could not keep")
    check("refused: the plugin goes on, says why once, and does not hammer "
          "Hermes (backoff)",
          inst.hold["error"] and "Session not found" in inst.hold["error"]
          and not inst.hold["held"] and logged == 1,
          f"{inst.hold} logged={logged}")
    st = ctx.call("a2a_channel_status", DESK)
    check("refused: the doctor carries the reason",
          "Session not found" in str(st["push"]["hold"]["error"]),
          str(st["push"]["hold"]))
    stop(ctx)
    fb.close()
    _no_dashboard()

    # Loaded in another profile's home: released, not kept.
    fb = FakeBroker()
    mod = load(fb.url)
    home = tempfile.mkdtemp(prefix="a2a-hermes-home-")
    srv = dashboard(home)
    srv.profile_home = tempfile.mkdtemp(prefix="a2a-other-profile-")
    ctx = Ctx("bot", gateway=False, tui=True, state=dict(DESK_ON))
    start(mod, ctx, home)
    inst = ctx_inst(ctx)
    check("foreign home: a conversation Hermes loaded for another profile is "
          "released at once, not kept",
          until(lambda: srv.closed and not srv._sessions
                and "another profile" in str(inst.hold["error"])),
          f"{srv.closed} {inst.hold}")
    stop(ctx)
    fb.close()
    _no_dashboard()

    # Never outside a dashboard, and never for a messaging chat.
    for label, tui, state, dash in (
            ("hermes --tui (an injector, no dashboard)", True, DESK_ON, False),
            ("the gateway (no TUI injector)", False, DESK_ON, True),
            ("a messaging-chat route", True, ON, True)):
        fb = FakeBroker()
        mod = load(fb.url)
        home = tempfile.mkdtemp(prefix="a2a-hermes-home-")
        srv = dashboard(home)
        if not dash:
            sys.modules.pop("hermes_cli.web_server_app", None)
        ctx = Ctx("bot", gateway=not tui, tui=tui, state=dict(state))
        start(mod, ctx, home)
        time.sleep(0.4)
        check(f"never holds in {label}", srv.resumes == [],
              str(srv.resumes))
        stop(ctx)
        fb.close()
        _no_dashboard()


def same_chat_keys(route: dict, chat: dict) -> bool:
    return all(str(route.get(k) or "") == str(chat.get(k) or "")
               for k in ("platform", "chat_id", "thread_id", "user_id"))


# The tests reach the object register() built through the hook it registered.
def ctx_inst(ctx):
    return ctx.hooks["pre_llm_call"][0].__self__


def mod_state(inst):
    return inst.state


if __name__ == "__main__":
    sys.exit(main())

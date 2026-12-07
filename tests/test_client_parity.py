#!/usr/bin/env python3
"""The clients must offer the same vocabulary.

    python3 tests/test_client_parity.py

Four clients now speak to the same broker, and three of them (OpenCode, Pi and
Codex) carry their own tool surface because those harnesses either lack MCP,
refuse it by policy, or — in Codex's case — cannot persist the header the
broker's own MCP endpoint needs without editing a config file. That means every
capability exists several times, and the failure mode is quiet: a tool is added
to one client, the agents on that harness can do something the others cannot,
and nobody notices until an agent asks a peer to do a thing its client has no
word for.

This compares the three hand-written surfaces against each other, and all of
them against the broker's own MCP tools, so a name added in one place has to be
added in the others or the build fails.

Pure python3 — it reads sources rather than running any harness, because
neither OpenCode nor Pi is installed here.
"""
import asyncio
import importlib.util
import os
import re
import sys
import tempfile
from pathlib import Path

import dbharness

HERE = Path(__file__).resolve().parent
# The clients live in plugin/; the suite lives here, beside it.
PLUGIN = HERE.parent / "deploy" / "plugin"
BROKER = HERE.parent / "deploy" / "a2a_mcp" / "a2a-mcp.py"
OPENCODE = PLUGIN / "opencode" / "a2a-opencode.js"
# Kilo Code and dsh: each its OWN client file (never OpenCode's).
KILOCODE = PLUGIN / "kilocode" / "a2a-kilocode.js"
DSH = PLUGIN / "dsh" / "a2a-dsh.js"
PI = PLUGIN / "pi" / "index.ts"
CODEX = PLUGIN / "codex" / "a2a-codex.py"
HERMES = PLUGIN / "hermes" / "__init__.py"
# Antigravity: its OWN client (a copy of Codex's, never an import).
AGY = PLUGIN / "antigravity" / "a2a-antigravity.py"
# Qwen Code: its OWN client (a copy of Codex's, never an import).
QWEN = PLUGIN / "qwen" / "a2a-qwen.py"
# Tools one harness needs because of how it receives, with the reason.
# a2a_inbox: agy cannot be pushed into, so the model takes what the waiter
# woke it for through this tool (see the client's docstring).
HARNESS_ONLY = {"antigravity": {"a2a_inbox"}}

# Tools that legitimately exist on only one surface, with the reason.
ONLY_BROKER = {
    # Pull-side and admin-ish reads the hand-written clients have not needed.
    "my_realm", "list_my_agents", "bind_me", "unbind_me", "move_me",
    "get_channel", "add_channel_member", "remove_channel_member",
    "evict_off_project", "ping_me", "list_broadcasts", "get_broadcast",
    "close_broadcast", "broadcast",
    # share_md/fetch_md were here, listed as "not needed". They were: an agent
    # was handed an md:// URI, had no tool that could open it, went looking for
    # a resource server, and asked its peer to paste the file into the channel.
    # Both clients carry them now, so this list is what keeps them there.
    # The clients own renaming: it writes the local identity store as well as
    # the broker, which a broker-side tool cannot do.
    "rename_me",
}
ONLY_CLIENTS = {
    # Membership convenience the broker expresses as add/remove_channel_member.
    "join_channel", "leave_channel",
    # Client-side, for the reason above.
    "rename_me",
    # Asking an operator to register this id. It CANNOT be an MCP tool: an
    # unregistered agent is denied every path except /me/*, which is exactly
    # when this is needed. So it lives on the clients whose tools are local
    # REST wrappers and keep working unregistered.
    "propose_me",
    # Writes <project>/.a2a.json, which is a fact about THIS MACHINE's install
    # scope. The broker has no opinion about which of your directories use it.
    "enable_a2a_here",
    # The doctor. It inspects THIS client's process — the project switch, the
    # stream, whether this process can push — none of which the broker can
    # see. It reports its finding to the broker with POST /me/state, never as
    # a broker tool. DIAGNOSTIC below stays empty, so every client must still
    # carry it.
    "a2a_channel_status",
}

# Tools that configure THIS install rather than name a capability, exempted
# from the Codex comparison while Codex lacked them. Empty again: Codex reads
# .a2a.json and carries enable_a2a_here like the other two. (Claude Code's
# client is not compared here — its vocabulary is the broker's MCP surface —
# but it reads .a2a.json too now, enabled_claudecode, on by default, and
# carries enable_a2a_here; test_claudecode_switch.py drives it.) Read the
# note above DIAGNOSTIC before putting
# a name back.
INSTALL_SCOPE: set[str] = set()

fails: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {name}")
    if not ok:
        fails.append(f"{name}: {detail}")


def opencode_tools(path: Path = OPENCODE) -> set[str]:
    """Names in the `const tools = { … }` table of the OpenCode plugin — the
    one table both entry points hand over (V1 as `tool`, V2 through
    ctx.tool.transform). Kilo's and dsh's own files keep the same
    shape of table."""
    src = path.read_text()
    start = src.index("\n  const tools = {\n")
    body = src[start:src.index("\n  }\n", start)]
    return set(re.findall(r"^    ([a-z_][a-z0-9_]*): \{", body, re.M))


def pi_tools() -> set[str]:
    return set(re.findall(r'pi\.registerTool\(\{\s*\n\s*name: "([^"]+)"',
                          PI.read_text()))


def codex_tools(path: Path = CODEX) -> set[str]:
    """Names in a python client's TOOLS table (Codex's, or Hermes's, which
    has the same shape)."""
    src = path.read_text()
    body = src[src.index("TOOLS = ["):]
    return set(re.findall(r'^    \("([a-z_][a-z0-9_]*)",', body, re.M))


ME_OK = {"agent": "x", "stations": ["s"], "registered": True}
# Registered, but another client holds it: the identity collision.
ME_COLLIDES = dict(ME_OK, this_agent={"agent_id": "x", "client": "other",
                                      "bound": True, "bound_to_me": True},
                   refused="agent 'x' belongs to another client")


def status_shapes(me: dict | None = None) -> dict:
    """Every client's REAL status builder, run with the network stubbed.

    The python clients are imported; the JS/TS ones have `statusReport` lifted
    out verbatim and run under node, exactly as the envelope contract does —
    a copy of the function would drift from the client and pass while the
    client was broken.
    """
    import json as _json
    import re as _re
    import subprocess as _sub
    import sys as _sys

    me = ME_OK if me is None else me
    out = {}
    os.environ.update(A2A_URL="http://127.0.0.1:1", A2A_TOKEN="t",
                      A2A_CODEX_SOCK="")

    spec = importlib.util.spec_from_file_location("parity_codex", CODEX)
    cx = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cx)
    cx.api = lambda m, p, body=None, timeout=30: (
        dict(me) if p == "/me" else {"channels": []})
    out["codex"] = _json.loads(cx._status({}))

    # Antigravity: its data, temp and project folders all under a temp dir.
    agy_tmp = Path(tempfile.mkdtemp(prefix="a2a-parity-agy-"))
    for sub in ("antigravity-cli/plugin_data/a2a", "t", "proj"):
        (agy_tmp / sub).mkdir(parents=True)
    os.environ.update(PLUGIN_DATA=str(agy_tmp / "antigravity-cli"
                                      / "plugin_data" / "a2a"),
                      TMPDIR=str(agy_tmp / "t"), PWD=str(agy_tmp / "proj"))
    spec = importlib.util.spec_from_file_location("parity_agy", AGY)
    ax = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ax)
    ax.api = cx.api
    out["antigravity"] = _json.loads(ax._status({}))
    for k in ("PLUGIN_DATA", "PWD"):
        os.environ.pop(k, None)

    # Qwen Code: its home (registry, store, log) under a temp dir.
    os.environ["QWEN_HOME"] = tempfile.mkdtemp(prefix="a2a-parity-qwen-")
    spec = importlib.util.spec_from_file_location("parity_qwen", QWEN)
    qx = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(qx)
    qx.api = cx.api
    out["qwen"] = _json.loads(qx._status({}))
    os.environ.pop("QWEN_HOME", None)

    # Hermes: the real plugin, register()ed against the smallest context it
    # accepts. Its home (and so its log) goes to a temp dir, never ~/.hermes.
    os.environ["HERMES_HOME"] = tempfile.mkdtemp(prefix="a2a-parity-hermes-")
    spec = importlib.util.spec_from_file_location("parity_hermes", HERMES)
    hx = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(hx)

    class _Ctx:
        profile_name = "x"
        register_tool = register_hook = on_unload = set_config = (
            lambda self, *a, **k: None)
        get_config = lambda self, key, default=None: default  # noqa: E731

    hx.api = lambda m, p, body=None, timeout=30, agent="": (
        dict(me) if p == "/me" else {"channels": []})
    inst = hx.A2AHermes(_Ctx())
    out["hermes"] = _json.loads(inst.status())
    inst.stop()

    claude = PLUGIN / "a2a" / "server" / "a2a-channel.py"
    _sys.path.insert(0, str(claude.parent))
    spec = importlib.util.spec_from_file_location("parity_claude", claude)
    ch = importlib.util.module_from_spec(spec)
    _sys.modules["parity_claude"] = ch
    spec.loader.exec_module(ch)
    ch._me_view = lambda: dict(me)
    ch._my_channels = lambda: []
    sent = []
    ch._send = lambda o: sent.append(o)
    ch._handle({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "a2a_channel_status", "arguments": {}}})
    out["claude"] = _json.loads(sent[-1]["result"]["content"][0]["text"])

    # Kilo Code and dsh have their OWN files; their builders read three more
    # of core's names (their label, client, whether this process receives).
    # "kilocode-send-only" is a Kilo daemon or editor server, which only
    # sends — checked apart below, not counted as a client.
    own = {
        "kilocode": (KILOCODE, 'const LABEL="Kilo", CLIENT="kilocode", '
                               'RECEIVES=true, host={};\n'),
        "dsh": (DSH, 'const LABEL="DeepSeek Harness", CLIENT="dsh", '
                     'RECEIVES=true, host={};\n'),
        "kilocode-send-only": (KILOCODE, 'const LABEL="Kilo", '
                               'CLIENT="kilocode", RECEIVES=false, '
                               'host={why:"this is the Kilo daemon"};\n'),
    }
    runs = [("opencode", OPENCODE, ""), ("pi", PI, "")] + [
        (k, p, extra) for k, (p, extra) in own.items()]
    for label, path, extra in runs:
        src = path.read_text()
        i = src.index("async function statusReport")
        body = _re.sub(r"^  ", "", src[i:src.index("\n  }", i) + 4], flags=_re.M)
        # The collision helpers it calls, lifted verbatim too: from the
        # harness suffix to the end of collisionText.
        j = src.index("const PROPOSE_SUFFIX")
        k = src.index("client.`", src.index("const collisionText", j))
        k = src.index("\n", k) + 1
        helpers = _re.sub(r"^  ", "", src[j:k], flags=_re.M)
        # Every free name the lifted statusReport reads. A name missing here
        # is a ReferenceError — which used to be caught, printed and the
        # client SKIPPED: Pi's `sendOnly` went unchecked that way for months.
        pre = (extra +
               'const key="x", name="x", toAck=new Set(), LOG="/tmp/x.log";\n'
               'const ENABLED=true, PROJECT_FILE="/tmp/.a2a.json", '
               'ENABLE_KEY="enabled_x";\n'
               'const URL_BASE="http://127.0.0.1:1", TOKEN="t";\n'
               'const sendOnly=()=>false;\n'
               'const BAKED={version:"0"};\n'
               'const pumpState={connected:true,lastLine:Date.now(),'
               'delivered:0,lastError:null,last:null};\n'
               # What waits to be handed over as one (0.7.0): the queue in
               # the OpenCode-family clients, `held` in Pi; Kilo's last
               # resumed turn.
               'const queue=[], held=[], lastResume=null;\n'
               'const api=async(m,p)=>p==="/me"?JSON.stringify('
               + _json.dumps(me) + '):'
               'JSON.stringify({channels:[]});\n' + helpers)
        tmp = Path(tempfile.mkdtemp(prefix="a2a-status-")) / f"d{path.suffix}"
        tmp.write_text(pre + body + "\nstatusReport()"
                       ".then(s=>console.log('@@'+s))\n")
        res = _sub.run(["node", str(tmp)], capture_output=True, text=True,
                       timeout=60)
        # console.log prints MULTI-LINE json: split on the marker, do not take
        # the first line, which is just "{".
        if "@@" in res.stdout:
            out[label] = _json.loads(res.stdout.split("@@", 1)[1])
        else:
            # A FAIL, not a note: a builder this test cannot run is a client
            # whose status nobody checks.
            out[label] = {"__error__": res.stderr.strip()[:300]}
    return out


DOCTOR_CHECKS = ["install", "identity", "settings", "switch", "broker",
                 "client", "registered", "push_host", "stream", "version"]
# Where each client declares a2a_channel_status's `fix` argument.
FIX_DECLARED = {
    "claude": (PLUGIN / "a2a" / "server" / "a2a-channel.py",
               '"fix": {"type": "boolean"}'),
    "codex": (CODEX, '{"fix": {"type": "boolean"}}, [], _status'),
    "hermes": (HERMES, '{"fix": {"type": "boolean"}}, [], lambda c, a: '
                       'c.status(a)'),
    "opencode": (OPENCODE, 'args: { fix: { type: ["boolean", "null"] } }'),
    "kilocode": (KILOCODE, 'args: { fix: { type: ["boolean", "null"] } }'),
    "dsh": (DSH, 'args: { fix: { type: ["boolean", "null"] } }'),
    "pi": (PI, "fix: Type.Optional(Type.Boolean("),
    "antigravity": (AGY, '{"fix": {"type": "boolean"}}, [], _status'),
    "qwen": (QWEN, '{"fix": {"type": "boolean"}}, [], _status'),
}
# Where each client declares propose_me's optional `name` — the name to ask
# for (test_propose_station and test_hermes_client run it).
NAME_DECLARED = {
    "claude": (PLUGIN / "a2a" / "server" / "a2a-channel.py",
               '"properties": {"name": {'),
    "codex": (CODEX, '{"name": OPT_STR, "note": OPT_STR, "station": OPT_STR}, '
                     '[], _propose_me'),
    "hermes": (HERMES, '{"name": OPT_STR, "note": OPT_STR, '
                       '"station": OPT_STR}, [],\n     lambda c, a: '
                       'c.propose_me(a)'),
    "opencode": (OPENCODE, "args: { name: optStr, note: optStr, "
                           "station: optStr }"),
    "kilocode": (KILOCODE, "args: { name: optStr, note: optStr, "
                           "station: optStr }"),
    "dsh": (DSH, "args: { name: optStr, note: optStr, station: optStr }"),
    "pi": (PI, "async execute(_id, a: { name?: string; note?: string; "
               "station?: string })"),
    "antigravity": (AGY, '{"name": OPT_STR, "note": OPT_STR, '
                         '"station": OPT_STR}, [], _propose_me'),
    "qwen": (QWEN, '{"name": OPT_STR, "note": OPT_STR, "station": OPT_STR}, '
                   '[], _propose_me'),
}


def broker_tools() -> set[str]:
    tmp = Path(tempfile.mkdtemp(prefix="a2a-parity-"))
    os.environ.update(dbharness.db_env())
    os.environ["A2A_AUTH_DISABLED"] = "1"
    spec = importlib.util.spec_from_file_location("a2a_broker", BROKER)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod._startup()
    return {t.name for t in asyncio.run(mod.mcp.list_tools())}


# `a2a_channel_status` used to be exempt here, as a per-client diagnostic. It
# is not one any more: an OpenCode agent that could not ask "am I registered,
# is push alive, which rooms am I in" answered into a channel it was not a
# member of, tried to DM a label, and reported the probe as broken. All three
# hand-written clients carry it now, so this list keeps them carrying it.
DIAGNOSTIC: set[str] = set()


def main() -> int:
    oc, pi, broker = opencode_tools(), pi_tools(), broker_tools()
    cx = codex_tools() - DIAGNOSTIC
    hx = codex_tools(HERMES) - DIAGNOSTIC
    check("the OpenCode plugin registers tools at all", bool(oc), str(oc))
    check("the Pi extension registers tools at all", bool(pi), str(pi))
    check("the Codex client registers tools at all", bool(cx), str(cx))

    # --- the three hand-written clients must match exactly -----------------
    check("OpenCode and Pi expose the same tools — a capability on one "
          "harness and not the other is invisible until an agent asks a peer "
          "to do something its client cannot name",
          oc == pi, f"only in opencode: {sorted(oc - pi)}; only in pi: {sorted(pi - oc)}")
    check("and Codex exposes exactly the same vocabulary as the other two, "
          "for the same reason: an agent asking a peer for something must not "
          "have to know which harness answered",
          cx == oc - INSTALL_SCOPE,
          f"only in codex: {sorted(cx - oc)}; "
          f"missing: {sorted(oc - INSTALL_SCOPE - cx)}")
    check("and the Hermes bot plugin exposes exactly Codex's vocabulary — a "
          "bot is one more agent its peers address without knowing what "
          "runs it",
          hx == cx, f"only in hermes: {sorted(hx - cx)}; "
                    f"missing: {sorted(cx - hx)}")
    # Kilo Code and dsh: their own files, the same vocabulary.
    kc, dx = opencode_tools(KILOCODE), opencode_tools(DSH)
    check("and Kilo Code's own client exposes exactly OpenCode's vocabulary",
          kc == oc, f"only in kilocode: {sorted(kc - oc)}; "
                    f"missing: {sorted(oc - kc)}")
    check("and dsh's own client exposes exactly OpenCode's vocabulary",
          dx == oc, f"only in dsh: {sorted(dx - oc)}; "
                    f"missing: {sorted(oc - dx)}")
    ax = codex_tools(AGY)
    check("and Antigravity's own client exposes exactly Codex's vocabulary, "
          "plus only the tool its waiter needs (a2a_inbox)",
          ax - HARNESS_ONLY["antigravity"] == cx
          and HARNESS_ONLY["antigravity"] <= ax,
          f"only in antigravity: {sorted(ax - cx)}; "
          f"missing: {sorted(cx - ax)}")
    qx = codex_tools(QWEN)
    check("and Qwen Code's own client exposes exactly Codex's vocabulary",
          qx == cx, f"only in qwen: {sorted(qx - cx)}; "
                    f"missing: {sorted(cx - qx)}")

    # --- and neither may drift from the broker without a stated reason -----
    missing = (broker - oc) - ONLY_BROKER
    check("no broker tool is missing from the clients without being listed "
          "as broker-only", not missing, f"unaccounted: {sorted(missing)}")
    invented = (oc - broker) - ONLY_CLIENTS
    check("no client tool exists that the broker cannot serve",
          not invented, f"unaccounted: {sorted(invented)}")

    # --- the lockdown holds on every surface -------------------------------
    for forbidden in ("create_agent", "delete_agent", "register_me",
                      "delete_channel"):
        check(f"no client offers {forbidden}",
              forbidden not in oc and forbidden not in pi
              and forbidden not in cx and forbidden not in hx
              and forbidden not in ax and forbidden not in qx)

    # --- and they must hit the same REST paths for the same capability -----
    def paths(src: str) -> set[str]:
        return set(re.findall(r'api\(\s*"(?:GET|POST|PATCH|DELETE)",\s*[`"]([^`"$]+)', src))
    shared = paths(OPENCODE.read_text()) & paths(PI.read_text())
    check("the two clients call the same broker routes", len(shared) >= 5,
          f"shared: {sorted(shared)}")
    # Codex calls the same routes through its own helper, so the pattern
    # differs while the paths must not.
    cx_paths = set(re.findall(r'api_text\(\s*"(?:GET|POST|PATCH|DELETE)",\s*[f]?"([^"{]+)',
                              CODEX.read_text()))
    check("and Codex calls those same routes",
          len({p for p in cx_paths if p in shared}) >= 3,
          f"codex: {sorted(cx_paths)}")

    # --- the orient call must answer the same questions everywhere ----------
    # It is only useful if an agent can rely on the answer being there. The
    # shape is checked by RUNNING each client's real builder, not by grepping
    # for key names, because a key that exists in the source and is never
    # emitted helps nobody.
    shapes = status_shapes()
    broken = {k: v["__error__"] for k, v in shapes.items() if "__error__" in v}
    check("every client's status builder RUNS here — a skipped one is "
          "unchecked", not broken, str(broken))
    shapes = {k: v for k, v in shapes.items() if "__error__" not in v}
    send_only = shapes.pop("kilocode-send-only", None)
    check("all nine clients were checked", sorted(shapes) == sorted(
        ["claude", "codex", "hermes", "opencode", "pi", "kilocode", "dsh",
         "antigravity", "qwen"]),
        str(sorted(shapes)))

    # --- an identity collision: the agent acts, not the operator -----------
    # Registered, but another client holds the id. Every doctor must say so
    # as `client`, for "you", offering the variant (stem + its own suffix)
    # and warning that naming the id asks for a transfer. A refusal that is
    # NOT a collision (an install too old to send a client key) stays the
    # operator's.
    suffix = {"claude": "claude", "codex": "codex", "hermes": "hermes",
              "opencode": "opencode", "pi": "pi", "kilocode": "kilo",
              "dsh": "dsh", "antigravity": "antigravity", "qwen": "qwen"}
    hit = status_shapes(ME_COLLIDES)
    hit.pop("kilocode-send-only", None)
    old = status_shapes(dict(ME_OK, refused="older than the broker",
                             this_agent={"agent_id": "x", "client": None,
                                         "bound": True, "bound_to_me": True}))
    old.pop("kilocode-send-only", None)
    check("collision: every client's builder ran on a colliding /me",
          sorted(k for k, v in hit.items() if "__error__" not in v)
          == sorted(suffix), str({k: v.get("__error__") for k, v in
                                  hit.items() if "__error__" in v}))
    for label, shape in hit.items():
        if "__error__" in shape:
            continue
        c = next((x for x in shape.get("checks") or []
                  if x.get("check") == "client"), {})
        do = c.get("do") or ""
        check(f"{label}: on a collision the client check fails for YOU, "
              f"offering the -{suffix[label]} variant with no name and "
              f"warning that naming the id is a transfer",
              c.get("ok") is False and c.get("who") == "you"
              and f'-{suffix[label]}"' in do
              and "propose_me with no name" in do
              and "take the agent away" in do, str(c))
        first = next((x for x in shape.get("checks") or []
                      if x.get("ok") is False), {})
        check(f"{label}: and it is the next_step unless an earlier check "
              f"fails (here, at most a2a being off)",
              shape.get("next_step") == do
              or (first.get("check") == "switch"
                  and shape.get("next_step") == first.get("do")),
              str(shape.get("next_step")))
    for label, shape in old.items():
        if "__error__" in shape:
            continue
        c = next((x for x in shape.get("checks") or []
                  if x.get("check") == "client"), {})
        check(f"{label}: a refusal that is not a collision stays the "
              f"operator's", c.get("ok") is False
              and c.get("who") == "operator", str(c))

    # A Kilo daemon or editor server only sends, like Pi's helper session:
    # by design, so push_host holds and the stream is not applicable.
    if send_only:
        by = {c["check"]: c for c in send_only.get("checks") or []}
        check("kilocode, send-only: push_host is ok and names the process",
              by.get("push_host", {}).get("ok") is True
              and "only sends" in str(by["push_host"].get("detail")),
              str(by.get("push_host")))
        check("kilocode, send-only: the stream is not applicable (null), so "
              "nothing tells the human to wait for one",
              by.get("stream", {}).get("ok") is None, str(by.get("stream")))
        check("kilocode, send-only: push.receives is false, as in Pi",
              (send_only.get("push") or {}).get("receives") is False,
              str(send_only.get("push")))
    else:
        check("kilocode, send-only: the builder ran", False, "no shape")
    for label, shape in shapes.items():
        ids = [c.get("check") for c in shape.get("checks") or []]
        check(f"{label}: the doctor lists every check, in the shared order — "
              f"one vocabulary, whichever harness answered",
              ids == DOCTOR_CHECKS, str(ids))
        check(f"{label}: each check is exactly {{check, ok, who, do, detail}}",
              all(set(c) == {"check", "ok", "who", "do", "detail"}
                  for c in shape.get("checks") or []),
              str((shape.get("checks") or [])[:1]))
        check(f"{label}: and next_step is the first failing check's `do`",
              shape.get("next_step") == next(
                  (c["do"] for c in shape.get("checks") or []
                   if c["ok"] is False), None), str(shape.get("next_step")))
        check(f"{label}: `fixed` is a list (empty: nothing was asked to fix)",
              shape.get("fixed") == [], str(shape.get("fixed")))
    for label, (path, decl) in FIX_DECLARED.items():
        check(f"{label}: a2a_channel_status declares the optional `fix` "
              f"argument", decl in path.read_text(), decl)
    for label, (path, decl) in NAME_DECLARED.items():
        check(f"{label}: propose_me declares the optional `name` argument — "
              f"the name to ask for", decl in path.read_text(), decl)
    for label, shape in shapes.items():
        check(f"{label}: a2a_channel_status answers the four questions — who "
              f"am I, am I registered, which rooms am I in, is push alive",
              {"agent", "registered", "channels", "push"} <= set(shape),
              str(sorted(shape)))
        check(f"{label}: and carries next_step, which names the ONE thing to "
              f"do when something is wrong (null when nothing is)",
              "next_step" in shape, str(sorted(shape)))
    if shapes:
        keysets = {tuple(sorted(v)) for v in shapes.values()}
        check("all clients emit the same top-level status keys, so an agent "
              "reading the answer does not have to know its own harness",
              len(keysets) == 1,
              str({k: sorted(v) for k, v in shapes.items()}))
        shared = set.intersection(*(set(v["push"]) for v in shapes.values()))
        check("and the push block shares the fields that decide whether "
              "delivery is alive",
              {"enabled", "stream_connected", "stale", "last_error",
               "delivered_this_session"} <= shared, str(sorted(shared)))

    # --- no brief may tell an agent to wait --------------------------------------
    # Every client used to end its worked example with "then stop and wait". The
    # one client that had a watcher tool acted on it: asked to "wait until
    # contacted" it set up a monitor that polled an inbox nothing writes to,
    # burning tokens for as long as it ran. That client is gone; the sentence
    # must not come back, because the next harness with a timer will do the same.
    #
    # Delivery is PUSH. A message arriving starts a turn on its own. Being idle is
    # being ready, and a brief that says "wait" invites the opposite.
    for label, path in (("claude", PLUGIN / "a2a" / "server" / "a2a-channel.py"),
                        ("opencode", PLUGIN / "opencode" / "a2a-opencode.js"),
                        ("kilocode", KILOCODE), ("dsh", DSH),
                        ("pi", PLUGIN / "pi" / "index.ts"),
                        ("codex", CODEX), ("hermes", HERMES),
                        ("antigravity", AGY), ("qwen", QWEN)):
        body = path.read_text()
        check(f"{label}: its brief does not tell the agent to wait",
              "stop and wait" not in body, "'stop and wait' is back")
        check(f"{label}: and says the next message arrives on its own",
              "on its own" in body or "arrives on its own" in body,
              "nothing explains that delivery is push")

    print()
    for f in fails:
        print("FAIL", f)
    print("FAILED" if fails else "PASS — every client speaks the same vocabulary")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())

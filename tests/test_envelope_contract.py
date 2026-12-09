#!/usr/bin/env python3
"""What each client actually renders. The test that did not exist.

    python3 tests/test_envelope_contract.py

A wire change broke every channel push in Claude Code for hours, and nothing
caught it: the broker started sending `audience`/`addressed` as JSON ARRAYS,
the Claude client forwarded one verbatim into the notification meta, and Claude
Code silently discards a channel notification whose meta holds a non-string.
DMs carried no array, so pings kept working; the client's own counter counted
emissions, not renders, so every diagnostic said healthy.

No test asserted what a client RENDERS. This one does, for all three, against
their real envelope builders — and it needs no database, so there is no excuse
for it not to run.

Two properties, and they are the whole file:

  flat        every meta value / attribute is a plain string. Never a list,
              never None. This is the exact bug.
  literal     the rendered envelope equals an expected string, so a rename
              that half-lands fails here rather than in production.
"""
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
# The clients live in plugin/; the suite lives here, beside it.
PLUGIN = HERE.parent / "deploy" / "plugin"
CLAUDE = PLUGIN / "a2a" / "server" / "a2a-channel.py"
OPENCODE = PLUGIN / "opencode" / "a2a-opencode.js"
KILOCODE = PLUGIN / "kilocode" / "a2a-kilocode.js"
DSH = PLUGIN / "dsh" / "a2a-dsh.js"
PI = PLUGIN / "pi" / "index.ts"
CODEX = PLUGIN / "codex" / "a2a-codex.py"
AGY = PLUGIN / "antigravity" / "a2a-antigravity.py"
QWEN = PLUGIN / "qwen" / "a2a-qwen.py"
HERMES = PLUGIN / "hermes" / "__init__.py"
BROKER = HERE.parent / "deploy" / "a2a_mcp" / "a2a-mcp.py"

fails: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {name}")
    if not ok:
        fails.append(f"{name}: {detail}")


# One message, as the broker now puts it on the wire: both keys, always, and
# addressed a strict subset of audience.
MSG = {
    "channel": "ops", "sender": "bob", "text": "your turn",
    "ts": 1.0, "id": "m1", "kind": "channel",
    "audience": ["alice", "carol"], "addressed": ["alice"],
    # A deadline, because a client that rendered this as a raw epoch shipped:
    # an agent cannot tell "a day from now" from "the moment it was sent"
    # without doing arithmetic, and one of them said so out loud.
    "expires_at": 1787342315.1517916,
}
# The same post, to the room: addressed empty, and empty MEANS the room.
ROOM = dict(MSG, addressed=[])


def claude_notify(m: dict) -> tuple[str, dict]:
    """Exactly what the Claude client hands to notifications/claude/channel.

    BOTH halves. The meta is where the flat-string bug lived; the content is
    what a human actually reads on the transcript line, because the host puts
    nothing from meta on it.
    """
    spec = importlib.util.spec_from_file_location("a2a_channel", CLAUDE)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["a2a_channel"] = mod
    sys.path.insert(0, str(CLAUDE.parent))
    spec.loader.exec_module(mod)
    captured: list = []
    mod._notify = lambda content, meta: captured.append((content, meta))
    mod._seen.clear()
    mod._emit(json.dumps(m))
    return captured[0] if captured else ("", {})


def claude_meta(m: dict) -> dict:
    """The meta dict alone, for the checks that only care about it."""
    return claude_notify(m)[1]


def codex_envelopes() -> list[str]:
    """Both envelopes from the Codex client's REAL envelope()."""
    spec = importlib.util.spec_from_file_location("a2a_codex", CODEX)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return [mod.envelope(MSG), mod.envelope(ROOM)]


def node_envelopes(path: Path, msgs: tuple | None = None) -> list[str]:
    """Both envelopes from a JS/TS client's REAL envelope().

    The builders are module-private, so the function's source is lifted out
    verbatim and run in a file of the same extension — node strips the types
    for the .ts one. Verbatim matters: a copy of the function would drift from
    the client and pass while the client was broken, which is exactly the
    failure mode this file exists to end.
    """
    src = path.read_text()
    start = src.index("function envelope")
    end = src.index("\n}", start) + 2
    body = src[start:end]
    # `esc` and the Msg type live elsewhere in the client; the harness supplies
    # them so the extracted function compiles on its own.
    prelude = (
        "type Msg = any;\n" if path.suffix == ".ts" else ""
    ) + (
        'const esc = (s) => String(s).replace(/&/g, "&amp;")'
        '.replace(/</g, "&lt;").replace(/>/g, "&gt;")'
        '.replace(/"/g, "&quot;");\n'
        if path.suffix != ".ts" else
        'const esc = (s: any) => String(s).replace(/&/g, "&amp;")'
        '.replace(/</g, "&lt;").replace(/>/g, "&gt;")'
        '.replace(/"/g, "&quot;");\n'
    )
    calls = ", ".join(f"envelope({json.dumps(m)})" for m in (msgs or (MSG, ROOM)))
    driver = (
        f'{prelude}{body}\n'
        f'console.log("@@" + JSON.stringify([{calls}]));\n'
    )
    tmp = Path(tempfile.mkdtemp(prefix="a2a-env-")) / f"drive{path.suffix}"
    tmp.write_text(driver)
    res = subprocess.run(["node", str(tmp)], capture_output=True, text=True,
                         timeout=60)
    for line in res.stdout.splitlines():
        if line.startswith("@@"):
            return json.loads(line[2:])
    raise SystemExit(f"{path.name}: no result\n{res.stdout}\n{res.stderr}")


def main() -> int:
    # --- Claude Code: meta values, which is where the bug lived -------------
    meta = claude_meta(MSG)
    check("claude: meta carries both keys",
          "audience" in meta and "addressed" in meta, str(meta))
    check("claude: EVERY meta value is a flat string — a list here is what "
          "made Claude Code discard the whole notification, silently, while "
          "the client counted it as delivered",
          all(isinstance(v, str) for v in meta.values()),
          str({k: type(v).__name__ for k, v in meta.items()}))
    check("claude: audience is the comma-joined audience",
          meta.get("audience") == "alice,carol", str(meta))
    check("claude: addressed is who it is for",
          meta.get("addressed") == "alice", str(meta))
    check("claude: the deadline reaches the session as a readable instant",
          meta.get("expires", "").startswith("2026-08-21T19:58:35"),
          str(meta.get("expires")))
    check("claude: says when it was sent, as a readable instant",
          meta.get("sent", "").startswith("1970-01-01T00:00:01"),
          str(meta.get("sent")))
    content, _ = claude_notify(MSG)
    check("claude: the body opens with the sender, because the host renders "
          "only the content on the transcript line and a human reading it "
          "otherwise cannot tell one peer from another",
          content == "‹bob› your turn", repr(content))
    nameless, _ = claude_notify(dict(MSG, sender="", id="m2"))
    check("claude: no sender means no mark — never an empty ‹›",
          nameless == "your turn", repr(nameless))
    room_meta = claude_meta(ROOM)
    check("claude: a post to the room still carries addressed, empty — an "
          "absent key and an empty one are the same to a reader who guesses",
          room_meta.get("addressed") == "" and room_meta.get("audience"),
          str(room_meta))

    # --- OpenCode and Pi: the rendered attribute string ---------------------
    for label, path in (("opencode", OPENCODE), ("kilocode", KILOCODE),
                        ("dsh", DSH), ("pi", PI)):
        named, room = node_envelopes(path)
        check(f"{label}: renders audience and addressed as attributes",
              'audience="alice,carol"' in named
              and 'addressed="alice"' in named, named)
        check(f"{label}: a room post carries an EMPTY addressed, not a "
              f"missing one",
              'addressed=""' in room and 'audience="alice,carol"' in room,
              room)
        check(f"{label}: no stray 'to=' attribute survives the rename",
              ' to="' not in named and ' to="' not in room, named)
        check(f"{label}: the body is still the message text",
              named.endswith("your turn</channel>"), named)
        check(f"{label}: renders the deadline as an ISO instant in UTC",
              'expires="2026-08-21T19:58:35.151Z"' in named, named)
        check(f"{label}: says when it was SENT, after addressed and before "
              f"the deadline — a message held for an hour must not read as "
              f"new", 'addressed="alice" sent="1970-01-01T00:00:01.000Z" '
              'expires=' in named, named)

    # --- Codex: the same string, from a third language -----------------------
    named, room = codex_envelopes()
    check("codex: renders audience and addressed as attributes",
          'audience="alice,carol"' in named
          and 'addressed="alice"' in named, named)
    check("codex: a room post carries an EMPTY addressed, not a missing one",
          'addressed=""' in room and 'audience="alice,carol"' in room, room)
    check("codex: no stray 'to=' attribute", ' to="' not in named, named)
    check("codex: the body is still the message text",
          named.endswith("your turn</channel>"), named)
    check("codex: a deadline is a READABLE instant, not a raw epoch",
          'expires="2026-08-21T19:58:35.151Z"' in named, named)
    check("codex renders BYTE-IDENTICALLY to the JS clients — agents quote "
          "each other's messages, so a fourth dialect would be a fourth thing "
          "to learn",
          named == node_envelopes(PI)[0], f"{named!r} vs pi")

    # --- Hermes: the same string again, and the id its hook reads back -------
    spec = importlib.util.spec_from_file_location("a2a_hermes", HERMES)
    hx = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(hx)
    h_named, h_room = hx.envelope(MSG), hx.envelope(ROOM)
    check("hermes renders byte-identically to codex, both shapes",
          h_named == named and h_room == room, f"{h_named!r} vs {named!r}")
    check("hermes: its hook finds the message id in the envelope it rendered "
          "— that id is what acks it",
          hx.ENVELOPE_ID.findall(h_named) == ["m1"],
          str(hx.ENVELOPE_ID.findall(h_named)))

    # --- Antigravity: its own copy, the same string ---------------------------
    spec = importlib.util.spec_from_file_location("a2a_agy", AGY)
    ax = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ax)
    check("antigravity renders byte-identically to codex, both shapes",
          ax.envelope(MSG) == named and ax.envelope(ROOM) == room,
          f"{ax.envelope(MSG)!r} vs {named!r}")

    # --- Qwen Code: its own copy, the same string ------------------------------
    os.environ["QWEN_HOME"] = tempfile.mkdtemp(prefix="a2a-env-qwen-")
    spec = importlib.util.spec_from_file_location("a2a_qwen", QWEN)
    qx = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(qx)
    check("qwen renders byte-identically to codex, both shapes",
          qx.envelope(MSG) == named and qx.envelope(ROOM) == room,
          f"{qx.envelope(MSG)!r} vs {named!r}")
    check("qwen: a burst is headed with its count, envelopes in arrival "
          "order — the same shape as the other clients",
          qx.batch_text([named]) == named
          and qx.batch_text([named, room]) == hx.batch_text([named, room]),
          qx.batch_text([named, room])[:80])

    # --- a held batch says how old it is, and what expired ------------------
    # A Kilo session got a batch held for 1h47m, all of it expired, with
    # nothing saying so. Every client that batches renders the same header.
    NOW = 1765270800.0                        # 2025-12-09T09:00:00Z
    CASES = [
        ([{"text": "a", "ts": NOW - 5}, {"text": "b", "ts": NOW - 2}], 0),
        ([{"text": "a", "ts": NOW - 6420}, {"text": "b", "ts": NOW - 60}], 0),
        ([{"text": "a", "ts": NOW - 6420}], 2),
        ([{"text": "a", "ts": NOW - 90}], 0),
        ([{"text": "a", "ts": NOW - 5}], 1),
        (["a", "b"], 0),
    ]
    want = [
        "[a2a] 2 messages arrived while you were working:\n\na\n\nb",
        "[a2a] 2 messages arrived while you were working (oldest sent "
        "07:13 UTC, 1h47m ago):\n\na\n\nb",
        "[a2a] 1 message (oldest sent 07:13 UTC, 1h47m ago; 2 expired "
        "messages dropped unread):\n\na",
        "[a2a] 1 message (oldest sent 08:58 UTC, 1m ago):\n\na",
        "[a2a] 1 message (1 expired message dropped unread):\n\na",
        "[a2a] 2 messages arrived while you were working:\n\na\n\nb",
    ]
    headers = {
        "qwen": [qx.batch_text(i, d, NOW) for i, d in CASES],
        "hermes": [hx.batch_text(i, d, NOW) for i, d in CASES],
    }
    for label, path in (("opencode", OPENCODE), ("kilocode", KILOCODE),
                        ("dsh", DSH), ("pi", PI)):
        src = path.read_text()
        lifted = []
        for fn in ("function batchText", "function ago"):
            i = src.index(fn)
            lifted.append(src[i:src.index("\n}", i) + 2])
        calls = ", ".join(f"batchText({json.dumps(i)}, {d}, {NOW * 1000})"
                          for i, d in CASES)
        tmp = Path(tempfile.mkdtemp(prefix="a2a-batch-")) / f"b{path.suffix}"
        tmp.write_text("\n".join(lifted)
                       + f'\nconsole.log("@@" + JSON.stringify([{calls}]))\n')
        res = subprocess.run(["node", str(tmp)], capture_output=True,
                             text=True, timeout=60)
        got = [l for l in res.stdout.splitlines() if l.startswith("@@")]
        headers[label] = (json.loads(got[0][2:]) if got
                          else [f"ERROR {res.stderr[:200]}"])
    for label, got in headers.items():
        check(f"{label}: a batch header says how old the oldest message is "
              f"and how many expired ones were dropped — exactly as the "
              f"other clients say it", got == want,
              json.dumps([g for g, w in zip(got, want) if g != w])[:400])

    # --- a DM over a station link: the sender is "name@station" --------------
    # The broker signs a DM that crossed a link as "alice@A", and the reply is
    # send_dm(to=<that sender>) — so every client must hand the string over
    # exactly as it came, with nothing parsing the "@".
    LINKED = dict(MSG, kind="dm", channel="dm", id="m9", sender="alice@A",
                  audience=["bob"], addressed=["bob"])
    content, meta = claude_notify(LINKED)
    check("link: claude passes the sender through verbatim",
          meta.get("sender") == "alice@A"
          and content == "‹alice@A› your turn", f"{content!r} {meta}")
    spec = importlib.util.spec_from_file_location("a2a_codex_l", CODEX)
    cl = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cl)
    rendered = {"codex": cl.envelope(LINKED), "hermes": hx.envelope(LINKED),
                "antigravity": ax.envelope(LINKED),
                "qwen": qx.envelope(LINKED),
                "opencode": node_envelopes(OPENCODE, (LINKED,))[0],
                "kilocode": node_envelopes(KILOCODE, (LINKED,))[0],
                "dsh": node_envelopes(DSH, (LINKED,))[0],
                "pi": node_envelopes(PI, (LINKED,))[0]}
    for label, env in rendered.items():
        check(f"link: {label} renders sender=\"alice@A\" untouched",
              'sender="alice@A"' in env and 'channel="dm"' in env, env)
    check("link: every client renders the linked DM byte-identically",
          len(set(rendered.values())) == 1, str(rendered))

    # --- posting returns a receipt, not the message back ---------------------
    # The broker echoes the whole post. Handed to a model that is a copy of the
    # body it just wrote — twice the context, and in a client that renders tool
    # results verbatim it reads like a second message. All four trim it, and a
    # test that only checked one of them would have missed the other three.
    RAW = {"channel": "advisory", "post": {
        "id": "p-1", "channel": "advisory", "sender": "me", "ts": 1.0,
        "text": "x" * 4000, "audience": ["alice", "bob"],
        "addressed": ["alice"], "expires_at": 1787300095.73}}
    raw_json = json.dumps(RAW)

    spec = importlib.util.spec_from_file_location("a2a_codex_r", CODEX)
    cx = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cx)
    trimmed = {"codex": cx._confirm(raw_json), "hermes": hx._confirm(raw_json),
               "antigravity": ax._confirm(raw_json),
               "qwen": qx._confirm(raw_json)}

    spec = importlib.util.spec_from_file_location("a2a_broker_r", BROKER)
    br = importlib.util.module_from_spec(spec)
    os.environ["A2A_AUTH_DISABLED"] = "1"
    spec.loader.exec_module(br)
    trimmed["broker"] = json.dumps(br._receipt(RAW))

    for label, path in (("opencode", OPENCODE), ("kilocode", KILOCODE),
                        ("dsh", DSH), ("pi", PI)):
        src = path.read_text()
        i = src.index("function receipt")
        body = src[i:src.index("\n}", i) + 2]
        tmp = Path(tempfile.mkdtemp(prefix="a2a-rcpt-")) / f"d{path.suffix}"
        tmp.write_text(body + f"\nconsole.log('@@' + receipt({raw_json}))\n")
        res = subprocess.run(["node", str(tmp)], capture_output=True,
                             text=True, timeout=60)
        got = [l for l in res.stdout.splitlines() if l.startswith("@@")]
        trimmed[label] = got[0][2:] if got else f"ERROR {res.stderr[:200]}"

    for label, got in trimmed.items():
        check(f"{label}: a post returns a RECEIPT — id, room, audience, "
              f"deadline — and never echoes the body back",
              "x" * 100 not in got and '"id"' in got and "p-1" in got,
              got[:120])
        check(f"{label}: the deadline in that receipt is a readable instant",
              "2026-08-21T08:14:55" in got, got[:160])
    shapes = {label: json.loads(got) for label, got in trimmed.items()}
    check("every client agrees on the receipt, so an agent sees the same answer "
          "whichever harness it is running in",
          len({json.dumps(v, sort_keys=True) for v in shapes.values()}) == 1,
          str(shapes))

    # --- the vocabulary, everywhere -----------------------------------------
    # Only two words are allowed to name these two concepts. A third would put
    # us straight back where this started.
    for label, path in (("claude", CLAUDE), ("opencode", OPENCODE),
                        ("kilocode", KILOCODE), ("dsh", DSH),
                        ("pi", PI), ("codex", CODEX), ("hermes", HERMES),
                        ("antigravity", AGY), ("qwen", QWEN)):
        src = path.read_text()
        check(f"{label}: no delivered field is called 'to' any more",
              'm.to' not in src and 'm["to"]' not in src
              and 'm.get("to")' not in src, "a 'to' field survives")

    print()
    if fails:
        print(f"{len(fails)} failure(s):")
        for f in fails:
            print(f"  - {f}")
        return 1
    print("PASS — every client renders both fields, flat, and nothing is 'to'")
    return 0


if __name__ == "__main__":
    sys.exit(main())

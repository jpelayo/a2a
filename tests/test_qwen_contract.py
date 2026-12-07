#!/usr/bin/env python3
"""The Qwen Code client and its contract with Qwen — checked against Qwen.

    QWEN_SRC=/path/to/qwen-code python3 tests/test_qwen_contract.py

test_qwen_client.py runs the client against a fake Qwen session, and fakes
can only ever agree with themselves: if Qwen renames a frame field, changes
the auth line or moves the registry, the fake keeps the old names and the
suite stays green while nothing reaches a real session. This reads Qwen
instead — as text, nothing installed or run — and pins each thing the client
relies on from both ends: Qwen still provides it, and the client still uses
it.

QWEN_SRC is either a QwenLM/qwen-code checkout or the unpacked npm package
(`npm pack @qwen-code/qwen-code`, then untar: its `package/` folder). Both
carry the protocol page (docs/users/features/ in the checkout,
bundled/qc-helper/docs/features/ in the package) and the code (TypeScript in
the checkout, bundled JavaScript in the package); every needle here is one
that survives bundling. Names from a read of the 0.29.5 package and `main`
on 2026-12-06. A FAIL means Qwen moved or renamed something: find where it
went before touching the client.

SKIPs (exit 2) when QWEN_SRC does not point at either: nothing has been
checked, and saying so is the only honest outcome.
"""
import os
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
DEPLOY = HERE.parent / "deploy"
CLIENT = DEPLOY / "plugin" / "qwen" / "a2a-qwen.py"
INSTALLER = DEPLOY / "plugin" / "installer" / "a2a-install.py"
BROKER = DEPLOY / "a2a_mcp" / "a2a-mcp.py"

fails: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {name}")
    if not ok:
        fails.append(f"{name}: {detail}")


def protocol_page(src: Path) -> Path | None:
    for p in sorted(src.rglob("cross-session-protocol.md")):
        if "node_modules" not in p.parts:
            return p
    return None


def code_files(src: Path):
    for suffix in ("*.ts", "*.js"):
        for p in sorted(src.rglob(suffix)):
            if "node_modules" in p.parts or ".test." in p.name:
                continue
            yield p


def found(src: Path, *needles: str) -> str:
    """The first code file holding every needle (plain text or, for a
    needle starting with 're:', a regex), or ''."""
    pats = [re.compile(n[3:]) if n.startswith("re:") else None
            for n in needles]
    for p in code_files(src):
        try:
            text = p.read_text(errors="replace")
        except OSError:
            continue
        if all((pat.search(text) if pat else n in text)
               for n, pat in zip(needles, pats)):
            return str(p.relative_to(src))
    return ""


def main() -> int:
    raw = os.environ.get("QWEN_SRC", "")
    src = Path(raw) if raw else None
    page = protocol_page(src) if src and src.is_dir() else None
    if not page:
        print("SKIP: set QWEN_SRC to a QwenLM/qwen-code checkout or the "
              "unpacked @qwen-code/qwen-code npm package", file=sys.stderr)
        return 2
    doc = page.read_text(errors="replace")
    client = CLIENT.read_text()
    installer = INSTALLER.read_text()
    broker = BROKER.read_text()

    # --- the registry ------------------------------------------------------
    check("Qwen: a session's record is $QWEN_HOME/sessions/<pid>.json, or "
          "<pid>-<8 hex>.json",
          "$QWEN_HOME/sessions/<pid>.json" in doc
          and "<pid>-<8 hex>.json" in doc)
    for field in ("schemaVersion", "pid", "sessionId", "ipcPath", "ipcToken"):
        check(f"Qwen: the record carries `{field}`",
              f"| `{field}`" in doc)
    check("client: reads <QWEN_HOME>/sessions, both file-name forms, and "
          "skips a schema above 1",
          'SESSIONS = QWEN_HOME / "sessions"' in client
          and r'(?:-[0-9a-f]{8})?\.json$' in client
          and "v > 1" in client)
    check("Qwen: /clear and /resume swap sessionId under the same file — so "
          "the client re-reads before every send",
          "re-read the record before each send" in doc
          and "rec = session_record()" in client)

    # --- the auth line and the three tokens ---------------------------------
    check("Qwen: the auth line is {msgV:1, type:auth, token}",
          '{ "msgV": 1, "type": "auth", "token": "<token>" }' in doc)
    check("client: writes exactly that line",
          '{"msgV": 1, "type": "auth",\n                            "token": '
          'token}' in client)
    check("Qwen: QWEN_CODE_MESSAGING_TOKEN from the session's own "
          "environment is accepted as a process it started",
          "`QWEN_CODE_MESSAGING_TOKEN` from the target's own environment"
          in doc and "a process that session started" in doc)
    where = found(src, "QWEN_CODE_MESSAGING_TOKEN",
                  "QWEN_CODE_MESSAGING_SOCKET")
    check("Qwen's code still names both variables", bool(where), where)
    check("client: takes the child token only for the socket it came with",
          'os.environ.get("QWEN_CODE_MESSAGING_TOKEN")' in client
          and 'os.environ.get("QWEN_CODE_MESSAGING_SOCKET")' in client
          and "SPAWN_SOCKET == path" in client)
    check("Qwen: a controller token is minted by `qwen sessions controllers "
          "add` and accepted as a program the user trusts",
          "qwen sessions controllers add" in doc
          and "a program the user trusts" in doc)
    where = found(src, r"re:id:\s*record\.id,\s*label:\s*record\.label,"
                       r"\s*token,")
    check("Qwen: `controllers add --json` prints {id, label, token, …}",
          bool(where), where)
    check("installer: mints it with that command, --json, into the file the "
          "client reads",
          "qwen sessions controllers add \"\n                          \"--label "
          "a2a --json" in installer
          and '"a2a-controller.json"' in installer
          and 'QWEN_HOME / "a2a-controller.json"' in client
          and 'data.get("token")' in client)
    check("Qwen: the published ipcToken is an ordinary peer, held unless "
          "fromMode matches — so the client asserts no fromMode",
          "an ordinary peer" in doc and '"fromMode"' not in client)

    # --- the user frame ----------------------------------------------------
    for field in ("msgV", "msgId", "type", "from", "replyToken", "fromName",
                  "toSessionId", "priority", "message"):
        check(f"Qwen: the user frame has `{field}`",
              f"| `{field}`" in doc)
        if field not in ("type",):
            check(f"client: and sends `{field}`", f'"{field}":' in client)
    check("Qwen: one message per connection, half-closed",
          "one message per connection" in doc and "half-close" in doc)
    check("client: writes, half-closes, waits for the close",
          "s.shutdown(socket.SHUT_WR)" in client)
    check("Qwen: a msgId the receiver settled repeats its verdict — which is "
          "what makes re-sending the same id safe",
          "repeats the old verdict" in doc or
          "repeats its earlier verdict" in doc)

    # --- the receipts ------------------------------------------------------
    for status in ("held", "delivered", "denied", "refused", "expired",
                   "misaddressed", "dropped"):
        check(f"Qwen: `{status}` is a delivery status",
              f"| `{status}`" in doc)
        check(f"client: handles `{status}`", f'"{status}"' in client)
    check("Qwen: receipts are control frames, action delivery_status, "
          "origMsgId, authenticated with our replyToken",
          '"action": "delivery_status"' in doc and '"origMsgId"' in doc
          and "authenticated with its\n`replyToken`" in doc)
    where = found(src, "delivery_status", "origMsgId", "droppedMsgIds")
    check("Qwen's code still sends them", bool(where), where)
    check("client: reads them on its own inbox, after OUR token",
          '"delivery_status"' in client and 'r.get("origMsgId")' in client
          and "hmac.compare_digest(tok, self.token)" in client)
    check("Qwen: a dropped receipt settles droppedMsgIds too",
          "`droppedMsgIds`" in doc and '"droppedMsgIds"' in client)

    # --- what the session does with it --------------------------------------
    check("Qwen: an accepted message joins the input queue for the next "
          "turn — idle, that starts one",
          "joins the session's input queue" in doc)
    check("Qwen: crossSessionInbound can refuse", "`refuse`" in doc
          and found(src, "crossSessionInbound") != "")

    # --- the extension -----------------------------------------------------
    where = found(src, "qwen-extension.json", "extensions")
    check("Qwen: extensions are folders with qwen-extension.json",
          bool(where), where)
    check("broker and client folder: the manifest is qwen-extension.json",
          '"qwen-extension.json"' in broker
          and (DEPLOY / "plugin" / "qwen" / "qwen-extension.json").is_file())
    check("Qwen: ${extensionPath} and ${/} are substituted in the manifest",
          found(src, "extensionPath") != "")

    print()
    for f in fails:
        print("FAIL", f)
    print("FAILED" if fails else "PASS — the client still matches Qwen")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())

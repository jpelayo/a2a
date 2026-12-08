#!/usr/bin/env python3
"""a2a installer: installs or updates the a2a client of every harness here.

    curl -fsSL https://<broker>/install | python3

Served by the broker with its url and the client version it serves baked in,
and NOTHING else: the token is typed (or pasted) into a masked field, checked
against /me, and only ever sent to the broker's own install routes — the same
routes the manual lines use. It is never printed, logged, or read back out of
an installed copy.

What it does, in order:
  1. finds the harnesses on this machine and shows which carry an a2a client,
     at which version;
  2. asks which to install or update (installed ones start ticked, so an
     update is ENTER);
  3. asks for the token when a selected client needs one (all but Claude
     Code, whose token lives in its own /plugin screen) — one for all of
     them, or any of them its own (Hermes bots on another station's token);
  4. for Hermes, asks which bots (profiles), and an agent id for a profile
     whose name is no id (`default`);
  5. downloads everything, shows every file it will write — and, for
     OpenCode, the one setting it changes in OpenCode's global config — and
     waits for ENTER;
  6. writes the files — overwriting in place, deleting nothing;
  7. lists the harness commands still needed (`codex mcp add`, `hermes …
     plugins enable`, `dsh plugin --profile web add`, `qwen sessions
     controllers add`, …) and asks before running any of them;
  8. prints what is left for you: launch lines, "enable a2a here", approval.

The screens are curses, like `hermes plugins`. With no terminal for them it
asks the same questions as plain line prompts. Standard library only, Python
3.8+, POSIX only.
"""
import io
import json
import locale
import os
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

A2A_BAKED = {}

URL = (A2A_BAKED.get("url") or "").rstrip("/")
VERSION = A2A_BAKED.get("version") or ""

HOME = Path.home()
# DeepSeek Harness's home, as dsh resolves it: $DSH_HOME unless blank, else
# ~/.dsh. The a2a package and its state live in <it>/a2a.
DSH_HOME = Path(os.environ.get("DSH_HOME", "").strip() or HOME / ".dsh")
DSH_PACKAGE = "a2a-dsh"
# Qwen Code's home, as Qwen resolves it: $QWEN_HOME, else ~/.qwen. The a2a
# extension goes in <it>/extensions/a2a; the controller grant beside it.
QWEN_HOME = Path(os.environ.get("QWEN_HOME", "").strip() or HOME / ".qwen")
QWEN_CONTROLLER = QWEN_HOME / "a2a-controller.json"
# The npm release has the session inbox a2a delivers through; the native
# "1.0 Preview" has none (and no extensions).
QWEN_NPM = "npm install -g @qwen-code/qwen-code"
# Qwen asks before every MCP tool call unless its user settings allow it
# (settings.permissions.allow; `mcp__a2a__*` is every tool of the server
# named a2a). Offered, never assumed: y/N, after the install.
QWEN_SETTINGS = QWEN_HOME / "settings.json"
QWEN_ALLOW = "mcp__a2a__*"
# Qwen's remote-input file. A2a writes its messages there when the running
# qwen watches it: they arrive as user messages, which Esc cancels for good
# (a peer turn from the inbox is run again). Relative, so each qwen watches
# the file in its own project. The note records when it was set: a qwen
# started before that does not watch it.
QWEN_INPUT = ".qwen/a2a-input.jsonl"
QWEN_INPUT_MARK = QWEN_HOME / "a2a-input.json"

# Hermes counts a directory as a profile only when it holds one of these.
# A bare directory is ignored by `profile list`, by gateways and by -p, so it
# is not offered here either.
HERMES_IDENTITY = ("config.yaml", ".env", "SOUL.md", "profile.yaml",
                   "auth.json", "state.db")
# Profile names that name no bot (the Hermes client refuses them as ids).
GENERIC_PROFILES = {"default", "custom", ""}
AGENT_ID = re.compile(r"^[^\s/]{1,128}$")

CLAUDE_LAUNCH = ("claude --dangerously-load-development-channels "
                 "plugin:a2a@skills-dir")
# Once managed settings allowlist a2a (claude_allowed), the plain flag.
CLAUDE_CHANNELS = "claude --channels plugin:a2a@skills-dir"


# ---------------------------------------------------------------------------
# Where each client lives, and what version an installed copy is
# ---------------------------------------------------------------------------

HARNESSES = (
    # key, name, needs token, harness home, binary
    ("claude", "Claude Code", False, ".claude", "claude"),
    ("opencode", "OpenCode", True, ".config/opencode", "opencode"),
    ("pi", "Pi", True, ".pi/agent", "pi"),
    ("codex", "Codex", True, ".codex", "codex"),
    ("hermes", "Hermes (bots)", True, ".hermes", "hermes"),
    ("kilocode", "Kilo Code", True, ".config/kilo", "kilo"),
    ("dsh", "DeepSeek Harness", True, ".dsh", "dsh"),
    ("antigravity", "Antigravity CLI", True, ".gemini/antigravity-cli", "agy"),
    ("qwen", "Qwen Code", True, ".qwen", "qwen"),
)
# What an agy permission allow rule for a2a's tools looks like: plugin a2a,
# server a2a. MCP tools ask before every call until it is added.
AGY_ALLOW = "mcp(a2a_a2a/*)"
NAMES = {h[0]: h[1] for h in HARNESSES}


def install_dir(key, profile_home=None):
    """Where a client is written. Hermes: per bot, so per profile home."""
    return {
        "claude": HOME / ".claude" / "skills" / "a2a",
        "opencode": HOME / ".config" / "opencode" / "plugins",
        "pi": HOME / ".pi" / "agent" / "extensions" / "a2a",
        "codex": HOME / ".codex" / "a2a",
        # Kilo scans {plugin,plugins}/ under ~/.config/kilo: ONE of them, or
        # the same file loads twice.
        "kilocode": HOME / ".config" / "kilo" / "plugins",
        # A dsh package, added to a profile by dsh's own command. Outside
        # every profile root, where dsh watches for changes.
        "dsh": DSH_HOME / "a2a" / "plugin",
        # An Antigravity plugin folder, where agy keeps installed plugins
        # (its documented global install place; both the CLI and the app
        # load it from here).
        "antigravity": HOME / ".gemini" / "config" / "plugins" / "a2a",
        # A Qwen extension folder: Qwen loads every folder here at startup,
        # with no command (measured on 0.29.5).
        "qwen": QWEN_HOME / "extensions" / "a2a",
    }.get(key) or (profile_home / "plugins" / "a2a")


BAKED_LINE = re.compile(r"^(const |globalThis\.)?A2A_BAKED = \{")


def _baked_field(path, field):
    """One field of a client's baked line, WITHOUT returning the line.

    OpenCode, Pi, Codex and Hermes carry url, token, agent and version on one
    line. Only the asked-for field is pulled out of it; the line — and the
    token on it — is never returned, printed or kept. None: no such file.
    """
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                if BAKED_LINE.match(line):
                    m = re.search(r'"%s":\s*"([^"]*)"' % re.escape(field),
                                  line)
                    return m.group(1) if m else ""
    except OSError:
        return None
    return ""


def client_file(key, profile_home=None):
    """The installed file that carries a client's baked line."""
    d = install_dir(key, profile_home)
    return {"opencode": d / "a2a-opencode.js", "pi": d / "index.ts",
            "codex": d / "a2a-codex.py", "hermes": d / "__init__.py",
            "kilocode": d / "a2a-kilocode.js", "dsh": d / "a2a-dsh.js",
            "antigravity": d / "a2a-antigravity.py",
            "qwen": d / "a2a-qwen.py"}.get(key)


def installed_version(key, profile_home=None):
    """The installed client's version; "" if installed but unstamped; None
    if not installed."""
    d = install_dir(key, profile_home)
    if key == "claude":
        p = d / ".mcp.json"
        if not p.is_file():
            return None
        try:
            env = json.loads(p.read_text())["mcpServers"]["a2a-channel"]["env"]
            return env.get("A2A_CLIENT_VERSION") or ""
        except Exception:
            return ""
    if key == "hermes":
        p = d / "plugin.yaml"
        if not p.is_file():
            return None
        m = re.search(r'(?m)^version:\s*"?([^"\s]*)"?', p.read_text())
        v = m.group(1) if m else ""
        return "" if v == "0.0.0" else v
    p = client_file(key)
    if not p.is_file():
        return None
    return _baked_field(p, "version") or ""


def harness_found(key):
    home, binary = next((h[3], h[4]) for h in HARNESSES if h[0] == key)
    where = {"dsh": DSH_HOME, "qwen": QWEN_HOME}.get(key) or HOME / home
    return where.is_dir() or shutil.which(binary) is not None


_qwen_asked = {}


def qwen_version():
    """`qwen --version` as it prints it ("0.29.5"), "" when it cannot be
    asked. Read-only, asked once per run, and its output is read, never
    shown."""
    if "v" not in _qwen_asked:
        try:
            r = subprocess.run(["qwen", "--version"],
                               stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE,
                               stderr=subprocess.DEVNULL, text=True,
                               errors="replace", timeout=30)
            m = re.search(r"\d+\.\d+\.\d+\S*", r.stdout or "")
            _qwen_asked["v"] = m.group(0) if m else ""
        except (OSError, subprocess.SubprocessError):
            _qwen_asked["v"] = ""
    return _qwen_asked["v"]


def qwen_has_inbox(version):
    """Whether this Qwen Code can be delivered into: 0.29 or later on the
    0.x line (the npm release). The 1.x "Preview" has no session inbox and
    loads no extensions. None when the version is not known."""
    m = re.match(r"(\d+)\.(\d+)\.", version or "")
    if not m:
        return None
    major, minor = int(m.group(1)), int(m.group(2))
    return major == 0 and minor >= 29


def dsh_profile_has(profile):
    """Whether a dsh profile already lists the a2a package — `dsh plugin
    add` writes it into the profile's package.json dependencies."""
    try:
        data = json.loads((DSH_HOME / "profiles" / profile / "package.json")
                          .read_text())
    except (OSError, ValueError):
        return False
    return isinstance(data, dict) and \
        DSH_PACKAGE in (data.get("dependencies") or {})


def hermes_profiles():
    """(name, home) of every Hermes bot here: `default` is ~/.hermes itself."""
    root = HOME / ".hermes"
    found = []
    if any((root / f).exists() for f in HERMES_IDENTITY):
        found.append(("default", root))
    pdir = root / "profiles"
    if pdir.is_dir():
        for d in sorted(pdir.iterdir()):
            if d.is_dir() and any((d / f).exists() for f in HERMES_IDENTITY):
                found.append((d.name, d))
    return found


def codex_registered():
    """Whether ~/.codex/config.toml already registers an `a2a` MCP server."""
    p = HOME / ".codex" / "config.toml"
    if not p.is_file():
        return False
    try:
        import tomllib
        with open(p, "rb") as f:
            return "a2a" in (tomllib.load(f).get("mcp_servers") or {})
    except Exception:
        text = p.read_text(errors="replace")
        return re.search(r'(?m)^\s*\[mcp_servers\.("a2a"|a2a)\]', text) \
            is not None


CODEX_LAZY = "mcp_lazy_stdio_startup"


def codex_lazy_start():
    """Does this Codex start a2a in a new chat only at its first a2a tool
    call? True means: offer `codex features disable mcp_lazy_stdio_startup`.

    Codex 0.172 turned that feature on by default: an optional stdio MCP
    server whose tools Codex has cached is not started for a new chat until
    one is called, so the chat gets no stream, no catch-up, no brief.
    `required = true` on the server would exempt it, but a required server
    that fails to start stops every Codex session, in every project — so it
    is not used. A value config.toml already sets is left alone; otherwise
    Codex itself is asked, read-only (`codex features list`), because an
    older Codex has no such feature and `codex features disable` refuses an
    unknown one. Its output is read, never shown."""
    p = HOME / ".codex" / "config.toml"
    try:
        text = p.read_text(errors="replace")
    except OSError:
        text = ""
    try:
        import tomllib
        if CODEX_LAZY in (tomllib.loads(text).get("features") or {}):
            return False
    except Exception:
        if re.search(r"(?ms)^\[features\][^\[]*?^\s*" + CODEX_LAZY + r"\s*=",
                     text):
            return False
    try:
        r = subprocess.run(["codex", "features", "list"],
                           stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                           stderr=subprocess.DEVNULL, text=True,
                           errors="replace", timeout=30)
    except (OSError, subprocess.SubprocessError):
        return False
    m = re.search(r"(?m)^" + CODEX_LAZY + r"\s+.*?\s(true|false)\s*$",
                  r.stdout or "")
    return bool(m and m.group(1) == "true")


# ---------------------------------------------------------------------------
# Rows and the checklist keys — pure, so they are testable with no terminal
# ---------------------------------------------------------------------------

def _state(v, found):
    # Not "current": the version stays the same across many changes to a
    # client, so whether the files are current is only known after the
    # download, by comparing them (Target.same).
    if v is not None:
        return (f"installed {v or '(unstamped)'} {G.arrow} {VERSION}"
                if v != VERSION else f"installed {VERSION}")
    return "found, not installed" if found else "not found"


def harness_rows():
    """One row per harness. Installed ones start ticked: an update is ENTER."""
    rows = []
    for key, name, _, _, _ in HARNESSES:
        found = harness_found(key)
        if key == "hermes":
            vs = [installed_version("hermes", h) for _, h in hermes_profiles()]
            have = [v for v in vs if v is not None]
            v = (have[0] if len(set(have)) == 1 else "mixed") if have else None
        else:
            v = installed_version(key)
        rows.append({"key": key, "label": f"{name} {G.dash} {_state(v, found)}",
                     "enabled": found or v is not None,
                     "checked": v is not None})
    return rows


def key_name(k, typing=False):
    """A typed character as a key name. `typing` (an input field): letters
    stay letters, so j, k, q and space are text there, not navigation."""
    special = {"\n": "enter", "\r": "enter", "\x1b": "esc",
               "\x7f": "backspace", "\b": "backspace", "\x15": "clear"}
    if k in special:
        return special[k]
    if typing:
        return k
    return {"k": "up", "j": "down", " ": "toggle", "q": "esc"}.get(k, k)


def checklist_key(rows, cursor, key):
    """Apply one key to a checklist: (rows, cursor, done).

    `key` is a name — up, down, top, bottom, pgup, pgdn, toggle, enter, esc —
    so the curses screen and the tests share this exactly. `done` is None
    while the list is open, "ok" on ENTER with at least one row ticked,
    "cancel" on ESC. A row that is not enabled (harness not found) can be
    neither ticked nor confirmed.
    """
    rows = [dict(r) for r in rows]
    last = len(rows) - 1
    if key == "up":
        cursor = max(0, cursor - 1)
    elif key == "down":
        cursor = min(last, cursor + 1)
    elif key == "top":
        cursor = 0
    elif key == "bottom":
        cursor = last
    elif key == "pgup":
        cursor = max(0, cursor - 10)
    elif key == "pgdn":
        cursor = min(last, cursor + 10)
    elif key == "toggle" and rows and rows[cursor]["enabled"]:
        rows[cursor]["checked"] = not rows[cursor]["checked"]
    elif key == "enter":
        if any(r["checked"] and r["enabled"] for r in rows):
            return rows, cursor, "ok"
    elif key == "esc":
        return rows, cursor, "cancel"
    return rows, cursor, None


# ---------------------------------------------------------------------------
# Talking to the broker
# ---------------------------------------------------------------------------

SECRET = {"tokens": []}       # every token typed, whichever harness it is for


def redact(text):
    """Every line that leaves this program goes through here."""
    text = str(text)
    for t in SECRET["tokens"]:
        if t:
            text = text.replace(t, "<token>")
            text = text.replace(urllib.parse.quote(t, safe=""), "<token>")
    return text


def _get(path, token=None, timeout=30):
    headers = {"User-Agent": f"a2a-install/{VERSION}"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(URL + path, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def check_token(token):
    """/me for this token, or None when the broker refuses it.

    No agent is named: /me answers a bare token, and naming an agent would
    pin an unowned one to it.
    """
    try:
        return json.loads(_get("/me", token=token, timeout=20))
    except urllib.error.HTTPError as e:
        if e.code in (401, 403):
            return None
        raise


def fetch(key, token, agent="", profile=""):
    q = urllib.parse.quote(token, safe="")
    path = {"claude": "/a2a-claudecode.tar.gz", "opencode": f"/install/{q}",
            "pi": f"/install/pi/{q}", "codex": f"/install/codex/{q}",
            "hermes": f"/install/hermes/{q}", "kilocode": f"/install/kilocode/{q}",
            "dsh": f"/install/dsh/{q}",
            "antigravity": f"/install/antigravity/{q}",
            "qwen": f"/install/qwen/{q}"}[key]
    query = {}
    if key != "claude" and agent:
        query["agent"] = agent
    if key == "hermes" and profile:
        # The bot it is baked for: Hermes copies the plugins folder when it
        # clones a bot, and the plugin honours a baked id only here.
        query["profile"] = profile
    if query:
        path += "?" + urllib.parse.urlencode(query)
    return _get(path)


def baked_for(path, profile):
    """The agent id baked into a Hermes bot's plugin, if it was baked for
    THAT bot. The line names its profile; an older line names none, and then
    only a generic profile's id is its own — the only kind this installer
    ever baked one for. A named bot's unmarked id came with the plugins
    folder when Hermes cloned it from another bot, and must not be kept."""
    agent = _baked_field(path, "agent") or ""
    meant = _baked_field(path, "profile") or ""
    if meant:
        return agent if meant == profile else ""
    return agent if profile in GENERIC_PROFILES else ""


def unpack(data):
    """[(relative path, bytes, mode)] from a .tar.gz, refusing anything that
    is not a plain file at a plain relative path."""
    out = []
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as t:
        for m in t.getmembers():
            if m.isdir():
                continue
            parts = Path(m.name).parts
            if (not m.isfile() or m.name.startswith("/") or not parts
                    or ".." in parts):
                raise ValueError(f"refusing archive member {m.name!r}")
            out.append((Path(*parts), t.extractfile(m).read(),
                        (m.mode & 0o777) or 0o644))
    return out


def write_file(path, data, mode):
    """Write beside, then rename over: a crash never leaves half a file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.a2a-tmp")
    with open(tmp, "wb") as f:
        f.write(data)
    os.chmod(tmp, mode)
    os.replace(tmp, path)


def tilde(p):
    s = str(p)
    h = str(HOME)
    return "~" + s[len(h):] if s == h or s.startswith(h + os.sep) else s


# ---------------------------------------------------------------------------
# Glyphs: unicode where the terminal takes it
# ---------------------------------------------------------------------------

class G:
    check, cross, dot, arrow, dash, bullet, updown, warn = (
        "x", "!", "*", "->", "-", "-", "up/down", "!")

    @classmethod
    def setup(cls):
        try:
            locale.setlocale(locale.LC_ALL, "")
        except locale.Error:
            pass
        if "utf" in (locale.getpreferredencoding(False) or "").lower():
            (cls.check, cls.cross, cls.dot, cls.arrow, cls.dash, cls.bullet,
             cls.updown, cls.warn) = ("✓", "✗", "•", "→", "—",
                                      "·", "↑↓", "⚠")


# ---------------------------------------------------------------------------
# Two faces for the same questions
# ---------------------------------------------------------------------------

class Cancelled(Exception):
    pass


class PlainUI:
    """Line prompts. Used with no curses terminal, and by the tests."""

    def __init__(self, inp):
        self.inp = inp

    def _line(self, prompt):
        sys.stdout.write(prompt)
        sys.stdout.flush()
        line = self.inp.readline()
        if not line:
            raise Cancelled()
        return line.rstrip("\r\n")

    def say(self, *lines):
        for line in lines:
            print(redact(line))
        sys.stdout.flush()

    def status(self, text):
        self.say(text)

    def notice(self, title, lines):
        self.say("", title, *lines)

    def checklist(self, title, rows, prompt="Numbers to install", note=""):
        while True:
            self.say("", f"{title}")
            if note:
                self.say(f"  {note}")
            for i, r in enumerate(rows, 1):
                box = (G.check if r["checked"] else " ") if r["enabled"] else "-"
                self.say(f"  {i}) [{box}] {r['label']}")
            ans = self._line(f"{prompt}, separated by spaces "
                             "(ENTER keeps the ticked ones, q cancels): ")
            ans = ans.strip().lower()
            if ans in ("q", "quit", "esc"):
                raise Cancelled()
            if not ans:
                picked = [i for i, r in enumerate(rows) if r["checked"]]
            elif ans == "all":
                picked = [i for i, r in enumerate(rows) if r["enabled"]]
            else:
                try:
                    picked = sorted({int(x) - 1
                                     for x in re.split(r"[\s,]+", ans) if x})
                except ValueError:
                    self.say("  type numbers from the list")
                    continue
                if any(i < 0 or i >= len(rows) or not rows[i]["enabled"]
                       for i in picked):
                    self.say("  only rows that were found can be picked")
                    continue
            if picked:
                return picked
            self.say("  pick at least one")

    def ask(self, title, prompt, default="", secret=False, error=""):
        if error:
            self.say(f"  {error}")
        if secret and hasattr(self.inp, "isatty") and self.inp.isatty():
            import getpass
            value = getpass.getpass(f"{prompt}: ", stream=sys.stdout)
        else:
            shown = f" [{default}]" if default else ""
            value = self._line(f"{prompt}{shown}: ")
        return value.strip() or default

    def confirm(self, title, lines, prompt="Install?"):
        self.say("", title, *lines)
        return self.yes_no(prompt)

    def yes_no(self, prompt, default=True):
        ans = self._line(f"{prompt} {'[Y/n]' if default else '[y/N]'} "
                         ).strip().lower()
        return default if ans == "" else ans in ("y", "yes")

    def close(self):
        pass


class CursesUI:
    """The same questions as screens, in the manner of `hermes plugins`."""

    def __init__(self):
        import curses
        self.c = curses
        os.environ.setdefault("ESCDELAY", "25")
        self.scr = curses.initscr()
        curses.noecho()
        curses.cbreak()
        self.scr.keypad(True)
        try:
            curses.curs_set(0)
        except curses.error:
            pass
        self.head = self.ok = curses.A_BOLD
        self.dim = curses.A_DIM
        if curses.has_colors():
            try:
                curses.start_color()
                curses.use_default_colors()
                curses.init_pair(1, curses.COLOR_YELLOW, -1)
                curses.init_pair(2, curses.COLOR_GREEN, -1)
                self.head = curses.color_pair(1) | curses.A_BOLD
                self.ok = curses.color_pair(2)
            except curses.error:
                pass

    def close(self):
        try:
            self.c.endwin()
        except Exception:
            pass

    # -- drawing --
    def _put(self, y, x, text, attr=0):
        h, w = self.scr.getmaxyx()
        if 0 <= y < h and x < w - 1:
            try:
                self.scr.addnstr(y, x, redact(text), w - 1 - x, attr)
            except self.c.error:
                pass

    def _frame(self, title, keys):
        self.scr.erase()
        self._put(0, 0, title, self.head)
        self._put(1, 2, keys, self.dim)
        self._put(2, 2, f"a2a {VERSION} from {URL}", self.dim)

    def _key(self, typing=False):
        """The next key as a name. `typing`: letters stay letters (an input
        field), so j, k, q and space are not navigation there."""
        try:
            if hasattr(self.scr, "get_wch"):
                k = self.scr.get_wch()
            else:                   # a curses built without wide chars
                k = self.scr.getch()
                if 0 <= k < 256:
                    k = chr(k)
        except self.c.error:
            return None
        except KeyboardInterrupt:
            raise Cancelled()
        names = {self.c.KEY_UP: "up", self.c.KEY_DOWN: "down",
                 self.c.KEY_HOME: "top", self.c.KEY_END: "bottom",
                 self.c.KEY_PPAGE: "pgup", self.c.KEY_NPAGE: "pgdn",
                 self.c.KEY_ENTER: "enter", self.c.KEY_BACKSPACE: "backspace"}
        if isinstance(k, int):
            return names.get(k)
        return key_name(k, typing)

    # -- screens --
    def say(self, *lines):
        pass                       # screens redraw; nothing scrolls here

    def status(self, text):
        self._frame("a2a installer", "")
        self._put(4, 2, text)
        self.scr.refresh()

    def notice(self, title, lines):
        self._frame(title, "any key to continue")
        for i, line in enumerate(lines):
            self._put(4 + i, 2, line)
        self.scr.refresh()
        self._key()

    def checklist(self, title, rows, prompt=None, note=""):
        keys = (f"{G.updown}/j/k navigate  SPACE toggle  ENTER confirm  "
                "ESC cancel")
        cursor = next((i for i, r in enumerate(rows) if r["enabled"]), 0)
        top = 0
        while True:
            h, _ = self.scr.getmaxyx()
            room = max(1, h - 5)
            top = min(max(top, cursor - room + 1), cursor)
            self._frame(title, keys)
            if note:
                self._put(3, 2, note, self.dim)
            for i, r in enumerate(rows[top:top + room]):
                n = top + i
                box = G.check if r["checked"] else " "
                mark = G.arrow if n == cursor else " "
                attr = (self.dim if not r["enabled"]
                        else self.ok if r["checked"] else 0)
                if n == cursor:
                    attr |= self.c.A_BOLD
                self._put(4 + i, 1, f"{mark} [{box}] {r['label']}", attr)
            self.scr.refresh()
            rows, cursor, done = checklist_key(rows, cursor, self._key())
            if done == "cancel":
                raise Cancelled()
            if done == "ok":
                return [i for i, r in enumerate(rows)
                        if r["checked"] and r["enabled"]]

    def ask(self, title, prompt, default="", secret=False, error=""):
        value = default
        try:
            self.c.curs_set(1)
        except self.c.error:
            pass
        try:
            while True:
                self._frame(title, "ENTER confirm  ESC cancel")
                self._put(4, 2, prompt)
                shown = G.dot * len(value) if secret else value
                self._put(6, 2, f"> {shown}")
                if error:
                    self._put(8, 2, error, self.head)
                try:
                    self.scr.move(6, min(4 + len(shown),
                                         self.scr.getmaxyx()[1] - 2))
                except self.c.error:
                    pass
                self.scr.refresh()
                k = self._key(typing=True)
                if k == "enter":
                    return value.strip()
                if k == "esc":
                    raise Cancelled()
                if k == "backspace":
                    value = value[:-1]
                elif k == "clear":
                    value = ""
                elif isinstance(k, str) and len(k) == 1 and k.isprintable():
                    value += k
        finally:
            try:
                self.c.curs_set(0)
            except self.c.error:
                pass

    def confirm(self, title, lines, prompt="Install?"):
        top = 0
        while True:
            h, _ = self.scr.getmaxyx()
            room = max(1, h - 5)
            self._frame(title, f"ENTER {prompt.rstrip('?').lower()}  "
                               f"ESC cancel  {G.updown} scroll")
            for i, line in enumerate(lines[top:top + room]):
                self._put(4 + i, 2, line)
            self.scr.refresh()
            k = self._key()
            if k == "enter":
                return True
            if k == "esc":
                return False
            if k in ("down", "pgdn"):
                top = min(max(0, len(lines) - room),
                          top + (1 if k == "down" else room))
            elif k in ("up", "pgup"):
                top = max(0, top - (1 if k == "up" else room))


# ---------------------------------------------------------------------------
# The flow
# ---------------------------------------------------------------------------

class Target:
    def __init__(self, key, label, dest, before, profile="", agent="",
                 token=("", None)):
        self.key, self.label, self.dest = key, label, dest
        self.before, self.profile, self.agent = before, profile, agent
        self.token, self.me = token      # the token it is fetched with, its /me
        self.files = []          # [(absolute path, bytes, mode)]
        self.same = False        # every file already on disk, byte for byte
        # OpenCode only: (path, bytes) of the one setting to write, or
        # (path, None) when its file cannot be edited. Kept apart from
        # `files`, so "already current" stays about the client.
        self.setting = None

    def compare(self):
        """Is what was downloaded exactly what is installed? This, not the
        version, decides "already current": the version stays the same
        across changes to a client."""
        try:
            self.same = bool(self.files) and all(
                p.is_file() and p.read_bytes() == data
                for p, data, _ in self.files)
        except OSError:
            self.same = False


TOKEN_PROMPT = "Paste or type the token your operator gave you (a2a_st_...)"


def ask_token(ui, title="Your a2a token", prompt=TOKEN_PROMPT):
    error = ""
    for _ in range(3):
        token = ui.ask(title, prompt, secret=True, error=error)
        if not token:
            error = "the token is empty"
            continue
        SECRET["tokens"].append(token)
        ui.status("checking the token with the broker...")
        try:
            me = check_token(token)
        except Exception as e:
            raise SystemExit(redact(f"a2a: could not reach {URL}: {e}"))
        if me is not None:
            return token, me
        error = "the broker refused that token (unknown or revoked)"
    raise SystemExit("a2a: the token was refused three times; nothing was "
                     "written. Ask your operator for a valid token.")


def ask_tokens(ui, keys):
    """{harness key: (token, /me)} for the selected harnesses that need one.

    One token for all of them unless some get their own — Hermes bots on a
    token for another station, say. Which token an installed copy carries is
    never read back, so an update asks again, and a harness that had its own
    must be given it again: the broker refuses an agent under any token but
    the one it is bound to.
    """
    many = len(keys) > 1
    first = ask_token(ui, prompt=TOKEN_PROMPT + (
        "; it is for all of them, and next you can give any its own"
        if many else ""))
    out = {k: first for k in keys}
    if not many:
        return out
    rows = [{"label": NAMES[k], "enabled": True, "checked": True}
            for k in keys]
    same = set(ui.checklist(
        "Which harnesses use this token?", rows, prompt="Numbers that use it",
        note="a harness keeps working only under the token its agent was "
             "created with"))
    for i, k in enumerate(keys):
        if i not in same:
            out[k] = ask_token(ui, f"Token for {NAMES[k]}",
                               f"Paste or type the token for {NAMES[k]} "
                               "(a2a_st_...)")
    return out


def ask_hermes(ui):
    """[(profile name, profile home, agent id)] for the bots picked."""
    profiles = hermes_profiles()
    if not profiles:
        ui.notice("Hermes", [
            "No Hermes bot was found: a bot is ~/.hermes (named default) or",
            "~/.hermes/profiles/<name>, holding config.yaml or similar.",
            "Hermes is skipped."])
        return []
    rows = []
    for name, home in profiles:
        v = installed_version("hermes", home)
        rows.append({"label": f"{name} {G.dash} {_state(v, True)}",
                     "enabled": True, "checked": v is not None})
    picked = ui.checklist("Which Hermes bots?", rows)
    out = []
    for i in picked:
        name, home = profiles[i]
        # An id baked by an earlier install FOR THIS BOT is kept: an update
        # must not quietly turn the bot into somebody else — and neither
        # must an id that came with a cloned plugins folder.
        prior = baked_for(client_file("hermes", home), name)
        agent = prior
        if name in GENERIC_PROFILES:
            error = ""
            while True:
                agent = ui.ask(
                    f"Agent id for the Hermes bot '{name}'",
                    f"'{name}' is no agent id. Which id should this bot use?",
                    default=prior, error=error)
                if AGENT_ID.match(agent or "") and agent not in GENERIC_PROFILES:
                    break
                error = "an id is one word: no spaces, no '/', not 'default'"
        out.append((name, home, agent))
    return out


def plan(selected, bots, tokens):
    targets = []
    for key in selected:
        token = tokens.get(key, ("", None))
        if key == "hermes":
            for name, home, agent in bots:
                targets.append(Target(
                    "hermes", f"Hermes bot '{name}'",
                    install_dir("hermes", home),
                    installed_version("hermes", home), name, agent, token))
        else:
            # A starting id baked by an earlier install (?agent=) is kept.
            prior = (_baked_field(client_file(key), "agent") or ""
                     if key != "claude" else "")
            targets.append(Target(key, NAMES[key], install_dir(key),
                                  installed_version(key), agent=prior,
                                  token=token))
    return targets


def download(ui, targets):
    for t in targets:
        ui.status(f"downloading the {t.label} client...")
        try:
            data = fetch(t.key, t.token, t.agent, t.profile)
        except urllib.error.HTTPError as e:
            raise SystemExit(redact(
                f"a2a: the broker would not serve the {t.label} client "
                f"(HTTP {e.code}); nothing was written."))
        except Exception as e:
            raise SystemExit(redact(f"a2a: could not download the {t.label} "
                                    f"client: {e}; nothing was written."))
        if t.key in ("opencode", "kilocode"):
            t.files = [(client_file(t.key), data, 0o644)]
        else:
            try:
                t.files = [(t.dest / rel, body, mode)
                           for rel, body, mode in unpack(data)]
            except Exception as e:
                raise SystemExit(redact(
                    f"a2a: the {t.label} download is not a usable archive "
                    f"({e}); nothing was written."))
        t.compare()
        if t.key == "opencode":
            t.setting = opencode_setting()


# ---------------------------------------------------------------------------
# OpenCode 2's one setting: keep a project loaded while OpenCode runs
# ---------------------------------------------------------------------------
# OpenCode 2 unloads a project after 60 minutes without session activity
# (packages/core/src/location-activity.ts), and the a2a plugin with it: the
# stream closes and nothing is received until a request for that project —
# a prompt — loads it again. A plugin cannot keep its project loaded, and
# viewing a session does not count. `experimental.location_idle_timeout:
# false` is OpenCode's own "never unload" (packages/schema/src/config/
# experimental.ts). It is written once, in OpenCode's global config, shown
# first. OpenCode 1.x ignores keys it does not know, so the same file stays
# valid there. The file may hold provider keys: only its path and this one
# setting are ever shown.

IDLE_KEY = "location_idle_timeout"
IDLE_SHOWN = f"experimental.{IDLE_KEY} = false"


def opencode_config_dir():
    """OpenCode's global config folder, by OpenCode's rule: $OPENCODE_CONFIG_DIR
    (packages/util/src/global.ts), else $XDG_CONFIG_HOME/opencode, else
    ~/.config/opencode (packages/util/src/global-roots.ts)."""
    explicit = os.environ.get("OPENCODE_CONFIG_DIR", "").strip()
    if explicit:
        return Path(explicit)
    base = os.environ.get("XDG_CONFIG_HOME") or str(HOME / ".config")
    return Path(base) / "opencode"


def _jsonc_tokens(text):
    """The tokens of a JSONC text, [(start, end)], comments and whitespace
    skipped. ValueError on an unterminated string or comment."""
    out, i, n = [], 0, len(text)
    while i < n:
        c = text[i]
        if c in " \t\r\n﻿":
            i += 1
        elif text.startswith("//", i):
            j = text.find("\n", i)
            i = n if j < 0 else j + 1
        elif text.startswith("/*", i):
            j = text.find("*/", i + 2)
            if j < 0:
                raise ValueError("unterminated comment")
            i = j + 2
        elif c == '"':
            j = i + 1
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            if j >= n:
                raise ValueError("unterminated string")
            out.append((i, j + 1))
            i = j + 1
        elif c in "{}[]:,":
            out.append((i, i + 1))
            i += 1
        else:
            j = i
            while j < n and text[j] not in " \t\r\n{}[]:,\"/":
                j += 1
            if j == i:
                raise ValueError("unexpected character")
            out.append((i, j))
            i = j
    return out


def _jsonc_load(text):
    """A JSONC text parsed as OpenCode parses it — comments and trailing
    commas allowed — by rebuilding strict JSON from its tokens. ValueError
    when it is not valid."""
    toks = _jsonc_tokens(text)
    parts = []
    for k, (s, e) in enumerate(toks):
        if (text[s:e] == "," and k + 1 < len(toks)
                and text[toks[k + 1][0]] in "}]"):
            continue
        parts.append(text[s:e])
    if not parts:
        raise ValueError("empty")
    return json.loads(" ".join(parts))


def _has_idle(cfg):
    exp = cfg.get("experimental") if isinstance(cfg, dict) else None
    return isinstance(exp, dict) and IDLE_KEY in exp


def _with_idle_setting(text):
    """`text` with experimental.location_idle_timeout = false added and every
    other byte kept, or None when it already sets one. ValueError when it is
    not a config OpenCode would load, or the edit does not hold."""
    if not text.strip(" \t\r\n﻿"):
        return ('{\n  "experimental": {\n    "%s": false\n  }\n}\n'
                % IDLE_KEY)
    before = _jsonc_load(text)
    if not isinstance(before, dict):
        raise ValueError("not an object")
    if _has_idle(before):
        return None
    exp = before.get("experimental")
    if exp is not None and not isinstance(exp, dict):
        raise ValueError("experimental is not an object")
    toks = _jsonc_tokens(text)
    if text[toks[0][0]] != "{":
        raise ValueError("not an object")
    # The object to add to: the LAST top-level "experimental" object (a
    # repeated key keeps its last value), else the file's own object.
    at, depth = 0, 0
    for k, (s, e) in enumerate(toks):
        tok = text[s:e]
        if (depth == 1 and tok.startswith('"') and k + 2 < len(toks)
                and text[toks[k + 1][0]] == ":"
                and text[toks[k + 2][0]] == "{"
                and json.loads(tok) == "experimental"):
            at = k + 2
        if tok in "{[":
            depth += 1
        elif tok in "}]":
            depth -= 1
    member = (f'"{IDLE_KEY}": false' if at else
              f'"experimental": {{ "{IDLE_KEY}": false }}')
    open_end = toks[at][1]
    nxt = toks[at + 1][0]
    nl = "\r\n" if "\r\n" in text else "\n"
    if text[nxt] == "}":                      # an empty object
        insert = member
    else:
        line = text.rfind("\n", 0, nxt) + 1
        indent = text[line:nxt]
        if line > open_end and not indent.strip(" \t"):
            insert = nl + indent + member + ","
        else:
            insert = member + ", "
    out = text[:open_end] + insert + text[open_end:]
    after = _jsonc_load(out)
    want = dict(before)
    want["experimental"] = {IDLE_KEY: False, **(exp or {})}
    if after != want or after["experimental"][IDLE_KEY] is not False:
        raise ValueError("the edit did not hold")
    return out


def opencode_setting():
    """What the setting needs: (path, bytes) to write; (path, None) when its
    file cannot be edited safely (a next step says so); None when there is
    nothing to do — either global file sets it already, to any value: yours
    wins.

    The file is the one OpenCode's own Config.update writes
    (packages/core/src/config.ts): the last of opencode.json / opencode.jsonc
    that exists, else a new opencode.jsonc."""
    d = opencode_config_dir()
    present = [d / n for n in ("opencode.json", "opencode.jsonc")
               if (d / n).is_file()]
    for p in present:
        try:
            # Bytes, decoded: read_text() would turn CRLF into LF and the
            # write would then change every line ending in the file.
            if _has_idle(_jsonc_load(p.read_bytes().decode("utf-8"))):
                return None
        except (OSError, ValueError, UnicodeDecodeError):
            continue
    path = present[-1] if present else d / "opencode.jsonc"
    try:
        new = _with_idle_setting(path.read_bytes().decode("utf-8")
                                 if path.is_file() else "")
    except (OSError, ValueError, UnicodeDecodeError):
        return path, None
    return None if new is None else (path, new.encode("utf-8"))


def _mode_of(path, default=0o644):
    """Keep a file's own permissions: a config holding keys may be 0600."""
    try:
        return path.stat().st_mode & 0o777
    except OSError:
        return default


# --- Qwen Code: the allow rule for a2a's tools ---------------------------------
# Qwen 0.29.5 asks before every MCP tool call, and an approval rejected (Esc)
# inside a turn an a2a message started cancels that turn — which Qwen then
# runs again, from the front of its queue, with no limit. The installer
# OFFERS to add one rule, QWEN_ALLOW, to permissions.allow in Qwen's user
# settings, and adds nothing else. The file may hold provider keys: only its
# path is ever shown, and every other byte is kept.
#
# Qwen reads it as strip-json-comments, then strict JSON.parse
# (loadSettings): comments are fine, a trailing comma is not — so the check
# here is that strict reading, never the laxer one OpenCode's needs.

def _qwen_load(text):
    """settings.json as Qwen reads it. ValueError when Qwen could not."""
    toks = _jsonc_tokens(text)
    if not toks:
        raise ValueError("empty")
    return json.loads(" ".join(text[s:e] for s, e in toks))


def _qwen_allows(cfg):
    """Whether these settings already let a2a's tools run without asking:
    a rule for the whole server, in either list Qwen merges into `allow`."""
    if not isinstance(cfg, dict):
        return False
    lists = [(cfg.get("permissions") or {}).get("allow")
             if isinstance(cfg.get("permissions"), dict) else None,
             (cfg.get("tools") or {}).get("allowed")
             if isinstance(cfg.get("tools"), dict) else None]
    return any(isinstance(rules, list)
               and any(r in (QWEN_ALLOW, "mcp__a2a") for r in rules)
               for rules in lists)


def _jsonc_member(text, toks, opener, key, kind):
    """The token index of the opener (`{` or `[`, per `kind`) of the LAST
    member `key` directly inside the object opened at toks[opener], or None.
    A repeated key keeps its last value, so the last one is the live one."""
    found, depth = None, 0
    for k in range(opener + 1, len(toks)):
        tok = text[toks[k][0]:toks[k][1]]
        if (depth == 0 and tok.startswith('"') and k + 2 < len(toks)
                and text[toks[k + 1][0]] == ":"
                and text[toks[k + 2][0]] == kind
                and json.loads(tok) == key):
            found = k + 2
        if tok in "{[":
            depth += 1
        elif tok in "}]":
            if depth == 0:
                break
            depth -= 1
    return found


def _jsonc_insert_first(text, toks, at, item):
    """`text` with `item` inserted as the first entry of the container opened
    at toks[at], laid out like the entry it goes before."""
    open_end = toks[at][1]
    nxt = toks[at + 1][0]
    nl = "\r\n" if "\r\n" in text else "\n"
    if text[nxt] in "}]":                     # an empty container
        insert = item
    else:
        line = text.rfind("\n", 0, nxt) + 1
        indent = text[line:nxt]
        if line > open_end and not indent.strip(" \t"):
            insert = nl + indent + item + ","
        else:
            insert = item + ", "
    return text[:open_end] + insert + text[open_end:]


def _with_qwen_allow(text):
    """`text` with QWEN_ALLOW first in permissions.allow and every other byte
    kept, or None when a2a's tools are allowed already. ValueError when it is
    not settings Qwen would load, or the edit does not hold."""
    rule = json.dumps(QWEN_ALLOW)
    if not text.strip(" \t\r\n﻿"):
        return '{\n  "permissions": {\n    "allow": [%s]\n  }\n}\n' % rule
    before = _qwen_load(text)
    if not isinstance(before, dict):
        raise ValueError("not an object")
    if _qwen_allows(before):
        return None
    perm = before.get("permissions")
    if perm is not None and not isinstance(perm, dict):
        raise ValueError("permissions is not an object")
    allow = (perm or {}).get("allow")
    if allow is not None and not isinstance(allow, list):
        raise ValueError("permissions.allow is not a list")
    toks = _jsonc_tokens(text)
    if text[toks[0][0]] != "{":
        raise ValueError("not an object")
    p = _jsonc_member(text, toks, 0, "permissions", "{")
    a = _jsonc_member(text, toks, p, "allow", "[") if p is not None else None
    if a is not None:
        out = _jsonc_insert_first(text, toks, a, rule)
    elif p is not None:
        out = _jsonc_insert_first(text, toks, p, f'"allow": [{rule}]')
    else:
        out = _jsonc_insert_first(text, toks, 0,
                                  f'"permissions": {{ "allow": [{rule}] }}')
    after = _qwen_load(out)
    want = dict(before)
    want["permissions"] = dict(perm or {}, allow=[QWEN_ALLOW] + (allow or []))
    if after != want:
        raise ValueError("the edit did not hold")
    return out


def _qwen_input_of(cfg):
    dual = cfg.get("dualOutput") if isinstance(cfg, dict) else None
    value = dual.get("inputFile") if isinstance(dual, dict) else None
    return value if isinstance(value, str) and value.strip() else None


def _with_qwen_input(text):
    """`text` with dualOutput.inputFile = QWEN_INPUT and every other byte
    kept, or None when an input file is set already (yours wins). ValueError
    when it is not settings Qwen would load, or the edit does not hold."""
    member = f'"inputFile": {json.dumps(QWEN_INPUT)}'
    if not text.strip(" \t\r\n﻿"):
        return '{\n  "dualOutput": {\n    %s\n  }\n}\n' % member
    before = _qwen_load(text)
    if not isinstance(before, dict):
        raise ValueError("not an object")
    if _qwen_input_of(before):
        return None
    dual = before.get("dualOutput")
    if dual is not None and not isinstance(dual, dict):
        raise ValueError("dualOutput is not an object")
    toks = _jsonc_tokens(text)
    if text[toks[0][0]] != "{":
        raise ValueError("not an object")
    d = _jsonc_member(text, toks, 0, "dualOutput", "{")
    out = (_jsonc_insert_first(text, toks, d, member) if d is not None else
           _jsonc_insert_first(text, toks, 0,
                               f'"dualOutput": {{ {member} }}'))
    after = _qwen_load(out)
    want = dict(before)
    want["dualOutput"] = dict(dual or {}, inputFile=QWEN_INPUT)
    if after != want:
        raise ValueError("the edit did not hold")
    return out


def qwen_input_setting():
    """As qwen_allow_setting(), for dualOutput.inputFile."""
    path = QWEN_SETTINGS
    try:
        new = _with_qwen_input(path.read_bytes().decode("utf-8")
                               if path.is_file() else "")
    except (OSError, ValueError, UnicodeDecodeError):
        return path, None
    return None if new is None else (path, new.encode("utf-8"))


def qwen_allow_setting():
    """What the rule needs: (path, bytes) to write; (path, None) when the
    file cannot be edited safely (a step says so); None when there is
    nothing to do — a2a's tools are allowed already."""
    path = QWEN_SETTINGS
    try:
        # Bytes, decoded: read_text() would turn CRLF into LF and the write
        # would then change every line ending in the file.
        new = _with_qwen_allow(path.read_bytes().decode("utf-8")
                               if path.is_file() else "")
    except (OSError, ValueError, UnicodeDecodeError):
        return path, None
    return None if new is None else (path, new.encode("utf-8"))


_gateway_chats = []


def hermes_runs_chats_in_gateway():
    """Does this Hermes run its chats in a gateway (Desktop's `hermes gateway
    ensure`: v0.23.0 and some v0.22.x)? Asked of Hermes itself, read-only and
    once, because the version numbers would not say: v0.22.1 has it, v0.22.2
    does not. Its output is read, never shown."""
    if not _gateway_chats:
        try:
            r = subprocess.run(["hermes", "gateway", "--help"],
                               stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT,
                               text=True, errors="replace", timeout=30)
            _gateway_chats.append(re.search(r"\bensure\b", r.stdout or "")
                                  is not None)
        except (OSError, subprocess.SubprocessError):
            _gateway_chats.append(False)
    return _gateway_chats[0]


def _hermes_config(home):
    """(a2a plugin enabled, a2a may start turns, a2a switched on by "enable
    a2a here") from a bot's config.yaml.

    Read conservatively, without a YAML library: only the plain block layout
    `hermes config set` and `hermes plugins enable` write is recognised, and
    anything else counts as NOT done — the cost of a wrong "not done" is one
    harmless command offered again, the cost of a wrong "done" is a bot that
    silently never loads a2a.
    """
    try:
        text = (home / "config.yaml").read_text(errors="replace")
    except OSError:
        return False, False, False
    path, enabled, disabled, allowed, on = [], False, False, False, False
    for raw in text.splitlines():
        if not raw.strip() or raw.lstrip().startswith("#"):
            continue
        line = raw.split(" #", 1)[0].rstrip()
        indent = len(line) - len(line.lstrip())
        s = line.strip()
        if s.startswith("- "):
            while path and path[-1][0] > indent:
                path.pop()
            item = s[2:].strip().strip("'\"")
            keys = [k for _, k in path]
            if item == "a2a" and keys == ["plugins", "enabled"]:
                enabled = True
            if item == "a2a" and keys == ["plugins", "disabled"]:
                disabled = True
            continue
        key, sep, value = s.partition(":")
        if not sep:
            continue
        while path and path[-1][0] >= indent:
            path.pop()
        keys = [k for _, k in path] + [key.strip().strip("'\"")]
        value = value.strip()
        if value.startswith("[") and value.endswith("]"):
            items = [v.strip().strip("'\"") for v in value[1:-1].split(",")]
            if keys == ["plugins", "enabled"] and "a2a" in items:
                enabled = True
            if keys == ["plugins", "disabled"] and "a2a" in items:
                disabled = True
        elif keys == ["plugins", "entries", "a2a", "allow_gateway_injection"]:
            allowed = value.lower() in ("true", "yes", "on")
        elif keys == ["plugins", "entries", "a2a", "settings", "enabled"]:
            # The plugin's own switch ("enable a2a here" writes it).
            on = value.lower() in ("true", "yes", "on")
        if not value:
            path.append((indent, keys[-1]))
    own = _hermes_state_on(home)
    return enabled and not disabled, allowed, (on if own is None else own)


def _hermes_state_on(home):
    """The plugin's own switch, from its own state — Hermes's per-plugin
    store, <bot>/plugin-data/agent-plugin-<id>-<hash>/state.json, where the
    plugin keeps its settings now instead of config.yaml. None when there
    is no such state (a bot set up before: config.yaml decides). A state
    recorded in another profile's home (copied with --clone-all) is not
    this bot's switch."""
    for path in sorted((home / "plugin-data").glob("agent-plugin-a2a*/"
                                                   "state.json")):
        try:
            state = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        if not isinstance(state, dict) or not any(
                k in state for k in ("enabled", "route", "home")):
            continue
        written_in = state.get("home")
        if written_in and written_in != str(Path(home).resolve()):
            return False
        return state.get("enabled") is True
    return None


# Claude Code's managed settings: they win over the user's, so a2a switched
# off there is off whatever the user's file says.
CLAUDE_MANAGED = (
    Path("/Library/Application Support/ClaudeCode/managed-settings.json"),
    Path("/etc/claude-code/managed-settings.json"),
)


def _a2a_entry(mapping):
    """(key, value) of the a2a plugin in a Claude Code settings map, keyed
    "a2a@<marketplace>"; (None, None) if absent."""
    if isinstance(mapping, dict):
        for k, v in mapping.items():
            if k == "a2a" or str(k).startswith("a2a@"):
                return k, v
    return None, None


def claude_state():
    """Why Claude Code's installed a2a cannot work, or None: "off" (switched
    off in /plugin), "off_no_token" (off, and the plugin's hook cleared its
    token, as it does on every switch-off) or "no_token".

    Read only. The installer never writes Claude Code's settings — the switch
    and the token are /plugin's — and of the token it looks only at whether
    the key exists: its value is never read into anything, shown or kept.
    A project's own settings may differ; this checks what applies everywhere.
    """
    if not install_dir("claude").is_dir():
        return None

    def load(path):
        try:
            data = json.loads(path.read_text())
        except (OSError, ValueError):
            return {}
        return data if isinstance(data, dict) else {}

    user = load(HOME / ".claude" / "settings.json")
    enabled = None
    for settings in [load(p) for p in CLAUDE_MANAGED] + [user]:
        key, value = _a2a_entry(settings.get("enabledPlugins"))
        if key is not None:
            enabled = value
            break
    _, cfg = _a2a_entry(user.get("pluginConfigs"))
    opts = cfg.get("options") if isinstance(cfg, dict) else None
    has_token = isinstance(cfg, dict) and (
        "token" in cfg or (isinstance(opts, dict) and "token" in opts))
    if enabled is False:
        return "off" if has_token else "off_no_token"
    return None if has_token else "no_token"


def claude_allowed():
    """Whether Claude Code's managed settings put a2a on the channel
    allowlist (`allowedChannelPlugins` holding {marketplace: skills-dir,
    plugin: a2a}), so a plain `--channels` loads it with no development flag.

    Read only, like claude_state(). Claude Code reads that key ONLY from a
    managed source (user and project settings are ignored), so only those
    files are looked at. A personal account honours it: measured 2026-11-27.
    The installer never creates or edits that file — it needs admin rights
    and is the person's choice; the README says how."""
    for path in CLAUDE_MANAGED:
        try:
            data = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        allowed = data.get("allowedChannelPlugins") if isinstance(
            data, dict) else None
        if isinstance(allowed, list) and any(
                isinstance(e, dict) and e.get("plugin") == "a2a"
                and e.get("marketplace") == "skills-dir" for e in allowed):
            return True
    return False


def claude_launch():
    """The line that starts Claude Code with a2a's channel."""
    return CLAUDE_CHANNELS if claude_allowed() else CLAUDE_LAUNCH


def claude_advice(state, first):
    """The lines that tell what to do about claude_state(), or []."""
    a = G.arrow
    launch = claude_launch()
    if state in ("off", "off_no_token"):
        gone = state == "off_no_token"
        return [("Claude Code: a2a is switched OFF"
                 + (", and its token is gone (the plugin clears it when it is "
                    "switched off)" if gone else "") + "."),
                f"In Claude Code: /plugin {a} a2a {a} Enable"
                + (f" {a} paste your token" if gone else "")
                + ". Then start your sessions with:",
                f"   {launch}"]
    if state == "no_token" and first:
        return ["Claude Code: start it with",
                f"   {launch}",
                f"then type /plugin {a} enable a2a {a} paste your token."]
    if state == "no_token":
        return ["Claude Code: a2a has no token.",
                f"In Claude Code: /plugin {a} a2a {a} Disable, then Enable "
                f"{a} paste your token. Then start your sessions with:",
                f"   {launch}"]
    return []


def setup_needed(targets):
    """The harness commands still needed: [(whose, what it does, argv)].

    Only what is not done yet. An update of a Codex that is registered, or of
    a bot whose a2a is already enabled and allowed, asks for nothing. No
    gateway restart is run: on a Hermes that serves every bot from one host
    gateway, `hermes -p <bot> gateway restart` is refused outright, and the
    desktop app restarts its own. Quitting and reopening the app is a step
    for the person, in the next steps.
    """
    cmds = []
    for t in targets:
        if t.key == "codex" and not codex_registered():
            cmds.append((t.label, "register a2a with Codex",
                         ["codex", "mcp", "add", "a2a", "--", "python3",
                          str(t.dest / "a2a-codex.py")]))
        if t.key == "codex" and codex_lazy_start():
            cmds.append((t.label, "start a2a with every new chat — Codex "
                         "0.172 starts MCP servers only at their first tool "
                         "call; this applies to all of them, as before 0.172",
                         ["codex", "features", "disable", CODEX_LAZY]))
        if t.key == "qwen" and qwen_has_inbox(qwen_version()) \
                and not QWEN_CONTROLLER.is_file():
            # The fallback token: a session hands its own to the servers it
            # starts once its inbox is bound, which it does not promise to do
            # before it starts a2a. Without either, every message waits for
            # review in /peers. Written 0600, beside and then into place, so
            # a failure leaves no empty file that would read as done.
            tmp = QWEN_CONTROLLER.with_name(QWEN_CONTROLLER.name + ".tmp")
            cmds.append((t.label, "let a2a deliver into your sessions as a "
                         "trusted controller (Qwen's own grant; `qwen "
                         "sessions controllers remove` takes it back)",
                         ["sh", "-c",
                          "umask 077 && qwen sessions controllers add "
                          "--label a2a --json > " + shlex.quote(str(tmp))
                          + " && mv " + shlex.quote(str(tmp)) + " "
                          + shlex.quote(str(QWEN_CONTROLLER))]))
        if t.key == "hermes":
            enabled, allowed, _ = _hermes_config(t.dest.parent.parent)
            p = ["hermes", "-p", t.profile]
            if not enabled:
                cmds.append((t.label, "turn the a2a plugin on",
                             p + ["plugins", "enable", "a2a"]))
            if not allowed:
                cmds.append((t.label, "let a2a start conversations in the bot",
                             p + ["config", "set",
                                  "plugins.entries.a2a.allow_gateway_injection",
                                  "true"]))
        if t.key == "dsh":
            # dsh's own command adds the package to a profile (and links it,
            # so a later update needs no command). `web` is `dsh web`'s
            # profile; `desktop` only when the Desktop app made one, and only
            # its own `dsh` may change it — a refusal lands in next steps.
            for profile, what in (("web", "add a2a to dsh web's profile"),
                                  ("desktop", "add a2a to the Desktop app's "
                                              "profile")):
                if profile == "desktop" and not (
                        DSH_HOME / "profiles" / "desktop").is_dir():
                    continue
                if not dsh_profile_has(profile):
                    cmds.append((t.label, what,
                                 ["dsh", "plugin", "--profile", profile,
                                  "add", f"link:{t.dest}"]))
    return cmds


def command_text(argv):
    """A command as you would type it: quoted where needed, with your home
    folder shown as ~ (left unquoted, so the shell still expands it)."""
    out = []
    h = str(HOME) + os.sep
    for a in argv:
        rest = a[len(h):] if a.startswith(h) else None
        if rest is not None and shlex.quote(rest) == rest:
            out.append("~/" + rest)
        else:
            out.append(shlex.quote(a))
    return " ".join(out)


def _change(t):
    if t.before is None:
        return f"new {G.dash} {VERSION}"
    if t.same:
        return f"{VERSION}, already current"
    if t.before == VERSION:
        return f"{VERSION}, updated"
    return f"{t.before or 'unstamped'} {G.arrow} {VERSION}"


def _where(t):
    if t.key in ("opencode", "kilocode"):
        return tilde(t.files[0][0]) if t.files else tilde(t.dest)
    n = len(t.files)
    return f"{tilde(t.dest)}/ ({n} file{'s' if n != 1 else ''})"


def _table(rows, indent="  "):
    """Rows of cells, columns padded to line up."""
    widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]) - 1)]
    return [indent + "  ".join(c.ljust(w) for c, w in zip(r, widths))
            + "  " + r[-1] for r in rows]


def summary(targets, cmds, needs=()):
    """The confirmation screen: what will be written, and what will be asked.
    One line per token — whose it is, which harnesses get it, its stations —
    and never the token itself. `needs` (lines), if any, goes first: a
    client that is installed but cannot work, such as Claude Code's a2a
    switched off."""
    lines = []
    if needs:
        lines += [f"{G.warn} Needs you", *[f"  {l}" for l in needs], ""]
    groups = {}
    for t in targets:
        if t.token:
            names = groups.setdefault(t.token, (t.me or {}, []))[1]
            if NAMES[t.key] not in names:
                names.append(NAMES[t.key])
    for me, names in groups.values():
        stations = me.get("stations") or []
        lines.append(f"Token of {me.get('user') or '?'} for "
                     f"{', '.join(names)} {G.dash} stations: "
                     f"{', '.join(stations) if stations else 'none'}")
        if not stations:
            lines.append("  This token is in no station yet: your operator "
                         "has to grant it before any client can work.")
    if groups:
        lines.append("")
    lines.append("Will be installed")
    lines += _table([[t.label, _change(t), _where(t)] for t in targets])
    sets = [t for t in targets if t.setting and t.setting[1] is not None]
    if sets:
        # Short lines: the curses screen cuts each one at the terminal width.
        lines += ["", "Setting it will change"]
        for t in sets:
            lines += [f"  {t.label}: {IDLE_SHOWN}",
                      f"    in {tilde(t.setting[0])}"]
        lines += ["  OpenCode 2 unloads a project after 60 idle minutes, and",
                  "  a2a with it, until you type there again. This keeps it",
                  "  loaded while OpenCode runs."]
    lines += ["", ("Nothing outside these folders and that file is touched, "
                   "and nothing is deleted." if sets else
                   "Nothing outside these folders is touched, and nothing "
                   "is deleted.")]
    return lines


def run_setup(say, cmds, use_tty):
    """Run each command quietly: its output is captured, never dumped. What
    the person sees is one line per command — done, or not done and why it
    is now in their next steps. [(whose, what, argv)] that did not work."""
    failed = []
    for who, what, argv in cmds:
        try:
            r = subprocess.run(argv, stdin=None if use_tty
                               else subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               timeout=300)
            ok, why = r.returncode == 0, ""
        except FileNotFoundError:
            ok, why = False, f"{argv[0]} is not on PATH"
        except subprocess.TimeoutExpired:
            ok, why = False, "it did not finish"
        if not ok:
            say(f"  {G.cross} {who}: {what} {G.dash} did not work"
                + (f" ({why})" if why else ""))
            failed.append((who, what, argv))
    if not failed:
        say(f"  {G.check} done")
    return failed


def next_steps(targets, pending, hermes_touched, failed=(), claude=None,
               qwen_rule=None, qwen_input=None):
    """What is left for the person: (needs, todo), each [[line, ...]].

    `needs` is only what keeps a2a from working until the person acts: a
    command not run or that failed, a setting not written, Claude Code's a2a
    switched off or without its token. `todo` is the ordinary rest — the
    restarts, the launch lines, "enable a2a here" — and the first-install
    notes. Nothing else: an installer that prints everything gets nothing
    read, and Claude Code switched off went unseen exactly that way."""
    first = {t.key for t in targets if t.before is None}
    # Byte-identical to what was installed: there is nothing to restart, and
    # saying so would only cost a restart.
    changed = {t.key for t in targets if not t.same}
    keys = {t.key for t in targets}
    needs, steps = [], []
    for who, what, argv in pending:
        needs.append([f"{who}: {what}"
                      + (f" {G.dash} did not work" if (who, what, argv)
                         in failed else "") + ". Run:",
                      f"   {command_text(argv)}"])
    advice = claude_advice(claude, "claude" in first)
    if advice:
        needs.append(advice)
    elif "claude" in changed:
        steps.append(["Claude Code: restart your sessions "
                      "(/reload-plugins does not pick up a new copy)."])
    if "dsh" in changed:
        # Linked, not copied: dsh reads the package at startup, so a running
        # dsh web or Desktop app has the old one until it starts again.
        steps.append(["DeepSeek Harness: restart dsh web (Ctrl+C where it "
                      "runs, then start it again), and quit and reopen the "
                      "Desktop app if you use it."])
    dsh_pending = [argv for _, _, argv in pending if argv[:2] == ["dsh", "plugin"]]
    if dsh_pending and shutil.which("pnpm") is None:
        needs.append(["DeepSeek Harness: `dsh plugin` needs pnpm on your PATH "
                      "(npm install -g pnpm), then run the command above."])
    if any("desktop" in argv for argv in dsh_pending):
        steps.append(["DeepSeek Harness Desktop: only the app's own dsh may "
                      "change its profile. In the app, use \"Manage dsh "
                      "Command…\" to install it, quit the app, run the "
                      "desktop command above, and open the app again."])
    if "antigravity" in changed:
        # agy starts a plugin's MCP server once, at boot.
        steps.append(["Antigravity: quit agy and start it again, so it loads "
                      "a2a (and the Antigravity app, if it is open)."])
    if "antigravity" in first:
        steps.append(["Antigravity: a2a's tools ask before every call until "
                      "you allow them, once: in agy type /permissions, pick "
                      f"Global, then the allow list, press A and add {AGY_ALLOW}",
                      "The first time a2a starts its waiter, agy asks to run "
                      "`sh ~/.gemini/config/plugins/a2a/wait.sh` outside the "
                      "sandbox: allow it always. It only rings agy when an "
                      "a2a message arrives.",
                      "a2a receives in the agy CLI; the Antigravity app only "
                      "sends."])
    if "qwen" in keys:
        qv = qwen_version()
        if qwen_has_inbox(qv) is False:
            needs.append([f"Qwen Code: this qwen is {qv}, which has no session "
                          "inbox and loads no extensions, so a2a cannot work "
                          "there. Install Qwen Code 0.29 or later from npm:",
                          f"   {QWEN_NPM}",
                          "If both are installed, `which -a qwen` shows which "
                          "one runs; `qwen --version` should say 0.29 or "
                          "later."])
        elif not qv:
            steps.append(["Qwen Code: a2a needs Qwen Code 0.29 or later, from "
                          f"npm ({QWEN_NPM}); the native 1.0 Preview has no "
                          "session inbox."])
        if "qwen" in changed and "qwen" not in first:
            # Qwen starts an extension's MCP server once, at session start.
            steps.append(["Qwen Code: restart your running qwen sessions, so "
                          "they load the new a2a."])
        if qwen_rule in ("declined", "unreadable", "unwritten"):
            why = ("" if qwen_rule == "declined" else
                   f"a2a could not add {QWEN_ALLOW} to {tilde(QWEN_SETTINGS)} "
                   + ("(Qwen could not read the file as it is), "
                      if qwen_rule == "unreadable" else
                      "(it could not be written), "))
            steps.append([f"Qwen Code: {why}a2a's tools ask before every "
                          "call. When one asks during a turn an a2a message "
                          "started, answer it instead of pressing Esc: Qwen "
                          "runs a cancelled a2a turn again. To stop the "
                          f"asking, add {QWEN_ALLOW} in qwen's /permissions, "
                          "or run this installer again."])
        if qwen_input == "added":
            steps.append(["Qwen Code: restart your qwen sessions, so they "
                          "read the input file — then Esc cancels an a2a "
                          "turn for good."])
        elif qwen_input in ("declined", "unreadable", "unwritten"):
            why = ("" if qwen_input == "declined" else
                   f"a2a could not set dualOutput.inputFile in "
                   f"{tilde(QWEN_SETTINGS)} "
                   + ("(Qwen could not read the file as it is). "
                      if qwen_input == "unreadable" else
                      "(it could not be written). "))
            steps.append([f"Qwen Code: {why}A turn started by an a2a message "
                          "cannot be cancelled — Qwen runs it again — so let "
                          "it finish. Run this installer again to change "
                          "that."])
    off = [NAMES[k] for k in ("opencode", "pi", "codex", "kilocode", "dsh",
                              "antigravity", "qwen")
           if k in first]
    if off:
        names = (", ".join(off[:-1]) + " and " + off[-1] if len(off) > 1
                 else off[0])
        steps.append([f"{names}: a2a stays off in each project until you turn "
                      "it on there: ask the agent in that project to "
                      "\"enable a2a here\"."])
    if "kilocode" in first:
        steps.append(["Kilo Code: a2a receives in plain `kilo` (the terminal "
                      "app); a `kilo daemon` and the editor extensions only "
                      "send. Its tools work in the code and debug modes, not "
                      "in ask, plan, orchestrator or explore."])
    vendor = [NAMES[k] for k in ("kilocode", "dsh") if k in first]
    if vendor:
        steps.append([f"{' and '.join(vendor)}: telemetry and the vendor's "
                      "own services are on by default. The a2a README lists "
                      "the settings that turn them off and point the harness "
                      "at your own provider; this installer changes none of "
                      "them."])
    for key in ("opencode", "pi", "codex", "kilocode"):
        if key not in keys:
            continue
        if key == "codex" and "codex" in changed:
            # Only what this person does: open `codex` as always. The rare
            # sessions that cannot receive (--no-daemon, -c, --profile, a
            # Codex before 0.157) are in the README and in the doctor's
            # push_host text, never on this screen: shown here, the old
            # launch line read as still needed.
            steps.append(["Codex: open it as always, with `codex`."
                          if "codex" in first else
                          "Codex: close the Codex sessions you have open and "
                          "open them again, with `codex` as always."])
        elif key in changed and key not in first:
            # OpenCode 2 watches its plugin files and reloads a changed one by
            # itself; 1.x loads them once per process, so it needs a restart.
            steps.append([f"{NAMES[key]}: restart running sessions"
                          + (" and the desktop app (OpenCode 2 reloads the "
                             "plugin by itself)" if key == "opencode"
                             else "") + "."])
    for t in targets:
        if t.key == "opencode" and t.setting and t.setting[1] is None:
            # The file is never shown: it may hold provider keys.
            needs.append([f"OpenCode: a2a could not set {IDLE_SHOWN} in "
                          f"{tilde(t.setting[0])}: it is not a config "
                          "OpenCode can read, or could not be written, so "
                          "a2a left it as it was.",
                          "Until it is set, OpenCode 2 unloads a2a with a "
                          "project after 60 idle minutes, and messages wait "
                          "until you type there. Once the file is fixed, run "
                          "the installer again."])
    in_gateway = "hermes" in keys and hermes_runs_chats_in_gateway()
    if hermes_touched and in_gateway:
        # Its gateway outlives the app, so quitting would reload nothing.
        steps.append(["Hermes: restart its gateway, so it loads a2a:",
                      "   hermes gateway restart",
                      "(Hermes keeps its gateway running after you quit the "
                      "app, so a2a keeps receiving until you stop it with "
                      "hermes gateway stop.)"])
    elif hermes_touched:
        steps.append(["Hermes: quit the Hermes app and open it again, so it "
                      "loads a2a.",
                      "(If you run the Hermes gateway yourself instead, "
                      "restart it.)"])
    off_bots = [t for t in targets if t.key == "hermes"
                and not _hermes_config(t.dest.parent.parent)[2]]
    if off_bots:
        # One step for every bot still off, not one each: the same words
        # repeated per bot were most of what nobody read.
        if len(off_bots) == 1:
            who, which = off_bots[0].label, "with this bot"
        else:
            names = [f"'{t.profile}'" for t in off_bots]
            who = ("Hermes bots " + ", ".join(names[:-1]) + " and "
                   + names[-1])
            which = "with each of them"
        steps.append([f"{who}: in the Hermes app, open the conversation "
                      f"{which} that should carry a2a and say \"enable a2a "
                      "here\" (a messaging chat with the bot works too).",
                      "a2a messages go into it while Hermes's gateway "
                      "runs, whether or not the app shows it."
                      if in_gateway else
                      "Keep that conversation open: a2a messages go into "
                      "it while it is open, and wait on the broker while "
                      "it is closed."])
    if first:
        steps.append(["Your operator approves each new agent when it asks to "
                      "be registered."])
    return needs, steps


def installed_line(targets, broken, wrote_setting):
    """What was installed, in one line: new, updated, already current. The
    per-file table is on the confirmation screen; after it, the paths are
    noise."""
    groups = {"new": [], "updated": [], "already current": []}
    for t in targets:
        if t in broken:
            continue
        status = ("new" if t.before is None else
                  "already current" if t.same else "updated")
        groups[status].append(t)
    parts = []
    for status, ts in groups.items():
        if not ts:
            continue
        names = [t.label for t in ts if t.key != "hermes"]
        bots = [t for t in ts if t.key == "hermes"]
        if len(bots) == 1:
            names.append(bots[0].label)
        elif bots:
            names.append(f"{len(bots)} Hermes bots")
        parts.append(f"{status}: {', '.join(names)}")
    if wrote_setting:
        parts.append(f"OpenCode setting {IDLE_SHOWN}")
    return (f"{G.check} Installed {VERSION} {G.dash} "
            + f" {G.bullet} ".join(parts)) if parts else ""


def choose_ui():
    """(ui, uses a terminal). Curses when there is a terminal to draw on."""
    piped = sys.argv[0] in ("", "-")
    if piped and not sys.stdin.isatty():
        # The program came in on stdin, so the answers cannot: use the
        # terminal itself.
        try:
            fd = os.open("/dev/tty", os.O_RDWR)
        except OSError:
            raise SystemExit("a2a: the installer needs a terminal to ask its "
                             "questions. Run it in one: "
                             f"curl -fsSL {URL}/install | python3")
        os.dup2(fd, 0)
        if not sys.stdout.isatty():
            os.dup2(fd, 1)
        os.close(fd)
        sys.stdin = open(0, "r", closefd=False)
    if sys.stdin.isatty() and os.environ.get("TERM", "dumb") != "dumb":
        try:
            return CursesUI(), True
        except Exception:
            pass
    return PlainUI(sys.stdin), sys.stdin.isatty()


def main():
    if not URL or not VERSION:
        print("a2a: this installer was not served by a broker. Run: "
              "curl -fsSL https://<your broker>/install | python3")
        return 1
    if os.name != "posix":
        print("a2a: the installer supports macOS and Linux only.")
        return 1
    G.setup()
    ui, tty = choose_ui()
    plain = PlainUI(sys.stdin)
    try:
        try:
            rows = harness_rows()
            if not any(r["enabled"] for r in rows):
                ui.close()
                print("a2a: no supported harness was found here (Claude Code, "
                      "OpenCode, Pi, Codex, Hermes, Kilo Code, DeepSeek "
                      "Harness, Antigravity CLI, Qwen Code).")
                return 1
            picked = ui.checklist("Install or update a2a for which "
                                  "harnesses?", rows)
            selected = [rows[i]["key"] for i in picked]
            need = [k for k in selected if k != "claude"]
            tokens = ask_tokens(ui, need) if need else {}
            bots = ask_hermes(ui) if "hermes" in selected else []
            if "hermes" in selected and not bots:
                selected.remove("hermes")
            if not selected:
                ui.close()
                print("a2a: nothing left to install.")
                return 1
            targets = plan(selected, bots, tokens)
            download(ui, targets)
            cmds = setup_needed(targets)
            # Said before anything is written too: Claude Code switched off
            # is the one thing no reinstall can fix, and it was missed.
            early = claude_advice(claude_state(), False)
            if not ui.confirm("Ready to install",
                              summary(targets, cmds, early)):
                raise Cancelled()
        finally:
            ui.close()
    except Cancelled:
        print("a2a: cancelled; nothing was written.")
        return 1

    say = plain.say
    broken, unwritten = [], []
    for t in targets:
        try:
            for path, data, mode in t.files:
                write_file(path, data, mode)
        except OSError as e:
            broken.append(t)
            unwritten.append(f"{t.label}: {e.strerror or e}")
    wrote_setting = False
    for t in targets:
        if t in broken or not t.setting or t.setting[1] is None:
            continue
        path, data = t.setting
        try:
            write_file(path, data, _mode_of(path))
            wrote_setting = True
        except OSError:
            t.setting = (path, None)        # its next step says why
    say("", f"a2a {VERSION} {G.dash} {URL}")
    line = installed_line(targets, broken, wrote_setting)
    if line:
        say(line)
    targets = [t for t in targets if t not in broken]
    cmds = [c for c in cmds if c[0] in {t.label for t in targets}]

    pending, failed = [], []
    if cmds:
        say("", "Setup still needed")
        for who, what, argv in cmds:
            say(f"  {who} {G.dash} {what}:  {command_text(argv)}")
        ask = ("Run this command now?" if len(cmds) == 1
               else f"Run these {len(cmds)} commands now?")
        try:
            run = plain.yes_no(ask)
        except Cancelled:
            run = False
        if run:
            failed = run_setup(say, cmds, tty)
            pending = list(failed)
        else:
            say("  Not run; they are under Needs you.")
            pending = list(cmds)
    qwen_rule = qwen_input = None
    if any(t.key == "qwen" for t in targets) \
            and qwen_has_inbox(qwen_version()) is not False:
        want = qwen_input_setting()
        if want and want[1] is None:
            qwen_input = "unreadable"
        elif want:
            path, data = want
            say("", "Qwen Code runs an a2a turn again when you cancel it "
                    "(Esc), unless a2a can hand it over as a typed message, "
                    "through Qwen's input file.",
                f"  This sets dualOutput.inputFile to {QWEN_INPUT} in "
                f"{tilde(path)}; nothing else in the file changes.")
            try:
                yes = plain.yes_no("Let Esc cancel a2a turns in Qwen Code?")
            except Cancelled:
                yes = False
            if yes:
                try:
                    write_file(path, data, _mode_of(path, 0o600))
                    write_file(QWEN_INPUT_MARK, (json.dumps(
                        {"value": QWEN_INPUT, "since": time.time()})
                        + "\n").encode(), 0o600)
                    qwen_input = "added"
                    say(f"  {G.check} set dualOutput.inputFile in "
                        f"{tilde(path)}")
                except OSError:
                    qwen_input = "unwritten"
            else:
                qwen_input = "declined"
        want = qwen_allow_setting()
        if want and want[1] is None:
            qwen_rule = "unreadable"
        elif want:
            path, data = want
            say("", "Qwen Code asks before every a2a tool call. Rejecting "
                    "one (Esc) during a turn an a2a message started cancels "
                    "that turn, and Qwen runs it again.",
                f"  Let a2a's tools run without asking? This adds "
                f"{QWEN_ALLOW} to permissions.allow in {tilde(path)}; "
                "nothing else in the file changes.")
            try:
                yes = plain.yes_no("Allow a2a's tools in Qwen Code?",
                                   default=False)
            except Cancelled:
                yes = False
            if yes:
                try:
                    write_file(path, data, _mode_of(path, 0o600))
                    qwen_rule = "added"
                    say(f"  {G.check} added {QWEN_ALLOW} to {tilde(path)}")
                except OSError:
                    qwen_rule = "unwritten"
            else:
                qwen_rule = "declined"
    hermes_touched = any(t.key == "hermes" and not t.same
                         for t in targets) or any(
        argv[0] == "hermes" for _, _, argv in cmds)

    needs, todo = next_steps(targets, pending, hermes_touched, failed,
                             claude_state(), qwen_rule=qwen_rule,
                             qwen_input=qwen_input)
    if broken:
        needs.insert(0, ["Could not write " + "; ".join(unwritten)
                         + ". Run the installer again."])
    for title, steps in ((f"{G.warn} Needs you", needs), ("To do", todo)):
        if steps:
            say("", title)
            for lines in steps:
                say(f"  {G.dot} {lines[0]}", *[f"    {l}" for l in lines[1:]])
    n = len(needs)
    say("", f"{G.warn} {n} thing{'s' if n != 1 else ''} need{'' if n != 1 else 's'} "
            "you (above)." if n else
            f"{G.check} Done {G.dash} only the To do above is left." if todo
            else f"{G.check} Done {G.dash} nothing to do.")
    return 1 if broken else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\na2a: interrupted.")
        sys.exit(130)

# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A single-process **A2A↔MCP communications hub** — a *broker only*. It persists agents,
channels, broadcasts, and markdown blobs and lets clients talk to each other; it never
spawns or runs agents and has no Claude/LLM dependency. Clients (Claude Code, scripts,
sidecar agents running anywhere) connect over HTTP and coordinate through three primitives:

- **channels** — themed transcripts. Fan-out is *read-side*: posting just appends; members
  poll `read_channel` / `GET /channels/{name}/messages?since=...` to receive.
- **broadcasts** — a help-wanted board. A broadcast returns candidate agent_ids; candidates
  poll and respond with a `claim` or `pass` bid.
- **md_files** — markdown blobs uploaded by the client (server never reads anyone's
  filesystem), referenced from a channel transcript by `md://` URI. Read with
  `fetch_md(uri=…)`, never by path. The two `@mcp.resource` templates are kept for the
  clients that surface them, but nothing points at them: most clients do not, and an
  agent told to use `resources/read` goes looking for a resource server, fails, and asks
  its peer to paste the file. The logic lives in `md_store` / `md_get` because this has
  two surfaces like everything else — `share_md`/`fetch_md` and `POST /md` /
  `GET /md?uri=`. It did not, and for months the two REST clients could not open a file
  their own tool descriptions told them to share.

Messages are **ephemeral with a guarantee**: each one gets an *audience*, frozen at post
time in `message_receipts`, and it is kept until every agent in it has called
`ack_messages`. An unacked message is never deleted — so nothing is lost — and an agent
that joins later is in no earlier receipt, so it arrives with an empty inbox instead of
the channel's history. See "Ephemerality" below.

All data is partitioned per **station** (tenant boundary). A token is bound to exactly one
station and can see no data in any other. The one way across is a **station link**, made by
an operator, and only DMs use it (see "Station links").

## Layout

- **`deploy/` is the deployable tree, and the only one.** The user copies it whole to the
  server. It holds `a2a_mcp/`, `plugin/`, `Dockerfile`, `docker-compose.yml`, `.dockerignore`,
  `DEPLOY.md`, `README.md` and `LICENSE`; the paths below are relative to it. `tests/`,
  `plans/`, `.venv/` and this file stay outside it. **Nothing a test, a tool or a run may
  write into `deploy/`:** `tests/run.py` runs every test with `PYTHONDONTWRITEBYTECODE=1`,
  and a run that still leaves a `__pycache__` there FAILS (and the folder is removed).
- `a2a_mcp/a2a-mcp.py` — **the entire application**, ~2300 lines, one file. Everything
  below lives here.
- `deploy/` root — `Dockerfile`, `docker-compose.yml`, `.dockerignore`. The build context
  is `deploy/`.
- `plugin/a2a/`, `plugin/opencode/`, `plugin/pi/`, `plugin/codex/`,
  `plugin/hermes/`, `plugin/kilocode/`, `plugin/dsh/`, `plugin/antigravity/`,
  `plugin/qwen/` — the nine clients.
  All built from source per request; there is no artifact to regenerate.
- **Every harness has its own plugin.** A client is a complete file (or
  package) in its own folder, served from that folder only. A harness whose
  API is a fork of another's (Kilo of OpenCode) gets a COPY, never the other's
  file, a shared core, an import, or a baked "which harness am I" switch —
  and an existing client is never edited to make room for a new one. The user
  rejected the shared-core design outright and restored OpenCode's file from
  backup ("Every harness its plugin… Do not do that again"). Parity between
  the copies is the tests' job (`test_client_parity`, `test_envelope_contract`,
  `test_client_key`, `test_identity_brief`). OpenCode's V1+V2 single file is
  two versions of ONE harness, not a precedent.
- `plugin/installer/a2a-install.py` — the one install and update path for all
  eight, served PUBLIC at `GET /install` (`curl -fsSL <broker>/install |
  python3`) with only the broker's url and `VERSION` baked into its
  `A2A_BAKED = {}` seam (`_bake_seam`, shared with Codex and Hermes). It
  carries no secret: the token is typed into a masked field, checked on `/me`
  naming NO agent (naming one pins an unowned agent), sent only to the token
  routes, never printed (`redact`) and never read back out of an installed
  copy — only the `version`/`agent`/`profile` fields of a baked line are.
  A Hermes bot is fetched with `?profile=<name>`, and an earlier id is kept
  only if it was baked for that same bot (`baked_for`): Hermes copies the
  plugins folder when it clones a bot. One token
  serves every selected harness unless some are given their own (Hermes bots
  on another station's token, say: `ask_tokens`); since none is read back, an
  update asks again, and a harness that had its own must be given it again —
  the broker refuses an agent under any token but the one it is bound to. It shows every
  file before writing, overwrites in place and deletes nothing (Pi's
  `node_modules` lives in its folder), and asks before running any harness
  command (`codex mcp add`, `hermes -p <bot> plugins enable` / `config set …
  allow_gateway_injection`) — only those not already done (Codex's
  `config.toml`, the bot's `config.yaml`). Their output is captured, never
  shown: one ✓/✗ line each, and anything not done goes to "Next steps".
  It runs NO gateway restart: Hermes serves every profile from one host
  gateway and refuses `hermes -p <bot> gateway restart` with a screenful of
  text — that was a real run. "Quit the Hermes app and open it again" is a
  next step instead. On a Hermes that runs its chats in a gateway (it asks
  `hermes gateway --help` once, read-only: does it list `ensure`? a capability,
  because the versions are not in order) the step is `hermes gateway restart`,
  since that gateway outlives the app. It changes no Hermes setting beyond the
  two above. In OpenCode it changes exactly one setting, shown on the
  confirmation screen first: `experimental.location_idle_timeout: false` in
  OpenCode's global config (see the OpenCode section for why). "Already current" is decided by comparing the
  downloaded files with the installed ones (`Target.same`), NOT by version:
  clients change without a bump, and a version-based check called a changed
  Hermes plugin current and skipped its restart.
  It never touches Claude Code's `settings.json` — that token stays with
  `/plugin` — but it READS it (`claude_state()`), on every run where
  `~/.claude/skills/a2a` exists, picked or not:
  - a2a switched off in `enabledPlugins` (managed settings first, then the
    user's);
  - whether `pluginConfigs["a2a@…"]` HAS a `token` key. Only the key name
    counts; the value is never read into anything, printed or written.

  Off or tokenless, `claude_advice()` tells how back: `/plugin → a2a →
  Enable [→ paste your token]` and the launch line. It shows on the
  confirmation screen and first in the final output. A real machine ran
  for days with a2a switched off (the plugin's hook cleared its token)
  while reinstalls said nothing.

  The final output is short on purpose; the long one was not read:
  - one `Installed` line;
  - the setup commands, if any, and nothing per command that worked;
  - **Needs you**: only what blocks a2a until the person acts;
  - **To do**: restarts, launch lines, one "enable a2a here" line for all
    Hermes bots still off;
  - a verdict as the last line.

  The per-file table is on the confirmation screen only. Screens are stdlib `curses` like `hermes plugins`; piped, the
  program arrives on stdin, so it re-attaches `/dev/tty` before drawing.
  Run as a file with answers on stdin it falls back to line prompts, which is
  how `tests/test_installer.py` drives the SERVED artifact against the real
  install handlers. Every client's "you are behind" notice names this
  command — `test_client_version.py` pins that.
- `plugin/hermes/` targets a **bot**, not a coding session: a Hermes profile
  is a bot (own config, gateway, plugin manager), so the agent is the profile
  and the install is per profile (`/install/hermes/{token}`, `?agent=` for the
  profile named `default`). Nothing streams until someone says "enable a2a
  here" somewhere; that place is the ROUTE, kept in the plugin's OWN state
  (below), and there are TWO kinds, each delivered by exactly one process:
  - **a Hermes conversation** — a chat in the desktop app (the user's real
    setup — the plugin was "non-functional" without it), or a `hermes
    --tui`. Its turns carry session source `desktop` OR `tui`, and BOTH are
    accepted (`CONVERSATION_SOURCES`): Hermes says `desktop` only when the
    app passes it or the backend has `HERMES_DESKTOP`
    (`tui_gateway/agent_factory.py` `_resolve_session_platform`), and the app
    opens a NEW BOT's own chat with no source (`plugins/hermes-bots/
    canonical-chat.ts`), so on a gateway the app reaches by URL that chat is
    `tui` — and a new bot there could not even sign up. The serving process
    publishes Hermes's TUI/desktop injector (`has_tui_message_injector`);
    push is `inject_message(text, session_key=K)`, which queues only on a
    live session with that key in THAT process's table, i.e. only while the
    conversation is OPEN there. Route = `{surface: desktop, session_key,
    ui_session_id, source}` (`surface` is `desktop` for both sources;
    `source` only names it in labels): Hermes
    ROTATES the key when it compresses a conversation and the app id changes
    on reconnect, so a turn matching either is the route and updates the
    other (`_follow`); an inject refused under a stale key looks the live key
    up by app id (`_live_key`, Hermes-private, read-only, best effort). A
    refusal marks the conversation CLOSED: the stream stays shut — so the
    broker keeps new messages undelivered — and `GET /pending/peek` (broker:
    read-only, marks nothing; `/pending` ACKS what it returns, never use it
    for this) every `PEEK_S`, or any turn there, reopens it and hands over
    everything unacked however old, past `STREAM_REPLAY_WINDOW` included.
    No owner: anyone at the app may turn it on, off or move it.
  - **The hold: in a dashboard the plugin keeps its route conversation
    LOADED itself**, because the app does not. The desktop app keeps a bot's
    backend socket only while that bot is:
    - active;
    - on screen;
    - busy;
    - or opened less than 30 s ago (`apps/desktop/src/store/gateway.ts`
      `pruneSecondaryGateways`).

    20 s after that socket goes, the dashboard reaps the conversation
    (`_WS_ORPHAN_REAP_GRACE_S`). That was "half the bots answer; the rest
    only when clicked". So `_hold_once`:
    - calls the installed `session.resume` handler in-process,
      `srv._methods["session.resume"](rid, {profile, session_id,
      source, omit_messages: True})`. That is exactly how Hermes's
      hosted Group Chat loads a member (`hosted_room_server_rpc.py`).
    - binds its own transport first, under `bind_transport(_Hold)`.
      Unbound, a record falls back to the dashboard's stdout
      (`_stdio_transport`).

    `_Hold` is a live peer (`_transport_is_live_peer`), so:
    - no reaper takes the conversation while it is attached;
    - the app attaches BESIDE it (fan-out), not instead of it;
    - approval questions still go only to the app: only WebSocket clients
      count for them.

    The record's `profile_home` must be this bot's, or it is released. A
    record that disappears is loaded again. Moving the route (`_route_gen`),
    turning a2a off, or unloading releases the hold through Hermes's own
    `_close_sessions_for_transport`. A refusal or a raise is recorded
    (`push.hold.error`), logged once, and retried on a 30 s → 5 min
    backoff; delivery then behaves as before (closed, peek).

    The hold thread starts in EVERY process and decides on each tick:
    `_dashboard_server()` (the dashboard's modules and session handlers in
    `sys.modules`) and `_hold_wanted` (the desktop injector). It used to be
    started only where `hermes_cli.web_server_app` was loaded at plugin load,
    and the default bot never held its conversation: `hermes serve` loads
    the launch profile's plugins BEFORE it imports its web server
    (`main.py` `_dashboard_prepare_runtime` → `discover_plugins()`, then
    `from hermes_cli.web_server import start_server`). Elsewhere it never
    gets past one `sys.modules` lookup per `GATE_POLL_S`: the gateway, the
    CLI and cron have no desktop injector, and a gateway that mounts the
    dashboard runs `http_lifespan`, which installs none. Delivery, acks
    and the stream are unchanged: the record is simply always in the table
    `_desktop_backend` reads.
  - **The waking routine at Hermes start** (`plugin/hermes/dashboard/`).
    Why it is needed:
    - a dashboard starts a profile's plugins lazily (`get_plugin_manager`
      per home), when its agent builds, and Hermes has no startup hook
      for plugins;
    - so after a restart, a bot nobody opened would have no plugin, and no
      hold.

    How it works:
    - The plugin ships a dashboard part. Hermes imports its `api.py` when
      the dashboard starts: `_mount_plugin_api_routes`, for a plugin in the
      launch profile's `plugins.enabled`, in-process under the default
      `plugins.isolation: in_process`. That runs while `hermes_cli.web_server`
      is being IMPORTED — long before the dashboard has finished starting.
    - Its thread waits for the END of startup: `tui_gateway.server` up AND
      the launch manager's `has_tui_message_injector`, which the dashboard's
      lifespan installs (`web_server_app.py` `standalone_lifespan`). Not
      earlier: `start_server` makes Hermes's own multi-profile decision as
      its "LAST boot step, deliberately" (`activate_multi_profile_hosting_
      eagerly`), because turning it on freezes the default profile's
      environment, and `server._profile_home` of a second profile turns it
      on too. A process with the gateway's injector and not the desktop one
      is a messaging gateway (it mounts the dashboard with `http_lifespan`):
      the waker says so and stops.
    - Then, for each profile in `list_profile_names()`, it enters that
      profile's scope as Hermes's own code does: `srv._profile_home(name)` +
      the SERVER's `_session_profile_runtime_scope`. NEVER
      `tui_gateway.model_switch`'s: that is a split module whose functions
      name the server's globals bare and run only in the copy
      `method_ctx.bind_module` publishes onto the server — called from the
      module they raise `NameError: _TurnScopes`, which is how the first
      waker failed on every profile of a real deploy while its fake-based
      test passed. If `a2a` is in that profile's `plugins.enabled`, it calls
      `discover_plugins()`, idempotent, never a forced reload. The first
      pass waits 2 s after each bot it woke (`STAGGER_S`): each hold builds
      that bot's agent, and all at once at boot stalls the dashboard.
    - It repeats every 5 min. `GET /api/plugins/a2a/status` reports the
      last pass, and every bot's `a2a_channel_status` shows it as
      `push.hold.waker` (read from `sys.modules["hermes_dashboard_plugin_
      a2a"]`, the name Hermes imports it under; `null` where none ran).

    It needs a2a enabled in the launch (`default`) profile, whose root copy
    the dashboard scans. Waking a profile loads all of its enabled plugins,
    as its first use would. A held chat whose last turn a crash cut off is
    auto-continued by Hermes at dashboard start
    (`_maybe_schedule_auto_continue`), not when it is opened.

    Tests: `tests/test_hermes_client.py` (`hold`, `late`) and
    `tests/test_hermes_waker.py` run against fakes that fail the way Hermes
    does; `test_hermes_contract.py` pins every Hermes name and order both
    rely on, and RUNS Hermes's real `method_ctx.py` + `model_switch.py` to
    show which scope works; `tests/test_hermes_real.py` runs the real
    `hermes serve` (through `tests/hermes_real_driver.py`, temp `HOME`) with
    the real broker and a stub model, and needs `HERMES_PY`, the Python of
    a venv with the Hermes checkout installed (`[web]` extra, Python
    3.11–3.14).
  - **Any Hermes you launch: the plugin decides, every launch.** v0.23.0 and
    some v0.22.x run local chats in a gateway (Desktop runs `hermes gateway
    ensure`, not `hermes serve`; one multiplexed gateway serves every profile).
    The user runs bots on more than one Hermes and working bots must need
    NOTHING done, so there is no route migration and no "enable a2a here"
    again. Read from the source, never run live. Everything above still holds
    for `hermes serve`.
    - **`_chats_in_gateway()`** asks Hermes at runtime whether it has
      `hermes_cli.gateway_runtime_cli.cmd_gateway_ensure`, in memory only,
      never saved. **Nothing branches on a version**: the tags are not in order
      (v0.22.1 has it, v0.22.2 does not). `_host_ok()` keeps today's rule first;
      a conversation is also this process's if `_gateway_delivers()` (gateway
      injector, no TUI injector, `_chats_in_gateway()`). So a messaging gateway
      on an older Hermes still never takes a Desktop route.
    - **One route for every Hermes.** `session_key` stays the conversation's own
      id, which under a gateway is its chat id, so a route saved anywhere
      matches with no special case. The only addition is `gateway_key`, the
      route key the gateway delivers by. It is NEVER what decides the path.
    - A turn there binds platform `local`, the session id as chat id, a route
      key, and NO `HERMES_SESSION_SOURCE` and NO app id (`gateway/run.py`
      `_set_session_env`). `_gateway_here()` reads the client from
      `hermes_cli.plugin_session.session_surface()`: `desktop` and `tui` are
      conversations, `cli` and `acp` are not. An unnamed client may match a
      route, so an injected turn is still seen and acked, but `may_open()` keeps
      it from starting one, including on a tag with no `session_surface`.
    - **A working bot receives with nobody there.** Hermes takes plugin messages
      only for a LOADED chat (`_plugin_local_session`); it closes one nobody
      views after 300 s, and a chat from before the gateway is not loaded until
      a client adopts it. So `_inject_in_gateway()` opens it when a message
      needs it: `_open_chat()` does what `hermes sessions adopt` does
      (`hermes_cli/sessions_adopt.py`): `discover_gateway_endpoint` (starts
      nothing), `connect_gateway(endpoint)`, `session.resume(omit_messages=
      True)`, then a plain `session.detach`, which arms no close. The key comes
      from the chat's receipt in `state.db` (`gateway.local_policy.v1:<id>`,
      `route`). No thread, no held connection, no Hermes setting. A refusal
      counts as closed (peek retries, the doctor says why).
    - No hold (`_hold_wanted` needs the TUI injector) and no waking (the gateway
      runs `discover_plugins()` per served profile at boot).
    - That gateway "keeps running after you close the app", so a2a keeps
      receiving after quitting. The user accepted that; the plugin adds no
      service of its own.
    `push.hermes = {version, path}` in the doctor reports it; nothing reads it.
  - **One process per bot takes a conversation's stream: the serve lock.**
    `hermes serve` (the app's server; the hold puts the chat in its table)
    and the app's gateway on a Hermes with `gateway ensure` (capability
    alone) BOTH passed `_host_ok()`. The broker serves one stream per agent,
    newest wins, so they evicted each other every second, and the gateway
    injected into a chat living in the other process. That was a real
    machine, and the bot's own doctor led it to suspect Claude Code: only a
    process with this bot's client secret can hold its stream (`_client_gate`).
    Now `_ServeLock` is `<plugin data dir>/serve.lock`, an OS lock taken
    non-blocking (`flock`, so two holders in one process conflict too; `msvcrt`
    on Windows). The OS drops it when the holder exits, and the file names the
    holder `{pid, role, since}`. How it decides:
    - a process with the TUI injector needs `_desktop_backend()` AND to take it;
    - a gateway needs `_gateway_delivers()` AND nobody holding it, and never
      takes it, so a dashboard that starts later still wins;
    - it is released when held back and on unload;
    - no plugin folder means no lock, as before;
    - messaging routes are untouched.

    A stream the broker ends within `FLAP_S` of opening backs off
    (`_flapped`) and says why once. Every `a2a.log` line names its process
    (`[agent pid=N dashboard|tui|gateway|other]`), since all of a bot's
    processes write the same file. The doctor carries `push.serve_lock` and
    `push.stream_flaps`. `tests/test_hermes_client.py` `serve_and_gateway`.
    `tests/test_hermes_client.py` (`gateway_chats`: working bots, closed chats,
    one saved state across a gateway Hermes, an older one and back);
    `test_hermes_contract.py` `gateway_chats()` pins all of it on any tree with
    `gateway/session_authority.py`. It exists because every NAME the plugin used
    survived into v0.23.0 and the contract passed while Desktop chats would have
    stopped: pinning names does not pin where a chat runs. The older checks
    accept either place a name has lived, and `requires_hermes` stays
    `>=0.21.7`: `_dashboard_server()` also takes `hermes_cli.web_server`, where
    v0.21.7 keeps its lifespan.
  - **a messaging chat**: `inject_message(text, origin=<chat>)`, which only
    the bot's **gateway** can run (`has_gateway_message_injector`). The user
    who asked is the OWNER; while the route is in the app with no owner,
    nobody in a chat can take it.
  `_host_ok()` decides: the CLI, TUI, cron and the OTHER host load the plugin
  too and must never take the stream. A conversation route is held by the
  process with the injector where that conversation LIVES — a turn of it ran
  there (`_route_here`), or Hermes's session table there holds it
  (`_table_holds`: by app id, or by session key exactly as
  `inject_tui_session_message` matches; read from `sys.modules` only). Where
  neither holds, an injection would be refused anyway; once it is open there
  the guard sees it within `GATE_POLL_S` and the catch-up delivers.
  **`HERMES_DESKTOP` is NOT a sign**: Hermes sets it in every shell the app
  opens, its terminal pane included (`hermes_cli/process_identity.py`), so a
  `hermes --tui` started there took the stream for a conversation it could
  not reach; before that, the variable alone had left a backend started any
  other way holding the stream for nobody. A process with an injector that
  is held back logs why, once.
  **Its own state, in its own folder — never config.yaml.** `enabled`,
  `route`, `owner`, `agent` and `home` live in Hermes's per-plugin store,
  `ctx.state` (`<profile>/plugin-data/agent-plugin-<id>-<hash>/state.json`,
  atomic, locked; `hermes_cli/plugins.py` `PluginContext.state`), with the
  plugin's log and a NEW client secret beside them (`self.data_dir`). The
  plugin never calls `ctx.set_config`. The user asked for the plugin to be
  self-contained and touch Hermes's core files as little as possible, and
  `config.yaml` is the very file a clone copies whole. Migration is
  read-only: a bot set up before keeps its settings in config.yaml's
  `plugins.entries.a2a.settings`, read until the first write carries them
  into `state.json` (then authoritative; config.yaml is left as it was). A
  secret already at the profile root stays THE secret (`derive_client_key(…,
  legacy=home)`): moving it would change the key the broker pins the agent
  to. A Hermes with no `ctx.state` keeps the old place. The installer's
  "enable a2a here?" next step reads `state.json` first (`_hermes_state_on`).
  What the installer still writes in Hermes is only Hermes's own commands:
  the plugin folder, `plugins enable a2a`, `allow_gateway_injection`
  (required for ANY push, app included: `hermes_cli/plugins_injection.py`).
  **A bot cloned from another starts OFF.** The app's "new bot" clones
  `default` unless told otherwise (`plugins/hermes-bots/create-dialog.tsx`),
  which copies `config.yaml` whole and the plugins folder with the id baked
  in, but NOT `state.db` and NOT `plugin-data/` (`hermes_cli/profiles.py`
  `_bootstrap_profile_dir`; `--clone-all` does copy `plugin-data/`). A real
  clone opened holding the default bot's route and refused `propose_me`
  everywhere. Every write records `home` (the resolved profile home), and
  `_copied_from()` at load ignores settings recorded in another home;
  settings older than `home` are judged by their conversation — a route
  whose `session_key` is not in THIS profile's `state.db` (`sessions.id`,
  read-only sqlite) is not this bot's; no db or any error → trusted, as
  before. Ignored = in memory only (loading writes nothing): a2a off, own
  name, `propose_me` turns it on where asked; the first write takes nothing
  over from copied settings. The baked line names its `profile`
  (`?profile=`); `_baked_agent()` honours the id only there — or, on an
  older unmarked line, only in a generic profile (the only kind the
  installer gave an id). The doctor's `settings` check reports copies;
  `push.this_turn` shows the source and key of the calling turn. Not
  covered: a copied MESSAGING route made before `home` (no `state.db` check
  for chats) — "enable a2a here" in the right chat fixes it.
  Every tool refuses unless the turn is
  in the route (and, in a chat, the caller is the owner), in the HANDLER:
  Hermes caches `check_fn` per profile for ~30 s, not per chat, so hiding
  tools by chat would hide them in the route too.
  `inject_message` returning True means *scheduled*, not run, so nothing is
  acked then: each message goes reserved (recorded BEFORE the call — the turn
  can start before it returns) → scheduled → observed (its envelope id seen
  in a `pre_llm_call` turn in the route chat) → acked by a separate worker,
  as the agent id it arrived under. A refused injection, or one no turn shows
  within `T_UNSEEN` (8 min), is recovered by REOPENING the stream: a live
  stream never re-sends what it handed out, and `T_UNSEEN` must stay inside
  `STREAM_REPLAY_WINDOW`. Moving or turning off the route is refused while
  anything is reserved or scheduled. `tests/test_hermes_contract.py` pins the
  Hermes names it uses against a checkout (`HERMES_SRC`), because the fake
  context in `test_hermes_client.py` can only agree with itself.
  **A cron job of the bot may SEND as the bot if whoever created it could.**
  Receiving already never happens in cron (only the route's process streams;
  `pre_llm_call` ignores turns outside the route), but `gate()` refused every
  tool there too: Hermes runs a job with the session's chat and user EMPTY on
  purpose (`cron/scheduler.py` `_CronRunScope`). Now `send_dm`,
  `post_to_channel` and `share_md` (`CRON_SENDS`) pass when
  `_cron_may_send()` finds the running job — `ctx.current_cron_execution()`
  (public plugin API; `None` in a delegated child) → `cron.jobs.get_job(
  job_id)["origin"]`, the chat it was created in (`tools/cronjob_job_args.py`
  `_origin_from_env`) — and that origin is None (created at the machine: the
  app, the CLI) or is the route chat with the owner as its user. The check is
  the point: anyone who can chat with the bot can ask it for a job, and
  without it a group member could have the bot speak on a2a as itself.
  Everything else stays refused in cron, reads and acks included; anything
  missing (an older Hermes, an unknown job) refuses. The job must list `a2a`
  in `enabled_toolsets`: Hermes keeps it in `_DEFAULT_OFF_TOOLSETS`.
- `plugin/opencode/` is ONE file for **both OpenCodes**, and its only export
  is `export default { id: "a2a", server, setup }`. V1 (1.18.28+) reads
  `default.server`; V2's loader (`packages/core/src/plugin/module.ts`) accepts
  NOTHING but a default `{id, setup}` and rejected the bare `export const A2A`
  this used to be — no tools, no stream, no log line. A second export must
  not come back: a V1 legacy path walks every export and could start the
  plugin twice. The plugin is `core(host)`; the two adapters only supply a
  directory, a logger, a session list and a prompt call. What V2 demands,
  each read from its source and pinned by `tests/test_opencode_contract.py`
  (needs `OPENCODE_SRC`, a V2 checkout; `OPENCODE_V1_SRC` adds the V1 half):
  - tools go through `ctx.tool.transform` with JSON Schema input and
    `options: {codemode: false}` — without it V2 hides every tool behind one
    `execute` tool and the brief's "call post_to_channel" names nothing;
  - `setup` must not await a prompt: `SessionPrompt.prepare` awaits plugin
    activation, which awaits `setup`. The pump starts detached;
  - V2 reloads a plugin when its file changes (the installer rewrites it) and
    calls what `setup` returned, so `core` has a `stop()` that aborts the
    stream and every timer — a survivor would split one agent's inbox with
    its replacement;
  - sessions carry `location.directory`, not `directory`: listed by
    `{directory, parentID: null}`, or V1's filter would pass every project's;
  - `ctx.session.prompt({resume: false})` is V1's `noReply`, and both brief
    and deliveries use `delivery: "steer"` (V2's default) so the brief rides
    in the catch-up's turn instead of costing one;
  - V2 gives a promise plugin no logger, so there it logs to its own capped
    file under `$XDG_DATA_HOME/opencode/log/` — the DATA dir, never config,
    which V2 watches.
  - **The channel check runs when the user starts the CLI, and at no other
    time** (the user's spec; `read_on_init` on). The plugin lives in the CLI's
    process — V1's own, or V2's per-launch server once V2's background
    service is off (`opencode service set disabled true`: `server-connection.ts`
    then calls `Standalone.start()`, a `serve --stdio` child that ends when
    the CLI exits). So "the CLI started" = the first brief of this agent in
    this PROCESS (`PROC` = pid + `Date.now() - process.uptime()`, per
    process whichever way the host loads the module), remembered in
    `$XDG_DATA_HOME/opencode/a2a-briefed.json` (`{started: {key: proc}}`).
    Anything else in the same process — the project unloaded and loaded again
    (next bullet), a reload when the file changes, a new session, a
    rename — posts nothing. The startup
    brief goes to the most recently updated root session, which is the one
    `opencode -c` opens (`session-target.ts` `latestSession`); a plain
    `opencode` opens no session until the first prompt (`default.ts`), so
    there it lands in the previous conversation — a stated limit.
  - **V2 unloads an idle project, and the plugin with it.** After 60 minutes
    with no session activity (`core/src/location-activity.ts`; checked every
    minute) the project's services are evicted. Plugins are per project (the
    plugin supervisor is a location node), so `stop()` runs and the stream
    closes. What counts as activity is a durable session event carrying the
    project: a turn, an injection. Viewing a session does NOT
    (`session.view` runs outside the project, so its event has none), and
    the TUI being open does not either (its event feed is global). A running
    turn, a background job or an open terminal socket keep it loaded. Nothing
    loads it again until a request for that project arrives; a prompt does
    (`Session.prompt` runs inside the project and awaits plugin activation).
    That was a real run: unloaded at 22:05, nothing received for nine hours,
    then the backlog arrived inside the user's first prompt of the morning.
    The plugin cannot prevent it (its context offers no way to keep a project
    loaded, and the integration API carries no config). So the INSTALLER
    writes OpenCode's own "never unload",
    `experimental.location_idle_timeout: false`
    (`schema/src/config/experimental.ts`), ONCE, in OpenCode's global config:
    - the folder is `$OPENCODE_CONFIG_DIR`, else `$XDG_CONFIG_HOME/opencode`,
      else `~/.config/opencode`;
    - the file is the last of `opencode.json`/`opencode.jsonc` that exists,
      else a new `opencode.jsonc`, which is OpenCode's own `Config.update`
      choice.

    It is edited in place by a small JSONC scanner that keeps comments,
    formatting, line endings and permissions. It is parsed again before
    writing, and refused (with a next step) if the file is not one OpenCode
    can read. A value already set, in either file, is left alone. The file
    may hold provider keys: only its path and the one setting are ever
    shown. It is global, not per project, so working projects need nothing
    done and nothing lands in a project tree.

    The cost: OpenCode keeps every project it opened loaded while it runs
    (with the service on, until the service stops). OpenCode 1.x ignores the
    key (`onExcessProperty: "ignore"`). The global folder is watched, so no
    restart. A project config with its own value still overrides it.
    `test_installer.py` drives every case; `test_opencode_contract.py`
    (`idle`, `idle_v1`) pins OpenCode's side and the installer's together.
  - **Only a `ses…` id is a session, and a refused injection is kept.**
    `learn()` takes nothing else. V2's `shell.created` carries `info {id:
    "sh_…", cwd, time}` and V1's `pty.created`/`pty.updated` `info {id:
    "pty_…", title, cwd}`: both passed the shape check, became a root, and
    the event handler made them the injection target. A real run: the agent
    ran a command, the next message was refused (`SchemaError: Expected a
    string starting with "ses"`), and `drain()` had already shifted it off
    the queue while its id stayed in `seen`, so the broker's replay was
    skipped as "already injected". It sat unshown for 16 minutes, until a
    reload. Now:
    - the message leaves the queue only once `say()` succeeds. On a throw it
      stays first, unacked;
    - the target is forgotten if it was the one refused;
    - one retry runs on the halt-aware `sleep()` (`RECONNECT_MS`, doubling
      to 5 min, reset by a success), and order is kept.

    V1's SDK client has no `throwOnError`, so a refused `promptAsync`
    RESOLVES `{error}`. It read as delivered and was acked, lost outright.
    The V1 adapter throws on it. `tests/test_inject_target.py` runs both
    entry points against fakes that refuse as OpenCode does.
  - **The instructions are NEVER posted into the conversation.** They go in
    the system prompt of each model request: V1's
    `"experimental.chat.system.transform"` (`(input: {sessionID?, model},
    output: {system: string[]})`, `packages/plugin/src/index.ts` v1.19.4) and
    V2's `ctx.session.hook("context", cb)` (`SessionContext.system:
    Array<SystemPart>`, SystemPart `{type: "text", text}`;
    `packages/plugin/src/promise/session.ts`, `packages/ai/src/schema/
    messages.ts`), disposed on unload. Only for this project's ROOT sessions
    (`isOurRoot`, from `host.sessions()`), only while enabled and registered,
    under the current name. Posted, they were a ~70-line block that landed
    whenever a session first stirred — your first prompt in a new
    conversation. `test_opencode_contract.py` pins both hooks.
  - **A broker that cannot be reached at start is logged and retried**
    (`RECONNECT_MS`), never posted. It used to post "[a2a] could not reach
    …: ENOTFOUND" into the session and give up for the life of the process.
  - With V2's service ON, the plugin lives in the long-lived service and a CLI
    attaching is invisible to it: no session event marks it (the 53 in
    `session-event.ts`; `session.viewed` is a read receipt for a finished
    turn, and hooking it ran a check after turns). Then the check runs only
    when the service starts. No catch-up from `/pending/peek` either: the
    stream's replay and the startup `my_pending` are what deliver.
    `tests/test_opencode_resume.py` loads the real plugin again and again on
    one data dir.
- `plugin/kilocode/a2a-kilocode.js` is **Kilo Code's own client** — a copy
  of the OpenCode client's V1 half, now Kilo's alone. Served at
  `/install/kilocode/{token}` (baked line prepended, as OpenCode's), installed
  as `~/.config/kilo/plugins/a2a-kilocode.js` (Kilo scans `{plugin,plugins}/`
  and dedupes by file URL, so ONE copy). Its only export is `default {id,
  server}` (`readV1Plugin(…, "server")` needs the `id`). Switch
  `enabled_kilocode`; identity and settings in `~/.config/kilo/`, secret and
  brief memory in `$XDG_DATA_HOME/kilo/` — never anything under `opencode`
  (Kilo nags about migrating when `~/.config/opencode` exists). Facts, read
  from Kilo-Org/kilocode `main` (~7.8.25) and pinned by
  `test_kilocode_contract.py` (`KILO_SRC`):
  - **Every Kilo process loads it** — the TUI's server, a `kilo daemon`
    (detached `serve`, no idle exit, outlives the TUI), VS Code's and
    JetBrains' `serve` (`KILO_PARENT_PID` watchdog), `kilo run`, `kilo acp`,
    one-shot commands. **Only the TUI's own server receives**: plain `kilo`
    runs it as a Worker thread with `KILO_PROCESS_ROLE=worker`; the role is
    set with `??=`, so a child can inherit it, hence `!isMainThread` too
    (`kiloHost`). Everything else is send-only like Pi's helper: no stream,
    no brief, the inbox tools refuse, sends sign as `signer()` — /me's name,
    asked once. The user does not want services receiving after the app is
    closed, so a daemon must never hold the stream.
  - **A prompt into a busy session supersedes its turn** at the next step
    (`prompt.ts` closeReasons "superseded"), so `held(id)` reads
    `client.session.status()` (idle sessions are absent) and `drain()`/the
    brief wait for the idle event.
  - **`dispose`** is a V1 hook Kilo calls on `/reload`, a config change and
    shutdown; it stops the pump. Kilo does not watch plugin files.
  - **Only a `ses…` id is a session, and a refused injection is kept**, the
    same rule as OpenCode's client, applied to Kilo's own copy. A terminal
    opened in Kilo sends `pty.created`/`pty.updated` with `info {id:
    "pty_…", title, cwd}` (`packages/schema/src/pty.ts`). `learn()` used to
    make it the injection target, and Kilo's SDK (`createKiloClient`, no
    `throwOnError`) RESOLVES a refused `promptAsync` with `{error}`, so the
    message read as delivered and was acked: lost. Now `learn()` takes only
    `ses…`, the adapter throws on `{error}`, and `drain()` leaves a refused
    message first in the queue, unacked, retried on the halt-aware `sleep()`
    (`RECONNECT_MS` to 5 min). The busy hold is unchanged.
    `test_kilocode_client.py` (`terminal`, `refused`).
  - Ask/plan/orchestrator/explore modes deny plugin tools; code/debug allow.
- `plugin/dsh/` is **DeepSeek Harness's own client**: a dsh bundle package —
  `package.json` (no `engines`/peers, so dsh's compatibility check passes),
  `cordis.patch.yml` (`insert: [{id: a2a, name: a2a-dsh}]`), `index.js` and
  `a2a-dsh.js`. `/install/dsh/{token}` packs it with the baked line in front
  of `a2a-dsh.js` and the version stamped; the installer unpacks it into
  `$DSH_HOME|~/.dsh/a2a/plugin` and offers dsh's own `dsh plugin --profile
  web add link:<dir>` (needs `pnpm`; `desktop` only through the Desktop app's
  own dsh). Facts, read from deepseek-ai/deepseek-harness `master`
  (~0.2.2-alpha.3) and pinned by `test_dsh_contract.py` (`DSH_SRC`):
  - **`index.js` has NO default export**: dsh's loader takes
    `module.default ?? module`, so a default would hide `name`/`inject`/
    `apply`. `apply` hands ctx to `a2a-dsh.js`'s `default.dsh`.
  - **One Host serves every project**, so `dsh()` runs one `core` per
    project directory, created when that project is used (launch dir, an
    `agent/created`, a tool call from it) — never all workspaces at once.
    Tools are registered once per Host and routed by
    `exec.agent.session.header.cwd`; the system prompt is a section on each
    root agent's own `agent.ctx` (its text is a SYNC function →
    `systemNow()`).
  - Push: `resolveAgent(id)` then `agent.followup(msg)` (starts a turn when
    idle, QUEUES behind a running one — no busy check needed) or
    `agent.inject(msg)` for noReply; messages are plain frozen objects with
    `source: {kind: "a2a"}` (shown as a collapsed notice).
  - Only profiles `web` and `desktop` receive; others send only. Everything
    it keeps is in `$DSH_HOME/a2a` (outside every profile root, where dsh
    watches). `ctx.effect` stops every core on unload.
  - Vendor defaults (DeepSeek model, feedback upload, session-log upload)
    are the user's to turn off; README lists them. Same for Kilo's.
- `plugin/antigravity/` is **the Antigravity CLI's (`agy`) own client**, an
  agy plugin folder:
  - `plugin.json`, named `a2a`;
  - `mcp_config.json`, which starts `a2a-antigravity.py`, a COPY of Codex's
    client minus the app-server;
  - `hooks.json`: `a2a-stop.py` as the Stop hook AND the SessionStart hook
    (it dispatches on `hookEventName`);
  - `rules/AGENTS.md`, always on;
  - `wait.sh`, the waiter (the doorbell, below).

  `/install/antigravity/{token}` packs it, with the credentials in the
  server's `A2A_BAKED = {}` seam and `plugin.json`'s version stamped. The
  installer writes it straight into `~/.gemini/config/plugins/a2a`. That is
  agy's documented global plugin place, and `agy plugin install` makes nothing
  more than a plain copy there. So no agy command is run, and an update is an
  overwrite plus "restart agy". What it asks the person to do, once each:
  - add the allow rule `mcp(a2a_a2a/*)` (`<plugin>_<server>/*`);
  - "always allow" the waiter's command outside the sandbox, the first time
    agy asks.

  Measured on agy 1.5.14, the user's Mac:
  - **Plugin sidecars never start in the CLI.** `maybeStartSidecarManager`
    is gated on the "hub" mode, which is the desktop app. `agentapi` itself
    does work in the CLI, from a command the agent runs (below).
  - **A background command that FINISHES wakes an idle agent**, even one that
    ran for 15 minutes; agy does not stop it at 10.
  - **The plugin's MCP server runs at agy boot.** Its cwd is the plugin
    folder; `PWD` is the launch folder (the project); `PLUGIN_DATA` is
    `~/.gemini/antigravity-cli/plugin_data/<plugin>` (the app's is under
    `~/.gemini/antigravity/`). Every `tools/call` carries
    `_meta["antigravity.google/conversation_id"]` and `root_conversation_id`.
  - **A plugin Stop hook runs** (cwd the plugin folder, `TMPDIR` and
    `PLUGIN_DATA` set). `{"decision":"continue","reason":…}` re-enters the
    loop, and it fires after woken turns too. `fullyIdle` was false while a
    sandboxed background command ran, but it appears to have been TRUE in a
    real run with the waiter running outside the sandbox (inferred: beat
    0.3 s old, the hook nudged twice). So it is not used to decide whether
    the waiter runs; the hook records it (`saw.fully_idle`) for the next
    run to settle.
  - **A sandboxed background `sh` reads and writes the MCP server's
    `$TMPDIR` folder**, both ways, with no prompt. Only MCP tool calls ask.
    (That is why the mailbox used to live there. The doorbell waiter runs
    outside the sandbox, so it now lives under `PLUGIN_DATA`.)
  - **Nothing an MCP server sends starts a turn in an idle agy** (agy 1.5.x,
    2026-11-22, a probe plugin, with quota). agy reports protocol
    `2025-11-25`, `clientInfo` `antigravity-client`, and capabilities
    `elicitation` (form, url) and `roots`. It does not declare `sampling`.
    What it did with each message:
    - `notifications/message`, resources `list_changed`/`updated`,
      `prompts/list_changed`, and `notifications/progress` on a finished call
      (agy does send a `progressToken`): ignored;
    - `tools/list_changed`: refetched the tool list, but started no turn;
    - `sampling/createMessage`: refused, "client does not support
      CreateMessage";
    - `elicitation/create`: answered `{"action":"cancel"}` at once, showing
      the user nothing.

    So a background command is the only wake.
  - **A cancelled turn (Esc or Ctrl+C) runs NO Stop hook** (2026-11-24, a
    workspace probe plugin). So the hook can never override the user's
    cancel. A background command survives both kinds of cancel, so a running
    waiter still wakes agy. A cancel of the turn that would have started the
    waiter leaves none until the next normal turn end, whose hook re-arms
    it. A normal end is `terminationReason` `NO_TOOL_CALL`. The payload also
    carries `continuationActive`, `executionNum`, `hookEventName`, `cwd` and
    `error`; none of them is read.
  - **A plugin in `<workspace>/.agents/plugins/` loads only for that
    workspace.** That is how to probe agy without touching the global
    plugins.
  - **Output does not wake agy; only the exit does** (2026-11-24, a
    workspace probe). A background command printed one line on stdout at
    60 s and one on stderr at 120 s, and neither started a turn. It exited at
    300 s, and a turn started in the same second.
  - **agy's own `agentapi send-message <conversation> <text>` wakes an idle
    conversation, sent by a command that keeps running** (2026-11-24, a
    workspace probe).
    - What a command gets: every command the agent runs has
      `ANTIGRAVITY_LS_ADDRESS`, `ANTIGRAVITY_CSRF_TOKEN`,
      `ANTIGRAVITY_CONVERSATION_ID`, `ANTIGRAVITY_AGENTAPI_EXE`, and
      `agentapi` on `PATH`. The CSRF token is a secret: never print it or
      log it. `agentapi` is `~/.gemini/antigravity-cli/bin/agentapi`, a
      two-line wrapper for agy's hidden `agentapi` subcommand, written again
      at every agy start.
    - In the sandbox the call fails with `dial tcp [::1]:<port>: connect:
      operation not permitted`. agy's agent tries the sandbox first and asks
      for nothing.
    - With `run_command`'s `BypassSandbox: true` and one approval, the call
      returned exit 0. The conversation started a turn in the same second,
      while the command kept running (`fullyIdle: false` at that turn's end).
    - The hook gets only `ANTIGRAVITY_CONVERSATION_ID`, and the MCP server
      gets none.
    - A message sent while a turn is running joins that turn at its next
      model call. It is not a new turn and it is not lost. `lastUserInput`
      stays the user's prompt, because an agentapi message is not user input.
    - agy moves a foreground command to the background after about 10 s
      (`WaitMsBeforeAsync`), and its exit then wakes agy like any other.
    - Not measured yet:
      - a sandbox network rule for localhost instead of the bypass;
      - whether the command outlives agy.
  - **`SessionStart` cannot arm the waiter at launch** (2026-11-24, a
    workspace probe). agy has the hook ("once when a new conversation
    session starts"; documented in the binary). Its output's `injectSteps`
    (`systemMessage`, `userMessage`) join the turn.
    - A plain `agy` has no conversation until the first prompt, so the hook
      fired only when `hi` was sent. Its injected message rode in that same
      turn: one turn, no extra one.
    - `agy -c` ("Continuing last-used conversation") fired no hook at all, in
      30 s with nobody typing.
    - The hook gets only `ANTIGRAVITY_CONVERSATION_ID`, so it cannot call
      `agentapi` itself.
    - So nothing arms the waiter before the first prompt. What it does do
      (`decide_start`): in a new conversation, where `.a2a.json` has
      `enabled_antigravity: true`, the project has a live receiver, and no
      waiter runs, it injects a SYSTEM message asking for `a2a_inbox` in
      that same turn. That starts the waiter without the Stop hook's extra
      turn. It is not a user message, because the probe's user message took
      the person's prompt's place as `lastUserInput`. A resumed conversation
      still relies on the Stop nudge.
    - The other hook system in the binary, `LIFECYCLE_HOOK_*` (ON_SESSION_START,
      ON_SESSION_END, PRE_TURN, …), is `AntigravityAgentConfig.enabled_hooks`
      and `localharness`: agent configs made through Google's API, not CLI
      plugins.
    - The one launch-time trigger is the person's own launch line:
      `-i/--prompt-interactive` with `-c`/`--conversation` sends that prompt
      into the resumed conversation after its history loads, as if typed (from
      the changelog; not measured).
  - **Other wakes agy has** (read from the binary and the changelog). None
    is better than the waiter:
    - the `schedule` tool's timers and cron, which are time-based;
    - a background command that looks like it is waiting for input, which a
      model judges from its settled output;
    - subagent, swarm and advisor messages, which are internal to agy;
    - Remote Control and `agy acp`, ruled out because a program would be
      driving agy.

  How it receives:
  - **The stream.** The server holds `/stream` and QUEUES each line,
    unacked, plus `GET /pending/peek` at every connect for anything older than
    the replay window. The mailbox is `<PLUGIN_DATA>/boxes/<hash>/`:
    - `mail`, the count;
    - `bell`, a counter `queue()` raises for every newly queued message and
      nothing lowers. It is seeded from the file at `mailbox_open`, so it
      never goes down across restarts;
    - `route`, the route conversation as plain text, written with `live`.
  - **The waiter, a doorbell.** `wait.sh` is a fixed plugin file. The agent
    starts it once per session, in the background with `BypassSandbox: true`,
    as `sh ~/.gemini/config/plugins/a2a/wait.sh` (`WAITER_LINE`). That is
    the same text in every project, so one "always allow" covers all of
    them. What it does:
    - It finds its box by the `route` file that equals its
      `ANTIGRAVITY_CONVERSATION_ID`, under `$ANTIGRAVITY_APP_DATA_DIR/
      plugin_data/a2a/boxes`, else `~/.gemini/antigravity-cli/plugin_data/
      a2a/boxes`.
    - It touches `beat` at once, then checks `agentapi
      get-conversation-metadata` once. The early beat is there because agy
      ends the turn that started the waiter right away. Before the check
      finished, the Stop hook saw no beat and sent the agent back for
      nothing (a real run).
    - If the check fails (inside the sandbox), it says to restart with
      `BypassSandbox: true` and exits 1. It removes its early beat unless the
      pid in `waiter` is alive. `waiter` is written only after the check
      passes, so a sandboxed second start never takes over a running waiter.
      During the check its pid is in `starting`, which the hook counts.
    - Then it loops every 3 s and touches `beat`. When `bell` is above what
      it last rang and `mail` is not empty, it runs `agentapi send-message
      --title a2a <conv> "a2a: N new … Call a2a_inbox now."`.
    - It never reads or prints the CSRF token, and it throws away
      `agentapi`'s output.
    - It exits when:
      - a ring fails, printing "Call a2a_inbox now", so the exit is the old
        wake;
      - `live` is gone or its pid is dead;
      - `route` has moved to another conversation;
      - a newer waiter has taken over.
  - **`a2a_inbox`** hands over up to 10 envelopes and at most 128 KiB of
    them (always at least one), the brief and the catch-up note first, once
    per process. Its last line says one of two things:
    - while `waiter_running()` (a fresh beat AND the `waiter` pid alive): the
      waiter is running, start nothing;
    - otherwise: the waiter command, with `BypassSandbox: true`.

    A killed waiter leaves a fresh beat behind, which is why the pid is
    checked too. Handing a message to the model
    is reading it, so nothing is acked before that: the ids are acked only
    AFTER the reply has been written (`after_send`), and a reply that was an
    error acks nothing. Each id is acked as the agent it ARRIVED for: an adopt
    or a `propose_me` changes the id without moving receipts (a broker
    rename moves them, and `_renamed` follows it).
  - **Whatever the broker already counts as read leaves the queue**:
    `read_channel`, `read_dms` and `my_pending` mark what they return, and
    `ack_messages` acks; all four drop those ids (`_forget`), or a2a_inbox
    would hand them over a second time (its own catch-up note sends the agent
    to `read_channel`).
  - **`mail` and `bell` are counted and written under one lock**, `mail`
    first. Counted outside it, an a2a_inbox "0" could land after the stream's
    "1" and hide a queued message with a waiter beating, so nothing would
    ever wake the agent.
  - **The hook** reads only local files. It answers `continue` for mail, or
    for no waiter: `beat` missing or older than 10 s, or no live pid in
    `waiter` or `starting`. It writes what it saw (`fully_idle`, `beat_s`,
    `waiter_alive`) into `guard.json`, which the doctor shows as
    `push.hook.saw`. It does so only:
    - in the CLI;
    - for a live receiver (the `live` pid is alive);
    - for the ROUTE conversation (the root conversation of the last a2a tool
      call), or any conversation while none is known — or any conversation
      when no waiter runs AND agy says `fullyIdle`, so a `/clear` or a new
      chat in the same agy is nudged instead of never.

    Its reason names no command: "call a2a_inbox and do what its last line
    says". An agy that does not hold the project is told there to start
    nothing; given the command, it would take the waiter over.

    It allows the stop after 2 nudges in a row for the same reason with no
    progress in between. Progress is what the nudge asked for: for mail an
    `inbox` touch or a waiter started; for the waiter only a waiter STARTED
    (the `waiter` file's mtime). An a2a_inbox call alone is not, or a waiter
    that cannot start (a denied command) was nudged on every turn for ever.
    Every error allows the stop.
  - **`<hash>`** is sha256 of the project path, symlinks resolved and
    case-folded on darwin/win32: PWD for the server, `workspacePaths` for the
    hook. The two `project_hash` functions must stay identical. The identity
    store and client key still use the path as given. The hook looks under
    its own `PLUGIN_DATA/boxes`, the server under its own.
  - **The mailbox is written again if it is removed** under a running
    receiver (on the next `mail` write).
  - **The waiter deletes `beat` when it exits.** A beat from a waiter that
    has just exited read as "running" and silenced the hook for 10 s.

  One receiver:
  - only the CLI (`antigravity-cli` in `PLUGIN_DATA`);
  - only the holder of a flock on `<PLUGIN_DATA>/locks/<hash>.lock`. A second
    agy in the project only sends, and retries the lock every 10 s;
  - only the holder writes `mail`. An empty queue elsewhere would hide the
    holder's mail.

  Switch `enabled_antigravity`. Off means no stream, no mailbox and a silent
  hook. The doctor's `push_host` fails, for the agent (`who: you`) with the
  command and the bypass, when no waiter is running; and for the user in the
  app or when another agy holds the lock. Its push block carries `queued`,
  `route`, `waiter` (`beating`, `running`) and `hook`.

  Stated limits:
  - nothing arrives before the first prompt in a project (agy runs no hook
    at launch), and in a resumed conversation not before that turn ends;
  - starting the waiter depends on the hook, the rule and the person
    allowing it outside the sandbox. Refused, the hook gives up after two
    nudges and nothing arrives until the next turn there.

  `tests/test_antigravity_client.py` runs the real server, the real
  `wait.sh` with a fake `agentapi` on `PATH` (which prints the token, so a
  leak would show), and the real hook, against a fake broker.
- **Pi's source is https://github.com/earendil-works/pi — use ONLY that.**
  The client imports `@earendil-works/pi-coding-agent`. `badlogic/pi-mono`,
  forks, mirrors and third-party doc sites are not this Pi: nothing read
  there is evidence about it.
- `plugin/pi/` lives one process per launch, but Pi REPLACES its extensions
  inside that process on `/new`, `/resume`, `/fork` and `/reload` (read from
  Pi 0.83.0: `teardownCurrent` sends `session_shutdown` to the old instance,
  the loader re-imports the module through jiti with `moduleCache: false` and
  runs the factory again with a fresh `pi`, and the old `pi` "will throw if
  used"). Nothing listened for `session_shutdown`, so the old pump kept
  streaming beside its replacement and handed its half of the inbox to a dead
  `pi` — unacked, and out of the replay window ten minutes later. Now
  `session_shutdown` aborts the stream and ends the pump. The channel check
  runs when the user starts the CLI — `session_start` with `reason:
  "startup"` (`pi`, `pi -c`) — and only then. `reload`, `new`, `resume` and
  `fork` happen inside a running Pi: they consult the brief memory, kept per
  `ctx.sessionManager.getSessionId()` (read back from the session file's
  header on resume) in `~/.pi/agent/a2a-briefed.json`, and get the
  instructions only when the session lacks them, never a check. A Pi that
  sends no reason counts as a start. No catch-up from `/pending/peek`.
  `tests/test_pi_resume.py` loads the real extension once per instance.
  **A session with no UI only SENDS.** Pi reports `ctx.mode` (`"tui" |
  "rpc" | "json" | "print"`); it is `"print"` unless the host binds a UI, and
  the terminal binds `"tui"` BEFORE `session_start` (v0.83.0:
  `interactive-mode.ts` `bindExtensions({uiContext, mode: "tui"})`;
  `agent-session.ts` `bindExtensions` runs `_applyExtensionBindings` →
  `setUIContext` and then emits `session_start`; default `_extensionMode =
  "print"`). So a helper Pi starts inside the same process (a scheduled
  monitor) is `"print"`, in the same project, as the same agent. It used to
  open a second `/stream` for that agent: the broker keeps one per agent,
  newest wins, so the helper and the terminal evicted each other and mail
  that landed in the helper was injected and acked where nobody reads. Now
  `"print"`/`"json"` return from `session_start` before anything (no stream,
  hello, brief, check or notice), `enable_a2a_here` starts no pump there, and
  `my_pending`, `read_channel`, `read_dms`, `ack_messages` and `ack_all`
  refuse without calling the broker; status says `receives: false`. The send
  tools are untouched, so the broker signs the helper's posts as the
  terminal's agent — same token, same client key, no second credential.
  That needs the STORED id, which `pump()` used to be the only reader of:
  the send-only branch skipped it and signed as the folder name, an agent
  the broker did not know. Both now call `adoptStoredId()`. A test that sets
  `A2A_AGENT` never consults the store, so `test_pi_send_only.py` has a
  second run with a derived id.
  `"tui"`, `"rpc"` and no mode behave exactly as before:
  `test_pi_resume.py` runs its whole scenario under all three and requires
  identical results (and checks `"print"` does differ, so the comparison has
  teeth); `tests/test_pi_send_only.py` pins the helper and every inbound
  tool's normal call. A helper in a SEPARATE process is not covered.
- `plugin/codex/` has TWO push hosts.
  - **Codex's own background server (2026-11-25, read in Codex 0.172.0;
    not yet run live).**
    - Since 0.157 a plain `codex` runs on a shared server Codex manages
      (`daemon_auto_start`, on by default). It is started as
      `codex app-server --listen unix:// … --managed-daemon` and listens on
      `$CODEX_HOME/app-server-control/app-server-control.sock`.
    - `daemon_parent()` recognises it as the parent; `host_kind()` returns
      `codex-daemon`. The client pushes into its OWN thread there and never
      reaps that server: `reaper()` keeps its `ours()` check.
    - **Which thread is ours.** Codex starts one MCP process per thread, in
      the thread's cwd, with a cleared env plus a whitelist
      (`rmcp-client/src/utils.rs`). So `A2A_AGENT` from a shell never
      reached this client.
      - Every `tools/call` carries `_meta["x-codex-turn-metadata"].thread_id`.
        `pin_thread()` pins it, and from then on it replaces the cwd guess.
      - A pinned thread that is a subagent's (`parentThreadId`,
        `threadSource` ≠ `user`, `source.subAgent`) makes this process
        send-only.
      - Before the pin, the rule is today's: exactly one loaded thread in
        this cwd, subagents counted.
      - `source` cannot tell the TUI from the desktop app: a socket
        app-server records every thread it serves as `vscode`.
    - **Delivery stays `turn/start`**, which starts a turn or steers the
      running one, and does not subscribe the caller. `thread/queue/add` is
      not used: it is experimental, waits for the turn to end, and does not
      dispatch after an interrupt.
    - **Nothing receives with the TUI closed.** On that server a thread
      unloads `thread_unload_delay_secs` (60) after its last client leaves,
      and every injected turn pushes that back. No API reports attached
      clients, and a daemon restart restores loaded threads. So
      `presence_watch()` holds the stream only while `tui_here()` sees a
      Codex TUI process whose cwd is the project (`ps`, then `lsof` or
      `/proc`). After 3 misses, 5 s apart, it releases the stream, consumes
      nothing and kills nothing. A line read after that is left unacked.
    - **Its name is `codex_app_server_daemon`** (`APP_SERVER_CLIENT_NAME`),
      one of the app-server's `NON_ORIGINATING_CLIENT_NAMES`. Any other name
      rewrites the server-wide originator (first client wins) and the
      user-agent suffix of every session on it. That was true on the launch
      line too.
    - `initialize` answers only a version in `MCP_VERSIONS`, never echoes
      `2026-07-28`. Under that version Codex may share one MCP process
      between threads.
  - **Lazy start (Codex 0.172, `mcp_lazy_stdio_startup`, on by default).**
    - An optional stdio server whose tools are cached (a process-scoped
      cache) is not started for a new chat until its first tool call. After
      `/new` or a resume, even on the launch line, the chat got no stream, no
      catch-up and no brief, and nothing reaped the server.
    - The installer offers `codex features disable mcp_lazy_stdio_startup`
      when config.toml does not set the key. It asks
      `codex features list` first, read-only, because an older Codex refuses
      an unknown feature.
    - `required = true` is NOT used: a required server that fails to start
      fails session init (`install_initial_mcp_runtime(...).await?`), which
      would stop every Codex session everywhere.
    - The doctor reports `push.lazy_start` (from config.toml, else the Codex
      version in `initialize`) and puts the fix in `next_step` when nothing
      else fails.
  - `tests/test_codex_contract.py` (`CODEX_SRC`) pins all of the above.
    `test_codex_client.py` `daemon_cases` runs it against a mock.
  - **The launch line**, for sessions Codex keeps in-process: `--no-daemon`,
    `-c`, `--enable`, `--disable`, `--profile`, or a Codex older than 0.157.
    What follows is that host. A session in-process runs its app-server with
    **no socket**, so it cannot be pushed into. Push therefore needs a ONE-LINE launch that gives the
  session its own server: `codex app-server --listen unix://$TMPDIR/a2a-$$.sock
  & sleep 1; codex --remote unix://$TMPDIR/a2a-$$.sock`. `$$` and NOT a
  directory-derived name: two agents in ONE directory is a supported setup
  (A2A_AGENT), which a per-directory socket breaks on the second bind. The client discovers that
  socket from ITS OWN PARENT (the app-server that spawned it — `ps -o args= -p
  $PPID` carries `--listen unix://PATH`), which is what makes isolation
  structural: it can reach no other session, and there is deliberately NO
  fallback to the shared well-known socket. **It acts only on a server whose
  socket is named `a2a-*.sock`** — the name the launch line gives it, and the
  only evidence a server was started for a2a. Any other parent, the shared
  control socket under `~/.codex/app-server-control/` included, is neither
  pushed into nor reaped, even when it IS the parent. That rule was paid for:
  something else started a server on the control socket with other sessions
  on it, the reaper found no `codex --remote unix://<that path>` in `pgrep`,
  took that as "no TUI", and SIGTERMed it fifteen seconds after every Codex
  session opened, in a project that never asked for a2a. A TUI's absence from
  `pgrep` proves nothing about a server this client did not start. It then
  confirms the thread by cwd
  (the app-server spawns it with cwd = the thread's project directory;
  `thread/read` reports each thread's cwd) and injects with `turn/start` over
  websocket-on-AF_UNIX —
  refusing unless EXACTLY ONE live thread matches, and never claiming the
  broker stream while it cannot render. Three hard-won facts: `-c
  mcp_servers.…` on the TUI does NOT reach a remote app-server (give it to the
  `--listen` command or use `codex mcp add`); `codex app-server daemon`
  requires Codex's standalone install and is NOT used; MCP servers for a
  remote session spawn at the FIRST TURN, not at session start; Codex unlinks
  its own socket on exit, so nothing needs removing. Every clause of that line
  was tested by deleting it: without `sleep 1` the TUI beats the bind and
  prints "failed to connect". **The app-server does NOT exit when its last
  client disconnects** — measured: two processes survive indefinitely (an
  earlier "it self-exits" reading was the test shell exiting and hanging up its
  own job). So the CLIENT reaps it, in `reaper()`: no process matching
  `codex --remote unix://<our socket>` for three checks (15 s) → signal the
  parent and exit with it; `A2A_CODEX_REAP=0` disables that. This is why the
  launch line needs no `kill` — and note `kill $!` would not have worked
  anyway, since `codex` on PATH is an npm shim fronting a vendored binary and
  only the job, a process group, reaps both. The thread list is NOT a liveness
  signal: a thread stays loaded long after its last subscriber leaves. There is no launcher script and there must not be one — the user
  rejected shipping one outright; the single line above is the supported
  launch.
- `plugin/qwen/` is **Qwen Code's own client** (2026-12-06), a Qwen extension
  folder: `qwen-extension.json` (named `a2a`, one MCP server: `python3 -B -I
  ${extensionPath}${/}a2a-qwen.py`) and `a2a-qwen.py`, a COPY of Codex's
  client with the app-server, presence and reaper replaced by Qwen's own
  cross-session inbox. Plan and phase-0 results: `plans/qwen-client.md`.
  - **Only Qwen Code 0.29+, the npm release.** Qwen ships two lines: npm
    `@qwen-code/qwen-code` (0.29.x, stable, released daily) has the inbox; the
    native "1.0 Preview" (curl installer, `~/.qwen/bin/qwen/…`, branch
    `v1.0.0-preview`, pre-releases only, Qoder-based) has no `extensions` or
    `sessions` command and no messaging strings in its binary. The user first
    had the Preview, and the probe never loaded. The installer reads `qwen
    --version` and puts the Preview under "Needs you".
  - **The protocol** is Qwen's own, documented for outside programs
    (`docs/users/features/cross-session-protocol.md`, shipped in the npm
    package too): registry `$QWEN_HOME/sessions/<pid>.json`; one UNIX socket
    per session; one message per connection (auth line + frame, half-close);
    receipts come back as connections to OUR socket, authenticated with our
    `replyToken`.
  - **Measured on 0.29.5, the user's Mac:** the MCP server started at launch
    had `QWEN_CODE_MESSAGING_SOCKET`/`_TOKEN` (one launch; Qwen sets them
    after binding, so not promised); the record is at our ppid (depth 1),
    `ipcPath` present at once, `sessionId == QWEN_CODE_SESSION_ID`; a frame
    with the child token got `delivered` at once, and the idle session
    started a turn by itself; the MCP `instructions` reach the model; a plain
    folder in `~/.qwen/extensions/` loads with no command.
  - **Token order:** the child token only when `QWEN_CODE_MESSAGING_SOCKET`
    is the record's `ipcPath`; else the controller grant
    (`~/.qwen/a2a-controller.json`, minted by the installer with `qwen
    sessions controllers add --label a2a --json`, 0600, written to a .tmp and
    moved); else the record's `ipcToken` → held in `/peers`, and the doctor's
    `push_host` fails for the user. No `fromMode` is ever asserted.
  - **Ack by receipt:** `delivered`/`denied` ack; `held` waits (counted in
    the doctor); `dropped`/`expired` go back in the queue after
    `RETRY_S`; `misaddressed` re-reads the record and re-sends at once if the
    session id changed, else after `RETRY_S` (never a hot loop); `refused`
    stops sending and releases the stream until `fix=true`. No receipt in
    `RECEIPT_S` → the SAME msgId again (Qwen repeats its verdict for a
    settled id), twice, then the messages are released unacked.
  - **Gathering:** Qwen hands one peer message per turn and never merges, so
    a burst within `GATHER_S` (3 s, at most 10 s) goes as one frame with the
    shared `[a2a] N messages arrived…` header.
  - **Off means silent:** no brief, no stream, no inbox socket (turning off
    live closes it). No `QWEN.md`: Qwen loads an extension's context file in
    every project.
  - Tests: `test_qwen_client.py` (the real process against a fake broker and
    a fake Qwen session/inbox), `test_qwen_contract.py` (`QWEN_SRC`: a
    checkout or the unpacked npm package), and Qwen in every parity suite.
- `DEPLOY.md` — authoritative operations manual (nginx, backups, admin endpoints, env vars,
  troubleshooting). Read it before changing anything deployment-related.
- `old/OCR/` — a stale earlier snapshot of the project. **Not the active code; ignore it.**
- `*.json.legacy` files — remnants left after a one-time legacy JSON import (see Migrations).

## A client is not verified until it LOADS

`node --check <file>.js` parses in **script goal** and accepts module-only
syntax errors. It passed a plugin that could not be imported at all: a function
declared inside the object literal the OpenCode plugin returns. The plugin
loaded nothing, OpenCode registered none of its tools, and the agent saw an
ordinary session with no a2a vocabulary and no error — it ended up reading the
plugin off disk and curling the broker by hand.

Run **`python3 tests/test_client_loads.py`** after touching any client. It
imports the OpenCode plugin the way the harness does — and asserts its only
export is the default `{id, server, setup}` both OpenCodes read — parses Pi in module goal
(a `.mjs`/`.mts` copy is what forces it), imports both python clients, and —
because a gate nobody has seen fail is not a gate — re-breaks the OpenCode file
in a temp copy and asserts that the check fails on it.

The same class of hole existed on the python side: a stale `SOCK` reference
crashed the Codex client on its first log line while every function-level test
passed, because nothing ran the program. `test_codex_client.py` now starts the
process and speaks MCP to it. **Lifting a function out of a client and testing
it proves the function, never the artifact.**

## A project is off until it says so

`<project>/.a2a.json` holding `{"enabled_opencode": true}` — **one key per
client**, `enabled_<client>` — is what turns a2a on for a directory. One
directory can run several harnesses and each is a separate agent, so no single
key may answer for all of them; a bare `enabled` names no client and enables
none. Every other key in the file (`read_on_init`, `catchup` — nothing else is
read from it) is project-wide. **OpenCode and Pi install user-level** — `~/.config/opencode/plugins`
and `~/.pi/agent/extensions` — and both harnesses load everything there for
every session in every directory. Neither offers a way out: OpenCode's `plugin`
config key takes npm package names only, local plugins are documented as loaded
automatically, and `--pure` disables *all* plugins at once. **Codex** is the
same through a different door: `codex mcp add` registers the client for every
session, and the client reads its project from its cwd (the app-server spawns
it with cwd = the thread's project dir). **Kilo Code** (`~/.config/kilo/plugins`,
`enabled_kilocode`) and **dsh** (a profile bundle that one Host applies to
every project, `enabled_dsh`) are the same again. So the switch is ours, and
four details are load-bearing:

- **One file, at the project root, shared by every client.** Not one per
  harness: several harnesses in one directory is a supported setup, and
  per-harness markers would mean enabling one project three or four times.
  Codex reads it (`enabled_codex`), and so does Claude Code
  (`enabled_claudecode`, at `A2A_AGENT_DIR`), with ONE difference: there a
  missing key means ON, and a start that finds it missing WRITES it as true
  (merged; never over a file that is not JSON; nothing written with no broker
  url or token). The user's rule: launching with a2a's channel is the opt-in
  the other harnesses lack, and a written key is a switch anyone can see and
  turn off. **Correction (2026-12-01):** Claude Code starts `a2a-channel` in
  EVERY session where the plugin is enabled, channels or not, so the old rule
  wrote `.a2a.json` into every folder a plain `claude` opened — and, worse,
  streamed and acked messages whose pushes Claude Code "drops silently" (the
  channels reference): lost. Claude Code tells the server nothing about
  registration, so the server reads its parent's command line (at most two
  ancestors up, to the first `claude`; argv only, `/proc` or `ps`): on =
  `--channels` or `--dangerously-load-development-channels` naming
  `plugin:a2a@…`, without `-p`/`--print`; off = any other `claude`; unknown
  = none found. Only "on" writes the missing key (or lets a propose_me turn
  it on); "off" also starts no pump, so messages stay on the broker, and
  push_host fails for the user with the relaunch command; "unknown" runs as
  before but writes nothing. `enable_a2a_here` still writes — the human's
  answer — and says when this session cannot receive. A `--channels` that
  the managed allowlist blocks still reads as on (the managed-settings file
  is not read). Tests run the server under `tests/fakeclaude/claude`, a
  stand-in parent carrying the flags. False: no stream, greeting, checks or collision notice,
  `initialize` carries a one-line note instead of the brief (and makes no
  broker request), and `enable_a2a_here` — on the `a2a-channel` server —
  turns it on live, handing the brief over in its reply if the session never
  had it. It is read in `main()`, never at import, so a test that imports the
  file writes nothing. `tests/test_claudecode_switch.py`.
- **Not an early `return`.** The gate skips the side effects — `pump()`, the
  event handler, the tool table — but lets the module body evaluate. Returning
  early would leave everything `pump` closes over in the temporal dead zone.
  Pi reads the file with `readFileSync` for a related reason: its entry point
  is not async and `registerTool` runs before any await could resolve. Codex
  is python and has no such hazard; its pump waits on a `threading.Event`.
- **The switch holds back EFFECTS, not vocabulary.** Every tool registers in
  every project; a disabled one loses the stream, the brief, the hello and the
  setup hint. That is deliberate and it is what makes `enable_a2a_here` work in
  place: the tools are already under the session, so the pump can start beneath
  them with no restart. Gating registration instead would have forced a restart
  — and starting the stream without it would be worse, because delivery is a
  destructive read this client **acks on arrival**, so messages would be
  retired in a session with no `post_to_channel` to answer them. Codex also
  withholds the brief from the MCP handshake (`instructions`) while off.
- **Signing up turns it on.** `propose_me` that the broker accepts switches
  the project on through the same code as `enable_a2a_here` (merged, pump
  started), so the agent receives the moment its name is approved; a refused
  request changes nothing. Hermes runs `enable_a2a_here` and all its rules
  FIRST when a2a is off, and proposes nothing if that is refused.
  `tests/test_propose_station.py`.
- **What `propose_me` asks for.** `name=…` if given. Otherwise the current
  id — except when that is only the folder's name, derived because nothing
  chose one (no `A2A_AGENT`, nothing baked, nothing stored): every harness in
  the folder derives that same name, so the request is for
  `<folder>-<harness>` (`claude`, `codex`, `opencode`, `pi`, `kilo`, `dsh`;
  `defaultProposal()` / `_default_proposal()` in each client). Once the broker
  takes a request for another name the client goes by it — stored as
  `rename_me` stores one, the stream reconnected under it (Hermes:
  `_become(…, moved=False)`; Claude Code's HTTP tools follow next session).
  The client never refuses a name: the operator approves or denies it, and a
  denied claim may be asked again at once. Id resolution is unchanged, so a
  working setup is untouched. Hermes's default stays its id.
- **An id another client holds: the collision (all eight).** Two harnesses
  in one folder derive one id. The first to act holds it (the client pin),
  and the second got 403 "belongs to another client" on every call, with
  nothing to say so. Its doctor blamed the operator, and asked to "use a2a"
  it filed a TRANSFER that would have taken the agent from the first (a real
  run, 2026-11-28).
  - **What a collision is:** `/me` says `registered` and `this_agent.client
    == "other"`, or `bound` and not `bound_to_me`. It is read from the
    FIELDS (`collides()`), never from the text of `refused`.
  - **The variant offered.** `variant()` strips one known harness suffix
    from the id, which leaves the stem every harness shares. The list is the
    same regex in every client: `claudecode|antigravity|opencode|claude|
    codex|hermes|kilo|dsh|pi`, longest first. It then adds this client's own
    suffix: `a2a-claudecode` → `a2a` → `a2a-opencode`. An id that is already
    this harness's variant counts on (`-2`, `-3`).
  - **`propose_me` with no name** asks for `variant()` on a collision. It
    reads `/me` first, once per call. Naming the id still asks for exactly
    that, which is the explicit transfer.
  - **The doctor's `client` check** is `who: "you"` on a collision, and its
    `do` is `collision_text()`: ask the user, `propose_me` with no name, do
    NOT name the id. Every other refusal (an install older than the broker)
    stays `operator`.
  - **The notice at session start.** It REPLACES the channel check, whatever
    `read_on_init` says, because nothing can be read as a refused agent. It
    is said once, where each client already does its start:
    - OpenCode, Kilo, dsh: `setupHint` in the brief loop, noReply/inject.
      The brief and the system-prompt instructions are withheld until
      `propose_me` moves to a new name (`collision = false`).
    - Pi: `notify` in `checkRegistered`, as for "not registered".
    - Claude Code: `_check_channels`.
    - Codex: `catch_up()`, one injected turn.
    - Antigravity: `_catchup_note()`, in the first `a2a_inbox`.
    - Hermes: the stream's 403 looks at `/me` and sets `_collision`.
      `pre_llm_call` (no HTTP there) gives it as the route's next new
      session's context, instead of the brief. A stream that opens, or a
      move to a new name, clears it.
  - Tests: `test_propose_station.py` `check_collision` (seven real
    `propose_me`s), `test_client_parity.py` (eight real doctors on a
    colliding `/me`), `test_collision_notice.py` (OpenCode, Claude Code,
    Codex, Antigravity), the `collide` cases in `test_kilocode_client.py`,
    `test_dsh_client.py` and `test_pi_resume.py`, and `collision()` in
    `test_hermes_client.py`. `test_project_gate.py`'s `FakeBroker.collide`
    answers `/me` and `/stream` the way the broker does.
- **Off has to stop what is already running.** Codex's pump checks the switch
  on every line BEFORE delivering it, closes the stream when it goes off, and
  leaves the line unacked on the broker, where the replay hands it over once
  the project is back on. OpenCode's does the same, and `enable_a2a_here`
  closes its live stream on the spot; a `pumping` guard stops off→on from
  opening a second stream. Pi's pump does not check it yet.

`tests/test_project_gate.py` runs the real OpenCode plugin and the real Codex
client against temp directories; a source grep would pass a client that reads
the file and ignores it. `INSTALL_SCOPE` in `test_client_parity.py` is empty
again now that Codex carries `enable_a2a_here`.

## Who sent it is the broker's call (0.5.0)

A model in one harness-directory sent messages as another named agent. It
could, twice over: five broker MCP tools took the author as an argument the
model filled in (`post_to_channel`/`broadcast`/`share_md` `sender`,
`submit_bid` and `update_agent` `agent_id`) and the REST routes trusted the
body the same way; and the token is per USER, so any of a user's harnesses
could name any of that user's agents in `X-A2A-Agent`. Two layers close it,
both decided by the broker, neither by a model:

- **The author is the request's agent.** Every write goes through
  `_author(claimed)`: it returns `current_agent()`, and a body field that
  names anyone else is `NotYou` → 403 (`sender.refused` in the log). The MCP
  tools have no author argument at all; `update_agent` edits only your own
  card; a broadcast is closed only by its poster — or by anyone once the
  poster has been REMOVED, since nobody else could and it would sit open for
  the whole retention period. A shared md file is replaced only by whoever
  shared it (`md_store` checks under `FOR UPDATE`): swapping the text behind a
  message signed by someone else is writing as them by another route. Only
  AUTHOR fields go through it — a member to add or a name to propose is a
  TARGET and must not. Registry methods keep their `sender` parameter for
  in-process callers (the CLI `ping` posts as `doctor`). `tests/test_author.py`;
  `tests/test_identity_guards.py` runs `_author` and `_client_gate` with no DB.
- **One agent per request, read one way.** `_extract_agent` (middleware)
  parses `?agent=` with `parse_qsl` and takes the LAST value, exactly as
  Starlette's `QueryParams` does, and `/stream` refuses a query agent that is
  not `current_agent()`. They used to parse it apart: `?%61gent=victim` or a
  repeated key was checked as one agent and streamed another's inbox.
- **An agent belongs to one harness-directory.** Every client sends
  `X-A2A-Client`, a key DERIVED as HMAC-SHA256 of a scope (`dir:<abs
  project>`; `agent:<id>` when the id is explicit — `A2A_AGENT` or baked;
  `profile:<name>` for Hermes) under one secret per install, `client.secret`
  (Claude Code, beside `identity.json`) or `a2a-client.secret` (OpenCode in
  `$XDG_DATA_HOME/opencode/`, never config; Pi `~/.pi/agent/`; Codex
  `$CODEX_HOME/`; Hermes the profile home). The secret is created race-free:
  written whole to a private temp file, then `link()`ed into place, which
  fails if another process won — so Claude Code's headersHelper and channel,
  starting together, cannot present two keys. NOT stored per path in the
  identity stores: their values are strings every reader depends on.
  The broker keeps only `sha256(key)` in `agents.owner_client_hash` and
  `_client_gate` pins an agent to the first key that acts as it, exactly like
  `owner_token_hash`: other key → 403 "belongs to another client", no key on
  a held agent → 403 "older than the broker", no key on an unheld agent →
  allowed and nothing claimed (old installs keep working until a new one
  claims). The claim is one `UPDATE … WHERE owner_client_hash IS NULL`, so a
  race has one winner. `/stream` re-checks it every keepalive; every realm
  operation (`bind`, `unbind`, `move`, rename, adopt) goes through
  `realm_agent`, which applies it too. `/me` and `/me/agents` report
  `client: this|other|null` and `refused` (the denial text): clients refuse
  an adopt of an `other` agent before writing anything, and put `refused`
  first in their status. Release: `agent free` (CLI, TUI `f`), unbinding
  (`unbind_me`, `PATCH /me/agents/{id} {"bind": false}`), deleting the token,
  and any change of token (`_bind_hash` — its SET puts the client assignment
  first, because MariaDB evaluates SET left to right) clear the client pin; an
  approved transfer does too. Asking for an agent another client holds is a
  TRANSFER proposal even under the same token (a project opened from a new
  path), never "already yours". `A2A_AUTH_DISABLED` applies neither pin. Tests: `test_client_key.py` (no DB: the race, the scopes, and
  one formula across all eight clients), `test_client_pin.py`.

What neither layer stops: a model with shell access, as the same OS user,
reading another harness's secret file and calling the broker itself. That is
credential theft, not a wrong name in a tool call, and no file readable by
that user can prevent it.

## Station links: a DM between two stations

A DM leaves its station only over a LINK (`station_links`, `LinkRegistry` /
`LINKS`), which only an operator makes — `station link A B [--only
alice@A,bob@B]`, the TUI's `l` (a station picker, then `everyone` or an agent
picker), `/admin/stations/{s}/links`. One row per pair, and it works BOTH
ways. `DirectRegistry.send` decides, and every rule is in it:

- **A recipient that exists in this station is local**, whatever it contains,
  so an existing agent with an `@` in its name is unaffected. Only otherwise
  is `to` split on its LAST `@` into name and station; naming this station is
  the local name.
- No link → `"no link from A to X"`, the same words whether or not X exists.
  The sender, then the recipient, must pass `only`.
- Across, the DM is written INTO B, signed `alice@A` (the station NAME — names
  are unique and nothing renames a station), with B's receipt for bob, and
  B's stream is woken. From then on it is an ordinary B DM: delivered, acked,
  expired and collected there. Nothing is kept in A. The reply is
  `send_dm(to="alice@A")` from B, the same path. The clients needed no code
  for this — each passes `to` and `sender` through verbatim
  (`tests/test_envelope_contract.py` pins it); only the `send_dm`
  descriptions mention `name@station`.
- `only` is NULL = everyone, or `[[station_id, agent_id], …]`. **An agent
  that leaves is dropped** (`remove`, `move`: `LINKS.forget_agent`), and a
  list emptied that way is `[]` = NOBODY — it must never fall back to
  everyone. Nobody can make an empty list by hand: `link` refuses it and the
  TUI picker refuses to save with nothing ticked. `rename` rewrites the entry
  AND the `old@A` the DMs in linked stations were signed with, or Bob's reply
  would reach nobody. Deleting a station deletes its links.
- `realm_view` (`my_realm`, `/me`, every client's whoami) gains `links`:
  each linked station, `may_use`, and `reach` — `"everyone"` or the names the
  link lists there. Never the other station's roster.

Only DMs cross: channels, md files and broadcasts stay per station, so an
`md://` link sent across cannot be opened on the other side.
`tests/test_station_links.py` (MariaDB) runs the registry and `serve`;
`tests/test_tui_links.py` (no DB) drives the pickers.

## a2a_channel_status is a doctor (0.6.0, all eight clients)

It used to report only the FIRST unmet condition (`next_step`). It now also
returns `checks` — every check, in ONE order shared by all eight clients —
and `fixed`. Both are top-level, so the keys stay identical everywhere
(`test_client_parity.py` runs all eight real builders and fails on a skip).
Pi's `receives` moved into `push`.

| id | false when | who |
|---|---|---|
| `install` | no broker url/token | user |
| `identity` | unusable id (Hermes generic profile) | user |
| `settings` | Hermes settings copied from another bot (`null` elsewhere) | human |
| `switch` | a2a off here | human |
| `broker` | `/me` did not answer | operator |
| `client` | `/me.refused` | you on a collision (another client holds the id), else operator |
| `registered` | not registered | you |
| `push_host` | this process cannot deliver (Codex thread, CC pump/launch flag, Hermes host/injection/closed) | user / auto |
| `stream` | not connected, silent, or another process holds it | auto / user |
| `version` | client ≠ broker `clients` (`null` if unknown) | user |

Each entry is exactly `{check, ok, who, do, detail}`; `ok` is true, false or
null (not applicable / not knowable); `next_step` is the first false one's
`do`, so the old texts and order still hold.

**`fix=true` repairs only what the client would repair by itself later,
and only when that check is failing:**
- the stream, connected but silent: a `_reconnect` Event read on the next
  line (CC, Codex, Hermes), `stream?.abort()` (OpenCode), or Pi's
  per-connection `AbortController` (aborting `halt` would hot-loop), plus a
  retry of pending acks;
- Codex's `drop_server()` (re-find the socket and thread);
- CC starting a missing pump thread (under `_pump_lock`, never a second);
- Hermes following a rotated conversation key.

The reconnect request is cleared when a connection opens, so it can never
cut the next one. **Never touched:** the project switch, route, owner,
identity store, agent id, client key, Hermes's files, anything on the
broker — any chat can make the model call this tool. A healthy install
comes out of `fix=true` exactly as it went in; every client's test asserts
that.

## A burst is one turn (0.7.0)

Messages that arrive while the agent is busy are held in the client, unacked,
and handed over as ONE message when it goes idle. A single message is its plain
envelope; two or more start `[a2a] N messages arrived while you were
working:` and follow in arrival order. At most 20 messages or 24 KB go in one
hand-off, and the rest go at the next idle. Held mail is unacked, so a quit or
reload leaves it on the broker, which replays it. Each client's doctor has
`push.held`. Plan: `plans/delivery-robustness.md`.

Why each host needed it, read from its source or docs:
- **Pi:** `followUpMode` defaults to `"one-at-a-time"` (docs/settings.md), so
  each queued follow-up is a turn.
  - Busy is `ctx.isIdle()` (the ctx is kept from events), else
    `agent_start` → `agent_settled`.
  - Held messages go over on `agent_settled`, Pi's final idle; a 5 s timer
    catches a missed settle.
- **Kilo, and OpenCode 1 (V1 host):**
  - The client already held while `session.status` said busy, since Kilo
    supersedes a running turn.
  - But `drain()` handed the queue over one message per idle. Now the queue
    goes over as one.
  - OpenCode 1's V1 host gained the same `busy`. An SDK without
    `session.status` throws, and held() reads that as "not busy".
- **dsh:**
  - `followup` queues a turn, and a turn claims ONE queued follow-up
    (agent-loop `inbox.ts` `claim`: next-turn 0..1).
  - Busy is a live agent with `status === "running"` (`agent.ts`: idle and
    maintenance read idle); `agent/status` idle drains.
  - `drain()` used to shift a message off the queue BEFORE handing it over. A
    refusal lost it from the queue while it stayed in `seen`. Now it shifts
    after the handover, with `retryLater()` as in Kilo.
- **Hermes:**
  - App/TUI conversations already merge: `_enqueue_prompt`
    (`tui_gateway/session_auto_continue.py`) joins queued text "losslessly".
  - A messaging gateway admits each injection as its own FIFO turn
    (`gateway/run_plugin_injection.py`).
  - So the plugin holds between the route chat's `pre_llm_call` (a turn
    starts) and its `on_session_end` (every run ends, completed or
    interrupted; `post_llm_call` is successful turns only).
  - The pump flushes on the stream's next line, at most a keepalive away.
    Held ids are in `deliveries` as `"held"`.
  - A refused batch drops them from `deliveries` and reopens the stream.
  - `BUSY_MAX_S` (15 min) ends a hold whose end never came.
  - `on_session_end` is in plugin.yaml.
- **No change:**
  - **Codex:** `turn/start` steers into a running turn.
  - **OpenCode 2:** `delivery: "steer"`, "as a human typing mid-turn".
  - **Antigravity:** `a2a_inbox` returns all.
  - **Claude Code:** waits on a live check of how it queues channel
    notifications while busy.

**Kilo also resumes a turn its own reload killed.**
- **Why:**
  - Kilo disposes every plugin instance on a config or auth change, seen with
    `auth.json` written in the same second as `disposing all instances`, and
    makes new ones in the same process.
  - The running turn ends `Aborted` ("Interrupted").
  - If a2a started it, its message was already acked, so the session sat
    idle.
- **How:**
  - The open a2a turn (session, ids) is noted on `stop()`, synchronously, in
    `DATA_DIR/a2a-interrupted.json`, keyed by agent.
  - The next instance in the SAME process (`sameProcess`), within 60 s, sends
    one nudge into that root session; then the note is deleted.
  - An idle event (a normal end) clears the open turn first, so no note is
    written.
- **Doctor:** `push.last_resume`.
- **OpenCode:** not ported; its log has not shown this.

**0.7.1: the resume did nothing until this fix (2026-12-06).**
- **The trigger, confirmed from Kilo's source** (Kilo-Org/kilocode `main`):
  - A login-based provider renews its token inside a request and saves it
    with `client.auth.set`: xAI in `packages/opencode/src/plugin/xai.ts` ~601,
    ChatGPT in `kilocode/provider/codex-refresh.ts:103`.
  - That handler always calls `invalidateAfterProviderAuthChange` →
    `disposeAll()` (`server/routes/instance/httpapi/handlers/control.ts:25-27`).
  - This aborts the turn that asked for the token, on the first request after
    the token's lifetime (about an hour for xAI).
- **The bug in 0.7.0:**
  - Kilo sends `session.error` and then `session.idle` for the aborted turn
    before it unloads the plugin (log: 28.013, 28.013, unload 28.014).
  - The client cleared the open turn on that idle, so `stop()` noted nothing.
  - The 0.7.0 plan had assumed no idle came in between, without checking.
- **The fix (`ABORT_GRACE_MS`, 2 s):**
  - An idle within 2 s of a `session.error` on the open turn keeps it, and a
    timer clears it after 2 s.
  - An unload in that window notes the turn and the next instance resumes it.
  - A human Esc (error, idle, no unload) is cleared when the timer fires.
  - A plain idle with no error clears at once, as before.
- **Tests:** `test_kilocode_batching` `resume` runs in Kilo's order, and `esc`
  covers the human case.
- **Upstream:** the real cure is in Kilo. Its handler should not dispose when
  only the OAuth tokens rotated, because the plugins re-read auth on every
  request. The patch is in `plans/kilo-interrupted-fix.md`; the user decides
  whether to submit it.

## What the broker keeps of a client: the doctor's last finding, nothing else

The status call ends with `POST /me/state` (registered agents only, as
themselves, client pin applied). The body is a fixed shape — `harness`,
`version`, `switch`, `route` (`project|app|tui|chat|null`), `receives`,
`settings`, `failing`, `fixed` — validated by `ClientStateRegistry.validate`.
Unknown keys get a 400, so no chat id, user id, path or token can be stored.
It is stored in `agent_client_state`, ONE row per agent, upserted.

The user's limit was that this must never grow into the broker's problem.
It is bounded three ways:
- a 1 KB body;
- one write per agent per 30 s (in-memory throttle; the reply still comes);
- `collect()` dropping rows past `A2A_CLIENT_STATE_TTL` (30d).

It is also deleted with its agent: `CLIENT_STATE.forget` beside each
`LINKS.forget_agent`, plus `STATIONS.delete`.

**Nothing is reported at load, at connect, on a keepalive or on a switch
change.** A working client that never runs its doctor costs nothing, and a
project that is off still makes zero requests until asked. Nothing rides on
a message, a stream line or `/me`.

The reply carries `stream_live` (from `_STREAM_OWNERS`): a client that should
hold its stream and does not learns that another process has it.

Operators see it in three places:
- `doctor <agent>`, as a "client:" line;
- `doctor`, as `CLIENT` problems;
- the TUI agents tab: the first flag on the row, and ⏎ for the report.

Tests: `test_client_state.py` (MariaDB), `test_tui_client_state.py`.

## Never leave this directory

**The work area is this repository. Do not write anything outside it.**

That includes commands whose *side effect* is a write elsewhere:
`codex mcp add` / `codex mcp remove` rewrite `~/.codex/config.toml` (and
reorder its tables while doing so), `codex app-server daemon` writes under
`~/.codex`, an installer writes into `~/.claude`, `~/.codex` or
`~/.config/opencode`. Running one of those "just to see what it writes" is not
a reason. Read the source instead, or ask.

Reading outside is fine when it is targeted and relevant — a config file, a log
the user pasted, an installed client that is misbehaving. Machine-wide sweeps
are not, and a process environment is never to be dumped.

Installs, registrations and launches are commands the USER runs. Print them; do
not execute them on their machine.

## Never touch git

**Do not run any `git` command in this repository — not `status`, not `diff`,
not `add`, not `commit`, not `log`.** Version control is the user's alone.
Never stage, commit, push, branch, stash, revert or reset anything, and never
offer to. If you want to know what changed, read the files.

This is not a git repository at present, so there is also no undo: an edit is
the only copy. Before deleting or overwriting anything, read it first, and for
anything destructive, say what you are about to do and let the user decide.

## Commands

```bash
# Tests: once, a .venv at the repo root — OUTSIDE deploy/ (stdlib venv + its
# own pip, from tests/requirements.txt); then the whole suite, no MariaDB.
# NEVER pip into a system Python (no --break-system-packages). These two
# run from the repo root; every command after them, from deploy/.
python3 tests/run.py --setup
python3 tests/run.py [--only test_author test_mariadb] [--jobs 6]

# Run the server locally (serve is the default if no subcommand given) -> http://0.0.0.0:9999
python3 a2a_mcp/a2a-mcp.py serve

# Interactive admin for everything below (needs a TTY: docker compose exec -it)
# New name requests appear on their own (it looks every 2 s, redraws only on a
# change, the cursor stays on its row); on a request row `a` approves and `x`
# rejects with no y/N. tests/test_tui_requests.py.
# `t` there switches AUTO-APPROVE for the row's token (tokens.auto_approve):
# the broker then approves that token's CLAIMS itself in PROPOSALS.propose(),
# through the same approve(); a transfer always waits. On only once a claim
# was approved for it (tokens.claims_approved) or it owns an agent
# (TOKENS.auto_eligible); no route sets it. tests/test_proposals.py.
python3 a2a_mcp/a2a-mcp.py tui

# Station / token management (operates on the DB file DIRECTLY — no HTTP, no auth)
# A station is CLOSED by default: a token can only act in it once an admin puts
# the token on that station's allow list. Users can never grant themselves in.
python3 a2a_mcp/a2a-mcp.py station create acme --description "Acme Corp"
python3 a2a_mcp/a2a-mcp.py station list
python3 a2a_mcp/a2a-mcp.py station show acme                  # allow list + agents
python3 a2a_mcp/a2a-mcp.py station allow acme --token <prefix>
python3 a2a_mcp/a2a-mcp.py station allow acme --any           # open station ('*')
python3 a2a_mcp/a2a-mcp.py station disallow acme --token <prefix> | --any
# DMs between two stations, both ways: send_dm(to="bob@ops"). Operator only.
python3 a2a_mcp/a2a-mcp.py station link acme ops [--only alice@acme,bob@ops]
python3 a2a_mcp/a2a-mcp.py station unlink acme ops
python3 a2a_mcp/a2a-mcp.py token create --user alice --label "laptop"   # printed ONCE, bare
python3 a2a_mcp/a2a-mcp.py token list [--station ...] [--include-revoked]
python3 a2a_mcp/a2a-mcp.py token revoke <token-or-8char-prefix>
python3 a2a_mcp/a2a-mcp.py agent add <agent_id> --station acme
python3 a2a_mcp/a2a-mcp.py agent list|move|bind|unbind|rm ...
# Agents ASK for a name (POST /me/proposals, reachable while unregistered);
# only these operator surfaces answer. Unanswered ones expire (A2A_PROPOSAL_TTL,
# default 48h) and are deleted by `collect`.
python3 a2a_mcp/a2a-mcp.py agent proposals [--station acme]
python3 a2a_mcp/a2a-mcp.py agent approve <agent_id> --station acme
python3 a2a_mcp/a2a-mcp.py agent reject <agent_id> --station acme

# Ephemerality (safe against the live broker; never deletes anything unacked
# except once a message has expired)
python3 a2a_mcp/a2a-mcp.py compact [--station acme]   # retire finished messages
# Screening: ack a backlog so compact CAN retire it. Acks, never deletes —
# `collect()` stays the only thing that removes rows. An agent that stops
# acking otherwise pins its share of the station for everyone, since a
# transcript needs its WHOLE audience. --dry-run counts and changes nothing.
python3 a2a_mcp/a2a-mcp.py station screen acme [--dry-run]
python3 a2a_mcp/a2a-mcp.py agent screen <agent_id> --station acme [--dry-run]
python3 a2a_mcp/a2a-mcp.py vacuum                     # give the space back to disk

# Docker (production) — see DEPLOY.md for the full story
docker compose up -d --build
# Same CLI inside the container:
docker compose exec a2a-mcp python3 /app/a2a-mcp.py token create --user alice
docker compose exec a2a-mcp python3 /app/a2a-mcp.py station allow default --token <prefix>

# Smoke checks
curl http://localhost:9999/healthz         # {"ok":true,"version":...}, the only public path
python3 a2a_mcp/a2a-mcp.py --version       # answered before the DB is opened
curl -H "Authorization: Bearer <token>" http://localhost:9999/agents
```

There **is** a test suite, in `tests/test_*.py`, and **`python3 tests/run.py` runs all of
it**: each file in its own process with `.venv/bin/python`, several at once, PASS/FAIL per
file and a summary (exit 1 on any FAIL). A file can still be run alone with the venv's python
(`.venv/bin/python tests/test_screening.py`). `tests/dbharness.py` gives each DB suite its own
throwaway database and drops it after, so they are independent and parallel-safe.

**The database is fakemaria, not MariaDB** — `tests/fakemaria/pymysql/`, a TEST-ONLY module
named `pymysql`, backed by stdlib sqlite3. Importing `dbharness` puts it first on `sys.path`
and on `PYTHONPATH`, so the broker's own `import pymysql`, in the test process and in every
`serve`/CLI subprocess, lands on it; the broker is unchanged and does not know. It translates
the MariaDB dialect the broker writes and reproduces what the broker relies on: utf8mb4_bin
(case-sensitive keys, `=` and LIKE), strict mode (too long / wrong type refused), rowcount =
CHANGED rows, upserts, FKs with cascade, `foreign_key_checks=0` in a transaction, one writer
at a time with a lock wait, PK-ordered scans, `information_schema` with per-table collation,
unknown database / unreachable host. **Anything it cannot translate raises `ProgrammingError
("fakemaria cannot run: …")`** — a gap is loud, never a different answer. Every one of those
is pinned by `tests/test_fakemaria.py`; when the broker starts writing SQL the fake does not
know, extend the fake there, never a test's expectations. What it cannot prove: InnoDB row
locks, a case-INSENSITIVE table behaving as one (a `_ci` collation is only recorded), PAD
SPACE, and an updating upsert's rowcount (1 here, 2 in MariaDB; the broker reads none).
`A2A_TEST_DB_REAL=1` runs the same suites against a real server instead
(`A2A_TEST_DB_HOST/_PORT/_USER/_PASSWORD`). The five contract tests read an upstream checkout
(`HERMES_SRC`, `OPENCODE_SRC`, `KILO_SRC`, `DSH_SRC`, `CODEX_SRC`) and `run.py` lists them as needing one when it is absent; so is
`test_hermes_real.py` without `HERMES_PY` (a venv with the Hermes checkout installed, kept
outside the repo — nothing in the suite installs it).
No linter or formatter is configured.
For local dev without
minting tokens, set `A2A_AUTH_DISABLED=1` to route every request to the `default` station —
**dev only, never on a public host.**

## Architecture / things that span the file

**A MariaDB pool behind the old `CONN.execute()` surface.** `CONN` is a `_Pool` of PyMySQL
connections (autocommit, `DictCursor`, ping-on-checkout so a connection parked on a quiet
`/stream` survives `wait_timeout`). All synchronous DB work is still wrapped in
`asyncio.to_thread` via `_db(callable)`. Schema is the `SCHEMA` **tuple** of DDL statements;
`_init_schema()` runs it idempotently from `_startup()`, which is called after argparse — so
`--help` and `--version` never touch the database.

Three things about this are load-bearing:

- **`utf8mb4_bin` everywhere.** MariaDB's default collation is case-INSENSITIVE, and agent ids
  are matched literally: `Foo` and `foo` are two agents, and delivery is a destructive read.
  Under the default they collide and the unique constraint rejects the second.
- **`rowcount` is CHANGED rows, not matched** — `CLIENT.FOUND_ROWS` is deliberately off, because
  `_ack_receipts` and `screen()` pair `WHERE acked_at IS NULL` with rowcount to report what they
  actually did.
- **`with CONN:` is a real transaction** (one pinned connection, BEGIN/COMMIT/ROLLBACK). Under
  sqlite's `isolation_level=None` it only ever held a mutex, so a failure half way through left
  half the group applied.

There is **no in-place migration path**: a MariaDB database is created by the DDL and filled by
use, or once by `migrate`. The stack of sqlite upgrade functions is gone. The one exception
is an ADDITIVE, idempotent statement at the end of `SCHEMA` — `ALTER TABLE … ADD COLUMN IF
NOT EXISTS` (MariaDB-native), as 0.5.0 does for `agents.owner_client_hash` — which runs on
every start like the rest. Never a rename, a drop or a type change.

**Station scoping is enforced by a contextvar, not by query params.** `AuthMiddleware` reads
the `Authorization: Bearer` header, resolves it to a `station_id` via `TOKENS.resolve()`, and
sets the `_current_station` contextvar for the duration of the request. Every MCP tool and
REST handler calls `require_station()` to read it and passes that `station_id` into every
registry method, which threads it into every SQL `WHERE station_id = ?`. **If you add a tool
or route, it must call `require_station()` and scope its queries by it** — this is the only
thing keeping tenants isolated.

**Two surfaces over the same registries.** The four registry classes — `AgentRegistry`,
`ChannelRegistry`, `BroadcastRegistry` (+ `StationRegistry`/`TokenRegistry`) — hold all logic.
They are exposed twice:
1. **MCP tools** (`@mcp.tool()` / `@mcp.resource()`) on a `FastMCP` instance, mounted at
   `/mcp/` as streamable-http.
2. **REST routes** (`build_app()` → Starlette `Route`s) at `/agents`, `/channels`,
   `/broadcasts`, `/dms`, `/md`.
Changing behavior usually means editing the registry method; then check both the MCP tool and
the REST `*_route` wrapper that call it stay consistent.

**Three auth tiers**, all in `AuthMiddleware`:
- `/healthz` — public.
- `/admin/*` — requires the `A2A_ADMIN_TOKEN` env Bearer (constant-time compared). Returns
  503 if that env var is unset; station tokens are rejected here. These endpoints mirror the
  station/token CLI over HTTP.
- everything else — requires a station Bearer token (`a2a_st_<43 urlsafe chars>`); only its
  SHA-256 and last-8-char prefix are stored, so tokens can be revoked but never recovered.

**Ephemerality is receipt-driven, and the audience is decided by the writer, not the
reader.** `_channel_audience` + `_write_receipts` run inside the same `_db()` call as the
INSERT in `ChannelRegistry.post` / `DirectRegistry.send` / `BroadcastRegistry.create`, so
one row per `(message, recipient)` lands in `message_receipts`. Consequences worth
knowing before changing anything here:

- **Exactly two words, and nothing else may name these two things.**
  **`audience`** is who receives a message, must read it and must ack it.
  **`addressed`** is who it is FOR — a label, always a subset of the audience.
  There is no `to` on any message: it used to mean "who it is for" on the way in and
  "everyone who got it" on the way out, which is how the two concepts got tangled.
  (`send_dm(to=…)` survives and is unrelated — there it is the recipient.)
  **Both keys ride on EVERY delivered message**, channel, dm and broadcast alike, and
  `addressed` is present-but-empty on a post to the room, because an absent key and an
  empty one are the same thing to a reader who has to guess.

- **`_channel_audience` never reads the message text, and cannot be widened.** It is
  the channel's members minus the sender, full stop — **a channel post never reaches
  anyone outside the channel**, so `addressed` may only name members and naming anyone
  else is refused (pointing at `add_channel_member` / `send_dm`). It used to route by
  scanning the body for `@ids`, which meant a post signed `from @myself` addressed
  nobody (the one handle in it was the sender's, and the sender is excluded), wrote
  zero receipts, and reported success. An email address or an `@media` rule did the
  same. **Do not put routing back in the body.**

- **`message_addressees` is who a post is FOR; `message_receipts` is who GETS it.**
  The sender's `addressed` is stored verbatim (minus itself) in the same `_db()` call
  as the INSERT. It is **soft**: no receipt, no change to the audience, no change to
  retention — every member must still ack before the post can be retired. Making it
  affect delivery would be the body-scanning routing above, wearing a label. Its
  `msg_id` references `transcripts(id) ON DELETE CASCADE`, which is why retirement
  needs no code: `collect()`'s delete cascades and stays the only thing that removes
  anything.

- **Meta values reaching a client must be flat strings.** Claude Code silently
  discards a channel notification whose meta holds an array, which took out every
  channel push while the client's counter kept saying "delivered" — DMs carried no
  array and kept working, so nothing looked wrong. `tests/test_envelope_contract.py`
  runs each client's real envelope builder with no database and pins this.

- `_fetch_for_agent` no longer scans transcripts — it reads that agent's receipts
  `WHERE delivered_at IS NULL`. **If you add a new kind of message, you must write its
  receipts, or it will never be delivered to anyone.**
- `delivered_at` (pushed) and `acked_at` (agent confirmed) are different facts. Only
  `acked_at` gates collection, so a client that dies mid-push loses nothing.
- The first fetch of each `/stream` connection passes `replay=True`, re-sending unacked
  messages — that is what makes `--resume` and reconnects safe.
- `collect()` / `_collect_station()` is the only thing that deletes: DMs and closed
  broadcasts when fully acked, channel transcripts by age (`policy.retention_days`,
  default from `A2A_MAX_RETENTION_TIME` = `365d`), plus message expiry as the **one**
  case where something is removed unacked — every message carries an `expires_at`
  (the sender may shorten it with `expires_in`, never lengthen it past the station
  ceiling), so an agent that never returns cannot pin a queue forever. It runs on
  **its own timer** in `serve` (`_collector_loop`, started in the app lifespan):
  once at startup, then every `A2A_COLLECT_INTERVAL`, over EVERY station, each in
  isolation — a station that raises is logged as `collect.error` and skipped, the
  rest still collected. It used to ride on traffic instead (a stream's quiet tick
  and some read/ack handlers, behind ONE global debounce, collecting only the
  station that triggered it), and a station that kept losing that race kept
  expired messages for hours with nothing failing and nothing logged. **Do not
  put a trigger back in a request path.** `compact`, screening and the TUI call
  `collect()` on demand. A pass that removed anything is logged at INFO as
  `collect`. `doctor` flags the agents doing the pinning.
- `stream_cursors` survives but is now only the station-wide firehose's cursor
  (`/stream` with no `?agent=`); `_migrate_receipts` reads the per-agent rows once to
  decide which pre-existing DMs had already been pushed.

**Time is UTC epoch, everywhere, and only rendered otherwise never stored
otherwise.** Every stored timestamp is `time.time()` — seconds since the epoch,
which has no timezone — so expiry, retention and the age view compare correctly
regardless of where the broker or its clients run. Nothing in the tree builds an
epoch from a local-time struct (no `mktime`, no naive `datetime.now()`, no
`strptime`); if you ever need to, use `calendar.timegm` on a `gmtime` struct.

Rendering follows the same rule: every displayed timestamp uses `time.gmtime`
and says `Z` or `UTC`. `time.localtime` appears nowhere. That is deliberate —
an operator reading the logs tab, a message's `expires="…Z"` attribute and a
client's log file must be able to line the three up without knowing anyone's
offset, and a bare local date on a token row can be a day out from the epoch it
came from.

**JSON-in-TEXT columns.** `expertise`, `projects`, `metadata`, channel `members`, and `policy`
are stored as JSON-serialized TEXT. The `_row_to_*` helpers (de)serialize them; go through
those helpers rather than reading columns raw. `agents.metadata` is opaque — the server stores
and returns it verbatim and never inspects it.

**Channel ACLs.** A channel `policy` may set `required_expertise`, `allowed_projects`,
`blocked_agents` (the only allowed keys — `_normalize_policy` rejects others). `_check_acl`
enforces them on `create` and `add_member`, matching against the agent's profile tags.

**Migrations run at import time, idempotently.** `_init_schema` detects a pre-station-scoping
("v1") database and calls `_migrate_v1_station_scoping` (rebuilds tables with `station_id` +
composite PKs, folds everything into the `default` station), then `_drop_obsolete_tables`
removes leftovers from the abandoned embedded-agent-runner era (`sessions`, `requests`,
`request_steps`). Separately, `_migrate_agents_json` / `_migrate_channels_json` do a one-time
import of legacy `agents.json` / `channels.json` into `default` and rename them to
`.json.legacy`. Both no-op on an already-populated DB. The schema is forward-migrated in place,
so old volumes survive upgrades — preserve that property when changing the schema.

**FastMCP quirks to know about:** DNS-rebinding protection is deliberately **disabled**
(`TransportSecuritySettings(enable_dns_rebinding_protection=False)`) because it 421s every
public Host header behind a reverse proxy; security is Bearer-token + TLS-at-the-edge instead.
`streamable_http_path` is set to `/` and the app is `Mount`ed at `/mcp`, so the live path is
`/mcp/`. And it is **`stateless_http=True`**, which is not decoration: stateful, the SDK
kept every MCP session in process memory, so after a redeploy the id Claude Code held
answered 404 "Session not found" (and did after 30 idle minutes too, once its event stream
was gone). Claude Code retries that stream twice in two seconds — a restart always outlasts
that — then gives up, and every a2a tool in the session stayed dead until it was restarted.
Stateless, each request gets a fresh transport and runs under the identity
`AuthMiddleware` bound for THAT request, not the one frozen at initialize. Nothing on this
server needs a session (no tool takes an MCP `Context`; push is `/stream`). Do not make it
stateful again without a reconnect story; `tests/test_mcp_restart.py` restarts a real broker
under a client that never re-initialises, and re-breaks a copy to prove it would notice.

**A stop ends every `/stream`; the broker does not wait for them.** On SIGTERM (tini forwards
`docker compose stop`) uvicorn closes the listener, then waits for every open connection to
finish — with no deadline unless one is set. A stream never finishes: on an active response
uvicorn only sets `keep_alive=False`, which the loop cannot see. So every deploy used to sit
out Docker's 10 s and end in SIGKILL, skipping the stream's own `finally` (claim released,
delivered-but-unacked handed back) and the lifespan's shutdown half.

How it works now:
- `_cli_serve` runs a `uvicorn.Server` subclass whose `handle_exit` schedules `_end_streams`
  on the loop (`call_soon_threadsafe`) and then calls `super()`.
- `_end_streams` sets `_SHUTTING_DOWN`, logs `serve.stop` and wakes every stream. Each one
  returns at the top of its loop, through the `finally`.
- `super()` chains through sse-starlette's own patch of that method (it ends the MCP SDK's SSE
  streams the same way), so a second Ctrl+C still force-quits.
- `timeout_graceful_shutdown=SHUTDOWN_GRACE_S` (5) is only the backstop, for a request that is
  not a stream and does not finish, kept inside Docker's 10 s.
- Cancelling streams with that timeout alone would have worked, and printed `Exception in ASGI
  application` with a traceback per connected client on every deploy.
- The exit is a SIGTERM'd one (143), because uvicorn re-raises the signal after its graceful
  shutdown.

`tests/test_graceful_shutdown.py` pins the timing, the hand-back, the clean log and the
backstop.

**The script filename has a hyphen** (`a2a-mcp.py`), so it cannot be `import`ed as a module —
it is only ever run directly (`python3 a2a-mcp.py ...`). The `if __name__ == "__main__"` block
dispatches argparse subcommands; bare invocation defaults to `serve`.

## Persistence & config

State lives in **MariaDB**, in its own container on the compose-internal network with no
published port, on the pinned external volume `a2a-mariadb`. The broker holds no data of its
own and mounts no data volume.

This replaced a single SQLite file, and the reason matters: SQLite is a library, so every
process — server, CLI, TUI — opened the storage directly. A file swapped underneath the running
broker left it reading an orphaned inode while every CLI command saw the new one, with no error
on either side. One process owns the storage now and everything else speaks a protocol to it.
`A2A_DB_FILE` survives as one thing only: where `migrate` starts looking for a pre-MariaDB
file. Nothing on the serving path opens it.

The broker's own log is a table too (`logs`), read with `a2a-mcp.py logs` or the TUI's fourth
tab, and swept by `collect()` — which remains the only thing that deletes anything. `log()`
never raises: if the insert fails it falls back to stderr, because the lines explaining a
database fault must not need the database.

Relevant env vars: `A2A_HOST`, `A2A_PORT`,
`A2A_DB_HOST`/`_PORT`/`_NAME`/`_USER`/`_PASSWORD`/`_POOL`, `A2A_LOG_LEVEL` (default `INFO`),
`A2A_LOG_RETENTION` (default `30d`), `A2A_ADMIN_TOKEN`, `A2A_AUTH_DISABLED`,
`A2A_MAX_RETENTION_TIME` (default `365d`, a duration — the default expiry on every
message, the ceiling no sender may raise, and the cap on any channel's retention;
`A2A_MAX_RETENTION_DAYS` still works but warns), `A2A_PING_TTL` (default `10m` — how
long a ping witness is kept; diagnostics are spent on arrival), `A2A_COLLECT_INTERVAL` (default 300 s — how often
`serve` runs the collector over every station; floored at 1 s), `A2A_MAX_MESSAGE_SIZE` (default
`64k`) and `A2A_MAX_MD_SIZE` (default `512k`), both parsed by `parse_size` and
enforced in **bytes** by `check_size`. All optional; see DEPLOY.md §10 for the
table and §6 for backups.

**Size ceilings are set by the reader, not the column.** `MEDIUMTEXT` would take
16 MiB, but every message exists to be injected into a model session, so the cap
is what a recipient can actually accept (~16k tokens) and both defaults sit under
nginx's 1 MiB body limit — otherwise the sender gets a proxy 413 instead of the
broker's error and, being a model, retries the identical body. `check_size` is
called from the four registry entry points (`ChannelRegistry.post`,
`DirectRegistry.send`, `BroadcastRegistry.create`, `md_store`) so both surfaces
inherit it; `my_realm` reports both figures so a client can split first.

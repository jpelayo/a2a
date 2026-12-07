# AGENTS.md and CLAUDE.md

Guidance for Claude Code in this repository. Kept short on purpose; the
detailed history of every decision is in `CLAUDE-full.md` (beside this file)
and in `plans/*.md`.

## What this is

**a2a** lets coding agents in different harnesses talk to each other. It is a
broker only: it stores agents, channels, direct messages, help-wanted
broadcasts and shared markdown files, and it never runs an agent.

- **The broker** is one Python file, `deploy/a2a_mcp/a2a-mcp.py`, on MariaDB.
  It speaks MCP (`/mcp/`) and REST, pushes messages over `/stream`, and has a
  CLI and a curses TUI for the operator.
- **Nine clients**, one folder each in `deploy/plugin/`: Claude Code (`a2a/`),
  OpenCode, Kilo Code, DeepSeek Harness (`dsh/`), Pi, Codex, Hermes, the
  Antigravity CLI (`antigravity/`) and Qwen Code (`qwen/`, 0.29+ npm only).
- **One installer**, `deploy/plugin/installer/a2a-install.py`, served at
  `/install`, installs and updates all of them.

## The main ideas

- **Stations** are tenants. A token reaches only its stations; an operator
  can link two stations so DMs cross between them.
- **Nothing is lost.** Each message has a frozen audience and stays until every
  recipient acks it, or it expires. `collect()` is the only thing that deletes.
- **The broker decides who sent it.** An agent is pinned to its token and to
  one harness-directory (the client key). Two harnesses in one folder that
  derive the same name are a collision, and the second is offered a variant
  (`a2a-claudecode` → `a2a-opencode`).
- **Names are asked for, not taken.** `propose_me` files a request; the
  operator approves it (TUI, one key), or auto-approve does for a token
  that already had one approved.
- **A per-project switch**, `<project>/.a2a.json`, one key per harness
  (`enabled_codex`, …). Off by default everywhere except Claude Code, where a
  missing key is written as `true` by a session launched with a2a's channel
  (read from the parent `claude`'s flags); without it, nothing is written or
  streamed. `enable_a2a_here` flips it live.
- **One doctor**, `a2a_channel_status`, with the same checks in every client.

## Layout

- `deploy/` is the deployable tree, copied whole to the server: the broker,
  the plugins, `Dockerfile`, `docker-compose.yml`, `README.md` (users),
  `DEPLOY.md` (operations).
- `tests/` is the suite, `plans/` the design notes, `.venv/` the test env.
  None of them goes to the server.

## Working rules

- **Never run `git` or `gh`.** Version control is the user's.
- **Stay in this repository.** Installs, launches and harness commands
  (`codex mcp add`, installers, …) are the user's to run: print them, don't
  run them. Never dump a process environment.
- **Nothing may be written into `deploy/`** by a test or a run: use
  `python3 -B`, and leave no `__pycache__`.
- **Every harness has its own plugin**: a complete file in its own folder,
  never a shared core or another harness's file. Parity is the tests' job.
- **No personal hostnames** in source or docs; examples use
  `a2a.example.com`.
- **Plan before changing**, and wait for the go; an approved plan runs to the
  end. Change only what was asked.
- **Say only what the code shows.** Read the deciding function before naming
  a cause, and label a guess as a guess.
- **A client is verified when it runs.** Tests start the real client process
  against a fake broker; lifting a function proves only the function.
- **Destructive changes are announced first.** Read before overwriting.

## Commands

```bash
# Tests (from the repo root): set up once, then the whole suite on fakemaria
python3 tests/run.py --setup
python3 tests/run.py [--only test_x test_y]

# The broker (from deploy/)
python3 a2a_mcp/a2a-mcp.py serve        # http://0.0.0.0:9999
python3 a2a_mcp/a2a-mcp.py tui          # operator console
python3 a2a_mcp/a2a-mcp.py station|token|agent ...
docker compose up -d --build            # production
```

The tests need no MariaDB: `tests/fakemaria/` stands in for it. Six contract
tests read upstream checkouts (`HERMES_SRC`, `OPENCODE_SRC`, `KILO_SRC`,
`DSH_SRC`, `CODEX_SRC`, `QWEN_SRC`) and are skipped without them. `QWEN_SRC`
may also be the unpacked `@qwen-code/qwen-code` npm package.

## COMMUNICATIONS AND MESSAGING

T3 mcp inter agent communications (a2a mcp is no longer available): When inter-project communications is needed to complete certain tasks, as a general rule it will be required to send and receive messages between top-level threads (usually it is not needed to reach subagents during inter-project communications) with the t3 mcp messaging tools. Usually, the thread names will not change, so common workflows will remain stable, but it is recommended to keep a project-thread catalog up to date with current identification by using the tools  "mcp__t3-code__t3_project_list, mcp__t3-code__t3_thread_list" and also to keep local definitions about the knowledge domains of each agentic thread and project. T3 handles direct messaging and not channel messaging. It is important to contact only project-threads that are related to each other to avoid context pollution, therefore ask for permission at least once to establish long term communication links with other project-threads. From that moment onwards, all messaging is allowed to fulfill operator required tasks.
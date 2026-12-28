# Architecture

`viz` separates multi-agent coordination from any specific editor or frontend.
The daemon (`vizd`) owns all durable state and child processes, while clients
(`viz` CLI, MCP proxies, or future UIs) talk to it over newline-delimited
JSON-RPC 2.0.

```text
CLI / MCP proxy / custom client
               |
        JSON-RPC 2.0 IPC
   (Unix 0600 socket / Windows named pipe)
               |
             vizd
               |
   +-----------+-----------+-----------+
   |           |           |           |
SQLite WAL   Process     Worktree    Claims &
event log    registry    manager     capsules
               |
   Runtime adapters (codex, claude, gemini, stdio)
```

## 1. Control API & IPC

`vizd` exposes JSON-RPC 2.0 over a per-data-dir local socket (`0600` Unix
domain socket under `/tmp/viz-<hash>.sock` on Linux/macOS, or a named pipe on
Windows) and also supports a stdio JSON-RPC mode for supervised integrations.

An exclusive OS lockfile (`daemon.lock`) prevents duplicate daemon instances
for the same data directory. Only after acquiring the lock and binding the
socket does `vizd` atomically publish `daemon.json` via write-and-rename.
Inbound connections and queued requests are bounded (`MAX_CONNECTIONS = 64`,
bounded request queue, 4 MiB line limit).

Core RPC methods (canonical schema in `protocol/schema/v1.json`):

- `health`, `daemon.shutdown`
- `project.open`, `graph.get`
- `agent.spawn`, `agent.send`, `agent.stop`
- `capsule.preview`, `capsule.get`
- `claim.list`, `relay.sync`
- `merge.list`, `merge.accept`, `merge.discard`
- `mcp.status`, `mcp.claim`, `mcp.post`

## 2. Single-Writer State Machine

Every state transition runs inside a SQLite `BEGIN IMMEDIATE` transaction in
`viz-core/src/db/mod.rs`. Write transactions enforce:

- explicit compare-and-swap agent status transitions;
- atomic node-cap enforcement, hex coordinate placement, and label assignment;
- overlapping write-claim checks before spawning or claiming paths;
- monotonic per-project `relay_events` sequence numbers for cursor replay.

## 3. Process Supervision & Adapters

Each agent turn runs through a runtime adapter (`codex`, `claude-code`,
`gemini`, or generic `stdio`). On Windows, npm `.cmd`/`.ps1` shims are parsed
directly to the underlying Node entry script and launched via `node` rather
than `cmd.exe`.

Child process trees are supervised directly by `ProcessRegistry`:

- On Windows, each turn runs inside a kill-on-close Job Object.
- On Linux, `pre_exec` configures `PR_SET_PDEATHSIG(SIGTERM)` and checks for
  parent reparenting races.
- On Unix, turns run in their own process group (`setpgid(0, 0)`) and
  cancellation sends `SIGTERM` followed by `SIGKILL` escalation (5-second
  watchdog grace window, 1-second grace window during `daemon.shutdown`).
- Pipe I/O drains stderr and writes stdin on dedicated threads before reading
  stdout so large prompts or chatty stderr cannot deadlock the turn.

## 4. Worktree Isolation & Claims

Writable child agents receive an isolated git branch and worktree created from
a clean snapshot commit (capturing dirty tracked/untracked state via a private
index without touching the user's working tree). Read-only children share the
project root safely.

Claims are advisory soft leases normalized across `/` and `\` separators,
redundant slashes, and `..` segments, checked for both literal containment and
`globset` pattern overlap. Claims warn and prevent duplicate effort early;
worktrees remain the hard boundary on disk.

## 5. Scoped MCP Coordination

Each running turn is assigned a fresh UUID bearer token (`VIZ_TURN_TOKEN`),
revoked when the turn exits. The child runtime receives an MCP server pointing
at `vizd mcp`, exposing `viz_status`, `viz_claim`, and `viz_post` without
granting direct SQLite access.

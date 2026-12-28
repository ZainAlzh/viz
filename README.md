# viz

A headless Rust control plane for supervising concurrent coding agents (`Claude Code`, `Codex`, `Gemini`, or generic stdio runtimes) across isolated git worktrees, file-claim leases, and a shared SQLite state machine. Companion to [`local-code-grounding`](https://github.com/ZainAlzh/local-code-grounding) in my local multi-agent stack ([github.com/ZainAlzh](https://github.com/ZainAlzh)).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/control-plane-dark.png">
  <source media="(prefers-color-scheme: light)" srcset="assets/control-plane-light.png">
  <img alt="viz headless multi-agent control plane architecture showing CLI, per-turn MCP proxy, JSON-RPC 2.0 socket bus, SQLite WAL daemon, and four supervised subsystems" src="assets/control-plane-dark.png">
</picture>

## Why I built this

When you run several coding agents against the same repository at once, three things go wrong immediately: two agents edit the same files and trample each other, a crashed agent leaves orphaned child processes mutating disk after you think it stopped, and every new agent starts cold without knowing what neighboring agents already decided or changed.

`viz` separates coordination from the editor UI. A single local daemon (`vizd`) owns all persisted state in SQLite WAL mode, supervises every runtime child process tree directly, creates per-agent git worktrees from a clean snapshot commit, enforces overlapping write-claim leases, and exposes live coordination tools (`viz_status`, `viz_claim`, `viz_post`) back to each running agent over MCP with per-turn bearer tokens.

## Workspace layout

- **`crates/viz-core`:** Single-writer SQLite WAL state machine with guarded compare-and-swap transitions, OS process supervision (Windows kill-on-close Job Objects, Linux `PR_SET_PDEATHSIG` + Unix process-group SIGTERM/SIGKILL escalation), runtime adapters (`claude`, `codex`, `gemini`, `stdio`), lexical path-claim normalization and glob overlap checks, isolated git worktree creation and merge-lane handling, optional OpenAI-compatible background context-capsule distillation, and a deterministic fake agent (`viz-fake-agent`) for integration tests.
- **`crates/vizd`:** Resident local-socket JSON-RPC 2.0 daemon (Windows named pipes, `0600` Unix domain sockets on Linux and macOS) with exclusive OS lockfile ownership (`daemon.lock`), atomic `daemon.json` publication, bounded request queues and connection limits, debounced push notifications, and the `vizd mcp` per-agent MCP stdio proxy.
- **`crates/viz-cli`:** Terminal client (`viz`) that auto-starts `vizd` when needed and exposes `open`, `status`, `agents`, `spawn`, `send`, `stop`, `claims`, and `doctor`.
- **`protocol/`:** JSON Schema (`protocol/schema/v1.json`) and golden wire samples checked against `viz-core::models` in CI (see [`protocol/README.md`](protocol/README.md)).
- **`docs/`:** Control-plane design notes ([`docs/architecture.md`](docs/architecture.md), [`docs/context-protocol.md`](docs/context-protocol.md), and [`docs/decisions/0002-live-context-is-data.md`](docs/decisions/0002-live-context-is-data.md)).

## Design choices worth noting

- **Single writer, explicit transitions:** Every state mutation runs through `BEGIN IMMEDIATE` SQLite transactions (`db/mod.rs`). Node cap enforcement, coordinate/label assignment, and write-claim overlap checks execute inside the same transaction so concurrent `agent.spawn` RPCs cannot double-book paths or collide on coordinates.
- **Process truth over status flags:** Stopping an agent or shutting down `vizd` kills the real process group, not just a database row. Pipe I/O in `exec/turn.rs` starts stderr draining and prompt writing on dedicated threads before blocking on stdout so large prompts and noisy children cannot deadlock. On Windows, npm `.cmd`/`.ps1` shims are resolved directly to `node.exe <script>` to avoid `cmd.exe` argument injection.
- **Conservative path claims:** Claim patterns normalize Windows/Unix separators, leading slashes, redundant slashes, and `..` segments before checking literal prefix containment and `globset` matching. A false conflict costs a retry; a missed conflict loses work.
- **Scoped MCP auth:** Each turn gets a fresh UUID bearer token injected into the child's environment (`VIZ_TURN_TOKEN`) and revoked when the turn deregisters. Agents call `viz_status`, `viz_claim`, and `viz_post` over stdio MCP without direct database access.
- **Zero `.unwrap()` in production code:** All non-test error paths return typed `anyhow::Result` values, and mutex poisoning recovers cleanly instead of panicking the daemon.

## Quickstart

Build the workspace (requires Rust 1.89+):

```sh
cargo build --workspace
```

Initialize a project map, spawn an isolated agent with a write claim, and inspect status:

```sh
# Open a git repository (auto-starts vizd in the background)
cargo run -p viz-cli -- open /path/to/your/repo

# Spawn an agent in its own git worktree claiming src/auth/**
cargo run -p viz-cli -- spawn \
  --path /path/to/your/repo \
  --task "Harden session token rotation" \
  --runtime codex \
  --claim "src/auth/**"

# Inspect agents, claims, and relay sequence
cargo run -p viz-cli -- status /path/to/your/repo
cargo run -p viz-cli -- claims /path/to/your/repo
```

Optional background capsule distillation against any OpenAI-compatible local server (vLLM, llama.cpp, SGLang):

```sh
vizd --serve \
  --data-dir ~/.local/share/viz \
  --distiller-url http://localhost:8000/v1 \
  --distiller-model default \
  --distiller-chat-template-kwargs '{"thinking": false}'
```

## Running tests

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo build --workspace --bins
cargo test --workspace --all-targets
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
```

The test suite exercises live pipe-deadlock stress (1 MiB prompt + 256 KiB stderr), watchdog idle timeouts, stop-kills-heartbeat verification, daemon restart sweeps, per-turn MCP bearer token validation, git worktree merge accept/conflict/discard flows, local-socket single-instance locking, `daemon.shutdown`, CLI end-to-end runs, and JSON Schema wire compatibility.

## Current limits

- `adapters/gemini.rs` is wired to the CLI contract but has not been integration-tested against a live Gemini CLI binary yet (only `viz-fake-agent`, `codex`, `claude`, and generic `stdio` have been exercised end-to-end).
- `vizd` uses blocking threads with bounded queues (`MAX_CONNECTIONS = 64`, 4 RPC workers) rather than an async runtime, which fits local desktop/CLI workloads well and keeps dependencies small, though it is not intended as a multi-tenant network service.

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.

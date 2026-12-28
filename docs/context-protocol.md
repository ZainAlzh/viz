# Relay Context Protocol

The Relay Context Protocol replaces volatile coordination markdown with
versioned machine-readable state. It has two delivery forms: an immutable spawn
capsule and an append-only incremental event log (`relay.sync`).

## Why a generated `AGENTS.md` is the wrong primitive

A live markdown file has no transaction boundary, provenance, audience, expiry,
or reliable merge behavior. Agents reread it at inconsistent times, and frequent
rewrites create both prompt churn and Git noise. Keep `AGENTS.md` for stable
human-authored policy; keep changing facts in Relay.

## Spawn capsule

A capsule is immutable after creation and stored in SQLite before the child
runtime launches. Canonical wire definitions live in `protocol/schema/v1.json`
and are validated against golden samples in `protocol/samples/` during `cargo
test`.

Two branch modes control what a child receives:

- **`new_task`:** Independent objective in the same repository. Receives
  project identity, repository snapshot, active peer claims, and an isolated
  worktree, without inheriting the parent's conversation or decisions.
- **`same_task`:** Parallel workstream, review, or implementation slice within
  the parent's objective. Receives a structured handoff (summary, evidence,
  neighboring work, risks, token estimate) without dumping raw parent
  transcripts.

An optional OpenAI-compatible background distiller (`vizd --distiller-url ...`)
can compress long parent outputs into concise capsule summaries without
blocking deterministic state transitions.

## Incremental sync

Clients and agents track a monotonic per-project `sequence` cursor and fetch
new events via `relay.sync`. Every lifecycle transition, claim acquisition or
release, collision warning, and agent progress post is appended with its
project sequence number so reconnecting clients can catch up without missing
state changes.

## Claims

Claims are renewable soft leases on files, directories, or glob patterns. Paths
are lexically normalized before overlap checks (handling Windows/Unix
separators, leading slashes, redundant slashes, and `..` traversal). A write
claim conflict returns JSON-RPC error `-32001` and records the collision event
in Relay.

Claims do not replace git worktrees. Their job is to prevent wasted duplicate
work and surface overlapping edits before merge time.

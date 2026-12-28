# ADR 0002: Live context is versioned data, not generated markdown

Status: accepted

## Decision

Stable repository guidance may live in `AGENTS.md`. Volatile tasks, agent state,
claims, decisions, evidence, and progress live in an append-only Relay store and
are delivered as immutable capsules plus incremental deltas.

## Why

Markdown files do not provide atomicity, provenance, subscriptions, expiry, or
audience-specific relevance. They also create Git churn and prompt churn.

## Consequences

- Every runtime adapter needs sync hooks.
- The CLI must offer a human-readable projection for debugging.
- Agents that cannot receive push messages poll at safe boundaries.
- Relay history becomes a security- and privacy-sensitive local artifact.

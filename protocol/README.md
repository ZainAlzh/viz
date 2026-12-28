# Relay protocol v1

`schema/v1.json` is the canonical vocabulary and method registry shared by
`vizd`, `viz` CLI, and external clients. Wire objects use camelCase; enum
values use snake_case. Requests and responses are JSON-RPC 2.0 records
separated by newlines, over stdio or the per-data-directory local socket
(Unix `0600` domain socket on Linux/macOS, Windows named pipe on Windows). The
daemon also emits `relay.event` push notifications; clients that ignore them
can keep polling via `relay.sync`.

`samples/` holds one canonical instance per major wire type. The golden tests
in `crates/viz-core/tests/protocol.rs` enforce, on every test run, that each
sample validates against the schema **and** round-trips byte-for-byte through
the Rust wire models, so schema, samples, and models cannot drift silently.

Compatibility rules:

- New optional fields and new methods are backward compatible within v1.
- Removing fields, changing enum meaning, or changing a method result requires v2.
- `runtime` is an **open string** (registry in `x-viz-known`), so new runtime
  adapters never break protocol compatibility.
- Events are durable and ordered by a project-local observed cursor; retention
  may delete old events, but sequences stay monotonic.
- Runtime output is an event payload, never a client control-flow instruction.

Error codes: `-32700` parse, `-32600` invalid request, `-32601` method not
found, `-32602` invalid params, `-32000` domain error, `-32001` claim
conflict, `-32002` active-agent limit.

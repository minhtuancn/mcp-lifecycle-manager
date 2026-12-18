# MCP Lifecycle Manager

Experimental Rust HTTP proxy for on-demand MCP backend startup and idle shutdown.

## Status
Pre-alpha; not production ready. Current implementation includes process leases, HTTP streaming, transport session tracking and exit polling. Resource isolation is a systemd deployment draft. Session generation invalidation, admission reservation, hung-process detection and real backend integration tests remain open.

## Build
```sh
cargo test --locked
cargo build --release --locked
```

The example configuration uses a placeholder process, not a working MCP backend. Bind only to loopback. Do not expose this unauthenticated proxy to the internet.

## Roadmap
- Session generation and admission control
- Backend readiness and watchdog
- User systemd isolation and process cleanup
- Real MCP integration tests
- Metrics and documentation

## Watchdog behavior (experimental)

The request-driven watchdog counts consecutive startup/POST response-header
timeouts per backend generation. A successful response resets the counter.
After two consecutive timeouts, it stops the owned child process and
invalidates its generation; the next eligible request can start a new child.
Old-generation requests cannot stop a newer child. The proxy returns HTTP 504
for a timeout and does not automatically replay tool calls.

This is not a proactive CPU or liveness probe: it does not detect a hang in the
absence of requests, and does not interpret an idle SSE response body as a
watchdog failure. Recycling may interrupt other requests to the same backend.
Use a separate systemd cgroup to bound resources; production session recovery,
process-tree cleanup and sustained-load protection still require acceptance tests.

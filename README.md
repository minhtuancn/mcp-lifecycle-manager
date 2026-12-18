# MCP Lifecycle Manager

Experimental Rust HTTP proxy for on-demand MCP backend startup and idle shutdown.

## Status
Pre-alpha; not production ready. Current implementation includes process leases, HTTP streaming, transport session tracking and exit polling. Resource isolation is a systemd deployment draft. Session generation invalidation, admission control and request-driven timeout recovery are implemented. Real Lightpanda tests have verified default TTL and idle shutdown; sustained-load and production acceptance remain open.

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


## Session isolation

The proxy issues independent, randomly generated 128-bit client-facing session
IDs and translates them to the backend session IDs. This prevents reuse of a
backend ID after a restart from making an expired client session valid again.
An unknown or expired client session is rejected with HTTP 404; clients must
initialize again. The proxy admits at most three tracked sessions and rejects
duplicate active backend IDs in the same generation. This is session routing,
not authentication; keep the listener on loopback behind a trusted access layer.

Default lease expiry (300 seconds without session traffic) releases the session,
then the idle timer (600 seconds) can stop the backend. An isolated real-backend
test verified both defaults and port cleanup. Concurrent initialization admitted
three sessions and rejected five excess requests with HTTP 429.

## Request overload protection

The max_inflight YAML setting defaults to 8 (range 1–256). Excess requests receive HTTP 429 without waiting for a permit. A permit remains held until the response stream ends or is dropped. This limits handler concurrency, not incoming connections or pre-handler request-body buffering.

## Optional cgroup v2 memory guard

Set memory_admission_limit_mib: 320 in a dedicated systemd service with MemoryMax=384M. The guard rejects non-DELETE requests with HTTP 503 at the configured threshold or on read failure. A five-second sampler logs transitions across 256 MiB. Disabled by default. This is aggregate service memory, not per-child memory; The sampler also warns after CPU usage reaches 45% of one core for 60 seconds, and logs recovery. This is warning-only and assumes a 50% one-core service quota.

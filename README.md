# MCP Lifecycle Manager

Experimental Rust HTTP proxy for on-demand MCP backend startup and idle shutdown.

## Status
Pre-alpha; not production ready. Current implementation includes process leases, HTTP streaming, transport session tracking and exit polling. Resource isolation uses a systemd user service template; an opt-in test checks its limits under a real user manager. Session generation invalidation, admission control and request-driven timeout recovery are implemented. Real Lightpanda tests have verified default TTL and idle shutdown; sustained-load and production acceptance remain open.

## Build
```sh
cargo test --locked
cargo build --release --locked
```

`cargo test` includes end-to-end tests (`tests/integration.rs`) that run the
real binary in front of a small MCP Streamable HTTP server written with the
Python standard library (`tests/fixtures/mcp_fixture.py`, needs `/usr/bin/python3`).
They cover lazy start and readiness, SSE streaming, backend exit, idle shutdown,
session expiry, the timeout watchdog and SIGTERM shutdown, including cleanup of
helper processes the backend spawns.

An opt-in test runs the same flow against a real Lightpanda MCP server:

```sh
LCM_LIGHTPANDA=/path/to/lightpanda cargo test --test real_backend -- --ignored
```

The example configuration uses a placeholder process, not a working MCP backend. Bind only to loopback. Do not expose this unauthenticated proxy to the internet.

## Deployment and monitoring
Run it as a systemd user service with `deploy/install-user.sh` and the
template `deploy/systemd/user/mcp-lifecycle-manager@.service`. `GET /healthz`
and `GET /metrics` (Prometheus text) are served on the proxy listener. See
[docs/deployment.md](docs/deployment.md).

## Roadmap
- Done: session generation and admission control, request-driven watchdog,
  process-group cleanup, real MCP integration tests, user systemd service,
  metrics and deployment documentation
- Open: proactive liveness probe while idle, sustained-load acceptance test

## Watchdog behavior (experimental)

The request-driven watchdog counts consecutive startup/POST response-header
timeouts per backend generation. A successful response resets the counter.
After two consecutive timeouts, it stops the owned child process and
invalidates its generation; the next eligible request can start a new child.
Old-generation requests cannot stop a newer child. The proxy returns HTTP 504
for a timeout and does not automatically replay tool calls.

The backend is started as the leader of its own process group. Stopping it
(idle, watchdog or manager shutdown) sends SIGTERM to the whole group, waits
`stop_grace_secs` (default 5), then sends SIGKILL to anything left. When the
backend exits on its own, helpers left in its group are killed too. This
covers launchers such as `npx` that start the real server as a grandchild.
A helper that moves itself to another process group or session escapes this;
the systemd unit's `KillMode=control-group` is the backstop. After a start,
the proxy waits up to `startup_timeout_secs` (default 15) for the backend port.

On SIGTERM or Ctrl-C the manager stops accepting requests, gives open streams
up to 10 seconds, then stops the backend group and exits.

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

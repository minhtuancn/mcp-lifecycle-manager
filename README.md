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

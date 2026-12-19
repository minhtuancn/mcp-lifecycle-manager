# Deployment as a systemd user service

The manager runs one MCP backend per instance, as an unprivileged systemd user
service. The listener must stay on loopback: the proxy has no authentication.

## Requirements

- Linux with cgroup v2 and systemd 240 or newer (`Type=exec`).
- The `cpu`, `memory` and `pids` controllers delegated to the user manager,
  otherwise `CPUQuota`, `MemoryMax` and `TasksMax` are silently not enforced:

  ```sh
  cat /sys/fs/cgroup/user.slice/user-$(id -u).slice/user@$(id -u).service/cgroup.controllers
  ```

  Recent Ubuntu and Debian delegate these by default. If one is missing, an
  administrator can add `Delegate=cpu memory pids` in a drop-in for
  `user@.service`.
- Lingering, if the service must keep running without a login session:
  `loginctl enable-linger $USER` (may need an administrator).

## Install

```sh
cargo build --release --locked
deploy/install-user.sh --instance lightpanda --config my-lightpanda.yaml
# edit ~/.config/mcp-lifecycle-manager/lightpanda.yaml if needed, then:
systemctl --user enable --now mcp-lifecycle-manager@lightpanda.service
```

The script installs:

| What | Where |
|------|-------|
| binary | `~/.local/bin/mcp-lifecycle-manager` |
| unit template | `~/.config/systemd/user/mcp-lifecycle-manager@.service` |
| instance config | `~/.config/mcp-lifecycle-manager/<instance>.yaml` (mode 600, never overwritten) |

It starts nothing unless `--enable` is given, and warns when a cgroup
controller is not delegated. `deploy/install-user.sh --uninstall --instance NAME`
stops and disables the instance and removes the unit file; the binary and
configs are kept.

`deploy/mcp-lifecycle-manager.service` is the older system-wide variant
(`User=dev`, root-managed paths). Prefer the user template.

## Configuration

See `config.example.yaml`. For a dedicated service:

| Key | Default | Notes |
|-----|---------|-------|
| `program`, `args` | | Absolute path of the backend and its arguments |
| `listen` | | Loopback address of the proxy |
| `upstream` | | `http://127.0.0.1:<port>/mcp` of the backend |
| `idle_timeout_secs` | | Stop the backend after this long without leases |
| `sweep_interval_secs` | | How often exits, expiry and idleness are checked |
| `session_ttl_secs` | 300 | Session lease without traffic |
| `request_timeout_secs` | 60 | Response-header timeout; two in a row recycle the backend |
| `startup_timeout_secs` | 15 | Wait for the backend port after a start |
| `stop_grace_secs` | 5 | SIGTERM to SIGKILL for the backend process group |
| `max_inflight` | 8 | Concurrent requests; excess gets HTTP 429 |
| `memory_admission_limit_mib` | off | Reject requests with HTTP 503 at this cgroup memory |

With the unit's `MemoryMax=384M`, use `memory_admission_limit_mib: 320` so the
manager refuses work before the kernel OOM killer acts.

## Resource limits and stopping

The unit's limits apply to the manager and all backend processes together.
On `systemctl --user stop`, the manager stops accepting requests, gives open
streams up to 10 seconds, stops the backend process group (SIGTERM, then
SIGKILL after `stop_grace_secs`) and exits. `KillMode=control-group` then
removes anything left in the cgroup. `TimeoutStopSec=30s` covers both steps.

## Health and metrics

Both endpoints are on the proxy listener, never start the backend and bypass
admission control:

- `GET /healthz` returns `ok` while the manager runs.
- `GET /metrics` returns Prometheus text:

| Metric | Type | Meaning |
|--------|------|---------|
| `mcp_lcm_backend_starts_total` | counter | Backend processes started |
| `mcp_lcm_backend_stops_total{reason}` | counter | `idle`, `watchdog`, `exit` (crashed or exited on its own), `shutdown` |
| `mcp_lcm_backend_running` | gauge | 1 while a backend runs (left out while a stop is in progress) |
| `mcp_lcm_backend_generation` | gauge | Increases on every restart or invalidation |
| `mcp_lcm_sessions_active` | gauge | Tracked client sessions (limit 3) |
| `mcp_lcm_inflight_requests`, `mcp_lcm_inflight_limit` | gauge | In-flight permits used and configured |
| `mcp_lcm_responses_total{code}` | counter | `/mcp` responses by HTTP status |
| `mcp_lcm_cgroup_memory_bytes` | gauge | Service cgroup memory, when the guard is on |
| `mcp_lcm_memory_admission_limit_bytes` | gauge | Configured guard limit |

Useful signals: a rising `stops_total{reason="watchdog"}` or `{reason="exit"}`
means an unhealthy backend; rising `responses_total{code="429"}` or `"503"`
means overload or memory pressure.

Quick check:

```sh
curl -s http://127.0.0.1:8936/metrics | grep -v '^#'
```

## Logs

```sh
journalctl --user -u mcp-lifecycle-manager@lightpanda.service -f
```

Logs include backend start (with process group and generation), exit,
watchdog recycle and idle stop, and, with the memory guard on, cgroup memory
and sustained CPU warnings. Backend output goes to the same journal.

## Upgrade and rollback

```sh
cp ~/.local/bin/mcp-lifecycle-manager ~/.local/bin/mcp-lifecycle-manager.prev
deploy/install-user.sh --instance lightpanda   # keeps the config
systemctl --user restart mcp-lifecycle-manager@lightpanda.service
# rollback:
mv ~/.local/bin/mcp-lifecycle-manager.prev ~/.local/bin/mcp-lifecycle-manager
systemctl --user restart mcp-lifecycle-manager@lightpanda.service
```

## Verifying a host

`cargo test --test systemd_user -- --ignored` runs the manager as a transient
user unit with the template's resource settings. It checks that the limits
are applied, that the backend and its helpers live in the unit's cgroup, that
the memory guard rejects requests, and that a stop leaves no process behind.
It needs a working user manager (`XDG_RUNTIME_DIR` is derived when unset) and
removes its transient units when done.

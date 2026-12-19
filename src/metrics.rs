//! Prometheus text exposition for /metrics. No external dependencies.

use std::{
    collections::BTreeMap,
    fmt::Write,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

/// Backend lifecycle counters, updated by the engine.
#[derive(Default)]
pub struct BackendStats {
    pub starts: AtomicU64,
    pub idle_stops: AtomicU64,
    pub watchdog_stops: AtomicU64,
    pub exits: AtomicU64,
    pub shutdown_stops: AtomicU64,
}

impl BackendStats {
    pub fn add(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

/// Responses returned by the /mcp handler, by HTTP status code.
#[derive(Default)]
pub struct Responses(Mutex<BTreeMap<u16, u64>>);

impl Responses {
    pub fn record(&self, code: u16) {
        if let Ok(mut map) = self.0.lock() {
            *map.entry(code).or_default() += 1;
        }
    }
    fn snapshot(&self) -> BTreeMap<u16, u64> {
        self.0.lock().map(|map| map.clone()).unwrap_or_default()
    }
}

/// Point-in-time values gathered for one scrape.
pub struct Snapshot<'a> {
    pub backend: &'a BackendStats,
    /// None when the engine was busy (for example stopping a backend).
    pub running_generation: Option<(bool, u64)>,
    pub sessions: usize,
    pub inflight: usize,
    pub inflight_limit: usize,
    pub responses: &'a Responses,
    pub memory: Option<(std::io::Result<u64>, u64)>,
}

fn metric(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(
        out,
        "# HELP mcp_lcm_{name} {help}\n# TYPE mcp_lcm_{name} {kind}"
    );
}

pub fn render(s: &Snapshot<'_>) -> String {
    let mut out = String::new();
    let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
    metric(
        &mut out,
        "backend_starts_total",
        "counter",
        "Backend processes started.",
    );
    let _ = writeln!(
        out,
        "mcp_lcm_backend_starts_total {}",
        get(&s.backend.starts)
    );
    metric(
        &mut out,
        "backend_stops_total",
        "counter",
        "Backend stops and exits by reason.",
    );
    for (reason, counter) in [
        ("idle", &s.backend.idle_stops),
        ("watchdog", &s.backend.watchdog_stops),
        ("exit", &s.backend.exits),
        ("shutdown", &s.backend.shutdown_stops),
    ] {
        let _ = writeln!(
            out,
            "mcp_lcm_backend_stops_total{{reason=\"{reason}\"}} {}",
            get(counter)
        );
    }
    if let Some((running, generation)) = s.running_generation {
        metric(
            &mut out,
            "backend_running",
            "gauge",
            "1 while a backend process is running.",
        );
        let _ = writeln!(out, "mcp_lcm_backend_running {}", u8::from(running));
        metric(
            &mut out,
            "backend_generation",
            "gauge",
            "Current backend generation.",
        );
        let _ = writeln!(out, "mcp_lcm_backend_generation {generation}");
    }
    metric(
        &mut out,
        "sessions_active",
        "gauge",
        "Tracked client sessions.",
    );
    let _ = writeln!(out, "mcp_lcm_sessions_active {}", s.sessions);
    metric(
        &mut out,
        "inflight_requests",
        "gauge",
        "Requests holding an in-flight permit.",
    );
    let _ = writeln!(out, "mcp_lcm_inflight_requests {}", s.inflight);
    metric(
        &mut out,
        "inflight_limit",
        "gauge",
        "Configured max_inflight.",
    );
    let _ = writeln!(out, "mcp_lcm_inflight_limit {}", s.inflight_limit);
    metric(
        &mut out,
        "responses_total",
        "counter",
        "Responses from /mcp by status code.",
    );
    for (code, count) in s.responses.snapshot() {
        let _ = writeln!(out, "mcp_lcm_responses_total{{code=\"{code}\"}} {count}");
    }
    if let Some((current, limit)) = &s.memory {
        metric(
            &mut out,
            "memory_admission_limit_bytes",
            "gauge",
            "Configured cgroup memory admission limit.",
        );
        let _ = writeln!(out, "mcp_lcm_memory_admission_limit_bytes {limit}");
        if let Ok(bytes) = current {
            metric(
                &mut out,
                "cgroup_memory_bytes",
                "gauge",
                "Service cgroup memory.current.",
            );
            let _ = writeln!(out, "mcp_lcm_cgroup_memory_bytes {bytes}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn renders_counters_gauges_and_codes() {
        let backend = BackendStats::default();
        BackendStats::add(&backend.starts);
        BackendStats::add(&backend.idle_stops);
        let responses = Responses::default();
        responses.record(200);
        responses.record(200);
        responses.record(429);
        let text = render(&Snapshot {
            backend: &backend,
            running_generation: Some((true, 3)),
            sessions: 2,
            inflight: 1,
            inflight_limit: 8,
            responses: &responses,
            memory: Some((Ok(1024), 2048)),
        });
        for line in [
            "mcp_lcm_backend_starts_total 1",
            "mcp_lcm_backend_stops_total{reason=\"idle\"} 1",
            "mcp_lcm_backend_stops_total{reason=\"watchdog\"} 0",
            "mcp_lcm_backend_running 1",
            "mcp_lcm_backend_generation 3",
            "mcp_lcm_sessions_active 2",
            "mcp_lcm_inflight_requests 1",
            "mcp_lcm_responses_total{code=\"200\"} 2",
            "mcp_lcm_responses_total{code=\"429\"} 1",
            "mcp_lcm_cgroup_memory_bytes 1024",
            "mcp_lcm_memory_admission_limit_bytes 2048",
        ] {
            assert!(text.lines().any(|l| l == line), "missing {line}\n{text}");
        }
        // Every sample line belongs to a declared metric family.
        for sample in text.lines().filter(|l| !l.starts_with('#')) {
            let name = sample.split(['{', ' ']).next().unwrap();
            assert!(text.contains(&format!("# TYPE {name} ")), "{name}");
        }
    }
}

//! Opt-in tests under a real systemd user manager with the resource settings
//! of deploy/systemd/user/mcp-lifecycle-manager@.service, applied to a
//! transient unit. Needs cgroup v2 with cpu, memory and pids delegated.
//! Run: cargo test --test systemd_user -- --ignored

mod common;
use common::*;
use std::{process::Command, sync::Once, time::Duration};

const UNIT: &str = include_str!("../deploy/systemd/user/mcp-lifecycle-manager@.service");
const MIB: u64 = 1024 * 1024;

/// Resource and stop settings copied from the unit file's [Service] section.
fn unit_properties() -> Vec<String> {
    let keys = [
        "CPUQuota=",
        "MemoryMax=",
        "MemorySwapMax=",
        "TasksMax=",
        "KillMode=",
        "TimeoutStopSec=",
        "NoNewPrivileges=",
    ];
    let properties: Vec<String> = UNIT
        .lines()
        .filter(|line| keys.iter().any(|key| line.starts_with(key)))
        .map(str::to_owned)
        .collect();
    assert_eq!(properties.len(), keys.len(), "{properties:?}");
    properties
}

fn user_session_env() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        if std::env::var_os("XDG_RUNTIME_DIR").is_none() {
            // SAFETY: getuid has no preconditions.
            let dir = format!("/run/user/{}", unsafe { libc::getuid() });
            // SAFETY: runs once, before this binary starts any other thread
            // that reads the environment.
            unsafe {
                std::env::set_var("DBUS_SESSION_BUS_ADDRESS", format!("unix:path={dir}/bus"));
                std::env::set_var("XDG_RUNTIME_DIR", dir);
            }
        }
    });
}

fn show(unit: &str, property: &str) -> String {
    let out = Command::new("systemctl")
        .args(["--user", "show", unit, "-p", property, "--value"])
        .output()
        .unwrap();
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

fn unit_of(h: &Harness) -> String {
    match &h.manager {
        Launcher::SystemdUser(unit) => unit.clone(),
        Launcher::Direct(_) => unreachable!(),
    }
}

async fn scrape(h: &Harness) -> String {
    let base = h.endpoint.trim_end_matches("/mcp");
    h.client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap()
}

fn sample(metrics: &str, name: &str) -> Option<u64> {
    metrics
        .lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .and_then(|v| v.trim().parse().ok())
}

#[tokio::test]
#[ignore = "needs a systemd user manager with cgroup v2 delegation"]
async fn unit_limits_contain_backend_and_stop_cleanly() {
    user_session_env();
    let mut h = Harness::start(Options {
        fixture_args: vec!["--helper".into()],
        memory_admission_limit_mib: Some(320),
        systemd_properties: Some(unit_properties()),
        ..Options::default()
    })
    .await;
    let unit = unit_of(&h);
    assert_eq!(show(&unit, "MemoryMax"), (384 * MIB).to_string());
    assert_eq!(show(&unit, "MemorySwapMax"), "0");
    assert_eq!(show(&unit, "TasksMax"), "64");
    assert_eq!(show(&unit, "CPUQuotaPerSecUSec"), "500ms");
    let cgroup = show(&unit, "ControlGroup");
    assert!(cgroup.ends_with(&format!("/{unit}")), "{cgroup}");

    let sid = h.initialize().await;
    let (pid, helper) = h.pids(&sid).await;
    let helper = helper.unwrap();
    for process in [pid, helper] {
        let membership = std::fs::read_to_string(format!("/proc/{process}/cgroup")).unwrap();
        assert_eq!(membership.trim(), format!("0::{cgroup}"));
    }
    let metrics = scrape(&h).await;
    assert_eq!(
        sample(&metrics, "mcp_lcm_memory_admission_limit_bytes"),
        Some(320 * MIB)
    );
    let memory = sample(&metrics, "mcp_lcm_cgroup_memory_bytes").unwrap();
    assert!(memory > 0 && memory < 384 * MIB, "{memory}");

    assert!(h.terminate(), "systemctl stop failed");
    assert!(until(Duration::from_secs(5), || !alive(pid) && !alive(helper)).await);
    assert_ne!(show(&unit, "ActiveState"), "active");
}

#[tokio::test]
#[ignore = "needs a systemd user manager with cgroup v2 delegation"]
async fn memory_guard_rejects_requests_without_starting_backend() {
    user_session_env();
    let h = Harness::start(Options {
        // Far below what the manager itself uses, so the guard always trips.
        memory_admission_limit_mib: Some(1),
        systemd_properties: Some(unit_properties()),
        ..Options::default()
    })
    .await;
    let (status, _, _) = h
        .post(
            None,
            "initialize",
            r#"{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"it","version":"1"}}"#,
        )
        .await;
    assert_eq!(status, 503);
    assert!(!listening(h.backend_port));
    let metrics = scrape(&h).await;
    assert_eq!(sample(&metrics, "mcp_lcm_backend_starts_total"), Some(0));
    assert_eq!(
        sample(&metrics, "mcp_lcm_responses_total{code=\"503\"}"),
        Some(1)
    );
}

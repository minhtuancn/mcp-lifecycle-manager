//! End-to-end tests: the real manager binary in front of a real MCP backend
//! process (tests/fixtures/mcp_fixture.py, Python standard library only).

mod common;
use common::*;
use std::time::{Duration, Instant};

#[tokio::test]
async fn lazy_start_waits_for_readiness_and_lists_tools() {
    let h = Harness::start(Options {
        fixture_args: vec!["--startup-delay".into(), "1.5".into()],
        ..Options::default()
    })
    .await;
    assert!(
        !listening(h.backend_port),
        "backend started before a request"
    );
    let sid = h.initialize().await;
    assert!(listening(h.backend_port));
    let (status, _, body) = h.post(Some(&sid), "tools/list", "{}").await;
    assert!(body.contains("inputSchema"), "{body}");
    assert_eq!(status, 200);
    for tool in ["echo", "stream", "hang", "crash", "pid"] {
        assert!(body.contains(&format!("\"{tool}\"")), "{body}");
    }
    let (status, body) = h.call(&sid, "echo").await;
    assert_eq!(status, 200);
    assert!(body.contains("\"hi\""), "{body}");
}

#[tokio::test]
async fn sse_events_are_streamed_incrementally() {
    let h = Harness::start(Options::default()).await;
    let sid = h.initialize().await;
    let started = Instant::now();
    let mut response = h
        .client
        .post(&h.endpoint)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-session-id", &sid)
        .body(r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"stream"}}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let first = response.chunk().await.unwrap().unwrap();
    let first_at = started.elapsed();
    assert!(String::from_utf8_lossy(&first).contains("notifications/progress"));
    let mut rest = Vec::new();
    while let Some(chunk) = response.chunk().await.unwrap() {
        rest.extend_from_slice(&chunk);
    }
    let total = started.elapsed();
    assert!(String::from_utf8_lossy(&rest).contains("\"done\""));
    // The first event must arrive before the backend finishes its 1 s pause.
    assert!(first_at < Duration::from_millis(800), "{first_at:?}");
    assert!(total >= Duration::from_millis(1000), "{total:?}");
}

#[tokio::test]
async fn backend_exit_invalidates_session_and_removes_helpers() {
    let h = Harness::start(Options {
        fixture_args: vec!["--helper".into()],
        ..Options::default()
    })
    .await;
    let sid = h.initialize().await;
    let (pid, helper) = h.pids(&sid).await;
    let helper = helper.expect("helper pid");
    assert!(alive(pid) && alive(helper));
    let (status, _) = h.call(&sid, "crash").await;
    assert_eq!(status, 200);
    assert!(until(Duration::from_secs(5), || !alive(pid)).await);
    // The sweep notices the exit and kills what is left in the group.
    assert!(
        until(Duration::from_secs(5), || !alive(helper)).await,
        "helper outlived its crashed backend"
    );
    let (status, _) = h.call(&sid, "echo").await;
    assert_eq!(status, 404, "old session must not survive a backend exit");
    let fresh = h.initialize().await;
    assert_ne!(fresh, sid);
    let (new_pid, _) = h.pids(&fresh).await;
    assert_ne!(new_pid, pid);
}

#[tokio::test]
async fn idle_shutdown_stops_the_whole_process_group() {
    let h = Harness::start(Options {
        fixture_args: vec!["--helper".into()],
        idle_timeout_secs: 2,
        ..Options::default()
    })
    .await;
    let sid = h.initialize().await;
    let (pid, helper) = h.pids(&sid).await;
    let helper = helper.expect("helper pid");
    let deleted = h
        .client
        .delete(&h.endpoint)
        .header("mcp-session-id", &sid)
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), 200);
    let _ = deleted.bytes().await;
    assert!(
        until(Duration::from_secs(10), || !listening(h.backend_port)).await,
        "idle backend kept its port"
    );
    assert!(until(Duration::from_secs(5), || !alive(pid) && !alive(helper)).await);
    // The next request starts a new backend on demand.
    let sid = h.initialize().await;
    assert_ne!(h.pids(&sid).await.0, pid);
}

#[tokio::test]
async fn session_ttl_releases_backend_for_idle_shutdown() {
    let h = Harness::start(Options {
        idle_timeout_secs: 1,
        session_ttl_secs: 2,
        ..Options::default()
    })
    .await;
    let sid = h.initialize().await;
    assert!(listening(h.backend_port));
    assert!(
        until(Duration::from_secs(10), || !listening(h.backend_port)).await,
        "expired session kept the backend alive"
    );
    let (status, _) = h.call(&sid, "echo").await;
    assert_eq!(status, 404);
}

#[tokio::test]
async fn watchdog_recycles_a_hung_backend() {
    let h = Harness::start(Options {
        fixture_args: vec!["--helper".into()],
        request_timeout_secs: 1,
        ..Options::default()
    })
    .await;
    let sid = h.initialize().await;
    let (pid, helper) = h.pids(&sid).await;
    assert_eq!(h.call(&sid, "hang").await.0, 504);
    assert!(alive(pid), "one timeout must not recycle the backend");
    assert_eq!(h.call(&sid, "hang").await.0, 504);
    assert!(until(Duration::from_secs(5), || !alive(pid)).await);
    assert!(!alive(helper.unwrap()));
    assert_eq!(h.call(&sid, "echo").await.0, 404);
    let fresh = h.initialize().await;
    assert_ne!(h.pids(&fresh).await.0, pid);
}

#[tokio::test]
async fn sigterm_stops_manager_and_backend() {
    let mut h = Harness::start(Options {
        fixture_args: vec!["--helper".into()],
        ..Options::default()
    })
    .await;
    let sid = h.initialize().await;
    let (pid, helper) = h.pids(&sid).await;
    let started = Instant::now();
    assert!(h.terminate(), "manager did not exit cleanly");
    assert!(started.elapsed() < Duration::from_secs(10));
    assert!(
        until(Duration::from_secs(3), || !alive(pid)
            && !alive(helper.unwrap()))
        .await
    );
    assert!(!listening(h.backend_port));
}

fn sample(metrics: &str, name: &str) -> Option<u64> {
    metrics
        .lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .and_then(|v| v.trim().parse().ok())
}

#[tokio::test]
async fn health_and_metrics_do_not_start_the_backend() {
    let h = Harness::start(Options::default()).await;
    let base = h.endpoint.trim_end_matches("/mcp").to_owned();
    let health = h
        .client
        .get(format!("{base}/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), 200);
    let scrape = || async {
        let response = h
            .client
            .get(format!("{base}/metrics"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        response.text().await.unwrap()
    };
    let before = scrape().await;
    assert!(!listening(h.backend_port), "scraping started the backend");
    assert_eq!(sample(&before, "mcp_lcm_backend_running"), Some(0));
    assert_eq!(sample(&before, "mcp_lcm_backend_starts_total"), Some(0));
    let sid = h.initialize().await;
    assert_eq!(h.call(&sid, "echo").await.0, 200);
    assert_eq!(h.call("unknown-session", "echo").await.0, 404);
    let after = scrape().await;
    assert_eq!(sample(&after, "mcp_lcm_backend_running"), Some(1));
    assert_eq!(sample(&after, "mcp_lcm_backend_starts_total"), Some(1));
    assert_eq!(sample(&after, "mcp_lcm_sessions_active"), Some(1));
    assert_eq!(
        sample(&after, "mcp_lcm_responses_total{code=\"200\"}"),
        Some(2)
    );
    assert_eq!(
        sample(&after, "mcp_lcm_responses_total{code=\"404\"}"),
        Some(1)
    );
    assert_eq!(sample(&after, "mcp_lcm_inflight_limit"), Some(8));
}

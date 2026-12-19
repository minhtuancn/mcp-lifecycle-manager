//! Opt-in test against a real third-party MCP server (Lightpanda).
//! Run: LCM_LIGHTPANDA=/path/to/lightpanda cargo test --test real_backend -- --ignored

mod common;
use common::*;
use std::time::Duration;

const INIT: &str = r#"{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"it","version":"1"}}"#;

#[tokio::test]
#[ignore = "needs LCM_LIGHTPANDA pointing at a Lightpanda binary"]
async fn lightpanda_lazy_start_tools_idle_shutdown_and_restart() {
    let program = std::env::var("LCM_LIGHTPANDA").expect("set LCM_LIGHTPANDA");
    let h = Harness::start(Options {
        program: Some(program),
        args: Some(|port| {
            [
                "mcp",
                "--host",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--http-session-timeout",
                "300",
                "--v8-max-heap-mb",
                "128",
                "--block-private-networks",
            ]
            .map(str::to_owned)
            .to_vec()
        }),
        idle_timeout_secs: 3,
        ..Options::default()
    })
    .await;
    assert!(
        !listening(h.backend_port),
        "backend started before a request"
    );
    let (status, sid, body) = h.post(None, "initialize", INIT).await;
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"result\""), "{body}");
    let (status, _, body) = h.post(sid.as_deref(), "tools/list", "{}").await;
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"tools\""), "{body}");
    if let Some(sid) = &sid {
        let deleted = h
            .client
            .delete(&h.endpoint)
            .header("mcp-session-id", sid)
            .send()
            .await
            .unwrap();
        assert!(deleted.status().is_success(), "{}", deleted.status());
    }
    assert!(
        until(Duration::from_secs(15), || !listening(h.backend_port)).await,
        "idle Lightpanda kept its port"
    );
    let (status, _, body) = h.post(None, "initialize", INIT).await;
    assert_eq!(status, 200, "restart failed: {body}");
}

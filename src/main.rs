mod config;
mod lifecycle;
mod proxy;
mod session;
use std::{path::Path, time::Duration};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: mcp-lifecycle-manager CONFIG.yaml")?;
    let c = config::Config::load(Path::new(&path))?;
    let engine =
        lifecycle::Engine::new(c.program, c.args, Duration::from_secs(c.idle_timeout_secs));
    let listener = tokio::net::TcpListener::bind(c.listen).await?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(c.request_timeout_secs))
        .build()?;
    let sessions = std::sync::Arc::new(tokio::sync::Mutex::new(session::Sessions::new(
        3,
        Duration::from_secs(c.session_ttl_secs),
    )));
    let app = proxy::router(proxy::Proxy {
        engine: engine.clone(),
        client,
        upstream: c.upstream,
        sessions: sessions.clone(),
        inflight: std::sync::Arc::new(tokio::sync::Semaphore::new(c.max_inflight)),
        admission: std::sync::Arc::new(tokio::sync::Mutex::new(())),
    });
    let sweep = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(c.sweep_interval_secs));
        loop {
            tick.tick().await;
            match engine.generation().await {
                Ok(generation) => sessions.lock().await.retain_generation(generation),
                Err(e) => tracing::error!(error = %e, "backend watchdog failed"),
            }
            sessions.lock().await.expire();
            match engine.reap_idle().await {
                Ok(true) => tracing::info!("idle backend stopped"),
                Ok(false) => {}
                Err(e) => tracing::error!(error = %e, "idle cleanup failed"),
            }
        }
    });
    tracing::info!(address = %listener.local_addr()?, "proxy ready");
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await;
    sweep.abort();
    let _ = sweep.await;
    result?;
    Ok(())
}

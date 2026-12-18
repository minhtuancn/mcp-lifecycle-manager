mod config;
mod lifecycle;
mod proxy;
mod resource_guard;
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
    let resource_guard = c
        .memory_admission_limit_mib
        .map(|mib| resource_guard::ResourceGuard::discover(mib * 1048576).map(std::sync::Arc::new))
        .transpose()?;
    if let Some(guard) = resource_guard.clone() {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            let mut previous = None;
            let mut cpu = resource_guard::CpuMonitor::default();
            loop {
                interval.tick().await;
                match guard.cpu_usage_usec() {
                    Ok(usage) => {
                        if let Some((percent, high)) = cpu.sample(std::time::Instant::now(), usage)
                        {
                            if high {
                                tracing::warn!(percent, "sustained cgroup CPU usage");
                            } else {
                                tracing::info!(percent, "cgroup CPU recovered");
                            }
                        }
                    }
                    Err(_) => {
                        cpu = resource_guard::CpuMonitor::default();
                    }
                }
                match guard.current() {
                    Ok(bytes) => {
                        let high = bytes >= 256 * 1048576;
                        if previous != Some(high) {
                            if high {
                                tracing::warn!(bytes, "cgroup memory warning");
                            } else if previous == Some(true) {
                                tracing::info!(bytes, "cgroup memory recovered");
                            }
                            previous = Some(high);
                        }
                    }
                    Err(error) => {
                        if previous.is_some() {
                            tracing::warn!(%error, "cgroup memory sampling failed");
                            previous = None;
                        }
                    }
                }
            }
        });
    }
    let app = proxy::router(proxy::Proxy {
        engine: engine.clone(),
        client,
        upstream: c.upstream,
        sessions: sessions.clone(),
        resource_guard,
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

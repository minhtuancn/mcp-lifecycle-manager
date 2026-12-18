use crate::lifecycle::Engine;
use axum::{
    Router,
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, Method, StatusCode},
    response::Response,
    routing::{any, get},
};
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, sleep};

#[derive(Clone)]
pub struct Proxy {
    pub engine: Arc<Engine>,
    pub client: reqwest::Client,
    pub upstream: String,
    pub startup_timeout: Duration,
    pub resource_guard: Option<Arc<crate::resource_guard::ResourceGuard>>,
    pub inflight: Arc<tokio::sync::Semaphore>,
    pub admission: Arc<tokio::sync::Mutex<()>>,
    pub sessions: Arc<tokio::sync::Mutex<crate::session::Sessions>>,
    pub inflight_limit: usize,
    pub responses: Arc<crate::metrics::Responses>,
}
pub fn router(state: Proxy) -> Router {
    Router::new()
        .route("/mcp", any(forward))
        .route("/healthz", get(|| async { "ok\n" }))
        .route("/metrics", get(metrics))
        .with_state(state)
}

/// Prometheus metrics. Never starts the backend and bypasses admission.
async fn metrics(State(s): State<Proxy>) -> Response {
    let running_generation = s.engine.status().await;
    let sessions = s.sessions.lock().await.count();
    let memory = s
        .resource_guard
        .as_ref()
        .map(|guard| (guard.current(), guard.limit()));
    let body = crate::metrics::render(&crate::metrics::Snapshot {
        backend: &s.engine.stats,
        running_generation,
        sessions,
        inflight: s
            .inflight_limit
            .saturating_sub(s.inflight.available_permits()),
        inflight_limit: s.inflight_limit,
        responses: &s.responses,
        memory,
    });
    Response::builder()
        .header("content-type", "text/plain; version=0.0.4")
        .body(Body::from(body))
        .unwrap_or_default()
}

async fn forward(
    state: State<Proxy>,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, StatusCode> {
    let responses = state.responses.clone();
    let result = forward_inner(state, method, headers, body).await;
    responses.record(match &result {
        Ok(response) => response.status().as_u16(),
        Err(status) => status.as_u16(),
    });
    result
}

async fn forward_inner(
    State(s): State<Proxy>,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, StatusCode> {
    if method != Method::DELETE
        && let Some(guard) = &s.resource_guard
    {
        match guard.overloaded() {
            Ok(false) => {}
            Ok(true) => return Err(StatusCode::SERVICE_UNAVAILABLE),
            Err(error) => {
                tracing::warn!(%error, "resource guard read failed");
                return Err(StatusCode::SERVICE_UNAVAILABLE);
            }
        }
    }
    let permit = s
        .inflight
        .clone()
        .try_acquire_owned()
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    let session_id = headers
        .get("mcp-session-id")
        .map(|v| v.to_str().map(str::to_owned))
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    // Serialize sessionless requests through upstream registration.
    let _admission = if session_id.is_none() {
        Some(s.admission.lock().await)
    } else {
        None
    };
    let generation = s
        .engine
        .generation()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    s.sessions.lock().await.retain_generation(generation);
    let backend_session_id = match &session_id {
        Some(id) => Some(
            s.sessions
                .lock()
                .await
                .touch(id)
                .ok_or(StatusCode::NOT_FOUND)?,
        ),
        None => None,
    };
    if session_id.is_none() && !s.sessions.lock().await.has_capacity() {
        return Err(StatusCode::TOO_MANY_REQUESTS);
    }
    let deleting = method == Method::DELETE;
    let lease = s
        .engine
        .acquire()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    if session_id.is_some() && lease.generation != generation {
        return Err(StatusCode::NOT_FOUND);
    }
    let url = reqwest::Url::parse(&s.upstream).map_err(|_| StatusCode::BAD_GATEWAY)?;
    let port = url.port_or_known_default().ok_or(StatusCode::BAD_GATEWAY)?;
    let deadline = Instant::now() + s.startup_timeout;
    loop {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            break;
        }
        if Instant::now() >= deadline {
            let _ = s.engine.record_timeout(lease.generation).await;
            return Err(StatusCode::GATEWAY_TIMEOUT);
        }
        sleep(Duration::from_millis(100)).await;
    }
    let watch_response = method == Method::POST;
    let mut req = s.client.request(method, url).body(body);
    for name in [
        "accept",
        "content-type",
        "mcp-protocol-version",
        "last-event-id",
    ] {
        if let Some(value) = headers.get(name) {
            req = req.header(name, value);
        }
    }
    if let Some(id) = backend_session_id {
        req = req.header("mcp-session-id", id);
    }
    let response = match req.send().await {
        Ok(response) => {
            s.engine.record_response(lease.generation).await;
            response
        }
        Err(error) if error.is_timeout() => {
            if watch_response {
                let _ = s.engine.record_timeout(lease.generation).await;
            }
            return Err(StatusCode::GATEWAY_TIMEOUT);
        }
        Err(_) => return Err(StatusCode::BAD_GATEWAY),
    };
    let mut downstream_session_id = session_id.clone();
    if response.status().is_success() {
        if deleting {
            if let Some(id) = &session_id {
                s.sessions.lock().await.remove(id);
            }
        } else if session_id.is_none()
            && let Some(id) = response.headers().get("mcp-session-id")
        {
            let id = id.to_str().map_err(|_| StatusCode::BAD_GATEWAY)?.to_owned();
            let session_lease = s
                .engine
                .acquire()
                .await
                .map_err(|_| StatusCode::BAD_GATEWAY)?;
            if session_lease.generation != lease.generation {
                return Err(StatusCode::BAD_GATEWAY);
            }
            let alias = new_session_id()?;
            if s.sessions
                .lock()
                .await
                .insert(alias.clone(), id, session_lease)
                .is_err()
            {
                return Err(StatusCode::TOO_MANY_REQUESTS);
            }
            downstream_session_id = Some(alias);
        }
    } else if response.status() == StatusCode::NOT_FOUND
        && let Some(id) = &session_id
    {
        s.sessions.lock().await.remove(id);
    }
    let mut builder = Response::builder().status(response.status());
    for name in ["content-type", "cache-control"] {
        if let Some(value) = response.headers().get(name) {
            builder = builder.header(name, value);
        }
    }
    if response.headers().contains_key("mcp-session-id")
        && let Some(id) = downstream_session_id
    {
        builder = builder.header("mcp-session-id", id);
    }
    // Hold the lease until the downstream body is consumed or dropped.
    let stream =
        futures_util::stream::unfold(Some((response, lease, permit)), |state| async move {
            let (mut response, lease, permit) = state?;
            match response.chunk().await {
                Ok(Some(bytes)) => Some((Ok(bytes), Some((response, lease, permit)))),
                Ok(None) => None,
                Err(e) => Some((Err(e), None)),
            }
        });
    builder
        .body(Body::from_stream(stream))
        .map_err(|_| StatusCode::BAD_GATEWAY)
}

fn new_session_id() -> Result<String, StatusCode> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Mutex;

    #[tokio::test]
    async fn inflight_limit_holds_until_stream_disconnect() {
        let backend = Router::new().route(
            "/mcp",
            any(|| async {
                Body::from_stream(
                    futures_util::stream::once(async {
                        Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"ready"))
                    })
                    .chain(futures_util::stream::pending()),
                )
            }),
        );
        use futures_util::StreamExt;
        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = upstream.local_addr().unwrap();
        let backend_task =
            tokio::spawn(async move { axum::serve(upstream, backend).await.unwrap() });
        let engine = Engine::new("/bin/sleep".into(), vec!["60".into()], Duration::ZERO);
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let inflight = Arc::new(tokio::sync::Semaphore::new(1));
        let app = router(Proxy {
            engine,
            client: client.clone(),
            upstream: format!("http://{addr}/mcp"),
            startup_timeout: Duration::from_secs(15),
            inflight_limit: 8,
            responses: Default::default(),
            resource_guard: None,
            inflight: inflight.clone(),
            admission: Arc::new(Mutex::new(())),
            sessions: Arc::new(Mutex::new(crate::session::Sessions::new(
                3,
                Duration::from_secs(300),
            ))),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let proxy_task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut first = client.post(&endpoint).send().await.unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        assert!(first.chunk().await.unwrap().is_some());
        assert_eq!(inflight.available_permits(), 0);
        assert_eq!(
            client.post(&endpoint).send().await.unwrap().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        drop(first);
        tokio::time::timeout(Duration::from_secs(3), async {
            while inflight.available_permits() == 0 {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let next = client.post(&endpoint).send().await.unwrap();
        assert_eq!(next.status(), StatusCode::OK);
        drop(next);
        proxy_task.abort();
        backend_task.abort();
        let _ = proxy_task.await;
        let _ = backend_task.await;
    }

    #[tokio::test]
    async fn reused_backend_id_never_revives_old_client_session() {
        let backend = Router::new().route(
            "/mcp",
            any(|headers: HeaderMap| async move {
                let body = headers
                    .get("mcp-session-id")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("init")
                    .to_owned();
                Response::builder()
                    .header("mcp-session-id", "reused")
                    .body(Body::from(body))
                    .unwrap()
            }),
        );
        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let backend_task =
            tokio::spawn(async move { axum::serve(upstream, backend).await.unwrap() });
        let engine = Engine::new("/bin/sleep".into(), vec!["60".into()], Duration::ZERO);
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let app = router(Proxy {
            engine: engine.clone(),
            client: client.clone(),
            upstream: format!("http://{upstream_addr}/mcp"),
            startup_timeout: Duration::from_secs(15),
            inflight_limit: 8,
            responses: Default::default(),
            resource_guard: None,
            inflight: Arc::new(tokio::sync::Semaphore::new(8)),
            admission: Arc::new(Mutex::new(())),
            sessions: Arc::new(Mutex::new(crate::session::Sessions::new(
                3,
                Duration::from_secs(300),
            ))),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let proxy_task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let first = client.post(&endpoint).send().await.unwrap();
        let old = first.headers()["mcp-session-id"]
            .to_str()
            .unwrap()
            .to_owned();
        assert_ne!(old, "reused");
        assert_eq!(first.text().await.unwrap(), "init");
        let live = client
            .post(&endpoint)
            .header("mcp-session-id", &old)
            .send()
            .await
            .unwrap();
        assert_eq!(live.headers()["mcp-session-id"], old.as_str());
        assert_eq!(live.text().await.unwrap(), "reused");
        let deleted = client
            .delete(&endpoint)
            .header("mcp-session-id", &old)
            .send()
            .await
            .unwrap();
        assert!(deleted.status().is_success());
        let _ = deleted.bytes().await.unwrap();
        let fresh = client.post(&endpoint).send().await.unwrap();
        let new = fresh.headers()["mcp-session-id"]
            .to_str()
            .unwrap()
            .to_owned();
        assert_ne!(old, new);
        let _ = fresh.bytes().await.unwrap();
        assert_eq!(
            client
                .post(&endpoint)
                .header("mcp-session-id", &old)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
        let fresh_call = client
            .post(&endpoint)
            .header("mcp-session-id", &new)
            .send()
            .await
            .unwrap();
        assert_eq!(fresh_call.text().await.unwrap(), "reused");
        proxy_task.abort();
        backend_task.abort();
        let _ = proxy_task.await;
        let _ = backend_task.await;
    }

    #[tokio::test]
    async fn concurrent_http_admission_rejects_before_upstream() {
        let count = Arc::new(AtomicUsize::new(0));
        let backend = Router::new().route(
            "/mcp",
            any({
                let count = count.clone();
                move || {
                    let count = count.clone();
                    async move {
                        let id = count.fetch_add(1, Ordering::SeqCst);
                        sleep(Duration::from_millis(20)).await;
                        Response::builder()
                            .header("mcp-session-id", format!("test-{id}"))
                            .body(Body::from("ok"))
                            .unwrap()
                    }
                }
            }),
        );
        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let backend_task =
            tokio::spawn(async move { axum::serve(upstream, backend).await.unwrap() });
        let engine = Engine::new("/bin/sleep".into(), vec!["60".into()], Duration::ZERO);
        let sessions = Arc::new(Mutex::new(crate::session::Sessions::new(
            3,
            Duration::from_secs(300),
        )));
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let app = router(Proxy {
            engine: engine.clone(),
            client: client.clone(),
            upstream: format!("http://{upstream_addr}/mcp"),
            startup_timeout: Duration::from_secs(15),
            inflight_limit: 8,
            responses: Default::default(),
            resource_guard: None,
            inflight: Arc::new(tokio::sync::Semaphore::new(8)),
            admission: Arc::new(Mutex::new(())),
            sessions: sessions.clone(),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let proxy_task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let requests = (0..8).map(|_| {
            let client = client.clone();
            let endpoint = endpoint.clone();
            async move {
                let response = client.post(endpoint).body("{}").send().await.unwrap();
                let status = response.status();
                let _ = response.bytes().await.unwrap();
                status
            }
        });
        let statuses = futures_util::future::join_all(requests).await;
        assert_eq!(statuses.iter().filter(|&&s| s == StatusCode::OK).count(), 3);
        assert_eq!(
            statuses
                .iter()
                .filter(|&&s| s == StatusCode::TOO_MANY_REQUESTS)
                .count(),
            5
        );
        assert_eq!(count.load(Ordering::SeqCst), 3);
        assert!(!engine.reap_idle().await.unwrap());
        proxy_task.abort();
        backend_task.abort();
        let _ = proxy_task.await;
        let _ = backend_task.await;
        sessions.lock().await.retain_generation(u64::MAX);
    }
}

#[cfg(test)]
mod crash_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[tokio::test]
    async fn backend_crash_rejects_old_session_without_upstream_call() {
        let calls = Arc::new(AtomicUsize::new(0));
        let backend = Router::new().route(
            "/mcp",
            any({
                let calls = calls.clone();
                move || {
                    let calls = calls.clone();
                    async move {
                        let id = calls.fetch_add(1, Ordering::SeqCst);
                        Response::builder()
                            .header("mcp-session-id", format!("backend-{id}"))
                            .body(Body::from("ok"))
                            .unwrap()
                    }
                }
            }),
        );
        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let backend_task =
            tokio::spawn(async move { axum::serve(upstream, backend).await.unwrap() });
        let engine = Engine::new("/bin/sleep".into(), vec!["60".into()], Duration::ZERO);
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let app = router(Proxy {
            engine: engine.clone(),
            client: client.clone(),
            upstream: format!("http://{upstream_addr}/mcp"),
            startup_timeout: Duration::from_secs(15),
            inflight_limit: 8,
            responses: Default::default(),
            resource_guard: None,
            inflight: Arc::new(tokio::sync::Semaphore::new(8)),
            admission: Arc::new(tokio::sync::Mutex::new(())),
            sessions: Arc::new(tokio::sync::Mutex::new(crate::session::Sessions::new(
                1,
                Duration::from_secs(300),
            ))),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let proxy_task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let first = client.post(&endpoint).body("{}").send().await.unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let old = first.headers()["mcp-session-id"]
            .to_str()
            .unwrap()
            .to_owned();
        let _ = first.bytes().await.unwrap();
        let generation = engine.generation().await.unwrap();

        engine.kill_child_for_test().await;
        let stale = client
            .post(&endpoint)
            .header("mcp-session-id", &old)
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(stale.status(), StatusCode::NOT_FOUND);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_ne!(engine.generation().await.unwrap(), generation);

        // The crashed session no longer occupies the only admission slot.
        let fresh = client.post(&endpoint).body("{}").send().await.unwrap();
        assert_eq!(fresh.status(), StatusCode::OK);
        let new = fresh.headers()["mcp-session-id"]
            .to_str()
            .unwrap()
            .to_owned();
        let _ = fresh.bytes().await.unwrap();
        assert_ne!(new, old);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let retry_old = client
            .post(&endpoint)
            .header("mcp-session-id", &old)
            .send()
            .await
            .unwrap();
        assert_eq!(retry_old.status(), StatusCode::NOT_FOUND);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        proxy_task.abort();
        backend_task.abort();
        let _ = proxy_task.await;
        let _ = backend_task.await;
    }
}

#[cfg(test)]
mod watchdog_tests {
    use super::*;
    #[tokio::test]
    async fn two_http_header_timeouts_recycle_only_managed_backend() {
        let backend = Router::new().route(
            "/mcp",
            any(|| async {
                sleep(Duration::from_secs(2)).await;
                "late"
            }),
        );
        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let backend_task =
            tokio::spawn(async move { axum::serve(upstream, backend).await.unwrap() });
        let engine = Engine::new("/bin/sleep".into(), vec!["60".into()], Duration::ZERO);
        let original = engine.acquire().await.unwrap();
        let generation = original.generation;
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_millis(150))
            .build()
            .unwrap();
        let app = router(Proxy {
            engine: engine.clone(),
            client,
            upstream: format!("http://{upstream_addr}/mcp"),
            startup_timeout: Duration::from_secs(15),
            inflight_limit: 8,
            responses: Default::default(),
            resource_guard: None,
            inflight: Arc::new(tokio::sync::Semaphore::new(8)),
            admission: Arc::new(tokio::sync::Mutex::new(())),
            sessions: Arc::new(tokio::sync::Mutex::new(crate::session::Sessions::new(
                3,
                Duration::from_secs(300),
            ))),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
        let proxy_task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let caller = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        for i in 0..2 {
            let response = caller.post(&endpoint).body("{}").send().await.unwrap();
            assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
            if i == 0 {
                assert_eq!(engine.generation().await.unwrap(), generation);
            }
        }
        assert_ne!(engine.generation().await.unwrap(), generation);
        let fresh = engine.acquire().await.unwrap();
        assert_ne!(fresh.generation, generation);
        proxy_task.abort();
        backend_task.abort();
        let _ = proxy_task.await;
        let _ = backend_task.await;
    }
}

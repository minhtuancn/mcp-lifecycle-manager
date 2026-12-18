use crate::lifecycle::Engine;
use axum::{
    Router,
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, Method, StatusCode},
    response::Response,
    routing::any,
};
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, sleep};

#[derive(Clone)]
pub struct Proxy {
    pub engine: Arc<Engine>,
    pub client: reqwest::Client,
    pub upstream: String,
    pub admission: Arc<tokio::sync::Mutex<()>>,
    pub sessions: Arc<tokio::sync::Mutex<crate::session::Sessions>>,
}
pub fn router(state: Proxy) -> Router {
    Router::new().route("/mcp", any(forward)).with_state(state)
}
async fn forward(
    State(s): State<Proxy>,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, StatusCode> {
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
    if let Some(id) = &session_id
        && !s.sessions.lock().await.touch(id)
    {
        return Err(StatusCode::NOT_FOUND);
    }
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
    let deadline = Instant::now() + Duration::from_secs(15);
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
        "mcp-session-id",
        "mcp-protocol-version",
        "last-event-id",
    ] {
        if let Some(value) = headers.get(name) {
            req = req.header(name, value);
        }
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
            if s.sessions.lock().await.insert(id, session_lease).is_err() {
                return Err(StatusCode::TOO_MANY_REQUESTS);
            }
        }
    } else if response.status() == StatusCode::NOT_FOUND
        && let Some(id) = &session_id
    {
        s.sessions.lock().await.remove(id);
    }
    let mut builder = Response::builder().status(response.status());
    for name in ["content-type", "mcp-session-id", "cache-control"] {
        if let Some(value) = response.headers().get(name) {
            builder = builder.header(name, value);
        }
    }
    // Hold the lease until the downstream body is consumed or dropped.
    let stream = futures_util::stream::unfold(Some((response, lease)), |state| async move {
        let (mut response, lease) = state?;
        match response.chunk().await {
            Ok(Some(bytes)) => Some((Ok(bytes), Some((response, lease)))),
            Ok(None) => None,
            Err(e) => Some((Err(e), None)),
        }
    });
    builder
        .body(Body::from_stream(stream))
        .map_err(|_| StatusCode::BAD_GATEWAY)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Mutex;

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
        for i in 0..3 {
            sessions.lock().await.remove(&format!("test-{i}"));
        }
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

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
    if let Some(id) = &session_id {
        if !s.sessions.lock().await.touch(id) {
            return Err(StatusCode::NOT_FOUND);
        }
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
            return Err(StatusCode::GATEWAY_TIMEOUT);
        }
        sleep(Duration::from_millis(100)).await;
    }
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
    let response = req.send().await.map_err(|_| StatusCode::BAD_GATEWAY)?;
    if response.status().is_success() {
        if deleting {
            if let Some(id) = &session_id {
                s.sessions.lock().await.remove(id);
            }
        } else if session_id.is_none() {
            if let Some(id) = response.headers().get("mcp-session-id") {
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
        }
    } else if response.status() == StatusCode::NOT_FOUND {
        if let Some(id) = &session_id {
            s.sessions.lock().await.remove(id);
        }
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

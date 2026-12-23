use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderName, HeaderValue, Request, Response, StatusCode};
use axum::routing::any;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tracing::debug;

use crate::error::Result;
use crate::workerd::{ForwardRequest, WorkerdBackend};

#[derive(Clone)]
struct ProxyState {
    task_id: String,
    backend: Arc<dyn WorkerdBackend>,
}

/// Spawns a per-task HTTP ingress proxy on the given `TcpListener`.
///
/// On Linux with K3s/containerd, this `TcpListener` is created inside the Pod's
/// Network Namespace via `setns` (so it binds directly to the Pod IP + containerPort).
/// On macOS / local dev, it binds to `127.0.0.1:0` so each logical Pod gets its own port.
pub async fn spawn_task_proxy(
    task_id: String,
    listener: TcpListener,
    backend: Arc<dyn WorkerdBackend>,
) -> Result<(SocketAddr, oneshot::Sender<()>)> {
    let local_addr = listener.local_addr()?;
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    let state = ProxyState {
        task_id: task_id.clone(),
        backend,
    };

    let app = Router::new()
        .route("/", any(proxy_handler))
        .route("/{*path}", any(proxy_handler))
        .with_state(state);

    tokio::spawn(async move {
        let server = axum::serve(listener, app).with_graceful_shutdown(async move {
            let _ = shutdown_rx.await;
        });
        if let Err(err) = server.await {
            debug!(task_id = %task_id, "task proxy stopped with error: {err}");
        }
    });

    Ok((local_addr, shutdown_tx))
}

async fn proxy_handler(State(state): State<ProxyState>, req: Request<Body>) -> Response<Body> {
    let method = req.method().to_string();
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());

    let headers = req
        .headers()
        .iter()
        .filter_map(|(k, v)| {
            v.to_str()
                .ok()
                .map(|val| (k.as_str().to_string(), val.to_string()))
        })
        .collect();

    let body_bytes = match axum::body::to_bytes(req.into_body(), 10 * 1024 * 1024).await {
        Ok(b) => b.to_vec(),
        Err(_) => {
            return Response::builder()
                .status(StatusCode::PAYLOAD_TOO_LARGE)
                .body(Body::from("request body too large"))
                .unwrap();
        }
    };

    let forward_req = ForwardRequest {
        method,
        path_and_query,
        headers,
        body: body_bytes,
    };

    match state.backend.dispatch_http(&state.task_id, forward_req).await {
        Ok(resp) => {
            let mut builder = Response::builder()
                .status(StatusCode::from_u16(resp.status).unwrap_or(StatusCode::BAD_GATEWAY));
            for (k, v) in resp.headers {
                if let (Ok(name), Ok(val)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(&v),
                ) {
                    builder = builder.header(name, val);
                }
            }
            builder.body(Body::from(resp.body)).unwrap()
        }
        Err(err) => Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Body::from(format!("shim proxy error: {err}")))
            .unwrap(),
    }
}

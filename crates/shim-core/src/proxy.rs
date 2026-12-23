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

/// Spawns a streaming per-task HTTP ingress proxy on the given `TcpListener`.
///
/// On Linux with K3s/containerd, this `TcpListener` is created inside the Pod's
/// Network Namespace via `setns` (binding directly to the Pod IP + containerPort).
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

fn is_hop_by_hop_header(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

fn connection_header_tokens(headers: &axum::http::HeaderMap) -> Vec<String> {
    headers
        .get_all("connection")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .map(|tok| tok.trim().to_ascii_lowercase())
        .filter(|tok| !tok.is_empty())
        .collect()
}

async fn proxy_handler(State(state): State<ProxyState>, req: Request<Body>) -> Response<Body> {
    let method = req.method().to_string();
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());

    let extra_hop = connection_header_tokens(req.headers());
    let headers = req
        .headers()
        .iter()
        .filter_map(|(k, v)| {
            let name = k.as_str();
            if is_hop_by_hop_header(name)
                || name.eq_ignore_ascii_case("x-workerd-task-id")
                || extra_hop.iter().any(|h| h.eq_ignore_ascii_case(name))
            {
                return None;
            }
            v.to_str()
                .ok()
                .map(|val| (name.to_string(), val.to_string()))
        })
        .collect();

    let forward_req = ForwardRequest {
        method,
        path_and_query,
        headers,
        body: req.into_body(),
    };

    match state
        .backend
        .dispatch_http(&state.task_id, forward_req)
        .await
    {
        Ok(resp) => {
            let mut builder = Response::builder()
                .status(StatusCode::from_u16(resp.status).unwrap_or(StatusCode::BAD_GATEWAY));
            for (k, v) in resp.headers {
                if is_hop_by_hop_header(&k) {
                    continue;
                }
                if let (Ok(name), Ok(val)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(&v),
                ) {
                    builder = builder.header(name, val);
                }
            }
            builder.body(resp.body).unwrap()
        }
        Err(err) => Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Body::from(format!("shim proxy error: {err}")))
            .unwrap(),
    }
}

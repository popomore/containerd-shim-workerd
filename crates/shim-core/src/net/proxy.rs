use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderName, HeaderValue, Request, Response, StatusCode, header};
use axum::routing::any;
#[cfg(unix)]
use http_body_util::BodyExt;
#[cfg(unix)]
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::sync::oneshot;
use tracing::debug;

use crate::consts::protocol;
use crate::error::Result;
use crate::runtime::workerd::{ForwardRequest, WorkerdBackend};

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
        let server = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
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

async fn proxy_handler(
    State(state): State<ProxyState>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    mut req: Request<Body>,
) -> Response<Body> {
    if !req.headers().contains_key(protocol::HEADER_X_FORWARDED_FOR)
        && let Ok(val) = HeaderValue::from_str(&peer_addr.ip().to_string())
    {
        req.headers_mut()
            .insert(protocol::HEADER_X_FORWARDED_FOR, val);
    }
    if !req
        .headers()
        .contains_key(protocol::HEADER_X_FORWARDED_PROTO)
    {
        req.headers_mut().insert(
            protocol::HEADER_X_FORWARDED_PROTO,
            HeaderValue::from_static("http"),
        );
    }

    #[cfg(unix)]
    if req.headers().contains_key(header::UPGRADE)
        && let Some(sock_path) = state.backend.upgrade_socket_path()
    {
        return handle_inbound_upgrade(&state.task_id, &sock_path, &mut req).await;
    }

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
                || name.eq_ignore_ascii_case(protocol::HEADER_TASK_ID)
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

#[cfg(unix)]
async fn handle_inbound_upgrade(
    task_id: &str,
    sock_path: &std::path::Path,
    req: &mut Request<Body>,
) -> Response<Body> {
    let client_upgrade = hyper::upgrade::on(&mut *req);

    let stream = match UnixStream::connect(sock_path).await {
        Ok(s) => s,
        Err(e) => {
            return Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Body::from(format!("workerd socket connect error: {e}")))
                .unwrap();
        }
    };

    let (mut sender, conn) = match hyper::client::conn::http1::handshake(TokioIo::new(stream)).await
    {
        Ok(pair) => pair,
        Err(e) => {
            return Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Body::from(format!("workerd upgrade handshake error: {e}")))
                .unwrap();
        }
    };
    tokio::spawn(async move {
        if let Err(e) = conn.with_upgrades().await {
            debug!("inbound upgrade connection ended: {e}");
        }
    });

    let pq = req
        .uri()
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/");
    let mut builder = hyper::Request::builder()
        .method(req.method().clone())
        .uri(pq)
        .header(protocol::HEADER_TASK_ID, task_id);

    for (k, v) in req.headers() {
        let name = k.as_str();
        if name.eq_ignore_ascii_case(protocol::HEADER_TASK_ID) {
            continue;
        }
        if is_hop_by_hop_header(name)
            && !name.eq_ignore_ascii_case("connection")
            && !name.eq_ignore_ascii_case("upgrade")
        {
            continue;
        }
        builder = builder.header(k, v);
    }

    let Ok(upstream_req) = builder.body(Body::empty()) else {
        return Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Body::from("invalid upgrade request"))
            .unwrap();
    };

    match sender.send_request(upstream_req).await {
        Ok(mut resp) if resp.status() == StatusCode::SWITCHING_PROTOCOLS => {
            let mut out = Response::builder().status(StatusCode::SWITCHING_PROTOCOLS);
            for (k, v) in resp.headers() {
                out = out.header(k, v);
            }
            let upstream_upgrade = hyper::upgrade::on(&mut resp);
            let tid = task_id.to_string();
            tokio::spawn(async move {
                match tokio::try_join!(client_upgrade, upstream_upgrade) {
                    Ok((client_io, upstream_io)) => {
                        let mut c = TokioIo::new(client_io);
                        let mut u = TokioIo::new(upstream_io);
                        let _ = tokio::io::copy_bidirectional(&mut c, &mut u).await;
                    }
                    Err(e) => debug!(task_id = %tid, "inbound upgrade bridge error: {e}"),
                }
            });
            out.body(Body::empty()).unwrap()
        }
        Ok(resp) => {
            let mut out = Response::builder().status(resp.status());
            for (k, v) in resp.headers() {
                if !is_hop_by_hop_header(k.as_str()) {
                    out = out.header(k, v);
                }
            }
            out.body(Body::new(resp.into_body().map_err(std::io::Error::other)))
                .unwrap()
        }
        Err(e) => Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Body::from(format!("workerd upgrade error: {e}")))
            .unwrap(),
    }
}

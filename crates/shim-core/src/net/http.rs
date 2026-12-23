//! Shared HTTP client and proxy utilities built on `hyper` / `hyper-util`.
//!
//! Provides a single unified HTTP client stack across the entire shim:
//! - [`UnixHttpClient`] for Shim ↔ `workerd` control/data plane over Unix Domain Sockets;
//! - RFC 9110 hop-by-hop header filtering (`is_hop_by_hop`, `connection_header_tokens`);
//! - Bidirectional `101 Switching Protocols` WebSocket upgrade bridging (`spawn_upgrade_bridge`).

use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, Response, StatusCode, Uri};
use hyper::upgrade::OnUpgrade;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::{Connected, Connection};
use hyper_util::rt::{TokioExecutor, TokioIo};
#[cfg(unix)]
use tokio::net::UnixStream;
use tower_service::Service;
use tracing::debug;

#[cfg(unix)]
pub struct UnixStreamConn(TokioIo<UnixStream>);

#[cfg(unix)]
impl hyper::rt::Read for UnixStreamConn {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_read(cx, buf)
    }
}

#[cfg(unix)]
impl hyper::rt::Write for UnixStreamConn {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
    }
}

#[cfg(unix)]
impl Connection for UnixStreamConn {
    fn connected(&self) -> Connected {
        Connected::new()
    }
}

/// `tower_service::Service<Uri>` connector dialing a local Unix Domain Socket.
#[cfg(unix)]
#[derive(Clone)]
pub struct UnixSocketConnector {
    socket_path: PathBuf,
}

#[cfg(unix)]
impl Service<Uri> for UnixSocketConnector {
    type Response = UnixStreamConn;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _dst: Uri) -> Self::Future {
        let path = self.socket_path.clone();
        Box::pin(async move {
            let stream = tokio::time::timeout(Duration::from_secs(5), UnixStream::connect(&path))
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "unix socket connect timeout")
                })??;
            Ok(UnixStreamConn(TokioIo::new(stream)))
        })
    }
}

#[cfg(unix)]
pub type UnixHttpClient = Client<UnixSocketConnector, Body>;

/// Builds a pooled `hyper-util` HTTP client talking to a local Unix Domain Socket.
/// Never auto-follows `3xx` redirects and preserves caller-supplied `Host` headers.
#[cfg(unix)]
pub fn build_unix_http_client(socket_path: PathBuf) -> UnixHttpClient {
    Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(60))
        .pool_max_idle_per_host(16)
        .build(UnixSocketConnector { socket_path })
}

/// Returns `true` for RFC 9110 hop-by-hop headers.
/// When `preserve_upgrade` is `true`, `Connection` and `Upgrade` are retained for `101` handshakes.
pub fn is_hop_by_hop(name: &str, preserve_upgrade: bool) -> bool {
    let lower = name.to_ascii_lowercase();
    if preserve_upgrade && matches!(lower.as_str(), "connection" | "upgrade") {
        return false;
    }
    matches!(
        lower.as_str(),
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

/// Extracts custom hop-by-hop header names nominated by the `Connection` header.
pub fn connection_header_tokens(headers: &HeaderMap) -> Vec<String> {
    headers
        .get_all("connection")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .map(|tok| tok.trim().to_ascii_lowercase())
        .filter(|tok| !tok.is_empty())
        .collect()
}

/// Spawns a background task bridging two upgraded HTTP/1.1 streams (`101 Switching Protocols`).
pub fn spawn_upgrade_bridge(
    direction: &'static str,
    task_id: String,
    client_upgrade: OnUpgrade,
    upstream_upgrade: OnUpgrade,
) {
    tokio::spawn(async move {
        match tokio::try_join!(client_upgrade, upstream_upgrade) {
            Ok((client_io, upstream_io)) => {
                let mut c = TokioIo::new(client_io);
                let mut u = TokioIo::new(upstream_io);
                let _ = tokio::io::copy_bidirectional(&mut c, &mut u).await;
            }
            Err(e) => debug!(task_id = %task_id, "{direction} upgrade bridge error: {e}"),
        }
    });
}

pub fn text_response(status: StatusCode, msg: &str) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "text/plain; charset=utf-8")
        .body(Body::from(msg.to_string()))
        .unwrap()
}

/// Plain HTTP client helper for tests (uses the same `hyper-util` stack as production).
#[cfg(test)]
pub fn build_test_http_client() -> Client<hyper_util::client::legacy::connect::HttpConnector, Body>
{
    Client::builder(TokioExecutor::new()).build_http()
}

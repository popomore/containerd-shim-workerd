use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path as AxumPath, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, header};
use axum::routing::{get, post};
use tokio::net::TcpListener;
use tokio::sync::RwLock;

use crate::error::Result;

/// Maps each `task_id` to its canonical static assets root directory inside the mounted rootfs.
#[derive(Debug, Default, Clone)]
pub struct AssetRouter {
    roots: Arc<RwLock<HashMap<String, PathBuf>>>,
}

impl AssetRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register(&self, task_id: String, root: PathBuf) {
        if let Ok(canon) = std::fs::canonicalize(&root) {
            self.roots.write().await.insert(task_id, canon);
        }
    }

    pub async fn remove(&self, task_id: &str) {
        self.roots.write().await.remove(task_id);
    }
}

/// Maps `(task_id, binding_name)` to a PVC-backed local directory for R2 bindings.
#[derive(Debug, Default, Clone)]
pub struct R2Router {
    buckets: Arc<RwLock<HashMap<(String, String), PathBuf>>>,
}

impl R2Router {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register_all(&self, task_id: &str, mounts: &BTreeMap<String, PathBuf>) {
        let mut guard = self.buckets.write().await;
        for (binding, path) in mounts {
            let _ = std::fs::create_dir_all(path);
            let target = std::fs::canonicalize(path).unwrap_or_else(|_| path.clone());
            guard.insert((task_id.to_string(), binding.clone()), target);
        }
    }

    pub async fn remove_task(&self, task_id: &str) {
        self.buckets
            .write()
            .await
            .retain(|(tid, _), _| tid != task_id);
    }
}

/// Stores per-task outbound routing metadata (such as Pod `/etc/resolv.conf` for CoreDNS).
#[derive(Debug, Default, Clone)]
pub struct OutboundRouter {
    resolv_confs: Arc<RwLock<HashMap<String, PathBuf>>>,
}

impl OutboundRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register(&self, task_id: String, resolv_conf: Option<PathBuf>) {
        if let Some(p) = resolv_conf {
            self.resolv_confs.write().await.insert(task_id, p);
        }
    }

    pub async fn remove(&self, task_id: &str) {
        self.resolv_confs.write().await.remove(task_id);
    }
}

#[derive(Clone)]
struct InternalState {
    control_token: String,
    assets: AssetRouter,
    r2: R2Router,
    outbound: OutboundRouter,
    http_client: reqwest::Client,
}

/// Spawns the shim-local internal HTTP service used by `workerd`'s embedded Host Dispatcher
/// for per-Pod Static `ASSETS`, PVC-backed `R2` bindings, and outbound HTTP proxying.
pub async fn spawn_internal_service(
    control_token: String,
    assets: AssetRouter,
    r2: R2Router,
    outbound: OutboundRouter,
) -> Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;

    let http_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("internal outbound reqwest client");

    let state = InternalState {
        control_token,
        assets,
        r2,
        outbound,
        http_client,
    };

    let app = Router::new()
        .route(
            "/_internal/assets/{task_id}",
            get(serve_asset_root).head(serve_asset_root),
        )
        .route(
            "/_internal/assets/{task_id}/",
            get(serve_asset_root).head(serve_asset_root),
        )
        .route(
            "/_internal/assets/{task_id}/{*rel_path}",
            get(serve_asset_path).head(serve_asset_path),
        )
        .route(
            "/_internal/r2/{task_id}/{binding}/{*key}",
            get(r2_handler)
                .head(r2_handler)
                .put(r2_handler)
                .delete(r2_handler),
        )
        .route("/_internal/outbound/{task_id}", post(outbound_handler))
        .with_state(state);

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    Ok(addr)
}

fn check_auth(headers: &HeaderMap, expected_token: &str) -> bool {
    let expected = format!("Bearer {expected_token}");
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(|v| v == expected)
        .unwrap_or(false)
}

async fn serve_asset_root(
    State(state): State<InternalState>,
    method: Method,
    headers: HeaderMap,
    AxumPath(task_id): AxumPath<String>,
) -> Response<Body> {
    serve_asset_inner(state, method, headers, task_id, String::new()).await
}

async fn serve_asset_path(
    State(state): State<InternalState>,
    method: Method,
    headers: HeaderMap,
    AxumPath((task_id, rel_path)): AxumPath<(String, String)>,
) -> Response<Body> {
    serve_asset_inner(state, method, headers, task_id, rel_path).await
}

async fn serve_asset_inner(
    state: InternalState,
    method: Method,
    headers: HeaderMap,
    task_id: String,
    rel_path: String,
) -> Response<Body> {
    if !check_auth(&headers, &state.control_token) {
        return simple_response(StatusCode::UNAUTHORIZED, "unauthorized");
    }

    let Some(root) = state.assets.roots.read().await.get(&task_id).cloned() else {
        return simple_response(StatusCode::NOT_FOUND, "assets not configured");
    };

    let rel = rel_path.trim_start_matches('/');
    let mut candidate = if rel.is_empty() {
        root.join("index.html")
    } else {
        root.join(rel)
    };
    if candidate.is_dir() {
        candidate = candidate.join("index.html");
    }

    let Ok(canon) = std::fs::canonicalize(&candidate) else {
        return simple_response(StatusCode::NOT_FOUND, "not found");
    };
    if !canon.starts_with(&root) || !canon.is_file() {
        return simple_response(StatusCode::FORBIDDEN, "forbidden");
    }

    let content_type = mime_for_path(&canon);
    if method == Method::HEAD {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, HeaderValue::from_static(content_type))
            .body(Body::empty())
            .unwrap();
    }

    match tokio::fs::read(&canon).await {
        Ok(bytes) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, HeaderValue::from_static(content_type))
            .body(Body::from(bytes))
            .unwrap(),
        Err(_) => simple_response(StatusCode::INTERNAL_SERVER_ERROR, "read failed"),
    }
}

/// Local-disk R2-compatible handler (`HEAD`, `GET`, `PUT`, `DELETE`) backed by the Pod's PVC.
async fn r2_handler(
    State(state): State<InternalState>,
    AxumPath((task_id, binding, key)): AxumPath<(String, String, String)>,
    req: Request<Body>,
) -> Response<Body> {
    if !check_auth(req.headers(), &state.control_token) {
        return simple_response(StatusCode::UNAUTHORIZED, "unauthorized");
    }

    let Some(root) = state
        .r2
        .buckets
        .read()
        .await
        .get(&(task_id, binding))
        .cloned()
    else {
        return simple_response(StatusCode::NOT_FOUND, "r2 binding not found");
    };

    let Some(target) = safe_join(&root, &key) else {
        return simple_response(StatusCode::FORBIDDEN, "invalid key");
    };

    match *req.method() {
        Method::HEAD => match tokio::fs::metadata(&target).await {
            Ok(meta) if meta.is_file() => Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_LENGTH, meta.len().to_string())
                .header(header::ETAG, format!("\"{}\"", meta.len()))
                .body(Body::empty())
                .unwrap(),
            _ => simple_response(StatusCode::NOT_FOUND, "not found"),
        },
        Method::GET => {
            let Ok(bytes) = tokio::fs::read(&target).await else {
                return simple_response(StatusCode::NOT_FOUND, "not found");
            };
            let total = bytes.len();
            // Optional simple byte-range support ("bytes=start-end")
            if let Some(range_hdr) = req.headers().get(header::RANGE).and_then(|v| v.to_str().ok())
                && let Some((start, end)) = parse_byte_range(range_hdr, total)
            {
                let slice = bytes[start..=end].to_vec();
                return Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_LENGTH, slice.len().to_string())
                    .header(
                        header::CONTENT_RANGE,
                        format!("bytes {start}-{end}/{total}"),
                    )
                    .header(header::ETAG, format!("\"{total}\""))
                    .body(Body::from(slice))
                    .unwrap();
            }
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_LENGTH, total.to_string())
                .header(header::ETAG, format!("\"{total}\""))
                .body(Body::from(bytes))
                .unwrap()
        }
        Method::PUT => {
            let Ok(bytes) = axum::body::to_bytes(req.into_body(), 128 * 1024 * 1024).await else {
                return simple_response(StatusCode::PAYLOAD_TOO_LARGE, "object too large");
            };
            if let Some(parent) = target.parent()
                && tokio::fs::create_dir_all(parent).await.is_err()
            {
                return simple_response(StatusCode::INTERNAL_SERVER_ERROR, "mkdir failed");
            }
            let len = bytes.len();
            if tokio::fs::write(&target, &bytes).await.is_err() {
                return simple_response(StatusCode::INTERNAL_SERVER_ERROR, "write failed");
            }
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_LENGTH, len.to_string())
                .header(header::ETAG, format!("\"{len}\""))
                .body(Body::empty())
                .unwrap()
        }
        Method::DELETE => {
            let _ = tokio::fs::remove_file(&target).await;
            Response::builder()
                .status(StatusCode::NO_CONTENT)
                .body(Body::empty())
                .unwrap()
        }
        _ => simple_response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
    }
}

/// Outbound HTTP proxy handler for dynamic workers with `allowOutbound: true`.
/// Resolves Kubernetes cluster DNS names via the Pod's `/etc/resolv.conf` when present.
async fn outbound_handler(
    State(state): State<InternalState>,
    AxumPath(task_id): AxumPath<String>,
    req: Request<Body>,
) -> Response<Body> {
    if !check_auth(req.headers(), &state.control_token) {
        return simple_response(StatusCode::UNAUTHORIZED, "unauthorized");
    }

    let Some(target_url) = req
        .headers()
        .get("x-target-url")
        .and_then(|v| v.to_str().ok())
        .map(String::from)
    else {
        return simple_response(StatusCode::BAD_REQUEST, "missing x-target-url");
    };

    let target_method = req
        .headers()
        .get("x-target-method")
        .and_then(|v| v.to_str().ok())
        .and_then(|m| reqwest::Method::from_bytes(m.as_bytes()).ok())
        .unwrap_or(reqwest::Method::GET);

    let forward_headers: Vec<(String, String)> = req
        .headers()
        .iter()
        .filter(|(k, _)| {
            let name = k.as_str();
            !name.eq_ignore_ascii_case("authorization")
                && !name.eq_ignore_ascii_case("host")
                && !name.eq_ignore_ascii_case("x-target-url")
                && !name.eq_ignore_ascii_case("x-target-method")
        })
        .filter_map(|(k, v)| {
            v.to_str()
                .ok()
                .map(|val| (k.as_str().to_string(), val.to_string()))
        })
        .collect();

    let Ok(body_bytes) = axum::body::to_bytes(req.into_body(), 32 * 1024 * 1024).await else {
        return simple_response(StatusCode::PAYLOAD_TOO_LARGE, "body too large");
    };

    // If the Pod has a `/etc/resolv.conf` (Kubernetes CoreDNS), try resolving the host via it
    let resolv_conf = state.outbound.resolv_confs.read().await.get(&task_id).cloned();
    let client = if let (Some(rc), Ok(parsed)) = (resolv_conf, reqwest::Url::parse(&target_url))
        && let Some(host) = parsed.host_str()
        && host.parse::<IpAddr>().is_err()
        && let Some(ip) = resolve_via_resolv_conf(&rc, host).await
    {
        let port = parsed.port_or_known_default().unwrap_or(80);
        reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .resolve(host, SocketAddr::new(ip, port))
            .build()
            .unwrap_or_else(|_| state.http_client.clone())
    } else {
        state.http_client.clone()
    };

    let mut builder = client.request(target_method, &target_url).body(body_bytes.to_vec());
    for (k, v) in forward_headers {
        builder = builder.header(k, v);
    }

    match builder.send().await {
        Ok(resp) => {
            let mut out = Response::builder()
                .status(StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY));
            for (k, v) in resp.headers() {
                if let (Ok(name), Ok(val)) = (
                    HeaderName::from_bytes(k.as_str().as_bytes()),
                    HeaderValue::from_bytes(v.as_bytes()),
                ) {
                    out = out.header(name, val);
                }
            }
            let bytes = resp.bytes().await.unwrap_or_default();
            out.body(Body::from(bytes)).unwrap()
        }
        Err(err) => Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Body::from(format!("outbound proxy error: {err}")))
            .unwrap(),
    }
}

/// Minimal UDP DNS A-record lookup using the first `nameserver` in a Pod's `/etc/resolv.conf`.
async fn resolve_via_resolv_conf(resolv_conf: &Path, host: &str) -> Option<IpAddr> {
    let content = tokio::fs::read_to_string(resolv_conf).await.ok()?;
    let ns_ip: IpAddr = content
        .lines()
        .filter_map(|l| l.trim().strip_prefix("nameserver "))
        .find_map(|s| s.trim().parse().ok())?;

    let mut query = vec![
        0x12, 0x34, // Transaction ID
        0x01, 0x00, // Standard query, recursion desired
        0x00, 0x01, // QDCOUNT = 1
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    for label in host.trim_end_matches('.').split('.') {
        if label.is_empty() || label.len() > 63 {
            return None;
        }
        query.push(label.len() as u8);
        query.extend_from_slice(label.as_bytes());
    }
    query.extend_from_slice(&[0x00, 0x00, 0x01, 0x00, 0x01]); // QTYPE=A, QCLASS=IN

    let sock = tokio::net::UdpSocket::bind("0.0.0.0:0").await.ok()?;
    sock.send_to(&query, SocketAddr::new(ns_ip, 53)).await.ok()?;
    let mut buf = [0u8; 512];
    let (n, _) = tokio::time::timeout(Duration::from_secs(2), sock.recv_from(&mut buf))
        .await
        .ok()?
        .ok()?;
    parse_dns_first_a_record(&buf[..n])
}

fn parse_dns_first_a_record(pkt: &[u8]) -> Option<IpAddr> {
    if pkt.len() < 12 {
        return None;
    }
    let ancount = u16::from_be_bytes([pkt[6], pkt[7]]);
    if ancount == 0 {
        return None;
    }
    // Skip question section
    let mut idx = 12;
    while idx < pkt.len() && pkt[idx] != 0 {
        if pkt[idx] & 0xC0 == 0xC0 {
            idx += 2;
            break;
        }
        idx += 1 + pkt[idx] as usize;
    }
    if idx < pkt.len() && pkt[idx] == 0 {
        idx += 1;
    }
    idx += 4; // QTYPE + QCLASS

    for _ in 0..ancount {
        if idx >= pkt.len() {
            break;
        }
        if pkt[idx] & 0xC0 == 0xC0 {
            idx += 2;
        } else {
            while idx < pkt.len() && pkt[idx] != 0 {
                idx += 1 + pkt[idx] as usize;
            }
            idx += 1;
        }
        if idx + 10 > pkt.len() {
            break;
        }
        let rtype = u16::from_be_bytes([pkt[idx], pkt[idx + 1]]);
        let rdlen = u16::from_be_bytes([pkt[idx + 8], pkt[idx + 9]]) as usize;
        idx += 10;
        if rtype == 1 && rdlen == 4 && idx + 4 <= pkt.len() {
            return Some(IpAddr::V4(Ipv4Addr::new(
                pkt[idx],
                pkt[idx + 1],
                pkt[idx + 2],
                pkt[idx + 3],
            )));
        }
        idx += rdlen;
    }
    None
}

fn safe_join(root: &Path, key: &str) -> Option<PathBuf> {
    let mut path = root.to_path_buf();
    for comp in Path::new(key.trim_start_matches('/')).components() {
        match comp {
            std::path::Component::Normal(seg) => path.push(seg),
            _ => return None,
        }
    }
    if path == root { None } else { Some(path) }
}

fn parse_byte_range(header_val: &str, total: usize) -> Option<(usize, usize)> {
    if total == 0 {
        return None;
    }
    let spec = header_val.strip_prefix("bytes=")?;
    let (s, e) = spec.split_once('-')?;
    let start: usize = s.parse().ok()?;
    let end: usize = if e.is_empty() {
        total - 1
    } else {
        e.parse::<usize>().ok()?.min(total - 1)
    };
    if start <= end && start < total {
        Some((start, end))
    } else {
        None
    }
}

fn simple_response(status: StatusCode, msg: &'static str) -> Response<Body> {
    Response::builder()
        .status(status)
        .body(Body::from(msg))
        .unwrap()
}

fn mime_for_path(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()).unwrap_or("") {
        "html" | "htm" => "text/html; charset=utf-8",
        "js" | "mjs" | "cjs" => "application/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" => "application/json; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "ico" => "image/x-icon",
        "wasm" => "application/wasm",
        "woff2" => "font/woff2",
        "txt" | "md" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

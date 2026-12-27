//! Pod-aware outbound HTTP/HTTPS/WebSocket proxy (`globalOutbound`) over Unix Domain Socket.
//!
//! Architecture:
//! - **DNS**: Standard [`hickory_resolver::Resolver`] backed by [`PodNetnsRuntimeProvider`],
//!   parsing each Pod's mounted `/etc/resolv.conf` (CoreDNS, `search` domains, `ndots`, EDNS,
//!   LRU response cache, automatic UDP -> TCP `:53` fallback on `TC=1`) and `/etc/hosts`.
//! - **Socket Isolation**: All UDP/TCP sockets are created via [`crate::netns`], a dedicated
//!   RAII factory thread that enters the Pod's CNI NetNS only for the microsecond `socket()` /
//!   `bind()` syscall and strictly restores the host NetNS via `Drop`, while `connect().await`
//!   runs asynchronously on Tokio.
//! - **Connection Pooling**: Each active Pod owns a [`hyper_util::client::legacy::Client`]
//!   pooling Keep-Alive HTTP/1.1 and multiplexed ALPN HTTP/2 TLS connections, evicted on `Kill`.
//! - **WebSocket Upgrade**: Requests carrying `Upgrade` (`101 Switching Protocols`) are bridged
//!   bidirectionally via `hyper::upgrade::on` + `tokio::io::copy_bidirectional`.

use std::collections::HashMap;
#[cfg(unix)]
use std::fs;
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path as AxumPath, State};
use axum::http::{HeaderName, HeaderValue, Request, Response, StatusCode, Uri, header};
use axum::routing::{any, get};
use hickory_resolver::config::{LookupIpStrategy, NameServerConfig, ResolverConfig, ResolverOpts};
use hickory_resolver::net::runtime::iocompat::AsyncIoTokioAsStd;
use hickory_resolver::net::runtime::{RuntimeProvider, TokioHandle, TokioTime};
use hickory_resolver::proto::rr::Name;
use hickory_resolver::{Hosts, Resolver};
use http_body_util::BodyExt;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::{Connected, Connection};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::pki_types::ServerName;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::RwLock;
use tokio_rustls::TlsConnector;
use tower_service::Service;
use tracing::{debug, warn};

use crate::consts::protocol;
#[cfg(unix)]
use crate::error::Result;
use crate::net::http::{is_hop_by_hop, spawn_upgrade_bridge, text_response};
use crate::oci::task::{TaskNetworkContext, TaskStore};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

fn tls_connector(allow_h2: bool) -> TlsConnector {
    static H2_CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    static H1_CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();

    let build = |alpn: Vec<Vec<u8>>| {
        let mut root_store = rustls::RootCertStore::empty();
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("valid TLS protocol versions")
            .with_root_certificates(root_store)
            .with_no_client_auth();
        config.alpn_protocols = alpn;
        Arc::new(config)
    };

    let cfg = if allow_h2 {
        H2_CONFIG.get_or_init(|| build(vec![b"h2".to_vec(), b"http/1.1".to_vec()]))
    } else {
        H1_CONFIG.get_or_init(|| build(vec![b"http/1.1".to_vec()]))
    };
    TlsConnector::from(Arc::clone(cfg))
}

/// Custom `hickory-resolver` runtime provider that creates UDP and TCP DNS sockets
/// inside a Pod's CNI Network Namespace via [`crate::netns`].
#[derive(Clone)]
pub struct PodNetnsRuntimeProvider {
    handle: TokioHandle,
    netns_path: Option<PathBuf>,
}

impl PodNetnsRuntimeProvider {
    pub fn new(netns_path: Option<PathBuf>) -> Self {
        Self {
            handle: TokioHandle::default(),
            netns_path,
        }
    }
}

impl RuntimeProvider for PodNetnsRuntimeProvider {
    type Handle = TokioHandle;
    type Timer = TokioTime;
    type Udp = UdpSocket;
    type Tcp = AsyncIoTokioAsStd<TcpStream>;

    fn create_handle(&self) -> Self::Handle {
        self.handle.clone()
    }

    fn connect_tcp(
        &self,
        server_addr: SocketAddr,
        bind_addr: Option<SocketAddr>,
        wait_for: Option<Duration>,
    ) -> Pin<Box<dyn Send + Future<Output = io::Result<Self::Tcp>>>> {
        let netns = self.netns_path.clone();
        Box::pin(async move {
            let socket =
                crate::net::netns::new_tcp_socket(netns.as_deref(), server_addr.is_ipv6())?;
            if let Some(bind_addr) = bind_addr {
                socket.bind(bind_addr)?;
            }
            socket.set_nodelay(true)?;
            let wait = wait_for.unwrap_or(Duration::from_secs(5));
            match tokio::time::timeout(wait, socket.connect(server_addr)).await {
                Ok(Ok(stream)) => Ok(AsyncIoTokioAsStd(stream)),
                Ok(Err(e)) => Err(e),
                Err(_) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "DNS TCP connect timed out",
                )),
            }
        })
    }

    fn bind_udp(
        &self,
        local_addr: SocketAddr,
        _server_addr: SocketAddr,
    ) -> Pin<Box<dyn Send + Future<Output = io::Result<Self::Udp>>>> {
        let res = crate::net::netns::bind_udp_socket(self.netns_path.as_deref(), local_addr);
        Box::pin(std::future::ready(res))
    }
}

/// Parses a Unix `/etc/resolv.conf` file cross-platform using the standard `resolv-conf` crate.
pub fn parse_resolv_conf_bytes(data: &[u8]) -> Option<(ResolverConfig, ResolverOpts)> {
    let (parsed, _) = resolv_conf::Config::parse_with_errors(data);
    let nameservers: Vec<NameServerConfig> = parsed
        .nameservers
        .iter()
        .map(|ip| NameServerConfig::udp_and_tcp(ip.into()))
        .collect();
    if nameservers.is_empty() {
        return None;
    }
    let domain = parsed
        .get_system_domain()
        .and_then(|d| Name::from_str(d.as_str()).ok());
    let search: Vec<Name> = parsed
        .get_last_search_or_domain()
        .filter(|s| *s != "--")
        .filter_map(|s| Name::from_str_relaxed(s).ok())
        .collect();
    let config = ResolverConfig::from_parts(domain, search, nameservers);
    let mut opts = ResolverOpts::default();
    opts.ndots = parsed.ndots as usize;
    opts.timeout = Duration::from_secs(u64::from(parsed.timeout));
    opts.attempts = parsed.attempts as usize;
    opts.edns0 = parsed.edns0;
    opts.ip_strategy = LookupIpStrategy::Ipv4thenIpv6;
    Some((config, opts))
}

/// Builds a standard `hickory-resolver` instance from a Pod's `/etc/resolv.conf` and `/etc/hosts`.
pub fn build_pod_resolver(ctx: &TaskNetworkContext) -> Resolver<PodNetnsRuntimeProvider> {
    let netns = ctx
        .netns_path
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let provider = PodNetnsRuntimeProvider::new(netns);

    let (config, opts) = ctx
        .resolv_conf_path
        .as_deref()
        .and_then(|p| std::fs::read(p).ok())
        .and_then(|bytes| parse_resolv_conf_bytes(&bytes))
        .or_else(|| hickory_resolver::system_conf::read_system_conf().ok())
        .unwrap_or_else(|| (ResolverConfig::default(), ResolverOpts::default()));

    let mut builder = Resolver::builder_with_config(config, provider);
    *builder.options_mut() = opts;
    let mut resolver = builder.build().expect("build hickory resolver");

    if let Some(hosts_path) = ctx.hosts_path.as_deref()
        && let Ok(file) = std::fs::File::open(hosts_path)
    {
        let mut hosts = Hosts::default();
        if hosts.read_hosts_conf(file).is_ok() {
            resolver.set_hosts(Arc::new(hosts));
        }
    }

    resolver
}

/// Transport stream supporting both plain HTTP and TLS (HTTP/1.1 + ALPN HTTP/2) for `hyper-util`.
pub enum MaybeTlsStream {
    Plain(TokioIo<TcpStream>),
    Tls(Box<TokioIo<tokio_rustls::client::TlsStream<TcpStream>>>),
}

impl hyper::rt::Read for MaybeTlsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl hyper::rt::Write for MaybeTlsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

impl Connection for MaybeTlsStream {
    fn connected(&self) -> Connected {
        match self {
            Self::Plain(_) => Connected::new(),
            Self::Tls(tls) => {
                let (_, session) = tls.inner().get_ref();
                if session.alpn_protocol() == Some(b"h2") {
                    Connected::new().negotiated_h2()
                } else {
                    Connected::new()
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct PodNetnsConnector {
    netns_path: Option<PathBuf>,
    resolver: Arc<Resolver<PodNetnsRuntimeProvider>>,
}

impl PodNetnsConnector {
    async fn resolve_addrs(&self, host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, port)]);
        }
        let lookup = self
            .resolver
            .lookup_ip(host)
            .await
            .map_err(|e| io::Error::other(format!("dns lookup failed for '{host}': {e}")))?;
        let addrs: Vec<SocketAddr> = lookup.iter().map(|ip| SocketAddr::new(ip, port)).collect();
        if addrs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("no addresses resolved for '{host}'"),
            ));
        }
        Ok(addrs)
    }

    async fn connect_tcp(&self, host: &str, port: u16) -> io::Result<TcpStream> {
        let addrs = self.resolve_addrs(host, port).await?;
        let mut last_err = None;
        for addr in addrs {
            let sock =
                match crate::net::netns::new_tcp_socket(self.netns_path.as_deref(), addr.is_ipv6())
                {
                    Ok(s) => s,
                    Err(e) => {
                        last_err = Some(e);
                        continue;
                    }
                };
            let _ = sock.set_nodelay(true);
            match tokio::time::timeout(CONNECT_TIMEOUT, sock.connect(addr)).await {
                Ok(Ok(stream)) => return Ok(stream),
                Ok(Err(e)) => last_err = Some(e),
                Err(_) => {
                    last_err = Some(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("connect timeout to {addr}"),
                    ));
                }
            }
        }
        Err(last_err.unwrap_or_else(|| io::Error::other("no target addresses")))
    }
}

impl Service<Uri> for PodNetnsConnector {
    type Response = MaybeTlsStream;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, dst: Uri) -> Self::Future {
        let this = self.clone();
        Box::pin(async move {
            let scheme = dst.scheme_str().unwrap_or("http");
            let use_tls = match scheme {
                "http" => false,
                "https" => true,
                other => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("unsupported scheme: {other}"),
                    ));
                }
            };
            let host_raw = dst
                .host()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "URI missing host"))?;
            let host = host_raw.trim_start_matches('[').trim_end_matches(']');
            let port = dst.port_u16().unwrap_or(if use_tls { 443 } else { 80 });

            let tcp = this.connect_tcp(host, port).await?;
            if use_tls {
                let server_name = ServerName::try_from(host.to_string())
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
                let tls = tls_connector(true)
                    .connect(server_name, tcp)
                    .await
                    .map_err(io::Error::other)?;
                Ok(MaybeTlsStream::Tls(Box::new(TokioIo::new(tls))))
            } else {
                Ok(MaybeTlsStream::Plain(TokioIo::new(tcp)))
            }
        })
    }
}

pub struct PodOutboundPool {
    connector: PodNetnsConnector,
    client: Client<PodNetnsConnector, Body>,
}

impl PodOutboundPool {
    pub fn new(ctx: &TaskNetworkContext) -> Self {
        let netns_path = ctx
            .netns_path
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let resolver = Arc::new(build_pod_resolver(ctx));
        let connector = PodNetnsConnector {
            netns_path,
            resolver,
        };
        let client = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(8)
            .build(connector.clone());
        Self { connector, client }
    }
}

/// Registry of per-Pod pooled HTTP clients and `hickory-resolver` instances,
/// evicted immediately when a Pod stops or is deleted.
#[derive(Clone, Default)]
pub struct OutboundPoolRegistry {
    pools: Arc<RwLock<HashMap<String, Arc<PodOutboundPool>>>>,
}

impl OutboundPoolRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn get_or_create(
        &self,
        task_id: &str,
        ctx: &TaskNetworkContext,
    ) -> Arc<PodOutboundPool> {
        if let Some(existing) = self.pools.read().await.get(task_id) {
            return Arc::clone(existing);
        }
        let mut guard = self.pools.write().await;
        Arc::clone(
            guard
                .entry(task_id.to_string())
                .or_insert_with(|| Arc::new(PodOutboundPool::new(ctx))),
        )
    }

    pub async fn evict(&self, task_id: &str) {
        self.pools.write().await.remove(task_id);
    }
}

#[derive(Clone)]
#[allow(dead_code)]
struct OutboundState {
    tasks: TaskStore,
    pools: OutboundPoolRegistry,
    control_token: String,
}

/// Spawns the Pod-aware outbound HTTP/HTTPS/WebSocket proxy and internal lazy-bundle
/// loader endpoint on `socket_path` (mode `0600`).
#[cfg(unix)]
pub async fn spawn_outbound_proxy(
    socket_path: PathBuf,
    tasks: TaskStore,
    pools: OutboundPoolRegistry,
    control_token: String,
) -> Result<()> {
    let _ = fs::remove_file(&socket_path);
    let listener = UnixListener::bind(&socket_path)?;
    fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600))?;

    let app = Router::new()
        .route(protocol::ROUTE_BUNDLE, get(bundle_handler))
        .route("/", any(outbound_handler))
        .route("/{*path}", any(outbound_handler))
        .with_state(OutboundState {
            tasks,
            pools,
            control_token,
        });

    tokio::spawn(async move {
        if let Err(err) = axum::serve(listener, app).await {
            debug!("outbound proxy stopped: {err}");
        }
    });
    Ok(())
}

#[allow(dead_code)]
async fn bundle_handler(
    State(state): State<OutboundState>,
    AxumPath(task_id): AxumPath<String>,
    req: Request<Body>,
) -> Response<Body> {
    // Reject requests routed through user `OutboundProxy` (which always sets `x-workerd-target-url`).
    if req.headers().contains_key(protocol::HEADER_TARGET_URL) {
        return text_response(StatusCode::FORBIDDEN, "forbidden");
    }
    let expected = format!("Bearer {}", state.control_token);
    let provided = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if state.control_token.is_empty() || provided != expected {
        return text_response(StatusCode::UNAUTHORIZED, "unauthorized");
    }

    let Some(bundle_path) = state.tasks.get_bundle_path(&task_id).await else {
        return text_response(StatusCode::NOT_FOUND, "task bundle not found");
    };

    match crate::oci::bundle::load_oci_bundle(&bundle_path) {
        Ok(spec) => {
            let payload = serde_json::json!({
                "modules": spec.modules,
                "wasmModules": spec.wasm_modules,
            });
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&payload).unwrap_or_default()))
                .unwrap()
        }
        Err(e) => text_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &format!("bundle load error: {e}"),
        ),
    }
}

#[allow(dead_code)]
async fn outbound_handler(
    State(state): State<OutboundState>,
    mut req: Request<Body>,
) -> Response<Body> {
    let Some(task_id) = req
        .headers()
        .get(protocol::HEADER_TASK_ID)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
    else {
        return text_response(StatusCode::BAD_REQUEST, "missing x-workerd-task-id");
    };

    let Some(target_url_str) = req
        .headers()
        .get(protocol::HEADER_TARGET_URL)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
    else {
        return text_response(StatusCode::BAD_REQUEST, "missing x-workerd-target-url");
    };

    let target_uri: Uri = match target_url_str.parse() {
        Ok(u) => u,
        Err(e) => {
            return text_response(StatusCode::BAD_REQUEST, &format!("invalid target url: {e}"));
        }
    };

    let scheme = target_uri.scheme_str().unwrap_or("http");
    let use_tls = match scheme {
        "http" | "ws" => false,
        "https" | "wss" => true,
        other => {
            return text_response(
                StatusCode::BAD_REQUEST,
                &format!("unsupported outbound scheme: {other}"),
            );
        }
    };

    let Some(net_ctx) = state.tasks.get_network_context(&task_id).await else {
        state.pools.evict(&task_id).await;
        return text_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &format!("unknown task {task_id}"),
        );
    };

    let pool = state.pools.get_or_create(&task_id, &net_ctx).await;

    // WebSocket / HTTP Upgrade path (`101 Switching Protocols`)
    if req.headers().contains_key(header::UPGRADE) {
        return handle_outbound_upgrade(&task_id, &target_uri, use_tls, &pool.connector, &mut req)
            .await;
    }

    // Standard pooled HTTP/1.1 & HTTP/2 path
    let normalized_uri: Uri = if matches!(scheme, "ws" | "wss") {
        let http_scheme = if use_tls { "https" } else { "http" };
        let auth = target_uri.authority().map(|a| a.as_str()).unwrap_or("");
        let pq = target_uri
            .path_and_query()
            .map(|p| p.as_str())
            .unwrap_or("/");
        format!("{http_scheme}://{auth}{pq}")
            .parse()
            .unwrap_or(target_uri)
    } else {
        target_uri
    };

    let mut builder = Request::builder()
        .method(req.method().clone())
        .uri(normalized_uri);

    for (k, v) in req.headers() {
        let name = k.as_str();
        if is_hop_by_hop(name, false)
            || name.eq_ignore_ascii_case("host")
            || name.eq_ignore_ascii_case(protocol::HEADER_TASK_ID)
            || name.eq_ignore_ascii_case(protocol::HEADER_TARGET_URL)
        {
            continue;
        }
        builder = builder.header(k, v);
    }

    let upstream_req = match builder.body(req.into_body()) {
        Ok(r) => r,
        Err(e) => {
            return text_response(
                StatusCode::BAD_GATEWAY,
                &format!("request build error: {e}"),
            );
        }
    };

    match pool.client.request(upstream_req).await {
        Ok(resp) => {
            let mut out = Response::builder().status(resp.status());
            for (k, v) in resp.headers() {
                if is_hop_by_hop(k.as_str(), false) {
                    continue;
                }
                if let (Ok(name), Ok(val)) = (
                    HeaderName::from_bytes(k.as_str().as_bytes()),
                    HeaderValue::from_bytes(v.as_bytes()),
                ) {
                    out = out.header(name, val);
                }
            }
            let body = Body::new(resp.into_body().map_err(io::Error::other));
            out.body(body)
                .unwrap_or_else(|_| text_response(StatusCode::BAD_GATEWAY, "response build error"))
        }
        Err(e) => {
            warn!(task_id = %task_id, target = %target_url_str, "pooled outbound request failed: {e}");
            text_response(StatusCode::BAD_GATEWAY, &format!("outbound error: {e}"))
        }
    }
}

#[allow(dead_code)]
async fn handle_outbound_upgrade(
    task_id: &str,
    target_uri: &Uri,
    use_tls: bool,
    connector: &PodNetnsConnector,
    req: &mut Request<Body>,
) -> Response<Body> {
    let Some(host_raw) = target_uri.host() else {
        return text_response(StatusCode::BAD_REQUEST, "target url missing host");
    };
    let host = host_raw.trim_start_matches('[').trim_end_matches(']');
    let default_port = if use_tls { 443 } else { 80 };
    let port = target_uri.port_u16().unwrap_or(default_port);

    let client_upgrade = hyper::upgrade::on(&mut *req);

    let tcp = match connector.connect_tcp(host, port).await {
        Ok(s) => s,
        Err(e) => {
            return text_response(
                StatusCode::BAD_GATEWAY,
                &format!("upgrade connect failed: {e}"),
            );
        }
    };

    let io_stream: MaybeTlsStream = if use_tls {
        let Ok(server_name) = ServerName::try_from(host.to_string()) else {
            return text_response(StatusCode::BAD_REQUEST, "invalid TLS server name");
        };
        match tls_connector(false).connect(server_name, tcp).await {
            Ok(tls) => MaybeTlsStream::Tls(Box::new(TokioIo::new(tls))),
            Err(e) => {
                return text_response(StatusCode::BAD_GATEWAY, &format!("upgrade TLS failed: {e}"));
            }
        }
    } else {
        MaybeTlsStream::Plain(TokioIo::new(tcp))
    };

    let (mut sender, conn) = match hyper::client::conn::http1::handshake(io_stream).await {
        Ok(pair) => pair,
        Err(e) => {
            return text_response(
                StatusCode::BAD_GATEWAY,
                &format!("upgrade handshake failed: {e}"),
            );
        }
    };
    tokio::spawn(async move {
        if let Err(e) = conn.with_upgrades().await {
            debug!("outbound upgrade connection ended: {e}");
        }
    });

    let pq = target_uri
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/");
    let host_header = if port == default_port {
        host_raw.to_string()
    } else {
        format!("{host_raw}:{port}")
    };

    let mut builder = hyper::Request::builder()
        .method(req.method().clone())
        .uri(pq)
        .header("host", host_header);

    for (k, v) in req.headers() {
        let name = k.as_str();
        if is_hop_by_hop(name, true)
            || name.eq_ignore_ascii_case("host")
            || name.eq_ignore_ascii_case(protocol::HEADER_TASK_ID)
            || name.eq_ignore_ascii_case(protocol::HEADER_TARGET_URL)
        {
            continue;
        }
        builder = builder.header(k, v);
    }

    let Ok(upstream_req) = builder.body(Body::empty()) else {
        return text_response(StatusCode::BAD_GATEWAY, "upgrade request build error");
    };

    match sender.send_request(upstream_req).await {
        Ok(mut resp) if resp.status() == StatusCode::SWITCHING_PROTOCOLS => {
            let mut out = Response::builder().status(StatusCode::SWITCHING_PROTOCOLS);
            for (k, v) in resp.headers() {
                if !is_hop_by_hop(k.as_str(), true) {
                    out = out.header(k, v);
                }
            }
            let upstream_upgrade = hyper::upgrade::on(&mut resp);
            spawn_upgrade_bridge(
                "outbound",
                task_id.to_string(),
                client_upgrade,
                upstream_upgrade,
            );
            out.body(Body::empty()).unwrap()
        }
        Ok(resp) => {
            let mut out = Response::builder().status(resp.status());
            for (k, v) in resp.headers() {
                if !is_hop_by_hop(k.as_str(), false) {
                    out = out.header(k, v);
                }
            }
            out.body(Body::new(resp.into_body().map_err(io::Error::other)))
                .unwrap()
        }
        Err(e) => text_response(
            StatusCode::BAD_GATEWAY,
            &format!("upgrade send failed: {e}"),
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::watch;

    use super::*;
    use crate::oci::bundle::TaskBundleMeta;
    use crate::oci::task::{TaskRecord, TaskStatus};

    #[test]
    fn parse_resolv_conf_bytes_handles_valid_and_empty_configs() {
        assert!(parse_resolv_conf_bytes(b"# empty\n").is_none());

        let (cfg, opts) = parse_resolv_conf_bytes(
            b"nameserver 10.245.0.10\nsearch -- default.svc.cluster.local svc.cluster.local\noptions ndots:5 timeout:2 attempts:3 edns0\n",
        )
        .unwrap();
        assert_eq!(cfg.name_servers().len(), 1);
        assert_eq!(cfg.search().len(), 2);
        assert_eq!(opts.ndots, 5);
        assert_eq!(opts.timeout, Duration::from_secs(2));
        assert_eq!(opts.attempts, 3);
        assert!(opts.edns0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn outbound_proxy_serves_authenticated_bundles_and_pooled_http_over_uds() {
        let sock_path =
            std::env::temp_dir().join(format!("workerd-outbound-test-{}.sock", std::process::id()));
        let bundle_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/hello-js");

        let tasks = TaskStore::new();
        let (exit_tx, _) = watch::channel(None);
        tasks
            .insert(
                TaskRecord {
                    id: "pod-out".to_string(),
                    bundle_path: bundle_dir,
                    meta: TaskBundleMeta {
                        memory_limit_mb: 32,
                        container_port: 8080,
                        netns_path: None,
                        resolv_conf_path: None,
                        hosts_path: None,
                        assets_root: None,
                        annotations: BTreeMap::new(),
                    },
                    status: TaskStatus::Running,
                    generation: 1,
                    exit_code: None,
                    listen_addr: None,
                    proxy_shutdown: None,
                    exit_tx,
                },
                0,
            )
            .await
            .unwrap();

        let pools = OutboundPoolRegistry::new();
        spawn_outbound_proxy(
            sock_path.clone(),
            tasks.clone(),
            pools.clone(),
            "secret-token".to_string(),
        )
        .await
        .unwrap();

        let uds_client = crate::net::http::build_unix_http_client(sock_path.clone());

        // 1. Lazy bundle endpoint security & happy path
        let unauth = uds_client
            .request(
                Request::builder()
                    .uri("http://shim-outbound/_shim/bundle/pod-out")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauth.status(), 401);

        let ssrf = uds_client
            .request(
                Request::builder()
                    .uri("http://shim-outbound/_shim/bundle/pod-out")
                    .header("authorization", "Bearer secret-token")
                    .header(
                        protocol::HEADER_TARGET_URL,
                        "http://shim-outbound/_shim/bundle/pod-out",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ssrf.status(), 403);

        let missing_bundle = uds_client
            .request(
                Request::builder()
                    .uri("http://shim-outbound/_shim/bundle/no-such-task")
                    .header("authorization", "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(missing_bundle.status(), 404);

        let ok_bundle = uds_client
            .request(
                Request::builder()
                    .uri("http://shim-outbound/_shim/bundle/pod-out")
                    .header("authorization", "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_bundle.status(), 200);
        let bundle_bytes = ok_bundle.into_body().collect().await.unwrap().to_bytes();
        let bundle_json: serde_json::Value = serde_json::from_slice(&bundle_bytes).unwrap();
        assert!(bundle_json["modules"]["index.js"].is_string());

        // 2. Outbound request validation errors
        assert_eq!(
            uds_client
                .request(
                    Request::builder()
                        .uri("http://shim-outbound/")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
                .status(),
            400
        );
        assert_eq!(
            uds_client
                .request(
                    Request::builder()
                        .uri("http://shim-outbound/")
                        .header(protocol::HEADER_TASK_ID, "pod-out")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
                .status(),
            400
        );
        assert_eq!(
            uds_client
                .request(
                    Request::builder()
                        .uri("http://shim-outbound/")
                        .header(protocol::HEADER_TASK_ID, "pod-out")
                        .header(protocol::HEADER_TARGET_URL, "ftp://example.com/file")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
                .status(),
            400
        );
        assert_eq!(
            uds_client
                .request(
                    Request::builder()
                        .uri("http://shim-outbound/")
                        .header(protocol::HEADER_TASK_ID, "unknown-task")
                        .header(protocol::HEADER_TARGET_URL, "http://127.0.0.1:80/")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
                .status(),
            503
        );

        // 3. Real pooled HTTP proxy round-trip to a local upstream server
        let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();
        let upstream_app = Router::new().route(
            "/echo",
            get(|req: Request<Body>| async move {
                let has_internal = req.headers().contains_key(protocol::HEADER_TASK_ID)
                    || req.headers().contains_key(protocol::HEADER_TARGET_URL);
                format!("echo:internal={has_internal}")
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(upstream_listener, upstream_app).await;
        });

        for _ in 0..2 {
            let resp = uds_client
                .request(
                    Request::builder()
                        .uri("http://shim-outbound/")
                        .header(protocol::HEADER_TASK_ID, "pod-out")
                        .header(
                            protocol::HEADER_TARGET_URL,
                            format!("http://{upstream_addr}/echo"),
                        )
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
            let bytes = resp.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(&bytes[..], b"echo:internal=false");
        }

        // 4. Outbound WebSocket upgrade bridging over UDS -> upstream TCP
        let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_addr = ws_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut conn, _) = ws_listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = conn.read(&mut buf).await.unwrap();
            conn.write_all(
                b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n",
            )
            .await
            .unwrap();
            let m = conn.read(&mut buf).await.unwrap();
            conn.write_all(b"ws:").await.unwrap();
            conn.write_all(&buf[..m]).await.unwrap();
        });

        let mut raw_uds = tokio::net::UnixStream::connect(&sock_path).await.unwrap();
        let upgrade_req = format!(
            "GET / HTTP/1.1\r\nHost: shim-outbound\r\n{}: pod-out\r\n{}: http://{ws_addr}/ws\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n",
            protocol::HEADER_TASK_ID,
            protocol::HEADER_TARGET_URL
        );
        raw_uds.write_all(upgrade_req.as_bytes()).await.unwrap();
        let mut resp_buf = [0u8; 512];
        let n = raw_uds.read(&mut resp_buf).await.unwrap();
        assert!(String::from_utf8_lossy(&resp_buf[..n]).starts_with("HTTP/1.1 101"));
        raw_uds.write_all(b"hi").await.unwrap();
        let m = raw_uds.read(&mut resp_buf).await.unwrap();
        assert_eq!(&resp_buf[..m], b"ws:hi");

        pools.evict("pod-out").await;
        let _ = std::fs::remove_file(&sock_path);
    }
}

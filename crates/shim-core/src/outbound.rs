//! Pod-aware outbound HTTP/HTTPS proxy (`globalOutbound`) listening on a Unix Domain Socket.
//!
//! Dynamic Workers inside the shared `workerd` process forward `fetch()` calls to
//! `<runtime_dir>/outbound.sock` via `OutboundProxy`. This module resolves DNS using
//! the Pod's mounted `/etc/resolv.conf` (CoreDNS + namespace search domains) and opens
//! upstream TCP/TLS connections inside the Pod's CNI Network Namespace (`setns`),
//! preserving Pod source IP attribution and Kubernetes `NetworkPolicy` egress rules.

use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderName, HeaderValue, Request, Response, StatusCode, Uri};
use axum::routing::any;
use http_body_util::BodyExt;
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use tokio::net::TcpStream;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio_rustls::TlsConnector;
use tracing::{debug, warn};

use crate::error::{Result, ShimError};
use crate::task::TaskStore;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DNS_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone)]
struct OutboundState {
    tasks: TaskStore,
}

fn tls_connector() -> TlsConnector {
    static CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    let cfg = CONFIG.get_or_init(|| {
        let mut root_store = rustls::RootCertStore::empty();
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("valid TLS protocol versions")
            .with_root_certificates(root_store)
            .with_no_client_auth();
        Arc::new(config)
    });
    TlsConnector::from(Arc::clone(cfg))
}

/// Spawns the Pod-aware outbound HTTP/HTTPS proxy on `socket_path` (mode `0600`).
#[cfg(unix)]
pub async fn spawn_outbound_proxy(socket_path: PathBuf, tasks: TaskStore) -> Result<()> {
    let _ = fs::remove_file(&socket_path);
    let listener = UnixListener::bind(&socket_path)?;
    fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600))?;

    let app = Router::new()
        .route("/", any(outbound_handler))
        .route("/{*path}", any(outbound_handler))
        .with_state(OutboundState { tasks });

    tokio::spawn(async move {
        if let Err(err) = axum::serve(listener, app).await {
            debug!("outbound proxy stopped: {err}");
        }
    });
    Ok(())
}

fn is_hop_by_hop(name: &str) -> bool {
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

async fn outbound_handler(
    State(state): State<OutboundState>,
    req: Request<Body>,
) -> Response<Body> {
    let Some(task_id) = req
        .headers()
        .get("x-workerd-task-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
    else {
        return text_response(StatusCode::BAD_REQUEST, "missing x-workerd-task-id");
    };

    let Some(target_url_str) = req
        .headers()
        .get("x-workerd-target-url")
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
        "http" => false,
        "https" => true,
        other => {
            return text_response(
                StatusCode::BAD_REQUEST,
                &format!("unsupported outbound scheme: {other}"),
            );
        }
    };

    let Some(host_raw) = target_uri.host() else {
        return text_response(StatusCode::BAD_REQUEST, "target url missing host");
    };
    let host = host_raw
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    let default_port = if use_tls { 443 } else { 80 };
    let port = target_uri.port_u16().unwrap_or(default_port);

    let (netns_path, resolv_conf_path) = match state.tasks.get_network_context(&task_id).await {
        Some(ctx) => ctx,
        None => {
            return text_response(
                StatusCode::SERVICE_UNAVAILABLE,
                &format!("unknown task {task_id}"),
            );
        }
    };

    let addrs = match resolve_host(
        &host,
        port,
        netns_path.as_deref(),
        resolv_conf_path.as_deref(),
    )
    .await
    {
        Ok(a) if !a.is_empty() => a,
        Ok(_) => {
            return text_response(
                StatusCode::BAD_GATEWAY,
                &format!("dns lookup returned no addresses for {host}"),
            );
        }
        Err(e) => {
            return text_response(
                StatusCode::BAD_GATEWAY,
                &format!("dns lookup failed for {host}: {e}"),
            );
        }
    };

    let tcp = match connect_first(&addrs, netns_path.as_deref()).await {
        Ok(stream) => stream,
        Err(e) => {
            return text_response(
                StatusCode::BAD_GATEWAY,
                &format!("outbound connect failed: {e}"),
            );
        }
    };

    let path_and_query = target_uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let host_header = if port == default_port {
        host_raw.to_string()
    } else {
        format!("{host_raw}:{port}")
    };

    let mut upstream_req = hyper::Request::builder()
        .method(req.method().clone())
        .uri(path_and_query)
        .header("host", host_header);

    for (k, v) in req.headers() {
        let name = k.as_str();
        if is_hop_by_hop(name)
            || name.eq_ignore_ascii_case("host")
            || name.eq_ignore_ascii_case("x-workerd-task-id")
            || name.eq_ignore_ascii_case("x-workerd-target-url")
        {
            continue;
        }
        upstream_req = upstream_req.header(k, v);
    }

    let upstream_req = match upstream_req.body(req.into_body()) {
        Ok(r) => r,
        Err(e) => {
            return text_response(
                StatusCode::BAD_GATEWAY,
                &format!("request build error: {e}"),
            );
        }
    };

    let upstream_resp = if use_tls {
        let server_name = match ServerName::try_from(host.clone()) {
            Ok(sn) => sn,
            Err(e) => {
                return text_response(
                    StatusCode::BAD_REQUEST,
                    &format!("invalid TLS server name: {e}"),
                );
            }
        };
        let tls_stream = match tls_connector().connect(server_name, tcp).await {
            Ok(s) => s,
            Err(e) => {
                return text_response(
                    StatusCode::BAD_GATEWAY,
                    &format!("TLS handshake failed: {e}"),
                );
            }
        };
        send_http1(TokioIo::new(tls_stream), upstream_req).await
    } else {
        send_http1(TokioIo::new(tcp), upstream_req).await
    };

    match upstream_resp {
        Ok(resp) => {
            let mut builder = Response::builder().status(resp.status());
            for (k, v) in resp.headers() {
                if is_hop_by_hop(k.as_str()) {
                    continue;
                }
                if let (Ok(name), Ok(val)) = (
                    HeaderName::from_bytes(k.as_str().as_bytes()),
                    HeaderValue::from_bytes(v.as_bytes()),
                ) {
                    builder = builder.header(name, val);
                }
            }
            let body = Body::new(resp.into_body().map_err(std::io::Error::other));
            builder.body(body).unwrap_or_else(|_| {
                text_response(StatusCode::BAD_GATEWAY, "failed to build response")
            })
        }
        Err(e) => {
            warn!(task_id = %task_id, target = %target_url_str, "outbound request failed: {e}");
            text_response(StatusCode::BAD_GATEWAY, &format!("outbound error: {e}"))
        }
    }
}

async fn send_http1<IO>(
    io: IO,
    req: hyper::Request<Body>,
) -> std::result::Result<hyper::Response<hyper::body::Incoming>, String>
where
    IO: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|e| format!("http1 handshake: {e}"))?;
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            debug!("outbound http1 connection closed: {e}");
        }
    });
    sender
        .send_request(req)
        .await
        .map_err(|e| format!("http1 send: {e}"))
}

fn text_response(status: StatusCode, msg: &str) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "text/plain; charset=utf-8")
        .body(Body::from(msg.to_string()))
        .unwrap()
}

async fn connect_first(addrs: &[SocketAddr], netns_path: Option<&str>) -> Result<TcpStream> {
    let mut last_err = None;
    for &addr in addrs {
        match connect_tcp(addr, netns_path).await {
            Ok(stream) => return Ok(stream),
            Err(e) => last_err = Some(e),
        }
    }
    Err(last_err.unwrap_or_else(|| ShimError::Backend("no target addresses".to_string())))
}

#[cfg(target_os = "linux")]
async fn connect_tcp(addr: SocketAddr, netns_path: Option<&str>) -> Result<TcpStream> {
    let Some(netns) = netns_path.filter(|s| !s.is_empty()).map(PathBuf::from) else {
        return Ok(
            tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
                .await
                .map_err(|_| ShimError::Backend(format!("connect timeout to {addr}")))??,
        );
    };

    let std_stream =
        tokio::task::spawn_blocking(move || -> std::io::Result<std::net::TcpStream> {
            use std::os::fd::AsRawFd;
            let file = fs::File::open(&netns)?;
            let rc = unsafe { libc::setns(file.as_raw_fd(), libc::CLONE_NEWNET) };
            if rc != 0 {
                return Err(std::io::Error::last_os_error());
            }
            let stream = std::net::TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT)?;
            stream.set_nonblocking(true)?;
            Ok(stream)
        })
        .await
        .map_err(|e| ShimError::Backend(format!("netns connect join error: {e}")))??;

    Ok(TcpStream::from_std(std_stream)?)
}

#[cfg(not(target_os = "linux"))]
async fn connect_tcp(addr: SocketAddr, _netns_path: Option<&str>) -> Result<TcpStream> {
    Ok(
        tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| ShimError::Backend(format!("connect timeout to {addr}")))??,
    )
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvConf {
    pub nameservers: Vec<IpAddr>,
    pub search: Vec<String>,
    pub ndots: usize,
}

pub(crate) fn parse_resolv_conf(content: &str) -> ResolvConf {
    let mut nameservers = Vec::new();
    let mut search = Vec::new();
    let mut ndots = 1usize;

    for raw_line in content.lines() {
        let line = raw_line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split_whitespace();
        match parts.next() {
            Some("nameserver") => {
                if let Some(ip_str) = parts.next()
                    && let Ok(ip) = ip_str.parse::<IpAddr>()
                {
                    nameservers.push(ip);
                }
            }
            Some("search" | "domain") => {
                search.extend(parts.map(|s| s.trim_end_matches('.').to_string()));
            }
            Some("options") => {
                for opt in parts {
                    if let Some(val) = opt.strip_prefix("ndots:")
                        && let Ok(n) = val.parse::<usize>()
                    {
                        ndots = n;
                    }
                }
            }
            _ => {}
        }
    }

    ResolvConf {
        nameservers,
        search,
        ndots,
    }
}

async fn resolve_host(
    host: &str,
    port: u16,
    netns_path: Option<&str>,
    resolv_conf_path: Option<&Path>,
) -> Result<Vec<SocketAddr>> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }

    if let Some(path) = resolv_conf_path
        && let Ok(content) = fs::read_to_string(path)
    {
        let conf = parse_resolv_conf(&content);
        if !conf.nameservers.is_empty() {
            let candidates = build_dns_candidates(host, &conf);
            for candidate in candidates {
                for &ns in &conf.nameservers {
                    let ns_addr = SocketAddr::new(ns, 53);
                    if let Ok(ips) = dns_query_a_or_aaaa(&candidate, ns_addr, netns_path).await
                        && !ips.is_empty()
                    {
                        return Ok(ips
                            .into_iter()
                            .map(|ip| SocketAddr::new(ip, port))
                            .collect());
                    }
                }
            }
        }
    }

    let resolved: Vec<SocketAddr> = tokio::net::lookup_host((host, port)).await?.collect();
    Ok(resolved)
}

pub(crate) fn build_dns_candidates(host: &str, conf: &ResolvConf) -> Vec<String> {
    if host.ends_with('.') {
        return vec![host.trim_end_matches('.').to_string()];
    }
    let dots = host.bytes().filter(|&b| b == b'.').count();
    let mut out = Vec::new();
    if dots >= conf.ndots {
        out.push(host.to_string());
        for s in &conf.search {
            out.push(format!("{host}.{s}"));
        }
    } else {
        for s in &conf.search {
            out.push(format!("{host}.{s}"));
        }
        out.push(host.to_string());
    }
    out
}

async fn dns_query_a_or_aaaa(
    name: &str,
    nameserver: SocketAddr,
    netns_path: Option<&str>,
) -> Result<Vec<IpAddr>> {
    let mut ips = dns_udp_query(name, 1, nameserver, netns_path).await?;
    if ips.is_empty() {
        ips = dns_udp_query(name, 28, nameserver, netns_path).await?;
    }
    Ok(ips)
}

fn build_dns_query_packet(txid: u16, name: &str, qtype: u16) -> Vec<u8> {
    let mut pkt = Vec::with_capacity(64);
    pkt.extend_from_slice(&txid.to_be_bytes());
    pkt.extend_from_slice(&0x0100u16.to_be_bytes()); // standard query, recursion desired
    pkt.extend_from_slice(&1u16.to_be_bytes()); // QDCOUNT = 1
    pkt.extend_from_slice(&0u16.to_be_bytes()); // ANCOUNT
    pkt.extend_from_slice(&0u16.to_be_bytes()); // NSCOUNT
    pkt.extend_from_slice(&0u16.to_be_bytes()); // ARCOUNT

    for label in name.trim_end_matches('.').split('.') {
        if label.is_empty() || label.len() > 63 {
            continue;
        }
        pkt.push(label.len() as u8);
        pkt.extend_from_slice(label.as_bytes());
    }
    pkt.push(0);
    pkt.extend_from_slice(&qtype.to_be_bytes());
    pkt.extend_from_slice(&1u16.to_be_bytes()); // QCLASS = IN
    pkt
}

pub(crate) fn parse_dns_response(pkt: &[u8], expected_txid: u16) -> Vec<IpAddr> {
    if pkt.len() < 12 {
        return Vec::new();
    }
    let txid = u16::from_be_bytes([pkt[0], pkt[1]]);
    if txid != expected_txid {
        return Vec::new();
    }
    let rcode = pkt[3] & 0x0f;
    if rcode != 0 {
        return Vec::new();
    }
    let qdcount = u16::from_be_bytes([pkt[4], pkt[5]]) as usize;
    let ancount = u16::from_be_bytes([pkt[6], pkt[7]]) as usize;

    let mut offset = 12usize;
    for _ in 0..qdcount {
        let Some(next) = skip_dns_name(pkt, offset) else {
            return Vec::new();
        };
        offset = next + 4; // QTYPE + QCLASS
        if offset > pkt.len() {
            return Vec::new();
        }
    }

    let mut ips = Vec::new();
    for _ in 0..ancount {
        let Some(next) = skip_dns_name(pkt, offset) else {
            break;
        };
        if next + 10 > pkt.len() {
            break;
        }
        let rtype = u16::from_be_bytes([pkt[next], pkt[next + 1]]);
        let rdlength = u16::from_be_bytes([pkt[next + 8], pkt[next + 9]]) as usize;
        let rdata_start = next + 10;
        let rdata_end = rdata_start + rdlength;
        if rdata_end > pkt.len() {
            break;
        }
        if rtype == 1 && rdlength == 4 {
            ips.push(IpAddr::V4(Ipv4Addr::new(
                pkt[rdata_start],
                pkt[rdata_start + 1],
                pkt[rdata_start + 2],
                pkt[rdata_start + 3],
            )));
        } else if rtype == 28 && rdlength == 16 {
            let mut octets = [0u8; 16];
            octets.copy_from_slice(&pkt[rdata_start..rdata_end]);
            ips.push(IpAddr::V6(Ipv6Addr::from(octets)));
        }
        offset = rdata_end;
    }
    ips
}

fn skip_dns_name(pkt: &[u8], mut offset: usize) -> Option<usize> {
    let mut jumps = 0;
    while offset < pkt.len() {
        let len = pkt[offset];
        if len == 0 {
            return Some(offset + 1);
        }
        if len & 0xc0 == 0xc0 {
            return (offset + 2 <= pkt.len()).then_some(offset + 2);
        }
        offset += 1 + (len as usize);
        jumps += 1;
        if jumps > 128 {
            return None;
        }
    }
    None
}

async fn dns_udp_query(
    name: &str,
    qtype: u16,
    nameserver: SocketAddr,
    netns_path: Option<&str>,
) -> Result<Vec<IpAddr>> {
    let txid: u16 = (std::process::id() as u16) ^ (name.len() as u16).wrapping_mul(31) ^ qtype;
    let query = build_dns_query_packet(txid, name, qtype);
    let netns = netns_path.map(PathBuf::from);

    let resp = tokio::task::spawn_blocking(move || -> std::io::Result<Vec<u8>> {
        #[cfg(target_os = "linux")]
        if let Some(ref ns_path) = netns
            && !ns_path.as_os_str().is_empty()
        {
            use std::os::fd::AsRawFd;
            let file = fs::File::open(ns_path)?;
            let rc = unsafe { libc::setns(file.as_raw_fd(), libc::CLONE_NEWNET) };
            if rc != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        #[cfg(not(target_os = "linux"))]
        let _ = netns;

        let bind_addr = if nameserver.is_ipv6() {
            "[::]:0"
        } else {
            "0.0.0.0:0"
        };
        let sock = std::net::UdpSocket::bind(bind_addr)?;
        sock.set_read_timeout(Some(DNS_TIMEOUT))?;
        sock.set_write_timeout(Some(DNS_TIMEOUT))?;
        sock.send_to(&query, nameserver)?;
        let mut buf = vec![0u8; 1500];
        let n = sock.recv(&mut buf)?;
        buf.truncate(n);
        Ok(buf)
    })
    .await
    .map_err(|e| ShimError::Backend(format!("dns query join error: {e}")))??;

    Ok(parse_dns_response(&resp, txid))
}

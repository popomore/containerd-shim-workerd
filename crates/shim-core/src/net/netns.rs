//! Dedicated RAII Network Namespace (`CLONE_NEWNET`) socket factory.
//!
//! In Linux, a socket's network namespace (`sock_net(sk)`) is permanently bound at
//! `socket()` creation time. Creating non-blocking unbound/bound socket file descriptors
//! on a dedicated worker thread that strictly restores its original host network namespace
//! via a `Drop` guard avoids:
//! 1. Contaminating Tokio worker or `spawn_blocking` thread pools with foreign NetNS state;
//! 2. Holding open `/var/run/netns/cni-...` descriptors after a Pod is deleted;
//! 3. Blocking OS threads on synchronous `connect()` network I/O.

use std::io;
use std::net::SocketAddr;
use std::path::Path;

use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::{TcpListener, TcpSocket, UdpSocket};

#[cfg(target_os = "linux")]
mod linux {
    use std::fs::File;
    use std::io;
    use std::net::SocketAddr;
    use std::os::fd::AsRawFd;
    use std::path::{Path, PathBuf};
    use std::sync::{OnceLock, mpsc};

    use socket2::{Domain, Protocol, Socket, Type};
    use tracing::error;

    enum FactoryReq {
        BindTcp {
            netns: PathBuf,
            port: u16,
            reply: mpsc::SyncSender<io::Result<std::net::TcpListener>>,
        },
        NewTcp {
            netns: PathBuf,
            ipv6: bool,
            reply: mpsc::SyncSender<io::Result<Socket>>,
        },
        BindUdp {
            netns: PathBuf,
            local_addr: SocketAddr,
            reply: mpsc::SyncSender<io::Result<std::net::UdpSocket>>,
        },
    }

    struct NetnsRestoreGuard<'a> {
        host_ns: &'a File,
    }

    impl Drop for NetnsRestoreGuard<'_> {
        fn drop(&mut self) {
            let rc = unsafe { libc::setns(self.host_ns.as_raw_fd(), libc::CLONE_NEWNET) };
            if rc != 0 {
                error!(
                    "CRITICAL: failed to restore host network namespace on factory thread: {}",
                    io::Error::last_os_error()
                );
            }
        }
    }

    fn with_netns<T, F>(host_ns: &File, netns_path: &Path, f: F) -> io::Result<T>
    where
        F: FnOnce() -> io::Result<T>,
    {
        let pod_ns = File::open(netns_path)?;
        let rc = unsafe { libc::setns(pod_ns.as_raw_fd(), libc::CLONE_NEWNET) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        // Drop pod_ns file handle immediately; NetnsRestoreGuard guarantees we switch back
        // to `host_ns` even if `f()` returns an error or panics.
        drop(pod_ns);
        let _restore = NetnsRestoreGuard { host_ns };
        f()
    }

    fn factory_sender() -> io::Result<&'static mpsc::Sender<FactoryReq>> {
        static TX: OnceLock<std::result::Result<mpsc::Sender<FactoryReq>, String>> =
            OnceLock::new();
        let res = TX.get_or_init(|| {
            let (tx, rx) = mpsc::channel::<FactoryReq>();
            let (init_tx, init_rx) = mpsc::sync_channel::<io::Result<()>>(1);

            std::thread::Builder::new()
                .name("workerd-netns-sock".to_string())
                .spawn(move || {
                    let tid = unsafe { libc::syscall(libc::SYS_gettid) };
                    let ns_path = format!("/proc/self/task/{tid}/ns/net");
                    let host_ns = match File::open(&ns_path) {
                        Ok(f) => {
                            let _ = init_tx.send(Ok(()));
                            f
                        }
                        Err(e) => {
                            let _ = init_tx.send(Err(e));
                            return;
                        }
                    };

                    while let Ok(req) = rx.recv() {
                        match req {
                            FactoryReq::BindTcp { netns, port, reply } => {
                                let res = with_netns(&host_ns, &netns, || {
                                    let l = std::net::TcpListener::bind(("0.0.0.0", port))?;
                                    l.set_nonblocking(true)?;
                                    Ok(l)
                                });
                                let _ = reply.send(res);
                            }
                            FactoryReq::NewTcp { netns, ipv6, reply } => {
                                let res = with_netns(&host_ns, &netns, || {
                                    let domain = if ipv6 { Domain::IPV6 } else { Domain::IPV4 };
                                    let sock =
                                        Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
                                    sock.set_nonblocking(true)?;
                                    Ok(sock)
                                });
                                let _ = reply.send(res);
                            }
                            FactoryReq::BindUdp {
                                netns,
                                local_addr,
                                reply,
                            } => {
                                let res = with_netns(&host_ns, &netns, || {
                                    let s = std::net::UdpSocket::bind(local_addr)?;
                                    s.set_nonblocking(true)?;
                                    Ok(s)
                                });
                                let _ = reply.send(res);
                            }
                        }
                    }
                })
                .map_err(|e| e.to_string())?;

            match init_rx.recv() {
                Ok(Ok(())) => Ok(tx),
                Ok(Err(e)) => Err(e.to_string()),
                Err(e) => Err(e.to_string()),
            }
        });

        res.as_ref().map_err(|e| io::Error::other(e.clone()))
    }

    pub fn bind_tcp_in_netns(netns: &Path, port: u16) -> io::Result<std::net::TcpListener> {
        let tx = factory_sender()?;
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        tx.send(FactoryReq::BindTcp {
            netns: netns.to_path_buf(),
            port,
            reply: reply_tx,
        })
        .map_err(|e| io::Error::other(e.to_string()))?;
        reply_rx
            .recv()
            .map_err(|e| io::Error::other(e.to_string()))?
    }

    pub fn new_tcp_in_netns(netns: &Path, ipv6: bool) -> io::Result<Socket> {
        let tx = factory_sender()?;
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        tx.send(FactoryReq::NewTcp {
            netns: netns.to_path_buf(),
            ipv6,
            reply: reply_tx,
        })
        .map_err(|e| io::Error::other(e.to_string()))?;
        reply_rx
            .recv()
            .map_err(|e| io::Error::other(e.to_string()))?
    }

    pub fn bind_udp_in_netns(
        netns: &Path,
        local_addr: SocketAddr,
    ) -> io::Result<std::net::UdpSocket> {
        let tx = factory_sender()?;
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        tx.send(FactoryReq::BindUdp {
            netns: netns.to_path_buf(),
            local_addr,
            reply: reply_tx,
        })
        .map_err(|e| io::Error::other(e.to_string()))?;
        reply_rx
            .recv()
            .map_err(|e| io::Error::other(e.to_string()))?
    }
}

/// Binds a non-blocking `TcpListener` on `0.0.0.0:<port>`, entering `netns_path` on Linux if set.
pub fn bind_tcp_listener(netns_path: Option<&Path>, port: u16) -> io::Result<TcpListener> {
    #[cfg(target_os = "linux")]
    if let Some(ns) = netns_path.filter(|p| !p.as_os_str().is_empty()) {
        let std_listener = linux::bind_tcp_in_netns(ns, port)?;
        return TcpListener::from_std(std_listener);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = netns_path;

    let std_listener = std::net::TcpListener::bind(("0.0.0.0", port))?;
    std_listener.set_nonblocking(true)?;
    TcpListener::from_std(std_listener)
}

/// Creates an unbound non-blocking `TcpSocket` ready for async `connect().await` on Tokio,
/// bound to `netns_path` on Linux if set.
pub fn new_tcp_socket(netns_path: Option<&Path>, ipv6: bool) -> io::Result<TcpSocket> {
    #[cfg(target_os = "linux")]
    if let Some(ns) = netns_path.filter(|p| !p.as_os_str().is_empty()) {
        let sock = linux::new_tcp_in_netns(ns, ipv6)?;
        let std_stream: std::net::TcpStream = sock.into();
        return Ok(TcpSocket::from_std_stream(std_stream));
    }
    #[cfg(not(target_os = "linux"))]
    let _ = netns_path;

    let domain = if ipv6 { Domain::IPV6 } else { Domain::IPV4 };
    let sock = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    sock.set_nonblocking(true)?;
    let std_stream: std::net::TcpStream = sock.into();
    Ok(TcpSocket::from_std_stream(std_stream))
}

/// Binds a non-blocking `UdpSocket` on `local_addr`, bound to `netns_path` on Linux if set.
pub fn bind_udp_socket(netns_path: Option<&Path>, local_addr: SocketAddr) -> io::Result<UdpSocket> {
    #[cfg(target_os = "linux")]
    if let Some(ns) = netns_path.filter(|p| !p.as_os_str().is_empty()) {
        let std_udp = linux::bind_udp_in_netns(ns, local_addr)?;
        return UdpSocket::from_std(std_udp);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = netns_path;

    let std_udp = std::net::UdpSocket::bind(local_addr)?;
    std_udp.set_nonblocking(true)?;
    UdpSocket::from_std(std_udp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn host_namespace_tcp_and_udp_socket_helpers_work() {
        let listener = bind_tcp_listener(None, 0).unwrap();
        let addr = listener.local_addr().unwrap();

        let sock = new_tcp_socket(None, false).unwrap();
        let connect_fut = sock.connect(SocketAddr::from(([127, 0, 0, 1], addr.port())));
        let (client, server) = tokio::join!(connect_fut, listener.accept());
        assert!(client.is_ok());
        assert!(server.is_ok());

        // IPv6 unbound socket creation
        assert!(new_tcp_socket(None, true).is_ok());

        let udp = bind_udp_socket(None, "127.0.0.1:0".parse().unwrap()).unwrap();
        assert_ne!(udp.local_addr().unwrap().port(), 0);
    }
}

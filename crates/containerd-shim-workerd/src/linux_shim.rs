//! Linux containerd Runtime v2 (`io.containerd.workerd.v1`) adapter module.
//!
//! Implements a **shared** Runtime v2 Shim where multiple Kubernetes Pods reuse:
//! - One `containerd-shim-workerd-v1` daemon process (via constant grouping `"workerd-shared-pool"`)
//! - One supervised vanilla `workerd --experimental` process with native `workerLoader`,
//!   `AssetsService`, `ClusterBucket` (`/workerd/r2.js`), and `WORKERD_ISOLATE_MEMORY_MB`
//! - Per-Pod streaming HTTP ingress listeners bound directly inside each Pod's CNI NetNS (`setns`)

#[cfg(target_os = "linux")]
mod imp {
    use std::collections::HashMap;
    use std::ffi::CString;
    use std::fs::File;
    use std::os::fd::AsRawFd;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    use async_trait::async_trait;
    use containerd_shim::asynchronous::{ExitSignal, Shim, spawn};
    use containerd_shim::mount::mount_rootfs;
    use containerd_shim::protos::api;
    use containerd_shim::protos::events::task::{TaskCreate, TaskDelete, TaskExit, TaskStart};
    use containerd_shim::protos::protobuf::well_known_types::timestamp::Timestamp;
    use containerd_shim::protos::shim_async::Task;
    use containerd_shim::protos::ttrpc::{self, r#async::TtrpcContext};
    use containerd_shim::protos::types::task::Status;
    use containerd_shim::publisher::RemotePublisher;
    use containerd_shim::{Config, Flags, StartOpts, TtrpcResult};
    use shim_core::bundle::inspect_oci_container_kind;
    use shim_core::error::{Result, ShimError};
    use shim_core::logs::LogRouter;
    use shim_core::task::TaskStatus;
    use shim_core::workerd::{CrashPolicy, WorkerdProcessBackend, WorkerdProcessConfig};
    use shim_core::{EngineConfig, SharedShimEngine};
    use tokio::sync::{RwLock, watch};
    use tracing::{error, info, warn};

    const SHARED_GROUPING_ID: &str = "workerd-shared-pool";

    fn now_timestamp() -> Timestamp {
        let dur = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let mut ts = Timestamp::new();
        ts.seconds = dur.as_secs() as i64;
        ts.nanos = dur.subsec_nanos() as i32;
        ts
    }

    /// Maps `ShimError` to standard containerd Runtime v2 TTRPC status codes.
    fn shim_err_to_ttrpc(err: ShimError) -> ttrpc::Error {
        let code = match &err {
            ShimError::TaskNotFound(_) => ttrpc::Code::NOT_FOUND,
            ShimError::TaskAlreadyExists(_) => ttrpc::Code::ALREADY_EXISTS,
            ShimError::InvalidBundle { .. } | ShimError::InvalidState { .. } => {
                ttrpc::Code::INVALID_ARGUMENT
            }
            ShimError::MemoryBudgetExceeded { .. } => ttrpc::Code::RESOURCE_EXHAUSTED,
            ShimError::Backend(_) | ShimError::Io(_) | ShimError::Json(_) => ttrpc::Code::INTERNAL,
        };
        ttrpc::Error::RpcStatus(ttrpc::get_status(code, err.to_string()))
    }

    fn unmount_rootfs(bundle_dir: &Path, task_id: &str) {
        let rootfs_dir = bundle_dir.join("rootfs");
        if let Ok(c_path) = CString::new(rootfs_dir.to_string_lossy().as_bytes()) {
            let rc = unsafe { libc::umount2(c_path.as_ptr(), libc::MNT_DETACH) };
            if rc != 0 {
                warn!(
                    task_id = %task_id,
                    "umount2 rootfs failed: {}",
                    std::io::Error::last_os_error()
                );
            }
        }
    }

    fn bind_in_pod_netns(netns_path: &Path, port: u16) -> Result<tokio::net::TcpListener> {
        let netns_path = netns_path.to_path_buf();
        let (tx, rx) = std::sync::mpsc::channel::<std::io::Result<std::net::TcpListener>>();

        // Enter Pod NetNS on a dedicated short-lived OS thread so Tokio worker threads
        // remain in the Host Network Namespace (able to reach loopback workerd).
        std::thread::spawn(move || {
            let res = (|| -> std::io::Result<std::net::TcpListener> {
                let file = File::open(&netns_path)?;
                let rc = unsafe { libc::setns(file.as_raw_fd(), libc::CLONE_NEWNET) };
                if rc != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                let listener = std::net::TcpListener::bind(("0.0.0.0", port))?;
                listener.set_nonblocking(true)?;
                Ok(listener)
            })();
            let _ = tx.send(res);
        });

        let std_listener = rx
            .recv()
            .map_err(|e| ShimError::Backend(format!("netns bind thread failed: {e}")))??;
        Ok(tokio::net::TcpListener::from_std(std_listener)?)
    }

    struct SandboxEntry {
        bundle: String,
        netns_path: Option<String>,
        status: Status,
        exit_code: Option<u32>,
        exited_at: Option<Timestamp>,
        exit_tx: watch::Sender<Option<u32>>,
    }

    struct ContainerMeta {
        bundle: String,
        stdout: String,
        stderr: String,
        rootfs_mounted: bool,
        exited_at: Option<Timestamp>,
    }

    pub struct WorkerdShim {
        exit: Arc<ExitSignal>,
        namespace: String,
    }

    #[async_trait]
    impl Shim for WorkerdShim {
        type T = WorkerdTaskService;

        async fn new(_runtime_id: &str, args: &Flags, _config: &mut Config) -> Self {
            Self {
                exit: Arc::new(ExitSignal::default()),
                namespace: args.namespace.clone(),
            }
        }

        async fn start_shim(&mut self, opts: StartOpts) -> containerd_shim::Result<String> {
            let address = spawn(opts, SHARED_GROUPING_ID, Vec::new()).await?;
            Ok(address)
        }

        async fn delete_shim(&mut self) -> containerd_shim::Result<api::DeleteResponse> {
            let mut resp = api::DeleteResponse::new();
            resp.pid = std::process::id();
            resp.exit_status = 0;
            resp.exited_at = Some(now_timestamp()).into();
            Ok(resp)
        }

        async fn wait(&mut self) {
            self.exit.wait().await;
        }

        async fn create_task_service(&self, publisher: RemotePublisher) -> Self::T {
            let workerd_bin = std::env::var("WORKERD_BIN")
                .unwrap_or_else(|_| "/usr/local/bin/workerd".to_string());
            let isolate_memory_mb = std::env::var("WORKERD_ISOLATE_MEMORY_MB")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(128);
            let pool_memory_budget_mb = std::env::var("WORKERD_POOL_MEMORY_BUDGET_MB")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(4096);
            let token = std::env::var("WORKERD_TOKEN").unwrap_or_else(|_| {
                shim_core::workerd::generate_random_token().unwrap_or_else(|e| {
                    error!("failed to generate random control token: {e}");
                    std::process::id().to_string()
                })
            });

            let base_dir = PathBuf::from(
                std::env::var("WORKERD_RUNTIME_DIR")
                    .unwrap_or_else(|_| "/run/containerd-shim-workerd".to_string()),
            );
            let proc_dir = base_dir.join(format!("pid-{}", std::process::id()));

            let (config_capnp, runtime_dir, cleanup_on_drop) = match std::env::var("WORKERD_CONFIG")
            {
                Ok(path) if !path.is_empty() => {
                    let p = PathBuf::from(path);
                    let dir = p.parent().unwrap_or(Path::new("/tmp")).to_path_buf();
                    (p, dir, false)
                }
                _ => {
                    let cfg = WorkerdProcessBackend::prepare_embedded_config(&proc_dir)
                        .unwrap_or_else(|e| {
                            error!("failed to prepare embedded workerd config: {e}");
                            proc_dir.join("config.capnp")
                        });
                    (cfg, proc_dir, true)
                }
            };

            let socket_path = runtime_dir.join("workerd.sock");
            let outbound_socket_path = runtime_dir.join("outbound.sock");

            let logs = LogRouter::new();
            let backend = Arc::new(WorkerdProcessBackend::new(WorkerdProcessConfig {
                workerd_bin: PathBuf::from(workerd_bin),
                config_capnp,
                socket_path,
                control_token: token,
                isolate_memory_mb,
                logs: logs.clone(),
                runtime_dir,
                cleanup_runtime_dir_on_drop: cleanup_on_drop,
            }));

            let engine = SharedShimEngine::new(
                EngineConfig {
                    pool_memory_budget_mb,
                    crash_policy: CrashPolicy::Resync,
                },
                backend.clone(),
                logs,
            );

            if let Err(e) =
                shim_core::outbound::spawn_outbound_proxy(outbound_socket_path, engine.task_store())
                    .await
            {
                error!("failed to start Pod outbound proxy on unix socket: {e}");
            }

            if let Err(e) = backend.start().await {
                error!("failed to start supervised workerd process: {e}");
            }

            let publisher = Arc::new(publisher);
            let engine_for_sup = engine.clone();
            let publisher_for_sup = publisher.clone();
            let ns_for_sup = self.namespace.clone();
            backend.spawn_supervisor(move || {
                let eng = engine_for_sup.clone();
                let pub_client = publisher_for_sup.clone();
                let ns = ns_for_sup.clone();
                async move {
                    match eng.handle_backend_crash().await {
                        Ok(report) => {
                            info!(
                                "crash recovery handled {} running workers (killed={})",
                                report.affected_tasks,
                                report.killed_task_ids.len()
                            );
                            for task_id in report.killed_task_ids {
                                let mut ev = TaskExit::new();
                                ev.container_id = task_id.clone();
                                ev.id = task_id;
                                ev.pid = std::process::id();
                                ev.exit_status = 137;
                                ev.exited_at = Some(now_timestamp()).into();
                                if let Err(e) = pub_client
                                    .publish(
                                        ttrpc::context::Context::default(),
                                        "/tasks/exit",
                                        &ns,
                                        Box::new(ev),
                                    )
                                    .await
                                {
                                    warn!("failed to publish crash TaskExit event: {e}");
                                }
                            }
                        }
                        Err(e) => error!("crash recovery failed: {e}"),
                    }
                }
            });

            WorkerdTaskService {
                engine,
                publisher,
                namespace: self.namespace.clone(),
                exit: self.exit.clone(),
                isolate_memory_mb,
                sandboxes: Arc::new(RwLock::new(HashMap::new())),
                containers: Arc::new(RwLock::new(HashMap::new())),
            }
        }
    }

    #[derive(Clone)]
    pub struct WorkerdTaskService {
        engine: SharedShimEngine,
        publisher: Arc<RemotePublisher>,
        namespace: String,
        exit: Arc<ExitSignal>,
        isolate_memory_mb: u64,
        sandboxes: Arc<RwLock<HashMap<String, SandboxEntry>>>,
        containers: Arc<RwLock<HashMap<String, ContainerMeta>>>,
    }

    impl WorkerdTaskService {
        async fn publish_event<E: containerd_shim::protos::protobuf::MessageFull>(
            &self,
            topic: &str,
            event: E,
        ) {
            if let Err(e) = self
                .publisher
                .publish(
                    ttrpc::context::Context::default(),
                    topic,
                    &self.namespace,
                    Box::new(event),
                )
                .await
            {
                warn!(topic, "failed to publish containerd event: {e}");
            }
        }
    }

    #[async_trait]
    impl Task for WorkerdTaskService {
        async fn state(
            &self,
            _ctx: &TtrpcContext,
            req: api::StateRequest,
        ) -> TtrpcResult<api::StateResponse> {
            if !req.exec_id.is_empty() {
                return Err(ttrpc::Error::RpcStatus(ttrpc::get_status(
                    ttrpc::Code::NOT_FOUND,
                    "exec processes are not supported",
                )));
            }

            let mut resp = api::StateResponse::new();
            resp.id = req.id.clone();
            resp.pid = std::process::id();

            if let Some(sb) = self.sandboxes.read().await.get(&req.id) {
                resp.bundle = sb.bundle.clone();
                resp.status = sb.status.into();
                resp.exit_status = sb.exit_code.unwrap_or(0);
                resp.exited_at = sb.exited_at.clone().into();
                return Ok(resp);
            }

            let snap = self
                .engine
                .state_task(&req.id)
                .await
                .map_err(shim_err_to_ttrpc)?;
            let meta = self.containers.read().await;
            if let Some(m) = meta.get(&req.id) {
                resp.bundle = m.bundle.clone();
                resp.stdout = m.stdout.clone();
                resp.stderr = m.stderr.clone();
                resp.exited_at = m.exited_at.clone().into();
            }
            resp.status = match snap.status {
                TaskStatus::Created => Status::CREATED.into(),
                TaskStatus::Running => Status::RUNNING.into(),
                TaskStatus::Stopped => Status::STOPPED.into(),
            };
            resp.exit_status = snap.exit_code.unwrap_or(0);
            Ok(resp)
        }

        async fn create(
            &self,
            _ctx: &TtrpcContext,
            req: api::CreateTaskRequest,
        ) -> TtrpcResult<api::CreateTaskResponse> {
            let bundle_dir = PathBuf::from(&req.bundle);
            let (is_sandbox, netns) =
                inspect_oci_container_kind(&bundle_dir).map_err(shim_err_to_ttrpc)?;

            if is_sandbox {
                let (exit_tx, _rx) = watch::channel(None);
                self.sandboxes.write().await.insert(
                    req.id.clone(),
                    SandboxEntry {
                        bundle: req.bundle.clone(),
                        netns_path: netns,
                        status: Status::CREATED,
                        exit_code: None,
                        exited_at: None,
                        exit_tx,
                    },
                );
            } else {
                let rootfs_dir = bundle_dir.join("rootfs");
                let _ = std::fs::create_dir_all(&rootfs_dir);
                let mut mounted = false;
                if !req.rootfs.is_empty() {
                    for m in &req.rootfs {
                        mount_rootfs(
                            Some(m.type_.as_str()),
                            Some(m.source.as_str()),
                            &m.options,
                            rootfs_dir.to_str().unwrap_or_default(),
                        )
                        .map_err(|e| {
                            ttrpc::Error::RpcStatus(ttrpc::get_status(
                                ttrpc::Code::INTERNAL,
                                e.to_string(),
                            ))
                        })?;
                    }
                    mounted = true;
                }

                let snap = match self.engine.create_task(&req.id, bundle_dir.clone()).await {
                    Ok(snap) => snap,
                    Err(err) => {
                        if mounted {
                            unmount_rootfs(&bundle_dir, &req.id);
                        }
                        return Err(shim_err_to_ttrpc(err));
                    }
                };
                if snap.memory_limit_mb > self.isolate_memory_mb {
                    warn!(
                        task_id = %req.id,
                        requested_mb = snap.memory_limit_mb,
                        isolate_limit_mb = self.isolate_memory_mb,
                        "Pod memory limit exceeds WORKERD_ISOLATE_MEMORY_MB; V8 isolate will still be capped by pool isolate limit"
                    );
                }

                self.engine
                    .log_router()
                    .attach_fifos(
                        req.id.clone(),
                        (!req.stdout.is_empty()).then(|| PathBuf::from(&req.stdout)),
                        (!req.stderr.is_empty()).then(|| PathBuf::from(&req.stderr)),
                    )
                    .await;

                self.containers.write().await.insert(
                    req.id.clone(),
                    ContainerMeta {
                        bundle: req.bundle.clone(),
                        stdout: req.stdout.clone(),
                        stderr: req.stderr.clone(),
                        rootfs_mounted: mounted,
                        exited_at: None,
                    },
                );
            }

            let mut ev = TaskCreate::new();
            ev.container_id = req.id.clone();
            ev.bundle = req.bundle.clone();
            ev.pid = std::process::id();
            self.publish_event("/tasks/create", ev).await;

            let mut resp = api::CreateTaskResponse::new();
            resp.pid = std::process::id();
            Ok(resp)
        }

        async fn start(
            &self,
            _ctx: &TtrpcContext,
            req: api::StartRequest,
        ) -> TtrpcResult<api::StartResponse> {
            if let Some(sb) = self.sandboxes.write().await.get_mut(&req.id) {
                sb.status = Status::RUNNING;
            } else {
                let meta = self
                    .engine
                    .task_bundle_meta(&req.id)
                    .await
                    .map_err(shim_err_to_ttrpc)?;
                let sandbox_netns =
                    if let Some(sb_id) = meta.annotations.get("io.kubernetes.cri.sandbox-id") {
                        self.sandboxes
                            .read()
                            .await
                            .get(sb_id)
                            .and_then(|sb| sb.netns_path.clone())
                    } else {
                        None
                    };
                let effective_netns = sandbox_netns.or(meta.netns_path);
                self.engine
                    .set_task_netns(&req.id, effective_netns.clone())
                    .await;
                let listener = match effective_netns.as_deref() {
                    Some(netns) if !netns.is_empty() => Some(
                        bind_in_pod_netns(Path::new(netns), meta.container_port)
                            .map_err(shim_err_to_ttrpc)?,
                    ),
                    _ => None,
                };
                self.engine
                    .start_task(&req.id, listener)
                    .await
                    .map_err(shim_err_to_ttrpc)?;
            }

            let mut ev = TaskStart::new();
            ev.container_id = req.id.clone();
            ev.pid = std::process::id();
            self.publish_event("/tasks/start", ev).await;

            let mut resp = api::StartResponse::new();
            resp.pid = std::process::id();
            Ok(resp)
        }

        async fn delete(
            &self,
            _ctx: &TtrpcContext,
            req: api::DeleteRequest,
        ) -> TtrpcResult<api::DeleteResponse> {
            if !req.exec_id.is_empty() {
                return Err(ttrpc::Error::RpcStatus(ttrpc::get_status(
                    ttrpc::Code::NOT_FOUND,
                    "exec processes are not supported",
                )));
            }

            let exited_at = now_timestamp();

            let exit_status = if let Some(sb) = self.sandboxes.write().await.remove(&req.id) {
                sb.exit_code.unwrap_or(0)
            } else {
                if let Ok(snap) = self.engine.state_task(&req.id).await
                    && snap.status == TaskStatus::Running
                {
                    let _ = self.engine.kill_task(&req.id, 137).await;
                }
                let snap = self
                    .engine
                    .delete_task(&req.id)
                    .await
                    .map_err(shim_err_to_ttrpc)?;

                if let Some(meta) = self.containers.write().await.remove(&req.id)
                    && meta.rootfs_mounted
                {
                    unmount_rootfs(Path::new(&meta.bundle), &req.id);
                }
                snap.exit_code.unwrap_or(0)
            };

            let mut ev = TaskDelete::new();
            ev.container_id = req.id.clone();
            ev.pid = std::process::id();
            ev.exit_status = exit_status;
            ev.exited_at = Some(exited_at.clone()).into();
            self.publish_event("/tasks/delete", ev).await;

            let mut resp = api::DeleteResponse::new();
            resp.pid = std::process::id();
            resp.exit_status = exit_status;
            resp.exited_at = Some(exited_at).into();
            Ok(resp)
        }

        async fn pids(
            &self,
            _ctx: &TtrpcContext,
            _req: api::PidsRequest,
        ) -> TtrpcResult<api::PidsResponse> {
            let mut info = containerd_shim::protos::types::task::ProcessInfo::new();
            info.pid = std::process::id();
            let mut resp = api::PidsResponse::new();
            resp.processes.push(info);
            Ok(resp)
        }

        async fn kill(
            &self,
            _ctx: &TtrpcContext,
            req: api::KillRequest,
        ) -> TtrpcResult<api::Empty> {
            let exit_code = if req.signal == 9 { 137 } else { 0 };
            let now = now_timestamp();

            if let Some(sb) = self.sandboxes.write().await.get_mut(&req.id) {
                sb.status = Status::STOPPED;
                sb.exit_code = Some(exit_code);
                sb.exited_at = Some(now.clone());
                let _ = sb.exit_tx.send(Some(exit_code));
            } else {
                self.engine
                    .kill_task(&req.id, exit_code)
                    .await
                    .map_err(shim_err_to_ttrpc)?;
                if let Some(m) = self.containers.write().await.get_mut(&req.id) {
                    m.exited_at = Some(now.clone());
                }
            }

            let mut ev = TaskExit::new();
            ev.container_id = req.id.clone();
            ev.id = req.id.clone();
            ev.pid = std::process::id();
            ev.exit_status = exit_code;
            ev.exited_at = Some(now).into();
            self.publish_event("/tasks/exit", ev).await;

            Ok(api::Empty::new())
        }

        async fn wait(
            &self,
            _ctx: &TtrpcContext,
            req: api::WaitRequest,
        ) -> TtrpcResult<api::WaitResponse> {
            let exit_status = {
                let maybe_rx = {
                    let guard = self.sandboxes.read().await;
                    guard
                        .get(&req.id)
                        .map(|sb| (sb.exit_code, sb.exit_tx.subscribe()))
                };

                if let Some((already, mut rx)) = maybe_rx {
                    if let Some(code) = already {
                        code
                    } else {
                        loop {
                            if rx.changed().await.is_err() {
                                break 0;
                            }
                            if let Some(code) = *rx.borrow() {
                                break code;
                            }
                        }
                    }
                } else {
                    self.engine
                        .wait_task(&req.id)
                        .await
                        .map_err(shim_err_to_ttrpc)?
                }
            };

            let mut resp = api::WaitResponse::new();
            resp.exit_status = exit_status;
            resp.exited_at = Some(now_timestamp()).into();
            Ok(resp)
        }

        async fn connect(
            &self,
            _ctx: &TtrpcContext,
            _req: api::ConnectRequest,
        ) -> TtrpcResult<api::ConnectResponse> {
            let mut resp = api::ConnectResponse::new();
            resp.shim_pid = std::process::id();
            resp.task_pid = std::process::id();
            resp.version = "2".to_string();
            Ok(resp)
        }

        async fn shutdown(
            &self,
            _ctx: &TtrpcContext,
            _req: api::ShutdownRequest,
        ) -> TtrpcResult<api::Empty> {
            let sb_empty = self.sandboxes.read().await.is_empty();
            let tasks_empty = self.engine.list_tasks().await.is_empty();
            if sb_empty && tasks_empty {
                info!("no active sandboxes or worker tasks remain; shutting down shared shim");
                self.exit.signal();
            }
            Ok(api::Empty::new())
        }
    }

    pub async fn run_containerd_shim() {
        containerd_shim::asynchronous::run::<WorkerdShim>("io.containerd.workerd.v1", None).await;
    }
}

#[cfg(target_os = "linux")]
pub use imp::run_containerd_shim;

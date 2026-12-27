#[cfg(test)]
use std::collections::HashMap;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::future::Future;
use std::io::Read;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use http_body_util::BodyExt;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, RwLock};
use tracing::{error, info, warn};

use crate::consts::{defaults, env as env_keys, protocol};
use crate::error::{Result, ShimError};
#[cfg(unix)]
use crate::net::http::{UnixHttpClient, build_unix_http_client};
use crate::oci::bundle::{
    AssetsRunWorkerFirst, DurableObjectBinding, R2BucketBinding, WorkerBundleSpec,
};
#[cfg(test)]
use crate::runtime::logs::LogEntry;
use crate::runtime::logs::LogRouter;
use crate::runtime::memory::{
    IdleRecycleTracker, PoolMemoryPolicy, PoolMemorySnapshot, ProcessMemory,
    clear_pool_memory_metrics,
};

const CONTROL_PLANE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CrashPolicy {
    /// Restart `workerd` and re-register all Running tasks (stateless Serverless default).
    Resync,
    /// Mark all Running tasks as Stopped(137) so Kubelet/Deployment recreates them.
    FailFast,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerRegistration {
    pub generation: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub uncached_isolate: bool,
    pub main_module: String,
    pub compatibility_date: String,
    pub compatibility_flags: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub modules: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub wasm_modules: BTreeMap<String, String>,
    #[serde(default)]
    pub wasm_count: usize,
    pub env: BTreeMap<String, serde_json::Value>,
    pub assets_binding: Option<String>,
    #[serde(default)]
    pub assets_has_dir: bool,
    #[serde(default)]
    pub assets_run_worker_first: AssetsRunWorkerFirst,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assets_not_found_handling: Option<String>,
    pub r2_buckets: Vec<R2BucketBinding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub durable_objects: Vec<DurableObjectBinding>,
}

fn is_false(value: &bool) -> bool {
    !value
}

impl WorkerRegistration {
    /// Builds a lightweight control-plane registration without embedding multi-MB JS/Wasm
    /// module strings; `dispatcher.js` loads module contents on-demand via `GET /_shim/bundle/{id}`.
    pub fn from_spec(spec: &WorkerBundleSpec, generation: u64) -> Self {
        Self {
            generation,
            uncached_isolate: spec.durable_objects.is_empty()
                && spec
                    .annotations
                    .get("io.containerd.workerd.isolate-cache")
                    .is_some_and(|v| v == "off"),
            main_module: spec.main_module.clone(),
            compatibility_date: spec.compatibility_date.clone(),
            compatibility_flags: spec.compatibility_flags.clone(),
            modules: BTreeMap::new(),
            wasm_modules: BTreeMap::new(),
            wasm_count: spec.wasm_modules.len(),
            env: spec.env.clone(),
            assets_binding: spec.assets_binding.clone(),
            assets_has_dir: spec.assets_root.is_some(),
            assets_run_worker_first: spec.assets_run_worker_first.clone(),
            assets_not_found_handling: spec.assets_not_found_handling.clone(),
            r2_buckets: spec.r2_buckets.clone(),
            durable_objects: spec.durable_objects.clone(),
        }
    }
}

pub struct ForwardRequest {
    pub method: String,
    pub path_and_query: String,
    pub headers: Vec<(String, String)>,
    pub body: Body,
}

pub struct ForwardResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Body,
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Abstraction over the underlying `workerd` runtime process (real or in-memory mock).
pub trait WorkerdBackend: Send + Sync {
    fn register_worker<'a>(
        &'a self,
        task_id: &'a str,
        reg: WorkerRegistration,
    ) -> BoxFuture<'a, Result<()>>;

    fn evict_worker<'a>(&'a self, task_id: &'a str) -> BoxFuture<'a, Result<()>>;

    fn health<'a>(&'a self) -> BoxFuture<'a, Result<bool>>;

    fn dispatch_http<'a>(
        &'a self,
        task_id: &'a str,
        req: ForwardRequest,
    ) -> BoxFuture<'a, Result<ForwardResponse>>;

    fn link_assets(&self, _task_id: &str, _assets_root: &Path) -> Result<()> {
        Ok(())
    }

    fn unlink_assets(&self, _task_id: &str) {}

    /// Optional Unix Domain Socket path for raw HTTP/1.1 `101 Switching Protocols`
    /// upgrades (e.g. WebSockets).
    fn upgrade_socket_path(&self) -> Option<PathBuf> {
        None
    }
}

/// Embedded static `config.capnp` and Host Dispatcher script compiled into the shim binary.
const EMBEDDED_CONFIG_CAPNP: &str = include_str!("config.capnp");
const EMBEDDED_DISPATCHER_JS: &str = include_str!("dispatcher.js");

// Workerd v1.20261217.1's Worker.Limits.memoryMb is a UInt32 with a maximum
// of 3584 MiB. Zero deliberately requests the native V8 default.
const MAX_NATIVE_ISOLATE_MEMORY_MB: u64 = 3584;
const EMBEDDED_LOADER_BINDING: &str = "workerLoader = ()";

fn render_embedded_config(isolate_memory_mb: u64) -> Result<String> {
    if isolate_memory_mb > MAX_NATIVE_ISOLATE_MEMORY_MB {
        return Err(ShimError::Backend(format!(
            "WORKERD_ISOLATE_MEMORY_MB must be between 0 and {MAX_NATIVE_ISOLATE_MEMORY_MB}, got {isolate_memory_mb}"
        )));
    }
    // Keep config.capnp itself valid, but fail if the template changes and
    // the native memory limit would otherwise silently stop being applied.
    if EMBEDDED_CONFIG_CAPNP
        .matches(EMBEDDED_LOADER_BINDING)
        .count()
        != 1
    {
        return Err(ShimError::Backend(
            "embedded workerd config must contain exactly one workerLoader binding".into(),
        ));
    }
    Ok(EMBEDDED_CONFIG_CAPNP.replacen(
        EMBEDDED_LOADER_BINDING,
        &format!("workerLoader = (limits = (memoryMb = {isolate_memory_mb}))"),
        1,
    ))
}

/// Generates a 256-bit random hex bearer token for the local Shim ↔ workerd control plane.
pub fn generate_random_token() -> Result<String> {
    let mut bytes = [0u8; 32];
    let mut f = fs::File::open("/dev/urandom")?;
    f.read_exact(&mut bytes)?;
    let mut hex = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok(hex)
}

/// Configuration for spawning and supervising a shared `workerd` process.
pub struct WorkerdProcessConfig {
    pub workerd_bin: PathBuf,
    pub config_capnp: PathBuf,
    pub socket_path: PathBuf,
    pub control_token: String,
    pub isolate_memory_mb: u64,
    pub logs: LogRouter,
    pub runtime_dir: PathBuf,
    pub cleanup_runtime_dir_on_drop: bool,
}

/// Conservative route ownership for the current process. An attempted registration
/// is retained even on a transport error because the server may have committed it.
#[derive(Default)]
struct PoolLifecycle {
    possibly_registered: BTreeSet<String>,
    draining_since: Option<Instant>,
}

impl PoolLifecycle {
    fn can_recycle(&self) -> bool {
        self.possibly_registered.is_empty() && self.draining_since.is_none()
    }

    fn ensure_accepting(&self) -> Result<()> {
        if self.draining_since.is_some() {
            return Err(ShimError::Backend(
                "workerd idle pool is draining; retry Start".into(),
            ));
        }
        Ok(())
    }
}

/// Real `workerd` process backend that spawns `workerd serve --experimental config.capnp`
/// over a local Unix Domain Socket (`workerd.sock`) with native `AssetsService`, native
/// `ClusterBucket` (`/workerd/r2.js`), `globalOutbound` (`outbound.sock`), and V8 per-isolate
/// memory limits (`WORKERD_ISOLATE_MEMORY_MB`).
pub struct WorkerdProcessBackend {
    socket_path: PathBuf,
    base_url: String,
    control_token: String,
    isolate_memory_mb: u64,
    #[cfg(unix)]
    client: RwLock<UnixHttpClient>,
    lifecycle: Mutex<PoolLifecycle>,
    child: Arc<RwLock<Option<Child>>>,
    workerd_bin: PathBuf,
    config_capnp: PathBuf,
    runtime_dir: PathBuf,
    cleanup_runtime_dir_on_drop: bool,
    logs: LogRouter,
}

impl Drop for WorkerdProcessBackend {
    fn drop(&mut self) {
        if self.cleanup_runtime_dir_on_drop {
            let _ = fs::remove_dir_all(&self.runtime_dir);
        }
    }
}

impl WorkerdProcessBackend {
    /// Materializes the static embedded `config.capnp`, `dispatcher.js`, and native
    /// `assets/` + `r2-mounts/` directories into `runtime_dir` (mode `0700`).
    ///
    /// When `r2_state_dir` is provided (e.g. `/var/lib/containerd-shim-workerd`), `r2-mounts`
    /// is symlinked to that persistent directory so R2 data does not live on `/run` tmpfs
    /// and survives shim restarts and node reboots.
    pub fn prepare_embedded_config(
        runtime_dir: &Path,
        r2_state_dir: Option<&Path>,
    ) -> Result<PathBuf> {
        fs::create_dir_all(runtime_dir.join(defaults::ASSETS_DIR_NAME))?;
        #[cfg(unix)]
        fs::set_permissions(runtime_dir, fs::Permissions::from_mode(0o700))?;

        let r2_mounts_link = runtime_dir.join(defaults::R2_MOUNTS_DIR_NAME);
        if let Some(persistent_r2) = r2_state_dir {
            fs::create_dir_all(persistent_r2.join(defaults::R2_SUBDIR_NAME))?;
            fs::create_dir_all(persistent_r2.join(defaults::DO_STORAGE_SUBDIR_NAME))?;
            #[cfg(unix)]
            {
                let _ = fs::set_permissions(persistent_r2, fs::Permissions::from_mode(0o700));
                let _ = fs::remove_file(&r2_mounts_link);
                if !r2_mounts_link.exists() {
                    std::os::unix::fs::symlink(persistent_r2, &r2_mounts_link)?;
                }
            }
            #[cfg(not(unix))]
            {
                fs::create_dir_all(r2_mounts_link.join(defaults::R2_SUBDIR_NAME))?;
                fs::create_dir_all(r2_mounts_link.join(defaults::DO_STORAGE_SUBDIR_NAME))?;
            }
        } else {
            fs::create_dir_all(r2_mounts_link.join(defaults::R2_SUBDIR_NAME))?;
            fs::create_dir_all(r2_mounts_link.join(defaults::DO_STORAGE_SUBDIR_NAME))?;
        }

        fs::write(
            runtime_dir.join(defaults::DISPATCHER_JS_NAME),
            EMBEDDED_DISPATCHER_JS,
        )?;
        let config_path = runtime_dir.join(defaults::CONFIG_CAPNP_NAME);
        fs::write(
            &config_path,
            render_embedded_config(defaults::ISOLATE_MEMORY_MB)?,
        )?;

        Ok(config_path)
    }

    pub fn new(cfg: WorkerdProcessConfig) -> Self {
        #[cfg(unix)]
        let client = build_unix_http_client(cfg.socket_path.clone());
        Self {
            base_url: protocol::WORKERD_UDS_BASE_URL.to_string(),
            socket_path: cfg.socket_path,
            control_token: cfg.control_token,
            isolate_memory_mb: cfg.isolate_memory_mb,
            #[cfg(unix)]
            client: RwLock::new(client),
            lifecycle: Mutex::new(PoolLifecycle::default()),
            child: Arc::new(RwLock::new(None)),
            workerd_bin: cfg.workerd_bin,
            config_capnp: cfg.config_capnp,
            runtime_dir: cfg.runtime_dir,
            cleanup_runtime_dir_on_drop: cfg.cleanup_runtime_dir_on_drop,
            logs: cfg.logs,
        }
    }

    pub async fn start(&self) -> Result<()> {
        let mut lifecycle = self.lifecycle.lock().await;
        {
            let mut guard = self.child.write().await;
            if let Some(child) = guard.as_mut()
                && child.try_wait()?.is_none()
            {
                return Err(ShimError::Backend(
                    "cannot start workerd while previous process is alive".into(),
                ));
            }
            *guard = None;
        }
        // The environment variable alone is not a native workerd memory limit.
        // Apply it to the embedded WorkerLoader binding before every spawn.
        // Custom configurations remain operator-owned and are never rewritten.
        if self.cleanup_runtime_dir_on_drop {
            let config = render_embedded_config(self.isolate_memory_mb)?;
            tokio::fs::write(&self.config_capnp, config).await?;
            info!(
                isolate_memory_mb = self.isolate_memory_mb,
                "configured native workerd WorkerLoader isolate memory limit"
            );
        }
        // Never reuse a connection pool from the previous process.
        #[cfg(unix)]
        {
            *self.client.write().await = build_unix_http_client(self.socket_path.clone());
        }
        let _ = fs::remove_file(&self.socket_path);
        let mut cmd = Command::new(&self.workerd_bin);
        cmd.current_dir(&self.runtime_dir)
            .arg("serve")
            .arg("--experimental")
            .arg("--socket-addr")
            .arg(format!("http=unix:{}", self.socket_path.display()))
            .arg(&self.config_capnp)
            .env(env_keys::SHIM_CONTROL_TOKEN, &self.control_token)
            .env(
                env_keys::WORKERD_ISOLATE_MEMORY_MB,
                self.isolate_memory_mb.to_string(),
            )
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);

        let mut child = cmd
            .spawn()
            .map_err(|e| ShimError::Backend(format!("failed to spawn workerd: {e}")))?;

        if let Some(stdout) = child.stdout.take() {
            let logs = self.logs.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(stdout).lines();
                while let Ok(Some(line)) = reader.next_line().await {
                    if !logs.ingest_line(&line).await {
                        info!(target: "workerd.stdout", "{line}");
                    }
                }
            });
        }

        if let Some(stderr) = child.stderr.take() {
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = reader.next_line().await {
                    warn!(target: "workerd.stderr", "{line}");
                }
            });
        }

        *self.child.write().await = Some(child);

        for _ in 0..30 {
            if self.health().await.unwrap_or(false) {
                *lifecycle = PoolLifecycle::default();
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // Only this newly spawned, not-yet-ready process may be killed here.
        // This avoids a live but permanently unhealthy child blocking retries.
        let mut guard = self.child.write().await;
        if let Some(child) = guard.as_mut()
            && child.try_wait()?.is_none()
        {
            child.kill().await?;
        }
        *guard = None;
        Err(ShimError::Backend(
            "workerd did not become healthy in time".to_string(),
        ))
    }

    pub async fn is_process_alive(&self) -> bool {
        let mut guard = self.child.write().await;
        let Some(child) = guard.as_mut() else {
            return false;
        };
        match child.try_wait() {
            Ok(None) => true,
            Ok(Some(status)) => {
                info!("workerd process exited: {status}");
                false
            }
            Err(e) => {
                error!("failed to poll workerd process status: {e}");
                false
            }
        }
    }

    /// Check both our conservative route tracker and the dispatcher's authenticated
    /// registry. The lifecycle lock serializes this check and SIGTERM with PUT/DELETE.
    async fn pool_confirmed_idle(&self, lifecycle: &PoolLifecycle) -> bool {
        if !lifecycle.can_recycle() {
            return false;
        }
        #[cfg(unix)]
        {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct RegistryHealth {
                active_workers: usize,
            }
            let url = format!("{}{}", self.base_url, protocol::PATH_HEALTH);
            let Ok(req) = axum::http::Request::builder()
                .method(axum::http::Method::GET)
                .uri(url)
                .header("authorization", format!("Bearer {}", self.control_token))
                .body(Body::empty())
            else {
                return false;
            };
            let client = self.client.read().await.clone();
            let result = tokio::time::timeout(CONTROL_PLANE_TIMEOUT, async {
                let response = client.request(req).await.ok()?;
                if !response.status().is_success() {
                    return None;
                }
                let body = http_body_util::Limited::new(response.into_body(), 4096)
                    .collect()
                    .await
                    .ok()?
                    .to_bytes();
                serde_json::from_slice::<RegistryHealth>(&body).ok()
            })
            .await;
            matches!(result, Ok(Some(RegistryHealth { active_workers: 0 })))
        }
        #[cfg(not(unix))]
        false
    }

    #[cfg(target_os = "linux")]
    async fn request_idle_recycle(&self, expected_pid: u32) -> Result<bool> {
        let mut lifecycle = self.lifecycle.lock().await;
        if !self.pool_confirmed_idle(&lifecycle).await {
            return Ok(false);
        }
        let mut guard = self.child.write().await;
        let Some(child) = guard.as_mut() else {
            return Ok(false);
        };
        if child.id() != Some(expected_pid) || child.try_wait()?.is_some() {
            return Ok(false);
        }

        // Keep the child handle and lifecycle lock while signalling. We never
        // force-kill a draining pool or start another process on the same DO/R2 disk.
        let pid = i32::try_from(expected_pid)
            .map_err(|_| ShimError::Backend("invalid workerd PID".into()))?;
        // SAFETY: pid belongs to our currently unreaped child, checked above.
        if unsafe { libc::kill(pid, libc::SIGTERM) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        lifecycle.draining_since = Some(Instant::now());
        info!(
            pid,
            "idle workerd memory recycle: graceful shutdown requested"
        );
        Ok(true)
    }

    #[cfg(not(target_os = "linux"))]
    async fn request_idle_recycle(&self, _expected_pid: u32) -> Result<bool> {
        Ok(false)
    }

    pub fn spawn_supervisor<F, Fut>(self: &Arc<Self>, on_restarted: F)
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let backend = Arc::clone(self);
        tokio::spawn(async move {
            let mut policy = PoolMemoryPolicy::from_env();
            // A custom capnp may contain independent workers invisible to the dispatcher.
            if !backend.cleanup_runtime_dir_on_drop && policy.recycle_rss_mib != 0 {
                warn!("idle recycle disabled for custom workerd config");
                policy.recycle_rss_mib = 0;
            }
            let mut next_sample = Instant::now();
            let mut tracker = IdleRecycleTracker::default();
            let mut last_warning_pid = None;
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                if !backend.is_process_alive().await {
                    if backend.cleanup_runtime_dir_on_drop
                        && let Err(err) = clear_pool_memory_metrics(&backend.runtime_dir).await
                    {
                        warn!(%err, "could not clear stale workerd pool metrics");
                    }
                    let planned = backend.lifecycle.lock().await.draining_since.is_some();
                    if !planned {
                        warn!("workerd supervisor detected dead process; restarting workerd...");
                    }
                    match backend.start().await {
                        Ok(()) => {
                            tracker.reset();
                            last_warning_pid = None;
                            next_sample = Instant::now();
                            if planned {
                                info!(
                                    "idle workerd memory recycle complete; no worker routes to resync"
                                );
                            } else {
                                info!("workerd restarted successfully; invoking crash recovery");
                                on_restarted().await;
                            }
                        }
                        Err(e) => {
                            error!("workerd restart failed: {e}; retrying in 1s");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                    continue;
                }

                if Instant::now() < next_sample {
                    continue;
                }
                next_sample = Instant::now() + policy.sample_interval;
                let Some(pid) = backend.child.read().await.as_ref().and_then(Child::id) else {
                    tracker.reset();
                    continue;
                };
                let memory = ProcessMemory::read(pid).await;
                let (idle, possibly_registered) = {
                    let lifecycle = backend.lifecycle.lock().await;
                    if let Some(since) = lifecycle.draining_since {
                        warn!(
                            pid,
                            elapsed_secs = since.elapsed().as_secs(),
                            "planned workerd shutdown still draining; new worker starts must retry"
                        );
                    }
                    (
                        policy.recycle_rss_mib != 0
                            && backend.pool_confirmed_idle(&lifecycle).await,
                        lifecycle.possibly_registered.len(),
                    )
                };
                if backend.cleanup_runtime_dir_on_drop {
                    let shim_pid = std::process::id();
                    let snapshot = PoolMemorySnapshot {
                        child_pid: pid,
                        shim_pid,
                        child: memory,
                        shim: ProcessMemory::read(shim_pid).await,
                        possibly_registered,
                        sampled_at_seconds: SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_secs(),
                    };
                    if let Err(err) = snapshot.write(&backend.runtime_dir).await {
                        warn!(%err, "could not publish workerd pool metrics");
                    }
                }
                if let Some(sample) = memory {
                    info!(pid, rss_kib = sample.rss_kib, pss_kib = ?sample.pss_kib,
                        eligible_for_idle_recycle = idle, "workerd pool memory sample");
                    if sample.above_mib(policy.warn_rss_mib) {
                        if last_warning_pid != Some(pid) {
                            warn!(
                                pid,
                                rss_kib = sample.rss_kib,
                                threshold_mib = policy.warn_rss_mib,
                                "workerd pool RSS exceeds warning threshold"
                            );
                            last_warning_pid = Some(pid);
                        }
                    } else {
                        last_warning_pid = None;
                    }
                }
                if tracker.observe(pid, memory, idle, policy.recycle_rss_mib) {
                    match backend.request_idle_recycle(pid).await {
                        Ok(true) => {}
                        Ok(false) => {
                            info!(pid, "idle recycle deferred: pool no longer confirmed idle")
                        }
                        Err(e) => warn!(pid, "idle recycle failed: {e}"),
                    }
                }
            }
        });
    }
}

impl WorkerdBackend for WorkerdProcessBackend {
    fn register_worker<'a>(
        &'a self,
        task_id: &'a str,
        reg: WorkerRegistration,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            #[cfg(not(unix))]
            {
                let _ = (task_id, reg);
                return Err(ShimError::Backend("unix sockets required".to_string()));
            }
            #[cfg(unix)]
            {
                let url = format!(
                    "{}{}/{task_id}",
                    self.base_url,
                    protocol::PATH_WORKERS_PREFIX
                );
                let body = serde_json::to_vec(&reg)?;
                let req = axum::http::Request::builder()
                    .method(axum::http::Method::PUT)
                    .uri(url)
                    .header("authorization", format!("Bearer {}", self.control_token))
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .map_err(|e| ShimError::Backend(e.to_string()))?;

                let mut lifecycle = self.lifecycle.lock().await;
                lifecycle.ensure_accepting()?;
                lifecycle.possibly_registered.insert(task_id.to_string());
                let client = self.client.read().await.clone();
                let resp = tokio::time::timeout(CONTROL_PLANE_TIMEOUT, client.request(req))
                    .await
                    .map_err(|_| ShimError::Backend("register_worker timed out".to_string()))?
                    .map_err(|e| ShimError::Backend(e.to_string()))?;

                if !resp.status().is_success() {
                    return Err(ShimError::Backend(format!(
                        "register_worker failed: HTTP {}",
                        resp.status()
                    )));
                }
                Ok(())
            }
        })
    }

    fn evict_worker<'a>(&'a self, task_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            #[cfg(not(unix))]
            {
                let _ = task_id;
                return Err(ShimError::Backend("unix sockets required".to_string()));
            }
            #[cfg(unix)]
            {
                let url = format!(
                    "{}{}/{task_id}",
                    self.base_url,
                    protocol::PATH_WORKERS_PREFIX
                );
                let req = axum::http::Request::builder()
                    .method(axum::http::Method::DELETE)
                    .uri(url)
                    .header("authorization", format!("Bearer {}", self.control_token))
                    .body(Body::empty())
                    .map_err(|e| ShimError::Backend(e.to_string()))?;

                let mut lifecycle = self.lifecycle.lock().await;
                lifecycle.ensure_accepting()?;
                let client = self.client.read().await.clone();
                let resp = tokio::time::timeout(CONTROL_PLANE_TIMEOUT, client.request(req))
                    .await
                    .map_err(|_| ShimError::Backend("evict_worker timed out".to_string()))?
                    .map_err(|e| ShimError::Backend(e.to_string()))?;

                if !resp.status().is_success() {
                    return Err(ShimError::Backend(format!(
                        "evict_worker failed: HTTP {}",
                        resp.status()
                    )));
                }
                lifecycle.possibly_registered.remove(task_id);
                Ok(())
            }
        })
    }

    fn health<'a>(&'a self) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            #[cfg(not(unix))]
            {
                return Ok(false);
            }
            #[cfg(unix)]
            {
                let url = format!("{}{}", self.base_url, protocol::PATH_HEALTH);
                let Ok(req) = axum::http::Request::builder()
                    .method(axum::http::Method::GET)
                    .uri(url)
                    .header("authorization", format!("Bearer {}", self.control_token))
                    .body(Body::empty())
                else {
                    return Ok(false);
                };
                let client = self.client.read().await.clone();
                let resp = tokio::time::timeout(CONTROL_PLANE_TIMEOUT, client.request(req)).await;
                Ok(matches!(resp, Ok(Ok(r)) if r.status().is_success()))
            }
        })
    }

    fn dispatch_http<'a>(
        &'a self,
        task_id: &'a str,
        req: ForwardRequest,
    ) -> BoxFuture<'a, Result<ForwardResponse>> {
        Box::pin(async move {
            #[cfg(not(unix))]
            {
                let _ = (task_id, req);
                return Err(ShimError::Backend("unix sockets required".to_string()));
            }
            #[cfg(unix)]
            {
                let url = format!("{}{}", self.base_url, req.path_and_query);
                let method = axum::http::Method::from_bytes(req.method.as_bytes())
                    .map_err(|e| ShimError::Backend(e.to_string()))?;

                let mut builder = axum::http::Request::builder()
                    .method(method)
                    .uri(url)
                    .header(protocol::HEADER_TASK_ID, task_id);

                for (k, v) in req.headers {
                    if !k.eq_ignore_ascii_case(protocol::HEADER_TASK_ID) {
                        builder = builder.header(k, v);
                    }
                }

                let upstream_req = builder
                    .body(req.body)
                    .map_err(|e| ShimError::Backend(e.to_string()))?;

                let client = self.client.read().await.clone();
                let resp = client
                    .request(upstream_req)
                    .await
                    .map_err(|e| ShimError::Backend(e.to_string()))?;

                let status = resp.status().as_u16();
                let headers = resp
                    .headers()
                    .iter()
                    .filter_map(|(k, v)| {
                        v.to_str()
                            .ok()
                            .map(|val| (k.as_str().to_string(), val.to_string()))
                    })
                    .collect();
                let body = Body::new(resp.into_body().map_err(std::io::Error::other));

                Ok(ForwardResponse {
                    status,
                    headers,
                    body,
                })
            }
        })
    }

    fn link_assets(&self, task_id: &str, assets_root: &Path) -> Result<()> {
        let link_path = self
            .runtime_dir
            .join(defaults::ASSETS_DIR_NAME)
            .join(task_id);
        let _ = fs::remove_file(&link_path);
        #[cfg(unix)]
        std::os::unix::fs::symlink(assets_root, &link_path)?;
        Ok(())
    }

    fn unlink_assets(&self, task_id: &str) {
        let link_path = self
            .runtime_dir
            .join(defaults::ASSETS_DIR_NAME)
            .join(task_id);
        let _ = fs::remove_file(&link_path);
    }

    fn upgrade_socket_path(&self) -> Option<PathBuf> {
        Some(self.socket_path.clone())
    }
}

/// In-memory mock backend for deterministic unit testing without the `workerd` binary.
#[cfg(test)]
#[derive(Clone)]
pub struct InMemoryMockBackend {
    workers: Arc<RwLock<HashMap<String, WorkerRegistration>>>,
    logs: LogRouter,
}

#[cfg(test)]
impl InMemoryMockBackend {
    pub fn new(logs: LogRouter) -> Self {
        Self {
            workers: Arc::new(RwLock::new(HashMap::new())),
            logs,
        }
    }

    pub async fn simulate_crash(&self) {
        self.workers.write().await.clear();
    }

    pub async fn registered_count(&self) -> usize {
        self.workers.read().await.len()
    }
}

#[cfg(test)]
impl WorkerdBackend for InMemoryMockBackend {
    fn register_worker<'a>(
        &'a self,
        task_id: &'a str,
        reg: WorkerRegistration,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let generation = reg.generation;
            self.workers.write().await.insert(task_id.to_string(), reg);
            self.logs
                .push(LogEntry {
                    task_id: task_id.to_string(),
                    level: "info".to_string(),
                    ts: "mock-ts".to_string(),
                    msg: format!("registered worker generation={generation}"),
                })
                .await;
            Ok(())
        })
    }

    fn evict_worker<'a>(&'a self, task_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.workers.write().await.remove(task_id);
            self.logs
                .push(LogEntry {
                    task_id: task_id.to_string(),
                    level: "info".to_string(),
                    ts: "mock-ts".to_string(),
                    msg: "evicted worker route".to_string(),
                })
                .await;
            Ok(())
        })
    }

    fn health<'a>(&'a self) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move { Ok(true) })
    }

    fn dispatch_http<'a>(
        &'a self,
        task_id: &'a str,
        req: ForwardRequest,
    ) -> BoxFuture<'a, Result<ForwardResponse>> {
        Box::pin(async move {
            let guard = self.workers.read().await;
            let Some(reg) = guard.get(task_id) else {
                return Ok(ForwardResponse {
                    status: 503,
                    headers: vec![("content-type".to_string(), "text/plain".to_string())],
                    body: Body::from(format!("worker not found for task {task_id}")),
                });
            };

            if req.path_and_query == "/healthz" {
                return Ok(ForwardResponse {
                    status: 200,
                    headers: vec![("content-type".to_string(), "text/plain".to_string())],
                    body: Body::from("ok\n"),
                });
            }

            let payload = serde_json::json!({
                "backend": "mock-workerd",
                "taskId": task_id,
                "generation": reg.generation,
                "mainModule": reg.main_module,
                "path": req.path_and_query,
                "app": reg.env.get("APP_NAME").and_then(|v| v.as_str()).unwrap_or_default(),
                "greeting": reg.env.get("GREETING").and_then(|v| v.as_str()).unwrap_or_default(),
                "hasSecret": reg.env.contains_key("SECRET_TOKEN"),
                "wasmCount": reg.wasm_count,
            });

            self.logs
                .push(LogEntry {
                    task_id: task_id.to_string(),
                    level: "info".to_string(),
                    ts: "mock-ts".to_string(),
                    msg: format!("handled {} {}", req.method, req.path_and_query),
                })
                .await;

            Ok(ForwardResponse {
                status: 200,
                headers: vec![("content-type".to_string(), "application/json".to_string())],
                body: Body::from(serde_json::to_vec(&payload)?),
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::extract::Request;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::{any, get};

    use super::*;

    #[test]
    fn embedded_loader_memory_limit_is_rendered_and_validated() {
        for limit in [0, 64, defaults::ISOLATE_MEMORY_MB, 3584] {
            let config = render_embedded_config(limit).unwrap();
            assert!(config.contains(&format!("workerLoader = (limits = (memoryMb = {limit}))")));
            assert!(!config.contains("workerLoader = ()"));
            assert!(config.contains("name = \"NATIVE_R2\""));
        }
        assert!(render_embedded_config(3585).is_err());
        assert!(render_embedded_config(u64::MAX).is_err());
    }

    #[tokio::test]
    async fn spawn_applies_configured_limit_without_rewriting_custom_config() {
        let dir =
            std::env::temp_dir().join(format!("workerd-native-limit-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        for (embedded, limit) in [(true, 96), (true, 3585), (false, 96)] {
            let runtime_dir = dir.join(format!("{embedded}-{limit}"));
            fs::create_dir_all(&runtime_dir).unwrap();
            let config_capnp = runtime_dir.join(defaults::CONFIG_CAPNP_NAME);
            fs::write(&config_capnp, "original").unwrap();
            let backend = WorkerdProcessBackend::new(WorkerdProcessConfig {
                workerd_bin: runtime_dir.join("nonexistent-workerd"),
                config_capnp: config_capnp.clone(),
                socket_path: runtime_dir.join(defaults::WORKERD_SOCKET_NAME),
                control_token: "test".into(),
                isolate_memory_mb: limit,
                logs: LogRouter::new(),
                runtime_dir,
                cleanup_runtime_dir_on_drop: embedded,
            });
            let error = backend.start().await.unwrap_err().to_string();
            let config = fs::read_to_string(config_capnp).unwrap();
            if embedded && limit == 96 {
                assert!(config.contains("workerLoader = (limits = (memoryMb = 96))"));
                assert!(error.contains("failed to spawn workerd"));
            } else if embedded {
                assert_eq!(config, "original");
                assert!(error.contains("WORKERD_ISOLATE_MEMORY_MB"));
            } else {
                assert_eq!(config, "original");
                assert!(error.contains("failed to spawn workerd"));
            }
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn pool_lifecycle_refuses_recycle_with_unresolved_or_active_routes() {
        let mut lifecycle = PoolLifecycle::default();
        assert!(lifecycle.can_recycle());
        lifecycle.possibly_registered.insert("pod-a".into());
        assert!(!lifecycle.can_recycle());
        lifecycle.possibly_registered.remove("pod-a");
        assert!(lifecycle.can_recycle());
        lifecycle.draining_since = Some(Instant::now());
        assert!(!lifecycle.can_recycle());
        assert!(lifecycle.ensure_accepting().is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn workerd_process_backend_control_and_data_plane_over_uds() {
        let dir = std::env::temp_dir().join(format!("workerd-backend-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join(defaults::ASSETS_DIR_NAME)).unwrap();
        let sock_path = dir.join(defaults::WORKERD_SOCKET_NAME);
        let uds = tokio::net::UnixListener::bind(&sock_path).unwrap();

        let active_workers = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let health_workers = Arc::clone(&active_workers);
        let app = Router::new()
            .route(
                protocol::PATH_HEALTH,
                get(move |req: Request| async move {
                    if req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        != Some("Bearer tok-123")
                    {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    axum::Json(serde_json::json!({
                        "activeWorkers": health_workers.load(std::sync::atomic::Ordering::Relaxed)
                    }))
                    .into_response()
                }),
            )
            .route(
                "/_shim/workers/{id}",
                any(|req: Request| async move {
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if auth != "Bearer tok-123" {
                        return StatusCode::UNAUTHORIZED;
                    }
                    StatusCode::OK
                }),
            )
            .route(
                "/redirect",
                get(|| async {
                    (
                        StatusCode::FOUND,
                        [("location", "https://example.com/login")],
                        "",
                    )
                        .into_response()
                }),
            )
            .route(
                "/echo",
                get(|req: Request| async move {
                    let host = req
                        .headers()
                        .get("host")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let tid = req
                        .headers()
                        .get(protocol::HEADER_TASK_ID)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    format!("{tid}@{host}")
                }),
            );

        tokio::spawn(async move {
            let _ = axum::serve(uds, app).await;
        });

        let backend = WorkerdProcessBackend::new(WorkerdProcessConfig {
            workerd_bin: PathBuf::from("workerd"),
            config_capnp: dir.join("config.capnp"),
            socket_path: sock_path.clone(),
            control_token: "tok-123".to_string(),
            isolate_memory_mb: 128,
            logs: LogRouter::new(),
            runtime_dir: dir.clone(),
            cleanup_runtime_dir_on_drop: true,
        });

        assert!(!backend.is_process_alive().await);
        assert_eq!(
            backend.upgrade_socket_path().as_deref(),
            Some(sock_path.as_path())
        );
        assert!(backend.health().await.unwrap());
        assert!(
            backend
                .pool_confirmed_idle(&*backend.lifecycle.lock().await)
                .await
        );

        active_workers.store(1, std::sync::atomic::Ordering::Relaxed);
        assert!(
            !backend
                .pool_confirmed_idle(&*backend.lifecycle.lock().await)
                .await
        );
        active_workers.store(0, std::sync::atomic::Ordering::Relaxed);

        let reg = WorkerRegistration {
            generation: 1,
            uncached_isolate: false,
            main_module: "index.js".to_string(),
            compatibility_date: defaults::COMPATIBILITY_DATE.to_string(),
            compatibility_flags: vec![],
            modules: BTreeMap::new(),
            wasm_modules: BTreeMap::new(),
            wasm_count: 0,
            env: BTreeMap::new(),
            assets_binding: None,
            assets_has_dir: false,
            assets_run_worker_first: AssetsRunWorkerFirst::default(),
            assets_not_found_handling: None,
            r2_buckets: vec![],
            durable_objects: vec![],
        };
        backend.register_worker("pod-a", reg).await.unwrap();
        assert!(
            !backend
                .pool_confirmed_idle(&*backend.lifecycle.lock().await)
                .await
        );

        // Data-plane preserves Host and sets x-workerd-task-id
        let resp = backend
            .dispatch_http(
                "pod-a",
                ForwardRequest {
                    method: "GET".to_string(),
                    path_and_query: "/echo".to_string(),
                    headers: vec![("host".to_string(), "studio.home.test".to_string())],
                    body: Body::empty(),
                },
            )
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        let bytes = http_body_util::BodyExt::collect(resp.body)
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(&bytes[..], b"pod-a@studio.home.test");

        // Data-plane MUST NOT auto-follow 302 redirects
        let redir = backend
            .dispatch_http(
                "pod-a",
                ForwardRequest {
                    method: "GET".to_string(),
                    path_and_query: "/redirect".to_string(),
                    headers: vec![],
                    body: Body::empty(),
                },
            )
            .await
            .unwrap();
        assert_eq!(redir.status, 302);
        assert!(
            redir
                .headers
                .iter()
                .any(|(k, v)| k == "location" && v == "https://example.com/login")
        );

        // Asset symlink link & unlink
        let fake_assets = dir.join("fake-assets");
        fs::create_dir_all(&fake_assets).unwrap();
        backend.link_assets("pod-a", &fake_assets).unwrap();
        assert!(dir.join(defaults::ASSETS_DIR_NAME).join("pod-a").exists());
        backend.unlink_assets("pod-a");
        assert!(!dir.join(defaults::ASSETS_DIR_NAME).join("pod-a").exists());

        backend.evict_worker("pod-a").await.unwrap();
        assert!(
            backend
                .pool_confirmed_idle(&*backend.lifecycle.lock().await)
                .await
        );
        #[cfg(target_os = "linux")]
        {
            let child = Command::new("sleep")
                .arg("60")
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let pid = child.id().unwrap();
            *backend.child.write().await = Some(child);
            assert!(backend.start().await.is_err()); // refuses duplicate child
            assert_eq!(
                backend.child.read().await.as_ref().and_then(Child::id),
                Some(pid)
            );
            active_workers.store(1, std::sync::atomic::Ordering::Relaxed);
            assert!(!backend.request_idle_recycle(pid).await.unwrap());
            active_workers.store(0, std::sync::atomic::Ordering::Relaxed);
            assert!(!backend.request_idle_recycle(pid + 1).await.unwrap());
            assert!(backend.request_idle_recycle(pid).await.unwrap());
            assert!(backend.lifecycle.lock().await.ensure_accepting().is_err());
            let mut guard = backend.child.write().await;
            let status =
                tokio::time::timeout(Duration::from_secs(5), guard.as_mut().unwrap().wait())
                    .await
                    .unwrap()
                    .unwrap();
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(status.signal(), Some(libc::SIGTERM));
        }
    }
}

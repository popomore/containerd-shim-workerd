use std::collections::BTreeMap;
#[cfg(test)]
use std::collections::HashMap;
use std::fs;
use std::future::Future;
use std::io::Read;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::RwLock;
use tracing::{error, info, warn};

use crate::bundle::WorkerBundleSpec;
use crate::error::{Result, ShimError};
#[cfg(test)]
use crate::logs::LogEntry;
use crate::logs::LogRouter;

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
    pub main_module: String,
    pub compatibility_date: String,
    pub compatibility_flags: Vec<String>,
    pub modules: BTreeMap<String, String>,
    pub wasm_modules: BTreeMap<String, String>,
    pub env: BTreeMap<String, String>,
    pub allow_outbound: bool,
    pub has_assets: bool,
    pub r2_bindings: Vec<String>,
}

impl WorkerRegistration {
    pub fn from_spec(spec: &WorkerBundleSpec, generation: u64) -> Self {
        Self {
            generation,
            main_module: spec.main_module.clone(),
            compatibility_date: spec.compatibility_date.clone(),
            compatibility_flags: spec.compatibility_flags.clone(),
            modules: spec.modules.clone(),
            wasm_modules: spec.wasm_modules.clone(),
            env: spec.env.clone(),
            allow_outbound: spec.allow_outbound,
            has_assets: spec.assets_root.is_some(),
            r2_bindings: spec.r2_mounts.keys().cloned().collect(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ForwardRequest {
    pub method: String,
    pub path_and_query: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct ForwardResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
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
}

/// Embedded static `config.capnp` and Host Dispatcher script compiled into the shim binary.
const EMBEDDED_CONFIG_CAPNP: &str = include_str!("config.capnp");
const EMBEDDED_DISPATCHER_JS: &str = include_str!("dispatcher.js");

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

/// Picks an ephemeral free loopback `127.0.0.1:<port>` address from the OS.
pub fn pick_free_local_addr() -> Result<String> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.to_string())
}

/// Real `workerd` process backend that spawns `workerd serve --experimental config.capnp`
/// and talks to the embedded Host Dispatcher over local HTTP.
pub struct WorkerdProcessBackend {
    listen_addr: String,
    base_url: String,
    control_token: String,
    internal_service_addr: String,
    client: reqwest::Client,
    child: Arc<RwLock<Option<Child>>>,
    workerd_bin: PathBuf,
    config_capnp: PathBuf,
    owned_runtime_dir: Option<PathBuf>,
    logs: LogRouter,
}

impl Drop for WorkerdProcessBackend {
    fn drop(&mut self) {
        if let Some(dir) = &self.owned_runtime_dir {
            let _ = fs::remove_dir_all(dir);
        }
    }
}

impl WorkerdProcessBackend {
    /// Materializes the static embedded `config.capnp` and `dispatcher.js` into
    /// `runtime_dir` (mode `0700` on Unix). No secrets are written to disk:
    /// `SHIM_CONTROL_TOKEN` is passed via process environment and the socket
    /// address via `--socket-addr http=<addr>`.
    pub fn prepare_embedded_config(runtime_dir: &Path) -> Result<PathBuf> {
        fs::create_dir_all(runtime_dir)?;
        #[cfg(unix)]
        fs::set_permissions(runtime_dir, fs::Permissions::from_mode(0o700))?;

        fs::write(runtime_dir.join("dispatcher.js"), EMBEDDED_DISPATCHER_JS)?;
        let config_path = runtime_dir.join("config.capnp");
        fs::write(&config_path, EMBEDDED_CONFIG_CAPNP)?;

        Ok(config_path)
    }

    pub fn new(
        workerd_bin: PathBuf,
        config_capnp: PathBuf,
        listen_addr: String,
        control_token: String,
        logs: LogRouter,
    ) -> Self {
        Self::with_owned_runtime_dir(
            workerd_bin,
            config_capnp,
            listen_addr,
            control_token,
            logs,
            None,
            String::new(),
        )
    }

    pub fn with_owned_runtime_dir(
        workerd_bin: PathBuf,
        config_capnp: PathBuf,
        listen_addr: String,
        control_token: String,
        logs: LogRouter,
        owned_runtime_dir: Option<PathBuf>,
        internal_service_addr: String,
    ) -> Self {
        Self {
            base_url: format!("http://{listen_addr}"),
            listen_addr,
            control_token,
            internal_service_addr,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("reqwest client"),
            child: Arc::new(RwLock::new(None)),
            workerd_bin,
            config_capnp,
            owned_runtime_dir,
            logs,
        }
    }

    pub async fn start(&self) -> Result<()> {
        let mut cmd = Command::new(&self.workerd_bin);
        cmd.arg("serve")
            .arg("--experimental")
            .arg("--socket-addr")
            .arg(format!("http={}", self.listen_addr))
            .arg(&self.config_capnp)
            .env("SHIM_CONTROL_TOKEN", &self.control_token)
            .env("SHIM_INTERNAL_ADDR", &self.internal_service_addr)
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

        // Wait briefly for workerd HTTP socket to come online
        for _ in 0..30 {
            if self.health().await.unwrap_or(false) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err(ShimError::Backend(
            "workerd did not become healthy in time".to_string(),
        ))
    }

    /// Checks whether the supervised `workerd` child has exited unexpectedly.
    pub async fn is_process_alive(&self) -> bool {
        let mut guard = self.child.write().await;
        let Some(child) = guard.as_mut() else {
            return false;
        };
        match child.try_wait() {
            Ok(None) => true,
            Ok(Some(status)) => {
                error!("workerd process exited unexpectedly: {status}");
                false
            }
            Err(e) => {
                error!("failed to poll workerd process status: {e}");
                false
            }
        }
    }

    /// Spawns a background supervisor loop that monitors the `workerd` child process.
    /// If `workerd` exits unexpectedly, it restarts it and invokes `on_restarted`.
    pub fn spawn_supervisor<F, Fut>(self: &Arc<Self>, on_restarted: F)
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let backend = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                if !backend.is_process_alive().await {
                    warn!("workerd supervisor detected dead process; restarting workerd...");
                    match backend.start().await {
                        Ok(()) => {
                            info!("workerd restarted successfully; invoking crash recovery");
                            on_restarted().await;
                        }
                        Err(e) => {
                            error!("workerd restart failed: {e}; retrying in 1s");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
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
            let url = format!("{}/_shim/workers/{task_id}", self.base_url);
            let resp = self
                .client
                .put(url)
                .bearer_auth(&self.control_token)
                .json(&reg)
                .send()
                .await
                .map_err(|e| ShimError::Backend(e.to_string()))?;

            if !resp.status().is_success() {
                return Err(ShimError::Backend(format!(
                    "register_worker failed: HTTP {}",
                    resp.status()
                )));
            }
            Ok(())
        })
    }

    fn evict_worker<'a>(&'a self, task_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let url = format!("{}/_shim/workers/{task_id}", self.base_url);
            let resp = self
                .client
                .delete(url)
                .bearer_auth(&self.control_token)
                .send()
                .await
                .map_err(|e| ShimError::Backend(e.to_string()))?;

            if !resp.status().is_success() {
                return Err(ShimError::Backend(format!(
                    "evict_worker failed: HTTP {}",
                    resp.status()
                )));
            }
            Ok(())
        })
    }

    fn health<'a>(&'a self) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let url = format!("{}/_shim/health", self.base_url);
            let resp = self
                .client
                .get(url)
                .bearer_auth(&self.control_token)
                .send()
                .await;
            Ok(matches!(resp, Ok(r) if r.status().is_success()))
        })
    }

    fn dispatch_http<'a>(
        &'a self,
        task_id: &'a str,
        req: ForwardRequest,
    ) -> BoxFuture<'a, Result<ForwardResponse>> {
        Box::pin(async move {
            let url = format!("{}{}", self.base_url, req.path_and_query);
            let method = reqwest::Method::from_bytes(req.method.as_bytes())
                .map_err(|e| ShimError::Backend(e.to_string()))?;

            let mut builder = self
                .client
                .request(method, url)
                .header("x-workerd-task-id", task_id)
                .body(req.body);

            for (k, v) in req.headers {
                if !k.eq_ignore_ascii_case("host") {
                    builder = builder.header(k, v);
                }
            }

            let resp = builder
                .send()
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
            let body = resp
                .bytes()
                .await
                .map_err(|e| ShimError::Backend(e.to_string()))?
                .to_vec();

            Ok(ForwardResponse {
                status,
                headers,
                body,
            })
        })
    }
}

/// In-memory mock backend for deterministic unit/E2E testing when the `workerd`
/// binary is not available.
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

    /// Simulates a `workerd` process crash by wiping all in-memory Isolate registrations.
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
            self.workers
                .write()
                .await
                .insert(task_id.to_string(), reg);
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
                    body: format!("worker not found for task {task_id}").into_bytes(),
                });
            };

            if req.path_and_query == "/healthz" {
                return Ok(ForwardResponse {
                    status: 200,
                    headers: vec![("content-type".to_string(), "text/plain".to_string())],
                    body: b"ok\n".to_vec(),
                });
            }

            let payload = serde_json::json!({
                "backend": "mock-workerd",
                "taskId": task_id,
                "generation": reg.generation,
                "mainModule": reg.main_module,
                "path": req.path_and_query,
                "app": reg.env.get("APP_NAME").cloned().unwrap_or_default(),
                "greeting": reg.env.get("GREETING").cloned().unwrap_or_default(),
                "hasSecret": reg.env.contains_key("SECRET_TOKEN"),
                "wasmCount": reg.wasm_modules.len(),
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
                body: serde_json::to_vec(&payload)?,
            })
        })
    }
}

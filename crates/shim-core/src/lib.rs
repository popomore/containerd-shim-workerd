pub mod assets;
pub mod bundle;
pub mod error;
pub mod logs;
pub mod proxy;
pub mod task;
pub mod workerd;

use std::path::PathBuf;
use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};

use crate::assets::{AssetRouter, OutboundRouter, R2Router};
use crate::bundle::load_oci_bundle;
use crate::error::{Result, ShimError};
use crate::logs::{LogEntry, LogRouter};
use crate::proxy::spawn_task_proxy;
use crate::task::{TaskEvent, TaskRecord, TaskStateSnapshot, TaskStatus, TaskStore};
use crate::workerd::{CrashPolicy, WorkerdBackend, WorkerRegistration};

#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Total memory budget (MiB) allowed across all active tasks in this workerd pool.
    pub pool_memory_budget_mb: u64,
    /// Policy when the shared `workerd` process crashes unexpectedly.
    pub crash_policy: CrashPolicy,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            pool_memory_budget_mb: 512,
            crash_policy: CrashPolicy::Resync,
        }
    }
}

/// Core orchestrator for the shared `workerd` containerd Runtime v2 Shim.
///
/// Platform-agnostic: used by `shim-containerd` on Linux (via TTRPC) and by the
/// local dev server/CLI on macOS & Linux.
#[derive(Clone)]
pub struct SharedShimEngine {
    config: EngineConfig,
    tasks: TaskStore,
    logs: LogRouter,
    assets: AssetRouter,
    r2: R2Router,
    outbound: OutboundRouter,
    backend: Arc<dyn WorkerdBackend>,
}

impl SharedShimEngine {
    pub fn new(
        config: EngineConfig,
        backend: Arc<dyn WorkerdBackend>,
        logs: LogRouter,
    ) -> Self {
        Self::with_routers(
            config,
            backend,
            logs,
            AssetRouter::new(),
            R2Router::new(),
            OutboundRouter::new(),
        )
    }

    pub fn with_routers(
        config: EngineConfig,
        backend: Arc<dyn WorkerdBackend>,
        logs: LogRouter,
        assets: AssetRouter,
        r2: R2Router,
        outbound: OutboundRouter,
    ) -> Self {
        Self {
            config,
            tasks: TaskStore::new(),
            logs,
            assets,
            r2,
            outbound,
            backend,
        }
    }

    pub fn subscribe_events(&self) -> tokio::sync::broadcast::Receiver<TaskEvent> {
        self.tasks.subscribe_events()
    }

    /// Runtime v2 `Create`: extracts OCI bundle, validates memory budget, registers logical task.
    pub async fn create_task(
        &self,
        id: impl Into<String>,
        bundle_path: PathBuf,
    ) -> Result<TaskStateSnapshot> {
        let id = id.into();
        let spec = load_oci_bundle(&bundle_path)?;

        let used = self.tasks.total_allocated_memory_mb().await;
        if used + spec.memory_limit_mb > self.config.pool_memory_budget_mb {
            return Err(ShimError::MemoryBudgetExceeded {
                requested_mb: spec.memory_limit_mb,
                available_mb: self.config.pool_memory_budget_mb.saturating_sub(used),
            });
        }

        let (exit_tx, _exit_rx) = watch::channel(None);
        let record = TaskRecord {
            id: id.clone(),
            bundle_path,
            spec,
            status: TaskStatus::Created,
            generation: 1,
            exit_code: None,
            listen_addr: None,
            proxy_shutdown: None,
            exit_tx,
        };

        let snap = self.tasks.insert(record).await?;
        self.tasks.emit(TaskEvent::Created { id });
        Ok(snap)
    }

    /// Runtime v2 `Start`: registers worker in `workerd` and binds Pod HTTP ingress proxy.
    ///
    /// Pass `listener = None` in local mode (binds `127.0.0.1:0`), or a pre-bound
    /// Pod-NetNS `TcpListener` on Linux.
    pub async fn start_task(
        &self,
        id: &str,
        listener: Option<TcpListener>,
    ) -> Result<TaskStateSnapshot> {
        let (spec, generation) = {
            let guard = self.tasks.read_map().await;
            let rec = guard
                .get(id)
                .ok_or_else(|| ShimError::TaskNotFound(id.to_string()))?;
            if rec.status != TaskStatus::Created {
                return Err(ShimError::InvalidState {
                    task_id: id.to_string(),
                    reason: format!("expected CREATED, got {:?}", rec.status),
                });
            }
            (rec.spec.clone(), rec.generation)
        };

        let reg = WorkerRegistration::from_spec(&spec, generation);
        if let Some(assets_root) = &spec.assets_root {
            self.assets.register(id.to_string(), assets_root.clone()).await;
        }
        if !spec.r2_mounts.is_empty() {
            self.r2.register_all(id, &spec.r2_mounts).await;
        }
        self.outbound
            .register(id.to_string(), spec.resolv_conf_path.clone())
            .await;
        self.backend.register_worker(id, reg).await?;

        let listener = match listener {
            Some(l) => l,
            None => TcpListener::bind("127.0.0.1:0").await?,
        };
        let (addr, shutdown_tx) =
            spawn_task_proxy(id.to_string(), listener, Arc::clone(&self.backend)).await?;

        let snap = {
            let mut guard = self.tasks.write_map().await;
            let rec = guard
                .get_mut(id)
                .ok_or_else(|| ShimError::TaskNotFound(id.to_string()))?;
            rec.status = TaskStatus::Running;
            rec.listen_addr = Some(addr);
            rec.proxy_shutdown = Some(shutdown_tx);
            rec.snapshot()
        };

        self.tasks.emit(TaskEvent::Started {
            id: id.to_string(),
            generation,
        });
        info!(task_id = %id, %addr, generation, "started workerd task");
        Ok(snap)
    }

    /// Rolling-update / Restart: reloads bundle from disk, increments generation, and hot-swaps route.
    pub async fn restart_task(&self, id: &str) -> Result<TaskStateSnapshot> {
        let (bundle_path, next_gen) = {
            let guard = self.tasks.read_map().await;
            let rec = guard
                .get(id)
                .ok_or_else(|| ShimError::TaskNotFound(id.to_string()))?;
            if rec.status != TaskStatus::Running {
                return Err(ShimError::InvalidState {
                    task_id: id.to_string(),
                    reason: format!("cannot restart task in state {:?}", rec.status),
                });
            }
            (rec.bundle_path.clone(), rec.generation + 1)
        };

        let new_spec = load_oci_bundle(&bundle_path)?;
        let reg = WorkerRegistration::from_spec(&new_spec, next_gen);
        self.backend.register_worker(id, reg).await?;

        let mut guard = self.tasks.write_map().await;
        let rec = guard
            .get_mut(id)
            .ok_or_else(|| ShimError::TaskNotFound(id.to_string()))?;
        rec.spec = new_spec;
        rec.generation = next_gen;
        let snap = rec.snapshot();
        self.tasks.emit(TaskEvent::Started {
            id: id.to_string(),
            generation: next_gen,
        });
        Ok(snap)
    }

    /// Runtime v2 `Kill` / Stop: shuts down Pod proxy, evicts worker route, wakes `wait()`.
    pub async fn kill_task(&self, id: &str, exit_code: u32) -> Result<TaskStateSnapshot> {
        let shutdown = {
            let mut guard = self.tasks.write_map().await;
            let rec = guard
                .get_mut(id)
                .ok_or_else(|| ShimError::TaskNotFound(id.to_string()))?;
            if rec.status == TaskStatus::Stopped {
                return Ok(rec.snapshot());
            }
            rec.status = TaskStatus::Stopped;
            rec.exit_code = Some(exit_code);
            let _ = rec.exit_tx.send(Some(exit_code));
            rec.proxy_shutdown.take()
        };

        if let Some(tx) = shutdown {
            let _ = tx.send(());
        }
        // Best-effort route eviction in workerd
        if let Err(e) = self.backend.evict_worker(id).await {
            warn!(task_id = %id, "evict_worker during kill failed: {e}");
        }

        self.tasks.emit(TaskEvent::Exited {
            id: id.to_string(),
            exit_code,
        });
        self.tasks.get_snapshot(id).await
    }

    /// Runtime v2 `Delete`: removes stopped task metadata and log buffer.
    pub async fn delete_task(&self, id: &str) -> Result<TaskStateSnapshot> {
        let snap = {
            let mut guard = self.tasks.write_map().await;
            let rec = guard
                .get(id)
                .ok_or_else(|| ShimError::TaskNotFound(id.to_string()))?;
            if rec.status == TaskStatus::Running {
                return Err(ShimError::InvalidState {
                    task_id: id.to_string(),
                    reason: "cannot delete a RUNNING task; kill it first".to_string(),
                });
            }
            let rec = guard.remove(id).unwrap();
            rec.snapshot()
        };

        self.assets.remove(id).await;
        self.r2.remove_task(id).await;
        self.outbound.remove(id).await;
        self.logs.remove_task(id).await;
        self.tasks.emit(TaskEvent::Deleted { id: id.to_string() });
        Ok(snap)
    }

    pub async fn state_task(&self, id: &str) -> Result<TaskStateSnapshot> {
        self.tasks.get_snapshot(id).await
    }

    pub async fn list_tasks(&self) -> Vec<TaskStateSnapshot> {
        self.tasks.list_snapshots().await
    }

    pub async fn wait_task(&self, id: &str) -> Result<u32> {
        self.tasks.wait(id).await
    }

    pub async fn tail_logs(&self, id: &str, limit: usize) -> Vec<LogEntry> {
        self.logs.tail(id, limit).await
    }

    pub fn log_router(&self) -> LogRouter {
        self.logs.clone()
    }

    pub async fn task_bundle_spec(&self, id: &str) -> Result<crate::bundle::WorkerBundleSpec> {
        let guard = self.tasks.read_map().await;
        guard
            .get(id)
            .map(|r| r.spec.clone())
            .ok_or_else(|| ShimError::TaskNotFound(id.to_string()))
    }

    /// Handles a detected `workerd` process crash according to `EngineConfig::crash_policy`.
    pub async fn handle_backend_crash(&self) -> Result<usize> {
        let running_ids: Vec<(String, WorkerRegistration)> = {
            let guard = self.tasks.read_map().await;
            guard
                .values()
                .filter(|t| t.status == TaskStatus::Running)
                .map(|t| (t.id.clone(), WorkerRegistration::from_spec(&t.spec, t.generation)))
                .collect()
        };

        let affected = running_ids.len();
        let policy_name = match self.config.crash_policy {
            CrashPolicy::Resync => "resync",
            CrashPolicy::FailFast => "fail_fast",
        };
        self.tasks.emit(TaskEvent::BackendCrashDetected {
            affected_tasks: affected,
            policy: policy_name.to_string(),
        });

        match self.config.crash_policy {
            CrashPolicy::Resync => {
                for (id, reg) in running_ids {
                    self.backend.register_worker(&id, reg).await?;
                }
            }
            CrashPolicy::FailFast => {
                for (id, _) in running_ids {
                    let _ = self.kill_task(&id, 137).await;
                }
            }
        }

        Ok(affected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workerd::InMemoryMockBackend;

    fn sample_bundle_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples/hello-js")
    }

    #[tokio::test]
    async fn full_lifecycle_proxy_logs_and_crash_resync() {
        let logs = LogRouter::new();
        let backend = Arc::new(InMemoryMockBackend::new(logs.clone()));
        let engine = SharedShimEngine::new(
            EngineConfig {
                pool_memory_budget_mb: 64,
                crash_policy: CrashPolicy::Resync,
            },
            backend.clone(),
            logs,
        );

        // 1. Create & Start
        let created = engine
            .create_task("pod-a", sample_bundle_path())
            .await
            .unwrap();
        assert_eq!(created.status, TaskStatus::Created);
        assert_eq!(created.memory_limit_mb, 32);

        let started = engine.start_task("pod-a", None).await.unwrap();
        assert_eq!(started.status, TaskStatus::Running);
        let addr = started.listen_addr.expect("proxy listen addr");

        // 2. HTTP Readiness Probe & Data Plane Request
        let client = reqwest::Client::new();
        let probe = client
            .get(format!("http://{addr}/healthz"))
            .send()
            .await
            .unwrap();
        assert_eq!(probe.status(), 200);

        let resp = client
            .get(format!("http://{addr}/hello"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let json: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(json["taskId"], "pod-a");
        assert_eq!(json["app"], "hello-js");
        assert_eq!(json["hasSecret"], true);
        assert_eq!(json["generation"], 1);

        // 3. Rolling update (generation bump)
        let restarted = engine.restart_task("pod-a").await.unwrap();
        assert_eq!(restarted.generation, 2);

        // 4. Memory budget enforcement (pool is 64MiB; pod-a uses 32, pod-b uses 32, pod-c fails)
        engine
            .create_task("pod-b", sample_bundle_path())
            .await
            .unwrap();
        let err = engine
            .create_task("pod-c", sample_bundle_path())
            .await
            .unwrap_err();
        assert!(matches!(err, ShimError::MemoryBudgetExceeded { .. }));

        // 5. Simulate workerd crash & Resync recovery
        backend.simulate_crash().await;
        assert_eq!(backend.registered_count().await, 0);
        let recovered = engine.handle_backend_crash().await.unwrap();
        assert_eq!(recovered, 1); // pod-a was Running
        assert_eq!(backend.registered_count().await, 1);

        // 6. kubectl logs tailing
        let entries = engine.tail_logs("pod-a", 10).await;
        assert!(!entries.is_empty());

        // 7. Wait + Kill + Delete
        let engine_wait = engine.clone();
        let wait_handle = tokio::spawn(async move { engine_wait.wait_task("pod-a").await });
        tokio::task::yield_now().await;

        let stopped = engine.kill_task("pod-a", 143).await.unwrap();
        assert_eq!(stopped.status, TaskStatus::Stopped);
        assert_eq!(wait_handle.await.unwrap().unwrap(), 143);

        engine.delete_task("pod-a").await.unwrap();
        assert!(engine.state_task("pod-a").await.is_err());
    }

    #[tokio::test]
    async fn crash_fail_fast_marks_tasks_oom_exited() {
        let logs = LogRouter::new();
        let backend = Arc::new(InMemoryMockBackend::new(logs.clone()));
        let engine = SharedShimEngine::new(
            EngineConfig {
                pool_memory_budget_mb: 128,
                crash_policy: CrashPolicy::FailFast,
            },
            backend.clone(),
            logs,
        );

        engine
            .create_task("pod-failfast", sample_bundle_path())
            .await
            .unwrap();
        engine.start_task("pod-failfast", None).await.unwrap();

        backend.simulate_crash().await;
        let affected = engine.handle_backend_crash().await.unwrap();
        assert_eq!(affected, 1);

        let snap = engine.state_task("pod-failfast").await.unwrap();
        assert_eq!(snap.status, TaskStatus::Stopped);
        assert_eq!(snap.exit_code, Some(137));
    }

    #[test]
    fn embedded_workerd_config_generates_runtime_files() {
        let token = crate::workerd::generate_random_token().unwrap();
        assert_eq!(token.len(), 64);

        let dir = std::env::temp_dir().join(format!("workerd-shim-test-{}", std::process::id()));
        let cfg_path = crate::workerd::WorkerdProcessBackend::prepare_embedded_config(&dir)
            .unwrap();

        let capnp = std::fs::read_to_string(&cfg_path).unwrap();
        assert!(capnp.contains("fromEnvironment = \"SHIM_CONTROL_TOKEN\""));
        assert!(!capnp.contains(&token), "control token must not be written to disk");
        assert!(dir.join("dispatcher.js").is_file());

        {
            let _backend = crate::workerd::WorkerdProcessBackend::with_owned_runtime_dir(
                PathBuf::from("workerd"),
                cfg_path,
                "127.0.0.1:19999".to_string(),
                token,
                LogRouter::new(),
                Some(dir.clone()),
                String::new(),
            );
        }
        assert!(!dir.exists(), "owned runtime dir should be cleaned up on drop");
    }

    #[tokio::test]
    async fn custom_app_dir_and_static_assets_server() {
        let dir = std::env::temp_dir().join(format!("workerd-assets-test-{}", std::process::id()));
        let dist = dir.join("rootfs/opt/workerd-artifact/apps/worker/dist");
        let assets_dir = dist.join("assets");
        std::fs::create_dir_all(&assets_dir).unwrap();
        std::fs::write(
            dir.join("config.json"),
            serde_json::json!({
                "root": { "path": "rootfs" },
                "annotations": {
                    "workerd.shim/app-dir": "/opt/workerd-artifact/apps/worker/dist",
                    "workerd.shim/main-module": "worker.mjs",
                    "workerd.shim/assets-dir": "/opt/workerd-artifact/apps/worker/dist/assets",
                    "workerd.shim/compatibility-date": "2026-10-29",
                    "workerd.shim/compatibility-flags": "fetch_redirect_error",
                    "workerd.shim/allow-outbound": "true"
                }
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(dist.join("worker.mjs"), "export default { fetch() { return new Response('ok'); } };").unwrap();
        std::fs::write(assets_dir.join("index.html"), "<h1>Studio</h1>").unwrap();

        let spec = crate::bundle::load_oci_bundle(&dir).unwrap();
        assert_eq!(spec.main_module, "worker.mjs");
        assert_eq!(spec.compatibility_date, "2026-10-29");
        assert_eq!(spec.compatibility_flags, vec!["fetch_redirect_error"]);
        assert!(spec.allow_outbound);
        assert!(spec.assets_root.is_some());
        assert!(!spec.modules.contains_key("assets/index.html"));

        let router = AssetRouter::new();
        router
            .register("studio-1".to_string(), spec.assets_root.unwrap())
            .await;
        let r2_router = R2Router::new();
        let r2_dir = dir.join("pvc-r2");
        let mut r2_map = std::collections::BTreeMap::new();
        r2_map.insert("BLOBS".to_string(), r2_dir.clone());
        r2_router.register_all("studio-1", &r2_map).await;

        let addr = crate::assets::spawn_internal_service(
            "secret-tok".to_string(),
            router,
            r2_router,
            OutboundRouter::new(),
        )
        .await
        .unwrap();

        let client = reqwest::Client::new();
        let unauth = client
            .get(format!("http://{addr}/_internal/assets/studio-1/"))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), 401);

        let ok = client
            .get(format!("http://{addr}/_internal/assets/studio-1/"))
            .bearer_auth("secret-tok")
            .send()
            .await
            .unwrap();
        assert_eq!(ok.status(), 200);
        assert_eq!(ok.text().await.unwrap(), "<h1>Studio</h1>");

        // R2 PUT / HEAD / GET / Range / DELETE
        let put = client
            .put(format!("http://{addr}/_internal/r2/studio-1/BLOBS/manifests/v1.json"))
            .bearer_auth("secret-tok")
            .body("{\"ok\":true}")
            .send()
            .await
            .unwrap();
        assert_eq!(put.status(), 200);

        let head = client
            .head(format!("http://{addr}/_internal/r2/studio-1/BLOBS/manifests/v1.json"))
            .bearer_auth("secret-tok")
            .send()
            .await
            .unwrap();
        assert_eq!(head.status(), 200);

        let range_get = client
            .get(format!("http://{addr}/_internal/r2/studio-1/BLOBS/manifests/v1.json"))
            .bearer_auth("secret-tok")
            .header("range", "bytes=0-6")
            .send()
            .await
            .unwrap();
        assert_eq!(range_get.status(), 206);
        assert_eq!(range_get.text().await.unwrap(), "{\"ok\":t");

        let del = client
            .delete(format!("http://{addr}/_internal/r2/studio-1/BLOBS/manifests/v1.json"))
            .bearer_auth("secret-tok")
            .send()
            .await
            .unwrap();
        assert_eq!(del.status(), 204);

        let _ = std::fs::remove_dir_all(&dir);
    }
}

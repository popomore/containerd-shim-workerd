pub mod consts;
pub mod error;
pub mod net;
pub mod oci;
pub mod runtime;

use std::path::PathBuf;
use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};

use crate::error::{Result, ShimError};
use crate::net::inbound::spawn_task_proxy;
use crate::net::outbound::OutboundPoolRegistry;
use crate::oci::bundle::{TaskBundleMeta, load_oci_bundle};
use crate::oci::task::{TaskEvent, TaskRecord, TaskStateSnapshot, TaskStatus, TaskStore};
use crate::runtime::logs::{LogEntry, LogRouter};
use crate::runtime::workerd::{CrashPolicy, WorkerRegistration, WorkerdBackend};

#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Total memory budget (MiB) allowed across all active tasks in this workerd pool.
    /// `0` disables the pool admission cap and defers admission control to Kubernetes.
    pub pool_memory_budget_mb: u64,
    /// Policy when the shared `workerd` process crashes unexpectedly.
    pub crash_policy: CrashPolicy,
}

#[derive(Debug, Clone, Default)]
pub struct CrashRecoveryReport {
    pub affected_tasks: usize,
    pub killed_task_ids: Vec<String>,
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
#[derive(Clone)]
pub struct SharedShimEngine {
    config: EngineConfig,
    tasks: TaskStore,
    logs: LogRouter,
    outbound_pools: OutboundPoolRegistry,
    backend: Arc<dyn WorkerdBackend>,
}

impl SharedShimEngine {
    pub fn new(config: EngineConfig, backend: Arc<dyn WorkerdBackend>, logs: LogRouter) -> Self {
        Self {
            config,
            tasks: TaskStore::new(),
            logs,
            outbound_pools: OutboundPoolRegistry::new(),
            backend,
        }
    }

    pub fn subscribe_events(&self) -> tokio::sync::broadcast::Receiver<TaskEvent> {
        self.tasks.subscribe_events()
    }

    /// Runtime v2 `Create`: loads standard OCI bundle (`config.json` + `wrangler.json`),
    /// enforces memory budget, and registers logical task.
    pub async fn create_task(
        &self,
        id: impl Into<String>,
        bundle_path: PathBuf,
    ) -> Result<TaskStateSnapshot> {
        let id = id.into();
        let spec = load_oci_bundle(&bundle_path)?;
        let meta = TaskBundleMeta::from(&spec);

        if self.config.pool_memory_budget_mb > 0 {
            let used = self.tasks.total_allocated_memory_mb().await;
            if used + meta.memory_limit_mb > self.config.pool_memory_budget_mb {
                return Err(ShimError::MemoryBudgetExceeded {
                    requested_mb: meta.memory_limit_mb,
                    available_mb: self.config.pool_memory_budget_mb.saturating_sub(used),
                });
            }
        }

        let (exit_tx, _exit_rx) = watch::channel(None);
        let record = TaskRecord {
            id: id.clone(),
            bundle_path,
            meta,
            status: TaskStatus::Created,
            generation: 1,
            exit_code: None,
            listen_addr: None,
            proxy_shutdown: None,
            exit_tx,
        };

        let snap = self.tasks.insert(record).await?;
        self.logs.register_task(&id).await;
        self.tasks.emit(TaskEvent::Created { id });
        Ok(snap)
    }

    /// Runtime v2 `Start`: links native `AssetsService` directory (when declared),
    /// registers worker in `workerd`, and starts the streaming Pod HTTP ingress proxy.
    pub async fn start_task(
        &self,
        id: &str,
        listener: Option<TcpListener>,
    ) -> Result<TaskStateSnapshot> {
        let (bundle_path, generation) = {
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
            (rec.bundle_path.clone(), rec.generation)
        };

        let spec = load_oci_bundle(&bundle_path)?;
        if let Some(assets_root) = &spec.assets_root {
            self.backend.link_assets(id, assets_root)?;
        }

        let reg = WorkerRegistration::from_spec(&spec, generation);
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
        if let Some(assets_root) = &new_spec.assets_root {
            self.backend.link_assets(id, assets_root)?;
        } else {
            self.backend.unlink_assets(id);
        }

        let reg = WorkerRegistration::from_spec(&new_spec, next_gen);
        self.backend.register_worker(id, reg).await?;

        let new_meta = TaskBundleMeta::from(&new_spec);
        let mut guard = self.tasks.write_map().await;
        let rec = guard
            .get_mut(id)
            .ok_or_else(|| ShimError::TaskNotFound(id.to_string()))?;
        rec.meta = new_meta;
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
        self.outbound_pools.evict(id).await;
        self.logs.close_fifos(id).await;
        if let Err(e) = self.backend.evict_worker(id).await {
            warn!(task_id = %id, "evict_worker during kill failed: {e}");
        }

        self.tasks.emit(TaskEvent::Exited {
            id: id.to_string(),
            exit_code,
        });
        self.tasks.get_snapshot(id).await
    }

    /// Runtime v2 `Delete`: removes stopped task metadata, asset symlink, and log buffer.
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

        self.outbound_pools.evict(id).await;
        self.backend.unlink_assets(id);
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

    pub fn task_store(&self) -> TaskStore {
        self.tasks.clone()
    }

    pub fn outbound_pools(&self) -> OutboundPoolRegistry {
        self.outbound_pools.clone()
    }

    pub async fn set_task_netns(&self, id: &str, netns_path: Option<String>) {
        self.tasks.set_netns_path(id, netns_path).await;
    }

    pub async fn task_bundle_meta(&self, id: &str) -> Result<TaskBundleMeta> {
        let guard = self.tasks.read_map().await;
        guard
            .get(id)
            .map(|r| r.meta.clone())
            .ok_or_else(|| ShimError::TaskNotFound(id.to_string()))
    }

    /// Handles a detected `workerd` process crash according to `EngineConfig::crash_policy`.
    pub async fn handle_backend_crash(&self) -> Result<CrashRecoveryReport> {
        let running: Vec<(String, PathBuf, u64)> = {
            let guard = self.tasks.read_map().await;
            guard
                .values()
                .filter(|t| t.status == TaskStatus::Running)
                .map(|t| (t.id.clone(), t.bundle_path.clone(), t.generation))
                .collect()
        };

        let affected = running.len();
        let policy_name = match self.config.crash_policy {
            CrashPolicy::Resync => "resync",
            CrashPolicy::FailFast => "fail_fast",
        };
        self.tasks.emit(TaskEvent::BackendCrashDetected {
            affected_tasks: affected,
            policy: policy_name.to_string(),
        });

        let mut killed_task_ids = Vec::new();
        match self.config.crash_policy {
            CrashPolicy::Resync => {
                for (id, bundle_path, generation) in running {
                    let spec = load_oci_bundle(&bundle_path)?;
                    if let Some(assets_root) = &spec.assets_root {
                        let _ = self.backend.link_assets(&id, assets_root);
                    }
                    let reg = WorkerRegistration::from_spec(&spec, generation);
                    self.backend.register_worker(&id, reg).await?;
                }
            }
            CrashPolicy::FailFast => {
                for (id, _, _) in running {
                    if self.kill_task(&id, 137).await.is_ok() {
                        killed_task_ids.push(id);
                    }
                }
            }
        }

        Ok(CrashRecoveryReport {
            affected_tasks: affected,
            killed_task_ids,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::runtime::workerd::InMemoryMockBackend;

    fn sample_bundle_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/hello-js")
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

        let created = engine
            .create_task("pod-a", sample_bundle_path())
            .await
            .unwrap();
        assert_eq!(created.status, TaskStatus::Created);
        assert_eq!(created.memory_limit_mb, 32);

        let started = engine.start_task("pod-a", None).await.unwrap();
        assert_eq!(started.status, TaskStatus::Running);
        let addr = started.listen_addr.expect("proxy listen addr");

        let client = crate::net::http::build_test_http_client();
        let probe = client
            .get(format!("http://{addr}/healthz").parse().unwrap())
            .await
            .unwrap();
        assert_eq!(probe.status(), 200);

        let resp = client
            .get(format!("http://{addr}/hello").parse().unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let bytes = http_body_util::BodyExt::collect(resp.into_body())
            .await
            .unwrap()
            .to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["taskId"], "pod-a");
        assert_eq!(json["app"], "hello-js");
        assert_eq!(json["hasSecret"], true);
        assert_eq!(json["generation"], 1);

        let restarted = engine.restart_task("pod-a").await.unwrap();
        assert_eq!(restarted.generation, 2);

        engine
            .create_task("pod-b", sample_bundle_path())
            .await
            .unwrap();
        let err = engine
            .create_task("pod-c", sample_bundle_path())
            .await
            .unwrap_err();
        assert!(matches!(err, ShimError::MemoryBudgetExceeded { .. }));

        backend.simulate_crash().await;
        assert_eq!(backend.registered_count().await, 0);
        let report = engine.handle_backend_crash().await.unwrap();
        assert_eq!(report.affected_tasks, 1);
        assert!(report.killed_task_ids.is_empty());
        assert_eq!(backend.registered_count().await, 1);

        let entries = engine.tail_logs("pod-a", 10).await;
        assert!(!entries.is_empty());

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
        let report = engine.handle_backend_crash().await.unwrap();
        assert_eq!(report.affected_tasks, 1);
        assert_eq!(report.killed_task_ids, vec!["pod-failfast"]);

        let snap = engine.state_task("pod-failfast").await.unwrap();
        assert_eq!(snap.status, TaskStatus::Stopped);
        assert_eq!(snap.exit_code, Some(137));
    }

    #[test]
    fn embedded_workerd_config_generates_runtime_files_and_cleans_on_drop() {
        let token = crate::runtime::workerd::generate_random_token().unwrap();
        assert_eq!(token.len(), 64);

        let dir = std::env::temp_dir().join(format!("workerd-shim-test-{}", std::process::id()));
        let r2_dir =
            std::env::temp_dir().join(format!("workerd-shim-r2-test-{}", std::process::id()));
        let cfg_path = crate::runtime::workerd::WorkerdProcessBackend::prepare_embedded_config(
            &dir,
            Some(&r2_dir),
        )
        .unwrap();

        let capnp = std::fs::read_to_string(&cfg_path).unwrap();
        assert!(capnp.contains("fromEnvironment = \"SHIM_CONTROL_TOKEN\""));
        assert!(capnp.contains("bundled = \"/workerd/r2.js\""));
        assert!(capnp.contains("unix:workerd.sock"));
        assert!(capnp.contains("unix:outbound.sock"));
        assert!(
            !capnp.contains(&token),
            "control token must not be written to disk"
        );
        assert!(dir.join("dispatcher.js").is_file());
        assert!(dir.join("assets").is_dir());
        assert!(r2_dir.join("r2").is_dir());

        {
            let _backend = crate::runtime::workerd::WorkerdProcessBackend::new(
                crate::runtime::workerd::WorkerdProcessConfig {
                    workerd_bin: PathBuf::from("workerd"),
                    config_capnp: cfg_path,
                    socket_path: dir.join("workerd.sock"),
                    control_token: token,
                    isolate_memory_mb: 128,
                    logs: LogRouter::new(),
                    runtime_dir: dir.clone(),
                    cleanup_runtime_dir_on_drop: true,
                },
            );
        }
        assert!(
            !dir.exists(),
            "owned runtime dir should be cleaned up on drop"
        );
        assert!(
            r2_dir.join("r2").is_dir(),
            "persistent R2 state dir must survive runtime_dir cleanup on drop"
        );
        let _ = std::fs::remove_dir_all(&r2_dir);
    }

    #[tokio::test]
    async fn hickory_pod_resolver_parses_resolv_conf_and_hosts() {
        let dir = std::env::temp_dir().join(format!("workerd-dns-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let resolv_path = dir.join("resolv.conf");
        let hosts_path = dir.join("hosts");
        std::fs::write(
            &resolv_path,
            "nameserver 10.245.0.10\nsearch default.svc.cluster.local svc.cluster.local\noptions ndots:5\n",
        )
        .unwrap();
        std::fs::write(
            &hosts_path,
            "127.0.0.1 localhost\n10.244.0.42 my-pod.default.svc.cluster.local my-pod\n",
        )
        .unwrap();

        let resolver =
            crate::net::outbound::build_pod_resolver(&crate::oci::task::TaskNetworkContext {
                netns_path: None,
                resolv_conf_path: Some(resolv_path),
                hosts_path: Some(hosts_path),
            });
        let lookup = resolver.lookup_ip("my-pod.").await.unwrap();
        let ips: Vec<std::net::IpAddr> = lookup.iter().collect();
        assert_eq!(
            ips,
            vec!["10.244.0.42".parse::<std::net::IpAddr>().unwrap()]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wrangler_json_schema_validation_accepts_valid_and_rejects_invalid() {
        let valid_jsonc = r#"{
            // Standard Cloudflare wrangler.jsonc with comments, trailing commas, and typed vars
            "name": "studio",
            "main": "worker.mjs",
            "compatibility_date": "2026-10-29",
            "compatibility_flags": ["fetch_redirect_error"],
            "vars": {
                "APP_ENV": "prod",
                "FEATURE_FLAG": true,
                "MAX_RETRIES": 3,
                "NESTED": { "url": "https://example.com//keep" },
            },
            /* native assets & R2 bindings */
            "assets": { "directory": "assets", "binding": "ASSETS" },
            "r2_buckets": [{ "binding": "BLOBS", "bucket_name": "studio-blobs" }],
        }"#;
        let parsed = crate::oci::bundle::parse_and_validate_wrangler_json(
            valid_jsonc,
            Path::new("wrangler.jsonc"),
        )
        .unwrap();
        assert_eq!(parsed.main.as_deref(), Some("worker.mjs"));
        assert_eq!(parsed.r2_buckets.len(), 1);
        assert_eq!(parsed.r2_buckets[0].binding, "BLOBS");
        assert_eq!(parsed.vars["FEATURE_FLAG"], serde_json::json!(true));
        assert_eq!(
            parsed.vars["NESTED"]["url"],
            serde_json::json!("https://example.com//keep")
        );

        // Invalid compatibility_date format & missing required assets.directory must fail JSON Schema validation
        let invalid = r#"{
            "compatibility_date": "2026/10/29",
            "assets": { "binding": "ASSETS" }
        }"#;
        let err = crate::oci::bundle::parse_and_validate_wrangler_json(
            invalid,
            Path::new("wrangler.json"),
        )
        .unwrap_err();
        assert!(
            matches!(err, ShimError::InvalidBundle { ref reason, .. } if reason.contains("schema validation failed"))
        );
    }

    #[tokio::test]
    async fn engine_enforces_state_transitions_events_and_unlimited_budget() {
        let logs = LogRouter::new();
        let backend = Arc::new(InMemoryMockBackend::new(logs.clone()));
        let engine = SharedShimEngine::new(
            EngineConfig {
                pool_memory_budget_mb: 0, // unlimited
                crash_policy: CrashPolicy::Resync,
            },
            backend,
            logs,
        );
        let mut rx = engine.subscribe_events();

        engine
            .create_task("p1", sample_bundle_path())
            .await
            .unwrap();
        assert!(matches!(
            rx.recv().await.unwrap(),
            TaskEvent::Created { .. }
        ));
        assert_eq!(engine.list_tasks().await.len(), 1);
        assert!(engine.task_bundle_meta("p1").await.is_ok());

        // Cannot restart before start
        assert!(matches!(
            engine.restart_task("p1").await,
            Err(ShimError::InvalidState { .. })
        ));

        engine
            .set_task_netns("p1", Some("/var/run/netns/cni-x".to_string()))
            .await;
        assert_eq!(
            engine
                .task_bundle_meta("p1")
                .await
                .unwrap()
                .netns_path
                .as_deref(),
            Some("/var/run/netns/cni-x")
        );

        engine.start_task("p1", None).await.unwrap();
        assert!(matches!(
            rx.recv().await.unwrap(),
            TaskEvent::Started { .. }
        ));

        // Cannot start twice or delete while running
        assert!(matches!(
            engine.start_task("p1", None).await,
            Err(ShimError::InvalidState { .. })
        ));
        assert!(matches!(
            engine.delete_task("p1").await,
            Err(ShimError::InvalidState { .. })
        ));

        // Unlimited budget allows creating more tasks freely
        engine
            .create_task("p2", sample_bundle_path())
            .await
            .unwrap();
        engine
            .create_task("p3", sample_bundle_path())
            .await
            .unwrap();
        assert_eq!(engine.list_tasks().await.len(), 3);

        engine.kill_task("p1", 0).await.unwrap();
        // Idempotent kill on stopped task
        let again = engine.kill_task("p1", 9).await.unwrap();
        assert_eq!(again.status, TaskStatus::Stopped);

        engine.delete_task("p1").await.unwrap();
        engine.outbound_pools().evict("p1").await;
    }
}

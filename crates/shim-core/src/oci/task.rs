use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::{RwLock, broadcast, watch};

use crate::error::{Result, ShimError};
use crate::oci::bundle::TaskBundleMeta;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskStatus {
    Created,
    Running,
    Stopped,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskStateSnapshot {
    pub id: String,
    pub status: TaskStatus,
    pub generation: u64,
    pub exit_code: Option<u32>,
    pub listen_addr: Option<SocketAddr>,
    pub memory_limit_mb: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TaskEvent {
    Created {
        id: String,
    },
    Started {
        id: String,
        generation: u64,
    },
    Exited {
        id: String,
        exit_code: u32,
    },
    Deleted {
        id: String,
    },
    BackendCrashDetected {
        affected_tasks: usize,
        policy: String,
    },
}

pub(crate) struct TaskRecord {
    pub id: String,
    pub bundle_path: PathBuf,
    pub meta: TaskBundleMeta,
    pub status: TaskStatus,
    pub generation: u64,
    pub exit_code: Option<u32>,
    pub listen_addr: Option<SocketAddr>,
    pub proxy_shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    pub exit_tx: watch::Sender<Option<u32>>,
}

impl TaskRecord {
    pub fn snapshot(&self) -> TaskStateSnapshot {
        TaskStateSnapshot {
            id: self.id.clone(),
            status: self.status,
            generation: self.generation,
            exit_code: self.exit_code,
            listen_addr: self.listen_addr,
            memory_limit_mb: self.meta.memory_limit_mb,
        }
    }
}

#[derive(Clone)]
pub struct TaskStore {
    inner: Arc<RwLock<HashMap<String, TaskRecord>>>,
    events_tx: broadcast::Sender<TaskEvent>,
}

impl Default for TaskStore {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone)]
pub struct TaskNetworkContext {
    pub netns_path: Option<String>,
    pub resolv_conf_path: Option<PathBuf>,
    pub hosts_path: Option<PathBuf>,
}

impl TaskStore {
    pub fn new() -> Self {
        let (events_tx, _) = broadcast::channel(256);
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
            events_tx,
        }
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<TaskEvent> {
        self.events_tx.subscribe()
    }

    pub fn emit(&self, event: TaskEvent) {
        let _ = self.events_tx.send(event);
    }

    fn allocated_memory_mb(records: &HashMap<String, TaskRecord>) -> u64 {
        records
            .values()
            .filter(|t| t.status != TaskStatus::Stopped)
            .fold(0u64, |used, t| used.saturating_add(t.meta.memory_limit_mb))
    }

    pub async fn total_allocated_memory_mb(&self) -> u64 {
        let guard = self.inner.read().await;
        Self::allocated_memory_mb(&guard)
    }

    /// Check the pool budget and reserve memory in one write-locked operation.
    pub(crate) async fn insert(
        &self,
        record: TaskRecord,
        budget_mb: u64,
    ) -> Result<TaskStateSnapshot> {
        let mut guard = self.inner.write().await;
        if guard.contains_key(&record.id) {
            return Err(ShimError::TaskAlreadyExists(record.id));
        }
        if budget_mb != 0 && record.status != TaskStatus::Stopped {
            let available_mb = budget_mb.saturating_sub(Self::allocated_memory_mb(&guard));
            if record.meta.memory_limit_mb > available_mb {
                return Err(ShimError::MemoryBudgetExceeded {
                    requested_mb: record.meta.memory_limit_mb,
                    available_mb,
                });
            }
        }
        let snap = record.snapshot();
        guard.insert(record.id.clone(), record);
        Ok(snap)
    }

    pub async fn get_snapshot(&self, id: &str) -> Result<TaskStateSnapshot> {
        let guard = self.inner.read().await;
        guard
            .get(id)
            .map(TaskRecord::snapshot)
            .ok_or_else(|| ShimError::TaskNotFound(id.to_string()))
    }

    pub async fn list_snapshots(&self) -> Vec<TaskStateSnapshot> {
        let guard = self.inner.read().await;
        guard.values().map(TaskRecord::snapshot).collect()
    }

    pub(crate) async fn write_map(
        &self,
    ) -> tokio::sync::RwLockWriteGuard<'_, HashMap<String, TaskRecord>> {
        self.inner.write().await
    }

    pub(crate) async fn read_map(
        &self,
    ) -> tokio::sync::RwLockReadGuard<'_, HashMap<String, TaskRecord>> {
        self.inner.read().await
    }

    pub async fn get_bundle_path(&self, id: &str) -> Option<PathBuf> {
        let guard = self.inner.read().await;
        guard.get(id).map(|r| r.bundle_path.clone())
    }

    pub async fn get_network_context(&self, id: &str) -> Option<TaskNetworkContext> {
        let guard = self.inner.read().await;
        guard.get(id).map(|r| TaskNetworkContext {
            netns_path: r.meta.netns_path.clone(),
            resolv_conf_path: r.meta.resolv_conf_path.clone(),
            hosts_path: r.meta.hosts_path.clone(),
        })
    }

    pub async fn set_netns_path(&self, id: &str, netns_path: Option<String>) {
        if let Some(rec) = self.inner.write().await.get_mut(id) {
            rec.meta.netns_path = netns_path;
        }
    }

    /// Blocks until the task transitions to `Stopped` and returns its exit code.
    pub async fn wait(&self, id: &str) -> Result<u32> {
        let mut rx = {
            let guard = self.inner.read().await;
            let rec = guard
                .get(id)
                .ok_or_else(|| ShimError::TaskNotFound(id.to_string()))?;
            if let Some(code) = rec.exit_code {
                return Ok(code);
            }
            rec.exit_tx.subscribe()
        };

        loop {
            rx.changed().await.map_err(|_| ShimError::InvalidState {
                task_id: id.to_string(),
                reason: "task deleted while waiting".to_string(),
            })?;
            if let Some(code) = *rx.borrow() {
                return Ok(code);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn make_record(id: &str, mem_mb: u64, status: TaskStatus) -> TaskRecord {
        let (exit_tx, _) = watch::channel(if status == TaskStatus::Stopped {
            Some(0)
        } else {
            None
        });
        TaskRecord {
            id: id.to_string(),
            bundle_path: PathBuf::from(format!("/tmp/{id}")),
            meta: TaskBundleMeta {
                memory_limit_mb: mem_mb,
                container_port: 8080,
                netns_path: None,
                resolv_conf_path: Some(PathBuf::from("/tmp/resolv.conf")),
                hosts_path: Some(PathBuf::from("/tmp/hosts")),
                assets_root: None,
                annotations: BTreeMap::new(),
            },
            status,
            generation: 1,
            exit_code: (status == TaskStatus::Stopped).then_some(0),
            listen_addr: None,
            proxy_shutdown: None,
            exit_tx,
        }
    }

    #[tokio::test]
    async fn concurrent_admission_cannot_oversubscribe_memory_budget() {
        let store = TaskStore::new();
        let start = Arc::new(tokio::sync::Barrier::new(17));
        let mut handles = Vec::new();
        for id in 0..16 {
            let store = store.clone();
            let start = start.clone();
            handles.push(tokio::spawn(async move {
                start.wait().await;
                store
                    .insert(make_record(&format!("t{id}"), 32, TaskStatus::Created), 64)
                    .await
            }));
        }
        start.wait().await;
        let mut admitted = 0;
        for handle in handles {
            match handle.await.unwrap() {
                Ok(_) => admitted += 1,
                Err(ShimError::MemoryBudgetExceeded {
                    requested_mb: 32,
                    available_mb: 0,
                }) => {}
                Err(e) => panic!("unexpected admission result: {e}"),
            }
        }
        assert_eq!(admitted, 2);
        assert_eq!(store.total_allocated_memory_mb().await, 64);
    }

    #[tokio::test]
    async fn memory_budget_handles_overflow_and_stopped_tasks() {
        let store = TaskStore::new();
        store
            .insert(make_record("stopped", u64::MAX, TaskStatus::Stopped), 1)
            .await
            .unwrap();
        store
            .insert(make_record("huge", u64::MAX, TaskStatus::Created), u64::MAX)
            .await
            .unwrap();
        assert!(matches!(
            store
                .insert(make_record("extra", 1, TaskStatus::Created), u64::MAX)
                .await,
            Err(ShimError::MemoryBudgetExceeded {
                requested_mb: 1,
                available_mb: 0
            })
        ));
        assert!(matches!(
            store
                .insert(make_record("huge", 1, TaskStatus::Created), u64::MAX)
                .await,
            Err(ShimError::TaskAlreadyExists(_))
        ));
        store.write_map().await.get_mut("huge").unwrap().status = TaskStatus::Stopped;
        assert!(
            store
                .insert(make_record("extra", 1, TaskStatus::Created), 1)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn task_store_crud_memory_accounting_and_wait_edge_cases() {
        let store = TaskStore::default();
        let snap = store
            .insert(make_record("t1", 32, TaskStatus::Running), 0)
            .await
            .unwrap();
        assert_eq!(snap.id, "t1");

        // Duplicate insert must fail
        assert!(matches!(
            store
                .insert(make_record("t1", 32, TaskStatus::Created), 0)
                .await,
            Err(ShimError::TaskAlreadyExists(_))
        ));

        // Stopped task must not count toward active memory
        store
            .insert(make_record("t2", 64, TaskStatus::Stopped), 0)
            .await
            .unwrap();
        assert_eq!(store.total_allocated_memory_mb().await, 32);
        assert_eq!(store.list_snapshots().await.len(), 2);

        // Immediate wait on already-stopped task returns exit code
        assert_eq!(store.wait("t2").await.unwrap(), 0);
        assert!(matches!(
            store.wait("missing").await,
            Err(ShimError::TaskNotFound(_))
        ));

        // Network context & bundle path helpers
        store
            .set_netns_path("t1", Some("/var/run/netns/cni-1".to_string()))
            .await;
        let ctx = store.get_network_context("t1").await.unwrap();
        assert_eq!(ctx.netns_path.as_deref(), Some("/var/run/netns/cni-1"));
        assert_eq!(
            store.get_bundle_path("t1").await.as_deref(),
            Some(std::path::Path::new("/tmp/t1"))
        );

        // Deleting a task while waiting returns InvalidState
        let store_wait = store.clone();
        let handle = tokio::spawn(async move { store_wait.wait("t1").await });
        tokio::task::yield_now().await;
        store.write_map().await.remove("t1");
        assert!(matches!(
            handle.await.unwrap(),
            Err(ShimError::InvalidState { .. })
        ));
    }
}

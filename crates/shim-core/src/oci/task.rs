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

    pub async fn total_allocated_memory_mb(&self) -> u64 {
        let guard = self.inner.read().await;
        guard
            .values()
            .filter(|t| t.status != TaskStatus::Stopped)
            .map(|t| t.meta.memory_limit_mb)
            .sum()
    }

    pub(crate) async fn insert(&self, record: TaskRecord) -> Result<TaskStateSnapshot> {
        let mut guard = self.inner.write().await;
        if guard.contains_key(&record.id) {
            return Err(ShimError::TaskAlreadyExists(record.id));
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

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::sync::{RwLock, mpsc};

const MAX_LINES_PER_TASK: usize = 512;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub task_id: String,
    pub level: String,
    pub ts: String,
    pub msg: String,
}

#[derive(Debug, Deserialize)]
struct RawShimLog {
    __shim_log: bool,
    task_id: String,
    level: String,
    ts: String,
    msg: String,
}

/// Demultiplexes structured logs emitted by shared `workerd` processes into
/// per-task ring buffers and optional CRI stdout FIFO sinks (backing `kubectl logs`).
#[derive(Debug, Default, Clone)]
pub struct LogRouter {
    buffers: Arc<RwLock<HashMap<String, VecDeque<LogEntry>>>>,
    sinks: Arc<RwLock<HashMap<String, mpsc::UnboundedSender<String>>>>,
}

impl LogRouter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Attaches a CRI stdout FIFO path for a task so logs are streamed to `kubectl logs`.
    pub async fn attach_fifo(&self, task_id: String, fifo_path: PathBuf) {
        if fifo_path.as_os_str().is_empty() {
            return;
        }
        let (tx, mut rx) = mpsc::unbounded_channel::<String>();
        self.sinks.write().await.insert(task_id, tx);

        tokio::spawn(async move {
            let file = tokio::fs::OpenOptions::new()
                .write(true)
                .open(&fifo_path)
                .await;
            let Ok(mut f) = file else {
                return;
            };
            while let Some(line) = rx.recv().await {
                if f.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
                let _ = f.flush().await;
            }
        });
    }

    /// Parses a single stdout line from `workerd`. If it is a structured shim log,
    /// routes it to the target task's buffer and CRI FIFO sink, returning `true`.
    pub async fn ingest_line(&self, line: &str) -> bool {
        if let Ok(parsed) = serde_json::from_str::<RawShimLog>(line)
            && parsed.__shim_log
        {
            self.push(LogEntry {
                task_id: parsed.task_id,
                level: parsed.level,
                ts: parsed.ts,
                msg: parsed.msg,
            })
            .await;
            return true;
        }
        false
    }

    pub async fn push(&self, entry: LogEntry) {
        let formatted = format!("[{}] [{}] {}\n", entry.ts, entry.level, entry.msg);
        if let Some(tx) = self.sinks.read().await.get(&entry.task_id) {
            let _ = tx.send(formatted);
        }

        let mut guard = self.buffers.write().await;
        let q = guard.entry(entry.task_id.clone()).or_default();
        if q.len() >= MAX_LINES_PER_TASK {
            q.pop_front();
        }
        q.push_back(entry);
    }

    pub async fn tail(&self, task_id: &str, limit: usize) -> Vec<LogEntry> {
        let guard = self.buffers.read().await;
        let Some(q) = guard.get(task_id) else {
            return Vec::new();
        };
        let skip = q.len().saturating_sub(limit);
        q.iter().skip(skip).cloned().collect()
    }

    pub async fn remove_task(&self, task_id: &str) {
        self.sinks.write().await.remove(task_id);
        self.buffers.write().await.remove(task_id);
    }
}

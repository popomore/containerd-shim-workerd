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

#[derive(Debug)]
struct TaskFifos {
    stdout: Option<mpsc::UnboundedSender<String>>,
    stderr: Option<mpsc::UnboundedSender<String>>,
}

/// Demultiplexes structured logs emitted by shared `workerd` processes into
/// per-task ring buffers and CRI `stdout`/`stderr` FIFO sinks (`kubectl logs`).
///
/// Writes raw lines without extra timestamp prefixes because containerd's CRI
/// logger wraps each FIFO line with `<timestamp> stdout|stderr F <line>`.
#[derive(Debug, Default, Clone)]
pub struct LogRouter {
    buffers: Arc<RwLock<HashMap<String, VecDeque<LogEntry>>>>,
    sinks: Arc<RwLock<HashMap<String, TaskFifos>>>,
}

impl LogRouter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Attaches containerd CRI `stdout` and `stderr` FIFO paths for a task.
    pub async fn attach_fifos(
        &self,
        task_id: String,
        stdout_path: Option<PathBuf>,
        stderr_path: Option<PathBuf>,
    ) {
        let stdout = stdout_path
            .filter(|p| !p.as_os_str().is_empty())
            .map(spawn_fifo_writer);
        let stderr = stderr_path
            .filter(|p| !p.as_os_str().is_empty())
            .map(spawn_fifo_writer);

        if stdout.is_some() || stderr.is_some() {
            self.sinks
                .write()
                .await
                .insert(task_id, TaskFifos { stdout, stderr });
        }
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
        let raw_line = format!("{}\n", entry.msg);
        if let Some(fifos) = self.sinks.read().await.get(&entry.task_id) {
            let is_err = matches!(entry.level.as_str(), "error" | "warn");
            let target = if is_err {
                fifos.stderr.as_ref().or(fifos.stdout.as_ref())
            } else {
                fifos.stdout.as_ref()
            };
            if let Some(tx) = target {
                let _ = tx.send(raw_line);
            }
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

    /// Closes CRI `stdout`/`stderr` FIFO writers for a stopped task so containerd
    /// observes EOF immediately during `StopContainer`, while keeping the in-memory
    /// ring buffer until `remove_task`.
    pub async fn close_fifos(&self, task_id: &str) {
        self.sinks.write().await.remove(task_id);
    }

    pub async fn remove_task(&self, task_id: &str) {
        self.sinks.write().await.remove(task_id);
        self.buffers.write().await.remove(task_id);
    }
}

fn spawn_fifo_writer(fifo_path: PathBuf) -> mpsc::UnboundedSender<String> {
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    tokio::spawn(async move {
        let Ok(mut f) = tokio::fs::OpenOptions::new()
            .write(true)
            .open(&fifo_path)
            .await
        else {
            return;
        };
        while let Some(line) = rx.recv().await {
            if f.write_all(line.as_bytes()).await.is_err() {
                break;
            }
            let _ = f.flush().await;
        }
    });
    tx
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn log_router_ingests_json_routes_stdout_stderr_and_evicts_ring_buffer() {
        let dir = std::env::temp_dir().join(format!("workerd-logs-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let stdout_path = dir.join("stdout.log");
        let stderr_path = dir.join("stderr.log");
        std::fs::write(&stdout_path, "").unwrap();
        std::fs::write(&stderr_path, "").unwrap();

        let router = LogRouter::new();
        router
            .attach_fifos(
                "task-1".to_string(),
                Some(stdout_path.clone()),
                Some(stderr_path.clone()),
            )
            .await;

        // Plain non-JSON line returns false
        assert!(!router.ingest_line("plain workerd output").await);
        // JSON with __shim_log=false returns false
        assert!(
            !router
                .ingest_line(
                    r#"{"__shim_log":false,"task_id":"task-1","level":"info","ts":"t","msg":"no"}"#
                )
                .await
        );

        // Valid info and error lines route to stdout and stderr respectively
        assert!(
            router
                .ingest_line(
                    r#"{"__shim_log":true,"task_id":"task-1","level":"info","ts":"t1","msg":"hello-out"}"#
                )
                .await
        );
        assert!(
            router
                .ingest_line(
                    r#"{"__shim_log":true,"task_id":"task-1","level":"error","ts":"t2","msg":"boom-err"}"#
                )
                .await
        );

        // Close FIFOs so writers flush and exit while ring buffer stays intact
        router.close_fifos("task-1").await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        assert_eq!(
            std::fs::read_to_string(&stdout_path).unwrap(),
            "hello-out\n"
        );
        assert_eq!(std::fs::read_to_string(&stderr_path).unwrap(), "boom-err\n");
        assert_eq!(router.tail("task-1", 10).await.len(), 2);
        assert!(router.tail("missing", 10).await.is_empty());

        // Ring buffer caps at MAX_LINES_PER_TASK (512)
        for i in 0..(MAX_LINES_PER_TASK + 20) {
            router
                .push(LogEntry {
                    task_id: "task-1".to_string(),
                    level: "info".to_string(),
                    ts: "ts".to_string(),
                    msg: format!("line-{i}"),
                })
                .await;
        }
        let all = router.tail("task-1", MAX_LINES_PER_TASK + 100).await;
        assert_eq!(all.len(), MAX_LINES_PER_TASK);
        assert_eq!(
            all.last().unwrap().msg,
            format!("line-{}", MAX_LINES_PER_TASK + 19)
        );

        router.remove_task("task-1").await;
        assert!(router.tail("task-1", 10).await.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}

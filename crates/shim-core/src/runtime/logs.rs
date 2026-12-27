use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::sync::{RwLock, mpsc};

const MAX_LINES_PER_TASK: usize = 512;
const MAX_LINE_BYTES: usize = 16 * 1024;
const FIFO_QUEUE_CAPACITY: usize = 128;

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
    stdout: Option<mpsc::Sender<String>>,
    stderr: Option<mpsc::Sender<String>>,
    dropped: u64,
}

#[derive(Debug, Default)]
struct TaskLogs {
    buffer: VecDeque<LogEntry>,
    fifos: Option<TaskFifos>,
}

/// Demultiplexes structured logs emitted by shared `workerd` processes into
/// per-task ring buffers and CRI `stdout`/`stderr` FIFO sinks (`kubectl logs`).
///
/// Writes raw lines without extra timestamp prefixes because containerd's CRI
/// logger wraps each FIFO line with `<timestamp> stdout|stderr F <line>`.
#[derive(Debug, Default, Clone)]
pub struct LogRouter {
    tasks: Arc<RwLock<HashMap<String, TaskLogs>>>,
}

impl LogRouter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a live task before workerd can emit its logs.
    pub async fn register_task(&self, task_id: &str) {
        self.tasks
            .write()
            .await
            .entry(task_id.to_string())
            .or_default();
    }

    /// Attaches containerd CRI `stdout` and `stderr` FIFO paths for a task.
    pub async fn attach_fifos(
        &self,
        task_id: String,
        stdout_path: Option<PathBuf>,
        stderr_path: Option<PathBuf>,
    ) {
        let mut guard = self.tasks.write().await;
        let Some(task) = guard.get_mut(&task_id) else {
            return;
        };
        let stdout = stdout_path
            .filter(|p| !p.as_os_str().is_empty())
            .map(spawn_fifo_writer);
        let stderr = stderr_path
            .filter(|p| !p.as_os_str().is_empty())
            .map(spawn_fifo_writer);

        if stdout.is_some() || stderr.is_some() {
            task.fifos = Some(TaskFifos {
                stdout,
                stderr,
                dropped: 0,
            });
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

    pub async fn push(&self, mut entry: LogEntry) {
        let mut guard = self.tasks.write().await;
        // A log already in flight after Delete must not resurrect task state.
        let Some(task) = guard.get_mut(&entry.task_id) else {
            return;
        };
        truncate_utf8(&mut entry.msg, MAX_LINE_BYTES);
        truncate_utf8(&mut entry.level, 64);
        truncate_utf8(&mut entry.ts, 128);
        if let Some(fifos) = &mut task.fifos {
            let is_err = matches!(entry.level.as_str(), "error" | "warn");
            let target = if is_err {
                fifos.stderr.as_ref().or(fifos.stdout.as_ref())
            } else {
                fifos.stdout.as_ref()
            };
            if let Some(tx) = target
                && tx.try_send(format!("{}\n", entry.msg)).is_err()
            {
                fifos.dropped = fifos.dropped.saturating_add(1);
                if fifos.dropped.is_power_of_two() {
                    tracing::warn!(task_id = %entry.task_id, dropped = fifos.dropped,
                        "CRI log sink unavailable or full; retaining recent logs in ring buffer");
                }
            }
        }
        if task.buffer.len() >= MAX_LINES_PER_TASK {
            task.buffer.pop_front();
        }
        task.buffer.push_back(entry);
    }

    pub async fn tail(&self, task_id: &str, limit: usize) -> Vec<LogEntry> {
        let guard = self.tasks.read().await;
        let Some(task) = guard.get(task_id) else {
            return Vec::new();
        };
        let q = &task.buffer;
        let skip = q.len().saturating_sub(limit);
        q.iter().skip(skip).cloned().collect()
    }

    /// Closes CRI `stdout`/`stderr` FIFO writers for a stopped task so containerd
    /// observes EOF immediately during `StopContainer`, while keeping the in-memory
    /// ring buffer until `remove_task`.
    pub async fn close_fifos(&self, task_id: &str) {
        if let Some(task) = self.tasks.write().await.get_mut(task_id) {
            task.fifos = None;
        }
    }

    pub async fn remove_task(&self, task_id: &str) {
        self.tasks.write().await.remove(task_id);
    }
}

// shrink_to_fit is important: merely truncating a String retains its
// original allocation (which can be much larger than MAX_LINE_BYTES).
fn truncate_utf8(value: &mut String, max: usize) {
    if value.len() > max {
        let mut end = max;
        while !value.is_char_boundary(end) {
            end -= 1;
        }
        value.truncate(end);
        value.shrink_to_fit();
    }
}

fn spawn_fifo_writer(fifo_path: PathBuf) -> mpsc::Sender<String> {
    let (tx, rx) = mpsc::channel::<String>(FIFO_QUEUE_CAPACITY);
    tokio::spawn(run_fifo_writer(fifo_path, rx));
    tx
}

async fn run_fifo_writer(fifo_path: PathBuf, mut rx: mpsc::Receiver<String>) {
    // CRI paths on Unix are named pipes. Opening them through tokio::fs
    // can block a blocking-pool thread forever when the reader disappears.
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileTypeExt;
        if let Ok(meta) = std::fs::metadata(&fifo_path)
            && meta.file_type().is_fifo()
        {
            loop {
                match tokio::net::unix::pipe::OpenOptions::new().open_sender(&fifo_path) {
                    Ok(f) => {
                        drain_writer(f, &mut rx).await;
                        return;
                    }
                    Err(e) if e.raw_os_error() == Some(libc::ENXIO) && !rx.is_closed() => {
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                    Err(_) => return,
                }
            }
        }
    }
    let Ok(f) = tokio::fs::OpenOptions::new()
        .write(true)
        .open(&fifo_path)
        .await
    else {
        return;
    };
    drain_writer(f, &mut rx).await;
}

async fn drain_writer<W: tokio::io::AsyncWrite + Unpin>(mut f: W, rx: &mut mpsc::Receiver<String>) {
    while let Some(line) = rx.recv().await {
        // A permanently stalled reader must not retain a writer and its queue
        // after task removal. Healthy readers continue to receive logs normally.
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            f.write_all(line.as_bytes()).await?;
            f.flush().await
        })
        .await;
        if !matches!(result, Ok(Ok(()))) {
            tracing::warn!("CRI log writer stalled or failed; closing sink");
            break;
        }
    }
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
        router.register_task("task-1").await;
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
        assert!(
            router
                .ingest_line(
                    r#"{"__shim_log":true,"task_id":"task-1","level":"info","ts":"t","msg":"late"}"#
                )
                .await
        );
        assert!(router.tail("task-1", 10).await.is_empty());
        assert!(router.tasks.read().await.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn slow_fifo_is_bounded_and_large_records_are_truncated() {
        let router = LogRouter::new();
        router.register_task("slow").await;
        let (tx, mut rx) = mpsc::channel(FIFO_QUEUE_CAPACITY);
        router.tasks.write().await.get_mut("slow").unwrap().fifos = Some(TaskFifos {
            stdout: Some(tx),
            stderr: None,
            dropped: 0,
        });
        for _ in 0..(FIFO_QUEUE_CAPACITY + 20) {
            router
                .push(LogEntry {
                    task_id: "slow".into(),
                    level: "info".into(),
                    ts: "t".into(),
                    msg: "界".repeat(MAX_LINE_BYTES),
                })
                .await;
        }
        assert_eq!(rx.len(), FIFO_QUEUE_CAPACITY);
        let task = router.tasks.read().await;
        assert_eq!(task["slow"].fifos.as_ref().unwrap().dropped, 20);
        let last = task["slow"].buffer.back().unwrap();
        assert!(last.msg.len() <= MAX_LINE_BYTES);
        assert!(last.msg.capacity() <= MAX_LINE_BYTES);
        drop(task);
        assert!(rx.try_recv().unwrap().len() <= MAX_LINE_BYTES + 1);
        router.remove_task("slow").await;
        assert!(router.tasks.read().await.is_empty());
    }

    #[tokio::test]
    async fn stalled_writer_exits_instead_of_retaining_queue() {
        let (writer, _reader) = tokio::io::duplex(1);
        let (tx, mut rx) = mpsc::channel(FIFO_QUEUE_CAPACITY);
        tx.send("blocked".into()).await.unwrap();
        let task = tokio::spawn(async move { drain_writer(writer, &mut rx).await });
        tokio::time::timeout(std::time::Duration::from_secs(4), task)
            .await
            .unwrap()
            .unwrap();
        assert!(tx.is_closed());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn fifo_without_reader_does_not_block_shutdown() {
        let path = std::env::temp_dir().join(format!("shim-no-reader-{}", std::process::id()));
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&path)
                .status()
                .unwrap()
                .success()
        );
        let (tx, rx) = mpsc::channel(FIFO_QUEUE_CAPACITY);
        let writer = tokio::spawn(run_fifo_writer(path.clone(), rx));
        tx.send("hello".into()).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        drop(tx);
        tokio::time::timeout(std::time::Duration::from_secs(1), writer)
            .await
            .unwrap()
            .unwrap();
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn fifo_opens_when_reader_arrives_and_flushes() {
        let path = std::env::temp_dir().join(format!("shim-reader-{}", std::process::id()));
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&path)
                .status()
                .unwrap()
                .success()
        );
        let tx = spawn_fifo_writer(path.clone());
        tx.send("hello\n".into()).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let mut reader = tokio::net::unix::pipe::OpenOptions::new()
            .open_receiver(&path)
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let mut bytes = [0; 6];
        use tokio::io::AsyncReadExt;
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            reader.read_exact(&mut bytes),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(&bytes, b"hello\n");
        drop(tx);
        std::fs::remove_file(path).unwrap();
    }
}

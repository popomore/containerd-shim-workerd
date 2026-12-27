//! Process memory telemetry and conservative idle-pool reclamation policy.

use std::path::Path;
use std::time::Duration;

use tracing::warn;

use crate::consts::{defaults, env as env_keys};

const KIB_PER_MIB: u64 = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ProcessMemory {
    pub rss_kib: u64,
    pub pss_kib: Option<u64>,
}

#[cfg(any(target_os = "linux", test))]
fn kib_field(text: &str, key: &str) -> Option<u64> {
    text.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if name != key {
            return None;
        }
        let mut fields = value.split_whitespace();
        let kib = fields.next()?.parse().ok()?;
        (fields.next()? == "kB").then_some(kib)
    })
}

impl ProcessMemory {
    #[cfg(any(target_os = "linux", test))]
    fn from_rollup(text: &str) -> Option<Self> {
        Some(Self {
            rss_kib: kib_field(text, "Rss")?,
            pss_kib: kib_field(text, "Pss"),
        })
    }

    #[cfg(any(target_os = "linux", test))]
    fn from_status(text: &str) -> Option<Self> {
        Some(Self {
            rss_kib: kib_field(text, "VmRSS")?,
            pss_kib: None,
        })
    }

    #[cfg(target_os = "linux")]
    pub async fn read(pid: u32) -> Option<Self> {
        if let Ok(text) = tokio::fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).await
            && let Some(memory) = Self::from_rollup(&text)
        {
            return Some(memory);
        }
        // Some Linux environments restrict smaps; VmRSS is still available.
        let status = tokio::fs::read_to_string(format!("/proc/{pid}/status"))
            .await
            .ok()?;
        Self::from_status(&status)
    }

    #[cfg(not(target_os = "linux"))]
    pub async fn read(_pid: u32) -> Option<Self> {
        None
    }

    pub fn above_mib(self, limit: u64) -> bool {
        limit != 0 && self.rss_kib / KIB_PER_MIB >= limit
    }
}

/// One aggregate sample per shared runtime, never a per-isolate measurement.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PoolMemorySnapshot {
    pub child_pid: u32,
    pub shim_pid: u32,
    pub child: Option<ProcessMemory>,
    pub shim: Option<ProcessMemory>,
    pub possibly_registered: usize,
    pub sampled_at_seconds: u64,
}

pub(crate) const POOL_MEMORY_METRICS_FILE: &str = "pool-memory.prom";

impl PoolMemorySnapshot {
    fn render(self) -> String {
        let mut output = String::new();
        let processes = [
            ("workerd", self.child_pid, self.child),
            ("shim", self.shim_pid, self.shim),
        ];
        for (role, pid, _) in processes {
            output.push_str(&format!(
                "workerd_pool_process_pid{{role=\"{role}\"}} {pid}\n"
            ));
        }
        for (role, _, memory) in processes {
            output.push_str(&format!(
                "workerd_pool_process_memory_sample_available{{role=\"{role}\"}} {}\n",
                u8::from(memory.is_some())
            ));
        }
        for (role, _, memory) in processes {
            if let Some(memory) = memory {
                output.push_str(&format!(
                    "workerd_pool_process_resident_memory_bytes{{role=\"{role}\"}} {}\n",
                    memory.rss_kib.saturating_mul(1024)
                ));
            }
        }
        for (role, _, memory) in processes {
            if let Some(pss) = memory.and_then(|sample| sample.pss_kib) {
                output.push_str(&format!(
                    "workerd_pool_process_proportional_memory_bytes{{role=\"{role}\"}} {}\n",
                    pss.saturating_mul(1024)
                ));
            }
        }
        if let (Some(child_pss), Some(shim_pss)) = (
            self.child.and_then(|sample| sample.pss_kib),
            self.shim.and_then(|sample| sample.pss_kib),
        ) {
            output.push_str(&format!(
                "workerd_pool_proportional_memory_bytes {}\n",
                child_pss.saturating_add(shim_pss).saturating_mul(1024)
            ));
        }
        output.push_str(&format!(
            "workerd_pool_possibly_registered_workers {}\nworkerd_pool_memory_sample_timestamp_seconds {}\n",
            self.possibly_registered, self.sampled_at_seconds
        ));
        output
    }

    /// The embedded runtime directory is private to this shim and mode 0700.
    /// Rename a complete sample so readers never see a partial exposition.
    pub async fn write(self, runtime_dir: &Path) -> std::io::Result<()> {
        let temporary = runtime_dir.join("pool-memory.prom.tmp");
        let destination = runtime_dir.join(POOL_MEMORY_METRICS_FILE);
        tokio::fs::write(&temporary, self.render()).await?;
        tokio::fs::rename(&temporary, &destination).await
    }
}

pub(crate) async fn clear_pool_memory_metrics(runtime_dir: &Path) -> std::io::Result<()> {
    match tokio::fs::remove_file(runtime_dir.join(POOL_MEMORY_METRICS_FILE)).await {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct PoolMemoryPolicy {
    pub warn_rss_mib: u64,
    pub recycle_rss_mib: u64,
    pub sample_interval: Duration,
}

fn read_mib(key: &str, default: u64) -> u64 {
    match std::env::var(key) {
        Ok(value) => match value.parse::<u64>() {
            Ok(value) => value,
            Err(_) => {
                warn!(
                    key,
                    default, "invalid workerd memory setting; using default"
                );
                default
            }
        },
        Err(_) => default,
    }
}

impl PoolMemoryPolicy {
    pub fn from_env() -> Self {
        Self {
            warn_rss_mib: read_mib(
                env_keys::WORKERD_POOL_RSS_WARN_MB,
                defaults::POOL_RSS_WARN_MB,
            ),
            recycle_rss_mib: read_mib(env_keys::WORKERD_POOL_IDLE_RECYCLE_RSS_MB, 0),
            sample_interval: Duration::from_secs(defaults::POOL_MEMORY_SAMPLE_SECS),
        }
    }
}

/// Require two consecutive idle, over-threshold observations for the same PID.
/// Missing measurements, active routes and process changes invalidate the streak.
#[derive(Debug, Default)]
pub(crate) struct IdleRecycleTracker {
    last_candidate: Option<u32>,
}

impl IdleRecycleTracker {
    pub fn observe(
        &mut self,
        pid: u32,
        memory: Option<ProcessMemory>,
        confirmed_idle: bool,
        limit_mib: u64,
    ) -> bool {
        if !confirmed_idle || !memory.is_some_and(|mem| mem.above_mib(limit_mib)) {
            self.last_candidate = None;
            return false;
        }
        if self.last_candidate == Some(pid) {
            self.last_candidate = None;
            true
        } else {
            self.last_candidate = Some(pid);
            false
        }
    }

    pub fn reset(&mut self) {
        self.last_candidate = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn pool_metrics_publish_actual_pss_only_and_clear_stale_samples() {
        let dir = std::env::temp_dir().join(format!(
            "workerd-memory-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        tokio::fs::create_dir(&dir).await.unwrap();
        let mut sample = PoolMemorySnapshot {
            child_pid: 100,
            shim_pid: 99,
            child: Some(ProcessMemory {
                rss_kib: 320,
                pss_kib: Some(300),
            }),
            shim: Some(ProcessMemory {
                rss_kib: 80,
                pss_kib: Some(50),
            }),
            possibly_registered: 2,
            sampled_at_seconds: 123,
        };
        sample.write(&dir).await.unwrap();
        let path = dir.join(POOL_MEMORY_METRICS_FILE);
        let text = tokio::fs::read_to_string(&path).await.unwrap();
        assert!(text.contains("workerd_pool_proportional_memory_bytes 358400\n"));
        assert!(text.contains("workerd_pool_possibly_registered_workers 2\n"));
        assert!(text.contains("workerd_pool_memory_sample_timestamp_seconds 123\n"));
        assert!(!dir.join("pool-memory.prom.tmp").exists());

        sample.child = Some(ProcessMemory {
            rss_kib: 1024,
            pss_kib: None,
        });
        sample.shim = None;
        sample.write(&dir).await.unwrap();
        let text = tokio::fs::read_to_string(&path).await.unwrap();
        assert!(
            text.contains("workerd_pool_process_resident_memory_bytes{role=\"workerd\"} 1048576\n")
        );
        assert!(text.contains("workerd_pool_process_memory_sample_available{role=\"shim\"} 0\n"));
        assert!(!text.contains("proportional_memory_bytes"));
        clear_pool_memory_metrics(&dir).await.unwrap();
        clear_pool_memory_metrics(&dir).await.unwrap();
        assert!(!path.exists());
        tokio::fs::remove_dir(&dir).await.unwrap();
    }

    #[test]
    fn reads_rss_and_pss_without_confusing_virtual_memory() {
        let rollup = "Rss:  1048576 kB\nPss:  786432 kB\nPrivate_Dirty:  500000 kB\n";
        let memory = ProcessMemory::from_rollup(rollup).unwrap();
        assert_eq!(memory.rss_kib, 1048576);
        assert_eq!(memory.pss_kib, Some(786432));
        assert!(memory.above_mib(1024));
        assert!(!memory.above_mib(1025));
        assert!(!memory.above_mib(0));
        let fallback =
            ProcessMemory::from_status("VmSize:  9999999 kB\nVmRSS:  16384 kB\n").unwrap();
        assert_eq!(fallback.rss_kib, 16384);
        assert_eq!(fallback.pss_kib, None);
        assert!(ProcessMemory::from_rollup("Pss: 12 kB\n").is_none());
        assert!(ProcessMemory::from_status("VmRSS: invalid kB\n").is_none());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn reads_real_linux_process_memory() {
        let memory = ProcessMemory::read(std::process::id()).await.unwrap();
        assert!(memory.rss_kib > 0);
    }

    #[test]
    fn idle_recycle_requires_two_consecutive_samples_on_same_pid() {
        let high = Some(ProcessMemory {
            rss_kib: 1024 * 800,
            pss_kib: None,
        });
        let mut tracker = IdleRecycleTracker::default();
        assert!(!tracker.observe(42, high, true, 512));
        assert!(!tracker.observe(42, high, false, 512));
        assert!(!tracker.observe(42, high, true, 512));
        assert!(!tracker.observe(43, high, true, 512));
        assert!(tracker.observe(43, high, true, 512));
        assert!(!tracker.observe(43, high, true, 512));
        assert!(!tracker.observe(43, None, true, 512));
        assert!(!tracker.observe(43, high, true, 512));
        assert!(!tracker.observe(43, high, true, 0));
    }
}

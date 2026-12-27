//! Process memory telemetry and conservative idle-pool reclamation policy.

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

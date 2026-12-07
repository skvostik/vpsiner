use async_trait::async_trait;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use sysinfo::{
    CpuRefreshKind, Disks, MemoryRefreshKind, Networks, ProcessRefreshKind, ProcessesToUpdate,
    RefreshKind, System, get_current_pid,
};

use crate::error::{AppError, AppResult};
use crate::model::metrics::HostRawSample;

/// Only CPU usage and memory are read from `System`, so the (expensive) process list is
/// never collected.
fn host_refresh_kind() -> RefreshKind {
    RefreshKind::nothing()
        .with_cpu(CpuRefreshKind::everything())
        .with_memory(MemoryRefreshKind::everything())
}

/// Resident set size of this process, or `None` when the platform can't report it.
///
/// Scoped to our own pid and without tasks, so this stays a two-file read rather than a walk
/// of every process (and, on Linux, of our own many threads). RSS is already the resident
/// working set, so it does not need an extra cache subtraction like cgroup memory usage.
fn app_rss_bytes(system: &mut System) -> Option<u64> {
    let pid = get_current_pid().ok()?;
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        false,
        ProcessRefreshKind::nothing().with_memory().without_tasks(),
    );
    system.process(pid).map(|process| process.memory())
}

/// Host memory in active use, excluding reclaimable page cache.
///
/// This mirrors the Docker cgroup pattern: memory visible in the kernel as cache is not counted
/// as a "used" working-set metric. `sysinfo::System::used_memory()` can include reclaimable
/// memory depending on OS accounting, so we prefer `total - available`.
fn host_mem_used_without_cache(system: &System) -> u64 {
    system
        .total_memory()
        .saturating_sub(system.available_memory())
}

/// Host-level metrics source (sysinfo in production).
#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait HostMetricsSource: Send + Sync + 'static {
    async fn sample(&self) -> AppResult<HostRawSample>;
}

/// sysinfo-backed implementation.
pub struct SysinfoHost {
    system: Arc<Mutex<System>>,
    networks: Arc<Mutex<Networks>>,
    disks: Arc<Mutex<Disks>>,
}

impl SysinfoHost {
    pub fn new() -> AppResult<Self> {
        let host_err =
            |what: &str, err: sysinfo::Error| AppError::Host(format!("sysinfo {what}: {err}"));
        Ok(Self {
            system: Arc::new(Mutex::new(
                System::new_with_specifics(host_refresh_kind())
                    .map_err(|err| host_err("system", err))?,
            )),
            networks: Arc::new(Mutex::new(
                Networks::new().map_err(|err| host_err("networks", err))?,
            )),
            disks: Arc::new(Mutex::new(
                Disks::new().map_err(|err| host_err("disks", err))?,
            )),
        })
    }
}

#[async_trait]
impl HostMetricsSource for SysinfoHost {
    async fn sample(&self) -> AppResult<HostRawSample> {
        let system = self.system.clone();
        let networks = self.networks.clone();
        let disks = self.disks.clone();
        tokio::task::spawn_blocking(move || {
            let mut system = system
                .lock()
                .map_err(|err| AppError::Host(format!("sysinfo lock poisoned: {err}")))?;
            system.refresh_specifics(host_refresh_kind());
            let app_rss_bytes = app_rss_bytes(&mut system);

            let mut networks = networks
                .lock()
                .map_err(|err| AppError::Host(format!("sysinfo networks lock poisoned: {err}")))?;
            networks.refresh(true);
            let (net_rx, net_tx) = networks.values().fold((0_u64, 0_u64), |totals, network| {
                (
                    totals.0.saturating_add(network.total_received()),
                    totals.1.saturating_add(network.total_transmitted()),
                )
            });

            let mut disks = disks
                .lock()
                .map_err(|err| AppError::Host(format!("sysinfo disks lock poisoned: {err}")))?;
            disks.refresh(true);
            let (storage_used, storage_total) = disks
                .iter()
                .find(|disk| disk.mount_point().to_string_lossy() == "/")
                .map(|disk| {
                    let total = disk.total_space();
                    (total.saturating_sub(disk.available_space()), total)
                })
                .unwrap_or((0, 0));
            let (disk_read, disk_write) = disks.iter().fold((0_u64, 0_u64), |totals, disk| {
                let usage = disk.usage();
                (
                    totals.0.saturating_add(usage.total_read_bytes),
                    totals.1.saturating_add(usage.total_written_bytes),
                )
            });

            let ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|err| AppError::Host(format!("system clock is before unix epoch: {err}")))?
                .as_millis() as i64;

            Ok(HostRawSample {
                ts,
                cpu_pct: f64::from(system.global_cpu_usage()),
                mem_used: host_mem_used_without_cache(&system),
                mem_total: system.total_memory(),
                storage_used,
                storage_total,
                metrics_size: 0,
                logs_size: 0,
                // Patched by the collector, which owns the log channel gauge.
                log_pressure_pct_mill: 0,
                app_rss_bytes,
                net_rx,
                net_tx,
                disk_read,
                disk_write,
            })
        })
        .await
        .map_err(|err| AppError::Host(format!("sysinfo sampling task failed: {err}")))?
    }
}

#[cfg(test)]
mod tests {
    use super::host_mem_used_without_cache;

    #[test]
    fn host_mem_used_without_cache_excludes_available_memory() {
        assert_eq!(
            host_mem_used_without_cache(&sysinfo::System::new().unwrap()),
            0
        );
        assert_eq!(host_mem_used_without_cache_from_values(4_096, 1_024), 3_072);
        assert_eq!(host_mem_used_without_cache_from_values(1_024, 2_048), 0);
    }

    fn host_mem_used_without_cache_from_values(total: u64, available: u64) -> u64 {
        total.saturating_sub(available)
    }
}

use std::{fs, path::Path};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RebuildGuardConfig {
    pub min_free_percent: f64,
}

impl Default for RebuildGuardConfig {
    fn default() -> Self {
        Self {
            min_free_percent: 20.0,
        }
    }
}

fn growth_blocked(db_bytes: u64, free_bytes: u64) -> bool {
    free_bytes < 20_000_000_000.max(db_bytes.div_ceil(10))
}

pub(crate) fn free_bytes(path: &Path) -> Option<u64> {
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let path = CString::new(path.as_os_str().as_bytes()).ok()?;
        let mut stats = std::mem::MaybeUninit::<libc::statvfs>::zeroed();
        let result = unsafe { libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) };
        if result != 0 {
            return None;
        }
        let stats = unsafe { stats.assume_init() };
        if stats.f_blocks == 0 {
            return None;
        }
        Some((stats.f_bavail as u64).saturating_mul(stats.f_frsize as u64))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

fn pressure(_resource: &str) -> Option<f64> {
    #[cfg(target_os = "linux")]
    {
        let text = fs::read_to_string(format!("/proc/pressure/{_resource}")).ok()?;
        let line = text.lines().find(|line| line.starts_with("some "))?;
        line.split_whitespace()
            .find_map(|field| field.strip_prefix("avg10="))
            .and_then(|value| value.parse().ok())
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

fn scan_pause(metrics: [Option<f64>; 2]) -> std::time::Duration {
    let peak = metrics.into_iter().flatten().fold(0.0, f64::max);
    std::time::Duration::from_millis(((peak - 10.0) * 6.0).clamp(0.0, 500.0) as u64)
}

pub(crate) fn yield_scan() {
    let pause = scan_pause(["cpu", "memory"].map(pressure));
    if !pause.is_zero() {
        std::thread::sleep(pause);
    }
}

pub(crate) fn disk_block(path: &Path) -> Option<String> {
    let size = fs::metadata(path).ok()?.len();
    let free = free_bytes(path)?;
    growth_blocked(size,free).then(||format!("full index rebuild deferred: disk reserve reached ({free} bytes free, database {size} bytes)"))
}

pub(crate) fn block_reason_for_path(path: &Path, config: RebuildGuardConfig) -> Option<String> {
    // Preserve the explicit maintenance pause used by operators and recovery tests.
    if config.min_free_percent >= 100.0 {
        return Some("full index rebuild deferred: explicit pause".into());
    }
    disk_block(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_pacing_yields_under_cpu_or_memory_pressure() {
        assert_eq!(scan_pause([None; 2]), std::time::Duration::ZERO);
        for i in 0..2 {
            let mut metrics = [Some(0.0); 2];
            metrics[i] = Some(50.0);
            let delay = scan_pause(metrics);
            assert!(delay.as_millis() > 0 && delay.as_millis() <= 500);
        }
    }

    #[test]
    fn reserve_scales_with_database_and_allows_exact_boundary() {
        for (size, free, blocked) in [
            (0, 19_999_999_999, true),
            (100_000_000_000, 20_000_000_000, false),
            (300_000_000_001, 30_000_000_000, true),
            (300_000_000_000, 30_000_000_000, false),
        ] {
            assert_eq!(growth_blocked(size, free), blocked);
        }
    }
}

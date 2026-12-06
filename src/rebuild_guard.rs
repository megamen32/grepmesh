use std::{fs, path::Path};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RebuildGuardConfig {
    pub min_free_percent: f64,
    pub max_io_pressure_percent: f64,
}

impl Default for RebuildGuardConfig {
    fn default() -> Self {
        Self {
            min_free_percent: 20.0,
            max_io_pressure_percent: 20.0,
        }
    }
}

pub(crate) fn block_reason(
    free_percent: Option<f64>,
    io_pressure_percent: Option<f64>,
    config: RebuildGuardConfig,
) -> Option<String> {
    if let Some(free) = free_percent.filter(|value| value.is_finite()) {
        if free < config.min_free_percent {
            return Some(format!(
                "full index rebuild deferred: only {free:.1}% free on the index filesystem, minimum is {:.1}%",
                config.min_free_percent
            ));
        }
    }
    if config.max_io_pressure_percent > 0.0 {
        if let Some(pressure) = io_pressure_percent.filter(|value| value.is_finite()) {
            if pressure >= config.max_io_pressure_percent {
                return Some(format!(
                    "full index rebuild deferred: I/O pressure is {pressure:.1}%, maximum is {:.1}%",
                    config.max_io_pressure_percent
                ));
            }
        }
    }
    None
}

pub(crate) fn filesystem_free_percent(path: &Path) -> Option<f64> {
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
        return Some(stats.f_bavail as f64 * 100.0 / stats.f_blocks as f64);
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

pub(crate) fn io_pressure_percent() -> Option<f64> {
    #[cfg(target_os = "linux")]
    {
        let text = fs::read_to_string("/proc/pressure/io").ok()?;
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

pub(crate) fn block_reason_for_path(path: &Path, config: RebuildGuardConfig) -> Option<String> {
    let filesystem_path = if path.is_dir() {
        path
    } else {
        path.parent().unwrap_or(path)
    };
    block_reason(
        filesystem_free_percent(filesystem_path),
        io_pressure_percent(),
        config,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_when_free_space_is_below_configured_threshold() {
        let reason = block_reason(Some(19.9), Some(0.0), RebuildGuardConfig::default());
        assert!(reason.unwrap().contains("only 19.9% free"));
    }

    #[test]
    fn blocks_when_io_pressure_reaches_configured_threshold() {
        let config = RebuildGuardConfig {
            min_free_percent: 20.0,
            max_io_pressure_percent: 12.0,
        };
        let reason = block_reason(Some(50.0), Some(12.0), config);
        assert!(reason.unwrap().contains("I/O pressure is 12.0%"));
    }

    #[test]
    fn missing_metrics_do_not_block_without_evidence() {
        assert_eq!(
            block_reason(None, None, RebuildGuardConfig::default()),
            None
        );
    }

    #[test]
    fn zero_io_threshold_disables_io_guard() {
        let config = RebuildGuardConfig {
            min_free_percent: 20.0,
            max_io_pressure_percent: 0.0,
        };
        assert_eq!(block_reason(Some(50.0), Some(99.0), config), None);
    }
}

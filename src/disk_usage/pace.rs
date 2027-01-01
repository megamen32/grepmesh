//! When a scan may read, must wait, or must give up.
use std::{path::Path, time::Duration};

/// The pressure of the whole host. A cgroup has the same text in its own `io.pressure`.
pub const HOST_PRESSURE: &str = "/proc/pressure/io";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pace {
    Go,
    Pause,
    Stop,
}

/// `full avg60` of a pressure file, percent. None where the kernel has no PSI.
pub fn parse_full_avg60(text: &str) -> Option<f32> {
    text.lines()
        .find(|line| line.starts_with("full"))?
        .split_whitespace()
        .find_map(|word| word.strip_prefix("avg60="))?
        .parse()
        .ok()
}

pub fn decide(pressure: Option<f32>, pause_at: u32, stop_at: u32) -> Pace {
    match pressure {
        Some(value) if value >= stop_at as f32 => Pace::Stop,
        Some(value) if value >= pause_at as f32 => Pace::Pause,
        _ => Pace::Go,
    }
}

/// Blocks while `file` tells of busy disks. False: give up.
pub fn wait_for_turn(file: &Path, pause_at: u32, stop_at: u32) -> bool {
    loop {
        let pressure = std::fs::read_to_string(file)
            .ok()
            .and_then(|text| parse_full_avg60(&text));
        match decide(pressure, pause_at, stop_at) {
            Pace::Go => return true,
            Pace::Stop => return false,
            Pace::Pause => std::thread::sleep(Duration::from_secs(15)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PSI: &str = "some avg10=14.13 avg60=14.49 avg300=20.42 total=39\nfull avg10=12.88 avg60=13.23 avg300=18.87 total=37\n";

    #[test]
    fn reads_the_full_line_not_the_some_line() {
        assert_eq!(parse_full_avg60(PSI), Some(13.23));
        assert_eq!(parse_full_avg60(""), None);
    }

    #[test]
    fn pauses_then_stops_as_pressure_grows_and_goes_without_psi() {
        assert_eq!(decide(Some(13.0), 25, 50), Pace::Go);
        assert_eq!(decide(Some(25.0), 25, 50), Pace::Pause);
        assert_eq!(decide(Some(50.0), 25, 50), Pace::Stop);
        assert_eq!(decide(None, 25, 50), Pace::Go);
    }
}

#[cfg(target_os = "macos")]
pub fn lower_macos_io_priority() -> std::io::Result<()> {
    use std::ffi::c_int;
    extern "C" {
        fn setiopolicy_np(kind: c_int, scope: c_int, policy: c_int) -> c_int;
    }
    // Darwin sys/resource.h: IOPOL_TYPE_DISK, IOPOL_SCOPE_PROCESS, IOPOL_THROTTLE.
    // SAFETY: this changes only the calling process and passes Darwin's documented enum values.
    if unsafe { setiopolicy_np(0, 0, 3) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "macos"))]
pub fn lower_macos_io_priority() -> std::io::Result<()> {
    Ok(())
}

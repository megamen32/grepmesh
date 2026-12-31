//! Shared admission for background index workers; search never uses it.
use std::{
    fs::File,
    io::{self, Read},
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Mutex,
    thread,
    time::{Duration, Instant},
};

const PSI_POLL: Duration = Duration::from_millis(250);
const FULL_AVG60_LIMIT: f32 = 15.0;
const READ_CHUNK: usize = 64 * 1024;
const METADATA_BYTES: usize = 4096;

#[derive(Debug)]
pub(super) struct BackgroundIo {
    rate: NonZeroU32,
    pressure_path: PathBuf,
    next: Mutex<Instant>,
    pressure: Mutex<Option<(Instant, bool)>>,
}

impl BackgroundIo {
    pub(super) fn new(rate: NonZeroU32, pressure_path: PathBuf) -> Self {
        Self {
            rate,
            pressure_path,
            next: Mutex::new(Instant::now()),
            pressure: Mutex::new(None),
        }
    }

    pub(super) fn paused(&self) -> bool {
        let mut sample = self.pressure.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((at, paused)) = *sample {
            if at.elapsed() < PSI_POLL {
                return paused;
            }
        }
        let pressure = if cfg!(target_os = "linux") {
            std::fs::read_to_string(&self.pressure_path).ok()
        } else {
            None
        };
        let paused = should_pause(pressure.as_deref());
        *sample = Some((Instant::now(), paused));
        paused
    }

    pub(super) fn observed_pause(&self) -> bool {
        self.pressure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some_and(|(_, paused)| paused)
    }

    pub(super) fn wait_for_pressure(&self) {
        while self.paused() {
            thread::sleep(PSI_POLL);
        }
    }

    pub(super) fn charge(&self, bytes: usize) {
        let mut next = self.next.lock().unwrap_or_else(|e| e.into_inner());
        self.wait_for_pressure();
        let now = Instant::now();
        *next = deadline(*next, now, bytes, self.rate);
        thread::sleep(next.saturating_duration_since(now));
        self.wait_for_pressure();
    }

    pub(super) fn charge_file(&self, mut bytes: u64) {
        while bytes > 0 {
            let chunk = bytes.min(READ_CHUNK as u64) as usize;
            self.charge(chunk);
            bytes -= chunk as u64;
        }
    }

    pub(super) fn metadata(&self) {
        self.charge(METADATA_BYTES);
    }

    pub(super) fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.metadata();
        let file = File::open(path)?;
        let mut bytes = Vec::new();
        let limit = file.metadata()?.len();
        let mut reader = file.take(limit.saturating_add(1));
        let mut chunk = [0; READ_CHUNK];
        loop {
            let size = reader.limit().min(READ_CHUNK as u64) as usize;
            if size == 0 {
                break;
            }
            self.charge(size);
            match reader.read(&mut chunk[..size]) {
                Ok(0) => break,
                Ok(n) => bytes.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        if bytes.len() as u64 > limit {
            return Err(io::Error::other("source grew during background read"));
        }
        Ok(bytes)
    }
}

fn should_pause(text: Option<&str>) -> bool {
    text.and_then(crate::disk_usage::pace::parse_full_avg60)
        .is_some_and(|full| full.is_finite() && full > FULL_AVG60_LIMIT)
}

fn deadline(next: Instant, now: Instant, bytes: usize, rate: NonZeroU32) -> Instant {
    next.max(now) + Duration::from_secs_f64(bytes as f64 / f64::from(rate.get()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_full_avg60_can_pause() {
        for (text, paused) in [
            (None, false),
            (Some("some avg60=99.0"), false),
            (Some("full avg10=99.0 avg60=15.0"), false),
            (Some("full avg10=0.0 avg60=15.01"), true),
            (Some("full avg60=NaN"), false),
        ] {
            assert_eq!(should_pause(text), paused);
        }
    }

    #[test]
    fn reservations_share_a_ceiling_and_do_not_accumulate_idle_credit() {
        let now = Instant::now();
        let rate = NonZeroU32::new(1_000_000).unwrap();
        for (queued, bytes, delay) in [(0, 64_000, 64), (64, 64_000, 128), (0, 4_000, 4)] {
            let next = now + Duration::from_millis(queued);
            assert_eq!(
                deadline(next, now, bytes, rate) - now,
                Duration::from_millis(delay)
            );
        }
    }
}

//! One read allowance across every local ripgrep child of a search.
use std::sync::atomic::{AtomicU64, Ordering};

const BYTES: u64 = 1 << 30;

pub(super) struct Budget {
    read: AtomicU64,
    limit: u64,
}

impl Default for Budget {
    fn default() -> Self {
        Self::new(BYTES)
    }
}

impl Budget {
    pub(super) fn new(limit: u64) -> Self {
        Self {
            read: AtomicU64::new(0),
            limit,
        }
    }

    pub(super) fn exhausted(&self) -> bool {
        self.read.load(Ordering::Relaxed) >= self.limit
    }
}

#[derive(Default)]
pub(super) struct Sample(u64);

impl Sample {
    pub(super) fn observe(&mut self, budget: &Budget, pid: Option<u32>) {
        if let Some(total) = pid.and_then(read_chars) {
            let (next, increment) = sample(self.0, total);
            self.0 = next;
            budget.read.fetch_add(increment, Ordering::Relaxed);
        }
    }
}

fn sample(previous: u64, total: u64) -> (u64, u64) {
    (previous.max(total), total.saturating_sub(previous))
}

#[cfg(target_os = "linux")]
fn read_chars(pid: u32) -> Option<u64> {
    let counters = std::fs::read_to_string(format!("/proc/{pid}/io")).ok()?;
    parse_chars(&counters)
}

#[cfg(target_os = "linux")]
fn parse_chars(counters: &str) -> Option<u64> {
    counters
        .lines()
        .find_map(|line| line.strip_prefix("rchar:")?.trim().parse().ok())
}

#[cfg(not(target_os = "linux"))]
fn read_chars(_: u32) -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn charge_only_new_bytes() {
        for (previous, total, expected) in [
            (0, 5, (5, 5)),
            (5, 5, (5, 0)),
            (5, 2, (5, 0)),
            (5, 9, (9, 4)),
        ] {
            assert_eq!(sample(previous, total), expected);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn count_cached_and_uncached_reads_not_only_block_io() {
        for (input, expected) in [
            ("rchar: 12345\nread_bytes: 4096\n", Some(12345)),
            ("rchar: broken\nread_bytes: 4096\n", None),
            ("read_bytes: 4096\n", None),
        ] {
            assert_eq!(parse_chars(input), expected);
        }
    }

    #[test]
    fn shared_budget_stops_at_the_limit() {
        for (bytes, expected) in [(0, false), (BYTES - 1, false), (BYTES, true)] {
            let budget = Budget::default();
            budget.read.store(bytes, Ordering::Relaxed);
            assert_eq!(budget.exhausted(), expected);
        }
    }
}

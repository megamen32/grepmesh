//! One read allowance across every local ripgrep child of a search.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::SearchOutcome;

const BYTES: u64 = 1 << 30;

pub(super) struct Budget {
    read: AtomicU64,
    missing: AtomicBool,
    limit: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stop {
    Limit,
    Unavailable,
}

impl Stop {
    pub(super) fn mark(self, mut page: SearchOutcome) -> SearchOutcome {
        let reason = match self {
            Self::Limit => "live rg read budget reached",
            Self::Unavailable => "live rg read accounting unavailable",
        };
        page.truncated = true;
        page.partial = true;
        page.partial_error = Some(match page.partial_error {
            Some(problem) => format!("{problem}, {reason}"),
            None => reason.into(),
        });
        page
    }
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
            missing: AtomicBool::new(false),
            limit,
        }
    }

    pub(super) fn stop_reason(&self) -> Option<Stop> {
        stop_reason(
            self.missing.load(Ordering::Relaxed),
            self.read.load(Ordering::Relaxed),
            self.limit,
        )
    }

    /// Reserve parent-process context reads before touching file contents.
    /// No refund on failure/cancellation: a blocking read may still be in flight.
    pub(super) fn reserve_context(&self, bytes: u64) -> bool {
        if self.missing.load(Ordering::Relaxed) {
            return false;
        }
        let previous = self
            .read
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |read| {
                Some(reserve(read, bytes, self.limit).0)
            })
            .expect("reservation always returns a counter");
        reserve(previous, bytes, self.limit).1
    }
}

fn reserve(read: u64, bytes: u64, limit: u64) -> (u64, bool) {
    if read >= limit || bytes > limit - read {
        // The remaining allowance cannot supply this context. Make the
        // cooperative cutoff visible to all other live lanes.
        (read.max(limit), false)
    } else {
        (read + bytes, true)
    }
}

fn stop_reason(missing: bool, read: u64, limit: u64) -> Option<Stop> {
    if missing {
        Some(Stop::Unavailable)
    } else if read >= limit {
        Some(Stop::Limit)
    } else {
        None
    }
}

pub(super) struct Sample {
    #[cfg(target_os = "linux")]
    counter: Option<std::fs::File>,
    #[cfg(target_os = "linux")]
    previous: u64,
}

impl Sample {
    pub(super) fn open(_pid: Option<u32>) -> Self {
        Self {
            // Open while rg is waiting for its pattern. Linux can change the
            // proc inode owner on exit, denying a new open even before wait().
            #[cfg(target_os = "linux")]
            counter: _pid.and_then(|pid| std::fs::File::open(format!("/proc/{pid}/io")).ok()),
            #[cfg(target_os = "linux")]
            previous: 0,
        }
    }

    pub(super) fn observe(&mut self, _budget: &Budget) {
        #[cfg(target_os = "linux")]
        match self.counter.as_mut().and_then(read_chars) {
            Some(total) => {
                let (next, increment) = sample(self.previous, total);
                self.previous = next;
                _budget.read.fetch_add(increment, Ordering::Relaxed);
            }
            None => _budget.missing.store(true, Ordering::Relaxed),
        }
    }
}

#[cfg(target_os = "linux")]
fn sample(previous: u64, total: u64) -> (u64, u64) {
    (previous.max(total), total.saturating_sub(previous))
}

#[cfg(target_os = "linux")]
fn read_chars(counter: &mut std::fs::File) -> Option<u64> {
    use std::io::{Read, Seek};

    let mut counters = String::new();
    counter.rewind().ok()?;
    counter.read_to_string(&mut counters).ok()?;
    parse_chars(&counters)
}

#[cfg(target_os = "linux")]
fn parse_chars(counters: &str) -> Option<u64> {
    counters
        .lines()
        .find_map(|line| line.strip_prefix("rchar:")?.trim().parse().ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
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
    fn shared_budget_stops_on_limit_or_missing_sample() {
        for (missing, bytes, expected) in [
            (false, 0, None),
            (false, BYTES - 1, None),
            (false, BYTES, Some(Stop::Limit)),
            (true, 0, Some(Stop::Unavailable)),
            (true, BYTES - 1, Some(Stop::Unavailable)),
        ] {
            assert_eq!(stop_reason(missing, bytes, BYTES), expected);
        }
    }

    #[test]
    fn context_reservations_share_the_live_limit_without_wrapping() {
        for (read, bytes, limit, expected) in [
            (0, 5, 10, (5, true)),
            (5, 5, 10, (10, true)),
            (5, 6, 10, (10, false)),
            (10, 1, 10, (10, false)),
            (11, 1, 10, (11, false)),
            (u64::MAX - 1, 2, u64::MAX, (u64::MAX, false)),
        ] {
            assert_eq!(reserve(read, bytes, limit), expected);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unavailable_proc_sample_stops_other_batches() {
        let budget = Budget::default();
        Sample::open(None).observe(&budget);
        assert_eq!(budget.stop_reason(), Some(Stop::Unavailable));
    }

    #[test]
    fn stop_reports_partial_without_failing_the_search() {
        for (stop, prior, expected) in [
            (Stop::Limit, None, "live rg read budget reached"),
            (
                Stop::Unavailable,
                Some("some paths were omitted"),
                "some paths were omitted, live rg read accounting unavailable",
            ),
        ] {
            let page = stop.mark(SearchOutcome {
                partial_error: prior.map(str::to_owned),
                ..Default::default()
            });
            assert!(page.truncated && page.partial && !page.failed);
            assert_eq!(page.partial_error.as_deref(), Some(expected));
        }
    }
}

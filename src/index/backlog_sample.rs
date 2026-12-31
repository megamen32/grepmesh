//! Paces the exact queue count of the status page. On a queue of millions on a
//! slow disk one count reads for minutes, so it may not run every minute.

use super::event_queue;
use rusqlite::Connection;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct BacklogSampler {
    count: usize,
    next_count: Option<Instant>,
}

impl BacklogSampler {
    /// The pair for the status page. The age of the oldest event is an index
    /// lookup and is read every time; between counts the last count stands,
    /// except that a queue with no oldest event is empty.
    pub(super) fn sample(
        &mut self,
        c: &Connection,
        clock: impl Fn() -> Instant,
    ) -> Option<(usize, Option<u64>)> {
        let started = clock();
        if count_due(self.next_count, started) {
            let pair = event_queue::backlog(c).ok()?;
            let ended = clock();
            self.count = pair.0;
            // An empty queue gets no pause: a refill must be counted, and
            // counting an empty queue is cheap.
            self.next_count = pair
                .1
                .map(|_| ended + count_pause(ended.saturating_duration_since(started)));
            return Some(pair);
        }
        let oldest = event_queue::oldest(c).ok()?;
        self.count = standing_count(self.count, oldest);
        if oldest.is_none() {
            // The kept count is gone: count again once events arrive. Counting
            // a queue that was just empty is cheap.
            self.next_count = None;
        }
        Some((self.count, oldest))
    }
}

fn count_due(next: Option<Instant>, now: Instant) -> bool {
    next.is_none_or(|due| now >= due)
}

/// The count to show between counts: a queue with no oldest event is empty.
fn standing_count(last: usize, oldest: Option<u64>) -> usize {
    oldest.map_or(0, |_| last)
}

/// How long after a count that took `took` the next one may run.
fn count_pause(took: Duration) -> Duration {
    (took * 20).clamp(Duration::from_secs(60), Duration::from_secs(3600))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::cell::Cell;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    /// A queue whose every count is recorded and takes `cost` of fake time.
    fn counted(events: u32) -> (Connection, Arc<AtomicUsize>) {
        let c = Connection::open_in_memory().unwrap();
        event_queue::init(&c).unwrap();
        c.execute_batch(&format!(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<{events})
             INSERT INTO grepmesh_events SELECT i,'e'||i,1,0,0,0,1000+i,0,i FROM n"
        ))
        .unwrap();
        let counts = Arc::new(AtomicUsize::new(0));
        let seen = counts.clone();
        c.authorizer(Some(move |ctx: AuthContext<'_>| {
            if matches!(
                ctx.action,
                AuthAction::Function {
                    function_name: "count"
                }
            ) {
                seen.fetch_add(1, Ordering::Relaxed);
            }
            Authorization::Allow
        }));
        (c, counts)
    }

    /// Calls the sampler once a minute, as the metrics worker does.
    fn minutes(c: &Connection, counts: &AtomicUsize, cost: Duration, minutes: u32) -> usize {
        let mut sampler = BacklogSampler::default();
        let now = Cell::new(Instant::now());
        let before = counts.load(Ordering::Relaxed);
        for _ in 0..minutes {
            let seen = Cell::new(counts.load(Ordering::Relaxed));
            let clock = || {
                if counts.load(Ordering::Relaxed) != seen.get() {
                    seen.set(counts.load(Ordering::Relaxed));
                    now.set(now.get() + cost);
                }
                now.get()
            };
            assert_eq!(sampler.sample(c, clock), Some((3, Some(1001))));
            now.set(now.get() + Duration::from_secs(60));
        }
        counts.load(Ordering::Relaxed) - before
    }

    #[test]
    fn a_count_that_takes_minutes_runs_rarely() {
        let (c, counts) = counted(3);
        // 90 s per count: the next one is 30 minutes later.
        assert_eq!(minutes(&c, &counts, Duration::from_secs(90), 60), 2);
    }

    #[test]
    fn a_quick_count_still_runs_every_minute() {
        let (c, counts) = counted(3);
        assert_eq!(minutes(&c, &counts, Duration::from_millis(10), 10), 10);
    }

    #[test]
    fn an_emptied_queue_is_reported_empty_between_counts() {
        let (c, _) = counted(3);
        let mut sampler = BacklogSampler::default();
        let start = Instant::now();
        let calls = Cell::new(0);
        let slow = || {
            calls.set(calls.get() + 1);
            start + Duration::from_secs(90) * (calls.get() - 1)
        };
        assert_eq!(sampler.sample(&c, slow), Some((3, Some(1001))));
        c.execute("DELETE FROM grepmesh_events", []).unwrap();
        assert_eq!(
            sampler.sample(&c, || start + Duration::from_secs(150)),
            Some((0, None))
        );
        // Refilled before the old pause ends: never "0 with an oldest event".
        c.execute_batch(
            "INSERT INTO grepmesh_events SELECT 9,'e9',1,0,0,0,2000,0,0 UNION ALL SELECT 10,'e10',1,0,0,0,2001,0,0",
        )
        .unwrap();
        assert_eq!(
            sampler.sample(&c, || start + Duration::from_secs(210)),
            Some((2, Some(2000)))
        );
    }

    #[test]
    fn a_slow_count_of_an_empty_queue_sets_no_pause() {
        let (c, _) = counted(3);
        c.execute("DELETE FROM grepmesh_events", []).unwrap();
        let mut sampler = BacklogSampler::default();
        let start = Instant::now();
        let calls = Cell::new(0);
        let slow = || {
            calls.set(calls.get() + 1);
            start + Duration::from_secs(4) * (calls.get() - 1)
        };
        assert_eq!(sampler.sample(&c, slow), Some((0, None)));
        c.execute_batch("INSERT INTO grepmesh_events SELECT 9,'e9',1,0,0,0,2000,0,0")
            .unwrap();
        assert_eq!(
            sampler.sample(&c, || start + Duration::from_secs(64)),
            Some((1, Some(2000)))
        );
    }

    #[test]
    fn the_pause_is_twenty_counts_between_a_minute_and_an_hour() {
        let secs = Duration::from_secs;
        assert_eq!(count_pause(Duration::ZERO), secs(60));
        assert_eq!(count_pause(secs(90)), secs(1800));
        assert_eq!(count_pause(secs(600)), secs(3600));
    }

    #[test]
    fn a_count_is_due_at_the_start_and_after_its_pause() {
        let now = Instant::now();
        let later = now + Duration::from_secs(1);
        assert!(count_due(None, now));
        assert!(!count_due(Some(later), now));
        assert!(count_due(Some(later), later));
    }

    #[test]
    fn the_last_count_stands_until_the_queue_is_empty() {
        assert_eq!(standing_count(7, Some(1)), 7);
        assert_eq!(standing_count(7, None), 0);
    }
}

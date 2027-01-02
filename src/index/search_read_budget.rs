//! Bounds for one interactive page on the local SQLite index.
use rusqlite::{ffi, Connection};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Instant;

const READ_BYTES: u64 = 64 * 1024 * 1024;

pub(super) struct Stop(Arc<AtomicBool>);

impl Stop {
    pub(super) fn stopped(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/// A visit that met a time/read budget is not a failed query, even with no hits.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Visit {
    Finished { complete: bool },
    Limited,
    Failed(String),
}

pub(super) fn classify_visit(
    visited: Result<bool, String>,
    parse_deadline: bool,
    budget_stopped: bool,
) -> Visit {
    match visited {
        _ if parse_deadline => Visit::Limited,
        Err(error) if budget_stopped || error == "indexed search deadline" => Visit::Limited,
        Err(error) => Visit::Failed(error),
        Ok(complete) => Visit::Finished { complete },
    }
}

fn reached(now: Instant, deadline: Instant, before: u32, current: u32, pages: u32) -> bool {
    now >= deadline || current.wrapping_sub(before) >= pages
}

fn misses(handle: usize) -> u32 {
    let (mut current, mut high) = (0, 0);
    // SAFETY: this is called only while the owning connection is alive, on its
    // calling thread. This read-only status call does not run SQL or reset counters.
    unsafe {
        ffi::sqlite3_db_status(
            handle as *mut ffi::sqlite3,
            ffi::SQLITE_DBSTATUS_CACHE_MISS,
            &mut current,
            &mut high,
            0,
        );
    }
    current as u32
}

pub(super) fn install(
    c: &Connection,
    deadline: Instant,
    extra_stop: impl Fn(Instant) -> bool + Send + 'static,
) -> Result<Stop, String> {
    let page_size: u64 = c
        .pragma_query_value(None, "page_size", |r| r.get(0))
        .map_err(|e| e.to_string())?;
    let pages = (READ_BYTES / page_size.max(1)) as u32;
    // SAFETY: the callback is owned by this connection and cannot outlive it.
    // Use an address (rather than a Send pointer) since a pooled connection can
    // move threads between invocations, but cannot be used concurrently.
    let handle = unsafe { c.handle() } as usize;
    let before = misses(handle);
    let stopped = Arc::new(AtomicBool::new(false));
    let observed = stopped.clone();
    c.progress_handler(
        256,
        Some(move || {
            let now = Instant::now();
            let stop = reached(now, deadline, before, misses(handle), pages) || extra_stop(now);
            observed.store(stop, Ordering::Relaxed);
            stop
        }),
    );
    Ok(Stop(stopped))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn classify_complete_hit_limited_budget_limited_and_failed_visits() {
        for (visited, parse_late, budget_stopped, expected) in [
            (Ok(true), false, false, Visit::Finished { complete: true }),
            (Ok(false), false, false, Visit::Finished { complete: false }),
            (Ok(false), true, false, Visit::Limited),
            (Err("interrupted"), false, true, Visit::Limited),
            (Err("indexed search deadline"), false, false, Visit::Limited),
            (
                Err("malformed row"),
                false,
                false,
                Visit::Failed("malformed row".into()),
            ),
        ] {
            assert_eq!(
                classify_visit(visited.map_err(str::to_owned), parse_late, budget_stopped),
                expected
            );
        }
    }

    #[test]
    fn page_budget_counts_this_page_not_the_connections_lifetime() {
        let start = Instant::now();
        let deadline = start + Duration::from_secs(1);
        for (now, before, current, expected) in [
            (start, 25, 30, false),
            (start, 25, 31, true),
            (start, u32::MAX, 5, true),
            (deadline, 25, 25, true),
        ] {
            assert_eq!(reached(now, deadline, before, current, 6), expected);
        }
    }
    #[test]
    fn preferred_full_page_is_not_an_incomplete_budget_result() {
        for (budget_expired, extra_stop, expected) in [
            (false, true, Visit::Finished { complete: false }),
            (true, false, Visit::Limited),
            (true, true, Visit::Limited),
        ] {
            let c = Connection::open_in_memory().unwrap();
            let now = Instant::now();
            let deadline = if budget_expired {
                now
            } else {
                now + Duration::from_secs(60)
            };
            let budget = install(&c, deadline, move |_| extra_stop).unwrap();
            let visited = c
                .query_row(
                    "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<100000)
                 SELECT sum(x) FROM n",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .map(|_| true)
                .map_err(|error| error.to_string());
            assert!(
                visited.is_err(),
                "the progress stop did not interrupt SQLite"
            );
            assert_eq!(classify_visit(visited, false, budget.stopped()), expected);
        }
    }
}

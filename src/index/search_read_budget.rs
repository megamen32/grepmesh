//! Bounds for one interactive page on the local SQLite index.
use rusqlite::{ffi, Connection};
use std::sync::{
    atomic::{AtomicU8, Ordering},
    Arc,
};
use std::time::Instant;

const READ_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum StopReason {
    None = 0,
    Budget = 1,
    Preference = 2,
}

pub(super) struct Stop(Arc<AtomicU8>);

impl Stop {
    pub(super) fn reason(&self) -> StopReason {
        match self.0.load(Ordering::Relaxed) {
            1 => StopReason::Budget,
            2 => StopReason::Preference,
            _ => StopReason::None,
        }
    }

    pub(super) fn stopped(&self) -> bool {
        self.reason() == StopReason::Budget
    }
}

// A real deadline/read cutoff wins even when the preferred page is full.
fn choose_stop(budget_reached: bool, preferred_full: bool) -> StopReason {
    match (budget_reached, preferred_full) {
        (true, _) => StopReason::Budget,
        (false, true) => StopReason::Preference,
        (false, false) => StopReason::None,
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
    stop: StopReason,
) -> Visit {
    match visited {
        _ if parse_deadline => Visit::Limited,
        Err(error) if stop == StopReason::Budget || error == "indexed search deadline" => {
            Visit::Limited
        }
        Err(error) if stop == StopReason::Preference && error == "interrupted" => {
            Visit::Finished { complete: false }
        }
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
    let stopped = Arc::new(AtomicU8::new(StopReason::None as u8));
    let observed = stopped.clone();
    c.progress_handler(
        256,
        Some(move || {
            let now = Instant::now();
            let reason = choose_stop(
                reached(now, deadline, before, misses(handle), pages),
                extra_stop(now),
            );
            if reason != StopReason::None {
                observed.store(reason as u8, Ordering::Relaxed);
            }
            reason != StopReason::None
        }),
    );
    Ok(Stop(stopped))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn oversized_fts_body_is_rejected_without_fetching_overflow_pages() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("bodies.sqlite");
        {
            let writer = Connection::open(&db).unwrap();
            writer
                .execute_batch(
                    "CREATE VIRTUAL TABLE grepmesh_documents
                 USING fts5(path UNINDEXED, body, tokenize='trigram');",
                )
                .unwrap();
            writer.execute(
                "INSERT INTO grepmesh_documents (rowid,path,body) VALUES (1,'large',?1), (2,'small','é')",
                ["x".repeat(512 * 1024)],
            ).unwrap();
        }
        let c = Connection::open(&db).unwrap();
        let mut query = c.prepare(super::super::INDEXED_BODY_WITHIN_LIMIT).unwrap();
        let before = misses(unsafe { c.handle() } as usize);
        assert!(matches!(
            query.query_row([1, 64 * 1024], |r| r.get::<_, String>(0)),
            Err(rusqlite::Error::QueryReturnedNoRows)
        ));
        let read = misses(unsafe { c.handle() } as usize).wrapping_sub(before);
        assert!(read < 8, "read {read} pages to reject a 512 KiB record");
        for (limit, expected) in [(1, None), (2, Some("é".to_owned()))] {
            use rusqlite::OptionalExtension;
            assert_eq!(
                query
                    .query_row([2, limit], |r| r.get(0))
                    .optional()
                    .unwrap(),
                expected
            );
        }
    }

    #[test]
    fn classify_complete_hit_limited_budget_limited_and_failed_visits() {
        use StopReason::*;
        for (visited, parse_late, stop, expected) in [
            (Ok(true), false, None, Visit::Finished { complete: true }),
            (Ok(false), false, None, Visit::Finished { complete: false }),
            (Ok(false), true, Preference, Visit::Limited),
            (Err("interrupted"), false, Budget, Visit::Limited),
            (
                Err("interrupted"),
                false,
                Preference,
                Visit::Finished { complete: false },
            ),
            (
                Err("indexed search deadline"),
                false,
                Preference,
                Visit::Limited,
            ),
            (Err("indexed search deadline"), false, None, Visit::Limited),
            (
                Err("malformed row"),
                false,
                None,
                Visit::Failed("malformed row".into()),
            ),
            (
                Err("malformed row"),
                false,
                Preference,
                Visit::Failed("malformed row".into()),
            ),
            (
                Err("indexed search candidate budget"),
                false,
                None,
                Visit::Failed("indexed search candidate budget".into()),
            ),
        ] {
            assert_eq!(
                classify_visit(visited.map_err(str::to_owned), parse_late, stop),
                expected
            );
        }
    }

    #[test]
    fn budget_has_priority_over_full_preferred_page() {
        for (budget, preferred, expected) in [
            (false, false, StopReason::None),
            (false, true, StopReason::Preference),
            (true, false, StopReason::Budget),
            (true, true, StopReason::Budget),
        ] {
            assert_eq!(choose_stop(budget, preferred), expected);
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
            assert_eq!(classify_visit(visited, false, budget.reason()), expected);
        }
    }
}

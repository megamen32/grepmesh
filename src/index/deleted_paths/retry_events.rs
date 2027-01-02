//! Old unindexed retries must not depend on the extraction lane or its backoff.
use super::*;
use std::os::unix::fs::MetadataExt;

const SIZE: usize = 128;
const CURSOR: &str = "deleted_retry_cursor_v1";
const MIN_AGE_MS: u64 = 3_600_000;
const IDLE_INTERVAL: Duration = Duration::from_secs(10);

pub(super) struct Sweeper {
    roots: Vec<PathBuf>,
    next: Option<Instant>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Cursor {
    created: i64,
    version: i64,
}

impl Cursor {
    fn parse(value: &str) -> Option<Self> {
        let (created, version) = value.split_once(':')?;
        Some(Self {
            created: created.parse().ok()?,
            version: version.parse().ok()?,
        })
    }

    fn encode(self) -> String {
        format!("{}:{}", self.created, self.version)
    }
}

#[derive(Debug)]
struct Event {
    cursor: Cursor,
    path: String,
    attempts: i64,
    subtree: bool,
    renamed: bool,
}

fn eligible(attempts: i64, subtree: bool, renamed: bool) -> bool {
    attempts > 0 && !subtree && !renamed
}

fn row_to_event(row: &rusqlite::Row<'_>) -> rusqlite::Result<Event> {
    Ok(Event {
        cursor: Cursor {
            created: row.get(0)?,
            version: row.get(1)?,
        },
        path: row.get(2)?,
        attempts: row.get(3)?,
        subtree: row.get(4)?,
        renamed: row.get(5)?,
    })
}

// Two index seeks are used rather than filtering by attempts in SQL: every
// page visits at most SIZE rows even when millions of rows are ineligible.
const SAME_TIME: &str = "SELECT created,version,path,attempts,subtree,renamed
     FROM grepmesh_events INDEXED BY grepmesh_events_created
     WHERE created=?1 AND version>?2 AND created<=?3 ORDER BY version LIMIT ?4";
const LATER: &str = "SELECT created,version,path,attempts,subtree,renamed
     FROM grepmesh_events INDEXED BY grepmesh_events_created
     WHERE created>?1 AND created<=?2 ORDER BY created,version LIMIT ?3";

fn page_rows(c: &Connection, after: Cursor, cutoff: i64) -> rusqlite::Result<Vec<Event>> {
    let mut rows = c
        .prepare_cached(SAME_TIME)?
        .query_map(
            params![after.created, after.version, cutoff, SIZE as i64],
            row_to_event,
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.len() < SIZE {
        let rest = c
            .prepare_cached(LATER)?
            .query_map(
                params![after.created, cutoff, (SIZE - rows.len()) as i64],
                row_to_event,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.extend(rest);
    }
    Ok(rows)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Identity {
    device: u64,
    inode: u64,
}

fn root_identity(root: &Path) -> Option<Identity> {
    if !root.is_absolute() {
        return None;
    }
    let metadata = open_root(root).ok()?.metadata().ok()?;
    Some(Identity {
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

fn proved_missing(c: &Connection, root: &Path, path: &Path) -> rusqlite::Result<Option<Identity>> {
    // Unlike old document rows, events have no per-file device stamp.
    // Require an actual recorded mount, not the current device as a fallback.
    let Some(identity) = root_identity(root) else {
        return Ok(None);
    };
    if mount_device(c, root)? != Some(identity.device)
        || !matches!(fs::symlink_metadata(path), Err(error) if error.kind() == ErrorKind::NotFound)
        || !missing_on_device(
            root,
            path,
            Evidence {
                device: identity.device,
                company: true,
            },
        )
        || root_identity(root) != Some(identity)
    {
        return Ok(None);
    }
    Ok(Some(identity))
}

struct Candidate<'a> {
    event: &'a Event,
    root: &'a Path,
    identity: Identity,
}

fn retry_page_due(next: Option<Instant>, now: Instant) -> bool {
    next.is_none_or(|deadline| now >= deadline)
}

fn retry_page_delay(outcome: PageOutcome) -> Duration {
    match outcome {
        PageOutcome::Progress(Progress::Done) => IDLE_INTERVAL,
        PageOutcome::Progress(Progress::More) | PageOutcome::Failed => PAGE_INTERVAL,
    }
}

impl Sweeper {
    pub(super) fn new(roots: Vec<PathBuf>) -> Self {
        Self { roots, next: None }
    }

    pub(super) fn tick(&mut self, index: &PersistentIndex, now: Instant) {
        if !retry_page_due(self.next, now)
            || index.background_io.as_ref().is_some_and(|io| io.paused())
        {
            return;
        }
        let result = index
            .connection()
            .and_then(|mut c| self.page(index, &mut c));
        let outcome = match result {
            Ok(progress) => PageOutcome::Progress(progress),
            Err(error) => {
                tracing::warn!(%error, "old retry retirement deferred");
                PageOutcome::Failed
            }
        };
        let finished_at = Instant::now();
        self.next = Some(finished_at + retry_page_delay(outcome));
    }

    fn page(&self, index: &PersistentIndex, c: &mut Connection) -> Result<Progress, String> {
        let sql = |error: rusqlite::Error| error.to_string();
        if !has_table(c, "grepmesh_events").map_err(sql)? {
            return Ok(Progress::Done);
        }
        let saved = c
            .query_row(
                "SELECT value FROM grepmesh_metadata WHERE key=?1",
                [CURSOR],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(sql)?;
        let after = saved.as_deref().and_then(Cursor::parse).unwrap_or(Cursor {
            created: 0,
            version: 0,
        });
        let cutoff = unix_time_ms().saturating_sub(MIN_AGE_MS) as i64;
        let rows = page_rows(c, after, cutoff).map_err(sql)?;
        let mut candidates = Vec::new();
        for event in &rows {
            if !eligible(event.attempts, event.subtree, event.renamed) {
                continue;
            }
            if let Some(io) = &index.background_io {
                io.metadata();
            }
            let path = Path::new(&event.path);
            let Some(root) = containing_root(&self.roots, path) else {
                continue;
            };
            if let Some(identity) = proved_missing(c, root, path).map_err(sql)? {
                candidates.push(Candidate {
                    event,
                    root,
                    identity,
                });
            }
        }
        for batch in candidates.chunks(BATCH) {
            paced_write(|| self.acknowledge(index, c, batch))?;
        }
        // Advance by the last *visited* row, not the last eligible row.
        // A crash repeats at most one page; every ack is version-guarded.
        let next = rows
            .last()
            .filter(|_| rows.len() == SIZE)
            .map(|row| row.cursor.encode());
        if next != saved {
            paced_write(|| -> Result<(), String> {
                let _lease = index.write_lease()?;
                if let Some(value) = &next {
                    c.execute(
                        "INSERT INTO grepmesh_metadata(key,value) VALUES(?1,?2)
                         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        params![CURSOR, value],
                    )
                    .map_err(sql)?;
                } else {
                    c.execute("DELETE FROM grepmesh_metadata WHERE key=?1", [CURSOR])
                        .map_err(sql)?;
                }
                Ok(())
            })?;
        }
        Ok(if next.is_some() {
            Progress::More
        } else {
            Progress::Done
        })
    }

    fn acknowledge(
        &self,
        index: &PersistentIndex,
        c: &mut Connection,
        batch: &[Candidate<'_>],
    ) -> Result<(), String> {
        let sql = |error: rusqlite::Error| error.to_string();
        let _lease = index.write_lease()?;
        let tx = c.transaction().map_err(sql)?;
        for candidate in batch {
            let event = candidate.event;
            let path = Path::new(&event.path);
            if skipped(&tx, &self.roots, path).map_err(sql)?
                || event_queue::subtree_has_evidence(&tx, candidate.root, path).map_err(sql)?
                || proved_missing(&tx, candidate.root, path).map_err(sql)?
                    != Some(candidate.identity)
            {
                continue;
            }
            // Only this exact old failed event can be acknowledged. A new
            // notification or retry update, indexed/OCR state, or a rename
            // leaves it in the durable queue. Never remove a path or index row.
            tx.execute(
                &format!(
                    "DELETE FROM grepmesh_events WHERE version=?1 AND path=?2
                     AND attempts=?3 AND attempts>0 AND subtree=0 AND renamed=0
                     AND created=?4 {}",
                    event_queue::UNINDEXED_EVENT
                ),
                params![
                    event.cursor.version,
                    event.path,
                    event.attempts,
                    event.cursor.created
                ],
            )
            .map_err(sql)?;
        }
        tx.commit().map_err(sql)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_page_is_due_at_its_deadline() {
        let start = Instant::now();
        let deadline = start + Duration::from_secs(2);
        for (next, now, due) in [
            (None, start, true),
            (Some(deadline), start, false),
            (Some(deadline), deadline, true),
            (Some(start), deadline, true),
        ] {
            assert_eq!(retry_page_due(next, now), due);
        }
    }

    #[test]
    fn retry_page_resumes_soon_after_more_work_or_an_error() {
        for (outcome, seconds) in [
            (PageOutcome::Progress(Progress::More), 2),
            (PageOutcome::Failed, 2),
            (PageOutcome::Progress(Progress::Done), 10),
        ] {
            assert_eq!(retry_page_delay(outcome), Duration::from_secs(seconds));
        }
    }

    #[test]
    fn only_plain_retries_and_exact_cursor_are_eligible() {
        for (attempts, subtree, renamed, expected) in [
            (0, false, false, false),
            (1, false, false, true),
            (26, false, false, true),
            (26, true, false, false),
            (26, false, true, false),
        ] {
            assert_eq!(eligible(attempts, subtree, renamed), expected);
        }
        let cursor = Cursor {
            created: 12,
            version: 25,
        };
        assert_eq!(Cursor::parse(&cursor.encode()), Some(cursor));
        assert_eq!(Cursor::parse("bad"), None);
    }

    #[test]
    fn cursor_pages_across_same_created_timestamp_and_newer_rows() {
        let c = Connection::open_in_memory().unwrap();
        event_queue::init(&c).unwrap();
        for i in 0..SIZE * 2 + 1 {
            c.execute(
                "INSERT INTO grepmesh_events(path,count,subtree,renamed,priority,created,attempts,due)
                 VALUES(?1,1,0,0,1,?2,26,1)",
                params![format!("/old/{i}"), if i < SIZE + 1 { 1 } else { 2 }],
            ).unwrap();
        }
        let mut after = Cursor {
            created: 0,
            version: 0,
        };
        let mut found = Vec::new();
        for expected in [SIZE, SIZE, 1] {
            let rows = page_rows(&c, after, 2).unwrap();
            assert_eq!(rows.len(), expected);
            after = Cursor::parse(&rows.last().unwrap().cursor.encode()).unwrap();
            found.extend(rows.into_iter().map(|row| row.path));
        }
        assert_eq!(found.len(), SIZE * 2 + 1);
        assert_eq!(
            found.into_iter().collect::<BTreeSet<_>>().len(),
            SIZE * 2 + 1
        );
        assert!(page_rows(&c, after, 2).unwrap().is_empty());
    }
    #[test]
    fn acknowledgement_revalidates_new_event_attempt_and_reappearance() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap().join("files");
        fs::create_dir(&root).unwrap();
        fs::write(root.join("neighbor"), "present").unwrap();
        let index = PersistentIndex::open(temp.path().join("db.sqlite")).unwrap();
        let mut c = index.connection().unwrap();
        event_queue::init(&c).unwrap();
        scan_journal::begin(&mut c, "unfinished", 1).unwrap();
        scan_journal::seed(&mut c, &root, std::slice::from_ref(&root)).unwrap();
        let device = root_identity(&root).unwrap().device;
        assert!(scan_journal::same_mount(&c, &root, Some(device)).unwrap());
        let paths: Vec<_> = ["safe", "new_event", "new_attempt", "reappeared"]
            .iter()
            .map(|name| root.join(name))
            .collect();
        for path in &paths {
            c.execute(
                "INSERT INTO grepmesh_events(path,count,subtree,renamed,priority,created,attempts,due)
                 VALUES(?1,1,0,0,1,1,26,1)",
                [path.to_str()],
            ).unwrap();
        }
        let rows = page_rows(
            &c,
            Cursor {
                created: 0,
                version: 0,
            },
            1,
        )
        .unwrap();
        let candidates: Vec<_> = rows
            .iter()
            .map(|event| Candidate {
                event,
                root: &root,
                identity: proved_missing(&c, &root, Path::new(&event.path))
                    .unwrap()
                    .unwrap(),
            })
            .collect();
        c.execute(
            "DELETE FROM grepmesh_events WHERE path=?1",
            [paths[1].to_str()],
        )
        .unwrap();
        c.execute(
            "INSERT INTO grepmesh_events(path,count,subtree,renamed,priority,created,attempts,due)
             VALUES(?1,1,0,0,1,1,26,1)",
            [paths[1].to_str()],
        )
        .unwrap();
        c.execute(
            "UPDATE grepmesh_events SET attempts=27 WHERE path=?1",
            [paths[2].to_str()],
        )
        .unwrap();
        fs::write(&paths[3], "returned").unwrap();
        Sweeper::new(vec![root.clone()])
            .acknowledge(&index, &mut c, &candidates)
            .unwrap();
        for (path, expected) in paths.iter().zip([None, Some(26), Some(27), Some(26)]) {
            let attempts: Option<i64> = c
                .query_row(
                    "SELECT attempts FROM grepmesh_events WHERE path=?1",
                    [path.to_str()],
                    |row| row.get(0),
                )
                .optional()
                .unwrap();
            assert_eq!(attempts, expected, "{}", path.display());
        }
    }
}

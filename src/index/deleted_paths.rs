//! A bounded pass over stamped paths, independent of walk completion and of
//! which events the durable queue can currently dispatch.
use super::*;
use std::{
    ffi::{CString, OsStr},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::{ffi::OsStrExt, fs::OpenOptionsExt},
    },
};

const PAGE_SIZE: usize = 256;
const PAGE_INTERVAL: Duration = Duration::from_secs(2);
const PASS_INTERVAL: Duration = Duration::from_secs(300);
const CURSOR: &str = "deleted_path_cursor_v1";

pub(super) struct Sweeper {
    roots: Vec<PathBuf>,
    next: Option<Instant>,
}

impl Sweeper {
    pub(super) fn new(roots: Vec<PathBuf>) -> Self {
        Self { roots, next: None }
    }

    pub(super) fn tick(&mut self, index: &PersistentIndex, now: Instant) {
        if !schedule(self.next, now, None).run {
            return;
        }
        let result = index
            .connection()
            .and_then(|mut c| self.page(index, &mut c));
        let outcome = match result {
            Ok(progress) => PageOutcome::Progress(progress),
            Err(error) => {
                tracing::warn!(%error, "deleted path sweep deferred");
                PageOutcome::Failed
            }
        };
        self.next = schedule(self.next, Instant::now(), Some(outcome)).next;
    }

    fn page(&self, index: &PersistentIndex, c: &mut Connection) -> Result<Progress, String> {
        let sql_error = |e: rusqlite::Error| e.to_string();
        let cursor = c
            .query_row(
                "SELECT value FROM grepmesh_metadata WHERE key=?1",
                [CURSOR],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map_err(sql_error)?;
        let paths = {
            let mut query = c
                .prepare_cached(
                    "SELECT v.path, v.stamp,
                         EXISTS(SELECT 1 FROM grepmesh_document_rows WHERE path=v.path)
                         OR EXISTS(SELECT 1 FROM grepmesh_path_bodies WHERE path=v.path)
                     FROM grepmesh_file_versions AS v WHERE v.path>?1 ORDER BY v.path LIMIT ?2",
                )
                .map_err(sql_error)?;
            let rows = query
                .query_map(
                    params![cursor.as_deref().unwrap_or(""), PAGE_SIZE as i64],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, bool>(2)?,
                        ))
                    },
                )
                .map_err(sql_error)?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql_error)?
        };
        for (name, stamp, indexed) in &paths {
            let path = Path::new(name);
            // Gather effects first; the pure policy below decides whether the
            // observed row is eligible for the more expensive safe traversal.
            let absent = matches!(
                fs::symlink_metadata(path),
                Err(error) if error.kind() == ErrorKind::NotFound
            );
            let root = containing_root(&self.roots, path);
            let device = stamp_device(stamp);
            let Candidate::Verify(root, device) =
                candidate_decision(*indexed, absent, root, device)
            else {
                continue;
            };
            if !missing_on_device(&root, path, device) {
                continue;
            }
            // Revalidate against the writer snapshot. In particular a newer
            // extraction or scan gap must not be deleted on stale evidence.
            paced_write(|| {
                index.remove_document_if(c, path, None, |tx| {
                    let current = tx
                        .query_row(
                            "SELECT stamp FROM grepmesh_file_versions WHERE path=?1",
                            [name],
                            |r| r.get::<_, String>(0),
                        )
                        .optional()
                        .map_err(sql_error)?;
                    if current.as_ref() != Some(stamp) {
                        return Ok(false);
                    }
                    let is_skipped = skipped(tx, &self.roots, path).map_err(sql_error)?;
                    let still_missing = missing_on_device(&root, path, device);
                    Ok(should_delete(is_skipped, still_missing))
                })
            })?;
        }
        // A crash mid-page repeats at most one page. Committed removals and
        // their body-reference updates are already safe to replay.
        let end = paths.last().map(|(name, _, _)| name.as_str());
        let next = next_cursor(paths.len(), end);
        if cursor.as_deref() != next {
            let _lease = index.write_lease()?;
            if let Some(after) = next {
                c.execute(
                    "INSERT INTO grepmesh_metadata(key,value) VALUES(?1,?2)
                     ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    params![CURSOR, after],
                )
                .map_err(sql_error)?;
            } else {
                c.execute("DELETE FROM grepmesh_metadata WHERE key=?1", [CURSOR])
                    .map_err(sql_error)?;
            }
        }
        Ok(if next.is_some() {
            Progress::More
        } else {
            Progress::Done
        })
    }
}

enum Candidate {
    Ignore,
    Verify(PathBuf, u64),
}

/// Pure sweep policy: only indexed, absent paths with a containing root and a
/// usable device stamp qualify for filesystem revalidation.
fn candidate_decision(
    indexed: bool,
    absent: bool,
    root: Option<&Path>,
    device: Option<u64>,
) -> Candidate {
    match (indexed, absent, root, device) {
        (true, true, Some(root), Some(device)) => Candidate::Verify(root.to_path_buf(), device),
        _ => Candidate::Ignore,
    }
}

/// Deletion is permitted only when the writer-snapshot evidence remains
/// unskipped and the path is still missing on the stamped device.
fn should_delete(skipped: bool, missing_on_stamped_device: bool) -> bool {
    !skipped && missing_on_stamped_device
}

#[derive(Clone, Copy)]
enum Progress {
    More,
    Done,
}

#[derive(Clone, Copy)]
enum PageOutcome {
    Progress(Progress),
    Failed,
}

struct Schedule {
    run: bool,
    next: Option<Instant>,
}

// Pure scheduler policy: observations and outcomes enter here; the adapter
// performs page I/O and applies the returned deadline.
fn schedule(previous: Option<Instant>, now: Instant, outcome: Option<PageOutcome>) -> Schedule {
    if previous.is_some_and(|deadline| now < deadline) {
        return Schedule {
            run: false,
            next: previous,
        };
    }
    let next = outcome
        .map(|outcome| {
            let delay = match outcome {
                PageOutcome::Progress(progress) => page_interval(progress),
                PageOutcome::Failed => PAGE_INTERVAL,
            };
            now + delay
        })
        .or(previous);
    Schedule { run: true, next }
}

fn next_cursor(len: usize, tail: Option<&str>) -> Option<&str> {
    tail.filter(|_| len == PAGE_SIZE)
}

fn page_interval(progress: Progress) -> Duration {
    match progress {
        Progress::More => PAGE_INTERVAL,
        Progress::Done => PASS_INTERVAL,
    }
}

fn containing_root<'a>(roots: &'a [PathBuf], path: &Path) -> Option<&'a Path> {
    roots
        .iter()
        .map(PathBuf::as_path)
        .filter(|root| path.starts_with(root))
        .max_by_key(|root| root.components().count())
}

fn stamp_device(stamp: &str) -> Option<u64> {
    let (device, rest) = stamp.split_once(':')?;
    // Unix fingerprints have six fields; the earlier portable format does not.
    (rest.split(':').count() == 5)
        .then(|| device.parse().ok())
        .flatten()
}

fn skipped(c: &Connection, roots: &[PathBuf], path: &Path) -> rusqlite::Result<bool> {
    // A first build has no journal yet.
    if !c.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='grepmesh_scan_skipped')",
        [],
        |row| row.get::<_, bool>(0),
    )? {
        return Ok(false);
    }
    let mut query = c.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM grepmesh_scan_skipped WHERE root=?1 AND path=?2)",
    )?;
    for root in roots.iter().filter(|root| path.starts_with(root)) {
        for parent in path
            .ancestors()
            .take_while(|parent| parent.starts_with(root))
        {
            if query.query_row(params![root.to_str(), parent.to_str()], |row| {
                row.get::<_, bool>(0)
            })? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

enum Entry {
    Directory(Option<u64>),
    Missing,
    Other,
}

#[derive(PartialEq, Eq, Debug)]
enum Step {
    Descend,
    Delete,
    Keep,
}

fn deletion_step(expected: u64, entry: Entry, below_root: bool) -> Step {
    match entry {
        Entry::Directory(Some(device)) if expected == device => Step::Descend,
        Entry::Missing if below_root => Step::Delete,
        _ => Step::Keep,
    }
}

// Use directory-relative lookups so a mount disappearing between probes
// cannot silently redirect the next lookup into the underlying directory.
const DIRECTORY_FLAGS: libc::c_int =
    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;

fn open_child(parent: &fs::File, name: &OsStr) -> std::io::Result<fs::File> {
    let name = CString::new(name.as_bytes()).map_err(|_| ErrorKind::InvalidInput)?;
    // SAFETY: parent is an open directory; name is a NUL-terminated component.
    let fd = unsafe { libc::openat(parent.as_raw_fd(), name.as_ptr(), DIRECTORY_FLAGS) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: the successful call returned a new, owned descriptor.
    Ok(fs::File::from(unsafe { OwnedFd::from_raw_fd(fd) }))
}

fn observe(result: &std::io::Result<fs::File>) -> Entry {
    match result {
        Ok(directory) => Entry::Directory(directory.metadata().ok().as_ref().and_then(device_id)),
        Err(error) if error.kind() == ErrorKind::NotFound => Entry::Missing,
        Err(_) => Entry::Other,
    }
}

fn missing_on_device(root: &Path, path: &Path, device: u64) -> bool {
    let Ok(relative) = path.strip_prefix(root) else {
        return false;
    };
    let root_dir = fs::OpenOptions::new()
        .read(true)
        .custom_flags(DIRECTORY_FLAGS)
        .open(root);
    if deletion_step(device, observe(&root_dir), false) != Step::Descend {
        return false;
    }
    let Ok(mut directory) = root_dir else {
        return false;
    };
    for component in relative.components() {
        let std::path::Component::Normal(name) = component else {
            return false;
        };
        // As with row_evidence, NotFound only counts from a verified parent.
        // For a removed worktree the first missing component is a directory.
        // A present file (ENOTDIR) or symlink is not evidence of deletion.
        let child = open_child(&directory, name);
        match (deletion_step(device, observe(&child), true), child) {
            (Step::Descend, Ok(next)) => directory = next,
            (Step::Delete, _) => return true,
            _ => return false,
        }
    }
    false
}

#[cfg(test)]
mod policy_tests {
    use super::*;

    #[test]
    fn candidate_and_delete_policies_require_all_safety_evidence() {
        let root = Path::new("/root");
        for (indexed, absent, root, device, verifies) in [
            (true, true, Some(root), Some(7), true),
            (false, true, Some(root), Some(7), false),
            (true, false, Some(root), Some(7), false),
            (true, true, None, Some(7), false),
            (true, true, Some(root), None, false),
        ] {
            assert_eq!(
                matches!(
                    candidate_decision(indexed, absent, root, device),
                    Candidate::Verify(_, _)
                ),
                verifies,
            );
        }
        for (skipped, missing, expected) in [
            (false, true, true),
            (true, true, false),
            (false, false, false),
            (true, false, false),
        ] {
            assert_eq!(should_delete(skipped, missing), expected);
        }
    }

    #[test]
    fn only_a_missing_entry_below_verified_directories_is_deletion() {
        use Entry::*;
        use Step::*;
        for (entry, below_root, expected) in [
            (Directory(Some(3)), false, Descend),
            (Directory(Some(3)), true, Descend),
            (Directory(Some(4)), false, Keep),
            (Directory(Some(4)), true, Keep),
            (Directory(None), true, Keep),
            (Missing, false, Keep),
            (Missing, true, Delete),
            (Other, true, Keep),
        ] {
            assert_eq!(deletion_step(3, entry, below_root), expected);
        }
    }

    #[test]
    fn scheduler_preserves_due_and_retry_transitions() {
        let now = Instant::now();
        let future = now + Duration::from_secs(10);
        for (previous, at, outcome, run, next) in [
            (Some(future), now, None, false, Some(future)),
            (None, now, None, true, None),
            (
                None,
                now,
                Some(PageOutcome::Failed),
                true,
                Some(now + PAGE_INTERVAL),
            ),
            (
                None,
                now,
                Some(PageOutcome::Progress(Progress::More)),
                true,
                Some(now + PAGE_INTERVAL),
            ),
            (
                None,
                now,
                Some(PageOutcome::Progress(Progress::Done)),
                true,
                Some(now + PASS_INTERVAL),
            ),
        ] {
            let decision = schedule(previous, at, outcome);
            assert_eq!(decision.run, run);
            assert_eq!(decision.next, next);
        }
    }

    #[test]
    fn pages_resume_at_the_last_path_until_the_end() {
        for (len, tail, expected) in [
            (0, None, None),
            (PAGE_SIZE - 1, Some("/x"), None),
            (PAGE_SIZE, Some("/x"), Some("/x")),
        ] {
            assert_eq!(next_cursor(len, tail), expected);
        }
        for (progress, delay) in [(Progress::More, 2), (Progress::Done, 300)] {
            assert_eq!(page_interval(progress), Duration::from_secs(delay));
        }
    }

    #[test]
    fn deepest_root_controls_deletion() {
        let roots = [PathBuf::from("/files"), PathBuf::from("/files/mount")];
        for (path, expected) in [
            ("/files/mount/x", Some("/files/mount")),
            ("/files/mount-neighbor/x", Some("/files")),
            ("/files-neighbor/x", None),
        ] {
            assert_eq!(
                containing_root(&roots, Path::new(path)),
                expected.map(Path::new)
            );
        }
    }

    #[test]
    fn only_stamped_unix_paths_supply_a_device() {
        for (stamp, device) in [
            ("12:1:0:0:0:0", Some(12)),
            ("bad:1:0:0:0:0", None),
            ("12:a:b", None),
            ("", None),
        ] {
            assert_eq!(stamp_device(stamp), device);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::index::*;

    #[test]
    fn deleted_worktree_rows_go_before_queue_or_full_scan_finishes() {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let root = base.join("files");
        let worktree = root.join("worktree");
        let nested = worktree.join("nested");
        let skipped = root.join("skipped_mount");
        let detached = root.join("detached_mount");
        for directory in [&nested, &skipped, &detached] {
            fs::create_dir_all(directory).unwrap();
        }
        let db = base.join("index.sqlite");
        let index = PersistentIndex::open(db.clone()).unwrap();
        let mut c = index.connection().unwrap();
        let generation = scan_journal::begin(&mut c, "unfinished", 1).unwrap();
        scan_journal::seed(&mut c, &root, std::slice::from_ref(&root)).unwrap();
        let device = device_id(&fs::symlink_metadata(&root).unwrap()).unwrap();
        assert!(scan_journal::same_mount(&c, &root, Some(device)).unwrap());

        let seed = |path: PathBuf, body: &str| {
            fs::write(&path, body).unwrap();
            let metadata = fs::symlink_metadata(&path).unwrap();
            index
                .replace_indexed_document(&IndexedDocument {
                    path,
                    body: body.into(),
                    size: metadata.len(),
                    mtime_ns: metadata_mtime_ns(&metadata),
                    stamp: Some(scan_journal::fingerprint(&metadata)),
                })
                .unwrap();
        };
        for i in 0..192 {
            seed(nested.join(format!("{i:03}.txt")), "deletedworktreetoken");
        }
        let neighbor = root.join("worktree-neighbor.txt");
        let skipped_file = skipped.join("note.txt");
        let detached_file = detached.join("note.txt");
        seed(neighbor.clone(), "neighbortoken");
        seed(skipped_file.clone(), "skippedmounttoken");
        seed(detached_file.clone(), "detachedmounttoken");
        assert_eq!(index.candidates("deletedworktreetoken").unwrap().len(), 192);
        // Model a previously indexed device whose now-empty mountpoint is on
        // the root device. A skipped mount may also reappear empty.
        scan_journal::remember(&c, &detached_file, &format!("{}:1:0:0:0:0", device ^ 1)).unwrap();
        scan_journal::skip(&index, &c, &root, &skipped, "mount unavailable").unwrap();
        fs::remove_file(&skipped_file).unwrap();
        fs::remove_file(&detached_file).unwrap();
        // Removal happens during downtime: there is no event for this subtree.
        fs::remove_dir_all(&worktree).unwrap();

        event_queue::init(&c).unwrap();
        c.execute(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<300100)
             INSERT INTO grepmesh_events(path,count,subtree,renamed,priority,created,attempts,due)
             SELECT ?1||i,1,0,0,1,1,26,1 FROM n",
            [root.join("old-locks").join("lock-").to_str().unwrap()],
        )
        .unwrap();
        // A real indexed event is a barrier: observe the service draining a
        // page, without relying on elapsed time to guess that it has run.
        let barrier = root.join("barrier.txt");
        fs::write(&barrier, "eventbarriertoken").unwrap();
        event_queue::enqueue(
            &mut c,
            &BTreeMap::from([(
                barrier.clone(),
                PendingIndexEvent {
                    count: 1,
                    renamed: true,
                    ..Default::default()
                },
            )]),
            2,
        )
        .unwrap();
        let index = IndexManager::start_with_guard(
            BTreeMap::from([("docs".into(), vec![root.clone()])]),
            vec![],
            1 << 20,
            86_400_000,
            RebuildGuardConfig {
                min_free_percent: 100.,
                max_io_pressure_percent: 0.,
            },
            Default::default(),
            Some(db),
            Default::default(),
            Default::default(),
        );
        let candidates = |token| index.candidate_paths(token, &root).unwrap_or_default();
        let deadline = Instant::now() + Duration::from_secs(30);
        while candidates("eventbarriertoken") != [barrier.clone()] {
            assert!(Instant::now() < deadline, "event barrier was not indexed");
            thread::park_timeout(Duration::from_millis(10));
        }
        assert!(event_queue::backlog(&c).unwrap().0 >= 300_000);
        assert!(index.status().maintenance.last_full_rebuild_ms.is_none());
        assert_eq!(
            c.query_row("SELECT generation FROM grepmesh_scan WHERE id=1", [], |r| r
                .get::<_, u64>(0))
                .unwrap(),
            generation
        );
        assert_eq!(candidates("neighbortoken"), [neighbor]);
        assert_eq!(candidates("skippedmounttoken"), [skipped_file]);
        assert_eq!(candidates("detachedmounttoken"), [detached_file]);
        assert!(
            candidates("deletedworktreetoken").is_empty(),
            "a deleted worktree still has indexed rows after an event page"
        );
    }
}

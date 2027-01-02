//! A bounded pass over indexed paths, independent of walk completion and of
//! which events the durable queue can currently dispatch.
use super::*;
use std::{
    ffi::{CString, OsStr},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::ffi::OsStrExt,
    },
};

mod retry_events;

const PAGE_SIZE: usize = 256;
/// Rows removed per transaction; the writer lease is held that long.
const BATCH: usize = 32;
const PAGE_INTERVAL: Duration = Duration::from_secs(2);
const PASS_INTERVAL: Duration = Duration::from_secs(300);
const CURSOR: &str = "deleted_path_cursor_v1";

/// Sweeps on a thread of its own, because one page of events can hold the
/// event loop for hours. Dropping the returned sender stops it.
pub(super) fn spawn(index: PersistentIndex, roots: Vec<PathBuf>) -> mpsc::Sender<()> {
    let (alive, stopped) = mpsc::channel();
    thread::spawn(move || {
        let mut retries = retry_events::Sweeper::new(roots.clone());
        let mut sweeper = Sweeper::new(roots);
        while let Err(mpsc::RecvTimeoutError::Timeout) = stopped.recv_timeout(PAGE_INTERVAL) {
            retries.tick(&index, Instant::now());
            sweeper.tick(&index, Instant::now());
        }
    });
    alive
}

struct Sweeper {
    roots: Vec<PathBuf>,
    next: Option<Instant>,
}

impl Sweeper {
    fn new(roots: Vec<PathBuf>) -> Self {
        Self { roots, next: None }
    }

    fn tick(&mut self, index: &PersistentIndex, now: Instant) {
        if !schedule(self.next, now, None).run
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
                    "SELECT path FROM grepmesh_document_rows WHERE path>?1
                     UNION SELECT path FROM grepmesh_path_bodies WHERE path>?1
                     ORDER BY path LIMIT ?2",
                )
                .map_err(sql_error)?;
            let rows = query
                .query_map(
                    params![cursor.as_deref().unwrap_or(""), PAGE_SIZE as i64],
                    |r| r.get::<_, String>(0),
                )
                .map_err(sql_error)?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql_error)?
        };
        let mut gone = Vec::new();
        for name in &paths {
            if let Some(io) = &index.background_io {
                io.metadata();
            }
            let path = Path::new(name);
            // Gather effects first; the pure policy below decides whether the
            // observed row is eligible for the more expensive safe traversal.
            let absent = matches!(
                fs::symlink_metadata(path),
                Err(error) if error.kind() == ErrorKind::NotFound
            );
            let Some(root) = containing_root(&self.roots, path).filter(|_| absent) else {
                continue;
            };
            let stamp = stamp_of(c, name).map_err(sql_error)?;
            let stamped = stamp.as_deref().and_then(stamp_device);
            let current = fs::symlink_metadata(root).ok().as_ref().and_then(device_id);
            let mount = mount_device(c, root).map_err(sql_error)?;
            let Some(evidence) = evidence_needed(stamped, mount, current) else {
                continue;
            };
            if !missing_on_device(root, path, evidence) {
                continue;
            }
            gone.push(Gone {
                name,
                root,
                stamp,
                evidence,
            });
        }
        for batch in gone.chunks(BATCH) {
            // Revalidate against the writer snapshot. In particular a newer
            // extraction or scan gap must not be deleted on stale evidence.
            paced_write(|| {
                index.remove_documents_if(
                    c,
                    batch,
                    |row| Path::new(row.name),
                    |tx, row| {
                        let path = Path::new(row.name);
                        if stamp_of(tx, row.name).map_err(sql_error)? != row.stamp {
                            return Ok(false);
                        }
                        let is_skipped = skipped(tx, &self.roots, path).map_err(sql_error)?;
                        let renaming = renaming(tx, row.root, path).map_err(sql_error)?;
                        let still_missing = missing_on_device(row.root, path, row.evidence);
                        Ok(should_delete(is_skipped, renaming, still_missing))
                    },
                )
            })?;
        }
        // A crash mid-page repeats at most one page. Committed removals and
        // their body-reference updates are already safe to replay.
        let end = paths.last().map(String::as_str);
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

/// A row whose file was seen to be missing.
struct Gone<'a> {
    name: &'a str,
    root: &'a Path,
    stamp: Option<String>,
    evidence: Evidence,
}

/// What a missing file must show before its row goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Evidence {
    /// The filesystem the file was on; every folder above it must be there.
    device: u64,
    /// The last existing folder must still hold something, because an empty
    /// one may be the mount point of a disk that is not there.
    company: bool,
}

/// A version stamp names the file's own filesystem. Rows from before stamps
/// have only the root's: the one recorded at the scan, else the present one.
fn evidence_needed(
    stamped: Option<u64>,
    mount: Option<u64>,
    current: Option<u64>,
) -> Option<Evidence> {
    let (device, company) = match stamped {
        Some(device) => (device, false),
        None => (mount.or(current)?, true),
    };
    Some(Evidence { device, company })
}

/// Deletion is permitted only when the writer-snapshot evidence remains
/// unskipped, no rename still has to carry the row away and the path is still
/// missing on its device.
fn should_delete(skipped: bool, renaming: bool, missing: bool) -> bool {
    !skipped && !renaming && missing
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

fn stamp_of(c: &Connection, path: &str) -> rusqlite::Result<Option<String>> {
    c.prepare_cached("SELECT stamp FROM grepmesh_file_versions WHERE path=?1")?
        .query_row([path], |row| row.get(0))
        .optional()
}

fn has_table(c: &Connection, name: &str) -> rusqlite::Result<bool> {
    c.prepare_cached("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name=?1)")?
        .query_row([name], |row| row.get(0))
}

fn mount_device(c: &Connection, root: &Path) -> rusqlite::Result<Option<u64>> {
    if !has_table(c, "grepmesh_scan_mounts")? {
        return Ok(None);
    }
    let device = c
        .prepare_cached("SELECT device FROM grepmesh_scan_mounts WHERE root=?1")?
        .query_row([root.to_str()], |row| row.get::<_, String>(0))
        .optional()?;
    Ok(device.and_then(|device| device.parse().ok()))
}

/// The path, or a folder above it, is the old name of a rename still in the queue.
fn renaming(c: &Connection, root: &Path, path: &Path) -> rusqlite::Result<bool> {
    if !has_table(c, "grepmesh_renames")? {
        return Ok(false);
    }
    let mut query =
        c.prepare_cached("SELECT EXISTS(SELECT 1 FROM grepmesh_renames WHERE source=?1)")?;
    for parent in path.ancestors().take_while(|parent| *parent != root) {
        if query.query_row([parent.to_str()], |row| row.get::<_, bool>(0))? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn skipped(c: &Connection, roots: &[PathBuf], path: &Path) -> rusqlite::Result<bool> {
    // A first build has no journal yet.
    if !has_table(c, "grepmesh_scan_skipped")? {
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

/// Opens the root one name at a time, so no link on the way leads elsewhere.
fn open_root(root: &Path) -> std::io::Result<fs::File> {
    let mut directory = fs::File::open("/")?;
    for component in root.components() {
        match component {
            std::path::Component::RootDir => {}
            std::path::Component::Normal(name) => directory = open_child(&directory, name)?,
            _ => return Err(ErrorKind::InvalidInput.into()),
        }
    }
    Ok(directory)
}

fn holds_something(directory: &fs::File) -> bool {
    fs::read_dir(format!("/proc/self/fd/{}", directory.as_raw_fd()))
        .is_ok_and(|mut entries| matches!(entries.next(), Some(Ok(_))))
}

fn missing_on_device(root: &Path, path: &Path, evidence: Evidence) -> bool {
    let Ok(relative) = path.strip_prefix(root) else {
        return false;
    };
    let root_dir = open_root(root);
    if deletion_step(evidence.device, observe(&root_dir), false) != Step::Descend {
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
        match (deletion_step(evidence.device, observe(&child), true), child) {
            (Step::Descend, Ok(next)) => directory = next,
            (Step::Delete, _) => return !evidence.company || holds_something(&directory),
            _ => return false,
        }
    }
    false
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod retry_events_tests;

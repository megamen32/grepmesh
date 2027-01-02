use crate::body_refs::{
    can_reuse_stored_body, next_representative, plan_body_release, plan_body_write, BodyAction,
    BodyRef, BodyRelease,
};
use crate::{
    backend::IndexState,
    config::{IndexActivityConfig, OcrConfig, SttConfig},
    ocr::OcrEngine,
    rebuild_guard::{block_reason_for_path, RebuildGuardConfig},
    stt::SttEngine,
};
use globset::{Glob, GlobSet, GlobSetBuilder};
#[cfg(any(not(target_os = "linux"), test))]
use notify::RecursiveMode;
#[cfg(not(target_os = "linux"))]
use notify::Watcher;
use notify::{
    event::{CreateKind, ModifyKind, RenameMode},
    EventKind, RecommendedWatcher,
};
use rusqlite::{ffi, params, Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs,
    io::{ErrorKind, Read},
    path::{Path, PathBuf},
    sync::{mpsc, Arc, Mutex, RwLock},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

type IndexMap = BTreeMap<String, BTreeSet<PathBuf>>;
type DirectoryScan = (usize, IndexMap, Vec<IndexedDocument>, Vec<PathBuf>);
const MAX_PENDING_OCR: usize = 65_536;
const MAX_WATCH_RECOVERY_UNITS: usize = 65_536;
const CACHE_BACKFILL_ROWS: usize = 2_000;
const SQLITE_WRITE_RETRY_DELAYS: [Duration; 2] =
    [Duration::from_millis(250), Duration::from_secs(1)];

/// Content identity of an indexed body. Equal bodies get equal digests whatever
/// their paths are, so a later body-deduplication step can group on it.
pub(crate) fn body_content_hash(body: &str) -> String {
    format!("{:x}", Sha256::digest(body.as_bytes()))
}

/// Digest recorded in the cache for one indexed file, together with the file
/// fingerprint (size and mtime) it was recorded under.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CachedDigest {
    pub size: u64,
    pub mtime_ns: String,
    pub sha256: String,
}

/// Where a duplicate scan gets a file's digest from.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DigestSource {
    Index(String),
    Disk,
}

/// Pure decision: a cached digest replaces hashing the file only while the
/// file still has the size and mtime the digest was recorded under.
pub(crate) fn digest_source(
    cached: Option<&CachedDigest>,
    size: u64,
    mtime_ns: u128,
) -> DigestSource {
    match cached {
        Some(digest) if digest.size == size && digest.mtime_ns == mtime_ns.to_string() => {
            DigestSource::Index(digest.sha256.clone())
        }
        _ => DigestSource::Disk,
    }
}

/// Pure decision: the cache table predates the content_hash column.
fn content_hash_column_missing(columns: &[String]) -> bool {
    !columns.iter().any(|column| column == "content_hash")
}

/// Adds the nullable content_hash column to an existing cache table. Rows
/// that predate it stay NULL until their document is indexed again.
fn ensure_content_hash_column(connection: &Connection) -> Result<(), String> {
    let columns = table_columns(connection, "grepmesh_extraction_cache")?;
    if !content_hash_column_missing(&columns) {
        return Ok(());
    }
    if let Err(error) = connection
        .execute_batch("ALTER TABLE grepmesh_extraction_cache ADD COLUMN content_hash TEXT")
    {
        // Another connection may have added the column between the check and
        // the ALTER; that outcome is success, anything else is not.
        let after = table_columns(connection, "grepmesh_extraction_cache")?;
        if content_hash_column_missing(&after) {
            return Err(error.to_string());
        }
    }
    Ok(())
}

fn table_columns(connection: &Connection, table: &str) -> Result<Vec<String>, String> {
    let mut statement = connection
        .prepare(&format!("PRAGMA table_info({table})"))
        .map_err(|error| error.to_string())?;
    let columns = statement
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(|error| error.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    Ok(columns)
}

#[cfg(target_os = "linux")]
fn written_bytes() -> Option<u64> {
    fs::read_to_string("/proc/thread-self/io")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("write_bytes: ")?.parse().ok())
}

#[cfg(target_os = "macos")]
fn written_bytes() -> Option<u64> {
    let mut info = std::mem::MaybeUninit::<libc::rusage_info_v2>::uninit();
    // SAFETY: the buffer matches RUSAGE_INFO_V2; only read it on success.
    unsafe {
        (libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V2,
            info.as_mut_ptr().cast(),
        ) == 0)
            .then(|| info.assume_init().ri_diskio_byteswritten)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn written_bytes() -> Option<u64> {
    None
}

// Leave time for intake after expensive merges without starving maintenance.
fn merge_delay(elapsed: Duration) -> Duration {
    elapsed
        .saturating_mul(4)
        .clamp(Duration::from_millis(100), Duration::from_secs(5))
}

/// A WAL this long is truncated as soon as its readers allow.
const WAL_LIMIT_BYTES: u64 = 512_000_000;

/// Commits are already durable in the WAL. Waiting lets one checkpoint write a
/// page once however often it changed; an oversized WAL is retried sooner.
fn checkpoint_due(since_last: Duration, wal_bytes: u64, paused: bool, limit: u64) -> bool {
    if wal_bytes >= limit {
        return since_last >= Duration::from_secs(5);
    }
    !paused && since_last >= Duration::from_secs(60)
}

fn write_delay(before: u64, after: u64, elapsed: Duration) -> Duration {
    // One microsecond per byte = 1 MB/s, amortized after each commit.
    Duration::from_micros(after.saturating_sub(before)).saturating_sub(elapsed)
}

fn rebuild_delay(previous: (u64, Instant), bytes: u64, now: Instant) -> ((u64, Instant), Duration) {
    let delay = write_delay(previous.0, bytes, now.saturating_duration_since(previous.1));
    ((bytes, now + delay), delay)
}

fn paced_write<T>(write: impl FnOnce() -> T) -> T {
    let before = written_bytes();
    let started = Instant::now();
    let result = write();
    if let (Some(before), Some(after)) = (before, written_bytes()) {
        let delay = write_delay(before, after, started.elapsed());
        if !delay.is_zero() {
            thread::sleep(delay);
        }
    }
    result
}

static WRITE_RETRIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn retry_sqlite_write<T, F>(mut operation: F) -> Result<T, String>
where
    F: FnMut() -> Result<T, String>,
{
    for (attempt, delay) in SQLITE_WRITE_RETRY_DELAYS
        .iter()
        .copied()
        .chain(std::iter::once(Duration::ZERO))
        .enumerate()
    {
        match operation() {
            Ok(value) => return Ok(value),
            Err(error)
                if (error.contains("database is locked")
                    || error.contains("database table is locked")
                    || error.contains("database is busy"))
                    && attempt < SQLITE_WRITE_RETRY_DELAYS.len() =>
            {
                WRITE_RETRIES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                thread::sleep(delay);
            }
            Err(error) => return Err(error),
        }
    }
    unreachable!("SQLite write retry sequence always returns")
}

#[cfg(any(not(target_os = "linux"), test))]
fn watch_with_capacity_retry(
    path: &Path,
    mut watch: impl FnMut(&Path) -> notify::Result<()>,
    mut exhausted: impl FnMut(),
) -> notify::Result<()> {
    match watch(path) {
        Err(error) if matches!(error.kind, notify::ErrorKind::MaxFilesWatch) => {
            exhausted();
            watch(path)
        }
        result => result,
    }
}

#[cfg(any(not(target_os = "linux"), test))]
fn restore_watch(
    start: &Path,
    root: &Path,
    excludes: &GlobSet,
    watch: &mut impl FnMut(&Path) -> notify::Result<()>,
    io: Option<&BackgroundIo>,
) -> bool {
    watch(start).is_ok()
        && register_watch_subtree(
            start,
            root,
            excludes,
            &mut |path| {
                if path == start {
                    Ok(())
                } else {
                    watch(path)
                }
            },
            io,
        )
        .is_empty()
}

#[cfg(any(not(target_os = "linux"), test))]
fn retry_watch_page(
    missing: &mut VecDeque<(PathBuf, bool)>,
    limit: usize,
    mut resolved: impl FnMut(&Path, bool) -> bool,
) -> usize {
    let before = missing.len();
    for _ in 0..limit.min(before) {
        let (path, recursive) = missing.pop_front().unwrap();
        if !resolved(&path, recursive) {
            missing.push_back((path, recursive));
        }
    }
    before - missing.len()
}

#[cfg(any(not(target_os = "linux"), test))]
fn register_root_backend(
    root: &Path,
    excludes: &GlobSet,
    native_recursive: bool,
    mut watch: impl FnMut(&Path, RecursiveMode) -> notify::Result<()>,
    io: Option<&BackgroundIo>,
    startup: Option<&mut StartupWatch<'_>>,
) -> Vec<(PathBuf, notify::Error)> {
    // notify 6 restarts FSEvents and clones every subscription on each watch().
    if native_recursive && !excluded(root, root, excludes) {
        if watch(root, RecursiveMode::Recursive).is_ok() {
            // The native watch is already recursive. Only inspect the cached
            // tree for startup changes; do not install per-directory watches.
            return startup.map_or_else(Vec::new, |startup| {
                register_watch_pages(
                    root,
                    root,
                    excludes,
                    &mut |_| Ok(()),
                    MAX_WATCH_RECOVERY_UNITS,
                    io,
                    Some(startup),
                )
            });
        }
    }
    register_watch_pages(
        root,
        root,
        excludes,
        &mut |path| watch(path, RecursiveMode::NonRecursive),
        MAX_WATCH_RECOVERY_UNITS,
        io,
        startup,
    )
}

#[cfg(test)]
fn register_watch_root(
    root: &Path,
    excludes: &GlobSet,
    watch: &mut impl FnMut(&Path) -> notify::Result<()>,
) -> Vec<(PathBuf, notify::Error)> {
    register_watch_subtree(root, root, excludes, watch, None)
}

fn watch_path_not_found(error: &notify::Error) -> bool {
    match &error.kind {
        notify::ErrorKind::PathNotFound => true,
        notify::ErrorKind::Io(error) => error.kind() == ErrorKind::NotFound,
        _ => false,
    }
}

#[cfg(any(not(target_os = "linux"), test))]
fn register_watch_subtree(
    start: &Path,
    root: &Path,
    excludes: &GlobSet,
    watch: &mut impl FnMut(&Path) -> notify::Result<()>,
    io: Option<&BackgroundIo>,
) -> Vec<(PathBuf, notify::Error)> {
    register_watch_pages(
        start,
        root,
        excludes,
        watch,
        MAX_WATCH_RECOVERY_UNITS,
        io,
        None,
    )
}

struct StartupWatch<'a> {
    index: &'a Path,
    previous: watch_cache::WatchCache,
    discovered: watch_cache::WatchCache,
    audit_since: Option<SystemTime>,
    dirty: bool,
}

impl StartupWatch<'_> {
    fn observe(&mut self, metadata: &fs::Metadata) {
        self.dirty |= self
            .audit_since
            .is_some_and(|started| startup_window::changed_during_startup(started, metadata));
    }

    fn audit_files(
        &mut self,
        files: &[PathBuf],
        root: &Path,
        excludes: &GlobSet,
        io: Option<&BackgroundIo>,
    ) {
        for file in files {
            if self.dirty || self.audit_since.is_none() {
                break;
            }
            if excluded(file, root, excludes) {
                continue;
            }
            if let Some(io) = io {
                io.metadata();
            }
            if is_index_storage_path(file, self.index) {
                continue;
            }
            match fs::symlink_metadata(file) {
                Ok(metadata) => self.observe(&metadata),
                // A cached file disappeared or cannot be checked.
                Err(_) => self.dirty = true,
            }
        }
    }
}

#[cfg(any(not(target_os = "linux"), test))]
fn register_watch_pages(
    start: &Path,
    root: &Path,
    excludes: &GlobSet,
    watch: &mut impl FnMut(&Path) -> notify::Result<()>,
    page_size: usize,
    io: Option<&BackgroundIo>,
    startup: Option<&mut StartupWatch<'_>>,
) -> Vec<(PathBuf, notify::Error)> {
    visit_watch_pages(
        start,
        root,
        excludes,
        &mut |path, _| {
            watch(path)?;
            Ok(true)
        },
        page_size,
        io,
        startup,
    )
}

fn visit_watch_pages(
    start: &Path,
    root: &Path,
    excludes: &GlobSet,
    visit: &mut impl FnMut(&Path, &fs::Metadata) -> notify::Result<bool>,
    page_size: usize,
    io: Option<&BackgroundIo>,
    mut startup: Option<&mut StartupWatch<'_>>,
) -> Vec<(PathBuf, notify::Error)> {
    let mut failures = Vec::new();
    let mut remaining = VecDeque::from([start.to_path_buf()]);
    if let Some(io) = io {
        io.metadata();
    }
    let root_device = fs::symlink_metadata(root)
        .ok()
        .and_then(|meta| device_id(&meta));
    let mut attempted = 0;
    while let Some(unit) = remaining.pop_front() {
        if let Some(io) = io {
            io.metadata();
        }
        let meta = match fs::symlink_metadata(&unit) {
            Ok(meta) => meta,
            Err(error) => {
                if unit == root || error.kind() != ErrorKind::NotFound {
                    failures.push((unit, notify::Error::io(error)));
                }
                continue;
            }
        };
        if !meta.is_dir()
            || meta.file_type().is_symlink()
            || device_id(&meta) != root_device
            || excluded(&unit, root, excludes)
        {
            continue;
        }
        if attempted == page_size {
            thread::yield_now();
            attempted = 0;
        }
        attempted += 1;
        match visit(&unit, &meta) {
            Ok(false) => continue,
            Ok(true) => (),
            Err(error) if watch_path_not_found(&error) => continue,
            Err(error) => failures.push((unit.clone(), error)),
        }
        // A pre-watch stat is enough for pruning, but cannot validate the
        // directory listing: a child could have appeared before watch().
        let meta = if let Some(startup) = startup.as_mut() {
            if let Some(io) = io {
                io.metadata();
            }
            match fs::symlink_metadata(&unit) {
                Ok(meta) if meta.is_dir() && device_id(&meta) == root_device => {
                    startup.observe(&meta);
                    meta
                }
                Ok(_) => {
                    startup.dirty = true;
                    continue;
                }
                Err(error) => {
                    startup.dirty = true;
                    if unit == root || error.kind() != ErrorKind::NotFound {
                        failures.push((unit, notify::Error::io(error)));
                    }
                    continue;
                }
            }
        } else {
            meta
        };
        let cached = startup
            .as_mut()
            .and_then(|startup| startup.previous.unchanged(&unit, &meta));
        let entries = cached.map_or_else(
            || {
                let listing = match fs::read_dir(&unit) {
                    Ok(entries) => entries,
                    Err(error) => {
                        if unit == root || error.kind() != ErrorKind::NotFound {
                            failures.push((unit.clone(), notify::Error::io(error)));
                        }
                        return None;
                    }
                };
                let mut entries = watch_cache::DirectoryEntries::default();
                let mut complete = true;
                for entry in listing {
                    if let Some(io) = io {
                        io.metadata();
                    }
                    match entry.and_then(|e| Ok((e.file_type()?, e.path()))) {
                        Ok((kind, path)) if kind.is_dir() => entries.children.push(path),
                        Ok((kind, path)) if kind.is_file() && startup.is_some() => {
                            entries.files.push(path);
                        }
                        Ok(_) => (),
                        Err(error) => {
                            complete = false;
                            if error.kind() != ErrorKind::NotFound {
                                failures.push((unit.clone(), notify::Error::io(error)));
                            }
                        }
                    }
                }
                Some((entries, complete))
            },
            |entries| Some((entries, true)),
        );
        if let Some((entries, complete)) = entries {
            remaining.extend(entries.children.iter().cloned());
            if let Some(startup) = startup.as_mut() {
                startup.audit_files(&entries.files, root, excludes, io);
                if complete {
                    startup.discovered.record(unit, &meta, entries);
                } else {
                    startup.dirty = true;
                }
            }
        }
    }
    failures
}

mod background_io;
mod backlog_sample;
#[cfg(target_os = "linux")]
mod deleted_paths;
mod document_count;
mod event_queue;
mod handover;
mod provenance;
mod ranked_plan;
pub(crate) mod recent;
mod rename;
mod scan_journal;
mod search_read_budget;
mod startup_window;
#[cfg(target_os = "linux")]
mod watch_budget;
mod watch_cache;

use background_io::BackgroundIo;

#[derive(Default, Debug, Clone)]
struct PendingIndexEvent {
    source: Option<PathBuf>,
    count: u64,
    new_subtree: bool,
    renamed: bool,
}

type HotBatches = BTreeMap<PathBuf, (Instant, BTreeSet<PathBuf>)>;
struct EventSchedule<'a> {
    batches: &'a mut HotBatches,
    started: Instant,
    immediate: &'a BTreeSet<PathBuf>,
    jobs: &'a BTreeMap<PathBuf, event_queue::Job>,
}

fn next_hot_deadline(batches: &HotBatches) -> Option<Instant> {
    batches.values().map(|(deadline, _)| *deadline).min()
}

fn schedule_paths(
    mut batches: HotBatches,
    changes: impl IntoIterator<Item = (PathBuf, PathBuf, u64)>,
    started: Instant,
    now: Instant,
) -> (HotBatches, BTreeSet<PathBuf>) {
    let mut ready = BTreeSet::new();
    for (path, bucket, delay_ms) in changes {
        if delay_ms > 2_000 {
            // A later edit must not push out the first edit's deadline.
            let deadline = started
                .checked_add(Duration::from_millis(delay_ms))
                .unwrap_or(now);
            batches
                .entry(bucket)
                .or_insert_with(|| (deadline, BTreeSet::new()))
                .1
                .insert(path);
        } else {
            if let Some((_, queued)) = batches.get_mut(&bucket) {
                queued.remove(&path);
            }
            ready.insert(path);
        }
    }
    batches.retain(|_, (deadline, queued)| {
        if *deadline <= now {
            ready.append(queued);
        }
        !queued.is_empty()
    });
    (batches, ready)
}

fn needs_subtree_scan(target: bool, is_dir: Option<bool>) -> bool {
    // A racing or inaccessible target still needs a durable recovery request.
    target && is_dir != Some(false)
}

fn new_subtree_event(kind: EventKind) -> bool {
    matches!(
        kind,
        EventKind::Create(CreateKind::Folder | CreateKind::Any)
            | EventKind::Modify(ModifyKind::Name(
                RenameMode::To | RenameMode::Both | RenameMode::Any
            ))
    )
}

#[derive(Clone, Debug)]
struct IndexedDocument {
    stamp: Option<String>,
    path: PathBuf,
    body: String,
    size: u64,
    mtime_ns: u128,
}

#[derive(Clone, Debug)]
pub struct IndexTextHit {
    pub path: PathBuf,
    pub line_number: usize,
    pub text: String,
    pub context: Vec<(usize, String)>,
}

#[derive(Debug)]
pub struct IndexedSearch {
    pub hits: Vec<IndexTextHit>,
    pub truncated: bool,
    /// Why the index was not read to the end.
    pub problem: Option<String>,
}

/// The largest indexed text one search reads.
const BODY_BUDGET: usize = if cfg!(test) { 1 << 20 } else { 64 << 20 };

/// Shared bodies: one FTS row per content hash, referenced by path through
/// grepmesh_path_bodies. Legacy rows (grepmesh_document_rows) stay as they are.
fn path_body_hash(connection: &Connection, path: &str) -> Result<Option<String>, String> {
    connection
        .query_row(
            "SELECT content_hash FROM grepmesh_path_bodies WHERE path=?1",
            params![path],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| error.to_string())
}

fn body_ref_row(connection: &Connection, hash: &str) -> Result<Option<BodyRef>, String> {
    connection
        .query_row(
            "SELECT fts_rowid, refs FROM grepmesh_body_refs WHERE content_hash=?1",
            params![hash],
            |row| {
                Ok(BodyRef {
                    fts_rowid: row.get(0)?,
                    refs: row.get(1)?,
                })
            },
        )
        .optional()
        .map_err(|error| error.to_string())
}

fn fts_row_holds(connection: &Connection, rowid: i64, body: &str) -> Result<bool, String> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM grepmesh_documents WHERE rowid=?1 AND body=?2)",
            params![rowid, body],
            |row| row.get(0),
        )
        .map_err(|error| error.to_string())
}

fn fts_path_of(connection: &Connection, rowid: i64) -> Result<Option<String>, String> {
    connection
        .query_row(
            "SELECT path FROM grepmesh_documents WHERE rowid=?1",
            params![rowid],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| error.to_string())
}

fn first_path_for_hash(connection: &Connection, hash: &str) -> Result<Option<String>, String> {
    connection
        .query_row(
            "SELECT path FROM grepmesh_path_bodies WHERE content_hash=?1 ORDER BY path LIMIT 1",
            params![hash],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| error.to_string())
}

/// The shared body row exists and its FTS row still holds exactly \`body\`.
fn shared_body_intact(connection: &Connection, hash: &str, body: &str) -> Result<bool, String> {
    match body_ref_row(connection, hash)? {
        Some(known) => fts_row_holds(connection, known.fts_rowid, body),
        None => Ok(false),
    }
}

/// The shared body row exists and its FTS row is still present, whatever its text.
fn shared_body_present(connection: &Connection, hash: &str) -> Result<bool, String> {
    match body_ref_row(connection, hash)? {
        Some(known) => connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM grepmesh_documents WHERE rowid=?1)",
                params![known.fts_rowid],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string()),
        None => Ok(false),
    }
}

/// Attaches this path to the shared body for \`body\`, inserting the body once.
/// Returns false when the stored reference is stale; the caller then writes
/// the legacy way (a duplicate is preferable to a lost body).
fn write_shared_body(connection: &Connection, path: &str, body: &str) -> Result<bool, String> {
    let hash = body_content_hash(body);
    let existing = body_ref_row(connection, &hash)?;
    if let Some(known) = existing {
        if !fts_row_holds(connection, known.fts_rowid, body)? {
            return Ok(false);
        }
    }
    match plan_body_write(existing, None, &hash).action {
        BodyAction::InsertBody => {
            connection
                .execute(
                    "INSERT INTO grepmesh_documents(path, body) VALUES (?1, ?2)",
                    params![path, body],
                )
                .map_err(|error| error.to_string())?;
            let fts_rowid = connection.last_insert_rowid();
            connection
                .execute(
                    "INSERT INTO grepmesh_body_refs(content_hash, fts_rowid, refs) VALUES (?1, ?2, 1)",
                    params![hash, fts_rowid],
                )
                .map_err(|error| error.to_string())?;
        }
        BodyAction::ReuseBody { .. } => {
            connection
                .execute(
                    "UPDATE grepmesh_body_refs SET refs=refs+1 WHERE content_hash=?1",
                    params![hash],
                )
                .map_err(|error| error.to_string())?;
        }
        BodyAction::Keep => return Ok(false),
    }
    connection
        .execute(
            "INSERT INTO grepmesh_path_bodies(path, content_hash) VALUES (?1, ?2) \
             ON CONFLICT(path) DO UPDATE SET content_hash=excluded.content_hash",
            params![path, hash],
        )
        .map_err(|error| error.to_string())?;
    Ok(true)
}

/// Drops this path's reference to its shared body. The body goes with its last
/// reference; otherwise a remaining path takes over the body's search path.
/// Drops this path's claim on a shared body; true when it had one. Such a path
/// has no FTS row of its own, so callers have nothing more to look for.
fn release_shared_path(connection: &Connection, path: &str) -> Result<bool, String> {
    let Some(hash) = path_body_hash(connection, path)? else {
        return Ok(false);
    };
    connection
        .execute(
            "DELETE FROM grepmesh_path_bodies WHERE path=?1",
            params![path],
        )
        .map_err(|error| error.to_string())?;
    connection
        .execute(
            "UPDATE grepmesh_body_refs SET refs=refs-1 WHERE content_hash=?1",
            params![hash],
        )
        .map_err(|error| error.to_string())?;
    let Some(body) = body_ref_row(connection, &hash)? else {
        return Ok(true);
    };
    match plan_body_release(body.refs) {
        BodyRelease::DeleteBody => {
            connection
                .execute(
                    "DELETE FROM grepmesh_documents WHERE rowid=?1",
                    params![body.fts_rowid],
                )
                .map_err(|error| error.to_string())?;
            connection
                .execute(
                    "DELETE FROM grepmesh_body_refs WHERE content_hash=?1",
                    params![hash],
                )
                .map_err(|error| error.to_string())?;
        }
        BodyRelease::Keep => {
            if let Some(current) = fts_path_of(connection, body.fts_rowid)? {
                let remaining = first_path_for_hash(connection, &hash)?;
                if let Some(next) = next_representative(&current, path, remaining.as_deref()) {
                    connection
                        .execute(
                            "UPDATE grepmesh_documents SET path=?1 WHERE rowid=?2",
                            params![next, body.fts_rowid],
                        )
                        .map_err(|error| error.to_string())?;
                }
            }
        }
    }
    Ok(true)
}

fn upsert_shared_fingerprint(
    connection: &Connection,
    path: &str,
    size: u64,
    mtime_ns: impl std::fmt::Display,
    content_hash: &str,
) -> Result<(), String> {
    connection
        .execute(
            "INSERT INTO grepmesh_extraction_cache(path,size,mtime_ns,body,content_hash) VALUES (?1,?2,?3,'',?4) \
             ON CONFLICT(path) DO UPDATE SET size=excluded.size,mtime_ns=excluded.mtime_ns,body='',content_hash=excluded.content_hash",
            params![path, size as i64, mtime_ns.to_string(), content_hash],
        )
        .map(|_| ())
        .map_err(|error| error.to_string())
}

fn clear_ocr_state(
    connection: &Connection,
    path: &str,
    size: u64,
    mtime_ns: impl std::fmt::Display,
) -> Result<(), String> {
    let mtime = mtime_ns.to_string();
    connection
        .execute(
            "DELETE FROM grepmesh_pending_ocr WHERE path=?1",
            params![path],
        )
        .map_err(|error| error.to_string())?;
    connection
        .execute(
            "DELETE FROM grepmesh_ocr_attempts WHERE path=?1 AND size=?2 AND mtime_ns=?3",
            params![path, size as i64, mtime],
        )
        .map_err(|error| error.to_string())?;
    connection
        .execute(
            "DELETE FROM grepmesh_ocr_empty_results WHERE path=?1 AND size=?2 AND mtime_ns=?3",
            params![path, size as i64, mtime],
        )
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// Pure decision for the v4 trigger upgrade. A database that already ran the v3
/// upgrade has a reconciled row map; v4 must not rebuild it, or every legacy
/// index is rewritten on open.
fn trigger_upgrade_reconciles_rows(v3_upgraded: bool) -> bool {
    !v3_upgraded
}

fn mark_document_rows_ready(connection: &Connection) -> Result<(), String> {
    connection
        .execute(
            "INSERT INTO grepmesh_metadata(key, value) VALUES ('document_rows_v1', '1') \
             ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE value IS NOT excluded.value",
            [],
        )
        .map(|_| ())
        .map_err(|error| error.to_string())
}

/// Stream one postings cursor. Each FTS row belongs either to the legacy
/// row map or to the shared-body map; neither join walks the paths for a
/// missing term, and the shared map no longer needs a second postings scan.
const INDEXED_BODY_QUESTION: &str = "SELECT f.rowid,COALESCE(d.path,p.path)
     FROM grepmesh_documents AS f
     LEFT JOIN grepmesh_document_rows AS d
       ON d.fts_rowid=f.rowid AND (d.path=?2 OR (d.path>=?3 AND d.path<?4))
     LEFT JOIN grepmesh_body_refs AS b ON b.fts_rowid=f.rowid
     LEFT JOIN grepmesh_path_bodies AS p
       ON p.content_hash=b.content_hash AND (p.path=?2 OR (p.path>=?3 AND p.path<?4))
     WHERE f.body MATCH ?1 AND (d.path IS NOT NULL OR p.path IS NOT NULL)";

/// This internal-content FTS5 table stores `(id, c0=path, c1=body)` in its
/// content table. On a regular SQLite column, octet_length can get the byte
/// length from the record header without fetching overflow pages. Through
/// the virtual column accessor, even a rejected body is read in full.
const INDEXED_BODY_WITHIN_LIMIT: &str =
    "SELECT c1 FROM grepmesh_documents_content WHERE id=?1 AND octet_length(c1)<=?2";

/// Filename misses read only the covering path indexes. The scalar lookups
/// in SELECT run only for names that survive the substring filter.
const INDEXED_PATH_QUESTION: &str = "SELECT
       (SELECT d.fts_rowid FROM grepmesh_document_rows AS d WHERE d.path=n.path),n.path
     FROM grepmesh_document_rows AS n
     WHERE (n.path=?2 OR (n.path>=?3 AND n.path<?4)) AND n.path LIKE ?1 ESCAPE '\\'
     UNION ALL SELECT
       (SELECT b.fts_rowid FROM grepmesh_path_bodies AS p
        JOIN grepmesh_body_refs AS b ON b.content_hash=p.content_hash WHERE p.path=n.path),n.path
     FROM grepmesh_path_bodies AS n
     WHERE (n.path=?2 OR (n.path>=?3 AND n.path<?4)) AND n.path LIKE ?1 ESCAPE '\\'";

fn indexed_root_has_documents(connection: &Connection, root: &Path) -> Result<bool, String> {
    let root_text = root.to_string_lossy();
    let separator = std::path::MAIN_SEPARATOR;
    let stem = root_text.trim_end_matches(separator);
    let prefix = format!("{stem}{separator}");
    let upper = format!("{stem}{}", char::from_u32(separator as u32 + 1).unwrap());
    connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM grepmesh_document_paths WHERE path=?1 OR (path>=?2 AND path<?3))",
        params![root_text.as_ref(), prefix, upper],
        |row| row.get(0),
    ).map_err(|error| error.to_string())
}

struct RebuildState<'a> {
    snapshot: &'a Arc<RwLock<IndexSnapshot>>,
    candidates: &'a Arc<RwLock<BTreeMap<String, BTreeSet<PathBuf>>>>,
    ready_roots: &'a Arc<RwLock<BTreeSet<PathBuf>>>,
    persistent: Option<&'a PersistentIndex>,
    /// Rows already serve search, so the pass only checks and never rebuilds.
    serving_existing: bool,
    background_io: Option<&'a BackgroundIo>,
}

struct ScanContext<'a> {
    dispatch_mesh: bool,
    root: &'a Path,
    root_device: Option<u64>,
    excludes: &'a GlobSet,
    max_file_bytes: u64,
    build_candidates: bool,
    stt: Option<&'a SttEngine>,
    ocr: Option<&'a OcrEngine>,
    persistent: Option<&'a PersistentIndex>,
    persistent_reader: Option<&'a Connection>,
    background_io: Option<&'a BackgroundIo>,
    metadata_only: Option<&'a GlobSet>,
}

#[cfg(unix)]
fn device_id(metadata: &fs::Metadata) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    Some(metadata.dev())
}

#[cfg(not(unix))]
fn device_id(_: &fs::Metadata) -> Option<u64> {
    None
}

#[derive(Clone, Debug)]
pub struct PersistentIndex {
    readers: Arc<Mutex<Vec<Connection>>>,
    recent: Arc<Mutex<VecDeque<PathBuf>>>,
    writer: Arc<Mutex<()>>,
    path: PathBuf,
    schema_initialized: Arc<Mutex<bool>>,
    source_policy: Option<Arc<SourcePolicy>>,
    archived_versions: Arc<AtomicBool>,
    background_io: Option<Arc<BackgroundIo>>,
}

struct ReadSnapshot {
    started: Instant,
    pool: Arc<Mutex<Vec<Connection>>>,
    connection: Option<Connection>,
}

impl std::ops::Deref for ReadSnapshot {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.connection.as_ref().unwrap()
    }
}

impl Drop for ReadSnapshot {
    fn drop(&mut self) {
        let c = self.connection.take().unwrap();
        if self.started.elapsed() >= Duration::from_secs(5) {
            tracing::warn!(elapsed_ms=self.started.elapsed().as_millis() as u64,thread=?thread::current().id(),"long SQLite read snapshot released");
        }
        c.progress_handler(0, None::<fn() -> bool>);
        if c.execute_batch("ROLLBACK").is_ok() {
            if let Ok(mut idle) = self.pool.lock() {
                if idle.len() < 4 {
                    idle.push(c);
                }
            }
        }
    }
}

/// A completed exact search and the SQLite snapshot that actually answered it.
pub(crate) struct LiveIndexCoverage {
    snapshot: ReadSnapshot,
    candidates: BTreeSet<i64>,
    excluded: GlobSet,
}

const LIVE_CANDIDATES: usize = 20_000;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RankedIndexVisit {
    Complete,
    Limited { incomplete: bool },
    Incomplete,
}

impl LiveIndexCoverage {
    pub(crate) fn set_deadline(&self, deadline: Instant) {
        self.snapshot
            .progress_handler(256, Some(move || Instant::now() >= deadline));
    }

    pub(crate) fn proves_no_match(
        &self,
        root: &Path,
        path: &Path,
        metadata: &fs::Metadata,
    ) -> bool {
        if excluded(path, root, &self.excluded) || !can_use_raw_index_text(path) {
            return false;
        }
        let Some(path) = path.to_str() else {
            return false;
        };
        let row: rusqlite::Result<Option<i64>> = (|| {
            self.snapshot
                .prepare_cached(
                    "SELECT COALESCE(
                    (SELECT fts_rowid FROM grepmesh_document_rows WHERE path=v.path),
                    (SELECT b.fts_rowid FROM grepmesh_path_bodies p
                     JOIN grepmesh_body_refs b ON b.content_hash=p.content_hash WHERE p.path=v.path)
                 ) FROM grepmesh_file_versions v
                   WHERE v.path=?1 AND v.stamp=?2 AND v.body_stamp=?2",
                )?
                .query_row(params![path, scan_journal::fingerprint(metadata)], |r| {
                    r.get(0)
                })
                .optional()
                .map(Option::flatten)
        })();
        row.ok()
            .flatten()
            .is_some_and(|id| !self.candidates.contains(&id))
    }
}

/// For these common plain-text suffixes ingestion stores the UTF-8 bytes
/// unchanged. Never use extracted text as proof about the underlying bytes.
fn can_use_raw_index_text(path: &Path) -> bool {
    anydoc::Format::from_path(path).is_none()
        && path
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| {
                matches!(
                    ext,
                    "txt"
                        | "md"
                        | "rs"
                        | "py"
                        | "go"
                        | "c"
                        | "h"
                        | "cpp"
                        | "hpp"
                        | "js"
                        | "ts"
                        | "jsx"
                        | "tsx"
                        | "css"
                        | "html"
                        | "sh"
                        | "json"
                        | "jsonl"
                        | "yaml"
                        | "yml"
                        | "toml"
                        | "ini"
                        | "conf"
                        | "log"
                        | "sql"
                )
            })
}

#[cfg(test)]
#[test]
fn delta_search_does_not_trust_extracted_formats() {
    for (name, raw) in [
        ("plain.txt", true),
        ("readme.md", true),
        ("paper.pdf", false),
        ("image.png", false),
        ("no-extension", false),
    ] {
        assert_eq!(can_use_raw_index_text(Path::new(name)), raw, "{name}");
    }
}

#[derive(Debug)]
struct SourcePolicy {
    files: BTreeSet<PathBuf>,
    directories: BTreeSet<PathBuf>,
}

impl SourcePolicy {
    fn load(path: &Path, roots: &BTreeMap<String, Vec<PathBuf>>) -> Result<Self, String> {
        #[derive(Deserialize)]
        struct Manifest {
            version: u8,
            files: Vec<PathBuf>,
        }
        let canonical_path = fs::canonicalize(path).map_err(|_| "source manifest unavailable")?;
        if !path.is_absolute() || canonical_path != path || !path.is_file() {
            return Err("source manifest must be an absolute regular non-symlink path".into());
        }
        let file = fs::File::open(path).map_err(|_| "cannot open source manifest")?;
        let mut bytes = Vec::new();
        std::io::Read::take(file, 16 * 1024 * 1024 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "cannot read source manifest")?;
        if bytes.len() > 16 * 1024 * 1024 {
            return Err("source manifest exceeds 16MiB".into());
        }
        let manifest: Manifest =
            serde_json::from_slice(&bytes).map_err(|_| "invalid source manifest JSON")?;
        if manifest.version != 1 || manifest.files.len() > 100_000 {
            return Err("invalid source manifest version or file count".into());
        }
        let roots = roots.values().flatten().cloned().collect::<BTreeSet<_>>();
        for root in &roots {
            if !root.is_absolute() || fs::canonicalize(root).ok().as_ref() != Some(root) {
                return Err("source-only roots must be absolute without symlink traversal".into());
            }
        }
        let mut files = BTreeSet::new();
        let mut directories = BTreeSet::new();
        for file in manifest.files {
            if !file.is_absolute()
                || file
                    .components()
                    .any(|part| matches!(part, std::path::Component::ParentDir))
                || !file.is_file()
                || fs::canonicalize(&file).ok().as_ref() != Some(&file)
            {
                return Err("source manifest contains missing/non-regular/symlink paths".into());
            }
            let Some(root) = roots
                .iter()
                .filter(|root| file.starts_with(root) && &file != *root)
                .max_by_key(|root| root.components().count())
            else {
                return Err("source manifest file is outside configured roots".into());
            };
            for parent in file
                .ancestors()
                .skip(1)
                .take_while(|parent| parent.starts_with(root))
            {
                directories.insert(parent.to_path_buf());
            }
            files.insert(file);
        }
        Ok(Self { files, directories })
    }

    fn allows_file(&self, path: &Path) -> bool {
        self.files.contains(path)
            && fs::canonicalize(path).ok().as_deref() == Some(path)
            && fs::symlink_metadata(path)
                .is_ok_and(|meta| meta.is_file() && !meta.file_type().is_symlink())
    }

    fn allows_unit(&self, path: &Path) -> bool {
        (self.directories.contains(path) && fs::canonicalize(path).ok().as_deref() == Some(path))
            || self.allows_file(path)
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct CacheBodyCompactionBatch {
    pub scanned_rows: usize,
    pub cleared_rows: usize,
    pub cleared_body_bytes: u64,
    pub preserved_mismatches: usize,
    pub preserved_oversized: usize,
    pub complete: bool,
}

impl PersistentIndex {
    fn write_lease(&self) -> Result<std::sync::MutexGuard<'_, ()>, String> {
        self.writer
            .lock()
            .map_err(|_| "index writer lock poisoned".into())
    }

    fn enable_persistent_wal(connection: &Connection) -> Result<(), String> {
        let mut enabled = 1i32;
        // SAFETY: the connection owns a live sqlite3 handle for this call;
        // main is NUL-terminated and enabled is a valid mutable integer pointer.
        let result = unsafe {
            ffi::sqlite3_file_control(
                connection.handle(),
                c"main".as_ptr(),
                ffi::SQLITE_FCNTL_PERSIST_WAL,
                (&mut enabled as *mut i32).cast(),
            )
        };
        if result == ffi::SQLITE_OK {
            Ok(())
        } else {
            Err(format!(
                "SQLite persistent WAL file-control failed with code {result}"
            ))
        }
    }

    fn source_allows_file(&self, path: &Path) -> bool {
        self.source_policy
            .as_ref()
            .is_none_or(|policy| policy.allows_file(path))
    }

    fn source_allows_unit(&self, path: &Path) -> bool {
        self.source_policy
            .as_ref()
            .is_none_or(|policy| policy.allows_unit(path))
    }

    pub fn open(path: PathBuf) -> Result<Self, String> {
        let (store, _wal) = Self::open_for_service(path)?;
        store.backfill_cache_from_fts()?;
        Ok(store)
    }

    fn schedule_fts_merges(c: &Connection) -> rusqlite::Result<()> {
        c.execute(
            "INSERT INTO grepmesh_documents(grepmesh_documents,rank)
                   SELECT 'automerge',0 WHERE NOT EXISTS
                   (SELECT 1 FROM grepmesh_documents_config WHERE k='automerge' AND v=0)",
            [],
        )?;
        // Leave headroom for bursts between bounded merges, retaining a finite safety limit.
        c.execute(
            "INSERT INTO grepmesh_documents(grepmesh_documents,rank)
             SELECT 'crisismerge',64 WHERE NOT EXISTS
             (SELECT 1 FROM grepmesh_documents_config WHERE k='crisismerge' AND v=64)",
            [],
        )?;
        Ok(())
    }

    fn merge_step(c: &Connection) -> rusqlite::Result<bool> {
        let before = c.total_changes();
        c.execute(
            "INSERT INTO grepmesh_documents(grepmesh_documents,rank) VALUES('merge',8)",
            [],
        )?;
        Ok(c.total_changes() - before > 1)
    }

    fn checkpoint(c: &Connection, bytes: u64, threshold: u64) -> rusqlite::Result<(i64, i64)> {
        let (log, done): (i64, i64) = c.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
            Ok((row.get(1)?, row.get(2)?))
        })?;
        if bytes >= threshold && log >= 0 && log == done {
            // Dedicated maintenance handle: never wait for a reader or another writer.
            c.busy_timeout(Duration::ZERO)?;
            let result = c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                r.get::<_, i64>(0)
            });
            c.busy_timeout(Duration::from_secs(10))?;
            result?;
        }
        Ok((log, done))
    }

    fn start_fts_maintenance(&self, mut c: Connection, scope: Option<provenance::Scope>) {
        let writer = Arc::downgrade(&self.writer);
        let path = self.path.clone();
        let background_io = self.background_io.clone();
        thread::spawn(move || {
            let mut delay = Duration::from_secs(1);
            let mut checkpoint = Instant::now();
            let mut backfill = scope.map(provenance::Backfill::new);
            let mut last_backfill = Instant::now();
            loop {
                thread::sleep(delay);
                if writer.strong_count() == 0 {
                    break;
                }
                let paused = background_io.as_ref().is_some_and(|io| io.paused());
                let mut wal = path.as_os_str().to_owned();
                wal.push("-wal");
                let bytes = fs::metadata(wal).map_or(0, |m| m.len());
                // Only an oversized WAL may checkpoint through the I/O pause;
                // otherwise defer maintenance along with the background walk.
                if checkpoint_due(checkpoint.elapsed(), bytes, paused, WAL_LIMIT_BYTES) {
                    match Self::checkpoint(&c, bytes, WAL_LIMIT_BYTES) {
                        Ok((log, done)) if log - done >= 16384 => {
                            tracing::warn!(
                                log,
                                done,
                                bytes,
                                "WAL checkpoint lag; check active readers"
                            );
                            if bytes >= WAL_LIMIT_BYTES {
                                delay = Duration::from_secs(5);
                                continue;
                            }
                        }
                        Err(error) => tracing::warn!(%error, "passive WAL checkpoint failed"),
                        _ => {}
                    }
                    checkpoint = Instant::now();
                }
                if paused {
                    delay = Duration::from_secs(1);
                    continue;
                }
                let Some(writer) = writer.upgrade() else {
                    break;
                };
                if crate::rebuild_guard::disk_block(&path).is_some() {
                    delay = Duration::from_secs(5);
                    continue;
                }
                if let Some(backfill) = backfill
                    .as_mut()
                    .filter(|_| last_backfill.elapsed() >= provenance::INTERVAL)
                {
                    if let Err(error) =
                        backfill.tick(&mut c, &writer, &path, background_io.as_deref())
                    {
                        tracing::warn!(%error, "raw body provenance backfill deferred");
                    }
                    last_backfill = Instant::now();
                }
                // A busy event stream can otherwise skip every maintenance turn.
                let Ok(_lease) = writer.lock() else {
                    break;
                };
                let started = Instant::now();
                delay = match Self::merge_step(&c) {
                    Ok(true) => merge_delay(started.elapsed()),
                    Ok(false) => Duration::from_secs(1),
                    Err(error) => {
                        tracing::warn!(%error, "incremental FTS merge failed");
                        Duration::from_secs(5)
                    }
                };
            }
        });
    }

    fn open_for_service(path: PathBuf) -> Result<(Self, Connection), String> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|error| format!("{}: {error}", parent.display()))?;
        }
        let store = Self {
            path,
            schema_initialized: Arc::new(Mutex::new(false)),
            readers: Arc::default(),
            recent: Arc::default(),
            writer: Arc::default(),
            source_policy: None,
            archived_versions: Arc::default(),
            background_io: None,
        };
        // Keep one idle handle (no transaction) so SQLite doesn't rebuild
        // the WAL index on each last-close/reopen between requests.
        let wal = store.connection()?;
        store.archived_versions.store(
            handover::any_archived(&wal).map_err(|e| e.to_string())?,
            Ordering::Relaxed,
        );
        store.migrate_cache_update_trigger()?;
        store.migrate_document_rows()?;
        Ok((store, wal))
    }

    /// Open the existing database for one bounded body-deduplication batch.
    /// This avoids the startup row-map reconciliation performed by `open`.
    pub fn open_for_body_compaction(path: PathBuf) -> Result<Self, String> {
        if !path.is_file() {
            return Err("body compaction requires an existing SQLite index file".into());
        }
        let store = Self {
            path,
            schema_initialized: Arc::new(Mutex::new(false)),
            readers: Arc::default(),
            recent: Arc::default(),
            writer: Arc::default(),
            source_policy: None,
            archived_versions: Arc::default(),
            background_io: None,
        };
        // Maintenance must coexist with the live index writer. The normal
        // connection helper re-runs schema DDL and PRAGMA journal_mode=WAL,
        // which can contend for a schema lock even though this command only
        // needs the already-migrated index. Open without DDL and wait briefly
        // for the single SQLite writer instead.
        let connection = store.compaction_connection()?;
        let journal_mode: String = connection
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .map_err(|error| error.to_string())?;
        if !journal_mode.eq_ignore_ascii_case("wal") {
            return Err("body compaction requires the live index to use WAL mode".into());
        }
        let ready: Option<String> = connection
            .query_row(
                "SELECT value FROM grepmesh_metadata WHERE key='document_rows_v1'",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        if ready.as_deref() != Some("1") {
            return Err("body compaction requires the existing keyed FTS row map".into());
        }
        let trigger_ready: Option<String> = connection
            .query_row(
                "SELECT value FROM grepmesh_metadata WHERE key='cache_update_trigger_v4'",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        if trigger_ready.as_deref() != Some("1") {
            return Err("body compaction requires the current cache update trigger".into());
        }
        Ok(store)
    }

    fn activity_guard_path(&self) -> PathBuf {
        self.path.with_extension("activity-guard.json")
    }

    fn connection(&self) -> Result<Connection, String> {
        let connection = Connection::open(&self.path).map_err(|error| error.to_string())?;
        connection
            .busy_timeout(Duration::from_secs(10))
            .map_err(|error| error.to_string())?;
        let mut schema_initialized = self
            .schema_initialized
            .lock()
            .map_err(|_| "SQLite schema initialization lock poisoned".to_string())?;
        if !*schema_initialized {
            connection
                .execute_batch(
                "PRAGMA journal_mode=WAL;\
                 CREATE VIRTUAL TABLE IF NOT EXISTS grepmesh_documents \
                 USING fts5(path UNINDEXED, body, tokenize='trigram');                 CREATE TABLE IF NOT EXISTS grepmesh_extraction_cache (                   path TEXT PRIMARY KEY,                   size INTEGER NOT NULL,                   mtime_ns TEXT NOT NULL,                   body TEXT NOT NULL                 );                 CREATE TABLE IF NOT EXISTS grepmesh_metadata (                   key TEXT PRIMARY KEY,                   value TEXT NOT NULL                 );",
                )
                .map_err(|error| error.to_string())?;
            connection
                .execute_batch(
                    "CREATE TABLE IF NOT EXISTS grepmesh_file_versions(path TEXT PRIMARY KEY,stamp TEXT NOT NULL);\
                     CREATE TRIGGER IF NOT EXISTS grepmesh_version_delete AFTER DELETE ON grepmesh_extraction_cache BEGIN DELETE FROM grepmesh_file_versions WHERE path=OLD.path; END;\
                     CREATE TABLE IF NOT EXISTS grepmesh_pending_ocr (path TEXT PRIMARY KEY);\
                 CREATE TABLE IF NOT EXISTS grepmesh_ocr_holds (path TEXT PRIMARY KEY, task_id TEXT NOT NULL);\
                 CREATE TABLE IF NOT EXISTS grepmesh_ocr_results (path TEXT PRIMARY KEY, task_id TEXT NOT NULL, body TEXT NOT NULL);\
                 CREATE TRIGGER IF NOT EXISTS grepmesh_release_ocr_result AFTER DELETE ON grepmesh_pending_ocr BEGIN \
                   DELETE FROM grepmesh_ocr_results WHERE path=OLD.path; END;\
                 CREATE TRIGGER IF NOT EXISTS grepmesh_release_ocr_hold AFTER DELETE ON grepmesh_pending_ocr BEGIN \
                   DELETE FROM grepmesh_ocr_holds WHERE path=OLD.path; END;\
                 CREATE TABLE IF NOT EXISTS grepmesh_ocr_attempts (\
                   path TEXT PRIMARY KEY, size INTEGER NOT NULL, mtime_ns TEXT NOT NULL,\
                   failures INTEGER NOT NULL CHECK(failures BETWEEN 0 AND 4)\
                 );\
                 CREATE TABLE IF NOT EXISTS grepmesh_ocr_empty_results (\
                   path TEXT PRIMARY KEY, size INTEGER NOT NULL, mtime_ns TEXT NOT NULL,\
                   disposition TEXT NOT NULL CHECK(disposition IN ('empty_output','empty_input'))\
                 );\
                 CREATE TABLE IF NOT EXISTS grepmesh_document_rows (\
                   path TEXT PRIMARY KEY,\
                   fts_rowid INTEGER NOT NULL UNIQUE\
                 );\
                 CREATE TABLE IF NOT EXISTS grepmesh_body_refs (\
                   content_hash TEXT PRIMARY KEY,\
                   fts_rowid INTEGER NOT NULL,\
                   refs INTEGER NOT NULL\
                 );\
                 CREATE TABLE IF NOT EXISTS grepmesh_path_bodies (\
                   path TEXT PRIMARY KEY,\
                   content_hash TEXT NOT NULL\
                 );\
                 CREATE INDEX IF NOT EXISTS grepmesh_path_bodies_content_hash \
                 ON grepmesh_path_bodies(content_hash);\
                 CREATE INDEX IF NOT EXISTS grepmesh_body_refs_fts_rowid ON grepmesh_body_refs(fts_rowid);\
                 CREATE VIEW IF NOT EXISTS grepmesh_document_paths AS SELECT path, fts_rowid FROM grepmesh_document_rows UNION ALL SELECT pb.path, br.fts_rowid FROM grepmesh_path_bodies AS pb JOIN grepmesh_body_refs AS br ON br.content_hash=pb.content_hash;\
                 CREATE TRIGGER IF NOT EXISTS grepmesh_cache_rows_after_insert \
                 AFTER INSERT ON grepmesh_extraction_cache BEGIN \
                   DELETE FROM grepmesh_document_rows WHERE path=NEW.path; \
                   DELETE FROM grepmesh_metadata WHERE key='document_rows_v1'; \
                 END;\
                 CREATE TRIGGER IF NOT EXISTS grepmesh_cache_rows_after_update \
                 AFTER UPDATE ON grepmesh_extraction_cache BEGIN \
                   DELETE FROM grepmesh_document_rows \
                   WHERE path=OLD.path OR path=NEW.path; \
                   DELETE FROM grepmesh_metadata WHERE key='document_rows_v1'; \
                 END;\
                 CREATE TRIGGER IF NOT EXISTS grepmesh_cache_rows_after_delete \
                 AFTER DELETE ON grepmesh_extraction_cache BEGIN \
                   DELETE FROM grepmesh_metadata WHERE key='document_rows_v1'; \
                 END;",
                )
                .map_err(|error| error.to_string())?;
            document_count::schema(&connection).map_err(|error| error.to_string())?;
            handover::schema(&connection).map_err(|error| error.to_string())?;
            ensure_content_hash_column(&connection)?;
            scan_journal::ensure_body_stamp(&connection)?;
            *schema_initialized = true;
        }
        Self::configure_writer_wal(&connection)?;
        Ok(connection)
    }

    fn configure_writer_wal(connection: &Connection) -> Result<(), String> {
        Self::enable_persistent_wal(connection)?;
        // SQLite applies this per connection when it can safely recycle the WAL.
        // Keep a finite fallback for standalone writers and stalled maintenance.
        let page_size: u64 = connection
            .pragma_query_value(None, "page_size", |r| r.get(0))
            .map_err(|e| e.to_string())?;
        connection
            .execute_batch(&format!(
                "PRAGMA journal_size_limit=67108864; PRAGMA wal_autocheckpoint={};",
                512_000_000 / page_size
            ))
            .map_err(|error| error.to_string())
    }

    fn compaction_connection(&self) -> Result<Connection, String> {
        let connection = Connection::open(&self.path).map_err(|error| error.to_string())?;
        connection
            .busy_timeout(Duration::from_secs(10))
            .map_err(|error| error.to_string())?;
        Self::configure_writer_wal(&connection)?;
        Ok(connection)
    }

    fn migrate_cache_update_trigger(&self) -> Result<(), String> {
        let mut connection = self.connection()?;
        let migrated: Option<String> = connection
            .query_row(
                "SELECT value FROM grepmesh_metadata WHERE key='cache_update_trigger_v4'",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        if migrated.as_deref() == Some("1") {
            return Ok(());
        }
        let v3_upgraded: bool = connection
            .query_row(
                "SELECT count(*)=1 FROM grepmesh_metadata WHERE key='cache_update_trigger_v3' AND value='1'",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        transaction
            .execute_batch(
                "DROP TRIGGER IF EXISTS grepmesh_cache_rows_after_update;\
                 CREATE TRIGGER grepmesh_cache_rows_after_update \
                 AFTER UPDATE ON grepmesh_extraction_cache \
                 WHEN OLD.path IS NOT NEW.path OR EXISTS (\
                   SELECT 1 FROM grepmesh_document_rows AS mapped \
                   WHERE mapped.path=OLD.path AND NOT EXISTS (\
                     SELECT 1 FROM grepmesh_documents \
                     WHERE rowid=mapped.fts_rowid AND path=NEW.path)) \
                   OR EXISTS (SELECT 1 FROM grepmesh_path_bodies AS pb WHERE pb.path=OLD.path AND NOT EXISTS (SELECT 1 FROM grepmesh_body_refs AS br JOIN grepmesh_documents AS d ON d.rowid=br.fts_rowid WHERE br.content_hash=pb.content_hash)) BEGIN \
                   DELETE FROM grepmesh_document_rows \
                   WHERE path=OLD.path OR path=NEW.path; \
                   DELETE FROM grepmesh_metadata WHERE key='document_rows_v1'; \
                 END;",
            )
            .map_err(|error| error.to_string())?;
        transaction
            .execute(
                "INSERT INTO grepmesh_metadata(key,value) VALUES('cache_update_trigger_v4','1') \
                 ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                [],
            )
            .map_err(|error| error.to_string())?;
        // Databases that never ran the v3 upgrade may hold stale mappings from
        // the v2 trigger: reconcile them once. Databases already past v3 keep
        // their row map, so this upgrade does not rewrite a large legacy index.
        if trigger_upgrade_reconciles_rows(v3_upgraded) {
            transaction
                .execute(
                    "DELETE FROM grepmesh_metadata WHERE key='document_rows_v1'",
                    [],
                )
                .map_err(|error| error.to_string())?;
        }
        transaction.commit().map_err(|error| error.to_string())
    }

    /// Clear a bounded batch of extraction-cache bodies only when they exactly
    /// match the authoritative FTS body. The path, fingerprint and searchable
    /// FTS record remain intact; mismatches are preserved for investigation.
    pub fn compact_duplicate_cache_bodies_batch(
        &self,
        batch_rows: usize,
    ) -> Result<CacheBodyCompactionBatch, String> {
        let batch_rows = batch_rows.clamp(1, 256) as i64;
        let _writer = self.write_lease()?;
        let mut connection = self.compaction_connection()?;
        let transaction = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|error| error.to_string())?;
        let done: Option<String> = transaction
            .query_row(
                "SELECT value FROM grepmesh_metadata WHERE key='cache_body_compaction_v1_done'",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        if done.as_deref() == Some("1") {
            return Ok(CacheBodyCompactionBatch {
                complete: true,
                ..Default::default()
            });
        }
        let cursor: String = transaction
            .query_row(
                "SELECT value FROM grepmesh_metadata WHERE key='cache_body_compaction_v1_cursor'",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        let candidates = {
            let mut statement = transaction
                .prepare(
                    "SELECT cache.path,length(CAST(cache.body AS BLOB)) \
                     FROM grepmesh_extraction_cache AS cache \
                     JOIN grepmesh_document_paths AS rows ON rows.path=cache.path \
                     WHERE cache.path>?1 AND cache.body<>'' \
                     ORDER BY cache.path LIMIT ?2",
                )
                .map_err(|error| error.to_string())?;
            let rows = statement
                .query_map(params![cursor, batch_rows], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?))
                })
                .map_err(|error| error.to_string())?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|error| error.to_string())?
        };
        let mut result = CacheBodyCompactionBatch {
            complete: candidates.len() < batch_rows as usize,
            ..Default::default()
        };
        let mut last_path = cursor;
        let mut body_bytes = 0u64;
        const MAX_BATCH_BODY_BYTES: u64 = 8 * 1024 * 1024;
        for (path, size) in &candidates {
            if *size > MAX_BATCH_BODY_BYTES {
                last_path = path.clone();
                result.scanned_rows += 1;
                result.preserved_oversized += 1;
                continue;
            }
            if body_bytes > 0 && body_bytes + *size > MAX_BATCH_BODY_BYTES {
                result.complete = false;
                break;
            }
            let (cached_body, fts_body): (String, String) = transaction
                .query_row(
                    "SELECT cache.body,documents.body \
                     FROM grepmesh_extraction_cache AS cache \
                     JOIN grepmesh_document_paths AS rows ON rows.path=cache.path \
                     JOIN grepmesh_documents AS documents ON documents.rowid=rows.fts_rowid \
                     WHERE cache.path=?1",
                    params![path],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|error| error.to_string())?;
            last_path = path.clone();
            result.scanned_rows += 1;
            body_bytes += *size;
            if cached_body != fts_body {
                result.preserved_mismatches += 1;
                continue;
            }
            transaction
                .execute(
                    "UPDATE grepmesh_extraction_cache SET body='' WHERE path=?1 AND body=?2",
                    params![path, cached_body],
                )
                .map_err(|error| error.to_string())?;
            result.cleared_rows += 1;
            result.cleared_body_bytes += *size;
        }
        if result.scanned_rows > 0 {
            transaction
                .execute(
                    "INSERT INTO grepmesh_metadata(key,value) VALUES('cache_body_compaction_v1_cursor',?1) \
                     ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    params![last_path],
                )
                .map_err(|error| error.to_string())?;
        }
        if result.complete && result.scanned_rows == candidates.len() {
            transaction
                .execute(
                    "INSERT INTO grepmesh_metadata(key,value) VALUES('cache_body_compaction_v1_done','1') \
                     ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    [],
                )
                .map_err(|error| error.to_string())?;
        }
        transaction.commit().map_err(|error| error.to_string())?;
        Ok(result)
    }

    // Invariants need an exact count from one SQLite snapshot, even while
    // the event worker commits. Status uses the paced sampler instead.
    #[cfg(test)]
    fn document_count(&self) -> Result<usize, String> {
        self.connection()?
            .query_row(
                "SELECT (SELECT count(*) FROM grepmesh_document_rows) + \
                 (SELECT count(*) FROM grepmesh_path_bodies)",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
    }

    fn sample_document_count(&self) -> Result<usize, String> {
        self.sample_document_count_with(|| {})
    }

    fn sample_document_count_with(&self, mut after_page: impl FnMut()) -> Result<usize, String> {
        #[cfg(test)]
        let _gate = DOCUMENT_COUNT_GATE
            .read()
            .map_err(|error| error.to_string())?;
        let c = self.connection()?;
        let version = document_count::revision(&c).map_err(|error| error.to_string())?;
        let mut total = 0;
        for table in ["grepmesh_document_rows", "grepmesh_path_bodies"] {
            let mut page = c
                .prepare(&format!(
                    "SELECT COALESCE(max(rowid),?1), count(*) FROM (
                        SELECT rowid FROM {table} WHERE rowid>?1 ORDER BY rowid LIMIT 128
                    )"
                ))
                .map_err(|error| error.to_string())?;
            let mut after = i64::MIN;
            loop {
                if let Some(io) = &self.background_io {
                    io.charge(64 * 1024);
                }
                let (next, count): (i64, usize) = page
                    .query_row([after], |row| Ok((row.get(0)?, row.get(1)?)))
                    .map_err(|error| error.to_string())?;
                after_page();
                // Discard changed row sets, not unrelated cursor/journal
                // commits. Each page releases its WAL read snapshot before pacing.
                if document_count::revision(&c).map_err(|error| error.to_string())? != version {
                    return Err("index changed while counting document pages".into());
                }
                total += count;
                after = next;
                if count < 128 {
                    break;
                }
            }
        }
        Ok(total)
    }

    fn request_watch_recovery(&self) -> Result<(), String> {
        let _writer = self.write_lease()?;
        event_queue::request_recovery(&self.connection()?).map_err(|e| e.to_string())
    }

    /// Latch an unfinished restart audit before touching the source tree.
    /// An existing latch means the preceding attempt did not finish.
    fn begin_startup_watch_audit(&self) -> Result<bool, String> {
        let _writer = self.write_lease()?;
        self.connection()?
            .execute(
                "INSERT OR IGNORE INTO grepmesh_metadata(key,value) VALUES('startup_watch_audit',1)",
                [],
            )
            .map(|inserted| inserted == 0)
            .map_err(|error| error.to_string())
    }

    fn finish_startup_watch_audit(&self, needs_recovery: bool) -> Result<(), String> {
        let _writer = self.write_lease()?;
        let mut connection = self.connection()?;
        let tx = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        if needs_recovery {
            event_queue::request_recovery(&tx).map_err(|error| error.to_string())?;
        }
        // Never drop the latch unless any required recovery is durable.
        tx.execute(
            "DELETE FROM grepmesh_metadata WHERE key='startup_watch_audit'",
            [],
        )
        .map_err(|error| error.to_string())?;
        tx.commit().map_err(|error| error.to_string())
    }

    fn watch_recovery(&self) -> Result<Option<i64>, String> {
        self.connection()?
            .query_row(
                "SELECT CAST(value AS INTEGER) FROM grepmesh_metadata WHERE key='watch_recovery'",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())
    }

    fn last_full_rebuild_ms(&self) -> Result<Option<u64>, String> {
        let connection = self.connection()?;
        match connection.query_row(
            "SELECT value FROM grepmesh_metadata WHERE key='last_full_rebuild_ms'",
            [],
            |row| row.get::<_, String>(0),
        ) {
            Ok(value) => value
                .parse::<u64>()
                .map(Some)
                .map_err(|error| error.to_string()),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(error) => Err(error.to_string()),
        }
    }

    fn mark_full_rebuild_ms(&self, now_ms: u64, scope: &str) -> Result<(), String> {
        let _writer = self.write_lease()?;
        let mut connection = self.connection()?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        if transaction
            .query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='grepmesh_scan')",[],|r|r.get::<_,bool>(0))
            .map_err(|e| e.to_string())?
        {
            scan_journal::finish_cycle(&transaction).map_err(|e| e.to_string())?;
        }
        transaction
            .execute(
                "INSERT INTO grepmesh_metadata(key, value) VALUES ('last_full_rebuild_ms', ?1), ('last_scan_scope', ?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                params![now_ms.to_string(), scope],
            )
            .map_err(|error| error.to_string())?;
        transaction
            .execute(
                "DELETE FROM grepmesh_metadata WHERE key='ocr_recovery_full_scan_required'",
                [],
            )
            .map_err(|error| error.to_string())?;
        transaction.commit().map_err(|error| error.to_string())
    }

    pub(crate) fn ocr_recovery_full_scan_required(&self) -> Result<bool, String> {
        self.connection()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM grepmesh_metadata WHERE key='ocr_recovery_full_scan_required' AND value='1')", [], |row| row.get(0)
        ).map_err(|error| error.to_string())
    }

    #[cfg(unix)]
    pub(crate) fn mesh_hold(
        &self,
        path: &Path,
    ) -> anyhow::Result<Option<(String, Option<String>)>> {
        use rusqlite::OptionalExtension;
        Ok(self.connection().map_err(anyhow::Error::msg)?.query_row(
            "SELECT h.task_id, r.body FROM grepmesh_ocr_holds h LEFT JOIN grepmesh_ocr_results r USING(path,task_id) WHERE h.path=?1",
            [path.to_string_lossy()],
            |row| Ok((row.get(0)?,row.get(1)?)),
        ).optional()?)
    }

    #[cfg(unix)]
    pub(crate) fn save_mesh_result(
        &self,
        path: &Path,
        task: &str,
        body: &str,
    ) -> anyhow::Result<()> {
        let _writer = self.write_lease().map_err(anyhow::Error::msg)?;
        let changed = self.connection().map_err(anyhow::Error::msg)?.execute(
            "INSERT OR REPLACE INTO grepmesh_ocr_results(path,task_id,body) SELECT path,task_id,?3 FROM grepmesh_ocr_holds WHERE path=?1 AND task_id=?2",
            rusqlite::params![path.to_string_lossy(),task,body],
        )?;
        anyhow::ensure!(changed == 1, "OCR hold changed before result commit");
        Ok(())
    }

    #[cfg(unix)]
    pub(crate) fn claim_mesh_ocr(&self, path: &Path, task: &str) -> anyhow::Result<()> {
        let _writer = self.write_lease().map_err(anyhow::Error::msg)?;
        // The retry lease serializes dispatch. Resume unfinished claims, never replay a saved reply.
        let changed = self.connection().map_err(anyhow::Error::msg)?.execute(
            "INSERT INTO grepmesh_ocr_holds(path,task_id) VALUES (?1,?2)
             ON CONFLICT(path) DO UPDATE SET task_id=excluded.task_id
             WHERE task_id<>excluded.task_id OR NOT EXISTS (
                 SELECT 1 FROM grepmesh_ocr_results WHERE path=?1 AND task_id=?2)",
            rusqlite::params![path.to_string_lossy(), task],
        )?;
        anyhow::ensure!(changed == 1, "mesh-core OCR reply already saved");
        Ok(())
    }

    #[cfg(unix)]
    pub(crate) fn release_mesh_ocr(&self, path: &Path, task: &str) -> anyhow::Result<()> {
        let _writer = self.write_lease().map_err(anyhow::Error::msg)?;
        self.connection().map_err(anyhow::Error::msg)?.execute(
            "DELETE FROM grepmesh_ocr_holds WHERE path=?1 AND task_id=?2",
            rusqlite::params![path.to_string_lossy(), task],
        )?;
        Ok(())
    }

    pub(crate) fn load_pending_ocr(&self) -> Result<(Vec<PathBuf>, bool), String> {
        let connection = self.connection()?;
        let mut statement = connection
            .prepare("SELECT path FROM grepmesh_pending_ocr ORDER BY path LIMIT ?1")
            .map_err(|error| error.to_string())?;
        let rows = statement
            .query_map(params![(MAX_PENDING_OCR + 1) as i64], |row| {
                row.get::<_, String>(0)
            })
            .map_err(|error| error.to_string())?;
        let mut paths = rows
            .map(|row| row.map(PathBuf::from))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| error.to_string())?;
        let overflow: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM grepmesh_metadata WHERE key='pending_ocr_overflow' AND value='1')", [], |row| row.get(0)
        ).map_err(|error| error.to_string())?;
        let overflow = overflow || paths.len() > MAX_PENDING_OCR;
        paths.truncate(MAX_PENDING_OCR);
        Ok((paths, overflow))
    }

    pub(crate) fn defer_ocr(&self, path: &Path) -> Result<(), String> {
        let _writer = self.write_lease()?;
        let mut connection = self.connection()?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        let path = path.display().to_string();
        let exists: bool = transaction
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM grepmesh_pending_ocr WHERE path=?1)",
                params![path],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())?;
        if exists {
            return Ok(());
        }
        let count: usize = transaction
            .query_row("SELECT count(*) FROM grepmesh_pending_ocr", [], |row| {
                row.get(0)
            })
            .map_err(|error| error.to_string())?;
        if count >= MAX_PENDING_OCR {
            transaction.execute_batch("INSERT INTO grepmesh_metadata(key,value) VALUES ('pending_ocr_overflow','1'), ('ocr_recovery_full_scan_required','1') ON CONFLICT(key) DO UPDATE SET value='1';")
                .map_err(|error| error.to_string())?;
            transaction.commit().map_err(|error| error.to_string())?;
            return Err("durable OCR queue is full; reconciliation is required".into());
        }
        transaction
            .execute(
                "INSERT INTO grepmesh_pending_ocr(path) VALUES (?1)",
                params![path],
            )
            .map_err(|error| error.to_string())?;
        transaction.commit().map_err(|error| error.to_string())
    }

    pub(crate) fn ack_pending_ocr(&self, path: &Path) -> Result<(), String> {
        let _writer = self.write_lease()?;
        self.connection()?
            .execute(
                "DELETE FROM grepmesh_pending_ocr WHERE path=?1",
                params![path.display().to_string()],
            )
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    pub(crate) fn set_ocr_overflow(&self, overflow: bool) -> Result<(), String> {
        let _writer = self.write_lease()?;
        let connection = self.connection()?;
        if overflow {
            connection.execute_batch("BEGIN; INSERT INTO grepmesh_metadata(key,value) VALUES ('pending_ocr_overflow','1'), ('ocr_recovery_full_scan_required','1') ON CONFLICT(key) DO UPDATE SET value='1'; COMMIT;")
        } else {
            connection.execute_batch("BEGIN; INSERT INTO grepmesh_metadata(key,value) VALUES ('ocr_recovery_full_scan_required','1') ON CONFLICT(key) DO UPDATE SET value='1'; DELETE FROM grepmesh_metadata WHERE key='pending_ocr_overflow'; COMMIT;")
        }.map_err(|error| error.to_string())
    }

    pub(crate) fn ocr_failure_count(
        &self,
        path: &Path,
        size: u64,
        mtime_ns: u128,
    ) -> Result<usize, String> {
        self.connection()?.query_row(
            "SELECT COALESCE((SELECT failures FROM grepmesh_ocr_attempts WHERE path=?1 AND size=?2 AND mtime_ns=?3),0)",
            params![path.display().to_string(), size as i64, mtime_ns.to_string()],
            |row| row.get(0),
        ).map_err(|error| error.to_string())
    }

    pub(crate) fn ocr_terminal_empty(
        &self,
        path: &Path,
        size: u64,
        mtime_ns: u128,
    ) -> Result<bool, String> {
        self.connection()?.query_row("SELECT EXISTS(SELECT 1 FROM grepmesh_ocr_empty_results WHERE path=?1 AND size=?2 AND mtime_ns=?3)",params![path.display().to_string(),size as i64,mtime_ns.to_string()],|row|row.get(0)).map_err(|error|error.to_string())
    }

    pub(crate) fn record_ocr_failures(
        &self,
        path: &Path,
        size: u64,
        mtime_ns: u128,
        attempts: usize,
    ) -> Result<usize, String> {
        let _writer = self.write_lease()?;
        let mut connection = self.connection()?;
        let transaction = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|error| error.to_string())?;
        let key = path.display().to_string();
        let (exists, count): (bool, usize) = transaction.query_row(
            "SELECT EXISTS(SELECT 1 FROM grepmesh_ocr_attempts WHERE path=?1), (SELECT count(*) FROM grepmesh_ocr_attempts)",
            params![key], |row| Ok((row.get(0)?,row.get(1)?)),
        ).map_err(|error| error.to_string())?;
        if !exists && count >= MAX_PENDING_OCR {
            return Err("OCR failure ledger is full".into());
        }
        transaction.execute(
            "INSERT INTO grepmesh_ocr_attempts(path,size,mtime_ns,failures) VALUES (?1,?2,?3,?4) \
             ON CONFLICT(path) DO UPDATE SET size=excluded.size,mtime_ns=excluded.mtime_ns,failures= \
             MIN(4, CASE WHEN size=excluded.size AND mtime_ns=excluded.mtime_ns THEN failures ELSE 0 END + excluded.failures)",
            params![key,size as i64,mtime_ns.to_string(),attempts.min(4) as i64],
        ).map_err(|error| error.to_string())?;
        let failures = transaction
            .query_row(
                "SELECT failures FROM grepmesh_ocr_attempts WHERE path=?1",
                params![key],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())?;
        transaction.commit().map_err(|error| error.to_string())?;
        Ok(failures)
    }

    fn remember_commit(&self, path: &Path) {
        if let Ok(mut recent) = self.recent.lock() {
            recent.retain(|p| p != path);
            recent.push_front(path.to_owned());
            recent.truncate(16);
        }
    }

    fn replace_indexed_document(&self, document: &IndexedDocument) -> Result<(), String> {
        retry_sqlite_write(|| self.replace_indexed_document_with_mode(document, false))?;
        self.remember_commit(&document.path);
        Ok(())
    }

    fn replace_indexed_document_with_connection(
        &self,
        connection: &mut Connection,
        document: &IndexedDocument,
        version: Option<i64>,
    ) -> Result<(), String> {
        retry_sqlite_write(|| {
            paced_write(|| {
                self.replace_indexed_document_with_mode_on(connection, document, false, version)
            })
        })?;
        self.remember_commit(&document.path);
        Ok(())
    }

    fn replace_metadata_only_document_with_connection(
        &self,
        connection: &mut Connection,
        document: &IndexedDocument,
    ) -> Result<(), String> {
        retry_sqlite_write(|| {
            paced_write(|| {
                self.replace_indexed_document_with_mode_on(connection, document, true, None)
            })
        })
    }

    fn replace_scanned_document(
        &self,
        document: &IndexedDocument,
        root: &Path,
        metadata_only: Option<&GlobSet>,
    ) -> Result<bool, String> {
        let mut connection = self.connection()?;
        self.replace_scanned_document_with_connection(
            &mut connection,
            document,
            root,
            metadata_only,
            None,
        )
    }

    fn replace_scanned_document_with_connection(
        &self,
        connection: &mut Connection,
        document: &IndexedDocument,
        root: &Path,
        metadata_only: Option<&GlobSet>,
        version: Option<i64>,
    ) -> Result<bool, String> {
        let metadata_only =
            metadata_only.is_some_and(|matcher| excluded(&document.path, root, matcher));
        if metadata_only {
            self.replace_metadata_only_document_with_connection(connection, document)?;
        } else {
            let current = fs::symlink_metadata(&document.path).map_err(|e| e.to_string())?;
            if !current.is_file()
                || current.len() != document.size
                || metadata_mtime_ns(&current) != document.mtime_ns
            {
                return Err("file changed during extraction".into());
            }
            self.replace_indexed_document_with_connection(connection, document, version)?;
        }
        Ok(metadata_only)
    }

    fn replace_indexed_document_with_mode(
        &self,
        document: &IndexedDocument,
        preserve_existing_body: bool,
    ) -> Result<(), String> {
        let mut connection = self.connection()?;
        self.replace_indexed_document_with_mode_on(
            &mut connection,
            document,
            preserve_existing_body,
            None,
        )
    }

    fn replace_indexed_document_with_mode_on(
        &self,
        connection: &mut Connection,
        document: &IndexedDocument,
        preserve_existing_body: bool,
        version: Option<i64>,
    ) -> Result<(), String> {
        if !self.source_allows_file(&document.path) {
            return Err("source-only manifest denies document ingestion".into());
        }
        if let Some(reason) = crate::rebuild_guard::disk_block(&self.path) {
            return Err(reason);
        }
        let _writer = self.write_lease()?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        // A rebuild can finish extracting immediately after a concurrent
        // handover. Do not re-publish that same confirmed version.
        if self.archived_versions.load(Ordering::Relaxed)
            && document
                .stamp
                .as_deref()
                .is_some_and(|stamp| handover::has_stamp(&transaction, &document.path, stamp))
        {
            return Ok(());
        }
        let path = document.path.display().to_string();
        let commit = |tx: rusqlite::Transaction<'_>| -> Result<(), String> {
            if let Some(stamp) = &document.stamp {
                let current = fs::symlink_metadata(&document.path).map_err(|e| e.to_string())?;
                if !current.is_file() || scan_journal::fingerprint(&current) != *stamp {
                    return Err("file changed during extraction".into());
                }
                scan_journal::remember(&tx, &document.path, stamp, !preserve_existing_body)
                    .map_err(|e| e.to_string())?;
                if let Some(version) = version {
                    event_queue::finish(&tx, &document.path, version, true, 0)
                        .map_err(|e| e.to_string())?;
                }
            }
            tx.commit().map_err(|e| e.to_string())
        };
        if document.stamp.is_none() {
            transaction
                .execute("DELETE FROM grepmesh_file_versions WHERE path=?1", [&path])
                .map_err(|error| error.to_string())?;
        }
        // FTS5 cannot index an UNINDEXED path column. Looking up a path there
        // scans the complete content table and turns a rebuild into O(files^2).
        // Keep the FTS rowid in an ordinary keyed table and validate exactly
        // one row instead.
        let (cache_exists, cache_matches, fts_rowid): (bool, bool, Option<i64>) = transaction
            .query_row(
                "SELECT \
                   EXISTS(SELECT 1 FROM grepmesh_extraction_cache WHERE path=?1), \
                   EXISTS(SELECT 1 FROM grepmesh_extraction_cache \
                          WHERE path=?1 AND size=?2 AND mtime_ns=?3 AND (body='' OR body=?4)), \
                   (SELECT fts_rowid FROM grepmesh_document_rows WHERE path=?1)",
                params![
                    path,
                    document.size as i64,
                    document.mtime_ns.to_string(),
                    document.body
                ],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(|error| error.to_string())?;
        let fts_matches = match fts_rowid {
            Some(rowid) => transaction
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM grepmesh_documents \
                     WHERE rowid=?1 AND path=?2 AND body=?3)",
                    params![rowid, path, document.body],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(|error| error.to_string())?,
            None => false,
        };
        if let Some(hash) = path_body_hash(&transaction, &path)? {
            let intact = shared_body_intact(&transaction, &hash, &document.body)?;
            let present = shared_body_present(&transaction, &hash)?;
            let same_body = can_reuse_stored_body(
                Some(hash.as_str()),
                &body_content_hash(&document.body),
                intact,
            );
            if same_body || (preserve_existing_body && present) {
                upsert_shared_fingerprint(
                    &transaction,
                    &path,
                    document.size,
                    document.mtime_ns,
                    &hash,
                )?;
                if !preserve_existing_body {
                    clear_ocr_state(&transaction, &path, document.size, document.mtime_ns)?;
                }
                mark_document_rows_ready(&transaction)?;
                return commit(transaction);
            }
        }
        if preserve_existing_body {
            if let Some(rowid) = fts_rowid {
                let fts_exists = transaction
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM grepmesh_documents WHERE rowid=?1 AND path=?2)",
                        params![rowid, path],
                        |row| row.get::<_, bool>(0),
                    )
                    .map_err(|error| error.to_string())?;
                if fts_exists {
                    // A hot-path metadata refresh must not replace searchable
                    // text with a path/size placeholder. Keep FTS authoritative
                    // until a full extraction can run and drop duplicate cache text.
                    transaction
                        .execute(
                            "INSERT INTO grepmesh_extraction_cache(path,size,mtime_ns,body) \
                             VALUES (?1,?2,?3,'') ON CONFLICT(path) DO UPDATE SET \
                             size=excluded.size,mtime_ns=excluded.mtime_ns,body=''",
                            params![path, document.size as i64, document.mtime_ns.to_string()],
                        )
                        .map_err(|error| error.to_string())?;
                    return commit(transaction);
                }
            }
        }
        if cache_matches && fts_matches {
            let acknowledged = transaction
                .execute(
                    "DELETE FROM grepmesh_pending_ocr WHERE path=?1",
                    params![path],
                )
                .map_err(|error| error.to_string())?;
            let empty_cleared = transaction.execute("DELETE FROM grepmesh_ocr_empty_results WHERE path=?1 AND size=?2 AND mtime_ns=?3",params![path,document.size as i64,document.mtime_ns.to_string()]).map_err(|error|error.to_string())?;
            let cleared = transaction
                .execute(
                    "DELETE FROM grepmesh_ocr_attempts WHERE path=?1 AND size=?2 AND mtime_ns=?3",
                    params![path, document.size as i64, document.mtime_ns.to_string()],
                )
                .map_err(|error| error.to_string())?;
            // Backfill the digest of a row that predates the content_hash column.
            let digest_backfilled = transaction
                .execute(
                    "UPDATE grepmesh_extraction_cache SET content_hash=?2 WHERE path=?1 AND content_hash IS NULL",
                    params![path, body_content_hash(&document.body)],
                )
                .map_err(|error| error.to_string())?;
            if document.stamp.is_some()
                || acknowledged != 0
                || cleared != 0
                || empty_cleared != 0
                || digest_backfilled != 0
            {
                return commit(transaction);
            }
            return Ok(());
        }
        if cache_exists && fts_matches {
            // A file can be touched without changing its extracted text.
            // Refresh only its fingerprint/cache row and retain the FTS row;
            // deleting and reinserting identical text amplifies every such
            // event into writes across the trigram index.
            transaction
                .execute(
                    "UPDATE grepmesh_extraction_cache \
                     SET size=?2, mtime_ns=?3, body='', content_hash=?4 WHERE path=?1",
                    params![
                        path,
                        document.size as i64,
                        document.mtime_ns.to_string(),
                        body_content_hash(&document.body)
                    ],
                )
                .map_err(|error| error.to_string())?;
            transaction
                .execute(
                    "DELETE FROM grepmesh_pending_ocr WHERE path=?1",
                    params![path],
                )
                .map_err(|error| error.to_string())?;
            transaction
                .execute(
                    "DELETE FROM grepmesh_ocr_empty_results WHERE path=?1 AND size=?2 AND mtime_ns=?3",
                    params![path, document.size as i64, document.mtime_ns.to_string()],
                )
                .map_err(|error| error.to_string())?;
            transaction
                .execute(
                    "DELETE FROM grepmesh_ocr_attempts WHERE path=?1 AND size=?2 AND mtime_ns=?3",
                    params![path, document.size as i64, document.mtime_ns.to_string()],
                )
                .map_err(|error| error.to_string())?;
            return commit(transaction);
        }
        let was_shared = release_shared_path(&transaction, &path)?;
        if let Some(rowid) = fts_rowid {
            transaction
                .execute(
                    "DELETE FROM grepmesh_documents WHERE rowid=?1",
                    params![rowid],
                )
                .map_err(|error| error.to_string())?;
        } else if cache_exists && !was_shared {
            // A cache row without the row map is an interrupted migration or
            // external corruption. Pay for one legacy scan to repair it; the
            // normal new-document path never scans FTS by path.
            transaction
                .execute(
                    "DELETE FROM grepmesh_documents WHERE path=?1 AND rowid NOT IN (SELECT fts_rowid FROM grepmesh_body_refs)",
                    params![path],
                )
                .map_err(|error| error.to_string())?;
        }
        if write_shared_body(&transaction, &path, &document.body)? {
            upsert_shared_fingerprint(
                &transaction,
                &path,
                document.size,
                document.mtime_ns,
                &body_content_hash(&document.body),
            )?;
            clear_ocr_state(&transaction, &path, document.size, document.mtime_ns)?;
            mark_document_rows_ready(&transaction)?;
            return commit(transaction);
        }
        transaction
            .execute(
                "INSERT INTO grepmesh_documents(path, body) VALUES (?1, ?2)",
                params![path, document.body],
            )
            .map_err(|error| error.to_string())?;
        let fts_rowid = transaction.last_insert_rowid();
        transaction
            .execute(
                "INSERT INTO grepmesh_extraction_cache(path, size, mtime_ns, body, content_hash) VALUES (?1, ?2, ?3, '', ?4)                  ON CONFLICT(path) DO UPDATE SET size=excluded.size, mtime_ns=excluded.mtime_ns, body=excluded.body, content_hash=excluded.content_hash",
                params![path, document.size as i64, document.mtime_ns.to_string(), body_content_hash(&document.body)],
            )
            .map_err(|error| error.to_string())?;
        transaction
            .execute(
                "INSERT INTO grepmesh_document_rows(path, fts_rowid) VALUES (?1, ?2) \
                 ON CONFLICT(path) DO UPDATE SET fts_rowid=excluded.fts_rowid",
                params![path, fts_rowid],
            )
            .map_err(|error| error.to_string())?;
        mark_document_rows_ready(&transaction)?;
        transaction
            .execute(
                "DELETE FROM grepmesh_pending_ocr WHERE path=?1",
                params![path],
            )
            .map_err(|error| error.to_string())?;
        transaction
            .execute(
                "DELETE FROM grepmesh_ocr_attempts WHERE path=?1 AND size=?2 AND mtime_ns=?3",
                params![path, document.size as i64, document.mtime_ns.to_string()],
            )
            .map_err(|error| error.to_string())?;
        transaction
            .execute(
                "DELETE FROM grepmesh_ocr_empty_results WHERE path=?1 AND size=?2 AND mtime_ns=?3",
                params![path, document.size as i64, document.mtime_ns.to_string()],
            )
            .map_err(|error| error.to_string())?;
        commit(transaction)
    }

    pub fn replace_document(&self, path: &Path, body: &str) -> Result<(), String> {
        let metadata = fs::metadata(path).ok();
        let document = IndexedDocument {
            stamp: None,
            path: path.to_path_buf(),
            body: body.to_string(),
            size: metadata.as_ref().map(|m| m.len()).unwrap_or(0),
            mtime_ns: metadata.as_ref().map(metadata_mtime_ns).unwrap_or(0),
        };
        self.replace_indexed_document(&document)
    }

    #[cfg(test)]
    fn cached_body(
        &self,
        path: &Path,
        size: u64,
        mtime_ns: u128,
    ) -> Result<Option<String>, String> {
        let connection = self.connection()?;
        let prior: Option<String> = connection
            .query_row(
                "SELECT stamp FROM grepmesh_file_versions WHERE path=?1",
                [path.to_string_lossy().as_ref()],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        if let Some(prior) = prior {
            let meta = fs::symlink_metadata(path).map_err(|e| e.to_string())?;
            if prior != scan_journal::fingerprint(&meta) {
                return Ok(None);
            }
        }
        self.cached_body_with_connection(&connection, path, size, mtime_ns, None)
    }

    fn cached_body_for_scan(
        &self,
        reader: Option<&Connection>,
        path: &Path,
        metadata: &fs::Metadata,
    ) -> Result<Option<String>, String> {
        let own;
        let reader = match reader {
            Some(reader) => reader,
            None => {
                own = self.connection()?;
                &own
            }
        };
        self.cached_body_with_connection(
            reader,
            path,
            metadata.len(),
            metadata_mtime_ns(metadata),
            Some(&scan_journal::fingerprint(metadata)),
        )
    }

    fn cached_body_with_connection(
        &self,
        connection: &Connection,
        path: &Path,
        size: u64,
        mtime_ns: u128,
        required_body_stamp: Option<&str>,
    ) -> Result<Option<String>, String> {
        let mut statement = connection
            .prepare(
                // Point lookups only. LEFT JOIN on the grepmesh_document_paths
                // view makes SQLite copy every indexed path into a temp file
                // and index it, once per file checked.
                "SELECT CASE WHEN cache.body<>'' THEN cache.body ELSE ( \
                          SELECT documents.body FROM grepmesh_documents AS documents \
                          WHERE documents.rowid=COALESCE( \
                              (SELECT fts_rowid FROM grepmesh_document_rows WHERE path=cache.path), \
                              (SELECT br.fts_rowid FROM grepmesh_path_bodies AS pb \
                               JOIN grepmesh_body_refs AS br ON br.content_hash=pb.content_hash \
                               WHERE pb.path=cache.path)) \
                      ) END \
                      FROM grepmesh_extraction_cache AS cache \
                      WHERE cache.path=?1 AND cache.size=?2 AND cache.mtime_ns=?3
                        AND (?4 IS NULL OR EXISTS (
                          SELECT 1 FROM grepmesh_file_versions v
                          WHERE v.path=cache.path AND v.stamp=?4 AND v.body_stamp=?4
                        ))",
            )
            .map_err(|error| error.to_string())?;
        let mut rows = statement
            .query(params![
                path.display().to_string(),
                size as i64,
                mtime_ns.to_string(),
                required_body_stamp,
            ])
            .map_err(|error| error.to_string())?;
        match rows.next().map_err(|error| error.to_string())? {
            Some(row) => row
                .get::<_, Option<String>>(0)
                .map_err(|error| error.to_string()),
            None => Ok(None),
        }
    }

    fn prune_pages(&self, excluded: impl Fn(&Path) -> bool) -> Result<(), String> {
        let mut c = self.connection()?;
        let skipped = scan_journal::skipped(&c).map_err(|e| e.to_string())?;
        let mut cursor = String::new();
        loop {
            let page = {
                let mut stmt=c.prepare_cached("SELECT path FROM grepmesh_document_rows WHERE path>?1 UNION SELECT path FROM grepmesh_path_bodies WHERE path>?1 ORDER BY path LIMIT 128").map_err(|e|e.to_string())?;
                let rows = stmt
                    .query_map([&cursor], |r| r.get::<_, String>(0))
                    .map_err(|e| e.to_string())?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|e| e.to_string())?
            };
            let Some(last) = page.last() else {
                return Ok(());
            };
            cursor.clone_from(last);
            for path in page.iter().map(Path::new) {
                // A skipped mount may reappear empty before cleanup.
                if !skipped.is_empty() && path.ancestors().any(|parent| skipped.contains(parent)) {
                    continue;
                }
                if row_is_removable(row_evidence(path), excluded(path)) {
                    self.remove_document_with_connection(&mut c, path)?;
                }
            }
            thread::yield_now();
        }
    }

    /// Delete every row outside `seen` whose loss the filesystem confirms,
    /// or which `is_excluded` no longer admits.
    fn prune_unseen(
        &self,
        seen: &BTreeSet<PathBuf>,
        is_excluded: impl Fn(&Path) -> bool,
    ) -> Result<(), String> {
        let mut connection = self.connection()?;
        let (legacy, shared) = {
            let mut statement = connection
                .prepare("SELECT path, fts_rowid FROM grepmesh_document_rows")
                .map_err(|error| error.to_string())?;
            let rows = statement
                .query_map([], |row| {
                    Ok((
                        PathBuf::from(row.get::<_, String>(0)?),
                        row.get::<_, i64>(1)?,
                    ))
                })
                .map_err(|error| error.to_string())?;
            let legacy = rows.filter_map(Result::ok).collect::<Vec<_>>();
            let mut statement = connection
                .prepare("SELECT path FROM grepmesh_path_bodies")
                .map_err(|error| error.to_string())?;
            let rows = statement
                .query_map([], |row| Ok(PathBuf::from(row.get::<_, String>(0)?)))
                .map_err(|error| error.to_string())?;
            (legacy, rows.filter_map(Result::ok).collect::<Vec<_>>())
        };
        let _writer = self.write_lease()?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        for (path, rowid) in legacy.into_iter().filter(|(path, _)| {
            !seen.contains(path) && row_is_removable(row_evidence(path), is_excluded(path))
        }) {
            let path = path.display().to_string();
            transaction
                .execute(
                    "DELETE FROM grepmesh_documents WHERE rowid=?1",
                    params![rowid],
                )
                .map_err(|error| error.to_string())?;
            transaction
                .execute(
                    "DELETE FROM grepmesh_extraction_cache WHERE path=?1",
                    params![path],
                )
                .map_err(|error| error.to_string())?;
            transaction
                .execute(
                    "DELETE FROM grepmesh_document_rows WHERE path=?1",
                    params![path],
                )
                .map_err(|error| error.to_string())?;
        }
        for path in shared.into_iter().filter(|path| {
            !seen.contains(path) && row_is_removable(row_evidence(path), is_excluded(path))
        }) {
            let path = path.display().to_string();
            release_shared_path(&transaction, &path)?;
            transaction
                .execute(
                    "DELETE FROM grepmesh_extraction_cache WHERE path=?1",
                    params![path],
                )
                .map_err(|error| error.to_string())?;
        }
        transaction
            .execute(
                "INSERT INTO grepmesh_metadata(key, value) VALUES ('document_rows_v1', '1') \
                 ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                [],
            )
            .map_err(|error| error.to_string())?;
        transaction.commit().map_err(|error| error.to_string())
    }

    fn prune_except(&self, seen: &BTreeSet<PathBuf>) -> Result<(), String> {
        self.prune_unseen(seen, |_| true)
    }

    fn remove_document(&self, path: &Path) -> Result<(), String> {
        self.remove_document_with_empty(path, None)
    }

    fn remove_document_with_connection(
        &self,
        connection: &mut Connection,
        path: &Path,
    ) -> Result<(), String> {
        paced_write(|| self.remove_document_with_empty_on(connection, path, None, None))
    }

    fn remove_document_with_empty(
        &self,
        path: &Path,
        empty: Option<(u64, u128)>,
    ) -> Result<(), String> {
        let mut connection = self.connection()?;
        self.remove_document_with_empty_on(&mut connection, path, empty, None)
    }

    fn remove_document_with_empty_on(
        &self,
        connection: &mut Connection,
        path: &Path,
        empty: Option<(u64, u128)>,
        retirement: Option<(&handover::Candidate, &str)>,
    ) -> Result<(), String> {
        self.remove_document_if(connection, path, empty, retirement, |_| Ok(true))
    }

    /// Removes the rows `allowed` still approves in one transaction: the
    /// trigram index writes far less than with a commit for each path.
    #[cfg(target_os = "linux")]
    fn remove_documents_if<T>(
        &self,
        connection: &mut Connection,
        rows: &[T],
        path: impl Fn(&T) -> &Path,
        allowed: impl Fn(&Connection, &T) -> Result<bool, String>,
    ) -> Result<(), String> {
        let _writer = self.write_lease()?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        for row in rows {
            if allowed(&transaction, row)? {
                self.forget(&transaction, path(row), None, None)?;
            }
        }
        transaction.commit().map_err(|error| error.to_string())
    }

    /// Every trace of one path, inside the caller's transaction.
    fn forget(
        &self,
        transaction: &Connection,
        path: &Path,
        empty: Option<(u64, u128)>,
        retirement: Option<(&handover::Candidate, &str)>,
    ) -> Result<(), String> {
        let path = path.display().to_string();
        let was_shared = release_shared_path(transaction, &path)?;
        let rowid = transaction
            .query_row(
                "SELECT fts_rowid FROM grepmesh_document_rows WHERE path=?1",
                params![path],
                |row| row.get::<_, i64>(0),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        let cache_exists: bool = transaction
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM grepmesh_extraction_cache WHERE path=?1)",
                params![path],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())?;
        if let Some(rowid) = rowid {
            transaction
                .execute(
                    "DELETE FROM grepmesh_documents WHERE rowid=?1",
                    params![rowid],
                )
                .map_err(|error| error.to_string())?;
        } else if cache_exists && !was_shared {
            transaction
                .execute(
                    "DELETE FROM grepmesh_documents WHERE path=?1 AND rowid NOT IN (SELECT fts_rowid FROM grepmesh_body_refs)",
                    params![path],
                )
                .map_err(|error| error.to_string())?;
        }
        transaction
            .execute(
                "DELETE FROM grepmesh_extraction_cache WHERE path=?1",
                params![path.clone()],
            )
            .map_err(|error| error.to_string())?;
        transaction
            .execute(
                "DELETE FROM grepmesh_document_rows WHERE path=?1",
                params![&path],
            )
            .map_err(|error| error.to_string())?;
        mark_document_rows_ready(transaction)?;
        transaction
            .execute(
                "DELETE FROM grepmesh_pending_ocr WHERE path=?1",
                params![&path],
            )
            .map_err(|error| error.to_string())?;
        if let Some((size, mtime_ns)) = empty {
            let (exists,count):(bool,usize) = transaction.query_row("SELECT EXISTS(SELECT 1 FROM grepmesh_ocr_empty_results WHERE path=?1),(SELECT count(*) FROM grepmesh_ocr_empty_results)",params![path],|row|Ok((row.get(0)?,row.get(1)?))).map_err(|error|error.to_string())?;
            if !exists && count >= MAX_PENDING_OCR {
                return Err("OCR empty-result ledger is full".into());
            }
            transaction.execute("INSERT INTO grepmesh_ocr_empty_results(path,size,mtime_ns,disposition) VALUES (?1,?2,?3,?4) ON CONFLICT(path) DO UPDATE SET size=excluded.size,mtime_ns=excluded.mtime_ns,disposition=excluded.disposition",params![path,size as i64,mtime_ns.to_string(),if size==0 {"empty_input"} else {"empty_output"}]).map_err(|error|error.to_string())?;
        }
        handover::remember(transaction, &path, retirement).map_err(|e| e.to_string())?;
        if retirement.is_some() {
            self.archived_versions.store(true, Ordering::Relaxed);
        }
        Ok(())
    }

    fn remove_document_if(
        &self,
        connection: &mut Connection,
        path: &Path,
        empty: Option<(u64, u128)>,
        retirement: Option<(&handover::Candidate, &str)>,
        allowed: impl FnOnce(&Connection) -> Result<bool, String>,
    ) -> Result<(), String> {
        let _writer = self.write_lease()?;
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        if !allowed(&transaction)? {
            return Ok(());
        }
        if let Some((candidate, _)) = retirement {
            if !handover::retirement_current(&transaction, candidate)? {
                return Ok(());
            }
        }
        self.forget(&transaction, path, empty, retirement)?;
        transaction.commit().map_err(|error| error.to_string())
    }

    fn migrate_document_rows(&self) -> Result<(), String> {
        let mut connection = self.connection()?;
        let migrated = connection
            .query_row(
                "SELECT count(*)=2 FROM grepmesh_metadata \
                 WHERE key IN ('document_rows_v1', 'document_rows_triggers_v1') \
                 AND value='1'",
                [],
                |row| row.get::<_, bool>(0),
            )
            .map_err(|error| error.to_string())?;
        if migrated {
            return Ok(());
        }
        let transaction = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        transaction
            .execute("DELETE FROM grepmesh_body_refs WHERE fts_rowid NOT IN (SELECT rowid FROM grepmesh_documents)", [])
            .map_err(|error| error.to_string())?;
        transaction
            .execute("DELETE FROM grepmesh_path_bodies WHERE content_hash NOT IN (SELECT content_hash FROM grepmesh_body_refs)", [])
            .map_err(|error| error.to_string())?;
        transaction
            .execute("DELETE FROM grepmesh_document_rows", [])
            .map_err(|error| error.to_string())?;
        transaction
            .execute(
                "INSERT INTO grepmesh_document_rows(path, fts_rowid) \
                 SELECT path, max(rowid) FROM grepmesh_documents WHERE rowid NOT IN (SELECT fts_rowid FROM grepmesh_body_refs) AND path NOT IN (SELECT path FROM grepmesh_path_bodies) GROUP BY path",
                [],
            )
            .map_err(|error| error.to_string())?;
        transaction
            .execute(
                "DELETE FROM grepmesh_documents \
                 WHERE rowid NOT IN (SELECT fts_rowid FROM grepmesh_document_rows) AND rowid NOT IN (SELECT fts_rowid FROM grepmesh_body_refs)",
                [],
            )
            .map_err(|error| error.to_string())?;
        transaction
            .execute(
                "INSERT INTO grepmesh_metadata(key, value) VALUES ('document_rows_v1', '1') \
                 ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                [],
            )
            .map_err(|error| error.to_string())?;
        transaction
            .execute(
                "INSERT INTO grepmesh_metadata(key, value) VALUES ('document_rows_triggers_v1', '1') \
                 ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                [],
            )
            .map_err(|error| error.to_string())?;
        transaction.commit().map_err(|error| error.to_string())
    }

    fn backfill_cache_from_fts(&self) -> Result<(), String> {
        let mut connection = self.connection()?;
        let missing = {
            let mut statement = connection
                .prepare(
                    "SELECT rows.path, rows.fts_rowid \
                     FROM grepmesh_document_paths AS rows \
                     LEFT JOIN grepmesh_extraction_cache AS cache ON cache.path=rows.path \
                     WHERE cache.path IS NULL",
                )
                .map_err(|error| error.to_string())?;
            let rows = statement
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })
                .map_err(|error| error.to_string())?;
            rows.filter_map(Result::ok).collect::<Vec<_>>()
        };
        // Short transactions yield the single writer to live indexing.
        for chunk in missing.chunks(CACHE_BACKFILL_ROWS) {
            let _writer = self.write_lease()?;
            let transaction = connection
                .transaction()
                .map_err(|error| error.to_string())?;
            for (path, rowid) in chunk {
                let metadata = match fs::metadata(path) {
                    Ok(metadata) if metadata.is_file() => metadata,
                    _ => continue,
                };
                transaction.execute(
                    "INSERT OR IGNORE INTO grepmesh_extraction_cache(path, size, mtime_ns, body) VALUES (?1, ?2, ?3, '')",
                    params![path, metadata.len() as i64, metadata_mtime_ns(&metadata).to_string()],
                ).map_err(|error| error.to_string())?;
                transaction
                    .execute(
                        "INSERT INTO grepmesh_document_rows(path, fts_rowid) SELECT ?1, ?2 WHERE NOT EXISTS (SELECT 1 FROM grepmesh_path_bodies WHERE path=?1) \
                         ON CONFLICT(path) DO UPDATE SET fts_rowid=excluded.fts_rowid",
                        params![path, rowid],
                    )
                    .map_err(|error| error.to_string())?;
            }
            paced_write(|| {
                let result = transaction.commit();
                drop(_writer);
                result
            })
            .map_err(|error| error.to_string())?;
        }
        let _writer = self.write_lease()?;
        connection
            .execute(
                "INSERT INTO grepmesh_metadata(key, value) VALUES ('document_rows_v1', '1') \
                 ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                [],
            )
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    pub fn clear(&self) -> Result<(), String> {
        let connection = self.connection()?;
        connection
            .execute_batch("DELETE FROM grepmesh_documents; DELETE FROM grepmesh_extraction_cache; DELETE FROM grepmesh_document_rows; DELETE FROM grepmesh_path_bodies; DELETE FROM grepmesh_body_refs; DELETE FROM grepmesh_metadata;")
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    pub(crate) fn cached_digests(
        &self,
        paths: &[PathBuf],
    ) -> Result<BTreeMap<PathBuf, CachedDigest>, String> {
        let connection = self.connection()?;
        let mut statement = connection
            .prepare(
                "SELECT size, mtime_ns, content_hash FROM grepmesh_extraction_cache \
                 WHERE path=?1 AND content_hash IS NOT NULL",
            )
            .map_err(|error| error.to_string())?;
        let mut digests = BTreeMap::new();
        for path in paths {
            let digest = statement
                .query_row(params![path.display().to_string()], |row| {
                    Ok(CachedDigest {
                        size: row.get::<_, i64>(0)? as u64,
                        mtime_ns: row.get(1)?,
                        sha256: row.get(2)?,
                    })
                })
                .optional()
                .map_err(|error| error.to_string())?;
            if let Some(digest) = digest {
                digests.insert(path.clone(), digest);
            }
        }
        Ok(digests)
    }

    pub fn candidates(&self, query: &str) -> Result<Vec<PathBuf>, String> {
        let connection = self.read_connection(Instant::now() + Duration::from_secs(2))?;
        let fts_query = fts_literal_query(query);
        // One MATCH scan: the body row's own path, plus every path that shares it.
        let mut statement = connection
            .prepare(
                "WITH matched(rowid, path) AS MATERIALIZED ( \
                     SELECT rowid, path FROM grepmesh_documents WHERE body MATCH ?1 \
                 ) \
                 SELECT path FROM matched \
                 UNION \
                 SELECT pb.path FROM matched \
                 JOIN grepmesh_path_bodies AS owner ON owner.path=matched.path \
                 JOIN grepmesh_path_bodies AS pb ON pb.content_hash=owner.content_hash",
            )
            .map_err(|error| error.to_string())?;
        let rows = statement
            .query_map(params![fts_query], |row| row.get::<_, String>(0))
            .map_err(|error| error.to_string())?;
        rows.map(|row| row.map(PathBuf::from).map_err(|error| error.to_string()))
            .collect()
    }

    fn read_connection(&self, deadline: Instant) -> Result<ReadSnapshot, String> {
        if Instant::now() >= deadline {
            return Err("indexed search deadline".into());
        }
        // No schema/PRAGMA writes on an interactive read. Each worker owns its connection.
        let idle = self.readers.lock().ok().and_then(|mut pool| pool.pop());
        let connection = match idle {
            Some(c) => c,
            None => Connection::open_with_flags(
                &self.path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .map_err(|e| e.to_string())?,
        };
        connection
            .busy_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|e| e.to_string())?;
        Self::enable_persistent_wal(&connection)?;
        connection.progress_handler(256, Some(move || Instant::now() >= deadline));
        connection
            .execute_batch("BEGIN DEFERRED;")
            .map_err(|e| e.to_string())?;
        Ok(ReadSnapshot {
            started: Instant::now(),
            pool: self.readers.clone(),
            connection: Some(connection),
        })
    }

    #[cfg(test)]
    fn visit_matching_documents(
        &self,
        connection: &Connection,
        query: &str,
        root: &Path,
        deadline: Instant,
        allow: impl FnMut(&Path) -> bool,
        visit: impl FnMut(PathBuf, String) -> bool,
    ) -> Result<bool, String> {
        self.visit_matching_documents_with_paths(
            connection,
            query,
            root,
            &[],
            None,
            deadline,
            allow,
            visit,
            |_| {},
            &mut false,
        )
    }

    fn visit_matching_documents_with_paths(
        &self,
        connection: &Connection,
        query: &str,
        root: &Path,
        path_globs: &[String],
        preference: Option<&Preference>,
        deadline: Instant,
        mut allow: impl FnMut(&Path) -> bool,
        mut visit: impl FnMut(PathBuf, String) -> bool,
        mut candidate: impl FnMut(i64),
        body_complete: &mut bool,
    ) -> Result<bool, String> {
        let root_text = root.to_string_lossy().into_owned();
        let separator = std::path::MAIN_SEPARATOR;
        let stem = root_text.trim_end_matches(separator);
        let prefix = format!("{stem}{separator}");
        let upper = format!("{stem}{}", char::from_u32(separator as u32 + 1).unwrap());
        let fts_query = fts_literal_query(query);
        let pattern = format!(
            "%{}%",
            query
                .replace('\\', "\\\\")
                .replace('%', r"\%")
                .replace('_', r"\_")
        );
        let mut seen = BTreeSet::new();
        let mut too_large = false;
        // Paths/row IDs first; never materialize global document bodies or rank-sort them.
        let names = exact_glob_basenames(path_globs);
        let mut queries: Vec<(&str, String)> = if let Some(names) = names {
            // A known filename must not first traverse global FTS postings.
            // This is only a conservative prefilter; allow() still applies
            // complete glob/root/exclusion semantics before loading a body.
            names
                .into_iter()
                .map(|name| {
                    (
                        "SELECT fts_rowid,path FROM grepmesh_document_paths \
                 WHERE path>=?3 AND path<?4 AND substr(path,-length(?1))=?1 \
                 UNION ALL SELECT fts_rowid,path FROM grepmesh_document_paths \
                 WHERE path=?2 AND substr(path,-length(?1))=?1",
                        format!("{separator}{name}"),
                    )
                })
                .collect()
        } else {
            vec![
                (INDEXED_BODY_QUESTION, fts_query),
                (INDEXED_PATH_QUESTION, pattern),
            ]
        };
        let normal_queries = queries.len();
        let has_postings_pass = queries
            .first()
            .is_some_and(|(sql, _)| *sql == INDEXED_BODY_QUESTION);
        // Check a bounded set of freshly committed paths before cold FTS postings.
        // Only paths are cached; content and access checks use the same read snapshot.
        if path_globs.is_empty() {
            let recent = self
                .recent
                .lock()
                .map(|paths| paths.clone())
                .unwrap_or_default();
            for path in recent.iter().rev().filter(|p| p.starts_with(root)) {
                if let Some(name) = path.to_str() {
                    queries.insert(0,("SELECT fts_rowid,path FROM grepmesh_document_paths WHERE path=?1 AND (path=?2 OR (path>=?3 AND path<?4))",name.to_owned()));
                }
            }
        }
        let mut body = connection
            .prepare(INDEXED_BODY_WITHIN_LIMIT)
            .map_err(|e| e.to_string())?;
        let recent_count = queries.len() - normal_queries;
        // Reads one file and shows it; false ends the search.
        let mut read = |id: i64, path: PathBuf, turn: Turn| -> Result<bool, String> {
            if !path.starts_with(root)
                || !self.source_allows_file(&path)
                || !allow(&path)
                || seen.contains(&id)
            {
                return Ok(true);
            }
            if seen.len() >= 20_000 {
                return Err("indexed search candidate budget".into());
            }
            let largest = if turn == Turn::Recent {
                65536
            } else {
                BODY_BUDGET
            };
            let text: Option<String> = body
                .query_row(params![id, largest as i64], |r| r.get(0))
                .optional()
                .map_err(|e| e.to_string())?;
            // Taken without asking for the text: what lacks it must not hide a copy of itself.
            let has_it = match turn {
                Turn::Usual => true,
                Turn::Recent => text.as_ref().is_some_and(|s| s.contains(query)),
                Turn::Preferred => {
                    text.as_ref().is_some_and(|s| s.contains(query))
                        || path.to_string_lossy().contains(query)
                }
            };
            if !has_it {
                return Ok(true);
            }
            seen.insert(id);
            let Some(text) = text else {
                too_large = true;
                return Ok(true);
            };
            Ok(visit(path, text))
        };
        let project = preference.and_then(|preference| preference.project.as_deref());
        for folder in preference.map_or(&[][..], |preference| &preference.folders) {
            for (id, path) in preferred_files(connection, folder, project)? {
                if !read(id, path, Turn::Preferred)? {
                    return Ok(false);
                }
            }
        }
        for (position, (sql, term)) in queries.into_iter().enumerate() {
            let mut statement = connection.prepare(sql).map_err(|e| e.to_string())?;
            let mut rows = statement
                .query(params![term, root_text, prefix, upper])
                .map_err(|e| e.to_string())?;
            while let Some(row) = rows.next().map_err(|e| e.to_string())? {
                if Instant::now() >= deadline {
                    return Err("indexed search deadline".into());
                }
                let id: i64 = row.get(0).map_err(|e| e.to_string())?;
                let path = PathBuf::from(row.get::<_, String>(1).map_err(|e| e.to_string())?);
                let turn = if position < recent_count {
                    Turn::Recent
                } else {
                    Turn::Usual
                };
                // Live rg searches bytes, not filenames. Only the complete
                // postings pass can tell it which files may contain the query.
                if has_postings_pass && position == recent_count {
                    candidate(id);
                }
                if !read(id, path, turn)? {
                    return Ok(false);
                }
            }
            if has_postings_pass && position == recent_count {
                *body_complete = true;
            }
        }
        if too_large {
            return Err("indexed search body budget".into());
        }
        Ok(true)
    }
}

/// Why an index search reads a file.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Turn {
    /// Written a moment ago.
    Recent,
    /// In a folder that the query names.
    Preferred,
    /// The index says that it matches.
    Usual,
}

/// The first `most` lines of a file with the needle, or its path when only that has it, and
/// whether the time ran out before the end.
fn lines_with(
    needle: &str,
    case_sensitive: bool,
    path: &Path,
    body: &str,
    context_lines: usize,
    most: usize,
    expired: impl Fn() -> bool,
) -> (Vec<IndexTextHit>, bool) {
    let has_needle = |text: &str| {
        if case_sensitive {
            text.contains(needle)
        } else {
            text.to_lowercase().contains(needle)
        }
    };
    let lines: Vec<&str> = body.lines().collect();
    let mut found = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        if found.len() >= most {
            return (found, false);
        }
        if expired() {
            return (found, true);
        }
        if has_needle(line) {
            let start = index.saturating_sub(context_lines);
            let end = (index + context_lines + 1).min(lines.len());
            found.push(IndexTextHit {
                path: path.to_path_buf(),
                line_number: index + 1,
                text: (*line).to_string(),
                context: (start..end)
                    .map(|i| (i + 1, lines[i].to_string()))
                    .collect(),
            });
        }
    }
    let path_text = path.to_string_lossy();
    if found.is_empty() && most > 0 && has_needle(&path_text) {
        found.push(IndexTextHit {
            path: path.to_path_buf(),
            line_number: 0,
            text: path_text.to_string(),
            context: Vec::new(),
        });
    }
    (found, false)
}

/// What a search without an exact order shows first.
pub(crate) struct Preference {
    /// The project named by the query, in small letters.
    pub project: Option<String>,
    /// Folders with that name.
    pub folders: Vec<PathBuf>,
}

/// How many documents one ranked search reads. Tests need not write thousands of files.
const RANKED_DOCUMENTS: usize = if cfg!(test) { 256 } else { 4096 };

const FILES_LOOKED_AT: usize = 2_000;
/// Of one named folder only its best files go first; the others have their usual turn.
const FILES_OF_ONE_FOLDER: usize = 12;

/// The best files of one folder: documents and code before the rest, the highest level first.
fn preferred_files(
    connection: &Connection,
    folder: &Path,
    project: Option<&str>,
) -> Result<Vec<(i64, PathBuf)>, String> {
    let separator = std::path::MAIN_SEPARATOR;
    let stem = folder.to_string_lossy();
    let stem = stem.trim_end_matches(separator);
    let upper = format!("{stem}{}", char::from_u32(separator as u32 + 1).unwrap());
    let mut statement = connection
        .prepare(
            "SELECT fts_rowid,path FROM grepmesh_document_paths WHERE path>=?1 AND path<?2 LIMIT ?3",
        )
        .map_err(|e| e.to_string())?;
    let mut rows = statement
        .query(params![
            format!("{stem}{separator}"),
            upper,
            FILES_LOOKED_AT as i64
        ])
        .map_err(|e| e.to_string())?;
    let mut files = Vec::new();
    while let Some(row) = rows.next().map_err(|e| e.to_string())? {
        let id: i64 = row.get(0).map_err(|e| e.to_string())?;
        let path = PathBuf::from(row.get::<_, String>(1).map_err(|e| e.to_string())?);
        let text = path.to_string_lossy();
        // Inside the project its folder's name says nothing about a file.
        let place = (
            crate::standing::standing(&text, project),
            crate::standing::standing(&text, None),
            text.matches(separator).count(),
        );
        if place.0 != crate::standing::Standing::Service {
            files.push((place, id, path));
        }
    }
    files.sort();
    files.truncate(FILES_OF_ONE_FOLDER);
    Ok(files.into_iter().map(|(_, id, path)| (id, path)).collect())
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct MaintenanceStatus {
    pub scan_generation: Option<u64>,
    pub scan_progress: u64,
    pub last_full_rebuild_ms: Option<u64>,
    pub ocr_failed: Option<u64>,
    pub watch_coverage: Option<String>,
    pub background_io_paused: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub watch_budget: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub watched_folders: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scanned_folders: Option<usize>,
    pub inaccessible_paths: usize,
    #[serde(skip)]
    scan_gaps: usize,
    pub sqlite_write_retries: u64,
    #[serde(skip)]
    startup_watch_audit_finished: bool,
    #[serde(skip)]
    deferred_watch_complete: bool,
}

impl MaintenanceStatus {
    fn record_watch_coverage(&mut self, coverage: &str) {
        // Keep watch allocation and event intake independent of the audit
        // transaction. Only the claim of completeness waits for its commit.
        self.deferred_watch_complete = coverage == "complete" && !self.startup_watch_audit_finished;
        self.watch_coverage = (!self.deferred_watch_complete).then(|| coverage.to_owned());
    }

    fn finish_watch_audit(&mut self) {
        self.startup_watch_audit_finished = true;
        if std::mem::take(&mut self.deferred_watch_complete) {
            self.watch_coverage = Some("complete".into());
        }
    }
}

#[derive(Clone, Debug)]
pub struct IndexSnapshot {
    pub maintenance: MaintenanceStatus,
    pub current_path: Option<String>,
    pub state: IndexState,
    pub generation: u64,
    pub indexed_files: usize,
    pub last_error: Option<String>,
    pub directory_activity: Vec<IndexDirectoryActivity>,
    /// Rows of this index answer search now, whatever background work runs.
    pub search_ready: bool,
    /// A background walk over the roots is in progress; search stays served.
    pub reconciling: bool,
    /// Inputs waiting in the durable OCR queue. Never part of readiness.
    pub pending_ocr: usize,
    /// Last successful event queue sample from the periodic metrics worker.
    pub pending_events: usize,
    pub oldest_pending_event_ms: Option<u64>,
    pub recovery_required: bool,
    pub db_bytes: Option<u64>,
    pub wal_bytes: Option<u64>,
    pub free_disk_bytes: Option<u64>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct IndexDirectoryActivity {
    pub path: String,
    pub events: u64,
    pub changed_bytes: u64,
    pub hot: bool,
    pub metadata_only: bool,
    pub excluded: bool,
    pub debounce_ms: u64,
    pub last_event_ms: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct DirectoryActivityState {
    window_started_ms: u64,
    events: u64,
    changed_bytes: u64,
    hot_until_ms: u64,
    last_indexed_ms: u64,
    last_event_ms: u64,
    metadata_only: bool,
    excluded: bool,
    debounce_ms: u64,
}

#[derive(Serialize, Deserialize)]
struct ActivityGuardFile {
    version: u32,
    captured_at_ms: u64,
    buckets: BTreeMap<PathBuf, DirectoryActivityState>,
    #[serde(default)]
    isolated_roots: BTreeSet<PathBuf>,
}

fn load_activity_guard(
    path: &Path,
    roots: &BTreeMap<String, Vec<PathBuf>>,
    config: &IndexActivityConfig,
    had_persistent_index: bool,
) -> BTreeMap<PathBuf, DirectoryActivityState> {
    load_activity_guard_at(path, roots, config, had_persistent_index, unix_time_ms())
}

fn load_activity_guard_at(
    path: &Path,
    roots: &BTreeMap<String, Vec<PathBuf>>,
    config: &IndexActivityConfig,
    had_persistent_index: bool,
    now: u64,
) -> BTreeMap<PathBuf, DirectoryActivityState> {
    match fs::read(path) {
        Ok(bytes) => match serde_json::from_slice::<ActivityGuardFile>(&bytes) {
            Ok(file) if file.version == 1 => {
                let known_isolated = file.isolated_roots;
                let mut activity = file
                    .buckets
                    .into_iter()
                    .filter(|(bucket, stats)| {
                        known_isolated.contains(bucket)
                            || stats.hot_until_ms > now
                            || now.saturating_sub(stats.window_started_ms) < config.window_ms
                    })
                    .map(|(path, mut stats)| {
                        stats.metadata_only |= stats.hot_until_ms > now;
                        (path, stats)
                    })
                    .collect::<BTreeMap<_, _>>();
                for root in &config.activity_bucket_roots {
                    ensure_isolated_activity_root(&mut activity, root, now, config);
                }
                activity
            }
            Ok(_) => {
                tracing::error!(path = %path.display(), "unsupported index activity guard version; failing closed");
                bootstrap_and_isolate_activity_guard(roots, config, now)
            }
            Err(error) => {
                tracing::error!(path = %path.display(), error = %error, "invalid index activity guard; failing closed");
                bootstrap_and_isolate_activity_guard(roots, config, now)
            }
        },
        Err(error) if error.kind() == ErrorKind::NotFound && had_persistent_index => {
            // The previous binary kept activity only in memory. On the first
            // upgrade, preserve safety by holding each configured root in
            // metadata-only mode for one full cooldown before full walking.
            bootstrap_and_isolate_activity_guard(roots, config, now)
        }
        Err(error) if error.kind() == ErrorKind::NotFound => BTreeMap::new(),
        Err(error) => {
            tracing::error!(path = %path.display(), error = %error, "read index activity guard failed; failing closed");
            bootstrap_and_isolate_activity_guard(roots, config, now)
        }
    }
}

const MAX_ACTIVITY_ROOT_STAT_ENTRIES: usize = 20_000;

#[cfg(test)]
fn activity_root_is_quiet(root: &Path, now_ms: u64, cooldown_ms: u64, max_entries: usize) -> bool {
    activity_root_quiet_deadline(root, cooldown_ms, max_entries)
        .is_some_and(|deadline| deadline <= now_ms)
}

#[cfg(unix)]
fn activity_root_quiet_deadline(root: &Path, cooldown_ms: u64, max_entries: usize) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;

    let root_metadata = fs::symlink_metadata(root).ok()?;
    if !root_metadata.is_dir() || root_metadata.file_type().is_symlink() {
        return None;
    }
    let ctime_ms = |metadata: &fs::Metadata| {
        let ctime_ms = (metadata.ctime() as i128 * 1_000)
            .saturating_add(metadata.ctime_nsec() as i128 / 1_000_000);
        ctime_ms.clamp(0, u64::MAX as i128) as u64
    };
    let mut latest_ctime_ms = ctime_ms(&root_metadata);
    let mut pending = vec![root.to_path_buf()];
    let mut visited = 1usize;
    while let Some(directory) = pending.pop() {
        let Ok(entries) = fs::read_dir(directory) else {
            return None;
        };
        for entry in entries {
            let Ok(entry) = entry else {
                return None;
            };
            visited = visited.saturating_add(1);
            if visited > max_entries {
                return None;
            }
            let Ok(metadata) = fs::symlink_metadata(entry.path()) else {
                return None;
            };
            latest_ctime_ms = latest_ctime_ms.max(ctime_ms(&metadata));
            if metadata.is_dir() && !metadata.file_type().is_symlink() {
                pending.push(entry.path());
            }
        }
    }
    Some(latest_ctime_ms.saturating_add(cooldown_ms))
}

#[cfg(not(unix))]
fn activity_root_quiet_deadline(_: &Path, _: u64, _: usize) -> Option<u64> {
    None
}

fn ensure_isolated_activity_root(
    activity: &mut BTreeMap<PathBuf, DirectoryActivityState>,
    root: &Path,
    now_ms: u64,
    config: &IndexActivityConfig,
) {
    let quiet_deadline =
        activity_root_quiet_deadline(root, config.hot_cooldown_ms, MAX_ACTIVITY_ROOT_STAT_ENTRIES);
    let stats = activity.entry(root.to_path_buf()).or_default();
    if quiet_deadline.is_some_and(|deadline| deadline <= now_ms) {
        // The bounded ctime walk is authoritative for an isolated source
        // root. A parent bucket can include unrelated sibling work and must
        // not extend this root's cooldown across restarts.
        stats.hot_until_ms = 0;
        stats.window_started_ms = now_ms;
        stats.events = 0;
        stats.changed_bytes = 0;
        stats.metadata_only = false;
        stats.debounce_ms = 2_000;
    } else {
        stats.hot_until_ms =
            quiet_deadline.unwrap_or_else(|| now_ms.saturating_add(config.hot_cooldown_ms));
        stats.events = stats.events.max(config.hot_event_threshold);
        stats.changed_bytes = stats.changed_bytes.max(config.hot_changed_bytes_threshold);
        stats.metadata_only = true;
        stats.debounce_ms = config.hot_debounce_ms;
    }
}

fn bootstrap_and_isolate_activity_guard(
    roots: &BTreeMap<String, Vec<PathBuf>>,
    config: &IndexActivityConfig,
    now_ms: u64,
) -> BTreeMap<PathBuf, DirectoryActivityState> {
    let mut activity = ordered_roots(roots)
        .into_iter()
        .map(|root| {
            (
                root,
                DirectoryActivityState {
                    window_started_ms: now_ms,
                    events: config.hot_event_threshold,
                    changed_bytes: config.hot_changed_bytes_threshold,
                    hot_until_ms: now_ms.saturating_add(config.hot_cooldown_ms),
                    last_event_ms: now_ms,
                    metadata_only: true,
                    debounce_ms: config.hot_debounce_ms,
                    ..Default::default()
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    for root in &config.activity_bucket_roots {
        ensure_isolated_activity_root(&mut activity, root, now_ms, config);
    }
    activity
}

fn save_activity_guard(
    path: &Path,
    activity: &BTreeMap<PathBuf, DirectoryActivityState>,
    window_ms: u64,
    isolated_roots: &[PathBuf],
) -> Result<(), String> {
    write_activity_guard(
        path,
        &activity_guard_snapshot(activity, window_ms, isolated_roots, unix_time_ms()),
    )
}

fn activity_guard_snapshot(
    activity: &BTreeMap<PathBuf, DirectoryActivityState>,
    window_ms: u64,
    isolated_roots: &[PathBuf],
    now: u64,
) -> ActivityGuardFile {
    let buckets = activity
        .iter()
        .filter(|(bucket, stats)| {
            isolated_roots.contains(bucket)
                || stats.hot_until_ms > now
                || now.saturating_sub(stats.window_started_ms) < window_ms
        })
        .map(|(path, stats)| (path.clone(), stats.clone()))
        .collect();
    ActivityGuardFile {
        version: 1,
        captured_at_ms: now,
        buckets,
        isolated_roots: isolated_roots.iter().cloned().collect(),
    }
}

fn activity_guard_changed(previous: Option<&ActivityGuardFile>, next: &ActivityGuardFile) -> bool {
    previous.is_none_or(|file| {
        file.version != next.version
            || file.buckets != next.buckets
            || file.isolated_roots != next.isolated_roots
    })
}

fn save_initial_activity_guard(
    path: &Path,
    activity: &BTreeMap<PathBuf, DirectoryActivityState>,
    config: &IndexActivityConfig,
) -> Result<(), String> {
    let previous = fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok());
    let next = activity_guard_snapshot(
        activity,
        config.window_ms,
        &config.activity_bucket_roots,
        unix_time_ms(),
    );
    if activity_guard_changed(previous.as_ref(), &next) {
        write_activity_guard(path, &next)?;
    }
    Ok(())
}

fn write_activity_guard(path: &Path, file: &ActivityGuardFile) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| format!("{} has no parent directory", path.display()))?;
    fs::create_dir_all(parent).map_err(|error| format!("{}: {error}", parent.display()))?;
    let mut temporary = tempfile::Builder::new()
        .prefix(".grepmesh-activity-guard-")
        .tempfile_in(parent)
        .map_err(|error| error.to_string())?;
    serde_json::to_writer(&mut temporary, file).map_err(|error| error.to_string())?;
    temporary
        .as_file()
        .sync_all()
        .map_err(|error| error.to_string())?;
    temporary
        .persist(path)
        .map_err(|error| error.error.to_string())?;
    Ok(())
}

/// How long the hottest activity bucket still shields its root from a walk.
fn activity_quiet_delay(
    activity: &BTreeMap<PathBuf, DirectoryActivityState>,
    now_ms: u64,
) -> Duration {
    activity
        .values()
        .filter(|stats| now_ms < stats.hot_until_ms)
        .map(|stats| stats.hot_until_ms.saturating_sub(now_ms))
        .max()
        .map(Duration::from_millis)
        .unwrap_or_default()
        .min(RECONCILE_TICK)
}

impl Default for IndexSnapshot {
    fn default() -> Self {
        Self {
            state: IndexState::Building,
            generation: 0,
            indexed_files: 0,
            last_error: None,
            current_path: None,
            directory_activity: Vec::new(),
            search_ready: false,
            reconciling: false,
            pending_ocr: 0,
            pending_events: 0,
            maintenance: Default::default(),
            oldest_pending_event_ms: None,
            recovery_required: false,
            db_bytes: None,
            wal_bytes: None,
            free_disk_bytes: None,
        }
    }
}

#[derive(Clone)]
pub struct IndexManager {
    snapshot: Arc<RwLock<IndexSnapshot>>,
    candidates: Arc<RwLock<BTreeMap<String, BTreeSet<PathBuf>>>>,
    ready_roots: Arc<RwLock<BTreeSet<PathBuf>>>,
    persistent: Option<PersistentIndex>,
    enabled: bool,
    ocr: Option<Arc<OcrEngine>>,
    pending_store_error: Option<String>,
    background_io: Option<Arc<BackgroundIo>>,
}

impl IndexManager {
    #[cfg(test)]
    pub(crate) fn cached_test_index(root: &Path, db: PathBuf, documents: &[(&Path, &str)]) -> Self {
        let persistent = PersistentIndex::open(db).unwrap();
        for (path, body) in documents {
            persistent.replace_document(path, body).unwrap();
        }
        let mut index = Self::disabled();
        index
            .ready_roots
            .write()
            .unwrap()
            .insert(root.to_path_buf());
        index.persistent = Some(persistent);
        index
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn stamp_test_index_file(&self, path: &Path) {
        let connection = self.persistent.as_ref().unwrap().connection().unwrap();
        scan_journal::remember(
            &connection,
            path,
            &scan_journal::fingerprint(&fs::symlink_metadata(path).unwrap()),
            true,
        )
        .unwrap();
    }

    /// Digests recorded for these paths. Empty when the index is off or unreadable.
    pub(crate) fn cached_digests(&self, paths: &[PathBuf]) -> BTreeMap<PathBuf, CachedDigest> {
        self.persistent
            .as_ref()
            .and_then(|persistent| persistent.cached_digests(paths).ok())
            .unwrap_or_default()
    }

    pub fn disabled() -> Self {
        Self {
            snapshot: Arc::new(RwLock::new(IndexSnapshot {
                state: IndexState::Ready,
                ..Default::default()
            })),
            candidates: Arc::new(RwLock::new(BTreeMap::new())),
            ready_roots: Arc::new(RwLock::new(BTreeSet::new())),
            persistent: None,
            enabled: false,
            ocr: None,
            pending_store_error: None,
            background_io: None,
        }
    }

    pub fn start(
        roots: BTreeMap<String, Vec<PathBuf>>,
        excludes: Vec<String>,
        max_file_bytes: u64,
        full_rebuild_min_interval_ms: u64,
        activity_config: IndexActivityConfig,
        persistent_path: Option<PathBuf>,
        stt_config: SttConfig,
        ocr_config: OcrConfig,
    ) -> Self {
        Self::start_with_guard(
            roots,
            excludes,
            max_file_bytes,
            full_rebuild_min_interval_ms,
            RebuildGuardConfig::default(),
            activity_config,
            persistent_path,
            stt_config,
            ocr_config,
        )
    }

    pub fn start_with_guard(
        roots: BTreeMap<String, Vec<PathBuf>>,
        excludes: Vec<String>,
        max_file_bytes: u64,
        full_rebuild_min_interval_ms: u64,
        rebuild_guard: RebuildGuardConfig,
        activity_config: IndexActivityConfig,
        persistent_path: Option<PathBuf>,
        stt_config: SttConfig,
        ocr_config: OcrConfig,
    ) -> Self {
        let startup_began = SystemTime::now();
        let source_policy = match activity_config
            .source_manifest
            .as_ref()
            .map(|path| SourcePolicy::load(path, &roots))
            .transpose()
        {
            Ok(policy) => policy.map(Arc::new),
            Err(error) => {
                let manager = Self::disabled();
                if let Ok(mut state) = manager.snapshot.write() {
                    state.state = IndexState::Degraded;
                    state.last_error = Some(format!("source-only indexing refused: {error}"));
                }
                return manager;
            }
        };
        if source_policy.is_some() && persistent_path.is_none() {
            let manager = Self::disabled();
            if let Ok(mut state) = manager.snapshot.write() {
                state.state = IndexState::Degraded;
                state.last_error = Some("source-only manifest requires a persistent index".into());
            }
            return manager;
        }
        let snapshot = Arc::new(RwLock::new(IndexSnapshot {
            state: IndexState::Building,
            ..Default::default()
        }));
        let state = Arc::clone(&snapshot);
        let candidates = Arc::new(RwLock::new(BTreeMap::new()));
        let candidate_state = Arc::clone(&candidates);
        let ready_roots = Arc::new(RwLock::new(BTreeSet::new()));
        let ready_root_state = Arc::clone(&ready_roots);
        let had_persistent_index = persistent_path
            .as_ref()
            .and_then(|path| fs::metadata(path).ok())
            .is_some_and(|metadata| metadata.len() > 0);
        let mut wal = None;
        let mut persistent =
            persistent_path.and_then(|path| {
                match PersistentIndex::open_for_service(path.clone()) {
                    Ok((index, connection)) => {
                        wal = Some(connection);
                        Some(index)
                    }
                    Err(error) => {
                        if let Ok(mut current) = state.write() {
                            current.state = IndexState::Degraded;
                            current.last_error =
                                Some(format!("open persistent index {}: {error}", path.display()));
                        }
                        None
                    }
                }
            });
        if let Some(policy) = source_policy {
            let result = persistent
                .as_mut()
                .ok_or_else(|| "source-only persistent index unavailable".to_owned())
                .and_then(|index| {
                    index.source_policy = Some(Arc::clone(&policy));
                    index.prune_except(&policy.files)?;
                    let connection = index.connection()?;
                    // Re-evaluate newly admitted files on restart, independent of
                    // the ordinary weekly full-rebuild marker.
                    connection
                        .execute(
                            "DELETE FROM grepmesh_metadata WHERE key='last_full_rebuild_ms'",
                            [],
                        )
                        .map_err(|e| e.to_string())?;
                    let (pending, _) = index.load_pending_ocr()?;
                    for path in pending.into_iter().filter(|path| !policy.allows_file(path)) {
                        index.ack_pending_ocr(&path)?;
                    }
                    Ok(())
                });
            if let Err(error) = result {
                let manager = Self::disabled();
                if let Ok(mut current) = manager.snapshot.write() {
                    current.state = IndexState::Degraded;
                    current.last_error =
                        Some(format!("source-only index preparation failed: {error}"));
                }
                return manager;
            }
        }
        let background_io = Arc::new(BackgroundIo::new(
            activity_config.background_read_bytes_per_second,
            activity_config.background_io_pressure_path.clone(),
        ));
        if let Some(index) = &mut persistent {
            index.background_io = Some(Arc::clone(&background_io));
        }
        let worker_io = Arc::clone(&background_io);
        let persistent_state = persistent.clone();
        let limits =
            crate::media_limits::Limits::new(&ocr_config, &Default::default(), &stt_config);
        let walk_stt = SttEngine::with_limits(stt_config.clone(), limits);
        let stt = SttEngine::with_limits(stt_config, limits);
        let ocr = OcrEngine::with_limits(ocr_config, limits).map(Arc::new);
        let pending_store_error = match (ocr.as_ref(), persistent.as_ref()) {
            (Some(ocr), Some(index)) => ocr.attach_pending_store(index.clone()).err(),
            (Some(ocr), None) if ocr.is_mesh() => Some("durable OCR queue is unavailable".into()),
            _ => None,
        };
        let manager_ocr = ocr.clone();
        // Rows that already exist are the service. Readiness never waits for a
        // walk, a cache repair or the OCR queue; only a new database builds.
        let configured_roots = ordered_roots(&roots).into_iter().collect::<BTreeSet<_>>();
        let indexed_at_start = persistent_state.as_ref().and_then(|index| {
            configured_roots
                .iter()
                .any(|root| {
                    index
                        .connection()
                        .and_then(|connection| indexed_root_has_documents(&connection, root))
                        .unwrap_or(false)
                })
                .then_some(())
        });
        // Counting rows is a full scan: on a cold 70 GB index it takes many
        // minutes, so readiness is published first and the count follows.
        if indexed_at_start.is_some() {
            serve_existing_roots(&ready_root_state, &state, &configured_roots, || None);
        }
        thread::spawn(move || {
            if let (Some(index), Some(c)) = (&persistent_state, wal) {
                // A default FTS flush can merge hundreds of pages while intake waits.
                let configured = index.write_lease().and_then(|_lease| {
                    PersistentIndex::schedule_fts_merges(&c).map_err(|e| e.to_string())
                });
                if let Err(error) = configured {
                    tracing::warn!(%error, "could not switch FTS to incremental maintenance");
                }
                let scope = provenance::Scope::new(
                    configured_roots.iter().cloned().collect(),
                    &excludes,
                    &activity_config.metadata_only_globs,
                    index.source_policy.clone(),
                )
                .ok();
                index.start_fts_maintenance(c, scope);
            }
            let index_storage_path = persistent_state.as_ref().map(|index| index.path.clone());
            let mut directory_activity = persistent_state
                .as_ref()
                .map(|index| {
                    load_activity_guard(
                        &index.activity_guard_path(),
                        &roots,
                        &activity_config,
                        had_persistent_index,
                    )
                })
                .unwrap_or_default();
            if let Ok(mut current) = state.write() {
                current.directory_activity = directory_activity_snapshot(&directory_activity);
            }
            let (events, rx) = mpsc::sync_channel(1);
            let pending_event_paths =
                Arc::new(Mutex::new(BTreeMap::<PathBuf, PendingIndexEvent>::new()));
            let watcher_pending_paths = Arc::clone(&pending_event_paths);
            let queue = Arc::new(Mutex::new(None));
            let intake_index = persistent_state.clone();
            let intake = intake_index
                .clone()
                .map(|index| event_queue::intake(index, queue.clone(), events.clone()));
            let watched_index_storage_path = index_storage_path.clone();
            let watch_roots = ordered_roots(&roots);
            let watch_excludes = compile_excludes(&excludes).unwrap_or_default();
            let callback_roots = watch_roots.clone();
            let callback_excludes = watch_excludes.clone();
            let callback_source_policy = persistent_state
                .as_ref()
                .and_then(|index| index.source_policy.clone());
            #[cfg(target_os = "linux")]
            let watch_source_policy = callback_source_policy.clone();
            #[cfg(target_os = "linux")]
            let watch_percent = activity_config.linux_watch_budget_percent;
            let (watch_events, watch_rx) = mpsc::sync_channel(MAX_WATCH_RECOVERY_UNITS);
            let watch_state = Arc::clone(&state);
            let recovery_index = persistent_state.clone();
            let watch_io = Arc::clone(&worker_io);
            let cache_index = index_storage_path.clone();
            let audit_since = had_persistent_index.then_some(startup_began);
            let (watch_initialized, watch_initialization) = mpsc::channel();
            thread::spawn(move || {
                let interrupted_audit = if let Some(index) =
                    recovery_index.as_ref().filter(|_| audit_since.is_some())
                {
                    loop {
                        match retry_sqlite_write(|| index.begin_startup_watch_audit()) {
                            Ok(interrupted) => break interrupted,
                            Err(error) => {
                                tracing::error!(%error, "cannot arm startup watch audit; retrying");
                                thread::sleep(RECONCILE_TICK);
                            }
                        }
                    }
                } else {
                    false
                };
                let finish_startup = |needs_recovery: bool,
                                      startup: Option<StartupWatch<'_>>,
                                      refresh_cache| {
                    let needs_recovery = needs_recovery || interrupted_audit;
                    if let Some(startup) = startup.filter(|s| refresh_cache || s.previous.changed())
                    {
                        if let Err(error) = startup.discovered.save(startup.index, &watch_io) {
                            tracing::warn!(%error, "could not save index watch directory cache");
                        }
                    }
                    let _ = watch_initialized.send(needs_recovery);
                };
                let gap = || {
                    if let Ok(mut snapshot) = watch_state.write() {
                        snapshot.maintenance.record_watch_coverage("partial");
                        snapshot.maintenance.inaccessible_paths += 1;
                    }
                };
                let watcher: RecommendedWatcher = match notify::recommended_watcher(
                    move |event: notify::Result<notify::Event>| {
                        if event.as_ref().map_or(true, |event| event.need_rescan()) {
                            if let Some(tx) = &intake {
                                tx.recover();
                            }
                        }
                        if let Ok(event) = event {
                            let new_subtree = new_subtree_event(event.kind);
                            let renamed =
                                matches!(event.kind, EventKind::Modify(ModifyKind::Name(_)));
                            let rename_target = matches!(
                                event.kind,
                                EventKind::Modify(ModifyKind::Name(RenameMode::Both))
                            )
                            .then(|| event.paths.last().cloned())
                            .flatten();
                            let paths = event
                                .paths
                                .into_iter()
                                .filter(|path| {
                                    callback_source_policy.as_ref().is_none_or(|policy| {
                                        policy.files.contains(path)
                                            || policy.directories.contains(path)
                                    }) && !watched_index_storage_path.as_ref().is_some_and(
                                        |index_path| is_index_storage_path(path, index_path),
                                    ) && callback_roots
                                        .iter()
                                        .filter(|root| path.starts_with(root))
                                        .max_by_key(|root| root.components().count())
                                        .is_some_and(|root| {
                                            !excluded(path, root, &callback_excludes)
                                                && (!cfg!(target_os = "macos")
                                                    || !path
                                                        .ancestors()
                                                        .skip(1)
                                                        .take_while(|p| p.starts_with(root))
                                                        .any(|p| {
                                                            excluded(p, root, &callback_excludes)
                                                        }))
                                        })
                                })
                                .collect::<Vec<_>>();
                            let paired = (rename_target.is_some() && paths.len() == 2)
                                .then(|| paths[0].clone());
                            for path in paths {
                                let is_target =
                                    rename_target.as_ref().is_none_or(|target| target == &path);
                                let target = new_subtree && is_target;
                                let is_dir = target
                                    .then(|| path.metadata().ok().map(|m| m.is_dir()))
                                    .flatten();
                                let subtree = needs_subtree_scan(target, is_dir)
                                    || matches!(
                                        event.kind,
                                        EventKind::Remove(notify::event::RemoveKind::Folder)
                                    )
                                    || (!is_target
                                        && paired.as_ref() == Some(&path)
                                        && rename_target.as_ref().is_some_and(|p| p.is_dir()));
                                if is_dir == Some(true) {
                                    if let Err(error) = watch_events.try_send(path.clone()) {
                                        if let Some(tx) = &intake {
                                            tx.recover();
                                        }
                                        tracing::error!(path = %path.display(), error = %error, "queue new GrepMesh watch failed");
                                    }
                                }
                                let source = if is_target { paired.clone() } else { None };
                                if let Some(tx) = &intake {
                                    if tx
                                        .send_from((path.clone(), subtree, renamed), source.clone())
                                        .is_ok()
                                    {
                                        continue;
                                    }
                                }
                                let mut pending = watcher_pending_paths
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner());
                                if intake.is_some()
                                    && pending.len() >= 4096
                                    && !pending.contains_key(&path)
                                {
                                    // send_from has already signalled durable recovery for the overflow.
                                    continue;
                                }
                                let event = pending.entry(path).or_default();
                                if source.is_some() {
                                    event.source = source;
                                }
                                event.count = event.count.saturating_add(1);
                                event.new_subtree |= subtree;
                                event.renamed |= renamed;
                                let _ = events.try_send(());
                            }
                        }
                    },
                ) {
                    Ok(watcher) => watcher,
                    Err(error) => {
                        tracing::error!(error = %error, "create GrepMesh watcher failed");
                        gap();
                        finish_startup(true, None, false);
                        return;
                    }
                };
                let startup = cache_index.as_deref().map(|index| StartupWatch {
                    index,
                    previous: watch_cache::WatchCache::load(index, &watch_io),
                    discovered: watch_cache::WatchCache::default(),
                    audit_since,
                    dirty: false,
                });
                #[cfg(target_os = "linux")]
                watch_budget::run(
                    watcher,
                    watch_rx,
                    watch_budget::Settings {
                        roots: watch_roots,
                        excludes: watch_excludes,
                        source: watch_source_policy.as_deref(),
                        state: &watch_state,
                        percent: watch_percent,
                        scan_interval_ms: full_rebuild_min_interval_ms,
                        io: &watch_io,
                    },
                    startup,
                    finish_startup,
                );

                #[cfg(not(target_os = "linux"))]
                {
                    let mut watcher = watcher;
                    let mut startup = startup;
                    let mut missing = VecDeque::new();
                    let mut register = |path: &Path, mode| {
                        watch_with_capacity_retry(path, |p| watcher.watch(p, mode), || {}).or_else(
                            |e| {
                                if matches!(e.kind, notify::ErrorKind::MaxFilesWatch) {
                                    missing.push_back((
                                        path.to_owned(),
                                        mode == RecursiveMode::Recursive,
                                    ));
                                    gap();
                                    Ok(())
                                } else {
                                    Err(e)
                                }
                            },
                        )
                    };
                    let mut recursive_roots = BTreeSet::new();
                    for root in &watch_roots {
                        for (path, error) in register_root_backend(
                            root,
                            &watch_excludes,
                            cfg!(target_os = "macos"),
                            |path, mode| {
                                register(path, mode)?;
                                if mode == RecursiveMode::Recursive {
                                    recursive_roots.insert(root.clone());
                                }
                                Ok(())
                            },
                            Some(&watch_io),
                            startup.as_mut(),
                        ) {
                            tracing::error!(root = %root.display(), path = %path.display(), error = ?error, "watch GrepMesh root failed");
                            gap();
                        }
                    }
                    let incomplete = watch_state
                        .read()
                        .map(|snapshot| snapshot.maintenance.inaccessible_paths > 0)
                        .unwrap_or(true);
                    finish_startup(
                        incomplete || startup.as_ref().is_some_and(|s| s.dirty),
                        startup,
                        false,
                    );
                    if let Ok(mut snapshot) = watch_state.write() {
                        if snapshot.maintenance.watch_coverage.is_none() {
                            snapshot.maintenance.record_watch_coverage("complete");
                        }
                    }
                    let mut delay = Duration::from_secs(1);
                    let mut next_retry = Instant::now();
                    loop {
                        if !missing.is_empty() && Instant::now() >= next_retry {
                            let restored =
                                retry_watch_page(&mut missing, 128, |path, recursive| {
                                    let mode = if recursive {
                                        RecursiveMode::Recursive
                                    } else {
                                        RecursiveMode::NonRecursive
                                    };
                                    match fs::symlink_metadata(path) {
                                        Ok(m) if m.is_dir() && !recursive => watch_roots
                                            .iter()
                                            .filter(|root| path.starts_with(root))
                                            .max_by_key(|root| root.components().count())
                                            .is_some_and(|root| {
                                                restore_watch(
                                                    path,
                                                    root,
                                                    &watch_excludes,
                                                    &mut |p| watcher.watch(p, mode),
                                                    Some(&watch_io),
                                                )
                                            }),
                                        Ok(m) if m.is_dir() => watcher.watch(path, mode).is_ok(),
                                        Err(e) => e.kind() == ErrorKind::NotFound,
                                        _ => true,
                                    }
                                });
                            if restored > 0 {
                                if let Some(index) = &recovery_index {
                                    if let Err(error) =
                                        retry_sqlite_write(|| index.request_watch_recovery())
                                    {
                                        tracing::error!(%error, "watch recovery request failed");
                                    }
                                }
                                if let Ok(mut state) = watch_state.write() {
                                    state.maintenance.inaccessible_paths = state
                                        .maintenance
                                        .inaccessible_paths
                                        .saturating_sub(restored);
                                    if state.maintenance.inaccessible_paths == 0 {
                                        state.maintenance.record_watch_coverage("complete");
                                    }
                                }
                                delay = Duration::from_millis(100);
                            }
                            next_retry = Instant::now() + delay;
                            delay =
                                (delay * 2).clamp(Duration::from_secs(1), Duration::from_secs(30));
                        }
                        let path = if missing.is_empty() {
                            let Ok(path) = watch_rx.recv() else { break };
                            path
                        } else {
                            match watch_rx
                                .recv_timeout(next_retry.saturating_duration_since(Instant::now()))
                            {
                                Ok(path) => path,
                                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                            }
                        };
                        if recursive_roots.iter().any(|root| path.starts_with(root)) {
                            continue;
                        }
                        if let Some(root) = watch_roots
                            .iter()
                            .filter(|root| path.starts_with(root))
                            .max_by_key(|root| root.components().count())
                        {
                            for (path, error) in register_watch_subtree(
                                &path,
                                root,
                                &watch_excludes,
                                &mut |path| match watcher.watch(path, RecursiveMode::NonRecursive) {
                                    Err(error)
                                        if matches!(
                                            error.kind,
                                            notify::ErrorKind::MaxFilesWatch
                                        ) =>
                                    {
                                        missing.push_back((path.to_owned(), false));
                                        gap();
                                        if missing.len() == 1 {
                                            if let Some(index) = &recovery_index {
                                                let _ = index.request_watch_recovery();
                                            }
                                        }
                                        Ok(())
                                    }
                                    result => result,
                                },
                                Some(&watch_io),
                            ) {
                                tracing::error!(root = %root.display(), path = %path.display(), error = ?error, "watch new GrepMesh subtree failed");
                                gap();
                                if let Some(index) = &recovery_index {
                                    let _ = index.request_watch_recovery();
                                }
                            }
                        }
                    }
                }
            });
            // Count outside the event thread; reconciliation repairs missing fingerprints.
            if let Some(index) = persistent_state
                .clone()
                .filter(|_| indexed_at_start.is_some())
            {
                let state = Arc::clone(&state);
                thread::spawn(move || {
                    publish_indexed_files(
                        &state,
                        || index.sample_document_count(),
                        || thread::sleep(Duration::from_secs(1)),
                    )
                });
            }
            // OCR owns its queue and its threads; it never holds up reconciliation.
            if let (Some(ocr), Some(index)) = (ocr.clone(), persistent_state.clone()) {
                let (roots, excludes, activity_config) =
                    (roots.clone(), excludes.clone(), activity_config.clone());
                thread::spawn(move || {
                    let (wake, ready) = mpsc::sync_channel(1);
                    ocr.register_retry_worker(wake.clone());
                    let mut running = BTreeMap::<PathBuf, thread::JoinHandle<()>>::new();
                    loop {
                        let finished: Vec<_> = running
                            .iter()
                            .filter(|(_, task)| task.is_finished())
                            .map(|(path, _)| path.clone())
                            .collect();
                        for path in finished {
                            if running.remove(&path).expect("running task").join().is_err() {
                                tracing::warn!(input = %path.display(), "OCR retry panicked; durable input remains pending");
                            }
                        }
                        if let (Some(ocr), Some(index)) = (Some(&ocr), Some(&index)) {
                            let metadata_matcher =
                                compile_excludes(&activity_config.metadata_only_globs).ok();
                            let ignored_matcher = compile_excludes(&excludes).ok();
                            let configured = ordered_roots(&roots);
                            let cleanup = ocr.metadata_retry_paths(64, |path| {
                                !running.contains_key(path)
                                    && configured
                                        .iter()
                                        .filter(|root| path.starts_with(root))
                                        .max_by_key(|root| root.components().count())
                                        .is_some_and(|root| {
                                            ignored_matcher.as_ref().is_some_and(|matcher| {
                                                excluded(path, root, matcher)
                                            }) || metadata_matcher.as_ref().is_some_and(|matcher| {
                                                excluded(path, root, matcher)
                                            })
                                        })
                            });
                            for path in cleanup {
                                retry_ocr_path(
                                    &path,
                                    &roots,
                                    &excludes,
                                    &activity_config,
                                    max_file_bytes,
                                    None,
                                    ocr,
                                    index,
                                );
                            }
                            let active = running.keys().cloned().collect();
                            let retry = ocr.take_retry_paths_excluding(
                                crate::compute_client::MAX_PARALLEL_OCR
                                    .saturating_sub(running.len()),
                                &active,
                            );
                            for path in retry {
                                let Some(path_lease) = Arc::clone(&ocr).claim_retry(&path) else {
                                    continue;
                                };
                                let (
                                    job_roots,
                                    job_excludes,
                                    job_activity,
                                    job_ocr,
                                    job_index,
                                    job_path,
                                ) = (
                                    roots.clone(),
                                    excludes.clone(),
                                    activity_config.clone(),
                                    Arc::clone(ocr),
                                    index.clone(),
                                    path.clone(),
                                );
                                match thread::Builder::new()
                                    .name("grepmesh-ocr-retry".into())
                                    .spawn(move || {
                                        let _path_lease = path_lease;
                                        retry_ocr_path(
                                            &job_path,
                                            &job_roots,
                                            &job_excludes,
                                            &job_activity,
                                            max_file_bytes,
                                            None,
                                            &job_ocr,
                                            &job_index,
                                        );
                                    }) {
                                    Ok(task) => {
                                        running.insert(path, task);
                                    }
                                    Err(error) => {
                                        tracing::warn!(error = %error, "OCR retry thread unavailable; input retained")
                                    }
                                }
                            }
                            ocr.clear_overflow_if_drained();
                        }
                        let delay = ocr.retry_poll_interval().max(Duration::from_secs(1));
                        if delay > Duration::from_secs(1) {
                            let _ = ready.recv_timeout(delay);
                        } else {
                            thread::sleep(delay);
                        }
                    }
                });
            }
            // Reconciliation checks the roots slowly on its own worker and never
            // withdraws readiness while it runs.
            if let Some(index) = persistent_state.clone() {
                let metrics = Arc::downgrade(&state);
                let db = index.path.clone();
                thread::spawn(move || {
                    let mut queue = backlog_sample::BacklogSampler::default();
                    while let Some(snapshot) = metrics.upgrade() {
                        let metrics_db = Connection::open_with_flags(
                            &db,
                            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                        )
                        .ok();
                        let gaps = metrics_db.as_ref().and_then(|c| {
                            c.query_row("SELECT count(*) FROM grepmesh_scan_skipped", [], |r| {
                                r.get::<_, usize>(0)
                            })
                            .ok()
                        });
                        // Exact event backlog counts belong to this periodic worker,
                        // not the hot path that drains 16 jobs per page.
                        let backlog = metrics_db
                            .as_ref()
                            .and_then(|c| queue.sample(c, Instant::now));
                        let failed = metrics_db.and_then(|c| {
                            c.query_row(
                                "SELECT count(*) FROM grepmesh_ocr_attempts WHERE failures >= 4",
                                [],
                                |r| r.get(0),
                            )
                            .ok()
                        });
                        if let Ok(mut current) = snapshot.write() {
                            current.maintenance.ocr_failed = failed;
                            event_queue::publish_backlog(&mut current, backlog);
                            if let Some(n) = gaps {
                                current.maintenance.scan_gaps = n;
                            }
                        }
                        drop(snapshot);
                        thread::sleep(Duration::from_secs(60));
                    }
                });
                let job = ReconcileJob {
                    roots: roots.clone(),
                    excludes: excludes.clone(),
                    activity_config: activity_config.clone(),
                    max_file_bytes,
                    rebuild_interval_ms: full_rebuild_min_interval_ms,
                    rebuild_guard,
                    initial_delay: indexed_at_start
                        .map(|_| activity_quiet_delay(&directory_activity, unix_time_ms()))
                        .unwrap_or_default(),
                    serving_existing: indexed_at_start.is_some(),
                };
                let (state, candidates, ready_roots) = (
                    Arc::clone(&state),
                    Arc::clone(&candidate_state),
                    Arc::clone(&ready_root_state),
                );
                let ocr = ocr.clone();
                thread::spawn(move || {
                    let needs_recovery = watch_initialization.recv().unwrap_or(true);
                    if needs_recovery || had_persistent_index {
                        // Hand off the latch to the scan journal before it can
                        // resume an older generation that missed the startup edit.
                        while let Err(error) =
                            retry_sqlite_write(|| index.finish_startup_watch_audit(needs_recovery))
                        {
                            tracing::error!(%error, "persist startup watch recovery failed; retrying");
                            thread::sleep(RECONCILE_TICK);
                        }
                    }
                    // Acknowledge only after finish_startup_watch_audit commits.
                    // The snapshot lock orders this acknowledgement with every
                    // platform's coverage update, including budget rebalances.
                    if let Ok(mut snapshot) = state.write() {
                        snapshot.maintenance.finish_watch_audit();
                    }
                    reconcile_loop(
                        job,
                        index,
                        walk_stt.as_ref(),
                        ocr.as_deref(),
                        &state,
                        &candidates,
                        &ready_roots,
                    );
                });
            } else {
                // A first in-memory build still needs the watches in place.
                if watch_initialization.recv().is_ok() {
                    if let Ok(mut snapshot) = state.write() {
                        snapshot.maintenance.finish_watch_audit();
                    }
                }
            }
            let mut activity_guard_path = None;
            let mut pending = persistent_state.is_none();
            let mut draining = false;
            let mut sweep_cursor = 0;
            #[cfg(target_os = "linux")]
            let _sweeping = persistent_state
                .clone()
                .map(|index| deleted_paths::spawn(index, ordered_roots(&roots)));
            let mut cursors = DirectoryCursors::new();
            let mut hot_batches = HotBatches::new();
            let mut generation = 0;
            let mut next_memory_scan = None;
            let memory_scan_interval =
                Duration::from_millis(full_rebuild_min_interval_ms.clamp(1_000, 604_800_000));
            loop {
                // Drain durable events during the audit, but do not replace the
                // activity guard yet: that would change the audited directory's
                // timestamp. Persist the latest activity on this worker afterward.
                let guard_pending = startup_window::activity_guard_pending(
                    activity_guard_path.is_some(),
                    persistent_state.is_some(),
                );
                let audit_finished = guard_pending
                    && state
                        .read()
                        .is_ok_and(|snapshot| snapshot.maintenance.startup_watch_audit_finished);
                if startup_window::publish_activity_guard(guard_pending, audit_finished) {
                    if let Some(index) = &persistent_state {
                        let path = index.activity_guard_path();
                        if let Err(error) = save_initial_activity_guard(
                            &path,
                            &directory_activity,
                            &activity_config,
                        ) {
                            tracing::error!(%error, "persist initial index activity guard failed");
                        }
                        activity_guard_path = Some(path);
                    }
                }
                // Without a durable index the in-memory candidates are the index.
                if persistent_state.is_none()
                    && (pending || next_memory_scan.is_some_and(|due| Instant::now() >= due))
                {
                    pending = !rebuild_index(
                        &roots,
                        &excludes,
                        max_file_bytes,
                        stt.as_ref(),
                        ocr.as_deref(),
                        &activity_config,
                        RebuildState {
                            snapshot: &state,
                            candidates: &candidate_state,
                            ready_roots: &ready_root_state,
                            persistent: None,
                            serving_existing: false,
                            background_io: Some(&worker_io),
                        },
                        None,
                        &mut generation,
                    );
                    if cfg!(target_os = "linux") {
                        next_memory_scan = Some(
                            Instant::now()
                                + if pending {
                                    Duration::from_secs(30).min(memory_scan_interval)
                                } else {
                                    memory_scan_interval
                                },
                        );
                    }
                }
                let hot_deadline = next_hot_deadline(&hot_batches);
                // A full durable page already waited for debounce. Drain the next page now.
                let continuing = std::mem::take(&mut draining);
                let wake = if continuing {
                    Err(mpsc::RecvTimeoutError::Timeout)
                } else if persistent_state.is_some() {
                    rx.recv_timeout(Duration::from_secs(2))
                } else if let Some(deadline) =
                    hot_deadline.into_iter().chain(next_memory_scan).min()
                {
                    rx.recv_timeout(deadline.saturating_duration_since(Instant::now()))
                } else if pending {
                    rx.recv_timeout(Duration::from_secs(30))
                } else {
                    rx.recv().map_err(|_| mpsc::RecvTimeoutError::Disconnected)
                };
                if matches!(wake, Err(mpsc::RecvTimeoutError::Disconnected)) {
                    if let Some(deadline) = hot_deadline {
                        thread::sleep(deadline.saturating_duration_since(Instant::now()));
                    } else if persistent_state.is_some() {
                        break;
                    } else {
                        pending = true;
                        thread::sleep(Duration::from_secs(30));
                    }
                }
                if wake.is_ok() || hot_deadline.is_some() || persistent_state.is_some() {
                    worker_io.wait_for_pressure();
                    let batch_start = Instant::now();
                    let normal = batch_start + Duration::from_secs(2);
                    let debounce_deadline = hot_deadline.map_or(normal, |due| due.min(normal));
                    if wake.is_ok() {
                        while let Some(remaining) =
                            debounce_deadline.checked_duration_since(Instant::now())
                        {
                            match rx.recv_timeout(remaining) {
                                Ok(()) => continue,
                                Err(_) => break,
                            }
                        }
                    }
                    let event_batch = pending_event_paths
                        .lock()
                        .map(|mut pending| {
                            if persistent_state.is_none() {
                                return std::mem::take(&mut *pending);
                            }
                            let page = (0..256).map_while(|_| pending.pop_first()).collect();
                            draining |= !pending.is_empty();
                            page
                        })
                        .unwrap_or_default();
                    let mut event_batch = event_batch
                        .into_iter()
                        .filter(|(path, _)| {
                            !index_storage_path
                                .as_ref()
                                .is_some_and(|index_path| is_index_storage_path(path, index_path))
                        })
                        .collect::<BTreeMap<_, _>>();
                    let mut jobs = BTreeMap::new();
                    let mut sweep = BTreeMap::new();
                    if let Some(index) = persistent_state.as_ref() {
                        let staged = {
                            let now = unix_time_ms();
                            event_queue::stage(index, &queue, &mut event_batch, now).and_then(|c| {
                                let cutoff = if continuing {
                                    now.saturating_sub(2_000)
                                } else {
                                    now
                                };
                                let page = event_queue::read_drain_page(
                                    &c,
                                    cutoff,
                                    activity_config.hot_debounce_ms,
                                    continuing,
                                    sweep_cursor,
                                )
                                .map_err(|e| e.to_string())?;
                                sweep = page.sweep;
                                sweep_cursor = page.next_sweep_cursor;
                                Ok(page.candidates)
                            })
                        };
                        match staged {
                            Ok(batch) => {
                                // Probe candidate paths only after releasing the queue lock.
                                jobs = event_queue::select_page(batch);
                                if jobs.values().any(|j| j.event.renamed) {
                                    if let Err(error) = rename::apply(
                                        index,
                                        &mut jobs,
                                        &roots,
                                        &excludes,
                                        &activity_config,
                                    ) {
                                        tracing::warn!(%error,"rename transaction failed; retaining events");
                                        continue;
                                    }
                                }
                                event_batch = jobs
                                    .iter()
                                    .map(|(p, j)| (p.clone(), j.event.clone()))
                                    .collect();
                            }
                            Err(error) => {
                                tracing::error!(%error,"durable event queue unavailable");
                                if let Ok(mut pending) = pending_event_paths.lock() {
                                    for (path, event) in event_batch {
                                        let e = pending.entry(path).or_default();
                                        if e.source.is_none() {
                                            e.source = event.source;
                                        }
                                        e.count = e.count.saturating_add(event.count);
                                        e.renamed |= event.renamed;
                                        e.new_subtree |= event.new_subtree;
                                    }
                                }
                                continue;
                            }
                        }
                    }
                    if event_batch.is_empty() && hot_batches.is_empty() {
                        continue;
                    }
                    let new_subtrees = jobs
                        .iter()
                        .filter(|(path, job)| job.event.new_subtree && path.is_dir())
                        .map(|(path, job)| (path.clone(), job.version))
                        .collect::<BTreeMap<_, _>>();
                    let now_ms = unix_time_ms();
                    let immediate = event_batch
                        .iter()
                        .filter(|(path, e)| {
                            e.renamed
                                || jobs.get(*path).is_some_and(|job| {
                                    job.created.saturating_add(activity_config.hot_debounce_ms)
                                        <= now_ms
                                })
                        })
                        .map(|(p, _)| p.clone())
                        .collect::<BTreeSet<_>>();
                    let event_counts = event_batch
                        .into_iter()
                        .map(|(path, event)| (path, event.count))
                        .collect::<BTreeMap<_, _>>();
                    let changed_paths = event_counts.keys().cloned().collect::<BTreeSet<_>>();
                    if let Some(index) = persistent_state.as_ref() {
                        let completed = reconcile_event_paths(
                            &changed_paths,
                            &event_counts,
                            &roots,
                            &excludes,
                            &activity_config,
                            &mut directory_activity,
                            &state,
                            max_file_bytes,
                            stt.as_ref(),
                            ocr.as_deref(),
                            index,
                            activity_guard_path.as_deref(),
                            Some(EventSchedule {
                                batches: &mut hot_batches,
                                started: batch_start,
                                immediate: &immediate,
                                jobs: &jobs,
                            }),
                        );
                        let expanded = reconcile_new_subtrees(
                            &new_subtrees,
                            &roots,
                            &excludes,
                            &activity_config,
                            index,
                            &mut cursors,
                        );
                        // Only the durable queue may release a delayed version for extraction.
                        let delayed = std::mem::take(&mut hot_batches)
                            .into_values()
                            .flat_map(|(_, paths)| paths)
                            .collect::<BTreeSet<_>>();
                        let full_page = event_queue::has_backlog(&jobs);
                        let outcomes = jobs
                            .into_iter()
                            .map(|(path, job)| {
                                use event_queue::Outcome;
                                if !new_subtrees.contains_key(&path) {
                                    cursors.remove(&job.version);
                                }
                                let outcome = if cursors.contains_key(&job.version) {
                                    Outcome::Deferred(job.created)
                                } else if expanded.contains(&path)
                                    || (!new_subtrees.contains_key(&path)
                                        && (completed.contains(&path)
                                            || (!job.event.new_subtree && path.is_dir())))
                                {
                                    Outcome::Done
                                } else if delayed.contains(&path) {
                                    Outcome::Deferred(
                                        job.created.saturating_add(activity_config.hot_debounce_ms),
                                    )
                                } else {
                                    Outcome::Retry
                                };
                                (path, job.version, outcome)
                            })
                            .collect::<Vec<_>>();
                        let missing = if sweep.is_empty() {
                            Vec::new()
                        } else {
                            let aliases = roots
                                .values()
                                .flatten()
                                .filter_map(|root| {
                                    fs::canonicalize(root).ok().filter(|p| p != root)
                                })
                                .collect::<Vec<_>>();
                            event_queue::missing_versions(sweep, &aliases)
                        };
                        if let Err(error) = event_queue::complete(
                            index,
                            &queue,
                            &outcomes,
                            &missing,
                            unix_time_ms(),
                        ) {
                            tracing::error!(%error,"event queue completion failed");
                        } else {
                            draining |=
                                full_page || new_subtrees.values().any(|v| cursors.contains_key(v));
                        }
                    }
                    pending = persistent_state.is_none();
                }
            }
        });
        Self {
            snapshot,
            candidates,
            ready_roots,
            persistent,
            enabled: true,
            ocr: manager_ocr,
            pending_store_error,
            background_io: Some(background_io),
        }
    }

    pub fn status(&self) -> IndexSnapshot {
        let mut snapshot = self
            .snapshot
            .read()
            .map(|s| s.clone())
            .unwrap_or(IndexSnapshot {
                state: IndexState::Degraded,
                ..Default::default()
            });
        if let Some(index) = self.persistent.as_ref() {
            let mut wal = index.path.as_os_str().to_owned();
            wal.push("-wal");
            snapshot.db_bytes = fs::metadata(&index.path).ok().map(|m| m.len());
            snapshot.wal_bytes = fs::metadata(wal).ok().map(|m| m.len());
            snapshot.free_disk_bytes = crate::rebuild_guard::free_bytes(&index.path);
        }
        if snapshot.state != IndexState::Building {
            snapshot.current_path = None;
        }
        snapshot.maintenance.background_io_paused = self
            .background_io
            .as_ref()
            .is_some_and(|io| io.observed_pause());
        snapshot.maintenance.sqlite_write_retries =
            WRITE_RETRIES.load(std::sync::atomic::Ordering::Relaxed);
        snapshot.maintenance.inaccessible_paths += snapshot.maintenance.scan_gaps;
        snapshot.pending_ocr = self.ocr.as_ref().map_or(0, |ocr| ocr.queued_count());
        snapshot.search_ready = self.persistent.is_some()
            && self.ready_roots.read().is_ok_and(|ready| !ready.is_empty());
        if let Some(error) = &self.pending_store_error {
            snapshot.state = IndexState::Degraded;
            let pending = format!("attach durable OCR queue: {error}");
            snapshot.last_error = Some(match snapshot.last_error {
                Some(error) => format!("{error}; {pending}"),
                None => pending,
            });
        }
        snapshot
    }

    pub(crate) fn has_search_index(&self) -> bool {
        self.persistent.is_some()
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Only three metadata reads; polling never opens SQLite or walks roots.
    pub fn database_bytes(&self) -> Option<u64> {
        let index = self.persistent.as_ref()?;
        Some(
            ["", "-wal", "-shm"]
                .iter()
                .map(|suffix| {
                    let mut path = index.path.as_os_str().to_os_string();
                    path.push(suffix);
                    fs::metadata(PathBuf::from(path))
                        .map(|m| m.len())
                        .unwrap_or(0)
                })
                .sum(),
        )
    }

    pub fn search_text_hits(
        &self,
        query: &str,
        root: &Path,
        limit: usize,
        context_lines: usize,
        case_sensitive: bool,
    ) -> Option<Vec<IndexTextHit>> {
        self.search_text_hits_filtered(query, root, limit, context_lines, case_sensitive, &[], &[])
    }

    /// Ranked retrieval is deliberately separate from the literal reader.
    /// Only authorized paths reach `visit`; bodies never determine admission.
    /// `visit` says whether the document answers the query; with `limit` of
    /// them the weaker documents are left out.
    pub(crate) fn visit_ranked_documents(
        &self,
        terms: &[String],
        roots: &[PathBuf],
        path_globs: &[String],
        exclude_globs: &[String],
        limit: usize,
        deadline: Instant,
        mut visit: impl FnMut(PathBuf, String) -> bool,
    ) -> Result<Option<RankedIndexVisit>, String> {
        let Some(store) = self.persistent.as_ref() else {
            return Ok(None);
        };
        let connection = store.read_connection(deadline)?;
        let ready = self.ready_roots.read().map_err(|e| e.to_string())?;
        if !roots
            .iter()
            .all(|root| ready.iter().any(|r| root.starts_with(r)))
        {
            let baseline: Option<String> = connection
                .query_row(
                    "SELECT value FROM grepmesh_metadata WHERE key='last_full_rebuild_ms'",
                    [],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?;
            if baseline.is_none() {
                return Ok(None);
            }
        }
        drop(ready);
        let excludes = compile_excludes(exclude_globs).map_err(|e| e.to_string())?;
        let positive: Vec<String> = path_globs
            .iter()
            .filter(|g| !g.starts_with('!'))
            .cloned()
            .collect();
        let negative: Vec<String> = path_globs
            .iter()
            .filter_map(|g| g.strip_prefix('!').map(str::to_owned))
            .collect();
        let includes = compile_excludes(&positive).map_err(|e| e.to_string())?;
        let rejects = compile_excludes(&negative).map_err(|e| e.to_string())?;
        let budget = search_read_budget::install(&connection, deadline, |_| false)?;
        let mut complete = true;
        let result = (|| {
            let mut seen = BTreeSet::new();
            let mut bytes = 0usize;
            let mut body = connection
                .prepare(INDEXED_BODY_WITHIN_LIMIT)
                .map_err(|e| e.to_string())?;
            let words = ranked_plan::words(terms);
            let mut scopes = Vec::new();
            for root in roots {
                if indexed_root_has_documents(&connection, root)? {
                    let scope = ranked_plan::Scope::new(&root.to_string_lossy());
                    let named = ranked_plan::named_files(&connection, &words, &scope, &positive)?;
                    scopes.push(ranked_plan::ScopedRoot { root, scope, named });
                }
            }
            let mut found = 0usize;
            for question in ranked_plan::questions(&words, scopes) {
                if !question.round.is_needed(words.len(), found, limit) {
                    continue;
                }
                let (sql, arguments) = question.sql;
                let mut statement = connection.prepare(&sql).map_err(|e| e.to_string())?;
                let mut rows = statement
                    .query(rusqlite::params_from_iter(arguments))
                    .map_err(|e| e.to_string())?;
                while let Some(row) = rows.next().map_err(|e| e.to_string())? {
                    if Instant::now() >= deadline {
                        return Ok(Some(RankedIndexVisit::Limited {
                            incomplete: !complete,
                        }));
                    }
                    let id: i64 = row.get(0).map_err(|e| e.to_string())?;
                    let path = PathBuf::from(row.get::<_, String>(1).map_err(|e| e.to_string())?);
                    let root = if let [root] = question.roots.as_slice() {
                        *root
                    } else {
                        let ordinal: usize = row.get(2).map_err(|e| e.to_string())?;
                        question
                            .roots
                            .get(ordinal)
                            .copied()
                            .ok_or("invalid ranked root ordinal")?
                    };
                    let relative = path.strip_prefix(root).unwrap_or(&path);
                    let matches = |set: &GlobSet| set.is_match(&path) || set.is_match(relative);
                    if !path.starts_with(root)
                        || !store.source_allows_file(&path)
                        || excluded(&path, root, &excludes)
                        || (!positive.is_empty() && !matches(&includes))
                        || matches(&rejects)
                        || !seen.insert(id)
                    {
                        continue;
                    }
                    // A canonical source path must remain inside the admitted root.
                    let Ok(canonical) = fs::canonicalize(&path) else {
                        complete = false;
                        continue;
                    };
                    if !canonical.starts_with(root) {
                        complete = false;
                        continue;
                    }
                    if seen.len() > RANKED_DOCUMENTS || bytes >= 16 * 1024 * 1024 {
                        return Ok(Some(RankedIndexVisit::Limited {
                            incomplete: !complete,
                        }));
                    }
                    let remaining = (16 * 1024 * 1024 - bytes).min(1024 * 1024);
                    let text: Option<String> = body
                        .query_row(params![id, remaining as i64], |r| r.get(0))
                        .optional()
                        .map_err(|e| e.to_string())?;
                    let Some(text) = text else {
                        // One large document says nothing about those after it.
                        complete = false;
                        continue;
                    };
                    bytes += text.len();
                    found += usize::from(visit(path, text));
                }
            }
            Ok(Some(if complete {
                RankedIndexVisit::Complete
            } else {
                RankedIndexVisit::Incomplete
            }))
        })();
        if result.is_err() && budget.stopped() {
            return Ok(Some(RankedIndexVisit::Limited {
                incomplete: !complete,
            }));
        }
        result
    }

    pub fn search_text_hits_filtered(
        &self,
        query: &str,
        root: &Path,
        limit: usize,
        context_lines: usize,
        case_sensitive: bool,
        path_globs: &[String],
        exclude_globs: &[String],
    ) -> Option<Vec<IndexTextHit>> {
        self.search_text_hits_filtered_until(
            query,
            root,
            limit,
            context_lines,
            case_sensitive,
            path_globs,
            exclude_globs,
            Instant::now() + Duration::from_secs(2),
        )
        .ok()
        .flatten()
        .map(|page| page.hits)
    }

    pub fn search_text_hits_filtered_until(
        &self,
        query: &str,
        root: &Path,
        limit: usize,
        context_lines: usize,
        case_sensitive: bool,
        path_globs: &[String],
        exclude_globs: &[String],
        deadline: Instant,
    ) -> Result<Option<IndexedSearch>, String> {
        self.search_text_hits_preferring(
            None,
            query,
            root,
            limit,
            context_lines,
            case_sensitive,
            path_globs,
            exclude_globs,
            deadline,
        )
    }

    /// With a preference the files it names come first and what programs write last.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn search_text_hits_preferring(
        &self,
        preference: Option<&Preference>,
        query: &str,
        root: &Path,
        limit: usize,
        context_lines: usize,
        case_sensitive: bool,
        path_globs: &[String],
        exclude_globs: &[String],
        deadline: Instant,
    ) -> Result<Option<IndexedSearch>, String> {
        self.search_text_hits_and_coverage(
            preference,
            query,
            root,
            limit,
            context_lines,
            case_sensitive,
            path_globs,
            exclude_globs,
            deadline,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn search_text_hits_and_coverage(
        &self,
        preference: Option<&Preference>,
        query: &str,
        root: &Path,
        limit: usize,
        context_lines: usize,
        case_sensitive: bool,
        path_globs: &[String],
        exclude_globs: &[String],
        deadline: Instant,
        coverage: Option<&mut Option<LiveIndexCoverage>>,
    ) -> Result<Option<IndexedSearch>, String> {
        if query.as_bytes().len() < 3 || limit == 0 {
            return Ok(None);
        }
        let Some(persistent) = self.persistent.as_ref() else {
            return Ok(None);
        };
        let connection = persistent.read_connection(deadline)?;
        let root_ready = self
            .ready_roots
            .read()
            .ok()
            .is_some_and(|roots| roots.iter().any(|ready| root.starts_with(ready)));
        if !root_ready {
            let baseline: Option<String> = connection
                .query_row(
                    "SELECT value FROM grepmesh_metadata WHERE key='last_full_rebuild_ms'",
                    [],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?;
            if baseline.is_none() {
                return Ok(None);
            }
        }
        if !indexed_root_has_documents(&connection, root)? {
            return Ok(Some(IndexedSearch {
                hits: Vec::new(),
                truncated: false,
                problem: None,
            }));
        }
        let excludes = compile_excludes(exclude_globs).map_err(|e| e.to_string())?;
        let positive = path_globs
            .iter()
            .filter(|g| !g.starts_with('!'))
            .cloned()
            .collect::<Vec<_>>();
        let negative = path_globs
            .iter()
            .filter_map(|g| g.strip_prefix('!').map(str::to_owned))
            .collect::<Vec<_>>();
        let includes = compile_excludes(&positive).map_err(|e| e.to_string())?;
        let rejects = compile_excludes(&negative).map_err(|e| e.to_string())?;
        let needle = if case_sensitive {
            query.to_string()
        } else {
            query.to_lowercase()
        };
        let started = Instant::now();
        let project = preference.and_then(|preference| preference.project.as_deref());
        let is_service = |path: &Path| {
            preference.is_some()
                && crate::standing::standing(&path.to_string_lossy(), project)
                    == crate::standing::Standing::Service
        };
        // What programs write for themselves fills an answer only after a while: until then
        // the reading goes on for something better.
        let filled = Arc::new(AtomicBool::new(false));
        let prefer = preference.is_some();
        let stopped = filled.clone();
        let budget = search_read_budget::install(&connection, deadline, move |now| {
            prefer
                && stopped.load(Ordering::Relaxed)
                && crate::standing::is_patience_over(now - started)
        })?;
        let mut hits = Vec::new();
        let mut service = Vec::new();
        let service_full = std::cell::Cell::new(false);
        let mut parse_deadline = false;
        let mut candidates = BTreeSet::new();
        let mut body_complete = false;
        let visited = persistent.visit_matching_documents_with_paths(
            &connection,
            query,
            root,
            &positive,
            preference,
            deadline,
            |path| {
                if !path.starts_with(root) || excluded(path, root, &excludes) {
                    return false;
                }
                let relative = path.strip_prefix(root).unwrap_or(path);
                let matches = |set: &GlobSet| set.is_match(path) || set.is_match(relative);
                (positive.is_empty() || matches(&includes))
                    && !matches(&rejects)
                    && !(service_full.get() && is_service(path))
            },
            |path, body| {
                let list = if is_service(&path) {
                    &mut service
                } else {
                    &mut hits
                };
                let room = limit - list.len();
                let expired = || Instant::now() >= deadline;
                let (found, late) = lines_with(
                    &needle,
                    case_sensitive,
                    &path,
                    &body,
                    context_lines,
                    room,
                    expired,
                );
                list.extend(found);
                parse_deadline = late;
                service_full.set(service.len() >= limit);
                filled.store(hits.len() + service.len() >= limit, Ordering::Relaxed);
                !parse_deadline && hits.len() < limit
            },
            |id| {
                if coverage.is_some() && candidates.len() <= LIVE_CANDIDATES {
                    candidates.insert(id);
                }
            },
            &mut body_complete,
        );
        let visited = search_read_budget::classify_visit(visited, parse_deadline, budget.reason());
        let cut = hits.len() + service.len() > limit || service_full.get();
        hits.extend(service);
        hits.truncate(limit);
        if let Some(coverage) = coverage {
            if body_complete && candidates.len() <= LIVE_CANDIDATES {
                *coverage = Some(LiveIndexCoverage {
                    snapshot: connection,
                    candidates,
                    excluded: excludes,
                });
            }
        }
        use search_read_budget::Visit;
        let (truncated, problem) = match visited {
            Visit::Finished { complete } => (cut || !complete, None),
            Visit::Limited => (true, Some("indexed search budget reached".into())),
            Visit::Failed(problem) if hits.is_empty() => return Err(problem),
            Visit::Failed(problem) => (cut, Some(problem)),
        };
        Ok(Some(IndexedSearch {
            hits,
            truncated,
            problem,
        }))
    }

    pub fn candidate_paths(&self, query: &str, root: &Path) -> Option<Vec<PathBuf>> {
        if !self
            .ready_roots
            .read()
            .ok()
            .is_some_and(|roots| roots.iter().any(|ready| root.starts_with(ready)))
        {
            return None;
        }
        let grams = trigrams(&query.to_ascii_lowercase());
        if grams.is_empty() {
            return None;
        }
        if let Some(persistent) = &self.persistent {
            match persistent.candidates(query) {
                Ok(paths) => {
                    return Some(
                        paths
                            .into_iter()
                            .filter(|path| path.starts_with(root))
                            .collect(),
                    );
                }
                Err(_) => return None,
            }
        }
        let map = self.candidates.read().ok()?;
        let mut sets = grams.iter().map(|gram| map.get(gram));
        let first = sets.next()?.cloned()?;
        let result: Vec<_> = sets
            .try_fold(first, |acc, set| {
                set.map(|set| acc.intersection(set).cloned().collect())
            })?
            .into_iter()
            .filter(|path| path.starts_with(root))
            .collect();
        Some(result)
    }
}

fn storage_candidate(path: &Path, index: &Path) -> bool {
    let Some(name) = path.file_name() else {
        return false;
    };
    let Some(base) = index.file_name() else {
        return true;
    };
    let bytes = name.as_encoded_bytes();
    bytes.starts_with(b".grepmesh-activity-guard-")
        || bytes.starts_with(b".grepmesh-watch-dirs-")
        || Some(name) == index.with_extension("activity-guard.json").file_name()
        || bytes
            .strip_prefix(base.as_encoded_bytes())
            .is_some_and(|tail| {
                matches!(
                    tail,
                    b"" | b"-wal" | b"-shm" | b"-journal" | b".watch-dirs.json"
                )
            })
}

fn is_index_storage_path(path: &Path, index_path: &Path) -> bool {
    if !storage_candidate(path, index_path) {
        return false;
    }
    let normalize = |candidate: &Path| {
        fs::canonicalize(candidate).unwrap_or_else(|_| {
            candidate
                .parent()
                .and_then(|parent| fs::canonicalize(parent).ok())
                .zip(candidate.file_name())
                .map(|(parent, name)| parent.join(name))
                .unwrap_or_else(|| candidate.to_path_buf())
        })
    };
    let normalized_path = normalize(path);
    let normalized_index = normalize(index_path);
    let guard_path = index_path.with_extension("activity-guard.json");
    let is_guard_temp = normalized_path.parent() == normalized_index.parent()
        && normalized_path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with(".grepmesh-activity-guard-"));
    normalized_path == normalized_index
        || watch_cache::is_cache_file(&normalized_path, &normalized_index)
        || normalized_path == normalize(&guard_path)
        || is_guard_temp
        || ["-wal", "-shm", "-journal"].iter().any(|suffix| {
            let mut sidecar = index_path.as_os_str().to_os_string();
            sidecar.push(suffix);
            let sidecar = PathBuf::from(sidecar);
            normalized_path == normalize(&sidecar)
        })
}

// Only the cursor is volatile. Until EOF, the parent stays durable and restart replays names.
type DirectoryCursors = BTreeMap<i64, fs::ReadDir>;

fn expand_directory(
    raw: &Path,
    roots: &[(PathBuf, PathBuf)],
    matcher: &GlobSet,
    persistent: &PersistentIndex,
    c: &mut Connection,
    cursor: Option<fs::ReadDir>,
) -> Result<Option<fs::ReadDir>, String> {
    let Some((root, canonical)) = roots
        .iter()
        .filter(|(_, base)| raw.starts_with(base))
        .max_by_key(|(_, base)| base.components().count())
    else {
        return Ok(None);
    };
    let dir = root.join(raw.strip_prefix(canonical).map_err(|e| e.to_string())?);
    if !persistent.source_allows_unit(&dir) || excluded(&dir, root, matcher) {
        return Ok(None);
    }
    let meta = fs::symlink_metadata(&dir).map_err(|e| e.to_string())?;
    if !meta.is_dir()
        || device_id(&meta) != device_id(&fs::symlink_metadata(root).map_err(|e| e.to_string())?)
    {
        return Ok(None);
    }
    let mut entries = match cursor {
        Some(entries) => entries,
        None => fs::read_dir(&dir).map_err(|e| e.to_string())?,
    };
    let start = Instant::now();
    let mut children = Vec::new();
    let mut eof = false;
    for _ in 0..128 {
        if let Some(io) = &persistent.background_io {
            io.metadata();
        }
        let Some(entry) = entries.next() else {
            eof = true;
            break;
        };
        let entry = entry.map_err(|e| e.to_string())?;
        let kind = entry.file_type().map_err(|e| e.to_string())?;
        if (kind.is_dir() || kind.is_file())
            && persistent.source_allows_unit(&entry.path())
            && !excluded(&entry.path(), root, matcher)
        {
            children.push((raw.join(entry.file_name()), kind.is_dir()));
        }
        if start.elapsed() >= Duration::from_millis(100) {
            break;
        }
    }
    if !children.is_empty() {
        if let Some(reason) = crate::rebuild_guard::disk_block(&persistent.path) {
            return Err(reason);
        }
        let _lease = persistent.write_lease()?;
        event_queue::recover_children(c, &children, unix_time_ms()).map_err(|e| e.to_string())?;
    }
    Ok((!eof).then_some(entries))
}

fn reconcile_new_subtrees(
    paths: &BTreeMap<PathBuf, i64>,
    roots: &BTreeMap<String, Vec<PathBuf>>,
    excludes: &[String],
    activity_config: &IndexActivityConfig,
    persistent: &PersistentIndex,
    cursors: &mut DirectoryCursors,
) -> BTreeSet<PathBuf> {
    let mut done = BTreeSet::new();
    if paths.is_empty() {
        return done;
    }
    let combined = excludes
        .iter()
        .chain(&activity_config.exclude_globs)
        .cloned()
        .collect::<Vec<_>>();
    let Ok(matcher) = compile_excludes(&combined) else {
        return done;
    };
    let configured = ordered_roots(roots)
        .into_iter()
        .map(|root| {
            let canonical = fs::canonicalize(&root).unwrap_or_else(|_| root.clone());
            (root, canonical)
        })
        .collect::<Vec<_>>();
    let Ok(mut c) = persistent.connection() else {
        return done;
    };
    for (path, version) in paths {
        if let Some(io) = &persistent.background_io {
            io.metadata();
        }
        match expand_directory(
            path,
            &configured,
            &matcher,
            persistent,
            &mut c,
            cursors.remove(version),
        ) {
            Ok(None) => {
                done.insert(path.clone());
            }
            Ok(Some(entries)) => {
                if cursors.len() >= 64 {
                    cursors.pop_first();
                }
                cursors.insert(*version, entries);
            }
            Err(error) => tracing::warn!(%error,"new subtree enqueue failed"),
        }
    }
    done
}

fn reconcile_event_paths(
    paths: &BTreeSet<PathBuf>,
    event_counts: &BTreeMap<PathBuf, u64>,
    roots: &BTreeMap<String, Vec<PathBuf>>,
    excludes: &[String],
    activity_config: &IndexActivityConfig,
    activity: &mut BTreeMap<PathBuf, DirectoryActivityState>,
    snapshot: &Arc<RwLock<IndexSnapshot>>,
    max_file_bytes: u64,
    stt: Option<&SttEngine>,
    ocr: Option<&OcrEngine>,
    persistent: &PersistentIndex,
    activity_guard_path: Option<&Path>,
    scheduling: Option<EventSchedule<'_>>,
) -> BTreeSet<PathBuf> {
    let mut completed = BTreeSet::new();
    // New directories are scanned by reconcile_new_subtrees. Missing paths
    // must still reach deletion handling, including rename sources.
    if scheduling
        .as_ref()
        .is_none_or(|schedule| schedule.batches.is_empty())
        && paths.iter().all(|path| path.is_dir())
    {
        return completed;
    }
    let matcher = match compile_excludes(excludes) {
        Ok(matcher) => matcher,
        Err(error) => {
            tracing::warn!(error = %error, "incremental index update skipped");
            return completed;
        }
    };
    let activity_excludes = compile_excludes(&activity_config.exclude_globs).ok();
    let metadata_only = compile_excludes(&activity_config.metadata_only_globs).ok();
    let configured_roots = ordered_roots(roots)
        .into_iter()
        .map(|root| {
            let canonical = fs::canonicalize(&root).unwrap_or_else(|_| root.clone());
            (root, canonical)
        })
        .collect::<Vec<_>>();
    let activity_bucket_roots = activity_config
        .activity_bucket_roots
        .iter()
        .map(|root| fs::canonicalize(root).unwrap_or_else(|_| root.clone()))
        .collect::<Vec<_>>();
    // Count and classify the whole batch before doing any extraction. Status
    // remains current even if one document converter is slow.
    let mut buckets = BTreeMap::new();
    for raw_path in paths {
        if let Some(io) = &persistent.background_io {
            io.metadata();
        }
        let occurrences = event_counts.get(raw_path).copied().unwrap_or(1);
        let Some((root, canonical_root)) = configured_roots
            .iter()
            .filter(|(_, canonical)| raw_path.starts_with(canonical))
            .max_by_key(|(_, canonical)| canonical.components().count())
        else {
            continue;
        };
        let path = raw_path
            .strip_prefix(canonical_root)
            .map(|relative| root.join(relative))
            .unwrap_or_else(|_| raw_path.clone());
        if path.exists() && !path.is_file() {
            continue;
        }
        let bucket = activity_bucket(&path, root, &activity_bucket_roots);
        buckets.insert(raw_path, bucket.clone());
        let now = unix_time_ms();
        let changed_bytes = fs::metadata(&path)
            .map(|metadata| metadata.len())
            .unwrap_or(0);
        let stats = activity.entry(bucket.clone()).or_default();
        if stats.window_started_ms == 0
            || now.saturating_sub(stats.window_started_ms) >= activity_config.window_ms
        {
            stats.window_started_ms = now;
            stats.events = 0;
            stats.changed_bytes = 0;
        }
        stats.events = stats.events.saturating_add(occurrences);
        stats.changed_bytes = stats
            .changed_bytes
            .saturating_add(changed_bytes.saturating_mul(occurrences));
        stats.last_event_ms = now;
        if stats.events >= activity_config.hot_event_threshold
            || stats.changed_bytes >= activity_config.hot_changed_bytes_threshold
        {
            stats.hot_until_ms = now.saturating_add(activity_config.hot_cooldown_ms);
        }
        let is_hot = now < stats.hot_until_ms;
        stats.excluded = activity_excludes
            .as_ref()
            .is_some_and(|matcher| excluded(&path, root, matcher));
        stats.metadata_only = metadata_only
            .as_ref()
            .is_some_and(|matcher| excluded(&path, root, matcher));
        stats.debounce_ms = if is_hot {
            activity_config.hot_debounce_ms
        } else {
            2_000
        };
    }
    let activity_changed = !buckets.is_empty();
    let jobs = scheduling.as_ref().map(|schedule| schedule.jobs);
    let ready = if let Some(EventSchedule {
        batches,
        started,
        immediate: renamed,
        ..
    }) = scheduling
    {
        let changes = buckets.into_iter().map(|(path, bucket)| {
            let delay = if renamed.contains(path) || !path.is_file() {
                0
            } else {
                activity[&bucket].debounce_ms
            };
            (path.clone(), bucket, delay)
        });
        let (next, ready) =
            schedule_paths(std::mem::take(batches), changes, started, Instant::now());
        *batches = next;
        ready
    } else {
        paths.clone()
    };
    if activity_changed {
        let activity_snapshot = directory_activity_snapshot(activity);
        if let Ok(mut current) = snapshot.write() {
            current.directory_activity = activity_snapshot;
        }
    }
    if let Some(path) = activity_guard_path.filter(|_| activity_changed || !ready.is_empty()) {
        if let Err(error) = paced_write(|| {
            save_activity_guard(
                path,
                activity,
                activity_config.window_ms,
                &activity_config.activity_bucket_roots,
            )
        }) {
            tracing::error!(error = %error, "persist index activity guard; deferring extraction for this event batch");
            if let Ok(mut current) = snapshot.write() {
                current.last_error = Some(format!("persist index activity guard: {error}"));
            }
            return completed;
        }
    }
    if ready.is_empty() {
        return completed;
    }
    let mut batch_connection = match persistent.connection() {
        Ok(connection) => connection,
        Err(error) => {
            tracing::warn!(error = %error, "incremental index connection failed");
            if let Ok(mut current) = snapshot.write() {
                current.last_error = Some(format!("incremental index connection: {error}"));
            }
            return completed;
        }
    };
    // Keep cold deletion lookups behind searchable files in the same bounded page.
    let mut ordered = ready.iter().collect::<Vec<_>>();
    ordered.sort_by_cached_key(|path| !path.is_file());
    for path in ordered {
        let key = path.clone();
        let Some((root, canonical_root)) = configured_roots
            .iter()
            .filter(|(_, canonical)| path.starts_with(canonical))
            .max_by_key(|(_, canonical)| canonical.components().count())
        else {
            continue;
        };
        let logical_path = path
            .strip_prefix(canonical_root)
            .map(|relative| root.join(relative))
            .unwrap_or_else(|_| path.clone());
        let path = logical_path.as_path();
        if !persistent.source_allows_file(path) {
            if persistent
                .remove_document_with_connection(&mut batch_connection, path)
                .is_ok()
            {
                completed.insert(key);
            }
            if let Some(ocr) = ocr {
                ocr.forget_deferred(path);
            }
            continue;
        }
        if ocr.is_some_and(|engine| engine.is_in_flight(path)) {
            continue;
        }
        // Directory metadata events are emitted for every child write. They
        // carry no file content change and would falsely make the root hot.
        if path.exists() && !path.is_file() {
            continue;
        }
        let bucket = activity_bucket(path, root, &activity_bucket_roots);
        let now = unix_time_ms();
        let stats = activity.entry(bucket.clone()).or_default();
        let is_hot = now < stats.hot_until_ms;
        let is_activity_excluded = activity_excludes
            .as_ref()
            .is_some_and(|matcher| excluded(path, root, matcher));
        let is_metadata_only = metadata_only
            .as_ref()
            .is_some_and(|matcher| excluded(path, root, matcher));
        stats.metadata_only = is_metadata_only;
        stats.excluded = is_activity_excluded;
        stats.debounce_ms = if is_hot {
            activity_config.hot_debounce_ms
        } else {
            2_000
        };
        if is_activity_excluded {
            if persistent
                .remove_document_with_connection(&mut batch_connection, path)
                .is_ok()
            {
                completed.insert(key);
            }
            continue;
        }
        if excluded(path, root, &matcher) {
            completed.insert(key);
            continue;
        }
        if !path.is_file() {
            if row_evidence(path) == RowEvidence::Missing {
                if jobs
                    .and_then(|j| j.get(&key))
                    .is_some_and(|j| j.event.new_subtree)
                    && !matches!(
                        rename::retire_page(persistent, &mut batch_connection, path),
                        Ok(true)
                    )
                {
                    continue;
                }
                if persistent
                    .remove_document_with_connection(&mut batch_connection, path)
                    .is_ok()
                {
                    completed.insert(key);
                }
            } else if path == key.as_path()
                && jobs.and_then(|jobs| jobs.get(&key)).is_some_and(|job| {
                    !job.event.renamed
                        // Scan evidence is keyed by root. Do not infer absence
                        // for a subtree intersecting another configured root.
                        && (!job.event.new_subtree
                            || configured_roots.iter().all(|(other, canonical)| {
                                other == root
                                    || !(key.starts_with(canonical) || canonical.starts_with(&key))
                            }))
                        && matches!(
                            event_queue::retire_unindexed_missing_ancestor(
                                persistent,
                                &mut batch_connection,
                                root,
                                path,
                                job.version,
                                job.event.new_subtree,
                            ),
                            Ok(true)
                        )
                })
            {
                completed.insert(key);
            }
            continue;
        }
        if is_metadata_only {
            if let Ok(metadata) = fs::metadata(path) {
                let document = IndexedDocument {
                    stamp: None,
                    path: path.to_path_buf(),
                    body: format!(
                        "{}\npath: {}\nsize: {}\nmodified_ns: {}",
                        path.file_name()
                            .and_then(|name| name.to_str())
                            .unwrap_or_default(),
                        path.display(),
                        metadata.len(),
                        metadata_mtime_ns(&metadata)
                    ),
                    size: metadata.len(),
                    mtime_ns: metadata_mtime_ns(&metadata),
                };
                if persistent
                    .replace_metadata_only_document_with_connection(
                        &mut batch_connection,
                        &document,
                    )
                    .is_ok()
                {
                    completed.insert(key);
                }
                stats.last_indexed_ms = now;
            }
            continue;
        }
        let Ok(before) = fs::symlink_metadata(path) else {
            continue;
        };
        if !before.is_file()
            || !fs::symlink_metadata(root).is_ok_and(|m| device_id(&m) == device_id(&before))
        {
            continue;
        }
        if (persistent.archived_versions.load(Ordering::Relaxed)
            && handover::still_archived(&batch_connection, path, &before))
            || scan_journal::unchanged(&batch_connection, path, &before).unwrap_or(false)
        {
            completed.insert(key);
            continue;
        }
        match scan_directory_unit(
            path,
            root,
            &matcher,
            max_file_bytes,
            false,
            stt,
            ocr,
            Some(persistent),
            metadata_only.as_ref(),
            false,
            Some(&batch_connection),
            persistent.background_io.as_deref(),
        ) {
            Ok((_, _, documents, _)) if documents.is_empty() => {
                if ocr.is_some_and(|engine| engine.is_deferred(path))
                    || (fs::symlink_metadata(path).is_ok_and(|m| {
                        scan_journal::fingerprint(&m) == scan_journal::fingerprint(&before)
                    }) && persistent
                        .remove_document_with_connection(&mut batch_connection, path)
                        .is_ok())
                {
                    completed.insert(key);
                }
            }
            Ok((_, _, documents, _)) => {
                // Multi-document and subtree events still need the whole page to succeed.
                let version = jobs
                    .and_then(|jobs| jobs.get(&key))
                    .filter(|job| documents.len() == 1 && !job.event.new_subtree)
                    .map(|job| job.version);
                let mut success = true;
                for document in documents {
                    match persistent.replace_scanned_document_with_connection(
                        &mut batch_connection,
                        &document,
                        root,
                        metadata_only.as_ref(),
                        version,
                    ) {
                        Ok(_) => {
                            if let Some(ocr) = ocr {
                                ocr.forget_deferred(&document.path);
                            }
                        }
                        Err(error) => {
                            success = false;
                            tracing::warn!(path = %path.display(), error = %error, "incremental index update failed");
                        }
                    }
                }
                if success {
                    completed.insert(key);
                    stats.last_indexed_ms = now;
                }
            }
            Err(error) => {
                tracing::warn!(path = %path.display(), error = %error, "incremental index update failed");
            }
        }
    }
    completed
}

fn activity_bucket(path: &Path, root: &Path, isolated_roots: &[PathBuf]) -> PathBuf {
    if let Some(isolated) = isolated_roots
        .iter()
        .filter(|isolated| path.starts_with(isolated))
        .max_by_key(|isolated| isolated.components().count())
    {
        return isolated.clone();
    }
    let relative = path.strip_prefix(root).unwrap_or(path);
    if path.parent() == Some(root) {
        root.to_path_buf()
    } else {
        relative
            .components()
            .next()
            .map(|component| root.join(component.as_os_str()))
            .unwrap_or_else(|| root.to_path_buf())
    }
}

fn activity_bucket_is_hot(
    activity: &BTreeMap<PathBuf, DirectoryActivityState>,
    bucket: &Path,
    now_ms: u64,
    isolated_roots: &[PathBuf],
) -> bool {
    if let Some(stats) = activity.get(bucket) {
        return now_ms < stats.hot_until_ms;
    }
    if isolated_roots.iter().any(|root| root == bucket) {
        // Missing exact state cannot borrow a busy parent: remain fail-closed
        // until the root-specific bounded quiet proof seeds its own bucket.
        return true;
    }
    activity.iter().any(|(parent, stats)| {
        (bucket.starts_with(parent) || parent.starts_with(bucket)) && now_ms < stats.hot_until_ms
    })
}

/// Retry an actual pending file without fabricating filesystem activity or
/// allowing a hot bucket's metadata cache to masquerade as completed OCR.
fn retry_ocr_path(
    path: &Path,
    roots: &BTreeMap<String, Vec<PathBuf>>,
    excludes: &[String],
    activity_config: &IndexActivityConfig,
    max_file_bytes: u64,
    stt: Option<&SttEngine>,
    ocr: &OcrEngine,
    persistent: &PersistentIndex,
) {
    if !persistent.source_allows_file(path) {
        let _ = persistent.remove_document(path);
        ocr.forget_deferred(path);
        return;
    }
    let metadata = match fs::symlink_metadata(path) {
        Ok(value) => value,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            match persistent.remove_document(path) {
                Ok(()) => ocr.forget_deferred(path),
                Err(error) => {
                    tracing::warn!(error = %error, "remove missing deferred OCR document failed")
                }
            }
            return;
        }
        Err(_) => return,
    };
    if !metadata.is_file() || metadata.file_type().is_symlink() {
        ocr.forget_deferred(path);
        return;
    }
    let configured = ordered_roots(roots);
    let Some(root) = configured
        .iter()
        .filter(|root| path.starts_with(root))
        .max_by_key(|root| root.components().count())
    else {
        ocr.forget_deferred(path);
        return;
    };
    if !ocr.is_image(path) && !ocr.is_pdf(path) {
        ocr.forget_deferred(path);
        return;
    }
    if let Ok(root_metadata) = fs::symlink_metadata(root) {
        if device_id(&metadata).is_some_and(|device| Some(device) != device_id(&root_metadata)) {
            ocr.forget_deferred(path);
            return;
        }
    }
    let mut all_excludes = excludes.to_vec();
    all_excludes.extend(activity_config.exclude_globs.iter().cloned());
    let Ok(matcher) = compile_excludes(&all_excludes) else {
        return;
    };
    if excluded(path, root, &matcher) {
        if persistent.remove_document(path).is_ok() {
            ocr.forget_deferred(path);
        }
        return;
    }
    let metadata_only = compile_excludes(&activity_config.metadata_only_globs).ok();
    match scan_directory_unit(
        path,
        root,
        &matcher,
        max_file_bytes,
        false,
        stt,
        Some(ocr),
        Some(persistent),
        metadata_only.as_ref(),
        true,
        None,
        None,
    ) {
        Ok((_, _, documents, _)) => {
            for document in documents {
                if !fs::metadata(&document.path).is_ok_and(|now| {
                    now.len() == document.size && metadata_mtime_ns(&now) == document.mtime_ns
                }) {
                    let _ = ocr.defer_path(&document.path);
                    continue;
                }
                match persistent.replace_scanned_document(&document, root, metadata_only.as_ref()) {
                    Ok(_) => {
                        ocr.forget_deferred(&document.path);
                        tracing::info!(input = %document.path.display(), "mesh OCR index committed");
                    }
                    Err(error) => {
                        let _ = ocr.defer_path(&document.path);
                        tracing::warn!(error = %error, "deferred OCR index write failed");
                    }
                }
            }
        }
        Err(error) => tracing::warn!(error = %error, "deferred OCR scan failed"),
    }
}

fn directory_activity_snapshot(
    activity: &BTreeMap<PathBuf, DirectoryActivityState>,
) -> Vec<IndexDirectoryActivity> {
    let now = unix_time_ms();
    activity
        .iter()
        .map(|(path, stats)| IndexDirectoryActivity {
            path: path.display().to_string(),
            events: stats.events,
            changed_bytes: stats.changed_bytes,
            hot: now < stats.hot_until_ms,
            metadata_only: stats.metadata_only,
            excluded: stats.excluded,
            debounce_ms: stats.debounce_ms,
            last_event_ms: stats.last_event_ms,
        })
        .collect()
}

const RECONCILE_TICK: Duration = Duration::from_secs(30);

fn set_reconciling(snapshot: &Arc<RwLock<IndexSnapshot>>, reconciling: bool) {
    if let Ok(mut current) = snapshot.write() {
        current.reconciling = reconciling;
    }
}

#[derive(Clone)]
struct ReconcileJob {
    roots: BTreeMap<String, Vec<PathBuf>>,
    excludes: Vec<String>,
    activity_config: IndexActivityConfig,
    max_file_bytes: u64,
    rebuild_interval_ms: u64,
    rebuild_guard: RebuildGuardConfig,
    initial_delay: Duration,
    serving_existing: bool,
}

/// A pass is due when the previous one is older than one interval, or when a
/// lost-event latch asks for a recovery pass. OCR never holds it back.
fn reconcile_due(
    last: Option<u64>,
    recovery_required: bool,
    now_ms: u64,
    interval_ms: u64,
) -> bool {
    recovery_required
        || last.is_none_or(|last| now_ms < last || now_ms.saturating_sub(last) >= interval_ms)
}

/// Files per second that spread one pass over the whole interval.
/// `None` means no pacing (first build, or nothing indexed yet).
fn reconcile_pace(indexed_files: Option<usize>, interval_ms: u64) -> Option<f64> {
    let files = indexed_files.filter(|files| *files > 0)? as f64;
    // A small root must not sleep for days between two offline changes.
    (interval_ms > 0).then(|| (files * 1000.0 / interval_ms as f64).max(1.0))
}

/// Sleep that keeps a pass on its pace after `scanned` files took `elapsed`.
fn reconcile_delay(scanned: u64, elapsed: Duration, pace: Option<f64>) -> Duration {
    let Some(pace) = pace else {
        return Duration::ZERO;
    };
    let budget = Duration::from_secs_f64(scanned as f64 / pace);
    budget.saturating_sub(elapsed)
}

/// What the filesystem says about a row the pass did not see.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RowEvidence {
    Present,
    Missing,
    NotRegular,
    Unreadable,
}

/// Only proven loss removes an unseen row. An unvisited, detached or
/// unreadable location keeps its rows until a pass confirms them.
fn row_is_removable(evidence: RowEvidence, excluded: bool) -> bool {
    excluded || matches!(evidence, RowEvidence::Missing | RowEvidence::NotRegular)
}

fn row_evidence(path: &Path) -> RowEvidence {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => {
            RowEvidence::Present
        }
        Ok(_) => RowEvidence::NotRegular,
        Err(error)
            if error.kind() == ErrorKind::NotFound && path.parent().is_some_and(Path::is_dir) =>
        {
            RowEvidence::Missing
        }
        Err(_) => RowEvidence::Unreadable,
    }
}

/// Test hook: a held write guard makes every row count wait, like a cold disk.
#[cfg(test)]
static DOCUMENT_COUNT_GATE: RwLock<()> = RwLock::new(());

/// Publish only a consistent count. Retry invalidated samples away from the
/// event worker; do not hold the status lock while sampling or pausing.
fn publish_indexed_files(
    state: &RwLock<IndexSnapshot>,
    mut sample: impl FnMut() -> Result<usize, String>,
    mut pause: impl FnMut(),
) {
    loop {
        match sample() {
            Ok(count) => {
                if let Ok(mut current) = state.write() {
                    current.indexed_files = count;
                }
                return;
            }
            Err(error) => {
                tracing::debug!(%error, "retrying paced index document count");
                pause();
            }
        }
    }
}

/// Advertise existing rows as the serving index.
fn serve_existing_roots(
    ready_roots: &Arc<RwLock<BTreeSet<PathBuf>>>,
    state: &Arc<RwLock<IndexSnapshot>>,
    configured: &BTreeSet<PathBuf>,
    indexed_files: impl FnOnce() -> Option<usize>,
) {
    if let Ok(mut ready) = ready_roots.write() {
        *ready = configured.clone();
    }
    let count = indexed_files();
    if let Ok(mut current) = state.write() {
        current.state = IndexState::Ready;
        current.search_ready = true;
        if let Some(count) = count {
            current.indexed_files = count;
        }
    }
}

/// Background worker: one paced pass per interval, resumed after a restart
/// from the durable completion marker. It never changes search readiness.
fn reconcile_loop(
    job: ReconcileJob,
    index: PersistentIndex,
    stt: Option<&SttEngine>,
    ocr: Option<&OcrEngine>,
    state: &Arc<RwLock<IndexSnapshot>>,
    candidates: &Arc<RwLock<BTreeMap<String, BTreeSet<PathBuf>>>>,
    ready_roots: &Arc<RwLock<BTreeSet<PathBuf>>>,
) {
    let mut last = index.last_full_rebuild_ms().ok().flatten();
    // A restart is not a lost-event notification. Offline edits are covered by
    // the next scheduled pass; an interrupted pass keeps its durable cursor.
    let scope = scan_scope(
        &job.roots,
        &job.excludes,
        job.max_file_bytes,
        &job.activity_config,
    );
    let (previous_start, interrupted, previous_scope) =
        index.connection().ok().map_or((None, false, None), |c| {
            (
                scan_journal::cycle_start(&c).ok().flatten(),
                scan_journal::has_active_cycle(&c).unwrap_or(false),
                scan_journal::completed_scope(&c).ok().flatten(),
            )
        });
    let mut scope_changed = scan_scope_changed(last, previous_scope.as_deref(), &scope);
    let mut interrupted = interrupted;
    let mut cycle_start = previous_start.filter(|_| last.is_some()).or(last);
    if let Ok(mut snapshot) = state.write() {
        snapshot.maintenance.last_full_rebuild_ms = last;
    }
    let configured = ordered_roots(&job.roots)
        .into_iter()
        .collect::<BTreeSet<_>>();
    thread::sleep(job.initial_delay);
    loop {
        let watch_recovery = index.watch_recovery();
        let recovery_required = interrupted
            || scope_changed
            || !matches!(watch_recovery, Ok(None))
            || index.ocr_recovery_full_scan_required().unwrap_or(false);
        if let Ok(mut current) = state.write() {
            current.recovery_required = recovery_required;
        }
        if !reconcile_due(
            cycle_start,
            recovery_required,
            unix_time_ms(),
            job.rebuild_interval_ms,
        ) {
            if last.is_some() {
                serve_existing_roots(ready_roots, state, &configured, || None);
            }
            thread::sleep(RECONCILE_TICK);
            continue;
        }
        // Preserve the existing disk-reserve admission policy; even a first
        // build still uses the shared read budget and PSI gate.
        let guarded = job.serving_existing || last.is_some();
        if let Some(reason) = guarded
            .then(|| block_reason_for_path(&index.path, job.rebuild_guard))
            .flatten()
        {
            if let Ok(mut current) = state.write() {
                current.last_error = Some(reason);
            }
            thread::sleep(RECONCILE_TICK);
            continue;
        }
        let serving_existing = job.serving_existing || last.is_some();
        let interval_ms = serving_existing.then_some(job.rebuild_interval_ms);
        let mut generation = 0;
        let succeeded = rebuild_index(
            &job.roots,
            &job.excludes,
            job.max_file_bytes,
            stt,
            ocr,
            &job.activity_config,
            RebuildState {
                snapshot: state,
                candidates,
                ready_roots,
                persistent: Some(&index),
                serving_existing,
                background_io: index.background_io.as_deref(),
            },
            interval_ms,
            &mut generation,
        );
        if succeeded {
            let completed_ms = unix_time_ms();
            if let Err(error) = index.mark_full_rebuild_ms(completed_ms, &scope) {
                if let Ok(mut current) = state.write() {
                    current.state = IndexState::Degraded;
                    current.last_error =
                        Some(format!("persist full reconciliation marker: {error}"));
                }
                return;
            }
            last = Some(completed_ms);
            interrupted = false;
            scope_changed = false;
            cycle_start = Some(if serving_existing {
                generation
            } else {
                completed_ms
            });
            if let Ok(mut snapshot) = state.write() {
                snapshot.maintenance.last_full_rebuild_ms = last;
            }
        }
        thread::sleep(RECONCILE_TICK);
    }
}

fn scan_scope_changed(last: Option<u64>, previous: Option<&str>, current: &str) -> bool {
    last.is_some() && previous != Some(current)
}

fn scan_scope(
    roots: &BTreeMap<String, Vec<PathBuf>>,
    excludes: &[String],
    max_file_bytes: u64,
    activity_config: &IndexActivityConfig,
) -> String {
    format!(
        "{roots:?}:{excludes:?}:{max_file_bytes}:{:?}",
        activity_config.metadata_only_globs
    )
}

/// One pass over every root. True only when each accessible directory was
/// checked. With `serving_existing` the pass reports itself as a background
/// reconciliation and leaves readiness untouched whatever the outcome.
fn rebuild_index(
    roots: &BTreeMap<String, Vec<PathBuf>>,
    excludes: &[String],
    max_file_bytes: u64,
    stt: Option<&SttEngine>,
    ocr: Option<&OcrEngine>,
    activity_config: &IndexActivityConfig,
    rebuild: RebuildState<'_>,
    interval_ms: Option<u64>,
    generation: &mut u64,
) -> bool {
    let started = Instant::now();
    let succeeded = rebuild_pass(
        roots,
        excludes,
        max_file_bytes,
        stt,
        ocr,
        activity_config,
        &rebuild,
        interval_ms,
        started,
        generation,
    );
    if rebuild.serving_existing {
        set_reconciling(rebuild.snapshot, false);
    }
    succeeded
}

fn rebuild_pass(
    roots: &BTreeMap<String, Vec<PathBuf>>,
    excludes: &[String],
    max_file_bytes: u64,
    stt: Option<&SttEngine>,
    ocr: Option<&OcrEngine>,
    activity_config: &IndexActivityConfig,
    rebuild: &RebuildState<'_>,
    interval_ms: Option<u64>,
    started: Instant,
    generation: &mut u64,
) -> bool {
    let matcher = match compile_excludes(excludes) {
        Ok(matcher) => matcher,
        Err(error) => {
            if let Ok(mut current) = rebuild.snapshot.write() {
                current.state = IndexState::Degraded;
                current.last_error = Some(error);
                current.generation = generation.saturating_add(1);
            }
            return false;
        }
    };
    let metadata_only = compile_excludes(&activity_config.metadata_only_globs).ok();
    let mut count = 0;
    let mut seen_paths = BTreeSet::new();
    // Keep WAL open across documents instead of checkpointing on each last close.
    let mut writer = match rebuild
        .persistent
        .map(PersistentIndex::connection)
        .transpose()
    {
        Ok(connection) => connection,
        Err(error) => {
            if let Ok(mut current) = rebuild.snapshot.write() {
                current.state = IndexState::Degraded;
                current.last_error = Some(error);
            }
            return false;
        }
    };
    let mut budget = written_bytes().map(|bytes| (bytes, Instant::now()));
    if rebuild.serving_existing {
        set_reconciling(rebuild.snapshot, true);
        if let Ok(mut current) = rebuild.snapshot.write() {
            current.last_error = None;
        }
    } else {
        if let Ok(mut current) = rebuild.snapshot.write() {
            current.state = IndexState::Building;
            current.search_ready = false;
            current.indexed_files = 0;
            current.last_error = None;
        }
        if let Ok(mut map) = rebuild.candidates.write() {
            map.clear();
        }
        if let Ok(mut ready) = rebuild.ready_roots.write() {
            ready.clear();
        }
    }
    let journal = rebuild.persistent.filter(|_| rebuild.serving_existing);
    let fail = |error: String| {
        if let Ok(mut current) = rebuild.snapshot.write() {
            current.state = IndexState::Degraded;
            current.last_error = Some(error);
        }
        false
    };
    if let (Some(index), Some(c)) = (journal, writer.as_mut()) {
        let scope = scan_scope(roots, excludes, max_file_bytes, activity_config);
        match index.write_lease().and_then(|_lease| {
            scan_journal::begin(c, &scope, unix_time_ms()).map_err(|e| e.to_string())
        }) {
            Ok(id) => {
                *generation = id;
                let checked = c
                    .query_row("SELECT checked FROM grepmesh_scan WHERE id=1", [], |r| {
                        r.get(0)
                    })
                    .unwrap_or_default();
                if let Ok(mut snapshot) = rebuild.snapshot.write() {
                    snapshot.maintenance.scan_generation = Some(id);
                    snapshot.maintenance.scan_progress = checked;
                }
            }
            Err(e) => return fail(e),
        }
    }
    for root in ordered_roots(roots) {
        if let Some(io) = rebuild.background_io {
            io.metadata();
        }
        let mut units: VecDeque<_> = if let (Some(index), Some(c)) = (journal, writer.as_mut()) {
            let mounted = match fs::symlink_metadata(&root) {
                Ok(m) => index.write_lease().and_then(|_lease| {
                    scan_journal::same_mount(c, &root, device_id(&m)).map_err(|e| e.to_string())
                }),
                Err(_) => Ok(false),
            };
            match mounted {
                Err(e) => return fail(e),
                Ok(false) => {
                    if let Err(e) =
                        scan_journal::skip(index, c, &root, &root, "root missing or device changed")
                    {
                        return fail(e);
                    }
                    continue;
                }
                Ok(true) => (),
            }
            match scan_journal::seeded(c, &root) {
                Ok(true) => {}
                Ok(false) => {
                    if let Err(e) = index.write_lease().and_then(|_lease| {
                        scan_journal::seed(c, &root, std::slice::from_ref(&root))
                            .map_err(|e| e.to_string())
                    }) {
                        return fail(e);
                    }
                }
                Err(e) => return fail(e.to_string()),
            }
            VecDeque::new()
        } else {
            match root_units(&root, rebuild.background_io) {
                Ok(units) => units.into(),
                Err(error) => {
                    if let Ok(mut current) = rebuild.snapshot.write() {
                        current.state = IndexState::Degraded;
                        current.last_error = Some(error);
                        current.generation = generation.saturating_add(1);
                    }
                    return false;
                }
            }
        };
        let mut completed = Vec::new();
        let mut last_commit = Instant::now();
        let mut cursor = None;
        loop {
            if units.is_empty() && journal.is_some() {
                match scan_journal::next(writer.as_ref().unwrap(), &root) {
                    Ok(batch) => units.extend(batch),
                    Err(e) => return fail(e.to_string()),
                }
            }
            let Some(unit) = units.pop_front() else { break };
            if let Some(io) = rebuild.background_io {
                io.metadata();
            }
            if let Some(reason) =
                journal.and_then(|index| crate::rebuild_guard::disk_block(&index.path))
            {
                return fail(reason);
            }
            if let Ok(mut current) = rebuild.snapshot.write() {
                current.current_path = Some(unit.display().to_string());
            }
            let metadata = if let Some(index) = journal {
                match fs::symlink_metadata(&unit) {
                    Ok(m) => Some(m),
                    Err(e) => {
                        if let Err(error) = scan_journal::skip(
                            index,
                            writer.as_ref().unwrap(),
                            &root,
                            &unit,
                            &e.to_string(),
                        ) {
                            return fail(error);
                        }
                        None
                    }
                }
            } else {
                None
            };
            if metadata.as_ref().is_none_or(|m| !m.is_dir()) {
                cursor = None;
            }
            let directory = journal.filter(|index| {
                metadata.as_ref().is_some_and(|m| m.is_dir())
                    && index.source_allows_unit(&unit)
                    && !excluded(&unit, &root, &matcher)
            });
            let before = metadata.as_ref().filter(|m| m.is_file());
            let skip = before.is_some_and(|meta| {
                !excluded(&unit, &root, &matcher)
                    && !metadata_only
                        .as_ref()
                        .is_some_and(|m| excluded(&unit, &root, m))
                    && scan_journal::unchanged(writer.as_ref().unwrap(), &unit, meta)
                        .unwrap_or(false)
            });
            let result = if journal.is_some() && metadata.is_none() {
                Ok((0, BTreeMap::new(), Vec::new(), Vec::new()))
            } else if let Some(index) = directory {
                let root_meta = match fs::symlink_metadata(&root) {
                    Ok(m) => m,
                    Err(e) => return fail(e.to_string()),
                };
                if metadata
                    .as_ref()
                    .is_some_and(|m| device_id(m) == device_id(&root_meta))
                {
                    match scan_journal::directory_step(
                        index,
                        writer.as_mut().unwrap(),
                        &root,
                        &unit,
                        &mut cursor,
                    ) {
                        Err(e) => return fail(e),
                        Ok(false) => {
                            units.push_front(unit);
                            thread::yield_now();
                            continue;
                        }
                        Ok(true) => (),
                    }
                } else {
                    cursor = None;
                    if let Err(e) = scan_journal::skip(
                        index,
                        writer.as_ref().unwrap(),
                        &root,
                        &unit,
                        "different device",
                    ) {
                        return fail(e);
                    }
                }
                Ok((0, BTreeMap::new(), Vec::new(), Vec::new()))
            } else if skip {
                Ok((1, BTreeMap::new(), Vec::new(), Vec::new()))
            } else {
                scan_directory_unit(
                    &unit,
                    &root,
                    &matcher,
                    max_file_bytes,
                    rebuild.persistent.is_none(),
                    stt,
                    ocr,
                    rebuild.persistent,
                    metadata_only.as_ref(),
                    false,
                    writer.as_ref(),
                    rebuild.background_io,
                )
            };
            let (unit_count, next, documents, children) = match result {
                Ok(result) => result,
                Err(error) if error.starts_with("file read: ") => {
                    if let (Some(index), Some(c)) = (journal, writer.as_ref()) {
                        if let Err(e) = scan_journal::skip(index, c, &root, &unit, &error) {
                            return fail(e);
                        }
                    } else {
                        tracing::warn!(%error, "skipping unreadable file during initial scan");
                    }
                    (0, BTreeMap::new(), Vec::new(), Vec::new())
                }
                Err(error) => {
                    if let Ok(mut current) = rebuild.snapshot.write() {
                        current.state = IndexState::Degraded;
                        current.last_error = Some(error);
                        current.generation = generation.saturating_add(1);
                    }
                    return false;
                }
            };
            if rebuild.persistent.is_none() {
                if let Ok(mut map) = rebuild.candidates.write() {
                    for (gram, paths) in next {
                        map.entry(gram).or_default().extend(paths);
                    }
                }
            }
            if let (Some(persistent), Some(connection)) = (rebuild.persistent, writer.as_mut()) {
                for document in documents {
                    let stamp = before.map(scan_journal::fingerprint);
                    if let Some(version) = stamp.as_ref() {
                        if fs::symlink_metadata(&document.path)
                            .map(|m| scan_journal::fingerprint(&m))
                            .ok()
                            .as_ref()
                            != Some(version)
                        {
                            return fail("file changed during reconciliation".into());
                        }
                    }
                    if journal.is_none() {
                        seen_paths.insert(document.path.clone());
                    }
                    let preserve = metadata_only
                        .as_ref()
                        .is_some_and(|m| excluded(&document.path, &root, m));
                    match retry_sqlite_write(|| {
                        persistent.replace_indexed_document_with_mode_on(
                            connection, &document, preserve, None,
                        )
                    }) {
                        Ok(_) => {
                            if let Some(ocr) = ocr {
                                ocr.forget_deferred(&document.path);
                            }
                        }
                        Err(error) => {
                            if let Ok(mut current) = rebuild.snapshot.write() {
                                current.state = IndexState::Degraded;
                                current.last_error =
                                    Some(format!("{}: {error}", document.path.display()));
                                current.generation = generation.saturating_add(1);
                            }
                            return false;
                        }
                    }
                    // macOS also reports writes between commits, after the syscall returns.
                    if let (Some(previous), Some(bytes)) = (budget, written_bytes()) {
                        let (next, delay) = rebuild_delay(previous, bytes, Instant::now());
                        budget = Some(next);
                        if !delay.is_zero() {
                            thread::sleep(delay);
                        }
                    }
                }
            }
            let mut committed = 0;
            if let (Some(index), Some(c)) = (journal, writer.as_mut()) {
                completed.push(unit);
                // Uncommitted names stay queued for replay; never hold a lease while scanning.
                if units.is_empty()
                    || !children.is_empty()
                    || completed.len() >= 32
                    || last_commit.elapsed() >= Duration::from_secs(2)
                {
                    committed = match index.write_lease().and_then(|_lease| {
                        scan_journal::finish_page(c, &root, &completed, &children, unix_time_ms())
                            .map_err(|e| e.to_string())
                    }) {
                        Ok(n) => n,
                        Err(e) => return fail(e),
                    };
                    completed.clear();
                    crate::rebuild_guard::yield_scan();
                    last_commit = Instant::now();
                }
            } else {
                units.extend(children);
            }
            count += unit_count;
            if journal.is_none() {
                *generation += 1;
            }
            if rebuild.serving_existing {
                set_reconciling(rebuild.snapshot, true);
            }
            let indexed_files = rebuild.snapshot.write().ok().map(|mut current| {
                if journal.is_none() {
                    current.indexed_files = count;
                } else {
                    current.maintenance.scan_progress += committed;
                }
                current.generation = *generation;
                current.indexed_files
            });
            // Start slowly while the single asynchronous count is still reading cold pages.
            let pace = interval_ms
                .and_then(|ms| reconcile_pace(Some(indexed_files.unwrap_or(1).max(1)), ms));
            let delay = reconcile_delay(count as u64, started.elapsed(), pace);
            if !delay.is_zero() {
                thread::sleep(delay);
            }
        }
        if !rebuild.serving_existing {
            if let Ok(mut ready) = rebuild.ready_roots.write() {
                ready.insert(root);
            }
        }
    }
    if let Some(persistent) = rebuild.persistent {
        let ordered = ordered_roots(roots);
        let excluded_path = |path: &Path| {
            ordered
                .iter()
                .filter(|root| path.starts_with(root))
                .max_by_key(|root| root.components().count())
                .is_some_and(|root| excluded(path, root, &matcher))
        };
        let result = if journal.is_some() {
            persistent.prune_pages(excluded_path)
        } else {
            persistent.prune_unseen(&seen_paths, excluded_path)
        };
        if let Err(error) = result {
            if let Ok(mut current) = rebuild.snapshot.write() {
                current.state = IndexState::Degraded;
                current.last_error = Some(error);
                current.generation = generation.saturating_add(1);
            }
            return false;
        }
    }
    if !rebuild.serving_existing {
        serve_existing_roots(
            rebuild.ready_roots,
            rebuild.snapshot,
            &configured_roots(rebuild.ready_roots),
            || None,
        );
        if let Ok(mut current) = rebuild.snapshot.write() {
            current.last_error = None;
        }
    }
    true
}

/// Roots a finished first build hands over to search.
fn configured_roots(ready: &Arc<RwLock<BTreeSet<PathBuf>>>) -> BTreeSet<PathBuf> {
    ready.read().map(|roots| roots.clone()).unwrap_or_default()
}

pub(crate) fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

#[cfg(test)]
fn build_root_index(
    root: &Path,
    excludes: &[String],
    max_file_bytes: u64,
) -> Result<(usize, BTreeMap<String, BTreeSet<PathBuf>>), String> {
    let matcher = compile_excludes(excludes)?;
    let root_device = device_id(
        &fs::symlink_metadata(root).map_err(|error| format!("{}: {error}", root.display()))?,
    );
    let mut map = BTreeMap::new();
    let mut documents = Vec::new();
    let context = ScanContext {
        dispatch_mesh: false,
        root,
        root_device,
        excludes: &matcher,
        max_file_bytes,
        build_candidates: true,
        stt: None,
        ocr: None,
        persistent: None,
        persistent_reader: None,
        background_io: None,
        metadata_only: None,
    };
    let count = walk(&root.to_path_buf(), &context, &mut map, &mut documents)?;
    Ok((count, map))
}

fn scan_directory_unit(
    unit: &Path,
    root: &Path,
    excludes: &GlobSet,
    max_file_bytes: u64,
    build_candidates: bool,
    stt: Option<&SttEngine>,
    ocr: Option<&OcrEngine>,
    persistent: Option<&PersistentIndex>,
    metadata_only: Option<&GlobSet>,
    dispatch_mesh: bool,
    persistent_reader: Option<&Connection>,
    background_io: Option<&BackgroundIo>,
) -> Result<DirectoryScan, String> {
    if persistent.is_some_and(|index| {
        !index.source_allows_unit(unit) || is_index_storage_path(unit, &index.path)
    }) {
        return Ok((0, BTreeMap::new(), Vec::new(), Vec::new()));
    }
    let root_device = device_id(
        &fs::symlink_metadata(root).map_err(|error| format!("{}: {error}", root.display()))?,
    );
    let mut map = BTreeMap::new();
    let metadata = match fs::symlink_metadata(unit) {
        Ok(metadata) => metadata,
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::PermissionDenied | ErrorKind::NotFound
            ) =>
        {
            return Ok((0, map, Vec::new(), Vec::new()))
        }
        Err(error) => return Err(format!("{}: {error}", unit.display())),
    };
    if device_id(&metadata).is_some_and(|device| Some(device) != root_device)
        || metadata.file_type().is_symlink()
        || excluded(unit, root, excludes)
    {
        return Ok((0, map, Vec::new(), Vec::new()));
    }
    if metadata.is_file() {
        let mut documents = Vec::new();
        let context = ScanContext {
            dispatch_mesh,
            root,
            root_device,
            excludes,
            max_file_bytes,
            build_candidates,
            stt,
            ocr,
            persistent,
            persistent_reader,
            background_io: background_io
                .or_else(|| persistent.and_then(|index| index.background_io.as_deref())),
            metadata_only,
        };
        let count = walk(&unit.to_path_buf(), &context, &mut map, &mut documents)?;
        return Ok((count, map, documents, Vec::new()));
    }
    if !metadata.is_dir() {
        return Ok((0, map, Vec::new(), Vec::new()));
    }
    let children = match fs::read_dir(unit) {
        Ok(entries) => entries
            .filter_map(|entry| {
                if let Some(io) = background_io {
                    io.metadata();
                }
                entry.ok().map(|entry| entry.path())
            })
            .collect(),
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::PermissionDenied | ErrorKind::NotFound
            ) =>
        {
            Vec::new()
        }
        Err(error) => return Err(format!("{}: {error}", unit.display())),
    };
    Ok((0, map, Vec::new(), children))
}

fn root_units(root: &Path, io: Option<&BackgroundIo>) -> Result<Vec<PathBuf>, String> {
    let mut units: Vec<_> = fs::read_dir(root)
        .map_err(|error| format!("{}: {error}", root.display()))?
        .filter_map(|entry| {
            if let Some(io) = io {
                io.metadata();
            }
            entry.ok().map(|entry| entry.path())
        })
        .collect();
    units.sort_by_key(|path| {
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
        (name != ".grepmesh-canary", path.clone())
    });
    Ok(units)
}

fn ordered_roots(roots: &BTreeMap<String, Vec<PathBuf>>) -> Vec<PathBuf> {
    let mut ordered = Vec::new();
    let mut seen = BTreeSet::new();
    for name in ["home", "opt", "etc", "local"] {
        if let Some(paths) = roots.get(name) {
            for path in paths {
                if seen.insert(path.clone()) {
                    ordered.push(path.clone());
                }
            }
        }
    }
    for paths in roots.values() {
        for path in paths {
            if seen.insert(path.clone()) {
                ordered.push(path.clone());
            }
        }
    }
    ordered
}

fn complete_empty_ocr(
    path: &Path,
    context: &ScanContext<'_>,
    ocr: &OcrEngine,
    expected: Option<&fs::Metadata>,
) -> Result<usize, String> {
    if expected.is_some_and(|before| {
        !fs::metadata(path).is_ok_and(|now| {
            now.len() == before.len() && metadata_mtime_ns(&now) == metadata_mtime_ns(before)
        })
    }) {
        ocr.defer_path(path).map_err(|error| error.to_string())?;
        return Ok(0);
    }
    if ocr.is_mesh() {
        if let Some(index) = context.persistent {
            let empty = match expected {
                Some(metadata)
                    if index.ocr_failure_count(
                        path,
                        metadata.len(),
                        metadata_mtime_ns(metadata),
                    )? < crate::compute_client::MAX_RECOGNITION_FAILURES =>
                {
                    Some((metadata.len(), metadata_mtime_ns(metadata)))
                }
                _ => None,
            };
            if let Err(error) = index.remove_document_with_empty(path, empty) {
                let _ = ocr.defer_path(path);
                return Err(error);
            }
        }
        ocr.forget_deferred(path);
    }
    Ok(0)
}

/// What a scan does with a file whose OCR input is already durably deferred.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeferredInputAction {
    /// The OCR worker owns the input; the scan leaves it alone.
    LeaveToWorker,
    /// The recognition budget is exhausted; complete the input as empty.
    CompleteExhausted,
    /// Commit a metadata document; the caller acknowledges the deferral after commit.
    MetadataDocument,
}

fn deferred_input_action(metadata_only: bool, budget_exhausted: bool) -> DeferredInputAction {
    match (metadata_only, budget_exhausted) {
        (true, _) => DeferredInputAction::MetadataDocument,
        (false, true) => DeferredInputAction::CompleteExhausted,
        (false, false) => DeferredInputAction::LeaveToWorker,
    }
}

fn exceeds_stt_media_limit(size: u64, limit: u64) -> bool {
    limit != 0 && size > limit
}

fn walk(
    path: &PathBuf,
    context: &ScanContext<'_>,
    map: &mut BTreeMap<String, BTreeSet<PathBuf>>,
    documents: &mut Vec<IndexedDocument>,
) -> Result<usize, String> {
    if context
        .persistent
        .is_some_and(|index| !index.source_allows_unit(path))
    {
        return Ok(0);
    }
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::PermissionDenied | ErrorKind::NotFound
            ) =>
        {
            return Ok(0)
        }
        Err(error) => return Err(format!("{}: {error}", path.display())),
    };
    if device_id(&metadata).is_some_and(|device| Some(device) != context.root_device) {
        return Ok(0);
    }
    if metadata.file_type().is_symlink() {
        return Ok(0);
    }
    if excluded(path, context.root, context.excludes) {
        return Ok(0);
    }
    if metadata.is_file() {
        if context
            .persistent
            .is_some_and(|index| index.archived_versions.load(Ordering::Relaxed))
            && context
                .persistent_reader
                .is_some_and(|c| handover::still_archived(c, path, &metadata))
        {
            return Ok(0);
        }
        if !context.dispatch_mesh && context.ocr.is_some_and(|ocr| ocr.is_in_flight(path)) {
            return Ok(0);
        }
        let size = metadata.len();
        let mtime_ns = metadata_mtime_ns(&metadata);
        let metadata_only_match = context
            .metadata_only
            .is_some_and(|matcher| excluded(path, context.root, matcher));
        if let Some(ocr) = context
            .ocr
            .filter(|ocr| context.persistent.is_some() && ocr.is_deferred(path))
        {
            // A durably queued OCR input is owned by the OCR worker, except when
            // the scan itself completes it: a metadata-only commit or an exhausted
            // recognition budget.
            let exhausted = ocr
                .skip_recognition_for_version(path, size, mtime_ns)
                .map_err(|error| error.to_string())?;
            match deferred_input_action(metadata_only_match, exhausted) {
                DeferredInputAction::LeaveToWorker if !context.dispatch_mesh => return Ok(0),
                DeferredInputAction::LeaveToWorker => {}
                DeferredInputAction::CompleteExhausted => {
                    return complete_empty_ocr(path, context, ocr, Some(&metadata))
                }
                DeferredInputAction::MetadataDocument => {}
            }
        }
        if metadata_only_match {
            // Scanning is not a durable ACK. The caller commits the metadata
            // document/FTS/cache and only then removes the deferred entry.
            documents.push(IndexedDocument {
                stamp: None,
                path: path.clone(),
                body: format!(
                    "{}\npath: {}\nsize: {}\nmodified_ns: {}",
                    path.file_name()
                        .and_then(|name| name.to_str())
                        .unwrap_or_default(),
                    path.display(),
                    size,
                    mtime_ns
                ),
                size,
                mtime_ns,
            });
            return Ok(1);
        }
        if let Some(persistent) = context
            .persistent
            .filter(|_| context.ocr.is_none_or(|ocr| !ocr.is_deferred(path)))
        {
            let cached =
                persistent.cached_body_for_scan(context.persistent_reader, path, &metadata);
            if let Ok(Some(body)) = cached {
                if context.build_candidates {
                    for gram in trigrams(&body.to_ascii_lowercase()) {
                        map.entry(gram).or_default().insert(path.clone());
                    }
                }
                documents.push(IndexedDocument {
                    stamp: Some(scan_journal::fingerprint(&metadata)),
                    path: path.clone(),
                    body,
                    size,
                    mtime_ns,
                });
                return Ok(1);
            }
        }
        // Native decoders open the source themselves. Reserve its input size
        // before dispatch, just as the chunked reader does for ordinary files.
        let reserve_media = || {
            if let Some(io) = context.background_io {
                io.charge_file(metadata.len());
            }
        };
        let text = if let Some(stt) = context.stt.filter(|stt| stt.is_media(path)) {
            let limit = stt.max_media_bytes();
            if exceeds_stt_media_limit(metadata.len(), limit) {
                tracing::warn!(path = %path.display(), bytes = metadata.len(), limit, "stt.max_media_bytes byte limit exceeded");
                return Ok(0);
            }
            reserve_media();
            match stt.transcribe(path) {
                Ok(text) if !text.trim().is_empty() => text,
                Ok(_) => return Ok(0),
                Err(error) => {
                    tracing::warn!(path = %path.display(), error = %error, "STT skipped media file");
                    return Ok(0);
                }
            }
        } else if let Some(ocr) = context.ocr.filter(|ocr| ocr.is_image(path)) {
            if ocr
                .skip_recognition_for_version(path, size, mtime_ns)
                .map_err(|error| error.to_string())?
            {
                return complete_empty_ocr(path, context, ocr, Some(&metadata));
            }
            if metadata.len() == 0 {
                return complete_empty_ocr(path, context, ocr, Some(&metadata));
            }
            if ocr.max_image_bytes() != 0 && metadata.len() > ocr.max_image_bytes() {
                tracing::warn!(path = %path.display(), bytes = metadata.len(), limit = ocr.max_image_bytes(), "ocr.max_image_bytes byte limit exceeded");
                ocr.forget_deferred(path);
                return Ok(0);
            }
            if ocr.is_mesh() && !context.dispatch_mesh {
                ocr.defer_path(path).map_err(|error| error.to_string())?;
                return Ok(0);
            }
            reserve_media();
            match ocr.extract_image(path) {
                Ok(text) if !text.trim().is_empty() => text,
                Ok(_) => return complete_empty_ocr(path, context, ocr, Some(&metadata)),
                Err(error) => {
                    tracing::warn!(path = %path.display(), error = %error, "OCR skipped image file");
                    return Ok(0);
                }
            }
        } else {
            let pdf_ocr = context.ocr.filter(|ocr| ocr.is_pdf(path));
            if let Some(ocr) = pdf_ocr {
                if ocr
                    .skip_recognition_for_version(path, size, mtime_ns)
                    .map_err(|error| error.to_string())?
                {
                    return complete_empty_ocr(path, context, ocr, Some(&metadata));
                }
            }
            let read_limit = pdf_ocr
                .map(OcrEngine::max_image_bytes)
                .unwrap_or(context.max_file_bytes);
            if read_limit != 0 && metadata.len() > read_limit {
                if let Some(ocr) = pdf_ocr {
                    tracing::warn!(path = %path.display(), bytes = metadata.len(), limit = read_limit, "ocr.max_image_bytes byte limit exceeded");
                    ocr.forget_deferred(path);
                }
                return Ok(0);
            }
            let bytes = match context
                .background_io
                .map_or_else(|| fs::read(path), |io| io.read(path))
            {
                Ok(bytes) => bytes,
                Err(error) if context.persistent.is_some() => {
                    return Err(format!("file read: {}: {error}", path.display()))
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        ErrorKind::PermissionDenied | ErrorKind::NotFound
                    ) =>
                {
                    return Ok(0)
                }
                Err(error) => return Err(format!("{}: {error}", path.display())),
            };
            let extracted = extract_index_text(path, bytes);
            if let Some(ocr) = context
                .ocr
                .filter(|ocr| ocr.is_pdf(path) && ocr.should_ocr_pdf(extracted.as_deref()))
            {
                if ocr.is_mesh() && !context.dispatch_mesh {
                    ocr.defer_path(path).map_err(|error| error.to_string())?;
                    return Ok(0);
                }
                reserve_media();
                match ocr.extract_pdf(path) {
                    Ok(text) if !text.trim().is_empty() => text,
                    Ok(_) => match extracted {
                        Some(text) => text,
                        None => return complete_empty_ocr(path, context, ocr, Some(&metadata)),
                    },
                    Err(error) => {
                        tracing::warn!(path = %path.display(), error = %error, "OCR PDF fallback failed");
                        if ocr.is_mesh() {
                            // Never persist a thin PDF layer as complete after
                            // a temporary GPU admission/transport failure.
                            return Ok(0);
                        }
                        match extracted {
                            Some(text) => text,
                            None => return Ok(0),
                        }
                    }
                }
            } else {
                let Some(text) = extracted else {
                    return Ok(0);
                };
                text
            }
        };
        if context.build_candidates {
            for gram in trigrams(&text.to_ascii_lowercase()) {
                map.entry(gram).or_default().insert(path.clone());
            }
        }
        documents.push(IndexedDocument {
            stamp: Some(scan_journal::fingerprint(&metadata)),
            path: path.clone(),
            body: text,
            size,
            mtime_ns,
        });
        return Ok(1);
    }
    if !metadata.is_dir() {
        return Ok(0);
    }
    let entries = match fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::PermissionDenied | ErrorKind::NotFound
            ) =>
        {
            return Ok(0)
        }
        Err(error) => return Err(format!("{}: {error}", path.display())),
    };
    let mut count = 0;
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::PermissionDenied | ErrorKind::NotFound
                ) =>
            {
                continue
            }
            Err(error) => return Err(error.to_string()),
        };
        count += walk(&entry.path(), context, map, documents)?;
    }
    Ok(count)
}

pub(crate) fn metadata_mtime_ns(metadata: &fs::Metadata) -> u128 {
    metadata
        .modified()
        .unwrap_or(SystemTime::UNIX_EPOCH)
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

fn extract_index_text(path: &Path, bytes: Vec<u8>) -> Option<String> {
    if !bytes.contains(&0) {
        if let Ok(text) = String::from_utf8(bytes) {
            return Some(text);
        }
    }
    if anydoc::Format::from_path(path).is_none() {
        return None;
    }
    match anydoc::to_markdown(path) {
        Ok(markdown) => Some(markdown),
        Err(error) => {
            tracing::debug!(path = %path.display(), error = %error, "AnyDoc skipped document");
            None
        }
    }
}

fn fts_literal_query(query: &str) -> String {
    format!("\"{}\"", query.replace('\"', "\"\""))
}

fn exact_glob_basenames(globs: &[String]) -> Option<BTreeSet<String>> {
    if globs.is_empty() || globs.len() > 16 {
        return None;
    }
    globs
        .iter()
        .map(|glob| {
            // Complex/escaped filename patterns keep the general reader. Never
            // narrow a union if even one branch cannot be conservatively derived.
            if glob.contains('\\') {
                return None;
            }
            let name = glob.rsplit('/').next()?;
            if name.is_empty() || name.contains(['*', '?', '[', ']', '{', '}']) {
                None
            } else {
                Some(name.to_owned())
            }
        })
        .collect()
}

fn compile_excludes(excludes: &[String]) -> Result<GlobSet, String> {
    let mut builder = GlobSetBuilder::new();
    for pattern in excludes {
        builder.add(
            Glob::new(pattern).map_err(|error| format!("invalid exclude {pattern}: {error}"))?,
        );
    }
    builder
        .build()
        .map_err(|error| format!("compile excludes: {error}"))
}

fn trigrams(value: &str) -> BTreeSet<String> {
    let bytes = value.as_bytes();
    (0..bytes.len().saturating_sub(2))
        .map(|i| String::from_utf8_lossy(&bytes[i..i + 3]).into_owned())
        .collect()
}

fn excluded(path: &Path, root: &Path, excludes: &GlobSet) -> bool {
    let relative = path.strip_prefix(root).unwrap_or(path);
    let matches = |candidate: &Path| {
        excludes.is_match(candidate)
            || excludes.is_match(candidate.join("grepmesh-directory-probe"))
    };
    matches(relative)
        || root
            .file_name()
            .map(|name| PathBuf::from(name).join(relative))
            .as_deref()
            .is_some_and(matches)
}

#[cfg(test)]
mod tests {
    #[test]
    fn ordinary_watch_paths_need_no_storage_normalization() {
        let index = Path::new("/storage/index.db");
        assert!(!storage_candidate(Path::new("/docs/note.txt"), index));
        for name in [
            "index.db",
            "index.db-wal",
            "index.db-shm",
            "index.db-journal",
            "index.activity-guard.json",
            ".grepmesh-activity-guard-X",
        ] {
            assert!(storage_candidate(Path::new(name), index));
        }
    }
    #[test]
    fn restored_watch_covers_gap_children() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let child = root.join("gap/child");
        fs::create_dir_all(&child).unwrap();
        let mut watched = Vec::new();
        assert!(restore_watch(
            root,
            root,
            &Default::default(),
            &mut |p| {
                watched.push(p.to_owned());
                Ok(())
            },
            None
        ));
        assert!(watched.contains(&child));
    }

    #[test]
    fn watch_retry_page_rotates_persistent_gaps() {
        let mut missing = VecDeque::from([
            (PathBuf::from("busy"), false),
            (PathBuf::from("ready"), false),
        ]);
        let mut tried = Vec::new();
        for _ in 0..2 {
            retry_watch_page(&mut missing, 1, |p, _| {
                tried.push(p.to_owned());
                p.ends_with("ready")
            });
        }
        assert_eq!(tried, [PathBuf::from("busy"), PathBuf::from("ready")]);
        assert_eq!(missing.len(), 1);
    }
    #[cfg(unix)]
    #[test]
    fn unreadable_replacement_preserves_stored_text() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let index = PersistentIndex::open(root.join("index.sqlite")).unwrap();
        let path = root.join("note.txt");
        fs::write(&path, "old_token").unwrap();
        index.replace_document(&path, "old_token").unwrap();
        fs::write(&path, "unreadable replacement").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o000)).unwrap();
        if fs::File::open(&path).is_ok() {
            return;
        }
        let done = reconcile_event_paths(
            &BTreeSet::from([path.clone()]),
            &BTreeMap::new(),
            &BTreeMap::from([("docs".into(), vec![root])]),
            &[],
            &Default::default(),
            &mut BTreeMap::new(),
            &Arc::new(RwLock::new(IndexSnapshot::default())),
            1 << 20,
            None,
            None,
            &index,
            None,
            None,
        );
        assert_eq!(index.candidates("old_token").unwrap(), vec![path]);
        assert!(done.is_empty());
    }
    #[test]
    fn exhausted_watch_cannot_starve_other_directories() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for name in ["a", "b"] {
            fs::create_dir(root.join(name)).unwrap();
        }
        let mut paths = BTreeSet::new();
        let failures = register_watch_root(root, &GlobSet::default(), &mut |p| {
            paths.insert(p.to_owned());
            if p.ends_with("a") || paths.len() == 2 {
                Err(notify::Error::new(notify::ErrorKind::MaxFilesWatch))
            } else {
                Ok(())
            }
        });
        assert_eq!(paths.len(), 3);
        assert!(!failures.is_empty());
    }

    #[test]
    fn long_reader_releases_wal_after_snapshot_drop() {
        let dir = tempfile::tempdir().unwrap();
        let (index, c) = PersistentIndex::open_for_service(dir.path().join("wal.db")).unwrap();
        c.execute_batch("CREATE TABLE pressure(x); INSERT INTO pressure VALUES(1)")
            .unwrap();
        let reader = index
            .read_connection(Instant::now() + Duration::from_secs(10))
            .unwrap();
        let count = || {
            reader
                .query_row("SELECT count(*) FROM pressure", [], |r| {
                    r.get::<_, usize>(0)
                })
                .unwrap()
        };
        assert_eq!(count(), 1);
        c.execute_batch("INSERT INTO pressure VALUES(2)").unwrap();
        let wal = dir.path().join("wal.db-wal");
        // Use a small fixture limit to exercise the production scheduling
        // rule against real WAL frames without writing hundreds of MB.
        let checkpoint = || {
            let bytes = wal.metadata().unwrap().len();
            assert!(super::checkpoint_due(
                Duration::from_secs(5),
                bytes,
                true,
                1
            ));
            PersistentIndex::checkpoint(&c, bytes, 1).unwrap()
        };
        checkpoint();
        assert_eq!(count(), 1);
        assert!(wal.metadata().unwrap().len() > 0);
        drop(reader);
        checkpoint();
        assert_eq!(wal.metadata().unwrap().len(), 0);
    }
    // Fast integration (<2s, max 20s): a skipped directory is not evidence of deletion.
    #[test]
    fn skipped_directory_preserves_index_until_next_successful_scan() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let index = PersistentIndex::open(root.join("index.sqlite")).unwrap();
        let mut c = index.connection().unwrap();
        let offline = root.join("mount");
        let document = offline.join("note.txt");
        fs::create_dir(&offline).unwrap();
        fs::write(&document, "offline_token").unwrap();
        index.replace_document(&document, "offline_token").unwrap();
        fs::remove_file(&document).unwrap();
        fs::remove_dir(&offline).unwrap();
        scan_journal::begin(&mut c, "scope", 1).unwrap();
        scan_journal::enqueue_directory(&index, &mut c, root, &offline).unwrap();
        drop(c);
        let mut c = index.connection().unwrap();
        assert_eq!(scan_journal::begin(&mut c, "scope", 2).unwrap(), 1);
        // An empty mount point reappearing alone cannot confirm a deletion.
        fs::create_dir(&offline).unwrap();
        index.prune_pages(|_| false).unwrap();
        assert_eq!(index.candidates("offline_token").unwrap(), vec![document]);
        scan_journal::finish_cycle(&c).unwrap();
        scan_journal::begin(&mut c, "scope", 2).unwrap();
        scan_journal::enqueue_directory(&index, &mut c, root, &offline).unwrap();
        index.prune_pages(|_| false).unwrap();
        assert!(index.candidates("offline_token").unwrap().is_empty());
    }
    // Fast integration (<2s, max 20s): resuming an old pass cannot clear a later overflow.
    #[test]
    fn resumed_scan_only_clears_overflow_seen_at_generation_start() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("resume.db");
        let index = PersistentIndex::open(db.clone()).unwrap();
        let mut c = index.connection().unwrap();
        assert_eq!(scan_journal::begin(&mut c, "docs", 1).unwrap(), 1);
        index.request_watch_recovery().unwrap();
        drop(c);
        drop(index);
        let index = PersistentIndex::open(db).unwrap();
        let mut c = index.connection().unwrap();
        let pending = index.watch_recovery().unwrap();
        assert_eq!(scan_journal::begin(&mut c, "docs", 2).unwrap(), 1);
        index.mark_full_rebuild_ms(3, "docs").unwrap();
        assert!(pending.is_some());
        assert_eq!(index.watch_recovery().unwrap(), pending);
        assert_eq!(scan_journal::begin(&mut c, "docs", 4).unwrap(), 4);
        index.mark_full_rebuild_ms(5, "docs").unwrap();
        assert_eq!(index.watch_recovery().unwrap(), None);
    }
    // Fast integration (<2s, max 20s): a wide directory yields before the next page.
    #[test]
    fn wide_directory_yields_and_replays_committed_names() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().canonicalize().unwrap();
        let dir = root.join("wide");
        fs::create_dir(&dir).unwrap();
        for i in 0..257 {
            fs::write(dir.join(format!("{i}.txt")), "body").unwrap();
        }
        let index = PersistentIndex::open(root.join("index.sqlite")).unwrap();
        let c = index.connection().unwrap();
        event_queue::init(&c).unwrap();
        let paths = BTreeMap::from([(dir.clone(), 1)]);
        let roots = BTreeMap::from([("home".into(), vec![root])]);
        let count = || event_queue::backlog(&c).unwrap().0;
        let step = |cursors: &mut DirectoryCursors| {
            reconcile_new_subtrees(&paths, &roots, &[], &Default::default(), &index, cursors)
        };
        assert!(step(&mut DirectoryCursors::new()).is_empty());
        assert!((1..=128).contains(&count()));
        let mut cursors = DirectoryCursors::new();
        for _ in 0..258 {
            if step(&mut cursors).contains(&dir) {
                break;
            }
        }
        assert!(cursors.is_empty());
        assert_eq!(count(), 257);
    }
    // Fast unit (<1s, max 5s): slow FTS writes must leave a turn for intake.
    #[test]
    fn slow_merge_yields_writer_time_without_stopping_maintenance() {
        let ms = Duration::from_millis;
        assert_eq!(merge_delay(ms(2)), ms(100));
        assert_eq!(merge_delay(ms(800)), ms(3200));
        assert_eq!(merge_delay(ms(8000)), ms(5000));
    }
    #[test]
    fn ready_document_commits_before_cold_deletion() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let removed = root.join("a.txt");
        let present = root.join("z.txt");
        let index = PersistentIndex::open(root.join("index.sqlite")).unwrap();
        fs::write(&removed, "old").unwrap();
        index.replace_document(&removed, "old").unwrap();
        fs::remove_file(&removed).unwrap();
        fs::write(&present, "first").unwrap();
        let ready = BTreeSet::from([removed.clone(), present.clone()]);
        let mut c = index.connection().unwrap();
        event_queue::init(&c).unwrap();
        event_queue::enqueue(
            &mut c,
            &BTreeMap::from([(present.clone(), PendingIndexEvent::default())]),
            1,
        )
        .unwrap();
        let jobs = event_queue::select_page(event_queue::candidates(&c, 2, 0).unwrap());
        c.execute_batch("CREATE TABLE changes(seq INTEGER PRIMARY KEY, path TEXT);
            CREATE TRIGGER record_ack AFTER DELETE ON grepmesh_events BEGIN INSERT INTO changes(path) VALUES('ack'); END;
            CREATE TRIGGER record_delete AFTER DELETE ON grepmesh_extraction_cache BEGIN INSERT INTO changes(path) VALUES(old.path); END;
            CREATE TRIGGER record_write AFTER INSERT ON grepmesh_extraction_cache BEGIN INSERT INTO changes(path) VALUES(new.path); END;").unwrap();
        let done = reconcile_event_paths(
            &ready,
            &BTreeMap::new(),
            &BTreeMap::from([("docs".into(), vec![root])]),
            &[],
            &Default::default(),
            &mut BTreeMap::new(),
            &Arc::new(RwLock::new(IndexSnapshot::default())),
            1 << 20,
            None,
            None,
            &index,
            None,
            Some(EventSchedule {
                batches: &mut HotBatches::new(),
                started: Instant::now(),
                immediate: &ready,
                jobs: &jobs,
            }),
        );
        assert_eq!(done, ready);
        assert_eq!(jobs.len(), 1);
        assert_eq!(
            c.query_row(
                "SELECT path FROM changes ORDER BY seq LIMIT 1 OFFSET 1",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            "ack"
        );
        let first: String = c
            .query_row("SELECT path FROM changes ORDER BY seq LIMIT 1", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(PathBuf::from(first), present);
    }
    #[test]
    fn exhausted_watch_retries_same_directory_and_keeps_siblings() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for name in ["a", "b"] {
            fs::create_dir(root.join(name)).unwrap();
        }
        let mut attempts = Vec::new();
        let mut pauses = 0;
        let failures = register_watch_pages(
            root,
            root,
            &compile_excludes(&[]).unwrap(),
            &mut |path| {
                watch_with_capacity_retry(
                    path,
                    |path| {
                        attempts.push(path.to_owned());
                        if attempts.len() == 2 {
                            Err(notify::Error::new(notify::ErrorKind::MaxFilesWatch))
                        } else {
                            Ok(())
                        }
                    },
                    || pauses += 1,
                )
            },
            2,
            None,
            None,
        );
        assert!(failures.is_empty());
        assert_eq!(attempts.len(), 4);
        assert_eq!(attempts[1], attempts[2]);
        assert_ne!(attempts[2], attempts[3]);
        assert_eq!(pauses, 1);
    }
    #[test]
    fn watch_pages_keep_pending_siblings_after_yield() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for name in ["a/child", "b/child", "c/child"] {
            fs::create_dir_all(root.join(name)).unwrap();
        }
        let mut seen = BTreeSet::new();
        let errors = register_watch_pages(
            root,
            root,
            &compile_excludes(&[]).unwrap(),
            &mut |path| {
                assert!(seen.insert(path.to_owned()));
                Ok(())
            },
            2,
            None,
            None,
        );
        assert_eq!(seen.len(), 7);
        assert!(errors.is_empty());
    }

    #[test]
    fn missing_watch_root_is_a_coverage_gap() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("unavailable");
        let gaps = super::register_watch_root(&missing, &Default::default(), &mut |_| Ok(()));
        assert_eq!(gaps.len(), 1);
        assert_eq!(gaps[0].0, missing);
    }
    fn wait_for(mut ready: impl FnMut() -> bool) {
        let start = Instant::now();
        while !ready() {
            assert!(start.elapsed() < Duration::from_secs(10));
            thread::sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn indexed_reader_waits_for_a_transient_exclusive_lock() {
        use std::time::{Duration, Instant};
        let temp = tempfile::tempdir().unwrap();
        let store = super::PersistentIndex::open(temp.path().join("index.sqlite")).unwrap();
        let writer = store.connection().unwrap();
        writer.execute_batch("PRAGMA locking_mode=EXCLUSIVE; BEGIN EXCLUSIVE; SELECT count(*) FROM grepmesh_metadata;").unwrap();
        let reader = store.clone();
        let handle = std::thread::spawn(move || {
            let connection = reader.read_connection(Instant::now() + Duration::from_secs(5))?;
            connection
                .query_row("SELECT count(*) FROM grepmesh_metadata", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|error| error.to_string())
        });
        std::thread::sleep(Duration::from_millis(350));
        drop(writer);
        assert!(
            handle.join().unwrap().is_ok(),
            "reader must wait for a transient SQLite lock"
        );
    }

    #[test]
    fn journal_cleanup_preserves_existing_and_drops_missing_across_pages() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("cleanup.sqlite")).unwrap();
        let file = dir.path().join("keep.txt");
        fs::write(&file, "surviving_text").unwrap();
        index.replace_document(&file, "surviving_text").unwrap();
        let mut c = index.connection().unwrap();
        scan_journal::begin(&mut c, "scope", 1).unwrap();
        let tx = c.transaction().unwrap();
        for i in 0..130 {
            let path = dir.path().join(format!("removed{i}"));
            let path = path.to_str().unwrap();
            tx.execute(
                "INSERT INTO grepmesh_documents(path,body) VALUES(?1,'gone_token')",
                [path],
            )
            .unwrap();
            tx.execute(
                "INSERT INTO grepmesh_document_rows(path,fts_rowid) VALUES(?1,?2)",
                params![path, tx.last_insert_rowid()],
            )
            .unwrap();
        }
        tx.commit().unwrap();
        index.prune_pages(|_| false).unwrap();
        assert_eq!(index.candidates("surviving_text").unwrap(), vec![file]);
        assert!(index.candidates("gone_token").unwrap().is_empty());
    }

    #[test]
    fn overflow_during_reconciliation_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("overflow.db");
        let index = PersistentIndex::open(db.clone()).unwrap();
        index.request_watch_recovery().unwrap();
        let first = index.watch_recovery().unwrap();
        assert!(first.is_some());
        scan_journal::begin(&mut index.connection().unwrap(), "docs", 1).unwrap();
        index.request_watch_recovery().unwrap();
        index.mark_full_rebuild_ms(2, "docs").unwrap();
        drop(index);
        let index = PersistentIndex::open(db).unwrap();
        let second = index.watch_recovery().unwrap();
        assert!(second.is_some());
        assert_ne!(first, second);
        scan_journal::begin(&mut index.connection().unwrap(), "docs", 3).unwrap();
        index.mark_full_rebuild_ms(4, "docs").unwrap();
        assert_eq!(index.watch_recovery().unwrap(), None);
    }

    #[test]
    fn cloned_index_shares_writer_without_blocking_search() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("writer.db")).unwrap();
        let other = index.clone();
        let lease = index.writer.lock().unwrap();
        assert!(other.writer.try_lock().is_err());
        let reader = other
            .read_connection(Instant::now() + Duration::from_secs(3))
            .unwrap();
        assert!(reader.is_readonly(rusqlite::DatabaseName::Main).unwrap());
        drop(lease);
        assert!(other.writer.try_lock().is_ok());
    }

    #[test]
    fn service_moves_fts_merges_out_of_document_commits() {
        let temp = tempfile::tempdir().unwrap();
        let (index, c) =
            PersistentIndex::open_for_service(temp.path().join("index.sqlite")).unwrap();
        PersistentIndex::schedule_fts_merges(&c).unwrap();
        // Cross the default FTS5 crisis threshold before maintenance gets a turn.
        for i in 0..32 {
            c.execute(
                "INSERT INTO grepmesh_documents(path,body) VALUES(?1,'searchablemarker')",
                [i],
            )
            .unwrap();
        }
        let segments = || {
            c.query_row(
                "SELECT count(DISTINCT segid) FROM grepmesh_documents_idx",
                [],
                |r| r.get::<_, usize>(0),
            )
            .unwrap()
        };
        assert_eq!(
            c.query_row(
                "SELECT coalesce((SELECT v FROM grepmesh_documents_config WHERE k='automerge'),4)",
                [],
                |r| r.get::<_, usize>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(segments(), 32);
        assert!(PersistentIndex::merge_step(&c).unwrap());
        assert!(segments() < 32);
        assert_eq!(c.query_row("SELECT count(*) FROM grepmesh_documents WHERE grepmesh_documents MATCH 'searchablemarker'", [], |r|r.get::<_,usize>(0)).unwrap(),32);
        drop(index);
    }

    #[test]
    fn checkpoints_wait_a_minute_unless_the_wal_is_oversized() {
        let limit = super::WAL_LIMIT_BYTES;
        for (secs, bytes, paused, due) in [
            (5, 0, false, false),
            (59, limit - 1, false, false),
            (60, 0, false, true),
            (4, limit, false, false),
            (5, limit, false, true),
            (60, limit - 1, true, false),
            (4, limit, true, false),
            (5, limit, true, true),
            (5, limit + 1, true, true),
        ] {
            assert_eq!(
                super::checkpoint_due(Duration::from_secs(secs), bytes, paused, limit),
                due,
                "{secs}s {bytes} paused={paused}"
            );
        }
    }

    #[test]
    fn normal_commits_leave_checkpoint_work_for_maintenance() {
        let temp = tempfile::tempdir().unwrap();
        let (store, maintenance) =
            PersistentIndex::open_for_service(temp.path().join("index.sqlite")).unwrap();
        let c = store.connection().unwrap();
        maintenance
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        c.execute_batch("CREATE TABLE burst(body); INSERT INTO burst VALUES(zeroblob(5242880));")
            .unwrap();
        let wal = temp.path().join("index.sqlite-wal");
        let before = std::fs::metadata(&wal).unwrap().len();
        c.execute_batch("INSERT INTO burst VALUES(zeroblob(4096));")
            .unwrap();
        assert!(
            std::fs::metadata(wal).unwrap().len() > before,
            "foreground commit already checkpointed the burst"
        );
        let (log, done): (i64, i64) = maintenance
            .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
                Ok((r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert!(log > 1000 && done == log);
    }

    #[test]
    fn reopened_writer_limits_retained_wal_after_checkpoint() {
        let temp = tempfile::tempdir().unwrap();
        let store = super::PersistentIndex::open(temp.path().join("index.sqlite")).unwrap();
        let connection = store.connection().unwrap();
        let limit: i64 = connection
            .query_row("PRAGMA journal_size_limit", [], |row| row.get(0))
            .unwrap();
        assert!((0..1_000_000_000).contains(&limit));
        let pages: u64 = connection
            .query_row("PRAGMA wal_autocheckpoint", [], |r| r.get(0))
            .unwrap();
        let size: u64 = connection
            .query_row("PRAGMA page_size", [], |r| r.get(0))
            .unwrap();
        assert!((500_000_000..=512_000_000).contains(&(pages * size)));
    }

    #[test]
    fn index_writer_connections_wait_for_transient_sqlite_locks() {
        let temp = tempfile::tempdir().unwrap();
        let store = super::PersistentIndex::open(temp.path().join("index.sqlite")).unwrap();
        let connection = store.connection().unwrap();
        let timeout_ms: i64 = connection
            .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
            .unwrap();
        assert_eq!(timeout_ms, 10_000);
    }

    #[test]
    fn event_rejects_document_changed_after_extraction() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("changing.txt");
        fs::write(&path, "obsolete_token").unwrap();
        let metadata = fs::metadata(&path).unwrap();
        let document = IndexedDocument {
            stamp: Some(scan_journal::fingerprint(&metadata)),
            path: path.clone(),
            body: "obsolete_token".into(),
            size: metadata.len(),
            mtime_ns: metadata_mtime_ns(&metadata),
        };
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        fs::write(&path, "newer_longer_content").unwrap();
        assert!(index
            .replace_scanned_document(&document, dir.path(), None)
            .is_err());
        assert!(index.candidates("obsolete_token").unwrap().is_empty());
    }

    #[test]
    fn removing_an_unindexed_temporary_file_does_not_rewrite_metadata() {
        use super::*;
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let mut c = index.connection().unwrap();
        let path = dir.path().join("gone.tmp");
        index
            .remove_document_with_connection(&mut c, &path)
            .unwrap();
        let before = c.total_changes();
        index
            .remove_document_with_connection(&mut c, &path)
            .unwrap();
        assert_eq!(before, c.total_changes());
    }

    #[test]
    fn event_batch_connection_serves_cache_write_and_remove() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        fs::create_dir_all(&root).unwrap();
        let path = root.join("batch.txt");
        fs::write(&path, "EVENT_BATCH_CONNECTION_TOKEN").unwrap();
        let metadata = fs::metadata(&path).unwrap();
        let document = IndexedDocument {
            stamp: Some(scan_journal::fingerprint(&metadata)),
            path: path.clone(),
            body: "EVENT_BATCH_CONNECTION_TOKEN".into(),
            size: metadata.len(),
            mtime_ns: metadata_mtime_ns(&metadata),
        };
        let store = PersistentIndex::open(temp.path().join("index.sqlite")).unwrap();
        let mut connection = store.connection().unwrap();
        assert!(!store
            .replace_scanned_document_with_connection(&mut connection, &document, &root, None, None)
            .unwrap());
        assert!(scan_journal::unchanged(&connection, &path, &metadata).unwrap());
        let stale = IndexedDocument {
            stamp: Some("previous identity".into()),
            body: "staleidentitytoken".into(),
            ..document.clone()
        };
        assert!(store
            .replace_scanned_document_with_connection(&mut connection, &stale, &root, None, None)
            .is_err());
        assert!(store.candidates("staleidentitytoken").unwrap().is_empty());
        assert_eq!(
            store
                .cached_body_with_connection(
                    &connection,
                    &path,
                    document.size,
                    document.mtime_ns,
                    None,
                )
                .unwrap(),
            Some(document.body.clone())
        );
        store
            .remove_document_with_connection(&mut connection, &path)
            .unwrap();
        assert!(store
            .candidates("EVENT_BATCH_CONNECTION_TOKEN")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn persistent_wal_sidecars_survive_the_last_connection_close() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("index.sqlite");
        let store = super::PersistentIndex::open(path.clone()).unwrap();
        let connection = store.connection().unwrap();
        connection
            .execute(
                "INSERT OR REPLACE INTO grepmesh_metadata(key,value) VALUES('persist-wal','1')",
                [],
            )
            .unwrap();
        let wal = PathBuf::from(format!("{}-wal", path.display()));
        let shm = PathBuf::from(format!("{}-shm", path.display()));
        assert!(wal.is_file());
        assert!(shm.is_file());
        drop(connection);
        drop(store);
        assert!(
            wal.is_file(),
            "persistent WAL must not be unlinked at last close"
        );
        assert!(
            shm.is_file(),
            "persistent SHM must not be unlinked at last close"
        );
    }

    #[test]
    fn sqlite_lock_retry_retries_only_transient_writer_errors() {
        let mut attempts = 0;
        let result = super::retry_sqlite_write(|| {
            attempts += 1;
            if attempts < 3 {
                Err("database is locked".to_string())
            } else {
                Ok("committed")
            }
        });
        assert_eq!(result.unwrap(), "committed");
        assert_eq!(attempts, 3);

        let mut permanent_attempts = 0;
        let result = super::retry_sqlite_write(|| {
            permanent_attempts += 1;
            Err::<(), _>("schema is invalid".to_string())
        });
        assert_eq!(result.unwrap_err(), "schema is invalid");
        assert_eq!(permanent_attempts, 1);
    }

    #[test]
    fn ranked_hidden_glob_does_not_exclude_regular_source_files() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("source");
        std::fs::create_dir(&root).unwrap();
        let file = root.join("main.rs");
        std::fs::write(&file, "pub fn visible() {}\n").unwrap();
        let excludes = super::compile_excludes(&["**/.*".into()]).unwrap();
        assert!(!super::excluded(&file, &root, &excludes));
        let directory = root.join("src");
        std::fs::create_dir(&directory).unwrap();
        assert!(!super::excluded(&directory, &root, &excludes));
        let hidden = root.join(".env");
        std::fs::write(&hidden, "hidden").unwrap();
        assert!(super::excluded(&hidden, &root, &excludes));
        let git = root.join(".git");
        std::fs::create_dir(&git).unwrap();
        assert!(super::excluded(&git, &root, &excludes));
        let dependencies = root.join("node_modules");
        std::fs::create_dir(&dependencies).unwrap();
        let excludes = super::compile_excludes(&["**/node_modules/**".into()]).unwrap();
        assert!(super::excluded(&dependencies, &root, &excludes));
        let (count, _) =
            super::build_root_index(&root, &["**/.*".into(), "**/node_modules/**".into()], 1024)
                .unwrap();
        assert_eq!(
            count, 1,
            "visible source must be indexed; hidden/dependency paths must not"
        );
    }
    #[test]
    fn source_manifest_admits_only_explicit_files_before_extraction_and_persistence() {
        use super::*;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("source");
        fs::create_dir(&root).unwrap();
        let allowed = root.join("main.rs");
        let denied = root.join("secret.json");
        fs::write(&allowed, "pub fn allowed_canary() {}\n").unwrap();
        fs::write(&denied, "private credential canary never store").unwrap();
        let manifest = temp.path().join("manifest.json");
        fs::write(
            &manifest,
            serde_json::to_vec(&serde_json::json!({"version":1,"files":[allowed]})).unwrap(),
        )
        .unwrap();
        let roots = BTreeMap::from([("source".into(), vec![root.clone()])]);
        let policy = SourcePolicy::load(&manifest, &roots).unwrap();
        let mut index = PersistentIndex::open(temp.path().join("index.sqlite")).unwrap();
        index.source_policy = Some(Arc::new(policy));
        let matcher = compile_excludes(&[]).unwrap();
        for path in [&allowed, &denied] {
            let (_, _, documents, _) = scan_directory_unit(
                path,
                &root,
                &matcher,
                1024,
                false,
                None,
                None,
                Some(&index),
                None,
                false,
                None,
                None,
            )
            .unwrap();
            for document in documents {
                index.replace_indexed_document(&document).unwrap();
            }
        }
        assert_eq!(index.document_count().unwrap(), 1);
        assert_eq!(
            index.candidates("allowed_canary").unwrap(),
            vec![allowed.clone()]
        );
        assert!(index.candidates("credential").unwrap().is_empty());
        assert!(index.replace_document(&denied, "bypass attempt").is_err());
        let new_file = root.join("new.rs");
        fs::write(&new_file, "pub fn unadmitted_canary() {}\n").unwrap();
        let (_, _, documents, _) = scan_directory_unit(
            &new_file,
            &root,
            &matcher,
            1024,
            false,
            None,
            None,
            Some(&index),
            None,
            false,
            None,
            None,
        )
        .unwrap();
        assert!(documents.is_empty());
        // Reconciliation and metadata-only events share the same gate.
        let config = IndexActivityConfig {
            metadata_only_globs: vec!["**".into()],
            ..Default::default()
        };
        reconcile_event_paths(
            &BTreeSet::from([denied.clone(), new_file.clone()]),
            &BTreeMap::new(),
            &roots,
            &[],
            &config,
            &mut BTreeMap::new(),
            &Arc::new(RwLock::new(IndexSnapshot::default())),
            1024,
            None,
            None,
            &index,
            None,
            None,
        );
        assert_eq!(index.document_count().unwrap(), 1);
        // A refreshed manifest revokes old persisted rows before they can be
        // served after restart, even when the weekly rebuild is not due.
        index.prune_except(&BTreeSet::new()).unwrap();
        assert_eq!(index.document_count().unwrap(), 0);
    }

    #[test]
    #[cfg(unix)]
    fn source_manifest_symlink_root_and_file_fail_closed() {
        use super::*;
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("source");
        fs::create_dir(&root).unwrap();
        let file = root.join("main.rs");
        fs::write(&file, "allowed").unwrap();
        let outside = temp.path().join("outside.rs");
        fs::write(&outside, "forbidden").unwrap();
        let manifest = temp.path().join("manifest.json");
        let roots = BTreeMap::from([("source".into(), vec![root.clone()])]);
        fs::write(
            &manifest,
            serde_json::to_vec(&serde_json::json!({"version":1,"files":[file]})).unwrap(),
        )
        .unwrap();
        let policy = SourcePolicy::load(&manifest, &roots).unwrap();
        fs::remove_file(&file).unwrap();
        symlink(&outside, &file).unwrap();
        assert!(!policy.allows_file(&file));
        assert!(SourcePolicy::load(&manifest, &roots).is_err());
        let linked_root = temp.path().join("linked");
        symlink(&root, &linked_root).unwrap();
        let linked_roots = BTreeMap::from([("source".into(), vec![linked_root])]);
        assert!(SourcePolicy::load(&manifest, &linked_roots).is_err());
        let config = IndexActivityConfig {
            source_manifest: Some(temp.path().join("missing")),
            ..Default::default()
        };
        let manager = IndexManager::start_with_guard(
            roots,
            vec![],
            1024,
            1000,
            RebuildGuardConfig::default(),
            config,
            Some(temp.path().join("never.sqlite")),
            SttConfig::default(),
            OcrConfig::default(),
        );
        assert!(!manager.is_enabled());
        assert_eq!(manager.status().state, IndexState::Degraded);
        assert!(!temp.path().join("never.sqlite").exists());
    }
    #[test]
    fn persistent_index_clones_share_one_schema_initialization_guard() {
        use super::*;

        let temp = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(temp.path().join("index.sqlite")).unwrap();
        let clone = index.clone();

        assert!(Arc::ptr_eq(
            &index.schema_initialized,
            &clone.schema_initialized
        ));
        index.connection().unwrap();
        clone.connection().unwrap();
        assert!(*index.schema_initialized.lock().unwrap());
        assert!(clone
            .connection()
            .unwrap()
            .query_row(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='grepmesh_extraction_cache'",
                [],
                |_| Ok(()),
            )
            .is_ok());
    }

    #[test]
    fn activity_root_recent_metadata_fails_closed() {
        use super::*;

        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("recent.md"), "no contents are read").unwrap();
        assert!(!activity_root_is_quiet(
            root.path(),
            unix_time_ms(),
            60_000,
            MAX_ACTIVITY_ROOT_STAT_ENTRIES
        ));
        assert!(!activity_root_is_quiet(
            &root.path().join("missing"),
            unix_time_ms(),
            60_000,
            MAX_ACTIVITY_ROOT_STAT_ENTRIES
        ));
    }

    #[test]
    fn one_hot_directory_cannot_suspend_all_roots_for_hours() {
        use super::*;
        let activity = BTreeMap::from([(
            PathBuf::from("busy"),
            DirectoryActivityState {
                hot_until_ms: 21_600_000,
                ..Default::default()
            },
        )]);
        assert!(activity_quiet_delay(&activity, 0) <= RECONCILE_TICK);
        assert_eq!(activity_quiet_delay(&activity, 21_600_000), Duration::ZERO);
    }

    #[test]
    fn startup_guard_compares_contents_not_capture_time() {
        let root = PathBuf::from("root");
        let empty = BTreeMap::new();
        let hot = BTreeMap::from([(
            root.clone(),
            DirectoryActivityState {
                hot_until_ms: 10,
                ..Default::default()
            },
        )]);
        let previous = activity_guard_snapshot(&empty, 10, &[], 1);
        for (existing, next, expected) in [
            (None, activity_guard_snapshot(&empty, 10, &[], 2), true),
            (
                Some(&previous),
                activity_guard_snapshot(&empty, 10, &[], 2),
                false,
            ),
            (
                Some(&previous),
                activity_guard_snapshot(&hot, 10, &[], 2),
                true,
            ),
            (
                Some(&previous),
                activity_guard_snapshot(&empty, 10, &[root], 2),
                true,
            ),
        ] {
            assert_eq!(activity_guard_changed(existing, &next), expected);
        }
    }

    #[test]
    fn watch_coverage_publication_waits_for_audit_without_retaining_stale_coverage() {
        for (updates, before, after) in [
            (vec!["complete"], None, "complete"),
            (vec!["partial"], Some("partial"), "partial"),
            (
                vec!["watch-and-scan"],
                Some("watch-and-scan"),
                "watch-and-scan",
            ),
            (vec!["complete", "partial"], Some("partial"), "partial"),
            (vec!["partial", "complete"], None, "complete"),
        ] {
            let mut status = super::MaintenanceStatus::default();
            for coverage in updates {
                status.record_watch_coverage(coverage);
            }
            assert_eq!(status.watch_coverage.as_deref(), before);
            status.finish_watch_audit();
            assert_eq!(status.watch_coverage.as_deref(), Some(after));
            status.record_watch_coverage("complete");
            assert_eq!(status.watch_coverage.as_deref(), Some("complete"));
        }
        let mut status = super::MaintenanceStatus::default();
        status.finish_watch_audit();
        assert!(status.watch_coverage.is_none());
        status.record_watch_coverage("complete");
        assert_eq!(status.watch_coverage.as_deref(), Some("complete"));
    }

    #[test]
    fn startup_audit_survives_a_failed_recovery_write() {
        for restart in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("index.sqlite");
            let index = PersistentIndex::open(db.clone()).unwrap();
            let mut connection = index.connection().unwrap();
            assert_eq!(scan_journal::begin(&mut connection, "docs", 1).unwrap(), 1);
            drop(connection);
            assert!(!index.begin_startup_watch_audit().unwrap());
            index
                .connection()
                .unwrap()
                .execute_batch(
                    "CREATE TRIGGER fail_watch_recovery BEFORE INSERT ON grepmesh_metadata
                     WHEN NEW.key = 'watch_recovery'
                     BEGIN SELECT RAISE(ABORT, 'recovery write failed'); END;",
                )
                .unwrap();
            assert!(index.finish_startup_watch_audit(true).is_err());
            assert_eq!(index.watch_recovery().unwrap(), None);

            let index = if restart {
                drop(index);
                let reopened = PersistentIndex::open(db).unwrap();
                assert!(reopened.begin_startup_watch_audit().unwrap());
                reopened
            } else {
                index
            };
            let mut connection = index.connection().unwrap();
            connection
                .execute_batch("DROP TRIGGER fail_watch_recovery;")
                .unwrap();
            index.finish_startup_watch_audit(true).unwrap();
            assert_eq!(index.watch_recovery().unwrap(), Some(1));
            assert!(!index.begin_startup_watch_audit().unwrap());
            index.finish_startup_watch_audit(false).unwrap();
            assert_eq!(index.watch_recovery().unwrap(), Some(1));

            // The interrupted pass was started before the recovery request.
            assert_eq!(scan_journal::begin(&mut connection, "docs", 2).unwrap(), 1);
            index.mark_full_rebuild_ms(3, "docs").unwrap();
            assert_eq!(index.watch_recovery().unwrap(), Some(1));
            assert_eq!(scan_journal::begin(&mut connection, "docs", 4).unwrap(), 4);
            index.mark_full_rebuild_ms(5, "docs").unwrap();
            assert_eq!(index.watch_recovery().unwrap(), None);
        }
    }

    #[test]
    fn activity_guard_snapshot_survives_restart_and_bootstrap_fails_closed() {
        use super::*;

        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("index.activity-guard.json");
        let root = temp.path().join("home");
        let source = root.join("agents-projects/grepmesh/docs");
        fs::create_dir_all(&source).unwrap();
        let roots = BTreeMap::from([("home".to_string(), vec![root.clone()])]);
        let config = IndexActivityConfig {
            hot_cooldown_ms: 60_000,
            activity_bucket_roots: vec![source.clone()],
            ..Default::default()
        };
        let now = unix_time_ms();
        let parent = root.join("agents-projects");
        let parent_state = DirectoryActivityState {
            window_started_ms: now,
            events: config.hot_event_threshold,
            changed_bytes: config.hot_changed_bytes_threshold,
            hot_until_ms: now.saturating_add(config.hot_cooldown_ms),
            last_event_ms: now,
            metadata_only: true,
            debounce_ms: config.hot_debounce_ms,
            ..Default::default()
        };
        let activity = BTreeMap::from([
            (parent.clone(), parent_state.clone()),
            (source.clone(), parent_state.clone()),
        ]);

        save_activity_guard(&path, &activity, config.window_ms, &[source.clone()]).unwrap();
        let restored = load_activity_guard(&path, &roots, &config, true);
        assert!(activity_bucket_is_hot(
            &restored,
            &source,
            now,
            &config.activity_bucket_roots
        ));
        assert_eq!(
            restored[&parent].hot_until_ms,
            activity[&parent].hot_until_ms
        );

        let mut cooled = activity.clone();
        cooled.get_mut(&source).unwrap().hot_until_ms = 0;
        cooled.get_mut(&source).unwrap().metadata_only = false;
        save_activity_guard(
            &path,
            &cooled,
            config.window_ms,
            &config.activity_bucket_roots,
        )
        .unwrap();
        let restored_cold = load_activity_guard_at(
            &path,
            &roots,
            &config,
            true,
            now.saturating_add(config.hot_cooldown_ms.saturating_mul(2)),
        );
        assert!(!activity_bucket_is_hot(
            &restored_cold,
            &source,
            now,
            &config.activity_bucket_roots
        ));

        let seeded = load_activity_guard(&temp.path().join("missing.json"), &roots, &config, true);
        assert!(activity_bucket_is_hot(
            &seeded,
            &source,
            now,
            &config.activity_bucket_roots
        ));
        assert!(seeded[&root].metadata_only);

        let index_path = temp.path().join("index.sqlite3");
        assert!(is_index_storage_path(
            &index_path.with_extension("activity-guard.json"),
            &index_path
        ));
        assert!(is_index_storage_path(
            &temp.path().join(".grepmesh-activity-guard-temp"),
            &index_path
        ));
    }

    #[test]
    fn configured_source_bucket_uses_its_activity_not_sibling_cooldown() {
        use super::*;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("home");
        let source = root.join("agents-projects/grepmesh/docs");
        let quiet_source = root.join("agents-projects/quiet-project/docs");
        let sibling = root.join("agents-projects/another-project/README.md");
        fs::create_dir_all(&source).unwrap();
        fs::create_dir_all(&quiet_source).unwrap();
        fs::create_dir_all(sibling.parent().unwrap()).unwrap();
        let guarded_file = source.join("canary.md");
        fs::write(&guarded_file, "GUARDED_SOURCE_BODY").unwrap();
        let index = PersistentIndex::open(temp.path().join("index.sqlite3")).unwrap();
        let roots = BTreeMap::from([("home".into(), vec![root.clone()])]);
        let config = IndexActivityConfig {
            activity_bucket_roots: vec![source.clone(), quiet_source.clone()],
            hot_event_threshold: 2,
            hot_changed_bytes_threshold: u64::MAX,
            ..Default::default()
        };
        let parent_bucket = root.join("agents-projects");
        let now = unix_time_ms();
        let parent_until = now.saturating_add(60_000);
        let mut activity = BTreeMap::from([(
            parent_bucket.clone(),
            DirectoryActivityState {
                window_started_ms: now,
                events: config.hot_event_threshold - 1,
                hot_until_ms: parent_until,
                ..Default::default()
            },
        )]);
        let snapshot = Arc::new(RwLock::new(IndexSnapshot::default()));

        let reconcile_one = |path: &Path, activity: &mut BTreeMap<_, _>| {
            reconcile_event_paths(
                &BTreeSet::from([path.to_path_buf()]),
                &BTreeMap::from([(path.to_path_buf(), 1)]),
                &roots,
                &[],
                &config,
                activity,
                &snapshot,
                0,
                None,
                None,
                &index,
                None,
                None,
            );
        };

        reconcile_one(&guarded_file, &mut activity);
        assert!(!activity[&source].metadata_only);
        let first_metadata = fs::metadata(&guarded_file).unwrap();
        let first_body = index
            .cached_body(
                &guarded_file,
                first_metadata.len(),
                metadata_mtime_ns(&first_metadata),
            )
            .unwrap()
            .unwrap();
        assert!(first_body.contains("GUARDED_SOURCE_BODY"));

        fs::write(&guarded_file, "UPDATED_GUARDED_SOURCE_BODY").unwrap();
        reconcile_one(&guarded_file, &mut activity);
        let guarded_until = activity[&source].hot_until_ms;
        assert!(guarded_until > unix_time_ms());
        assert!(!activity[&source].metadata_only);
        let guarded_metadata = fs::metadata(&guarded_file).unwrap();
        let guarded_body = index
            .cached_body(
                &guarded_file,
                guarded_metadata.len(),
                metadata_mtime_ns(&guarded_metadata),
            )
            .unwrap()
            .unwrap();
        assert!(guarded_body.contains("UPDATED_GUARDED_SOURCE_BODY"));

        fs::write(&sibling, "SIBLING_ACTIVITY").unwrap();
        reconcile_one(&sibling, &mut activity);
        assert!(activity[&parent_bucket].hot_until_ms >= guarded_until);
        assert!(activity[&parent_bucket].hot_until_ms >= parent_until);
        assert_eq!(activity[&source].hot_until_ms, guarded_until);
        assert!(!activity_bucket_is_hot(
            &activity,
            &source,
            guarded_until.saturating_add(1),
            &config.activity_bucket_roots
        ));

        activity.get_mut(&parent_bucket).unwrap().hot_until_ms = unix_time_ms() - 1;
        activity.get_mut(&parent_bucket).unwrap().events = 0;
        let quiet_file = quiet_source.join("source.md");
        fs::write(&quiet_file, "QUIET_SOURCE_BODY").unwrap();
        reconcile_one(&quiet_file, &mut activity);
        assert!(!activity[&quiet_source].metadata_only);
        let quiet_metadata = fs::metadata(&quiet_file).unwrap();
        let quiet_body = index
            .cached_body(
                &quiet_file,
                quiet_metadata.len(),
                metadata_mtime_ns(&quiet_metadata),
            )
            .unwrap()
            .unwrap();
        assert!(quiet_body.contains("QUIET_SOURCE_BODY"));
    }

    #[cfg(feature = "ocr")]
    #[cfg(feature = "ocr")]
    #[test]
    fn empty_ocr_disposition_is_atomic_versioned_and_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty-result.png");
        fs::write(&path, b"unchanged source").unwrap();
        let database = dir.path().join("index.sqlite3");
        let store = PersistentIndex::open(database.clone()).unwrap();
        store
            .replace_document(&path, "old searchable body")
            .unwrap();
        store.defer_ocr(&path).unwrap();
        let metadata = fs::metadata(&path).unwrap();
        let version = (metadata.len(), metadata_mtime_ns(&metadata));
        let connection = store.connection().unwrap();
        connection.execute_batch("CREATE TRIGGER empty_receipt_failure BEFORE INSERT ON grepmesh_ocr_empty_results BEGIN SELECT RAISE(ABORT,'controlled receipt failure'); END;").unwrap();
        assert!(store
            .remove_document_with_empty(&path, Some(version))
            .is_err());
        assert_eq!(store.load_pending_ocr().unwrap().0, vec![path.clone()]);
        assert_eq!(store.candidates("searchable").unwrap(), vec![path.clone()]);
        assert!(!store
            .ocr_terminal_empty(&path, version.0, version.1)
            .unwrap());
        connection
            .execute_batch("DROP TRIGGER empty_receipt_failure;")
            .unwrap();
        store
            .remove_document_with_empty(&path, Some(version))
            .unwrap();
        drop(connection);
        drop(store);
        let store = PersistentIndex::open(database).unwrap();
        assert!(store
            .ocr_terminal_empty(&path, version.0, version.1)
            .unwrap());
        assert!(!store
            .ocr_terminal_empty(&path, version.0, version.1 + 1)
            .unwrap());
        assert!(store.load_pending_ocr().unwrap().0.is_empty());
        assert!(store.candidates("searchable").unwrap().is_empty());
        assert_eq!(fs::read(&path).unwrap(), b"unchanged source");
    }

    #[test]
    fn ocr_failure_ledger_survives_reopen_and_resets_for_new_version() {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("index.sqlite3");
        let path = dir.path().join("retained.png");
        fs::write(&path, b"preserved input").unwrap();
        let store = PersistentIndex::open(database.clone()).unwrap();
        assert_eq!(store.record_ocr_failures(&path, 14, 100, 2).unwrap(), 2);
        drop(store);
        let store = PersistentIndex::open(database).unwrap();
        assert_eq!(store.ocr_failure_count(&path, 14, 100).unwrap(), 2);
        assert_eq!(store.record_ocr_failures(&path, 14, 100, 1).unwrap(), 3);
        assert_eq!(store.record_ocr_failures(&path, 14, 100, 1).unwrap(), 4);
        assert_eq!(store.record_ocr_failures(&path, 14, 100, 5).unwrap(), 4);
        store.remove_document(&path).unwrap();
        assert_eq!(store.ocr_failure_count(&path, 14, 100).unwrap(), 4);
        assert_eq!(fs::read(&path).unwrap(), b"preserved input");
        assert_eq!(store.ocr_failure_count(&path, 14, 101).unwrap(), 0);
        assert_eq!(store.record_ocr_failures(&path, 14, 101, 1).unwrap(), 1);
        store
            .replace_indexed_document(&IndexedDocument {
                stamp: None,
                path: path.clone(),
                size: 14,
                mtime_ns: 101,
                body: "recognized".into(),
            })
            .unwrap();
        assert_eq!(store.ocr_failure_count(&path, 14, 101).unwrap(), 0);
    }

    #[cfg(feature = "ocr")]
    #[test]
    fn ocr_failure_budget_stops_dispatch_and_rescan_without_deleting_input() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("retained.png");
        fs::write(&path, b"original input").unwrap();
        let store = PersistentIndex::open(dir.path().join("index.sqlite3")).unwrap();
        let ocr = OcrEngine::new(OcrConfig {
            backend: "mesh".into(),
            ..Default::default()
        })
        .unwrap();
        ocr.attach_pending_store(store.clone()).unwrap();
        let metadata = fs::metadata(&path).unwrap();
        let size = metadata.len();
        let mtime_ns = metadata_mtime_ns(&metadata);
        // No available worker is a deferred transport/admission outcome, not a native failure.
        assert!(ocr.extract_image(&path).is_err());
        assert_eq!(store.ocr_failure_count(&path, size, mtime_ns).unwrap(), 0);
        store.record_ocr_failures(&path, size, mtime_ns, 4).unwrap();
        assert_eq!(ocr.extract_image(&path).unwrap(), "");
        let matcher = compile_excludes(&[]).unwrap();
        let (_, _, documents, _) = scan_directory_unit(
            &path,
            dir.path(),
            &matcher,
            0,
            false,
            None,
            Some(&ocr),
            Some(&store),
            None,
            false,
            None,
            None,
        )
        .unwrap();
        assert!(documents.is_empty());
        assert!(store.load_pending_ocr().unwrap().0.is_empty());
        assert_eq!(store.ocr_failure_count(&path, size, mtime_ns).unwrap(), 4);
        assert_eq!(fs::read(&path).unwrap(), b"original input");
        fs::write(&path, b"new larger generation").unwrap();
        let (_, _, documents, _) = scan_directory_unit(
            &path,
            dir.path(),
            &matcher,
            0,
            false,
            None,
            Some(&ocr),
            Some(&store),
            None,
            false,
            None,
            None,
        )
        .unwrap();
        assert!(documents.is_empty());
        assert_eq!(store.load_pending_ocr().unwrap().0, vec![path]);
    }

    #[test]
    fn deferred_input_action_table() {
        use super::*;
        for (metadata_only, exhausted, expected) in [
            (false, false, DeferredInputAction::LeaveToWorker),
            (false, true, DeferredInputAction::CompleteExhausted),
            (true, false, DeferredInputAction::MetadataDocument),
            (true, true, DeferredInputAction::MetadataDocument),
        ] {
            assert_eq!(deferred_input_action(metadata_only, exhausted), expected);
        }
    }

    #[test]
    fn empty_result_cannot_acknowledge_a_newer_file_version() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("changed.png");
        fs::write(&path, []).unwrap();
        let before = fs::metadata(&path).unwrap();
        let store = PersistentIndex::open(dir.path().join("index.sqlite3")).unwrap();
        let ocr = OcrEngine::new(OcrConfig {
            backend: "mesh".into(),
            ..Default::default()
        })
        .unwrap();
        ocr.attach_pending_store(store.clone()).unwrap();
        ocr.defer_path(&path).unwrap();
        fs::write(&path, "new input arrived during inference").unwrap();
        let matcher = compile_excludes(&[]).unwrap();
        let context = ScanContext {
            dispatch_mesh: true,
            root: dir.path(),
            root_device: None,
            excludes: &matcher,
            max_file_bytes: 0,
            build_candidates: false,
            stt: None,
            ocr: Some(&ocr),
            persistent: Some(&store),
            persistent_reader: None,
            background_io: None,
            metadata_only: None,
        };
        complete_empty_ocr(&path, &context, &ocr, Some(&before)).unwrap();
        assert_eq!(store.load_pending_ocr().unwrap().0, vec![path.clone()]);
        assert!(ocr.is_deferred(&path));
        assert!(path.exists());
    }

    #[cfg(feature = "ocr")]
    #[test]
    fn in_flight_input_cannot_be_acknowledged_by_metadata_scan() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("active.png");
        fs::write(&path, "input").unwrap();
        let store = PersistentIndex::open(dir.path().join("index.sqlite3")).unwrap();
        let ocr = Arc::new(
            OcrEngine::new(OcrConfig {
                backend: "mesh".into(),
                ..Default::default()
            })
            .unwrap(),
        );
        ocr.attach_pending_store(store.clone()).unwrap();
        ocr.defer_path(&path).unwrap();
        let lease = ocr.claim_retry(&path).unwrap();
        assert!(ocr.claim_retry(&path).is_none());
        let matcher = compile_excludes(&[]).unwrap();
        let metadata = compile_excludes(&["**/*.png".into()]).unwrap();
        let (_, _, documents, _) = scan_directory_unit(
            &path,
            dir.path(),
            &matcher,
            0,
            false,
            None,
            Some(&ocr),
            Some(&store),
            Some(&metadata),
            false,
            None,
            None,
        )
        .unwrap();
        assert!(documents.is_empty());
        assert_eq!(store.load_pending_ocr().unwrap().0, vec![path.clone()]);
        drop(lease);
        assert!(!ocr.is_in_flight(&path));
    }

    #[test]
    fn mesh_discovery_queues_durably_and_excludes_never_enter_ocr() {
        let dir = tempfile::tempdir().unwrap();
        let image = dir.path().join("new.png");
        let ignored = dir.path().join("node_modules/ignored.png");
        let empty = dir.path().join("empty.png");
        fs::write(&empty, []).unwrap();
        fs::create_dir_all(ignored.parent().unwrap()).unwrap();
        fs::write(
            &image,
            "deliberately undecodable; discovery must not run OCR",
        )
        .unwrap();
        fs::write(&ignored, "excluded content must not reach OCR").unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite3")).unwrap();
        let ocr = OcrEngine::new(OcrConfig {
            backend: "mesh".into(),
            ..Default::default()
        })
        .unwrap();
        ocr.attach_pending_store(index.clone()).unwrap();
        let matcher = compile_excludes(&["**/node_modules/**".into()]).unwrap();
        for path in [&image, &ignored, &empty] {
            let (_, _, documents, _) = scan_directory_unit(
                path,
                dir.path(),
                &matcher,
                0,
                false,
                None,
                Some(&ocr),
                Some(&index),
                None,
                false,
                None,
                None,
            )
            .unwrap();
            assert!(documents.is_empty());
        }
        assert_eq!(index.load_pending_ocr().unwrap().0, vec![image.clone()]);
        assert!(!ocr.is_deferred(&ignored));
        assert!(!ocr.is_deferred(&empty));
        assert!(empty.exists());
        // An old excluded entry retires without any worker or content decoder.
        index
            .replace_document(&ignored, "obsolete indexed ignored text")
            .unwrap();
        ocr.defer_path(&ignored).unwrap();
        retry_ocr_path(
            &ignored,
            &BTreeMap::from([("local".into(), vec![dir.path().into()])]),
            &["**/node_modules/**".into()],
            &Default::default(),
            0,
            None,
            &ocr,
            &index,
        );
        assert!(!ocr.is_deferred(&ignored));
        assert!(index.cached_body(&ignored, 0, 0).unwrap().is_none());
        assert_eq!(index.load_pending_ocr().unwrap().0, vec![image]);
        assert!(ignored.exists());
    }

    #[test]
    fn energy_recovery_watch_filters_nested_excluded_subtrees() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for child in [
            "healthy/src",
            "healthy/node_modules/dependency",
            "healthy/.git/objects",
        ] {
            std::fs::create_dir_all(root.join(child)).unwrap();
        }
        let mut watched = std::collections::BTreeSet::new();
        let errors = super::register_watch_root(
            root,
            &super::compile_excludes(&["**/node_modules/**".into(), "**/.git/**".into()]).unwrap(),
            &mut |path| {
                if path == root {
                    return Err(notify::Error::generic("one recursive boundary"));
                }
                watched.insert(path.to_path_buf());
                Ok(())
            },
        );
        assert!(!errors.is_empty());
        assert!(
            watched.contains(&root.join("healthy/src")),
            "healthy nested directories need their own filtered watch"
        );
        assert!(!watched
            .iter()
            .any(|p| p.starts_with(root.join("healthy/node_modules"))
                || p.starts_with(root.join("healthy/.git"))));
    }

    #[test]
    fn energy_recovery_watch_error_keeps_healthy_siblings() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for name in ["healthy-a", "broken", "healthy-b", ".git"] {
            std::fs::create_dir(root.join(name)).unwrap();
        }
        let mut registered = std::collections::BTreeSet::new();
        let errors = super::register_watch_root(
            root,
            &super::compile_excludes(&["**/.git/**".into()]).unwrap(),
            &mut |path| {
                if path == root || path == root.join("broken") {
                    Err(notify::Error::io(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        "registration boundary",
                    ))
                    .add_path(path.to_path_buf()))
                } else {
                    registered.insert(path.to_path_buf());
                    Ok(())
                }
            },
        );
        assert!(registered.contains(&root.join("healthy-a")));
        assert!(registered.contains(&root.join("healthy-b")));
        assert!(!registered.contains(&root.join(".git")));
        assert!(!errors.is_empty());
    }

    #[test]
    fn disappeared_subtree_watch_race_is_ignored_without_hiding_other_errors() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let disappeared = root.join("ephemeral");
        let healthy = root.join("stable");
        std::fs::create_dir(&disappeared).unwrap();
        std::fs::create_dir(&healthy).unwrap();
        let mut watched = BTreeSet::new();
        let errors =
            super::register_watch_root(root, &super::compile_excludes(&[]).unwrap(), &mut |path| {
                if path == disappeared {
                    std::fs::remove_dir(path).unwrap();
                    return Err(notify::Error::io(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        "directory disappeared before watch registration",
                    ))
                    .add_path(path.to_path_buf()));
                }
                watched.insert(path.to_path_buf());
                Ok(())
            });
        assert!(watched.contains(&healthy));
        assert!(
            errors.is_empty(),
            "transient NotFound should not be reported"
        );
    }

    #[test]
    fn energy_recovery_metadata_scan_waits_for_document_commit() {
        use super::*;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root");
        std::fs::create_dir_all(root.join(".tmpbin")).unwrap();
        let path = root.join(".tmpbin/pending.png");
        std::fs::write(&path, b"metadata input, not an image").unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let ocr = OcrEngine::new(OcrConfig {
            backend: "mesh".into(),
            ..OcrConfig::default()
        })
        .unwrap();
        ocr.attach_pending_store(index.clone()).unwrap();
        ocr.defer_path(&path).unwrap();
        let matcher = compile_excludes(&[]).unwrap();
        let metadata = compile_excludes(&["**/.tmpbin/**".into()]).unwrap();
        let (_, _, documents, _) = scan_directory_unit(
            &path,
            &root,
            &matcher,
            1024,
            false,
            None,
            Some(&ocr),
            Some(&index),
            Some(&metadata),
            false,
            None,
            None,
        )
        .unwrap();
        assert!(
            ocr.is_deferred(&path),
            "scan must not acknowledge before the FTS commit"
        );
        assert_eq!(index.load_pending_ocr().unwrap().0, vec![path.clone()]);
        assert_eq!(documents.len(), 1);
        index.replace_indexed_document(&documents[0]).unwrap();
        ocr.forget_deferred(&path);
        assert!(index.load_pending_ocr().unwrap().0.is_empty());
        assert!(index
            .cached_body(&path, documents[0].size, documents[0].mtime_ns)
            .unwrap()
            .unwrap()
            .contains("modified_ns:"));
    }

    #[test]
    fn database_size_includes_sidecars_without_opening_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("index.sqlite");
        std::fs::write(&path, [0u8; 11]).unwrap();
        std::fs::write(dir.path().join("index.sqlite-wal"), [0u8; 7]).unwrap();
        std::fs::write(dir.path().join("index.sqlite-shm"), [0u8; 3]).unwrap();
        let mut manager = super::IndexManager::disabled();
        manager.persistent = Some(super::PersistentIndex {
            path,
            schema_initialized: Arc::new(Mutex::new(false)),
            readers: Arc::default(),
            recent: Arc::default(),
            writer: Arc::default(),
            source_policy: None,
            archived_versions: Arc::default(),
            background_io: None,
        });
        assert_eq!(manager.database_bytes(), Some(21));
        std::fs::remove_file(dir.path().join("index.sqlite-wal")).unwrap();
        assert_eq!(manager.database_bytes(), Some(14));
        manager.snapshot.write().unwrap().current_path = Some("/stale".into());
        assert_eq!(manager.status().current_path, None);
    }
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn rename_only_schedules_subtree_for_directory_or_unknown_target() {
        assert!(!needs_subtree_scan(true, Some(false)));
        assert!(needs_subtree_scan(true, Some(true)));
        assert!(needs_subtree_scan(true, None));
        assert!(!needs_subtree_scan(false, None));
    }

    #[test]
    fn created_subtree_recovers_nested_files_but_directory_metadata_does_not_rescan() {
        let temp_root = Path::new(".tmp/index-tests");
        fs::create_dir_all(temp_root).unwrap();
        let fixture = tempfile::tempdir_in(temp_root).unwrap();
        let root = fixture.path().join("watched");
        fs::create_dir(&root).unwrap();
        let index = PersistentIndex::open(fixture.path().join("index.sqlite")).unwrap();
        let nested = root.join("new-subtree/nested");
        fs::create_dir_all(&nested).unwrap();
        let file = nested.join("missed-child-event.txt");
        fs::write(&file, "CREATED_SUBTREE_TOKEN").unwrap();
        let new_directory = fs::canonicalize(root.join("new-subtree")).unwrap();
        let roots = BTreeMap::from([("home".into(), vec![root.clone()])]);
        let activity_config = IndexActivityConfig::default();
        let mut activity = BTreeMap::new();
        assert!(new_subtree_event(EventKind::Create(CreateKind::Folder)));
        assert!(new_subtree_event(EventKind::Modify(ModifyKind::Name(
            RenameMode::To
        ))));
        let mut c = index.connection().unwrap();
        event_queue::init(&c).unwrap();
        let expand = |dir: PathBuf| {
            reconcile_new_subtrees(
                &BTreeMap::from([(dir.clone(), 1)]),
                &roots,
                &[],
                &activity_config,
                &index,
                &mut DirectoryCursors::new(),
            )
            .contains(&dir)
        };
        assert!(expand(new_directory.clone()));
        assert!(index
            .candidates("CREATED_SUBTREE_TOKEN")
            .unwrap()
            .is_empty());
        let queued =
            || event_queue::select_page(event_queue::candidates(&c, u64::MAX >> 1, 0).unwrap());
        let child = nested.canonicalize().unwrap();
        assert!(queued()[&child].event.new_subtree);
        assert!(expand(child));
        let key = file.canonicalize().unwrap();
        assert!(!queued()[&key].event.new_subtree);
        let batch = BTreeMap::from([(key.clone(), PendingIndexEvent::default())]);
        event_queue::enqueue(&mut c, &batch, 1).unwrap();
        let version = || {
            c.query_row(
                "SELECT version,priority FROM grepmesh_events WHERE path=?1",
                [key.to_str().unwrap()],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            )
            .unwrap()
        };
        let latest = version();
        assert!(expand(nested.canonicalize().unwrap()));
        assert_eq!(version(), latest);
        reconcile_event_paths(
            &BTreeSet::from([key]),
            &BTreeMap::new(),
            &roots,
            &[],
            &activity_config,
            &mut activity,
            &Arc::new(RwLock::new(IndexSnapshot::default())),
            0,
            None,
            None,
            &index,
            None,
            None,
        );
        assert!(index
            .candidates("CREATED_SUBTREE_TOKEN")
            .unwrap()
            .contains(&file));

        let late_file = nested.join("ordinary-metadata-child.txt");
        fs::write(&late_file, "METADATA_GUARD_TOKEN").unwrap();
        let metadata_kind =
            EventKind::Modify(ModifyKind::Metadata(notify::event::MetadataKind::Any));
        assert!(!new_subtree_event(metadata_kind));
        let metadata_paths = BTreeSet::from([new_directory.clone()]);
        let event_counts = BTreeMap::from([(new_directory, 1)]);
        let snapshot = Arc::new(RwLock::new(IndexSnapshot::default()));
        reconcile_event_paths(
            &metadata_paths,
            &event_counts,
            &roots,
            &[],
            &activity_config,
            &mut activity,
            &snapshot,
            0,
            None,
            None,
            &index,
            None,
            None,
        );
        assert!(index.candidates("METADATA_GUARD_TOKEN").unwrap().is_empty());
    }

    // Fast unit: real SQLite rows, only local indexed-filter logic.
    // Expected <1s/max5s. Catches stale ignored rows and loss of PDF/OCR filters.
    #[test]
    fn indexed_ocr_filters_ignore_stale_packages_before_hit_limit() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let index = PersistentIndex::open(root.join("index.sqlite3")).unwrap();
        let ignored = root.join("Android/Sdk/stale.pdf");
        let document = root.join("documents/paper.pdf");
        for path in [ignored.clone(), document.clone()] {
            index
                .replace_indexed_document(&IndexedDocument {
                    stamp: None,
                    path,
                    size: 1,
                    mtime_ns: 1,
                    body: "NATIVE_OCR_FILTER_MARKER".into(),
                })
                .unwrap();
        }
        let mut manager = IndexManager::disabled();
        manager.persistent = Some(index);
        manager.snapshot.write().unwrap().state = IndexState::Building;
        assert!(manager
            .search_text_hits_filtered(
                "NATIVE_OCR_FILTER_MARKER",
                root,
                1,
                0,
                true,
                &["**/*.pdf".into()],
                &["**/Android/Sdk/**".into()]
            )
            .is_none());
        manager
            .persistent
            .as_ref()
            .unwrap()
            .mark_full_rebuild_ms(unix_time_ms(), "docs")
            .unwrap();
        let hits = manager
            .search_text_hits_filtered(
                "NATIVE_OCR_FILTER_MARKER",
                root,
                1,
                0,
                true,
                &["**/*.pdf".into()],
                &["**/Android/Sdk/**".into()],
            )
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].path, document);
        assert!(manager
            .search_text_hits_filtered(
                "NATIVE_OCR_FILTER_MARKER",
                root,
                10,
                0,
                true,
                &["**/*.pdf".into(), "!**/documents/**".into()],
                &["**/Android/Sdk/**".into()]
            )
            .unwrap()
            .is_empty());
    }

    fn pending_ocr_status_preserves_underlying_walk_failure() {
        let mut manager = IndexManager::disabled();
        let config = OcrConfig {
            backend: "mesh".into(),
            ..Default::default()
        };
        let ocr = OcrEngine::new(config).unwrap();
        ocr.defer_path(Path::new(".tmp/pending-status-input.png"))
            .unwrap();
        manager.ocr = Some(Arc::new(ocr));
        manager.snapshot.write().unwrap().last_error = Some("underlying walk failure".into());
        let status = manager.status();
        assert_eq!(status.state, IndexState::Degraded);
        assert_eq!(
            status.last_error.as_deref(),
            Some("underlying walk failure; 1 OCR inputs await an available OCR worker")
        );
        assert_eq!(
            manager.snapshot.read().unwrap().last_error.as_deref(),
            Some("underlying walk failure")
        );
    }

    #[test]
    fn disappearing_enumerated_child_does_not_abort_remaining_directory_units() {
        let temp_root = Path::new(".tmp/index-tests");
        fs::create_dir_all(temp_root).unwrap();
        let root = tempfile::tempdir_in(temp_root).unwrap();
        let disappearing = root.path().join("a-transient.txt");
        let surviving = root.path().join("z-surviving.txt");
        fs::write(&disappearing, "temporary generated content").unwrap();
        fs::write(&surviving, "SURVIVING_INDEX_TOKEN").unwrap();
        let units = root_units(root.path(), None).unwrap();
        assert!(units.contains(&disappearing));
        fs::remove_file(&disappearing).unwrap();
        let excludes = compile_excludes(&[]).unwrap();
        let mut count = 0;
        let mut documents = Vec::new();
        for unit in units {
            let (unit_count, _, unit_documents, children) = scan_directory_unit(
                &unit,
                root.path(),
                &excludes,
                0,
                true,
                None,
                None,
                None,
                None,
                false,
                None,
                None,
            )
            .unwrap();
            count += unit_count;
            documents.extend(unit_documents);
            assert!(children.is_empty());
        }
        assert_eq!(count, 1);
        assert_eq!(documents.len(), 1);
        assert_eq!(documents[0].path, surviving);
        assert!(documents[0].body.contains("SURVIVING_INDEX_TOKEN"));
        assert!(root_units(&root.path().join("missing-configured-root"), None).is_err());
    }

    #[test]
    fn durable_ocr_pending_reopens_and_acks_with_fts_commit() {
        let temp_root = Path::new(".tmp/index-tests");
        fs::create_dir_all(temp_root).unwrap();
        let dir = tempfile::tempdir_in(temp_root).unwrap();
        let database = dir.path().join("index.sqlite");
        let path = dir.path().join("scan.png");
        fs::write(&path, "controlled input; no inference is run").unwrap();
        {
            let index = PersistentIndex::open(database.clone()).unwrap();
            index
                .replace_document(&path, "previous durable OCR token")
                .unwrap();
            index.defer_ocr(&path).unwrap();
            index.set_ocr_overflow(true).unwrap();
        }
        let index = PersistentIndex::open(database).unwrap();
        assert_eq!(
            index.load_pending_ocr().unwrap(),
            (vec![path.clone()], true)
        );
        let connection = index.connection().unwrap();
        connection
            .execute_batch(
                "CREATE TRIGGER durable_ocr_ack_failure BEFORE DELETE ON grepmesh_pending_ocr \
             BEGIN SELECT RAISE(ABORT, 'controlled pending ACK failure'); END;",
            )
            .unwrap();
        let error = index
            .replace_document(&path, "replacement durable OCR token")
            .unwrap_err();
        assert!(error.contains("controlled pending ACK failure"));
        assert_eq!(
            index.load_pending_ocr().unwrap(),
            (vec![path.clone()], true)
        );
        assert_eq!(index.candidates("previous").unwrap(), vec![path.clone()]);
        assert!(index.candidates("replacement").unwrap().is_empty());
        connection
            .execute_batch("DROP TRIGGER durable_ocr_ack_failure;")
            .unwrap();
        index
            .replace_document(&path, "replacement durable OCR token")
            .unwrap();
        assert_eq!(index.load_pending_ocr().unwrap(), (Vec::new(), true));
        assert!(index.candidates("previous").unwrap().is_empty());
        assert_eq!(index.candidates("replacement").unwrap(), vec![path.clone()]);
        index.set_ocr_overflow(false).unwrap();
        index.defer_ocr(&path).unwrap();
        // An unchanged cached document still needs to commit its pending ACK.
        index
            .replace_document(&path, "replacement durable OCR token")
            .unwrap();
        assert_eq!(index.load_pending_ocr().unwrap(), (Vec::new(), false));
        assert!(index.ocr_recovery_full_scan_required().unwrap());
        index.mark_full_rebuild_ms(unix_time_ms(), "docs").unwrap();
        assert!(!index.ocr_recovery_full_scan_required().unwrap());
    }

    #[cfg(feature = "ocr")]
    #[test]
    fn empty_mesh_ocr_ack_waits_for_sqlite_commit() {
        let temp_root = Path::new(".tmp/index-tests");
        fs::create_dir_all(temp_root).unwrap();
        let dir = tempfile::tempdir_in(temp_root).unwrap();
        let path = dir.path().join("scan.png");
        fs::write(&path, "controlled input; no inference is run").unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        index
            .replace_document(&path, "previous searchable OCR token")
            .unwrap();
        let metadata = fs::metadata(&path).unwrap();
        let ocr = OcrEngine::new(OcrConfig {
            backend: "mesh".into(),
            ..OcrConfig::default()
        })
        .unwrap();
        ocr.defer_path(&path).unwrap();
        let excludes = GlobSetBuilder::new().build().unwrap();
        let context = ScanContext {
            dispatch_mesh: false,
            root: dir.path(),
            root_device: None,
            excludes: &excludes,
            max_file_bytes: 0,
            build_candidates: false,
            stt: None,
            ocr: Some(&ocr),
            persistent: Some(&index),
            persistent_reader: None,
            background_io: None,
            metadata_only: None,
        };
        let connection = index.connection().unwrap();
        connection
            .execute_batch(
                "CREATE TRIGGER mesh_ocr_ack_fail_delete \
             BEFORE DELETE ON grepmesh_extraction_cache \
             BEGIN SELECT RAISE(ABORT, 'controlled SQLite failure'); END;",
            )
            .unwrap();

        let error = complete_empty_ocr(&path, &context, &ocr, None).unwrap_err();
        assert!(error.contains("controlled SQLite failure"));
        assert!(
            ocr.is_deferred(&path),
            "a rolled-back deletion must retain its retry"
        );
        assert_eq!(index.candidates("previous").unwrap(), vec![path.clone()]);
        assert_eq!(
            index
                .cached_body(&path, metadata.len(), metadata_mtime_ns(&metadata))
                .unwrap()
                .as_deref(),
            Some("previous searchable OCR token")
        );

        connection
            .execute_batch("DROP TRIGGER mesh_ocr_ack_fail_delete;")
            .unwrap();
        assert_eq!(complete_empty_ocr(&path, &context, &ocr, None).unwrap(), 0);
        assert!(
            !ocr.is_deferred(&path),
            "only a committed deletion acknowledges completion"
        );
        assert_eq!(ocr.deferred_count(), 0);
        assert!(index.candidates("previous").unwrap().is_empty());
        assert!(index
            .cached_body(&path, metadata.len(), metadata_mtime_ns(&metadata))
            .unwrap()
            .is_none());
        assert_eq!(index.document_count().unwrap(), 0);
    }

    #[test]
    fn permission_denied_subtree_does_not_degrade_the_entire_index() {
        let root = tempfile::tempdir().unwrap();
        let readable = root.path().join("readable.txt");
        let denied = root.path().join("denied");
        fs::write(&readable, "INDEX_ACCESS_TOKEN\n").unwrap();
        fs::create_dir(&denied).unwrap();
        fs::write(denied.join("secret.txt"), "should-not-break-index\n").unwrap();
        let mut permissions = fs::metadata(&denied).unwrap().permissions();
        permissions.set_mode(0o000);
        fs::set_permissions(&denied, permissions).unwrap();

        let mut roots = BTreeMap::new();
        roots.insert("home".to_string(), vec![root.path().to_path_buf()]);
        let result = build_root_index(root.path(), &[], 0);

        let mut restore = fs::metadata(&denied).unwrap().permissions();
        restore.set_mode(0o755);
        fs::set_permissions(&denied, restore).unwrap();
        let (count, candidates) = result.unwrap();
        assert!(count >= 1);
        assert!(candidates
            .get("ind")
            .is_some_and(|paths| paths.contains(&readable)));
    }

    #[test]
    fn special_files_do_not_break_the_entire_index() {
        let root = tempfile::tempdir().unwrap();
        let readable = root.path().join("readable.txt");
        let fifo = root.path().join("console");
        fs::write(&readable, "INDEX_SPECIAL_FILE_TOKEN\n").unwrap();
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap();
        assert!(status.success());

        let mut roots = BTreeMap::new();
        roots.insert("home".to_string(), vec![root.path().to_path_buf()]);
        let (count, candidates) = build_root_index(root.path(), &[], 0).unwrap();

        assert_eq!(count, 1);
        assert!(candidates
            .get("ind")
            .is_some_and(|paths| paths.contains(&readable)));
    }

    #[test]
    fn roots_prioritize_home_before_other_named_roots() {
        let mut roots = BTreeMap::new();
        roots.insert("etc".to_string(), vec![PathBuf::from("/etc")]);
        roots.insert("home".to_string(), vec![PathBuf::from("/home/user")]);
        roots.insert("opt".to_string(), vec![PathBuf::from("/opt")]);
        assert_eq!(
            ordered_roots(&roots),
            vec![
                PathBuf::from("/home/user"),
                PathBuf::from("/opt"),
                PathBuf::from("/etc"),
            ]
        );
    }

    #[test]
    fn directory_exclusion_prunes_the_directory_itself() {
        let root = PathBuf::from("/workspace");
        let matcher = compile_excludes(&crate::config::default_exclude_globs()).unwrap();
        assert!(excluded(&root.join(".cache"), &root, &matcher));
        assert!(excluded(&root.join(".venvs"), &root, &matcher));
    }

    #[test]
    fn root_named_policy_matches_contents_of_a_separate_root() {
        let downloads = PathBuf::from("/Users/user/Downloads");
        let desktop = PathBuf::from("/Users/user/Desktop");
        let matcher = compile_excludes(&["Downloads/**".to_string()]).unwrap();
        assert!(excluded(&downloads.join("image.png"), &downloads, &matcher));
        assert!(excluded(&downloads.join("archive"), &downloads, &matcher));
        assert!(!excluded(&desktop.join("image.png"), &desktop, &matcher));
    }

    #[test]
    fn anydoc_converts_rtf_for_indexing() {
        let dir = tempfile::tempdir().unwrap();
        let document = dir.path().join("note.rtf");
        let bytes = br"{\rtf1\ansi GrepMesh AnyDoc document canary}".to_vec();
        fs::write(&document, &bytes).unwrap();
        let markdown = extract_index_text(&document, bytes).expect("RTF should be converted");
        assert!(markdown.contains("GrepMesh AnyDoc document canary"));
    }

    #[test]
    fn persistent_index_searches_document_path_as_well_as_body() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        let document = dir.path().join("quarterly-roadmap.docx");
        let index = PersistentIndex::open(db).unwrap();
        index
            .replace_document(&document, "body without the filename token")
            .unwrap();
        let connection = index
            .read_connection(Instant::now() + Duration::from_secs(2))
            .unwrap();
        let mut matches = Vec::new();
        index
            .visit_matching_documents(
                &connection,
                "roadmap",
                dir.path(),
                Instant::now() + Duration::from_secs(2),
                |_| true,
                |path, body| {
                    matches.push((path, body));
                    true
                },
            )
            .unwrap();
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].0, document);
    }

    #[test]
    fn metadata_only_change_keeps_existing_fts_row() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let first = dir.path().join("first.md");
        let second = dir.path().join("second.md");
        let rowid = |path: &Path| {
            index
                .connection()
                .unwrap()
                .query_row(
                    "SELECT fts_rowid FROM grepmesh_document_paths WHERE path=?1",
                    params![path.display().to_string()],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap()
        };
        index
            .replace_indexed_document(&IndexedDocument {
                stamp: None,
                path: first.clone(),
                body: "stable searchable text".into(),
                size: 12,
                mtime_ns: 100,
            })
            .unwrap();
        index
            .replace_indexed_document(&IndexedDocument {
                stamp: None,
                path: second.clone(),
                body: "second searchable text".into(),
                size: 13,
                mtime_ns: 101,
            })
            .unwrap();
        let first_rowid = rowid(&first);
        let second_rowid = rowid(&second);

        index
            .replace_indexed_document(&IndexedDocument {
                stamp: None,
                path: first.clone(),
                body: "stable searchable text".into(),
                size: 14,
                mtime_ns: 202,
            })
            .unwrap();

        assert_eq!(rowid(&first), first_rowid);
        assert_eq!(rowid(&second), second_rowid);
        assert_eq!(
            index.cached_body(&first, 14, 202).unwrap().as_deref(),
            Some("stable searchable text")
        );
    }

    #[test]
    fn lifting_metadata_only_reindexes_an_unchanged_file() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let path = root.join("document.txt");
        let text = "body-only-needle";
        fs::write(&path, text).unwrap();
        let before = fs::symlink_metadata(&path).unwrap();
        let db = root.join("index.sqlite");
        Connection::open(&db)
            .unwrap()
            .execute_batch(
                "CREATE TABLE grepmesh_file_versions(path TEXT PRIMARY KEY,stamp TEXT NOT NULL);",
            )
            .unwrap();
        let index = PersistentIndex::open(db).unwrap();
        let excludes = compile_excludes(&[]).unwrap();
        let metadata_only = compile_excludes(&["**/*.txt".into()]).unwrap();
        let scan = |policy| {
            let (_, _, mut documents, _) = scan_directory_unit(
                &path,
                &root,
                &excludes,
                1024,
                false,
                None,
                None,
                Some(&index),
                policy,
                false,
                None,
                None,
            )
            .unwrap();
            assert_eq!(documents.len(), 1);
            let document = documents.pop().unwrap();
            index
                .replace_scanned_document(&document, &root, policy)
                .unwrap();
            document
        };

        assert!(!scan(Some(&metadata_only)).body.contains(text));
        // Old rows could have received a current version without reading the body.
        let writer = index.connection().unwrap();
        writer
            .execute(
                "INSERT INTO grepmesh_file_versions(path,stamp) VALUES(?1,?2)",
                params![path.to_str().unwrap(), scan_journal::fingerprint(&before)],
            )
            .unwrap();
        assert!(!scan_journal::unchanged(&writer, &path, &before).unwrap());
        {
            let coverage = LiveIndexCoverage {
                snapshot: index
                    .read_connection(Instant::now() + Duration::from_secs(5))
                    .unwrap(),
                candidates: BTreeSet::new(),
                excluded: excludes.clone(),
            };
            assert!(!coverage.proves_no_match(&root, &path, &before));
        }

        let promoted = scan(None);
        assert_eq!(
            scan_journal::fingerprint(&before),
            scan_journal::fingerprint(&fs::symlink_metadata(&path).unwrap())
        );
        assert_eq!(promoted.body, text, "the metadata stub must not be reused");
        assert!(scan_journal::unchanged(&writer, &path, &before).unwrap());
        assert_eq!(index.candidates(text).unwrap(), vec![path]);
    }

    #[test]
    fn metadata_only_activity_refresh_preserves_existing_full_text() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let path = dir.path().join("transcript.md");
        index
            .replace_indexed_document(&IndexedDocument {
                stamp: None,
                path: path.clone(),
                body: "complete searchable transcript text".into(),
                size: 20,
                mtime_ns: 100,
            })
            .unwrap();
        {
            let connection = index.connection().unwrap();
            connection
                .execute(
                    "UPDATE grepmesh_extraction_cache SET body=?2 WHERE path=?1",
                    params![
                        path.display().to_string(),
                        "complete searchable transcript text"
                    ],
                )
                .unwrap();
        }

        let metadata_only = compile_excludes(&["**".into()]).unwrap();
        assert!(index
            .replace_scanned_document(
                &IndexedDocument {
                    stamp: None,
                    path: path.clone(),
                    body: "transcript.md\\npath: placeholder\\nsize: 27\\nmodified_ns: 200".into(),
                    size: 27,
                    mtime_ns: 200,
                },
                dir.path(),
                Some(&metadata_only),
            )
            .unwrap());

        assert_eq!(
            index.cached_body(&path, 27, 200).unwrap().as_deref(),
            Some("complete searchable transcript text")
        );
        let connection = index.connection().unwrap();
        let (fts_body, cache_body): (String, String) = connection
            .query_row(
                "SELECT documents.body, cache.body \
                 FROM grepmesh_document_paths AS rows \
                 JOIN grepmesh_documents AS documents ON documents.rowid=rows.fts_rowid \
                 JOIN grepmesh_extraction_cache AS cache ON cache.path=rows.path \
                 WHERE rows.path=?1",
                params![path.display().to_string()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(fts_body, "complete searchable transcript text");
        assert!(cache_body.is_empty());
    }

    #[test]
    fn delta_search_uses_one_postings_cursor_for_legacy_and_shared_hits() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE VIRTUAL TABLE grepmesh_documents USING fts5(body, tokenize='trigram');
             CREATE TABLE grepmesh_document_rows(path TEXT PRIMARY KEY, fts_rowid INTEGER UNIQUE);
             CREATE TABLE grepmesh_body_refs(content_hash TEXT PRIMARY KEY, fts_rowid INTEGER);
             CREATE INDEX body_rowid ON grepmesh_body_refs(fts_rowid);
             CREATE TABLE grepmesh_path_bodies(path TEXT PRIMARY KEY, content_hash TEXT);
             CREATE INDEX path_hash ON grepmesh_path_bodies(content_hash);
             INSERT INTO grepmesh_documents(rowid,body) VALUES(1,'needle'),(2,'needle');
             INSERT INTO grepmesh_document_rows VALUES('/docs/legacy',1);
             INSERT INTO grepmesh_body_refs VALUES('shared',2);
             INSERT INTO grepmesh_path_bodies VALUES
                ('/docs/shared','shared'),('/docs/twin','shared'),('/docside/no','shared');",
        )
        .unwrap();
        let args = ["needle", "/docs", "/docs/", "/docs0"];
        let mut plan = c
            .prepare(&format!("EXPLAIN QUERY PLAN {INDEXED_BODY_QUESTION}"))
            .unwrap();
        let scans = plan
            .query_map(args, |r| r.get::<_, String>(3))
            .unwrap()
            .map(Result::unwrap)
            .filter(|line| line.contains("VIRTUAL TABLE INDEX"))
            .count();
        assert_eq!(scans, 1);
        let mut query = c.prepare(INDEXED_BODY_QUESTION).unwrap();
        let matches: BTreeSet<String> = query
            .query_map(args, |r| r.get(1))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            matches,
            BTreeSet::from([
                "/docs/legacy".into(),
                "/docs/shared".into(),
                "/docs/twin".into()
            ])
        );
    }

    #[test]
    fn cached_body_lookup_does_not_scan_the_whole_index() {
        // Real SQLite. Counts VM steps, so machine speed does not matter:
        // reading one file's body must cost the same in a small and a large index.
        let steps_with = |documents: usize| {
            let dir = tempfile::tempdir().unwrap();
            let store = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
            let wanted = dir.path().join("wanted.txt");
            let twin = dir.path().join("twin.txt");
            for path in [&wanted, &twin] {
                fs::write(path, "needle body").unwrap();
                store.replace_document(path, "needle body").unwrap();
            }
            for n in 0..documents {
                store
                    .replace_document(
                        &dir.path().join(format!("other-{n}.txt")),
                        &format!("unrelated body {n}"),
                    )
                    .unwrap();
            }
            let connection = store.connection().unwrap();
            let steps = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let observed = steps.clone();
            connection.progress_handler(
                1,
                Some(move || {
                    observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    false
                }),
            );
            for path in [&wanted, &twin] {
                let metadata = fs::metadata(path).unwrap();
                let body = store
                    .cached_body_with_connection(
                        &connection,
                        path,
                        metadata.len(),
                        metadata_mtime_ns(&metadata),
                        None,
                    )
                    .unwrap();
                assert_eq!(body.as_deref(), Some("needle body"));
            }
            steps.load(std::sync::atomic::Ordering::Relaxed)
        };
        let small = steps_with(5);
        let large = steps_with(400);
        assert!(large < small * 2, "steps small/large: {small}/{large}");
    }

    #[test]
    fn exact_filename_reads_cached_pdf_before_global_fts_postings() {
        // Focused SQLite integration, expected <2s/max5s. Count real VM work
        // instead of relying on a machine-dependent wall-clock threshold.
        let dir = tempfile::tempdir().unwrap();
        let store = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let pdf = dir.path().join("wanted_%(1).pdf");
        fs::write(&pdf, b"%PDF\0binary without searchable text").unwrap();
        store.replace_document(&pdf, "needle cached PDF").unwrap();
        for n in 0..500 {
            store
                .replace_document(
                    &dir.path().join(format!("unrelated-{n}.txt")),
                    "needle unrelated",
                )
                .unwrap();
        }
        let read = |globs: &[String]| {
            let deadline = Instant::now() + Duration::from_secs(5);
            let connection = store.read_connection(deadline).unwrap();
            let steps = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let observed = steps.clone();
            connection.progress_handler(
                1,
                Some(move || {
                    observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    false
                }),
            );
            let mut found = Vec::new();
            store
                .visit_matching_documents_with_paths(
                    &connection,
                    "needle",
                    dir.path(),
                    globs,
                    None,
                    deadline,
                    |path| path == pdf,
                    |path, body| {
                        found.push((path, body));
                        true
                    },
                    |_| {},
                    &mut false,
                )
                .unwrap();
            (found, steps.load(std::sync::atomic::Ordering::Relaxed))
        };
        let baseline = read(&[]);
        let scoped = read(&["**/wanted_%(1).pdf".into()]);
        assert_eq!(scoped.0, vec![(pdf, "needle cached PDF".into())]);
        assert_eq!(baseline.0, scoped.0);
        assert!(
            scoped.1 < baseline.1 / 2,
            "scoped/global steps: {}/{}",
            scoped.1,
            baseline.1
        );
        assert!(exact_glob_basenames(&["**/*.pdf".into()]).is_none());
        assert!(exact_glob_basenames(&["**/wanted.pdf".into(), "**/*.pdf".into()]).is_none());
    }

    #[test]
    fn recent_literal_hit_precedes_cold_postings() {
        let dir = tempfile::tempdir().unwrap();
        let store = PersistentIndex::open(dir.path().join("db")).unwrap();
        let newest = dir.path().join("new.txt");
        store
            .replace_document(&dir.path().join("old.txt"), "distinctive old")
            .unwrap();
        store.replace_document(&newest, "distinctive new").unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        let c = store.read_connection(deadline).unwrap();
        let mut hits = Vec::new();
        store
            .visit_matching_documents(
                &c,
                "distinctive",
                dir.path(),
                deadline,
                |_| true,
                |path, _| {
                    hits.push(path);
                    true
                },
            )
            .unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0], newest);
    }

    #[test]
    fn indexed_scope_filters_unrelated_bodies_before_decoding() {
        // Fast unit. A scoped OCR/PDF read must not load an unrelated body.
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("selected");
        let pdf = root.join("scan.pdf");
        let unrelated = dir.path().join("outside.png");
        let persistent = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        persistent
            .replace_document(&pdf, "cached OCR needle from PDF")
            .unwrap();
        persistent
            .replace_document(&unrelated, "unrelated needle")
            .unwrap();
        // SQLite permits a non-text value; outside-scope data must be irrelevant.
        persistent
            .connection()
            .unwrap()
            .execute(
                "UPDATE grepmesh_documents SET body=CAST(body AS BLOB) WHERE path=?1",
                params![unrelated.display().to_string()],
            )
            .unwrap();
        let mut index = IndexManager::disabled();
        index.ready_roots.write().unwrap().insert(root.clone());
        index.persistent = Some(persistent);
        let hits = index
            .search_text_hits_filtered("needle", &root, 3, 0, true, &["**/*.pdf".to_string()], &[])
            .expect("scoped cached PDF remains searchable");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].path, pdf);
    }

    #[test]
    fn indexed_scope_keeps_pdf_image_text_and_component_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("scope_%");
        let store = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let pdf = root.join("cached.pdf");
        let image = root.join("cached.png");
        store
            .replace_document(&pdf, "PDF needle cached extraction")
            .unwrap();
        store
            .replace_document(&image, "OCR needle cached extraction")
            .unwrap();
        store
            .replace_document(
                &dir.path().join("scope_%other/outside.pdf"),
                "needle outside",
            )
            .unwrap();
        let mut index = IndexManager::disabled();
        index.ready_roots.write().unwrap().insert(root.clone());
        index.persistent = Some(store);
        let hits = index
            .search_text_hits_filtered("needle", &root, 10, 0, true, &[], &[])
            .unwrap();
        assert_eq!(hits.len(), 2);
        assert!(hits.iter().any(|h| h.path == pdf));
        assert!(hits.iter().any(|h| h.path == image));
        let only_pdf = index
            .search_text_hits_filtered("needle", &root, 10, 0, true, &["**/*.pdf".into()], &[])
            .unwrap();
        assert_eq!(only_pdf.len(), 1);
        assert_eq!(only_pdf[0].path, pdf);
    }

    /// Deadline, damaged row, oversized text: whatever ends the reading, found places stay.
    #[test]
    fn places_found_before_an_index_problem_are_kept() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let search = |files: &[(&str, String)], broken: Option<&str>| {
            let paths: Vec<_> = files.iter().map(|(name, _)| root.join(name)).collect();
            let documents: Vec<_> = paths
                .iter()
                .zip(files)
                .map(|(path, (_, body))| (path.as_path(), body.as_str()))
                .collect();
            let database = root.join(format!("index-{}.sqlite", broken.is_some()));
            let index = IndexManager::cached_test_index(root, database, &documents);
            let store = index.persistent.as_ref().unwrap();
            store.recent.lock().unwrap().clear();
            if let Some(name) = broken {
                store
                    .connection()
                    .unwrap()
                    .execute(
                        "UPDATE grepmesh_documents SET body=CAST(body AS BLOB) WHERE path=?1",
                        params![root.join(name).display().to_string()],
                    )
                    .unwrap();
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            let page = index
                .search_text_hits_filtered_until("needle", root, 9, 0, true, &[], &[], deadline)
                .unwrap()
                .unwrap();
            let mut names: Vec<_> = page
                .hits
                .iter()
                .map(|hit| hit.path.file_name().unwrap().to_str().unwrap().to_owned())
                .collect();
            names.sort();
            (names, page.problem.is_some())
        };
        let small = |name| (name, format!("needle in {name}"));
        let big = ("big.log", format!("needle{}", " x".repeat(BODY_BUDGET / 2)));
        assert_eq!(
            search(&[small("a.txt"), small("b.txt")], Some("b.txt")),
            (vec!["a.txt".into()], true)
        );
        assert_eq!(
            search(&[small("a.txt"), big, small("z.txt")], None),
            (vec!["a.txt".into(), "z.txt".into()], true)
        );
    }

    #[test]
    fn indexed_deadline_and_result_limit_are_explicit() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = PersistentIndex::open(root.join("index.sqlite")).unwrap();
        store
            .replace_document(&root.join("cached.pdf"), "needle first\nneedle second")
            .unwrap();
        let mut index = IndexManager::disabled();
        index
            .ready_roots
            .write()
            .unwrap()
            .insert(root.to_path_buf());
        index.persistent = Some(store);
        assert!(index
            .search_text_hits_filtered_until(
                "needle",
                root,
                5,
                0,
                true,
                &[],
                &[],
                Instant::now() - Duration::from_secs(1)
            )
            .is_err());
        let page = index
            .search_text_hits_filtered_until(
                "needle",
                root,
                1,
                0,
                true,
                &[],
                &[],
                Instant::now() + Duration::from_secs(2),
            )
            .unwrap()
            .unwrap();
        assert_eq!(page.hits.len(), 1);
        assert!(page.truncated);
    }

    #[test]
    fn indexed_reader_uses_one_readonly_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = PersistentIndex::open(root.join("index.sqlite")).unwrap();
        let pdf = root.join("scan.pdf");
        store.replace_document(&pdf, "needle initial").unwrap();
        let reader = store
            .read_connection(Instant::now() + Duration::from_secs(2))
            .unwrap();
        let _: i64 = reader
            .query_row("SELECT count(*) FROM grepmesh_document_rows", [], |r| {
                r.get(0)
            })
            .unwrap();
        store.replace_document(&pdf, "needle changed").unwrap();
        let mut bodies = Vec::new();
        store
            .visit_matching_documents(
                &reader,
                "needle",
                root,
                Instant::now() + Duration::from_secs(2),
                |_| true,
                |_, body| {
                    bodies.push(body);
                    true
                },
            )
            .unwrap();
        assert_eq!(bodies, vec!["needle initial"]);
        assert!(reader.execute("DELETE FROM grepmesh_metadata", []).is_err());
        drop(reader);
        assert_eq!(store.readers.lock().unwrap().len(), 1);
        assert_eq!(store.candidates("changed").unwrap(), vec![pdf]);
    }

    #[test]
    fn serving_opens_the_index_without_backfilling_the_extraction_cache() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        let document = dir.path().join("existing.txt");
        fs::write(&document, "searchable migration marker").unwrap();
        let index = PersistentIndex::open(db.clone()).unwrap();
        index
            .replace_document(&document, "searchable migration marker")
            .unwrap();
        index
            .connection()
            .unwrap()
            .execute("DELETE FROM grepmesh_extraction_cache", [])
            .unwrap();

        let (index, _wal) = PersistentIndex::open_for_service(db).unwrap();
        assert_eq!(index.candidates("migration").unwrap(), vec![document]);
        let connection = index.connection().unwrap();
        let count = || {
            connection
                .query_row(
                    "SELECT count(*) FROM grepmesh_extraction_cache",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap()
        };
        assert_eq!(count(), 0);
        index.backfill_cache_from_fts().unwrap();
        assert_eq!(count(), 1);
    }

    #[test]
    fn extraction_cache_reuses_only_unchanged_file_fingerprint() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        let document = dir.path().join("cached.txt");
        fs::write(&document, "cached extraction body").unwrap();
        let metadata = fs::metadata(&document).unwrap();
        let size = metadata.len();
        let mtime_ns = metadata_mtime_ns(&metadata);
        let index = PersistentIndex::open(db).unwrap();
        index
            .replace_document(&document, "cached extraction body")
            .unwrap();
        assert_eq!(
            index
                .cached_body(&document, size, mtime_ns)
                .unwrap()
                .as_deref(),
            Some("cached extraction body")
        );
        assert!(index
            .cached_body(&document, size + 1, mtime_ns)
            .unwrap()
            .is_none());
        assert!(index
            .cached_body(&document, size, mtime_ns + 1)
            .unwrap()
            .is_none());
    }

    #[test]
    fn lossless_body_copy_compaction_preserves_fts_and_only_clears_exact_duplicates() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        let exact = dir.path().join("exact.txt");
        let mismatch = dir.path().join("mismatch.txt");
        fs::write(&exact, "exact searchable body").unwrap();
        fs::write(&mismatch, "mismatch searchable body").unwrap();
        let index = PersistentIndex::open(db).unwrap();
        index
            .replace_document(&exact, "exact searchable body")
            .unwrap();
        index
            .replace_document(&mismatch, "mismatch searchable body")
            .unwrap();

        let connection = index.connection().unwrap();
        let new_cache_body: String = connection
            .query_row(
                "SELECT body FROM grepmesh_extraction_cache WHERE path=?1",
                params![exact.display().to_string()],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            new_cache_body.is_empty(),
            "new rows keep their body only in FTS"
        );
        connection
            .execute(
                "UPDATE grepmesh_extraction_cache SET body=?2 WHERE path=?1",
                params![exact.display().to_string(), "exact searchable body"],
            )
            .unwrap();
        connection
            .execute(
                "UPDATE grepmesh_extraction_cache SET body=?2 WHERE path=?1",
                params![mismatch.display().to_string(), "legacy divergent body"],
            )
            .unwrap();

        let batch = index.compact_duplicate_cache_bodies_batch(16).unwrap();
        assert_eq!(batch.scanned_rows, 2);
        assert_eq!(batch.cleared_rows, 1);
        assert_eq!(batch.preserved_mismatches, 1);
        assert!(batch.complete);
        assert_eq!(
            index
                .cached_body(
                    &exact,
                    fs::metadata(&exact).unwrap().len(),
                    metadata_mtime_ns(&fs::metadata(&exact).unwrap())
                )
                .unwrap()
                .as_deref(),
            Some("exact searchable body")
        );
        assert_eq!(
            index
                .cached_body(
                    &mismatch,
                    fs::metadata(&mismatch).unwrap().len(),
                    metadata_mtime_ns(&fs::metadata(&mismatch).unwrap())
                )
                .unwrap()
                .as_deref(),
            Some("legacy divergent body")
        );
        let row_map_marker: String = connection
            .query_row(
                "SELECT value FROM grepmesh_metadata WHERE key='document_rows_v1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            row_map_marker, "1",
            "body-only migration keeps the path map valid"
        );
    }

    #[test]
    fn lossless_body_copy_compaction_open_avoids_schema_writes_while_live_writer_holds_wal_lock() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        let _index = PersistentIndex::open(db.clone()).unwrap();
        let writer = Connection::open(&db).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();

        assert!(PersistentIndex::open_for_body_compaction(db).is_ok());

        writer.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn rebuild_charges_delayed_writes_without_banking_idle_time() {
        let previous = (100, Instant::now());
        let now = previous.1 + Duration::from_secs(5);
        let (previous, idle) = rebuild_delay(previous, 100, now);
        assert_eq!(idle, Duration::ZERO);
        let (previous, delay) = rebuild_delay(previous, 300_100, now + Duration::from_millis(100));
        assert_eq!(delay, Duration::from_millis(200));
        assert_eq!(
            rebuild_delay(previous, 400_100, now + Duration::from_millis(400)).1,
            Duration::ZERO
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn write_budget_ignores_sibling_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sibling");
        let before = written_bytes().unwrap();
        thread::spawn(move || fs::write(path, vec![1u8; 1048576]).unwrap())
            .join()
            .unwrap();
        assert_eq!(written_bytes(), Some(before));
    }

    #[test]
    fn write_budget_counts_only_new_bytes_and_subtracts_commit_time() {
        assert_eq!(
            write_delay(10, 500_010, Duration::from_millis(80)),
            Duration::from_millis(420)
        );
        assert_eq!(write_delay(10, 0, Duration::ZERO), Duration::ZERO);
        assert_eq!(write_delay(0, 1, Duration::from_secs(1)), Duration::ZERO);
    }

    #[test]
    fn stt_media_limit_is_inclusive_and_zero_is_unlimited() {
        for (size, limit, exceeds) in [
            (u64::MAX, 0, false),
            (9, 10, false),
            (10, 10, false),
            (11, 10, true),
        ] {
            assert_eq!(super::exceeds_stt_media_limit(size, limit), exceeds);
        }
    }

    #[test]
    fn native_watch_registers_only_the_root() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("nested")).unwrap();
        let mut calls = Vec::new();
        assert!(register_root_backend(
            dir.path(),
            &GlobSet::default(),
            true,
            |path, mode| {
                calls.push((path.to_owned(), mode));
                Ok(())
            },
            None,
            None
        )
        .is_empty());
        assert_eq!(calls, [(dir.path().to_owned(), RecursiveMode::Recursive)]);
    }

    #[test]
    fn earliest_hot_bucket_wakes_first() {
        let mut batches = HotBatches::new();
        assert_eq!(next_hot_deadline(&batches), None);
        let first = Instant::now();
        batches.insert(
            "a".into(),
            (first + Duration::from_secs(1), BTreeSet::new()),
        );
        batches.insert("b".into(), (first, BTreeSet::new()));
        assert_eq!(next_hot_deadline(&batches), Some(first));
    }

    #[test]
    fn watcher_recovers_children_created_before_subtree_arrives() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let root = base.join("watched");
        fs::create_dir(&root).unwrap();
        let probe = root.join("probe.txt");
        fs::write(&probe, "beforewatch").unwrap();
        let manager = IndexManager::start(
            BTreeMap::from([("test".into(), vec![root.clone()])]),
            vec![],
            1 << 20,
            604_800_000,
            Default::default(),
            Some(base.join("index.sqlite")),
            Default::default(),
            Default::default(),
        );
        let index = manager.persistent.as_ref().unwrap();
        wait_for(|| manager.status().search_ready);
        fs::write(&probe, "watcherready").unwrap();
        wait_for(|| index.candidates("watcherready").unwrap() == [probe.clone()]);
        // No child create event under the watched root: only the parent moves in.
        let incoming = base.join("incoming");
        fs::create_dir_all(incoming.join("nested")).unwrap();
        fs::write(incoming.join("nested/note.txt"), "missedchild").unwrap();
        fs::rename(incoming, root.join("tree")).unwrap();
        let child = root.join("tree/nested/note.txt");
        wait_for(|| index.candidates("missedchild").unwrap() == [child.clone()]);
        fs::write(&child, "afterrecovery").unwrap();
        wait_for(|| index.candidates("afterrecovery").unwrap() == [child.clone()]);
        assert!(index.candidates("missedchild").unwrap().is_empty());
    }

    #[test]
    fn continuous_edits_keep_first_deadline_and_removals_cancel_pending_work() {
        let start = Instant::now();
        let at = |s| start + Duration::from_secs(s);
        let edit = |name: &str, ms| (PathBuf::from(name), PathBuf::from("hot"), ms);
        let (q, ready) = schedule_paths(
            HotBatches::new(),
            [
                edit("a", 8000),
                edit("b", 8000),
                ("c".into(), "quiet".into(), 2000),
            ],
            start,
            at(2),
        );
        assert_eq!(ready, BTreeSet::from([PathBuf::from("c")]));
        let (q, ready) = schedule_paths(q, [edit("a", 8000), edit("b", 0)], at(5), at(7));
        assert_eq!(ready, BTreeSet::from([PathBuf::from("b")]));
        assert_eq!(next_hot_deadline(&q), Some(at(8)));
        let (q, ready) = schedule_paths(q, [], at(8), at(8));
        assert_eq!(ready, BTreeSet::from([PathBuf::from("a")]));
        assert!(q.is_empty());
    }

    #[test]
    fn hot_directory_batches_without_blocking_quiet_edits() {
        // The kernel write counter includes every other test in the process.
        if std::env::var_os("GREPMESH_ISOLATED_HOT_TEST").is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .env("GREPMESH_ISOLATED_HOT_TEST", "1")
                .args([
                    "--exact",
                    "index::tests::hot_directory_batches_without_blocking_quiet_edits",
                    "--nocapture",
                ])
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap().join("files");
        let hot = root.join("hot");
        let quiet = root.join("quiet");
        fs::create_dir_all(&hot).unwrap();
        fs::create_dir(&quiet).unwrap();
        let file = hot.join("note.txt");
        let other = quiet.join("other.txt");
        fs::write(&file, "initialneedle").unwrap();
        fs::write(&other, "originalquiet").unwrap();
        let manager = IndexManager::start(
            BTreeMap::from([("test".into(), vec![root])]),
            vec![],
            1 << 20,
            604_800_000,
            IndexActivityConfig {
                hot_event_threshold: 6,
                hot_debounce_ms: 8_000,
                ..Default::default()
            },
            Some(tmp.path().join("index.sqlite")),
            Default::default(),
            Default::default(),
        );
        let index = manager.persistent.as_ref().unwrap();
        let hits = |text| index.candidates(text).unwrap();
        wait_for(|| manager.status().search_ready && hits("initialneedle") == [file.clone()]);
        let before = written_bytes();
        let start = Instant::now();
        for i in 0..10 {
            fs::write(&file, format!("burstneedle{i}")).unwrap();
        }
        fs::write(&other, "quietneedle").unwrap();
        wait_for(|| hits("quietneedle") == [other.clone()]);
        let quiet_time = start.elapsed();
        fs::write(&file, "finalneedle").unwrap();
        wait_for(|| hits("finalneedle") == [file.clone()]);
        let final_time = start.elapsed();
        let renamed = hot.join("renamed.txt");
        fs::rename(&file, &renamed).unwrap();
        wait_for(|| hits("finalneedle") == [renamed.clone()]);
        fs::remove_file(&renamed).unwrap();
        wait_for(|| hits("finalneedle").is_empty());
        assert_eq!(hits("quietneedle"), [other]);
        assert_eq!(index.document_count().unwrap(), 1);
        eprintln!(
            "quiet={quiet_time:?} final={final_time:?} total={:?} bytes={:?}",
            start.elapsed(),
            written_bytes().zip(before).map(|(a, b)| a - b)
        );
        assert!(hits("burstneedle").is_empty());
    }

    #[test]
    fn directory_metadata_does_not_rewrite_activity_guard() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let index = PersistentIndex::open(root.join("index.sqlite")).unwrap();
        let guard = index.activity_guard_path();
        let roots = BTreeMap::from([("test".to_string(), vec![root.clone()])]);
        let mut activity = BTreeMap::new();
        let mut apply = |path: &Path| {
            reconcile_event_paths(
                &BTreeSet::from([path.to_owned()]),
                &BTreeMap::new(),
                &roots,
                &[],
                &IndexActivityConfig::default(),
                &mut activity,
                &Arc::default(),
                0,
                None,
                None,
                &index,
                Some(&guard),
                None,
            )
        };
        apply(&root);
        assert!(!guard.exists());
        let path = root.join("change.txt");
        fs::write(&path, "searchneedle").unwrap();
        apply(&path);
        assert!(guard.exists());
        assert_eq!(
            index.candidates("searchneedle").unwrap(),
            vec![path.clone()]
        );
        fs::remove_file(&path).unwrap();
        apply(&path);
        assert!(index.candidates("searchneedle").unwrap().is_empty());
    }

    #[test]
    #[cfg(unix)]
    fn initial_persistent_build_continues_after_unreadable_file() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("files");
        fs::create_dir(&root).unwrap();
        let denied = root.join("denied.txt");
        let readable = root.join("readable.txt");
        fs::write(&denied, "unreadable").unwrap();
        fs::set_permissions(&denied, fs::Permissions::from_mode(0o000)).unwrap();
        fs::write(&readable, "survivingtoken").unwrap();
        let index = PersistentIndex::open(dir.path().join("db")).unwrap();
        assert!(rebuild_index(
            &BTreeMap::from([("docs".into(), vec![root])]),
            &[],
            0,
            None,
            None,
            &Default::default(),
            RebuildState {
                snapshot: &Arc::default(),
                candidates: &Arc::default(),
                ready_roots: &Arc::default(),
                persistent: Some(&index),
                serving_existing: false,
                background_io: None,
            },
            None,
            &mut 0
        ));
        assert_eq!(index.candidates("survivingtoken").unwrap(), vec![readable]);
    }

    #[test]
    fn persistent_rebuild_is_read_only_when_unchanged_and_tracks_changes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("files");
        fs::create_dir(&root).unwrap();
        let document = root.join("document.txt");
        fs::write(&document, "original searchable token").unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let observer = index.connection().unwrap();
        let version = || {
            observer
                .query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0))
                .unwrap()
        };
        let roots = BTreeMap::from([("test".to_string(), vec![root])]);
        let snapshot = Arc::new(RwLock::new(IndexSnapshot::default()));
        let candidates = Arc::new(RwLock::new(BTreeMap::new()));
        let ready_roots = Arc::new(RwLock::new(BTreeSet::new()));
        let mut generation = 0;
        let mut rebuild = || {
            rebuild_index(
                &roots,
                &[],
                0,
                None,
                None,
                &IndexActivityConfig::default(),
                RebuildState {
                    snapshot: &snapshot,
                    candidates: &candidates,
                    ready_roots: &ready_roots,
                    persistent: Some(&index),
                    serving_existing: false,
                    background_io: None,
                },
                None,
                &mut generation,
            );
            assert!(snapshot.read().unwrap().last_error.is_none());
        };
        rebuild();
        assert_eq!(
            index.candidates("original").unwrap(),
            vec![document.clone()]
        );
        let before = version();
        rebuild();
        assert_eq!(
            version(),
            before,
            "cached rebuild must not commit SQLite writes"
        );
        fs::write(&document, "replacement searchable content").unwrap();
        rebuild();
        assert!(index.candidates("original").unwrap().is_empty());
        assert_eq!(
            index.candidates("replacement").unwrap(),
            vec![document.clone()]
        );
        fs::remove_file(&document).unwrap();
        rebuild();
        assert!(index.candidates("replacement").unwrap().is_empty());
        let count: i64 = observer
            .query_row(
                "SELECT count(*) FROM grepmesh_extraction_cache",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn unchanged_document_repairs_missing_or_stale_fts_and_cache() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let document = dir.path().join("document.txt");
        fs::write(&document, "searchable repair token").unwrap();
        index
            .replace_document(&document, "searchable repair token")
            .unwrap();
        let connection = index.connection().unwrap();
        for corruption in [
            "DELETE FROM grepmesh_documents",
            "UPDATE grepmesh_documents SET body='stale content'",
            "DELETE FROM grepmesh_extraction_cache",
        ] {
            connection.execute(corruption, []).unwrap();
            index
                .replace_document(&document, "searchable repair token")
                .unwrap();
            assert_eq!(index.candidates("repair").unwrap(), vec![document.clone()]);
            assert!(index.candidates("stale").unwrap().is_empty());
            let metadata = fs::metadata(&document).unwrap();
            assert_eq!(
                index
                    .cached_body(&document, metadata.len(), metadata_mtime_ns(&metadata))
                    .unwrap()
                    .as_deref(),
                Some("searchable repair token")
            );
        }
    }

    #[test]
    fn document_row_migration_deduplicates_legacy_fts_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        let document = dir.path().join("document.txt");
        fs::write(&document, "deduplicated searchable token").unwrap();
        {
            let index = PersistentIndex::open(db.clone()).unwrap();
            index
                .replace_document(&document, "deduplicated searchable token")
                .unwrap();
            let connection = index.connection().unwrap();
            connection
                .execute(
                    "INSERT INTO grepmesh_documents(path, body) \
                     VALUES (?1, 'legacy duplicate body')",
                    params![document.display().to_string()],
                )
                .unwrap();
            connection
                .execute(
                    "DELETE FROM grepmesh_metadata WHERE key='document_rows_v1'",
                    [],
                )
                .unwrap();
        }

        let index = PersistentIndex::open(db).unwrap();
        index
            .replace_document(&document, "deduplicated searchable token")
            .unwrap();
        assert_eq!(
            index.candidates("deduplicated").unwrap(),
            vec![document.clone()]
        );
        assert!(index.candidates("legacy duplicate").unwrap().is_empty());
        let count: i64 = index
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM grepmesh_documents WHERE path=?1",
                params![document.display().to_string()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn unchanged_validation_uses_fts_rowid_lookup() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let plan = index
            .connection()
            .unwrap()
            .prepare(
                "EXPLAIN QUERY PLAN \
                 SELECT EXISTS(SELECT 1 FROM grepmesh_documents \
                 WHERE rowid=?1 AND path=?2 AND body=?3)",
            )
            .unwrap()
            .query_map(params![1_i64, "/document.txt", "body"], |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert!(
            plan.iter().any(|detail| detail.ends_with("INDEX 0:=")),
            "FTS lookup must constrain rowid instead of scanning every document: {plan:?}"
        );
    }

    #[test]
    fn v3_upgrade_repairs_an_already_stale_v2_row_map() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        let document = dir.path().join("document.txt");
        fs::write(&document, "preserved searchable text").unwrap();
        let index = PersistentIndex::open(db.clone()).unwrap();
        index
            .replace_document(&document, "preserved searchable text")
            .unwrap();
        let connection = index.connection().unwrap();
        connection
            .execute_batch(
                "DELETE FROM grepmesh_metadata WHERE key='cache_update_trigger_v4';
             INSERT OR REPLACE INTO grepmesh_metadata VALUES('cache_update_trigger_v2','1');
             DROP TRIGGER grepmesh_cache_rows_after_update;
             CREATE TRIGGER grepmesh_cache_rows_after_update
             AFTER UPDATE OF path ON grepmesh_extraction_cache BEGIN
               DELETE FROM grepmesh_document_rows WHERE path=OLD.path;
             END;
             UPDATE grepmesh_documents SET rowid=rowid+100;
             UPDATE grepmesh_extraction_cache SET body='preserved searchable text';",
            )
            .unwrap();
        drop(connection);
        drop(index);
        let reopened = PersistentIndex::open(db).unwrap();
        assert_eq!(
            reopened
                .compact_duplicate_cache_bodies_batch(10)
                .unwrap()
                .cleared_rows,
            1
        );
        reopened
            .replace_document(&document, "replacement searchable text")
            .unwrap();
        assert_eq!(reopened.document_count().unwrap(), 1);
        assert_eq!(reopened.candidates("replacement").unwrap(), vec![document]);
        assert!(reopened.candidates("preserved").unwrap().is_empty());
    }

    #[test]
    fn rollback_writer_invalidates_stale_row_mapping() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        let first = dir.path().join("first.txt");
        let second = dir.path().join("second.txt");
        fs::write(&first, "first original token").unwrap();
        fs::write(&second, "second preserved token").unwrap();
        let index = PersistentIndex::open(db.clone()).unwrap();
        index
            .replace_document(&first, "first original token")
            .unwrap();
        index
            .replace_document(&second, "second preserved token")
            .unwrap();

        fs::write(&first, "first rollback replacement").unwrap();
        let metadata = fs::metadata(&first).unwrap();
        let path = first.display().to_string();
        let mut connection = index.connection().unwrap();
        let transaction = connection.transaction().unwrap();
        // Simulate the parent binary: it rewrites FTS and cache but knows
        // nothing about grepmesh_document_rows.
        transaction
            .execute(
                "DELETE FROM grepmesh_documents WHERE path=?1",
                params![path],
            )
            .unwrap();
        transaction
            .execute(
                "INSERT INTO grepmesh_documents(path, body) VALUES (?1, ?2)",
                params![path, "first rollback replacement"],
            )
            .unwrap();
        transaction
            .execute(
                "INSERT INTO grepmesh_extraction_cache(path, size, mtime_ns, body) \
                 VALUES (?1, ?2, ?3, ?4) ON CONFLICT(path) DO UPDATE SET \
                 size=excluded.size, mtime_ns=excluded.mtime_ns, body=excluded.body",
                params![
                    path,
                    metadata.len() as i64,
                    metadata_mtime_ns(&metadata).to_string(),
                    "first rollback replacement"
                ],
            )
            .unwrap();
        transaction.commit().unwrap();
        assert_eq!(
            connection
                .query_row(
                    "SELECT count(*) FROM grepmesh_document_rows WHERE path=?1",
                    params![path],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            0,
            "legacy cache writes must invalidate rowids they cannot maintain"
        );
        assert!(connection
            .query_row(
                "SELECT value FROM grepmesh_metadata WHERE key='document_rows_v1'",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .unwrap()
            .is_none());
        drop(connection);
        drop(index);

        let reopened = PersistentIndex::open(db).unwrap();
        reopened
            .replace_document(&first, "first rollback replacement")
            .unwrap();
        assert_eq!(
            reopened.candidates("rollback replacement").unwrap(),
            vec![first]
        );
        assert_eq!(
            reopened.candidates("second preserved").unwrap(),
            vec![second]
        );
    }

    #[test]
    fn rollback_writer_rowid_reuse_is_reconciled_before_prune() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        let first = dir.path().join("first.txt");
        let second = dir.path().join("second.txt");
        let removed = dir.path().join("removed.txt");
        let replacement = dir.path().join("replacement.txt");
        fs::write(&first, "first keep token").unwrap();
        fs::write(&second, "second keep token").unwrap();
        fs::write(&removed, "removed legacy token").unwrap();
        let index = PersistentIndex::open(db.clone()).unwrap();
        index.replace_document(&first, "first keep token").unwrap();
        index
            .replace_document(&second, "second keep token")
            .unwrap();
        index
            .replace_document(&removed, "removed legacy token")
            .unwrap();

        fs::remove_file(&removed).unwrap();
        fs::write(&replacement, "replacement rollback token").unwrap();
        let replacement_metadata = fs::metadata(&replacement).unwrap();
        let removed_path = removed.display().to_string();
        let replacement_path = replacement.display().to_string();
        let mut connection = index.connection().unwrap();
        let removed_rowid: i64 = connection
            .query_row(
                "SELECT rowid FROM grepmesh_documents WHERE path=?1",
                params![removed_path],
                |row| row.get(0),
            )
            .unwrap();
        let transaction = connection.transaction().unwrap();
        // Simulate a rolled-back parent binary deleting its highest row and
        // inserting a different path. SQLite is allowed to reuse that rowid.
        transaction
            .execute(
                "DELETE FROM grepmesh_documents WHERE path=?1",
                params![removed_path],
            )
            .unwrap();
        transaction
            .execute(
                "DELETE FROM grepmesh_extraction_cache WHERE path=?1",
                params![removed_path],
            )
            .unwrap();
        transaction
            .execute(
                "INSERT INTO grepmesh_documents(path, body) VALUES (?1, ?2)",
                params![replacement_path, "replacement rollback token"],
            )
            .unwrap();
        assert_eq!(transaction.last_insert_rowid(), removed_rowid);
        transaction
            .execute(
                "INSERT INTO grepmesh_extraction_cache(path, size, mtime_ns, body) \
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    replacement_path,
                    replacement_metadata.len() as i64,
                    metadata_mtime_ns(&replacement_metadata).to_string(),
                    "replacement rollback token"
                ],
            )
            .unwrap();
        transaction.commit().unwrap();
        drop(connection);
        drop(index);

        let reopened = PersistentIndex::open(db).unwrap();
        assert_eq!(reopened.document_count().unwrap(), 3);
        assert!(reopened.candidates("removed legacy").unwrap().is_empty());
        assert_eq!(
            reopened.candidates("replacement rollback").unwrap(),
            vec![replacement.clone()]
        );
        reopened
            .prune_except(&BTreeSet::from([first.clone(), second.clone()]))
            .unwrap();
        assert!(reopened
            .candidates("replacement rollback")
            .unwrap()
            .is_empty());
        assert_eq!(reopened.document_count().unwrap(), 2);
        assert_eq!(reopened.candidates("first keep").unwrap(), vec![first]);
        assert_eq!(reopened.candidates("second keep").unwrap(), vec![second]);
    }

    #[test]
    fn first_trigger_install_remigrates_a_legacy_v1_marker() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        let old_path = dir.path().join("old.txt");
        let new_path = dir.path().join("new.txt");
        let index = PersistentIndex::open(db.clone()).unwrap();
        index.replace_document(&old_path, "old token").unwrap();
        let mut connection = index.connection().unwrap();
        connection
            .execute_batch(
                "DROP TRIGGER grepmesh_cache_rows_after_insert; \
                 DROP TRIGGER grepmesh_cache_rows_after_update; \
                 DROP TRIGGER grepmesh_cache_rows_after_delete; \
                 DELETE FROM grepmesh_metadata WHERE key='document_rows_triggers_v1';",
            )
            .unwrap();
        let old_rowid: i64 = connection
            .query_row(
                "SELECT rowid FROM grepmesh_documents WHERE path=?1",
                params![old_path.display().to_string()],
                |row| row.get(0),
            )
            .unwrap();
        let transaction = connection.transaction().unwrap();
        transaction
            .execute(
                "DELETE FROM grepmesh_documents WHERE path=?1",
                params![old_path.display().to_string()],
            )
            .unwrap();
        transaction
            .execute(
                "DELETE FROM grepmesh_extraction_cache WHERE path=?1",
                params![old_path.display().to_string()],
            )
            .unwrap();
        transaction
            .execute(
                "INSERT INTO grepmesh_documents(path, body) VALUES (?1, ?2)",
                params![new_path.display().to_string(), "new token"],
            )
            .unwrap();
        assert_eq!(transaction.last_insert_rowid(), old_rowid);
        transaction
            .execute(
                "INSERT INTO grepmesh_extraction_cache(path, size, mtime_ns, body) \
                 VALUES (?1, 0, '0', ?2)",
                params![new_path.display().to_string(), "new token"],
            )
            .unwrap();
        transaction.commit().unwrap();
        drop(connection);
        drop(index);

        let reopened = PersistentIndex::open(db).unwrap();
        assert!(reopened.candidates("old token").unwrap().is_empty());
        assert_eq!(reopened.candidates("new token").unwrap(), vec![new_path]);
        assert_eq!(reopened.document_count().unwrap(), 1);
        assert_eq!(
            reopened
                .connection()
                .unwrap()
                .query_row(
                    "SELECT value FROM grepmesh_metadata \
                     WHERE key='document_rows_triggers_v1'",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .unwrap(),
            "1"
        );
    }

    fn seeded_root(dir: &Path, name: &str, body: &str) -> (PathBuf, PathBuf) {
        let root = dir.join("roots");
        fs::create_dir_all(&root).unwrap();
        let path = root.join(name);
        fs::write(&path, body).unwrap();
        (root, path)
    }

    #[test]
    fn restart_with_existing_index_serves_search_before_any_walk() {
        let temp = tempfile::tempdir().unwrap();
        let (root, path) = seeded_root(temp.path(), "served.rs", "immediatesearchtoken");
        let db = temp.path().join("index.sqlite");
        PersistentIndex::open(db.clone())
            .unwrap()
            .replace_document(&path, "immediatesearchtoken")
            .unwrap();

        let index = IndexManager::start_with_guard(
            BTreeMap::from([("docs".into(), vec![root.clone()])]),
            vec![],
            1 << 20,
            604_800_000,
            RebuildGuardConfig::default(),
            Default::default(),
            Some(db),
            Default::default(),
            Default::default(),
        );

        // No wait loop: readiness is decided from the existing rows alone.
        let status = index.status();
        assert!(
            status.search_ready,
            "existing rows must be searchable at once"
        );
        assert_eq!(status.state, IndexState::Ready);
        assert!(index
            .search_text_hits("immediatesearchtoken", &root, 10, 0, true)
            .is_some_and(|hits| hits.iter().any(|hit| hit.path == path)));
    }

    #[test]
    fn paced_count_advances_during_unrelated_metadata_commits() {
        let temp = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(temp.path().join("index.sqlite")).unwrap();
        let writer = index.connection().unwrap();
        writer
            .execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<260) \
                 INSERT INTO grepmesh_document_rows(path,fts_rowid) SELECT '/docs/'||i,i FROM n; \
                 WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<129) \
                 INSERT INTO grepmesh_path_bodies(path,content_hash) SELECT '/shared/'||i,'body' FROM n;",
            )
            .unwrap();
        let mut pages = 0;
        let sampled = index.sample_document_count_with(|| {
            pages += 1;
            writer
                .execute(
                    "INSERT OR REPLACE INTO grepmesh_metadata(key,value) VALUES('deleted_path_cursor_v1',?1)",
                    [pages],
                )
                .unwrap();
        });
        assert_eq!(sampled.unwrap(), 389);
        assert_eq!(pages, 5, "advance through each bounded page once");
    }

    #[test]
    fn paced_count_rejects_changes_to_either_counted_row_map() {
        let temp = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(temp.path().join("index.sqlite")).unwrap();
        let writer = index.connection().unwrap();
        writer
            .execute_batch(
                "INSERT INTO grepmesh_document_rows(path,fts_rowid) VALUES('/docs/a',1); \
                 INSERT INTO grepmesh_path_bodies(path,content_hash) VALUES('/shared/a','body');",
            )
            .unwrap();
        for change in [
            "INSERT INTO grepmesh_document_rows(path,fts_rowid) VALUES('/docs/b',2)",
            "DELETE FROM grepmesh_document_rows WHERE path='/docs/b'",
            "INSERT INTO grepmesh_path_bodies(path,content_hash) VALUES('/shared/b','body')",
            "DELETE FROM grepmesh_path_bodies WHERE path='/shared/b'",
            "UPDATE grepmesh_document_rows SET rowid=99 WHERE path='/docs/a'",
            "UPDATE grepmesh_path_bodies SET rowid=99 WHERE path='/shared/a'",
            "INSERT OR REPLACE INTO grepmesh_document_rows(path,fts_rowid) VALUES('/docs/b',1)",
        ] {
            let mut change = Some(change);
            let sampled = index.sample_document_count_with(|| {
                if let Some(sql) = change.take() {
                    writer.execute_batch(sql).unwrap();
                }
            });
            assert!(sampled.is_err(), "accepted an invalidated sample");
            assert_eq!(
                index.sample_document_count().unwrap(),
                index.document_count().unwrap(),
            );
        }
    }

    #[test]
    fn paced_count_retries_before_publishing() {
        let state = RwLock::new(IndexSnapshot::default());
        let mut results = [
            Err("sample invalidated by a concurrent write".into()),
            Ok(42),
        ]
        .into_iter();
        let mut pauses = 0;
        publish_indexed_files(
            &state,
            || results.next().unwrap(),
            || {
                assert_eq!(state.try_read().unwrap().indexed_files, 0);
                pauses += 1;
            },
        );
        assert_eq!(pauses, 1);
        assert_eq!(state.read().unwrap().indexed_files, 42);
    }

    #[test]
    fn status_remains_readable_while_refreshing_file_count() {
        let state = Arc::new(RwLock::new(IndexSnapshot::default()));
        let roots = Arc::new(RwLock::new(BTreeSet::new()));
        serve_existing_roots(&roots, &state, &BTreeSet::new(), || {
            assert!(
                state.try_read().is_ok(),
                "count blocks status and event updates"
            );
            Some(42)
        });
        assert_eq!(state.read().unwrap().indexed_files, 42);
    }

    #[test]
    fn restart_serves_search_before_counting_rows() {
        let temp = tempfile::tempdir().unwrap();
        let (root, path) = seeded_root(temp.path(), "counted.rs", "countlatertoken");
        let db = temp.path().join("index.sqlite");
        PersistentIndex::open(db.clone())
            .unwrap()
            .replace_document(&path, "countlatertoken")
            .unwrap();
        fs::write(
            db.with_extension("activity-guard.json"),
            r#"{"version":1,"captured_at_ms":0,"buckets":{},"isolated_roots":[]}"#,
        )
        .unwrap();
        // A cold disk makes the row count take minutes; startup must not wait.
        let gate = DOCUMENT_COUNT_GATE.write().unwrap();
        let (sender, receiver) = std::sync::mpsc::channel();
        let roots = BTreeMap::from([("docs".into(), vec![root.clone()])]);
        let starter = thread::spawn(move || {
            let index = IndexManager::start_with_guard(
                roots,
                vec![],
                1 << 20,
                604_800_000,
                RebuildGuardConfig {
                    min_free_percent: 0.,
                },
                Default::default(),
                Some(db),
                Default::default(),
                Default::default(),
            );
            let _ = sender.send(index.status().search_ready);
            index
        });
        let ready = receiver.recv_timeout(std::time::Duration::from_secs(5));
        let changed = root.join("early.rs");
        let index = starter.join().unwrap();
        let until = Instant::now() + Duration::from_secs(6);
        let mut observed = false;
        while Instant::now() < until {
            fs::write(&changed, "earlywatchtoken").unwrap();
            thread::sleep(Duration::from_millis(150));
            if index
                .persistent
                .as_ref()
                .unwrap()
                .connection()
                .unwrap()
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM grepmesh_events WHERE path=?1)",
                    [changed.to_str().unwrap()],
                    |r| r.get::<_, bool>(0),
                )
                .unwrap_or(false)
            {
                observed = true;
                break;
            }
        }
        let until = Instant::now() + Duration::from_secs(5);
        let started = loop {
            if index
                .snapshot
                .read()
                .unwrap()
                .maintenance
                .scan_generation
                .is_some()
            {
                break true;
            }
            if Instant::now() >= until {
                break false;
            }
            thread::sleep(Duration::from_millis(20));
        };
        drop(gate);
        assert!(started, "cold row count blocked reconciliation");
        assert!(observed, "cold row count blocked event intake");
        assert_eq!(
            ready,
            Ok(true),
            "a slow row count must not hold back startup"
        );
        wait_for(|| index.status().indexed_files >= 1);
    }

    #[test]
    fn fresh_index_is_building_until_its_first_walk() {
        let temp = tempfile::tempdir().unwrap();
        let (root, _) = seeded_root(temp.path(), "fresh.rs", "freshindextoken");
        let index = IndexManager::start_with_guard(
            BTreeMap::from([("docs".into(), vec![root.clone()])]),
            vec![],
            1 << 20,
            604_800_000,
            RebuildGuardConfig::default(),
            Default::default(),
            Some(temp.path().join("index.sqlite")),
            Default::default(),
            Default::default(),
        );
        assert!(!index.status().search_ready);
        wait_for(|| index.status().state == IndexState::Ready && index.status().search_ready);
    }

    #[test]
    #[cfg(feature = "ocr")]
    fn pending_ocr_is_reported_without_degrading_search() {
        let mut manager = IndexManager::disabled();
        let ocr = OcrEngine::new(OcrConfig {
            backend: "mesh".into(),
            ..Default::default()
        })
        .unwrap();
        ocr.defer_path(Path::new(".tmp/pending-status-input.png"))
            .unwrap();
        manager.ocr = Some(Arc::new(ocr));
        manager.snapshot.write().unwrap().last_error = Some("underlying walk failure".into());
        let status = manager.status();
        assert_eq!(status.state, IndexState::Ready);
        assert_eq!(status.pending_ocr, 1);
        assert_eq!(
            status.last_error.as_deref(),
            Some("underlying walk failure")
        );
    }

    #[test]
    #[cfg(feature = "ocr")]
    fn reconcile_leaves_deferred_ocr_inputs_to_the_ocr_queue() {
        let temp = tempfile::tempdir().unwrap();
        let (root, path) = seeded_root(temp.path(), "deferred.txt", "queued for OCR");
        let persistent = PersistentIndex::open(temp.path().join("index.sqlite")).unwrap();
        let ocr = OcrEngine::new(OcrConfig {
            backend: "mesh".into(),
            ..Default::default()
        })
        .unwrap();
        ocr.attach_pending_store(persistent.clone()).unwrap();
        ocr.defer_path(&path).unwrap();

        let scan = scan_directory_unit(
            &path,
            &root,
            &compile_excludes(&[]).unwrap(),
            1 << 20,
            false,
            None,
            Some(&ocr),
            Some(&persistent),
            None,
            false,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            scan.0, 0,
            "a deferred input is never re-extracted by a walk"
        );
        assert!(scan.2.is_empty());
        assert_eq!(persistent.document_count().unwrap(), 0);
        assert!(ocr.is_deferred(&path), "the durable OCR entry is untouched");
    }

    #[test]
    #[cfg(all(feature = "ocr", unix))]
    fn retry_worker_consumes_a_durable_mesh_result() {
        let temp = tempfile::tempdir().unwrap();
        let (root, path) = seeded_root(temp.path(), "held.png", "fixture bytes");
        let index = PersistentIndex::open(temp.path().join("index.sqlite")).unwrap();
        let ocr = OcrEngine::new(OcrConfig {
            backend: "mesh".into(),
            ..Default::default()
        })
        .unwrap();
        ocr.attach_pending_store(index.clone()).unwrap();
        ocr.defer_path(&path).unwrap();
        let task = crate::mesh_ocr_task::stable_task_id(&fs::read(&path).unwrap());
        index.claim_mesh_ocr(&path, &task).unwrap();
        // A restart can leave the claim without a reply. Only unfinished work can resume.
        index.claim_mesh_ocr(&path, &task).unwrap();
        index.save_mesh_result(&path, &task, "heldneedle").unwrap();
        assert!(index.claim_mesh_ocr(&path, &task).is_err());
        retry_ocr_path(
            &path,
            &BTreeMap::from([("docs".into(), vec![root])]),
            &[],
            &Default::default(),
            1 << 20,
            None,
            &ocr,
            &index,
        );
        assert_eq!(index.candidates("heldneedle").unwrap(), vec![path.clone()]);
        assert!(!ocr.is_deferred(&path));
        assert!(index.load_pending_ocr().unwrap().0.is_empty());
    }

    #[test]
    fn only_a_known_matching_completed_scope_can_be_reused() {
        for (last, previous, changed) in [
            (None, None, false),
            (Some(1), None, true),
            (Some(1), Some("old"), true),
            (Some(1), Some("current"), false),
        ] {
            assert_eq!(
                super::scan_scope_changed(last, previous, "current"),
                changed
            );
        }
    }

    #[test]
    fn paced_scan_does_not_wait_a_second_interval_after_restart() {
        let mut c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE grepmesh_metadata(key TEXT PRIMARY KEY,value TEXT)")
            .unwrap();
        scan_journal::begin(&mut c, "scope", 100).unwrap();
        scan_journal::finish_cycle(&c).unwrap();
        assert!(reconcile_due(
            scan_journal::cycle_start(&c).unwrap(),
            false,
            200,
            100
        ));
        assert!(!reconcile_due(
            scan_journal::cycle_start(&c).unwrap(),
            false,
            199,
            100
        ));
    }

    #[test]
    fn reconcile_waits_so_one_cycle_spans_the_rebuild_interval() {
        // 86400 files over a day is one file per second.
        assert_eq!(reconcile_pace(Some(86_400), 86_400_000), Some(1.0));
        assert_eq!(reconcile_pace(Some(1), 604_800_000), Some(1.0));
        assert_eq!(reconcile_pace(Some(0), 86_400_000), None);
        assert_eq!(reconcile_pace(None, 86_400_000), None);
        assert_eq!(
            reconcile_delay(10, Duration::from_secs(1), Some(2.5)),
            Duration::from_secs(3)
        );
        assert_eq!(
            reconcile_delay(1, Duration::from_secs(10), Some(2.5)),
            Duration::ZERO
        );
        assert_eq!(
            reconcile_delay(1_000_000, Duration::from_secs(1), None),
            Duration::ZERO
        );
    }

    #[cfg(unix)]
    #[test]
    fn drain_retires_only_unindexed_retry_beneath_known_root() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap().join("root");
        fs::create_dir(&root).unwrap();
        let transient = root.join("removed/deep/transient.txt");
        let stored = root.join("removed/deep/stored.txt");
        let stored_descendant = root.join("removed/stored-tree/file.txt");
        let sibling = root.join("removed/free-sibling/file.txt");
        let exact = root.join("removed/exact-state");
        fs::create_dir_all(transient.parent().unwrap()).unwrap();
        fs::create_dir_all(stored_descendant.parent().unwrap()).unwrap();
        fs::create_dir_all(sibling.parent().unwrap()).unwrap();
        fs::write(&transient, "temporary content").unwrap();
        fs::write(&stored, "stored_content").unwrap();
        fs::write(&stored_descendant, "subtree_descendant").unwrap();
        fs::write(&sibling, "prefix_sibling").unwrap();
        fs::write(&exact, "exact_state").unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        index.replace_document(&stored, "stored_content").unwrap();
        index
            .replace_document(&stored_descendant, "subtree_descendant")
            .unwrap();
        index.replace_document(&sibling, "prefix_sibling").unwrap();
        index.replace_document(&exact, "exact_state").unwrap();
        fs::remove_dir_all(root.join("removed")).unwrap();
        let mut c = index.connection().unwrap();
        event_queue::init(&c).unwrap();
        scan_journal::begin(&mut c, "known root", 1).unwrap();
        let device = device_id(&fs::symlink_metadata(&root).unwrap()).unwrap();
        assert!(scan_journal::same_mount(&c, &root, Some(device)).unwrap());
        let queued_child = root.join("gone/branch/child.txt");
        event_queue::enqueue(
            &mut c,
            &BTreeMap::from([(queued_child.clone(), PendingIndexEvent::default())]),
            1,
        )
        .unwrap();
        c.execute(
            "INSERT INTO grepmesh_renames VALUES(?1,?2)",
            params![
                root.join("target-elsewhere").to_str(),
                root.join("gone/rename-source/child").to_str()
            ],
        )
        .unwrap();
        c.execute(
            "INSERT INTO grepmesh_renames VALUES(?1,?2)",
            params![
                root.join("gone/rename-target/child").to_str(),
                root.join("source-elsewhere").to_str()
            ],
        )
        .unwrap();
        c.execute(
            "INSERT INTO grepmesh_rename_cursor VALUES(?1,'after')",
            [root.join("gone/cursor-branch/child").to_str()],
        )
        .unwrap();
        c.execute(
            "INSERT INTO grepmesh_renames VALUES(?1,?2)",
            params![
                root.join("ancestor-target").to_str(),
                root.join("rename-ancestor").to_str()
            ],
        )
        .unwrap();
        c.execute(
            "INSERT INTO grepmesh_scan_queue VALUES(?1,?2)",
            params![root.to_str(), root.join("gone/scan-queued/child").to_str()],
        )
        .unwrap();
        c.execute(
            "INSERT INTO grepmesh_scan_skipped VALUES(?1,?2,'unreadable')",
            params![root.to_str(), root.join("gone/scan-skipped/child").to_str()],
        )
        .unwrap();
        c.execute(
            "INSERT INTO grepmesh_scan_skipped VALUES(?1,?2,'unreadable')",
            params![root.to_str(), root.join("skipped-ancestor").to_str()],
        )
        .unwrap();

        let unknown = root.with_file_name("unknown");
        let changed = root.with_file_name("changed");
        let detached = root.with_file_name("detached");
        fs::create_dir(&unknown).unwrap();
        fs::create_dir(&changed).unwrap();
        fs::create_dir(&detached).unwrap();
        assert!(scan_journal::same_mount(&c, &changed, Some(device ^ 1)).unwrap());
        assert!(scan_journal::same_mount(&c, &detached, Some(device)).unwrap());
        fs::remove_dir(&detached).unwrap();
        symlink(&unknown, root.join("alias")).unwrap();

        let nested_root = root.join("gone/overlap-branch/nested-root");
        let ordinary = PendingIndexEvent::default();
        let subtree = PendingIndexEvent {
            new_subtree: true,
            ..Default::default()
        };
        let rows = [
            (
                transient.clone(),
                root.clone(),
                ordinary.clone(),
                true,
                true,
            ),
            (stored.clone(), root.clone(), ordinary.clone(), true, false),
            (
                root.join("gone/branch"),
                root.clone(),
                subtree.clone(),
                true,
                false,
            ),
            (
                root.join("removed/free"),
                root.clone(),
                subtree.clone(),
                true,
                true,
            ),
            (
                root.join("removed/stored-tree"),
                root.clone(),
                subtree.clone(),
                true,
                false,
            ),
            (exact.clone(), root.clone(), subtree.clone(), true, false),
            (
                root.join("gone/rename-source"),
                root.clone(),
                subtree.clone(),
                true,
                false,
            ),
            (
                root.join("gone/rename-target"),
                root.clone(),
                subtree.clone(),
                true,
                false,
            ),
            (
                root.join("gone/cursor-branch"),
                root.clone(),
                subtree.clone(),
                true,
                false,
            ),
            (
                root.join("rename-ancestor/gone/subtree"),
                root.clone(),
                subtree.clone(),
                true,
                false,
            ),
            (
                root.join("gone/overlap-branch"),
                root.clone(),
                subtree.clone(),
                true,
                false,
            ),
            (
                root.join("gone/scan-queued"),
                root.clone(),
                subtree.clone(),
                true,
                false,
            ),
            (
                root.join("gone/scan-skipped"),
                root.clone(),
                subtree.clone(),
                true,
                false,
            ),
            (
                root.join("skipped-ancestor/deep/subtree"),
                root.clone(),
                subtree,
                true,
                false,
            ),
            (
                root.join("gone/renamed.txt"),
                root.clone(),
                PendingIndexEvent {
                    renamed: true,
                    ..Default::default()
                },
                true,
                false,
            ),
            (
                root.join("alias/gone/file.txt"),
                root.clone(),
                ordinary.clone(),
                true,
                false,
            ),
            (
                unknown.join("gone/file.txt"),
                unknown,
                ordinary.clone(),
                true,
                false,
            ),
            (
                changed.join("gone/file.txt"),
                changed,
                ordinary.clone(),
                true,
                false,
            ),
            (
                detached.join("gone/file.txt"),
                detached,
                ordinary.clone(),
                true,
                false,
            ),
            (root.join("gone/fresh.txt"), root, ordinary, false, false),
        ];
        let queue = Mutex::new(Some(c));
        for (path, root, event, retried, expected) in rows {
            let version = {
                let mut slot = queue.lock().unwrap();
                let c = slot.as_mut().unwrap();
                event_queue::enqueue(c, &BTreeMap::from([(path.clone(), event)]), 2).unwrap();
                let version: i64 = c
                    .query_row(
                        "SELECT version FROM grepmesh_events WHERE path=?1",
                        [path.to_str().unwrap()],
                        |row| row.get(0),
                    )
                    .unwrap();
                if retried {
                    event_queue::finish(c, &path, version, false, 2).unwrap();
                }
                version
            };
            let jobs = {
                let slot = queue.lock().unwrap();
                event_queue::select_page(
                    event_queue::candidates(slot.as_ref().unwrap(), 1_000_000, 0)
                        .unwrap()
                        .into_iter()
                        .filter(|row| row.0 == path)
                        .collect(),
                )
            };
            assert!(jobs.contains_key(&path));
            let paths = BTreeSet::from([path.clone()]);
            let done = reconcile_event_paths(
                &paths,
                &BTreeMap::new(),
                &BTreeMap::from([("docs".into(), vec![root, nested_root.clone()])]),
                &[],
                &Default::default(),
                &mut BTreeMap::new(),
                &Arc::new(RwLock::new(IndexSnapshot::default())),
                1 << 20,
                None,
                None,
                &index,
                None,
                Some(EventSchedule {
                    batches: &mut HotBatches::new(),
                    started: Instant::now(),
                    immediate: &paths,
                    jobs: &jobs,
                }),
            );
            let outcome = if done.contains(&path) {
                event_queue::Outcome::Done
            } else {
                event_queue::Outcome::Retry
            };
            event_queue::complete(&index, &queue, &[(path.clone(), version, outcome)], &[], 3)
                .unwrap();
            let remaining: bool = queue
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM grepmesh_events WHERE version=?1)",
                    [version],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(!remaining, expected, "{path:?}");
        }
        assert_eq!(index.candidates("stored_content").unwrap(), vec![stored]);
        assert_eq!(
            index.candidates("subtree_descendant").unwrap(),
            vec![stored_descendant]
        );
        assert_eq!(index.candidates("prefix_sibling").unwrap(), vec![sibling]);
        assert_eq!(index.candidates("exact_state").unwrap(), vec![exact]);
        assert!(queue
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM grepmesh_events WHERE path=?1)",
                [queued_child.to_str()],
                |row| row.get::<_, bool>(0),
            )
            .unwrap());
    }

    #[test]
    fn missing_parent_does_not_prove_file_deletion() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            row_evidence(&dir.path().join("offline/file")),
            RowEvidence::Unreadable
        );
        assert_eq!(
            row_evidence(&dir.path().join("deleted")),
            RowEvidence::Missing
        );
    }

    #[test]
    fn only_confirmed_loss_removes_an_unseen_row() {
        assert!(row_is_removable(RowEvidence::Missing, false));
        assert!(row_is_removable(RowEvidence::Present, true));
        assert!(!row_is_removable(RowEvidence::Present, false));
        // Unreadable is not deletion: a detached disk must keep its rows.
        assert!(!row_is_removable(RowEvidence::Unreadable, false));
        assert!(row_is_removable(RowEvidence::NotRegular, false));
    }

    #[test]
    fn persistent_index_replaces_documents_and_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        let document = dir.path().join("producer.rs");
        let index = PersistentIndex::open(db.clone()).unwrap();
        index
            .replace_document(&document, "pub struct HealthProducer")
            .unwrap();
        assert_eq!(
            index.candidates("HealthProducer").unwrap(),
            vec![document.clone()]
        );
        index
            .replace_document(&document, "replacement body")
            .unwrap();
        assert!(index.candidates("HealthProducer").unwrap().is_empty());
        assert_eq!(
            PersistentIndex::open(db)
                .unwrap()
                .candidates("replacement")
                .unwrap(),
            vec![document]
        );
    }
}

#[cfg(test)]
mod content_hash_tests {
    use super::*;

    fn stored_content_hashes(index: &PersistentIndex) -> Vec<Option<String>> {
        let connection = index.connection().unwrap();
        let mut statement = connection
            .prepare("SELECT content_hash FROM grepmesh_extraction_cache ORDER BY path")
            .unwrap();
        let rows = statement
            .query_map([], |row| row.get::<_, Option<String>>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        rows
    }

    #[test]
    fn equal_bodies_share_a_digest_and_different_bodies_do_not() {
        assert_eq!(
            body_content_hash("same body"),
            body_content_hash("same body")
        );
        assert_ne!(
            body_content_hash("same body"),
            body_content_hash("other body")
        );
        assert_eq!(
            body_content_hash(""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn missing_content_hash_column_is_detected_from_table_columns() {
        let legacy = ["path", "size", "mtime_ns", "body"].map(String::from);
        let migrated = ["path", "size", "mtime_ns", "body", "content_hash"].map(String::from);
        assert!(content_hash_column_missing(&legacy));
        assert!(!content_hash_column_missing(&migrated));
        assert!(content_hash_column_missing(&[]));
    }

    #[test]
    fn identical_bodies_keep_every_path_and_digests_follow_removal_and_edits() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let first = dir.path().join("a.txt");
        let copy = dir.path().join("nested/copy.txt");
        let shared = body_content_hash("shared needle body");

        index
            .replace_document(&first, "shared needle body")
            .unwrap();
        index.replace_document(&copy, "shared needle body").unwrap();
        let mut found = index.candidates("needle").unwrap();
        found.sort();
        let mut expected = vec![first.clone(), copy.clone()];
        expected.sort();
        assert_eq!(found, expected);
        assert_eq!(
            stored_content_hashes(&index),
            vec![Some(shared.clone()), Some(shared.clone())]
        );

        index.remove_document(&first).unwrap();
        assert_eq!(index.candidates("needle").unwrap(), vec![copy.clone()]);
        index.replace_document(&copy, "changed other body").unwrap();
        assert!(index.candidates("needle").unwrap().is_empty());
        assert_eq!(index.candidates("changed").unwrap(), vec![copy.clone()]);

        index
            .replace_document(&first, "shared needle body")
            .unwrap();
        assert_eq!(index.candidates("needle").unwrap(), vec![first]);
        assert_eq!(
            stored_content_hashes(&index),
            vec![Some(shared), Some(body_content_hash("changed other body")),]
        );
    }

    #[test]
    fn lines_found_before_the_time_ran_out_are_kept() {
        let looks = std::cell::Cell::new(0);
        let expired = || {
            looks.set(looks.get() + 1);
            looks.get() > 2
        };
        let body = "needle one\nother\nneedle two";
        let (found, late) = lines_with("needle", true, Path::new("/a"), body, 0, 9, expired);
        assert!(late);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].text, "needle one");
    }

    #[test]
    fn a_preferred_file_without_the_text_does_not_hide_its_copy() {
        let dir = tempfile::Builder::new().prefix("home").tempdir().unwrap();
        let folder = dir.path().join("exmanager");
        let (named, other) = (folder.join("a-ExManager.conf"), folder.join("z.md"));
        let body = "unrelated text";
        let index = IndexManager::cached_test_index(
            dir.path(),
            dir.path().join("index.sqlite"),
            &[(&named, body), (&other, body)],
        );
        let preference = Preference {
            project: Some("exmanager".into()),
            folders: vec![folder],
        };
        let page = index
            .search_text_hits_preferring(
                Some(&preference),
                "ExManager",
                dir.path(),
                10,
                0,
                true,
                &[],
                &[],
                Instant::now() + Duration::from_secs(30),
            )
            .unwrap()
            .unwrap();
        let paths: Vec<_> = page.hits.into_iter().map(|hit| hit.path).collect();
        assert_eq!(paths, [named]);
    }

    #[test]
    fn legacy_cache_table_gains_nullable_content_hash_and_keeps_its_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("legacy.sqlite");
        Connection::open(&db)
            .unwrap()
            .execute_batch(
                "CREATE TABLE grepmesh_extraction_cache (path TEXT PRIMARY KEY, size INTEGER NOT NULL, mtime_ns TEXT NOT NULL, body TEXT NOT NULL);
                 INSERT INTO grepmesh_extraction_cache(path, size, mtime_ns, body) VALUES ('/legacy/a.txt', 3, '1', '');",
            )
            .unwrap();

        let index = PersistentIndex::open(db.clone()).unwrap();
        assert_eq!(stored_content_hashes(&index), vec![None]);
        index
            .replace_document(&dir.path().join("new.txt"), "fresh legacy body")
            .unwrap();
        assert_eq!(
            index.candidates("fresh").unwrap(),
            vec![dir.path().join("new.txt")]
        );
        assert_eq!(stored_content_hashes(&index).len(), 2);

        PersistentIndex::open(db).unwrap();
    }
}

#[cfg(test)]
mod digest_source_tests {
    use super::*;

    fn digest(size: u64, mtime_ns: &str) -> CachedDigest {
        CachedDigest {
            size,
            mtime_ns: mtime_ns.to_string(),
            sha256: "abc".to_string(),
        }
    }

    #[test]
    fn digest_comes_from_the_index_only_for_the_recorded_fingerprint() {
        let cached = digest(12, "42");
        let cases: [(Option<&CachedDigest>, u64, u128, DigestSource); 4] = [
            (None, 12, 42, DigestSource::Disk),
            (
                Some(&cached),
                12,
                42,
                DigestSource::Index("abc".to_string()),
            ),
            (Some(&cached), 13, 42, DigestSource::Disk),
            (Some(&cached), 12, 43, DigestSource::Disk),
        ];
        for (cached, size, mtime_ns, expected) in cases {
            assert_eq!(digest_source(cached, size, mtime_ns), expected);
        }
    }
}

#[cfg(test)]
mod content_hash_backfill_tests {
    use super::*;

    #[test]
    fn unchanged_document_backfills_a_missing_digest() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("a.txt");
        std::fs::write(&file, "backfill body").unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        index.replace_document(&file, "backfill body").unwrap();
        index
            .connection()
            .unwrap()
            .execute("UPDATE grepmesh_extraction_cache SET content_hash=NULL", [])
            .unwrap();
        index.replace_document(&file, "backfill body").unwrap();
        let digest: Option<String> = index
            .connection()
            .unwrap()
            .query_row(
                "SELECT content_hash FROM grepmesh_extraction_cache",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(digest, Some(body_content_hash("backfill body")));
    }
}

#[cfg(test)]
mod body_ref_schema_tests {
    use super::*;

    fn count(connection: &Connection, sql: &str) -> i64 {
        connection.query_row(sql, [], |row| row.get(0)).unwrap()
    }

    fn schema_names(connection: &Connection, kind: &str) -> Vec<String> {
        let mut statement = connection
            .prepare("SELECT name FROM sqlite_master WHERE type=?1 ORDER BY name")
            .unwrap();
        statement
            .query_map([kind], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    }

    fn row_counts(db: &std::path::Path) -> (i64, i64, i64) {
        let connection = Connection::open(db).unwrap();
        (
            count(&connection, "SELECT count(*) FROM grepmesh_documents"),
            count(&connection, "SELECT count(*) FROM grepmesh_document_rows"),
            count(
                &connection,
                "SELECT count(*) FROM grepmesh_extraction_cache",
            ),
        )
    }

    #[test]
    fn opening_a_legacy_index_adds_body_tables_and_keeps_rows_and_search() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        let file = dir.path().join("legacy.txt");
        {
            let legacy = PersistentIndex::open(db.clone()).unwrap();
            legacy
                .replace_document(&file, "legacy searchable body")
                .unwrap();
            legacy
                .connection()
                .unwrap()
                .execute_batch("DROP TABLE IF EXISTS grepmesh_body_refs; DROP TABLE IF EXISTS grepmesh_path_bodies;")
                .unwrap();
        }
        let before = row_counts(&db);

        let index = PersistentIndex::open(db.clone()).unwrap();
        let connection = index.connection().unwrap();
        let tables = schema_names(&connection, "table");
        assert!(tables.contains(&"grepmesh_body_refs".to_string()));
        assert!(tables.contains(&"grepmesh_path_bodies".to_string()));
        assert!(schema_names(&connection, "index")
            .contains(&"grepmesh_path_bodies_content_hash".to_string()));
        assert_eq!(index.candidates("legacy").unwrap(), vec![file.clone()]);
        drop(connection);
        drop(index);
        assert_eq!(row_counts(&db), before);

        let reopened = PersistentIndex::open(db.clone()).unwrap();
        assert_eq!(reopened.candidates("legacy").unwrap(), vec![file]);
        assert_eq!(
            count(
                &reopened.connection().unwrap(),
                "SELECT count(*) FROM grepmesh_body_refs"
            ),
            0
        );
        assert_eq!(row_counts(&db), before);
    }
    fn legacy_row_map(db: &std::path::Path) -> Vec<(i64, String, i64)> {
        let connection = Connection::open(db).unwrap();
        let mut statement = connection
            .prepare("SELECT rowid, path, fts_rowid FROM grepmesh_document_rows ORDER BY rowid")
            .unwrap();
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    #[test]
    fn opening_a_large_legacy_index_rewrites_no_row_and_finds_legacy_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        // Inserted in reverse path order: a row-map rebuild would renumber rowids.
        let names: Vec<String> = (0..200).rev().map(|n| format!("doc-{n:03}.txt")).collect();
        {
            let legacy = PersistentIndex::open(db.clone()).unwrap();
            for name in &names {
                legacy
                    .replace_document(&dir.path().join(name), &format!("legacy marker {name}"))
                    .unwrap();
            }
            // Main-era layout: one row per path, v3 trigger marker, no shared-body tables, no v4 marker.
            legacy
                .connection()
                .unwrap()
                .execute_batch(
                    "DELETE FROM grepmesh_document_rows; INSERT INTO grepmesh_document_rows(path, fts_rowid) SELECT path, rowid FROM grepmesh_documents ORDER BY rowid; DROP TABLE IF EXISTS grepmesh_body_refs; DROP TABLE IF EXISTS grepmesh_path_bodies; DELETE FROM grepmesh_metadata WHERE key='cache_update_trigger_v4'; INSERT OR REPLACE INTO grepmesh_metadata(key, value) VALUES ('cache_update_trigger_v3', '1');",
                )
                .unwrap();
        }
        let before = legacy_row_map(&db);
        assert_eq!(before.len(), 200);

        drop(PersistentIndex::open(db.clone()).unwrap());
        assert_eq!(legacy_row_map(&db), before);

        let reopened = PersistentIndex::open(db.clone()).unwrap();
        let mut hits = reopened.candidates("marker").unwrap();
        hits.sort();
        let mut expected: Vec<PathBuf> = names.iter().map(|name| dir.path().join(name)).collect();
        expected.sort();
        assert_eq!(hits, expected);
    }

    #[test]
    fn trigger_upgrade_reconciles_rows_only_when_v3_never_ran() {
        assert!(trigger_upgrade_reconciles_rows(false));
        assert!(!trigger_upgrade_reconciles_rows(true));
    }
}

#[cfg(test)]
mod body_dedup_tests {
    use super::*;
    use std::collections::BTreeSet;

    fn scalar(index: &PersistentIndex, sql: &str) -> i64 {
        index
            .connection()
            .unwrap()
            .query_row(sql, [], |row| row.get(0))
            .unwrap()
    }

    fn sorted(mut paths: Vec<PathBuf>) -> Vec<PathBuf> {
        paths.sort();
        paths
    }

    fn write_file(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        fs::write(&path, body).unwrap();
        path
    }

    #[test]
    fn two_paths_with_one_body_store_one_fts_row_and_search_finds_both() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let a = write_file(dir.path(), "a.txt", "dedupe marker body");
        let b = write_file(dir.path(), "b.txt", "dedupe marker body");
        index.replace_document(&a, "dedupe marker body").unwrap();
        index.replace_document(&b, "dedupe marker body").unwrap();
        assert_eq!(scalar(&index, "SELECT count(*) FROM grepmesh_documents"), 1);
        assert_eq!(
            scalar(&index, "SELECT count(*) FROM grepmesh_path_bodies"),
            2
        );
        assert_eq!(scalar(&index, "SELECT refs FROM grepmesh_body_refs"), 2);
        assert_eq!(
            sorted(index.candidates("marker").unwrap()),
            sorted(vec![a, b])
        );
    }

    #[test]
    fn removing_one_path_keeps_the_shared_body_for_the_other_and_last_removal_drops_it() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let a = write_file(dir.path(), "a.txt", "removal marker body");
        let b = write_file(dir.path(), "b.txt", "removal marker body");
        index.replace_document(&a, "removal marker body").unwrap();
        index.replace_document(&b, "removal marker body").unwrap();

        index.remove_document(&a).unwrap();
        assert_eq!(index.candidates("marker").unwrap(), vec![b.clone()]);
        assert_eq!(scalar(&index, "SELECT count(*) FROM grepmesh_documents"), 1);
        assert_eq!(scalar(&index, "SELECT refs FROM grepmesh_body_refs"), 1);

        index.remove_document(&b).unwrap();
        assert!(index.candidates("marker").unwrap().is_empty());
        assert_eq!(scalar(&index, "SELECT count(*) FROM grepmesh_documents"), 0);
        assert_eq!(scalar(&index, "SELECT count(*) FROM grepmesh_body_refs"), 0);
        assert_eq!(
            scalar(&index, "SELECT count(*) FROM grepmesh_path_bodies"),
            0
        );
    }

    #[test]
    fn changing_one_path_leaves_the_other_on_the_old_body_and_both_stay_correct() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let a = write_file(dir.path(), "a.txt", "shared original text");
        let b = write_file(dir.path(), "b.txt", "shared original text");
        index.replace_document(&a, "shared original text").unwrap();
        index.replace_document(&b, "shared original text").unwrap();

        index
            .replace_document(&a, "changed replacement text")
            .unwrap();
        assert_eq!(index.candidates("original").unwrap(), vec![b.clone()]);
        assert_eq!(index.candidates("replacement").unwrap(), vec![a.clone()]);
        assert_eq!(scalar(&index, "SELECT count(*) FROM grepmesh_documents"), 2);
        assert_eq!(
            scalar(
                &index,
                "SELECT count(*) FROM grepmesh_body_refs WHERE refs=1"
            ),
            2
        );
    }

    #[test]
    fn reindexing_an_unchanged_shared_path_does_not_touch_the_body() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let a = write_file(dir.path(), "a.txt", "stable marker body");
        let b = write_file(dir.path(), "b.txt", "stable marker body");
        index.replace_document(&a, "stable marker body").unwrap();
        index.replace_document(&b, "stable marker body").unwrap();
        let rowid_before = scalar(&index, "SELECT rowid FROM grepmesh_documents");
        index.replace_document(&a, "stable marker body").unwrap();
        index.replace_document(&b, "stable marker body").unwrap();
        assert_eq!(
            scalar(&index, "SELECT rowid FROM grepmesh_documents"),
            rowid_before
        );
        assert_eq!(scalar(&index, "SELECT refs FROM grepmesh_body_refs"), 2);
        assert_eq!(scalar(&index, "SELECT count(*) FROM grepmesh_documents"), 1);
    }

    #[test]
    fn prune_releases_a_removed_shared_path_and_keeps_the_survivor() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let a = write_file(dir.path(), "a.txt", "prune marker body");
        let b = write_file(dir.path(), "b.txt", "prune marker body");
        index.replace_document(&a, "prune marker body").unwrap();
        index.replace_document(&b, "prune marker body").unwrap();
        fs::remove_file(&a).unwrap();

        index.prune_except(&BTreeSet::from([b.clone()])).unwrap();
        assert_eq!(index.candidates("marker").unwrap(), vec![b]);
        assert_eq!(scalar(&index, "SELECT count(*) FROM grepmesh_documents"), 1);
        assert_eq!(
            scalar(&index, "SELECT count(*) FROM grepmesh_path_bodies"),
            1
        );
    }

    /// SQLite steps, in thousands, that one call spends on this connection.
    fn thousands_of_steps(connection: &mut Connection, run: impl FnOnce(&mut Connection)) -> usize {
        let steps = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = std::sync::Arc::clone(&steps);
        connection.progress_handler(
            1000,
            Some(move || {
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                false
            }),
        );
        run(connection);
        connection.progress_handler(0, None::<fn() -> bool>);
        steps.load(std::sync::atomic::Ordering::Relaxed)
    }

    #[test]
    fn dropping_or_rewriting_a_duplicate_never_scans_the_whole_index() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let [a, b, c] = ["a.txt", "b.txt", "c.txt"]
            .map(|name| write_file(dir.path(), name, "one body in three files"));
        for path in [&a, &b, &c] {
            index
                .replace_document(path, "one body in three files")
                .unwrap();
        }
        let mut connection = index.connection().unwrap();
        connection
            .execute_batch(
                "INSERT INTO grepmesh_documents(path, body) \
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4000) \
                 SELECT '/filler/' || i, 'filler' FROM n",
            )
            .unwrap();

        let removal = thousands_of_steps(&mut connection, |connection| {
            index
                .remove_document_with_connection(connection, &b)
                .unwrap()
        });
        assert!(removal < 4, "removal took {removal} thousand steps");

        let rewritten = IndexedDocument {
            stamp: None,
            path: c.clone(),
            body: "rewritten text".to_string(),
            size: 14,
            mtime_ns: 1,
        };
        let rewrite = thousands_of_steps(&mut connection, |connection| {
            index
                .replace_indexed_document_with_connection(connection, &rewritten, None)
                .unwrap()
        });
        assert!(rewrite < 4, "rewrite took {rewrite} thousand steps");
        drop(connection);
        assert_eq!(index.candidates("three files").unwrap(), vec![a]);
        assert_eq!(index.candidates("rewritten").unwrap(), vec![c]);
    }

    #[test]
    fn opening_a_legacy_database_keeps_its_rows_and_new_duplicates_share_one_body() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.sqlite");
        let legacy = write_file(dir.path(), "legacy.txt", "legacy row body");
        {
            let index = PersistentIndex::open(db.clone()).unwrap();
            let connection = index.connection().unwrap();
            let path = legacy.display().to_string();
            connection
                .execute(
                    "INSERT INTO grepmesh_extraction_cache(path,size,mtime_ns,body,content_hash) VALUES (?1,0,'0','',NULL)",
                    params![path],
                )
                .unwrap();
            connection
                .execute(
                    "INSERT INTO grepmesh_documents(path, body) VALUES (?1, 'legacy row body')",
                    params![path],
                )
                .unwrap();
            let rowid = connection.last_insert_rowid();
            connection
                .execute(
                    "INSERT INTO grepmesh_document_rows(path, fts_rowid) VALUES (?1, ?2)",
                    params![path, rowid],
                )
                .unwrap();
        }

        let index = PersistentIndex::open(db.clone()).unwrap();
        assert_eq!(index.candidates("legacy").unwrap(), vec![legacy.clone()]);
        let b = write_file(dir.path(), "b.txt", "fresh duplicate body");
        let c = write_file(dir.path(), "c.txt", "fresh duplicate body");
        index.replace_document(&b, "fresh duplicate body").unwrap();
        index.replace_document(&c, "fresh duplicate body").unwrap();
        assert_eq!(scalar(&index, "SELECT count(*) FROM grepmesh_documents"), 2);
        assert_eq!(scalar(&index, "SELECT count(*) FROM grepmesh_body_refs"), 1);
        assert_eq!(
            sorted(index.candidates("duplicate").unwrap()),
            sorted(vec![b, c])
        );
        assert_eq!(index.candidates("legacy").unwrap(), vec![legacy]);
    }

    #[test]
    fn a_body_ref_without_its_fts_row_fails_open_to_a_plain_write() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.sqlite")).unwrap();
        let a = write_file(dir.path(), "a.txt", "orphan marker body");
        index.replace_document(&a, "orphan marker body").unwrap();
        index
            .connection()
            .unwrap()
            .execute_batch("DELETE FROM grepmesh_documents")
            .unwrap();
        let b = write_file(dir.path(), "b.txt", "orphan marker body");
        index.replace_document(&b, "orphan marker body").unwrap();
        assert!(index.candidates("marker").unwrap().contains(&b));
    }
}

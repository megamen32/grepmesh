//! Durable traversal of one filesystem. The private database is both the work
//! queue and the next catalog; a transaction commits the rows and their frontier
//! together. A killed scanner can replay the last transaction without doubling
//! counts. The public catalog is never changed in place.
use super::{catalog, DiskUsageConfig, Entry};
use anyhow::{ensure, Context, Result};
use globset::GlobSet;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use std::{
    fs::{self, File, Metadata, ReadDir},
    os::{
        fd::AsRawFd,
        unix::{
            ffi::OsStrExt,
            fs::{MetadataExt, OpenOptionsExt},
        },
    },
    path::{Path, PathBuf},
};

pub(super) const BATCH: usize = 4096;
const MAX_CATALOG_PAGES: u64 = 262_144; // 1 GiB at 4096 bytes/page, including the frontier.
const FORMAT: u32 = 1;
const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS progress (
      started INTEGER NOT NULL, scope TEXT NOT NULL, active INTEGER,
      seen INTEGER NOT NULL DEFAULT 1, unreadable INTEGER NOT NULL DEFAULT 0,
      excluded INTEGER NOT NULL DEFAULT 0, mounts INTEGER NOT NULL DEFAULT 0,
      lost INTEGER NOT NULL DEFAULT 0, small INTEGER NOT NULL DEFAULT 0);
    CREATE TABLE IF NOT EXISTS jobs (
      id INTEGER PRIMARY KEY, parent_id INTEGER, path TEXT NOT NULL, parent TEXT,
      inode INTEGER NOT NULL, bytes INTEGER NOT NULL, changed INTEGER NOT NULL,
      files INTEGER NOT NULL DEFAULT 0, listed INTEGER NOT NULL DEFAULT 0);
    CREATE TABLE IF NOT EXISTS names (name BLOB PRIMARY KEY) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS links (inode INTEGER PRIMARY KEY);
    CREATE TABLE IF NOT EXISTS git (path TEXT PRIMARY KEY) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS entries (
      path TEXT PRIMARY KEY, parent TEXT, bytes INTEGER NOT NULL, changed INTEGER NOT NULL,
      files INTEGER NOT NULL, node_type TEXT NOT NULL) WITHOUT ROWID;
    CREATE INDEX IF NOT EXISTS by_parent ON entries (parent, bytes, path);
    CREATE INDEX IF NOT EXISTS by_size ON entries (bytes, path);
    CREATE TABLE IF NOT EXISTS publication (header TEXT NOT NULL, candidates TEXT NOT NULL);";

pub(super) struct LocalScan {
    db: Connection,
    partial: PathBuf,
    published: PathBuf,
    device: u64,
    _lock: File,
}

impl LocalScan {
    pub fn open(config: &DiskUsageConfig, root: &Path, now: i64) -> Result<Self> {
        let normalized: PathBuf = root.components().collect();
        let root = normalized.as_path();
        let path = root.to_str().context("disk-usage root must be UTF-8")?;
        ensure!(
            root.is_absolute()
                && !root
                    .components()
                    .any(|part| part == std::path::Component::ParentDir),
            "disk-usage root must be absolute and contain no '..': {path}"
        );
        let meta = fs::symlink_metadata(root)?;
        ensure!(meta.is_dir(), "disk-usage root is not a directory: {path}");
        fs::create_dir_all(&config.snapshot_dir)?;
        let published = catalog::file_for(&config.snapshot_dir, root);
        let partial = published.with_extension("partial");
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(published.with_extension("lock"))?;
        // SAFETY: the descriptor remains owned for the entire staging/publish operation.
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(std::io::Error::last_os_error())
                .context("disk-usage root already being scanned or cannot be locked");
        }
        File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(&partial)?;
        let mut db = Connection::open(&partial)?;
        db.pragma_update(None, "page_size", 4096)?;
        db.pragma_update(None, "max_page_count", MAX_CATALOG_PAGES)?;
        db.execute_batch(SCHEMA)?;

        let scope = serde_json::to_string(&(
            FORMAT,
            path,
            meta.dev(),
            meta.ino(),
            config.min_kib,
            &config.exclude_globs,
        ))?;
        let prior: Option<String> = db
            .query_row("SELECT scope FROM progress", [], |row| row.get(0))
            .optional()?;
        if prior.as_deref() != Some(&scope) {
            let tx = db.transaction()?;
            tx.execute_batch(
                "DELETE FROM progress; DELETE FROM jobs; DELETE FROM names;
                 DELETE FROM links; DELETE FROM git; DELETE FROM entries; DELETE FROM publication;",
            )?;
            sql(
                &tx,
                "INSERT INTO progress (started, scope) VALUES (?1, ?2)",
                params![now, scope],
            )?;
            push_dir(&tx, None, path, &meta)?;
            tx.commit()?;
        }
        Ok(Self {
            db,
            partial,
            published,
            device: meta.dev(),
            _lock: lock,
        })
    }

    pub fn walk(
        &mut self,
        exclude: &GlobSet,
        min_kib: u64,
        batch: usize,
        turn: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        let mut directory: Option<(Job, ReadDir)> = None;
        loop {
            let tx = self.db.transaction()?;
            let mut done = false;
            for _ in 0..batch {
                if !step(&tx, &mut directory, self.device, exclude, min_kib)? {
                    done = true;
                    break;
                }
            }
            tx.commit()?;
            if done {
                return Ok(());
            }
            turn()?;
        }
    }

    pub fn measured(&self, finished: i64, min_file_kib: u64) -> Result<catalog::Header> {
        Ok(self.db.query_row(
            "SELECT started, seen, unreadable, excluded, mounts, lost, small FROM progress",
            [],
            |row| {
                Ok(catalog::Header {
                    started: row.get(0)?,
                    finished,
                    seen: row.get(1)?,
                    min_file_kib,
                    missing: catalog::Missing {
                        unreadable: row.get(2)?,
                        excluded: row.get(3)?,
                        mount_boundaries: row.get(4)?,
                        vanished_or_unrepresentable: row.get(5)?,
                        entries_below_file_threshold: row.get(6)?,
                    },
                })
            },
        )?)
    }

    pub fn git(&self) -> Result<Vec<PathBuf>> {
        let mut stmt = self.db.prepare("SELECT path FROM git")?;
        let rows = stmt.query_map([], |row| Ok(PathBuf::from(row.get::<_, String>(0)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn candidates_input(&self, min_kib: u64) -> Result<Vec<Entry>> {
        let mut stmt = self.db.prepare(
            "SELECT path, bytes, changed, files, node_type FROM entries WHERE bytes>=?1",
        )?;
        let rows = stmt.query_map([min_kib.saturating_mul(1024).min(i64::MAX as u64)], |row| {
            let bytes = row.get(1)?;
            let node_type: String = row.get(4)?;
            Ok(Entry {
                path: row.get(0)?,
                kib: bytes / 1024,
                changed: row.get(2)?,
                dir: node_type == "directory",
                allocated_bytes: Some(bytes),
                files: Some(row.get(3)?),
                filesystem_kind: Some(node_type),
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn publish(
        mut self,
        header: &catalog::Header,
        candidates: &[super::snapshot::Candidate],
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        tx.execute_batch("DELETE FROM publication;")?;
        tx.execute(
            "INSERT INTO publication VALUES (?1, ?2)",
            params![
                serde_json::to_string(header)?,
                serde_json::to_string(candidates)?
            ],
        )?;
        tx.commit()?;
        // SQLite uses the rollback journal, never WAL. Take no journal across
        // this rename. The old file remains the answer until this point.
        self.db.close().map_err(|(_, error)| error)?;
        fs::rename(&self.partial, &self.published)?;
        Ok(())
    }
}

struct Job {
    id: i64,
    parent_id: Option<i64>,
    path: String,
    parent: Option<String>,
    inode: i64,
    bytes: u64,
    changed: i64,
    files: u64,
    listed: bool,
}

fn next_job(tx: &Transaction<'_>) -> rusqlite::Result<Option<Job>> {
    tx.prepare_cached(
        "SELECT id, parent_id, path, parent, inode, bytes, changed, files, listed
        FROM jobs WHERE id=(SELECT coalesce(active,(SELECT max(id) FROM jobs)) FROM progress)",
    )?
    .query_row([], |row| {
        Ok(Job {
            id: row.get(0)?,
            parent_id: row.get(1)?,
            path: row.get(2)?,
            parent: row.get(3)?,
            inode: row.get(4)?,
            bytes: row.get(5)?,
            changed: row.get(6)?,
            files: row.get(7)?,
            listed: row.get(8)?,
        })
    })
    .optional()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ListingObservation {
    Entry,
    ReadError,
    Exhausted,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TraversalAction {
    ObserveEntry,
    RecordUnreadable,
    FinishListing,
    FinishDirectory,
    OpenDirectory,
    Complete,
}
fn transition(listed: Option<bool>, observation: Option<ListingObservation>) -> TraversalAction {
    match (listed, observation) {
        (None, _) => TraversalAction::Complete,
        (Some(true), _) => TraversalAction::FinishDirectory,
        (Some(false), None) => TraversalAction::OpenDirectory,
        (Some(false), Some(ListingObservation::Entry)) => TraversalAction::ObserveEntry,
        (Some(false), Some(ListingObservation::ReadError)) => TraversalAction::RecordUnreadable,
        (Some(false), Some(ListingObservation::Exhausted)) => TraversalAction::FinishListing,
    }
}

fn step(
    tx: &Transaction<'_>,
    directory: &mut Option<(Job, ReadDir)>,
    device: u64,
    exclude: &GlobSet,
    min_kib: u64,
) -> Result<bool> {
    if let Some((job, listing)) = directory {
        let observed = match listing.next() {
            Some(Ok(child)) => Some((ListingObservation::Entry, Some(child))),
            Some(Err(_)) => Some((ListingObservation::ReadError, None)),
            None => Some((ListingObservation::Exhausted, None)),
        };
        match transition(Some(false), observed.as_ref().map(|(event, _)| *event)) {
            TraversalAction::ObserveEntry => {
                let child = observed
                    .and_then(|(_, child)| child)
                    .expect("entry observation");
                if sql(
                    tx,
                    "INSERT OR IGNORE INTO names VALUES (?1)",
                    [child.file_name().as_bytes()],
                )? > 0
                {
                    observe_child(tx, job, &child.path(), device, exclude, min_kib)?;
                }
            }
            TraversalAction::RecordUnreadable => {
                sql(tx, "UPDATE progress SET unreadable=unreadable+1", [])?;
            }
            TraversalAction::FinishListing => {
                finish_listing(tx, job.id)?;
                *directory = None;
            }
            _ => unreachable!("listing observation has invalid action"),
        }
        return Ok(true);
    }
    let next = next_job(tx)?;
    let action = transition(next.as_ref().map(|job| job.listed), None);
    let Some(job) = next else {
        return Ok(false);
    };
    match action {
        TraversalAction::FinishDirectory => finish_dir(tx, &job)?,
        TraversalAction::OpenDirectory => {
            sql(tx, "UPDATE progress SET active=?1", [job.id])?;
            match open_directory(&job, device) {
                Ok(listing) => *directory = Some((job, listing)),
                Err(_) => {
                    if transition(Some(false), Some(ListingObservation::ReadError))
                        == TraversalAction::RecordUnreadable
                    {
                        sql(tx, "UPDATE progress SET unreadable=unreadable+1", [])?;
                        finish_listing(tx, job.id)?;
                    }
                }
            }
        }
        _ => unreachable!("job state has invalid action"),
    }
    Ok(true)
}

fn open_directory(job: &Job, device: u64) -> Result<ReadDir> {
    let meta = fs::symlink_metadata(&job.path)?;
    ensure!(
        meta.is_dir() && meta.dev() == device && meta.ino() as i64 == job.inode,
        "directory changed while scanning"
    );
    Ok(fs::read_dir(&job.path)?)
}

fn finish_listing(tx: &Transaction<'_>, id: i64) -> Result<()> {
    sql(tx, "UPDATE jobs SET listed=1 WHERE id=?1", [id])?;
    tx.execute_batch("DELETE FROM names; UPDATE progress SET active=NULL;")?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
enum Coverage {
    Include,
    Excluded,
    Mount,
    Lost,
}

fn coverage(excluded: bool, device: u64, child_device: Option<u64>, utf8: bool) -> Coverage {
    match (excluded, child_device, utf8) {
        (true, _, _) => Coverage::Excluded,
        (false, Some(child), _) if device != child => Coverage::Mount,
        (false, Some(_), true) => Coverage::Include,
        _ => Coverage::Lost,
    }
}

fn observe_child(
    tx: &Transaction<'_>,
    parent: &Job,
    path: &Path,
    device: u64,
    exclude: &GlobSet,
    min_kib: u64,
) -> Result<()> {
    let excluded = exclude.is_match(path);
    let meta = (!excluded)
        .then(|| fs::symlink_metadata(path).ok())
        .flatten();
    let path_str = path.to_str();
    match coverage(
        excluded,
        device,
        meta.as_ref().map(MetadataExt::dev),
        path_str.is_some(),
    ) {
        Coverage::Excluded => {
            sql(tx, "UPDATE progress SET excluded=excluded+1", [])?;
        }
        Coverage::Mount => {
            sql(tx, "UPDATE progress SET mounts=mounts+1", [])?;
        }
        Coverage::Lost => {
            sql(tx, "UPDATE progress SET lost=lost+1", [])?;
        }
        Coverage::Include => {
            let (path, meta) = (
                path_str.context("invalid child name")?,
                meta.context("missing child metadata")?,
            );
            sql(tx, "UPDATE progress SET seen=seen+1", [])?;
            if is_git(Path::new(path), meta.is_dir()) {
                sql(tx, "INSERT OR IGNORE INTO git VALUES (?1)", [path])?;
            }
            if meta.is_dir() {
                push_dir(tx, Some(parent), path, &meta)?;
            } else {
                save_leaf(tx, parent, path, &meta, min_kib)?;
            }
        }
    }
    Ok(())
}

fn push_dir(tx: &Transaction<'_>, parent: Option<&Job>, path: &str, meta: &Metadata) -> Result<()> {
    sql(
        tx,
        "INSERT INTO jobs (parent_id,path,parent,inode,bytes,changed) VALUES (?1,?2,?3,?4,?5,?6)",
        params![
            parent.map(|one| one.id),
            path,
            parent.map(|one| &one.path),
            meta.ino() as i64,
            meta.blocks() * 512,
            meta.mtime()
        ],
    )?;
    Ok(())
}

fn save_leaf(
    tx: &Transaction<'_>,
    parent: &Job,
    path: &str,
    meta: &Metadata,
    min_kib: u64,
) -> Result<()> {
    let counted = meta.nlink() <= 1
        || sql(
            tx,
            "INSERT OR IGNORE INTO links VALUES (?1)",
            [meta.ino() as i64],
        )? > 0;
    let bytes = if counted { meta.blocks() * 512 } else { 0 };
    let files = u64::from(meta.is_file());
    add_to_parent(tx, parent.id, bytes, meta.mtime(), files)?;
    if bytes / 1024 >= min_kib {
        let node_type = leaf_type(meta.is_file(), meta.file_type().is_symlink());
        sql(
            tx,
            "INSERT INTO entries VALUES (?1,?2,?3,?4,?5,?6)",
            params![path, parent.path, bytes, meta.mtime(), files, node_type],
        )?;
    } else {
        sql(tx, "UPDATE progress SET small=small+1", [])?;
    }
    Ok(())
}

fn leaf_type(file: bool, link: bool) -> &'static str {
    match (file, link) {
        (true, _) => "file",
        (false, true) => "symlink",
        _ => "other",
    }
}

fn finish_dir(tx: &Transaction<'_>, job: &Job) -> Result<()> {
    sql(
        tx,
        "INSERT INTO entries VALUES (?1,?2,?3,?4,?5,'directory')",
        params![job.path, job.parent, job.bytes, job.changed, job.files],
    )?;
    if let Some(parent) = job.parent_id {
        add_to_parent(tx, parent, job.bytes, job.changed, job.files)?;
    }
    sql(tx, "DELETE FROM jobs WHERE id=?1", [job.id])?;
    Ok(())
}

fn add_to_parent(
    tx: &Transaction<'_>,
    id: i64,
    bytes: u64,
    changed: i64,
    files: u64,
) -> Result<()> {
    sql(
        tx,
        "UPDATE jobs SET bytes=bytes+?1, changed=max(changed,?2), files=files+?3 WHERE id=?4",
        params![bytes, changed, files, id],
    )?;
    Ok(())
}

fn sql(tx: &Transaction<'_>, sql: &str, params: impl rusqlite::Params) -> rusqlite::Result<usize> {
    tx.prepare_cached(sql)?.execute(params)
}

fn is_git(path: &Path, dir: bool) -> bool {
    let name = path.file_name().unwrap_or_default();
    name == ".git" || (dir && name.to_string_lossy().ends_with(".git"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traversal_transition_covers_resume_listing_and_open_results() {
        for (listed, observed, expected) in [
            (None, None, TraversalAction::Complete),
            (Some(true), None, TraversalAction::FinishDirectory),
            (Some(false), None, TraversalAction::OpenDirectory),
            (
                Some(false),
                Some(ListingObservation::Entry),
                TraversalAction::ObserveEntry,
            ),
            (
                Some(false),
                Some(ListingObservation::ReadError),
                TraversalAction::RecordUnreadable,
            ),
            (
                Some(false),
                Some(ListingObservation::Exhausted),
                TraversalAction::FinishListing,
            ),
        ] {
            assert_eq!(transition(listed, observed), expected);
        }
    }

    #[test]
    fn coverage_does_not_follow_mounts_or_report_unrepresentable_names() {
        for (excluded, child_device, utf8, expected) in [
            (true, None, false, Coverage::Excluded),
            (false, Some(2), false, Coverage::Mount),
            (false, Some(1), true, Coverage::Include),
            (false, Some(1), false, Coverage::Lost),
            (false, None, true, Coverage::Lost),
        ] {
            assert_eq!(coverage(excluded, 1, child_device, utf8), expected);
        }
    }

    #[test]
    fn git_is_a_folder_a_file_or_a_bare_repository() {
        for (path, dir, expected) in [
            ("/a/.git", true, true),
            ("/a/.git", false, true),
            ("/a/bare.git", true, true),
            ("/a/notes.git", false, false),
            ("/a/.github", true, false),
        ] {
            assert_eq!(is_git(Path::new(path), dir), expected, "{path} {dir}");
        }
    }

    #[test]
    fn leaf_type_distinguishes_symlinks_from_files() {
        for (file, link, expected) in [
            (true, false, "file"),
            (false, true, "symlink"),
            (false, false, "other"),
        ] {
            assert_eq!(leaf_type(file, link), expected);
        }
    }
}

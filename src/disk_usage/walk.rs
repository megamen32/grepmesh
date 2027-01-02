//! Transactional progress for a single-filesystem walk.
use super::{DiskUsageConfig, Entry, Totals};
use anyhow::{bail, ensure, Context, Result};
use globset::GlobSet;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use std::fs::{self, File, Metadata};
use std::os::{fd::AsRawFd, unix::fs::MetadataExt};
use std::path::{Path, PathBuf};

const SCHEMA: &str = "
    CREATE TABLE scan (
        id INTEGER PRIMARY KEY CHECK(id=1), settings TEXT NOT NULL,
        started INTEGER NOT NULL, finished INTEGER,
        unreadable INTEGER NOT NULL DEFAULT 0, excluded INTEGER NOT NULL DEFAULT 0,
        other_filesystem INTEGER NOT NULL DEFAULT 0, seen INTEGER NOT NULL DEFAULT 1
    );
    CREATE TABLE node (
        id INTEGER PRIMARY KEY, parent INTEGER NOT NULL, name TEXT NOT NULL,
        kind TEXT NOT NULL, phase INTEGER NOT NULL, blocks INTEGER NOT NULL,
        changed INTEGER NOT NULL, files INTEGER NOT NULL
    );
    CREATE UNIQUE INDEX lookup ON node(parent, name);
    CREATE INDEX listing ON node(id) WHERE phase = 3;
    CREATE INDEX todo ON node(id DESC) WHERE phase != 2;
    CREATE TABLE hardlink (ino INTEGER PRIMARY KEY);
    CREATE TABLE repo (path TEXT PRIMARY KEY);
";

fn checkpoint(dir: &Path, root: &Path) -> PathBuf {
    use sha2::{Digest, Sha256};
    let name = format!("{:x}", Sha256::digest(root.as_os_str().as_encoded_bytes()));
    dir.join(format!("{name}.walk-v1.in-progress"))
}

pub fn pending(dir: &Path, root: &Path) -> bool {
    checkpoint(dir, root).exists()
}

fn join(folder: &str, name: &str) -> String {
    format!("{}/{name}", folder.trim_end_matches('/'))
}

fn child_id(db: &Connection, parent: i64, name: &str) -> Result<Option<i64>> {
    Ok(db
        .query_row(
            "SELECT id FROM node WHERE parent=? AND name=?",
            params![parent, name],
            |r| r.get(0),
        )
        .optional()?)
}

fn full_path(db: &Connection, root: &str, mut id: i64) -> Result<String> {
    let mut names = Vec::new();
    let mut stmt = db.prepare_cached("SELECT parent,name FROM node WHERE id=?")?;
    while id != 1 {
        let (parent, name) = stmt.query_row([id], |r| Ok((r.get(0)?, r.get::<_, String>(1)?)))?;
        names.push(name);
        id = parent;
    }
    if names.is_empty() {
        return Ok(root.into());
    }
    names.reverse();
    Ok(join(root, &names.join("/")))
}

/// One writer across all roots in this snapshot directory. The kernel releases
/// the advisory lock on exit (including SIGKILL); never unlink the lock file.
pub fn lock(dir: &Path) -> Result<File> {
    fs::create_dir_all(dir)?;
    let handle = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(".scan-lock"))?;
    // SAFETY: the live File owns the descriptor for the whole call.
    if unsafe { libc::flock(handle.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(std::io::Error::last_os_error()).context("cannot lock disk usage scanner");
    }
    Ok(handle)
}

pub struct Completed {
    db: Connection,
    staging: PathBuf,
    root: String,
    pub started: i64,
}

impl Completed {
    /// Materialize the entries for the existing snapshot publisher.
    pub fn entries(&self, min_kib: u64) -> Result<(Vec<Entry>, Totals)> {
        let mut stmt = self
            .db
            .prepare("SELECT id,blocks,changed,kind,files FROM node WHERE id=1 OR blocks>=?")?;
        let rows = stmt.query_map(
            [min_kib.saturating_mul(2).min(i64::MAX as u64) as i64],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get::<_, u64>(1)?,
                    r.get(2)?,
                    r.get::<_, String>(3)?,
                    r.get(4)?,
                ))
            },
        )?;
        let mut entries = Vec::new();
        for row in rows {
            let (id, blocks, changed, kind, files) = row?;
            entries.push(Entry {
                path: full_path(&self.db, &self.root, id)?,
                kib: blocks / 2,
                changed,
                dir: kind == "directory",
                allocated_bytes: Some(blocks.saturating_mul(512)),
                files: Some(files),
                filesystem_kind: Some(kind),
            });
        }
        let mut totals: Totals = self.db.query_row(
            "SELECT seen,unreadable,excluded,other_filesystem FROM scan",
            [],
            |r| {
                Ok(Totals {
                    seen: r.get(0)?,
                    unreadable: r.get(1)?,
                    git: Vec::new(),
                    coverage: Some(super::ScanCoverage {
                        excluded: r.get(2)?,
                        other_filesystems: r.get(3)?,
                    }),
                })
            },
        )?;
        let mut repos = self.db.prepare("SELECT path FROM repo ORDER BY path")?;
        totals.git = repos
            .query_map([], |r| r.get::<_, String>(0))?
            .map(|r| r.map(PathBuf::from))
            .collect::<rusqlite::Result<_>>()?;
        Ok((entries, totals))
    }

    pub fn finish_at(&self, finished: i64) -> Result<i64> {
        self.db.execute(
            "UPDATE scan SET finished=? WHERE id=1 AND finished IS NULL",
            [finished],
        )?;
        Ok(self
            .db
            .query_row("SELECT finished FROM scan", [], |row| row.get(0))?)
    }

    /// Only discard the checkpoint after the snapshot pointer is published.
    pub fn clear(self) -> Result<()> {
        self.db.close().map_err(|(_, error)| error)?;
        fs::remove_file(self.staging)?;
        Ok(())
    }
}

pub fn build(
    config: &DiskUsageConfig,
    root: &Path,
    exclude: &GlobSet,
    now: i64,
    batch: usize,
    turn: &mut dyn FnMut() -> bool,
) -> Result<Completed> {
    let root_name = root.to_str().context("disk usage root must be UTF-8")?;
    ensure!(root.is_absolute(), "disk usage root must be absolute");
    let canonical = fs::canonicalize(root)?;
    let meta = fs::symlink_metadata(root)?;
    ensure!(
        meta.is_dir(),
        "disk usage root must be a directory, not a symlink"
    );
    if config.mount_roots.iter().any(|mount| mount == root) {
        let parent = canonical.parent().context("mount root has no parent")?;
        let parent_device = fs::metadata(parent)?.dev();
        ensure!(
            meta.dev() != parent_device,
            "{} is not mounted; retaining previous inventory",
            root.display()
        );
    }
    let storage = fs::canonicalize(&config.snapshot_dir)?;
    ensure!(
        !canonical.starts_with(&storage),
        "cannot inventory the snapshot directory"
    );
    let staging = checkpoint(&config.snapshot_dir, root);
    let inputs = serde_json::to_string(&(
        &canonical,
        meta.dev(),
        meta.ino(),
        &storage,
        &config.exclude_globs,
        &config.roots,
    ))?;
    let mut db = open_staging(&staging, config.snapshot_max_mib)?;
    let previous = db
        .query_row("SELECT settings FROM scan", [], |r| r.get::<_, String>(0))
        .optional()?;
    match reconcile(previous.as_deref(), &inputs) {
        Resume::Keep => {}
        Resume::New => initialize(&mut db, &inputs, &meta, now)?,
        Resume::Reset => {
            drop(db);
            // SQLite has opened and recovered any hot journal before this point.
            fs::remove_file(&staging)?;
            db = open_staging(&staging, config.snapshot_max_mib)?;
            initialize(&mut db, &inputs, &meta, now)?;
        }
    }
    let started = db.query_row("SELECT started FROM scan", [], |r| r.get(0))?;
    let scanner = Scanner {
        device: meta.dev(),
        root: root_name,
        canonical: canonical.to_str().context("canonical root must be UTF-8")?,
        storage: &storage,
        roots: &config.roots,
        exclude,
    };
    loop {
        ensure!(
            turn(),
            "stopped: the host is busy; scan checkpoint retained"
        );
        let mut tx = db.unchecked_transaction()?;
        let mut more = true;
        for _ in 0..batch.max(1) {
            match next_step(&tx)? {
                Step::Done => {
                    more = false;
                    break;
                }
                Step::Expand(id) => tx = scanner.expand(&db, tx, id, turn)?,
                Step::Finish(id) => finish(&tx, id)?,
            }
        }
        tx.commit()?;
        if !more {
            break;
        }
    }
    Ok(Completed {
        db,
        staging,
        root: root_name.into(),
        started,
    })
}

#[derive(Debug, PartialEq, Eq)]
enum Resume {
    New,
    Keep,
    Reset,
}

fn reconcile(previous: Option<&str>, inputs: &str) -> Resume {
    match previous {
        None => Resume::New,
        Some(saved) if saved == inputs => Resume::Keep,
        Some(_) => Resume::Reset,
    }
}

fn open_staging(path: &Path, max_mib: u32) -> Result<Connection> {
    let mut db = Connection::open(path)?;
    db.execute_batch(
        "PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA cache_size=-8192;",
    )?;
    let page_size: u64 = db.pragma_query_value(None, "page_size", |r| r.get(0))?;
    let page_limit = u64::from(max_mib.clamp(1, 8192)) * (1 << 20) / page_size;
    db.pragma_update(None, "max_page_count", page_limit)?;
    let actual: u64 = db.pragma_query_value(None, "max_page_count", |r| r.get(0))?;
    ensure!(
        actual <= page_limit,
        "staging disk usage snapshot already exceeds its configured cap"
    );
    let tx = db.transaction()?;
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='scan' AND type='table')",
        [],
        |r| r.get(0),
    )?;
    if !exists {
        tx.execute_batch(SCHEMA)?;
    }
    tx.commit()?;
    Ok(db)
}

fn initialize(db: &mut Connection, inputs: &str, meta: &Metadata, now: i64) -> Result<()> {
    let tx = db.transaction()?;
    tx.execute(
        "INSERT INTO scan(id,settings,started) VALUES(1,?,?)",
        params![inputs, now],
    )?;
    tx.execute(
        "INSERT INTO node VALUES(1,0,'','directory',0,?,?,0)",
        params![meta.blocks(), meta.mtime()],
    )?;
    tx.commit()?;
    Ok(())
}

struct Scanner<'a> {
    device: u64,
    root: &'a str,
    canonical: &'a str,
    storage: &'a Path,
    roots: &'a [PathBuf],
    exclude: &'a GlobSet,
}

#[derive(Default)]
struct Coverage {
    seen: i64,
    unreadable: i64,
    excluded: i64,
    other: i64,
}

#[derive(Debug, PartialEq, Eq)]
enum Step {
    Done,
    Expand(i64),
    Finish(i64),
}

fn choose(active: Option<i64>, next: Option<(i64, i64)>) -> Result<Step> {
    match (active, next) {
        (Some(id), _) | (None, Some((id, 0))) => Ok(Step::Expand(id)),
        (None, Some((id, 1))) => Ok(Step::Finish(id)),
        (None, None) => Ok(Step::Done),
        _ => bail!("invalid phase in disk usage checkpoint"),
    }
}

fn next_step(tx: &Transaction<'_>) -> Result<Step> {
    let active = tx
        .prepare_cached("SELECT id FROM node WHERE phase=3 LIMIT 1")?
        .query_row([], |r| r.get(0))
        .optional()?;
    let next = tx
        .prepare_cached("SELECT id,phase FROM node WHERE phase!=2 ORDER BY id DESC LIMIT 1")?
        .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    choose(active, next)
}

fn finish(tx: &Transaction<'_>, id: i64) -> Result<()> {
    tx.prepare_cached(
        "UPDATE node SET phase=2,
             blocks=blocks+(SELECT coalesce(sum(blocks),0) FROM node WHERE parent=?1),
             changed=max(changed,coalesce((SELECT max(changed) FROM node WHERE parent=?1),changed)),
             files=(SELECT coalesce(sum(files),0) FROM node WHERE parent=?1)
         WHERE id=?1",
    )?
    .execute([id])?;
    Ok(())
}

impl Scanner<'_> {
    fn expand<'db>(
        &self,
        db: &'db Connection,
        mut tx: Transaction<'db>,
        id: i64,
        turn: &mut dyn FnMut() -> bool,
    ) -> Result<Transaction<'db>> {
        // If a flat directory needs many commits, resume its listing before
        // visiting its queued descendants. A restarted read_dir replays names,
        // but files already committed are not stat'ed or charged again.
        tx.prepare_cached("UPDATE node SET phase=3 WHERE id=?")?
            .execute([id])?;
        let visible = full_path(&tx, self.root, id)?;
        let canonical = full_path(&tx, self.canonical, id)?;
        let canonical = Path::new(&canonical);
        // Reject queued directories that have since been replaced by a symlink
        // (including a symlink in an ancestor) or moved to another device.
        let safe = fs::canonicalize(canonical).is_ok_and(|path| path == canonical)
            && fs::symlink_metadata(canonical).is_ok_and(|m| m.is_dir() && m.dev() == self.device);
        let mut coverage = Coverage::default();
        match safe.then(|| fs::read_dir(canonical)).transpose() {
            Ok(Some(entries)) => {
                for (i, entry) in entries.enumerate() {
                    if i != 0 && i % 5000 == 0 {
                        tx.execute("UPDATE scan SET seen=seen+?", [coverage.seen])?;
                        coverage.seen = 0;
                        tx.commit()?;
                        ensure!(
                            turn(),
                            "stopped: the host is busy; scan checkpoint retained"
                        );
                        tx = db.unchecked_transaction()?;
                    }
                    match entry {
                        Ok(entry) => self.observe(&tx, id, &visible, &entry, &mut coverage)?,
                        Err(_) => coverage.unreadable += 1,
                    }
                }
            }
            _ => coverage.unreadable += 1,
        }
        tx.prepare_cached("UPDATE node SET phase=1 WHERE id=?")?
            .execute([id])?;
        tx.prepare_cached(
            "UPDATE scan SET seen=seen+?, unreadable=unreadable+?, excluded=excluded+?, other_filesystem=other_filesystem+?",
        )?.execute(params![coverage.seen, coverage.unreadable, coverage.excluded, coverage.other])?;
        Ok(tx)
    }

    fn observe(
        &self,
        tx: &Transaction<'_>,
        parent: i64,
        folder: &str,
        entry: &fs::DirEntry,
        coverage: &mut Coverage,
    ) -> Result<()> {
        let basename = entry.file_name();
        let Some(name) = basename.to_str() else {
            coverage.unreadable += 1;
            return Ok(());
        };
        if child_id(tx, parent, name)?.is_some() {
            return Ok(());
        }
        let visible = join(folder, name);
        let path = Path::new(&visible);
        if self.exclude.is_match(path) || entry.path() == self.storage {
            coverage.excluded += 1;
            return Ok(());
        }
        let Ok(meta) = fs::symlink_metadata(entry.path()) else {
            coverage.unreadable += 1;
            return Ok(());
        };
        if meta.dev() != self.device
            || self
                .roots
                .iter()
                .any(|root| root.as_path() != Path::new(self.root) && root.as_path() == path)
        {
            coverage.other += 1;
            return Ok(());
        }
        let kind = kind(&meta);
        let blocks = if meta.is_dir()
            || meta.nlink() <= 1
            || tx
                .prepare_cached("INSERT OR IGNORE INTO hardlink VALUES(?)")?
                .execute([meta.ino() as i64])?
                == 1
        {
            meta.blocks()
        } else {
            0
        };
        tx.prepare_cached(
            "INSERT INTO node(parent,name,kind,phase,blocks,changed,files) VALUES(?,?,?,?,?,?,?)",
        )?
        .execute(params![
            parent,
            name,
            kind,
            if meta.is_dir() { 0 } else { 2 },
            blocks,
            meta.mtime(),
            meta.is_file() as i64
        ])?;
        if name == ".git" || (meta.is_dir() && name.ends_with(".git")) {
            tx.prepare_cached("INSERT INTO repo VALUES(?)")?
                .execute([visible])?;
        }
        coverage.seen += 1;
        Ok(())
    }
}

fn kind(meta: &Metadata) -> &'static str {
    if meta.is_dir() {
        "directory"
    } else if meta.is_file() {
        "file"
    } else if meta.file_type().is_symlink() {
        "symlink"
    } else {
        "other"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cut_listing_finishes_before_queued_descendants() {
        for (active, pending, expected) in [
            (Some(1), Some((2, 0)), Step::Expand(1)),
            (None, Some((2, 0)), Step::Expand(2)),
            (None, Some((2, 1)), Step::Finish(2)),
            (None, None, Step::Done),
        ] {
            assert_eq!(choose(active, pending).unwrap(), expected);
        }
        assert!(choose(None, Some((1, 3))).is_err());
    }

    #[test]
    fn only_a_matching_checkpoint_is_reused() {
        for (old, new, expected) in [
            (None, "a", Resume::New),
            (Some("a"), "a", Resume::Keep),
            (Some("a"), "b", Resume::Reset),
        ] {
            assert_eq!(reconcile(old, new), expected);
        }
    }
}

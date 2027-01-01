//! Durable depth-first walk. Each transaction advances the directory frontier and
//! its accounting together. Readers only see the last atomically published file.
use super::{
    catalog::{self, Missing, Scan},
    classify,
    snapshot::Candidate,
    DiskUsageConfig, Entry,
};
use anyhow::{ensure, Context, Result};
use globset::GlobSet;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction};
use std::{
    fs::{self, File, Metadata, OpenOptions},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
};

const SCHEMA: &str = "
    CREATE TABLE scan (
        signature TEXT NOT NULL,
        generation TEXT NOT NULL DEFAULT (lower(hex(randomblob(16)))),
        started INTEGER NOT NULL,
        seen INTEGER NOT NULL DEFAULT 1,
        excluded INTEGER NOT NULL DEFAULT 0,
        other_filesystems INTEGER NOT NULL DEFAULT 0,
        unreadable INTEGER NOT NULL DEFAULT 0,
        non_utf8 INTEGER NOT NULL DEFAULT 0,
        small_files INTEGER NOT NULL DEFAULT 0,
        published TEXT,
        candidates TEXT
    );
    CREATE TABLE nodes (
        id INTEGER PRIMARY KEY,
        parent INTEGER NOT NULL,
        path TEXT NOT NULL UNIQUE,
        entry_type TEXT NOT NULL,
        bytes INTEGER NOT NULL,
        files INTEGER NOT NULL,
        changed INTEGER NOT NULL,
        hint INTEGER NOT NULL
    );
    CREATE INDEX children ON nodes(parent, bytes DESC, path DESC, files, changed, entry_type);
    CREATE TABLE pending (id INTEGER PRIMARY KEY, ino INTEGER NOT NULL, listed INTEGER NOT NULL DEFAULT 0);
    CREATE TABLE inodes (ino INTEGER PRIMARY KEY);
    CREATE TABLE git (path TEXT PRIMARY KEY NOT NULL);
";

// Stop and checkpoint between small batches and recheck PSI while listing wide directories.
const BATCH_STEPS: usize = 64;
const BATCH_ENTRIES: usize = 4096;

// The Mac roots are intentionally narrow. Keep both active and replacement databases
// bounded; a full staging database fails closed and cannot replace the last answer.
#[cfg(target_os = "macos")]
const CATALOG_PAGES: u32 = 131_072; // 512 MiB at 4096 B/page
#[cfg(not(target_os = "macos"))]
const CATALOG_PAGES: u32 = 524_288; // 2 GiB at 4096 B/page

/// Nonblocking per snapshot directory; held for the life of the invocation.
/// A killed process releases the advisory lock without deleting any staging data.
pub(super) fn lock(dir: &Path) -> Result<File> {
    fs::create_dir_all(dir)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(dir.join(".scan-lock"))?;
    // The descriptor is owned by the returned File.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(std::io::Error::last_os_error()).context("disk-usage scanner lock");
    }
    Ok(file)
}

pub(super) struct Walker<'a> {
    db: Connection,
    stage: PathBuf,
    destination: PathBuf,
    root: Root,
    rules: Rules<'a>,
}

struct Root {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl Root {
    fn verify(&self) -> Result<()> {
        let current = fs::symlink_metadata(&self.path)?;
        ensure!(
            current.is_dir() && current.dev() == self.device && current.ino() == self.inode,
            "scan root moved or unmounted; last publication kept"
        );
        Ok(())
    }
}

struct Rules<'a> {
    device: u64,
    config: &'a DiskUsageConfig,
    excluded: &'a GlobSet,
}

impl<'a> Walker<'a> {
    pub fn open(
        config: &'a DiskUsageConfig,
        root: &str,
        excluded: &'a GlobSet,
        started: i64,
    ) -> Result<Self> {
        let path = Path::new(root);
        ensure!(path.is_absolute(), "disk-usage root must be absolute");
        ensure!(!excluded.is_match(path), "disk-usage root is excluded");
        ensure!(
            !path.starts_with(&config.snapshot_dir),
            "disk-usage root cannot be inside the snapshot directory"
        );
        let meta = fs::symlink_metadata(path).with_context(|| root.to_owned())?;
        ensure!(
            meta.is_dir(),
            "disk-usage root must be a directory, not a symlink"
        );
        let signature = serde_json::to_string(&(
            root,
            meta.dev(),
            meta.ino(),
            config.min_kib,
            &config.exclude_globs,
        ))?;
        let destination = catalog::path_for(&config.snapshot_dir, root);
        let stage = destination.with_extension("staging");
        if stage.try_exists()? {
            let previous = open_stage(&stage)?;
            let previous_signature: String =
                previous.query_row("SELECT signature FROM scan", [], |row| row.get(0))?;
            if previous_signature != signature {
                // With the lock held, close SQLite to recover/remove any journal before unlinking.
                drop(previous);
                fs::remove_file(&stage)?;
            }
        }
        if !stage.try_exists()? {
            // An interruption during initialization must not leave an empty checkpoint.
            let temp = tempfile::NamedTempFile::new_in(&config.snapshot_dir)?;
            let mut db = open_stage(temp.path())?;
            let tx = db.transaction()?;
            tx.execute_batch(SCHEMA)?;
            tx.execute(
                "INSERT INTO scan(signature, started) VALUES (?1,?2)",
                params![signature, started],
            )?;
            let id = insert(&tx, 0, root, &meta, allocated(&meta, true))?;
            tx.execute(
                "INSERT INTO pending(id,ino) VALUES (?1,?2)",
                params![id, meta.ino() as i64],
            )?;
            tx.commit()?;
            drop(db);
            temp.persist(&stage)?;
        }
        Ok(Self {
            db: open_stage(&stage)?,
            stage,
            destination,
            root: Root {
                path: path.into(),
                device: meta.dev(),
                inode: meta.ino(),
            },
            rules: Rules {
                device: meta.dev(),
                config,
                excluded,
            },
        })
    }

    /// True when there is no more filesystem work. The currently open transaction
    /// rolls back on cancellation, so totals and hard-link claims cannot be duplicated.
    pub fn advance(&mut self, turn: &mut impl FnMut() -> bool) -> Result<bool> {
        ensure!(turn(), "stopped: disk pressure; checkpoint kept");
        self.root.verify()?;
        let tx = self.db.transaction()?;
        let mut delta = Delta::default();
        for _ in 0..BATCH_STEPS {
            let Some((id, parent, path, ino, listed)) = tx
                .query_row(
                    "SELECT p.id,n.parent,n.path,p.ino,p.listed FROM pending p
                     JOIN nodes n ON n.id=p.id ORDER BY p.id DESC LIMIT 1",
                    [],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, i64>(3)?,
                            row.get::<_, bool>(4)?,
                        ))
                    },
                )
                .optional()?
            else {
                self.root.verify()?;
                delta.save(&tx)?;
                tx.commit()?;
                return Ok(true);
            };
            if listed {
                // IDs in pending implement a stack: a directory's descendants
                // have all finished before it is selected for this second pass.
                tx.execute(
                    "UPDATE nodes AS p SET
                        bytes = p.bytes + c.bytes, files = p.files + c.files,
                        changed = max(p.changed,c.changed)
                     FROM nodes c WHERE c.id=?1 AND p.id=?2",
                    params![id, parent],
                )?;
                tx.execute("DELETE FROM pending WHERE id=?1", [id])?;
            } else {
                self.rules
                    .list(&tx, id, Path::new(&path), ino, &mut delta, turn)?;
                tx.execute("UPDATE pending SET listed=1 WHERE id=?1", [id])?;
            }
            if delta.visited >= BATCH_ENTRIES {
                break;
            }
        }
        self.root.verify()?;
        delta.save(&tx)?;
        tx.commit()?;
        Ok(false)
    }

    pub fn candidate_inputs(&self) -> Result<(Vec<Entry>, Vec<PathBuf>)> {
        let mut source = self.db.prepare(
            "SELECT path,bytes,changed,entry_type FROM nodes WHERE hint AND bytes/1024>=?1",
        )?;
        let entries = source
            .query_map([self.rules.config.min_kib], |r| {
                Ok(Entry {
                    path: r.get(0)?,
                    kib: r.get::<_, u64>(1)? / 1024,
                    changed: r.get(2)?,
                    dir: r.get::<_, String>(3)? == "directory",
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        let mut source = self.db.prepare("SELECT path FROM git ORDER BY path")?;
        let git = source
            .query_map([], |r| r.get::<_, String>(0).map(PathBuf::from))?
            .collect::<rusqlite::Result<_>>()?;
        Ok((entries, git))
    }

    pub fn directory(&self, path: &str) -> Result<Option<Entry>> {
        Ok(catalog::node(&self.db, path)?
            .filter(|item| item.entry_type == "directory")
            .map(|item| item.entry())
            .filter(|item| item.kib >= self.rules.config.min_kib))
    }

    pub fn publish(mut self, finished: i64, candidates: &[Candidate]) -> Result<Scan> {
        self.root.verify()?;
        let scan = self.db.query_row(
            "SELECT generation,started,seen,excluded,other_filesystems,unreadable,non_utf8,small_files FROM scan",
            [],
            |r| Ok(Scan {
                generation: r.get(0)?,
                started: r.get(1)?,
                finished,
                seen: r.get(2)?,
                min_kib: self.rules.config.min_kib,
                missing: Missing {
                    excluded: r.get(3)?,
                    other_filesystems: r.get(4)?,
                    unreadable: r.get(5)?,
                    non_utf8: r.get(6)?,
                    small_files: r.get(7)?,
                },
            }),
        )?;
        let tx = self.db.transaction()?;
        let remains: bool =
            tx.query_row("SELECT EXISTS(SELECT 1 FROM pending)", [], |r| r.get(0))?;
        ensure!(!remains, "cannot publish an incomplete disk snapshot");
        tx.execute(
            "UPDATE scan SET published=?1, candidates=?2",
            params![
                serde_json::to_string(&scan)?,
                serde_json::to_string(candidates)?
            ],
        )?;
        tx.commit()?;
        drop(self.db);
        fs::rename(&self.stage, &self.destination)?;
        #[cfg(target_os = "linux")]
        File::open(
            self.destination
                .parent()
                .context("missing snapshot directory")?,
        )?
        .sync_all()?;
        Ok(scan)
    }
}

impl Rules<'_> {
    fn list(
        &self,
        db: &Connection,
        id: i64,
        path: &Path,
        ino: i64,
        delta: &mut Delta,
        turn: &mut impl FnMut() -> bool,
    ) -> Result<()> {
        // A path replaced after it was discovered is not a new scan root.
        let current = fs::symlink_metadata(path);
        if !current.is_ok_and(|meta| {
            meta.is_dir() && meta.dev() == self.device && meta.ino() as i64 == ino
        }) {
            delta.missing.unreadable += 1;
            return Ok(());
        }
        let Ok(children) = fs::read_dir(path) else {
            delta.missing.unreadable += 1;
            return Ok(());
        };
        let mut bytes = 0;
        let mut files = 0;
        let mut changed = i64::MIN;
        for child in children {
            delta.visited += 1;
            if delta.visited.is_multiple_of(BATCH_ENTRIES) {
                ensure!(turn(), "stopped: disk pressure; checkpoint kept");
            }
            let Ok(child) = child else {
                delta.missing.unreadable += 1;
                continue;
            };
            let path = child.path();
            if path.starts_with(&self.config.snapshot_dir) || self.excluded.is_match(&path) {
                delta.missing.excluded += 1;
                continue;
            }
            let Some(name) = path.to_str() else {
                delta.missing.non_utf8 += 1;
                continue;
            };
            let Ok(meta) = child.metadata() else {
                delta.missing.unreadable += 1;
                continue;
            };
            if meta.dev() != self.device {
                delta.missing.other_filesystems += 1;
                continue;
            }
            delta.seen += 1;
            if is_git(&path, meta.is_dir()) {
                db.execute("INSERT INTO git VALUES (?1)", [name])?;
            }
            let counted = meta.is_dir()
                || meta.nlink() <= 1
                || db.execute(
                    "INSERT OR IGNORE INTO inodes VALUES (?1)",
                    [meta.ino() as i64],
                )? != 0;
            let size = allocated(&meta, counted);
            if meta.is_dir() {
                let child = insert(db, id, name, &meta, size)?;
                db.execute(
                    "INSERT INTO pending(id,ino) VALUES (?1,?2)",
                    params![child, meta.ino() as i64],
                )?;
            } else {
                bytes += size;
                files += u64::from(meta.is_file());
                changed = changed.max(meta.mtime());
                if keep_file(size, self.config.min_kib) {
                    insert(db, id, name, &meta, size)?;
                } else {
                    delta.missing.small_files += 1;
                }
            }
        }
        db.execute(
            "UPDATE nodes SET bytes=bytes+?1, files=files+?2, changed=max(changed,?3) WHERE id=?4",
            params![bytes, files, changed, id],
        )?;
        Ok(())
    }
}

fn open_stage(path: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    db.execute_batch(&format!(
        "PRAGMA page_size=4096; PRAGMA journal_mode=DELETE;
         PRAGMA synchronous=FULL; PRAGMA cache_size=-8192;
         PRAGMA max_page_count={CATALOG_PAGES};"
    ))?;
    Ok(db)
}

#[derive(Default)]
struct Delta {
    visited: usize,
    seen: u64,
    missing: Missing,
}

impl Delta {
    fn save(self, db: &Transaction<'_>) -> Result<()> {
        db.execute(
            "UPDATE scan SET seen=seen+?1, excluded=excluded+?2,
                unreadable=unreadable+?3, other_filesystems=other_filesystems+?4,
                non_utf8=non_utf8+?5, small_files=small_files+?6",
            params![
                self.seen,
                self.missing.excluded,
                self.missing.unreadable,
                self.missing.other_filesystems,
                self.missing.non_utf8,
                self.missing.small_files
            ],
        )?;
        Ok(())
    }
}

fn insert(db: &Connection, parent: i64, path: &str, meta: &Metadata, bytes: i64) -> Result<i64> {
    let f = meta.file_type();
    let entry_type = if f.is_dir() {
        "directory"
    } else if f.is_file() {
        "file"
    } else if f.is_symlink() {
        "symlink"
    } else {
        "other"
    };
    db.execute(
        "INSERT INTO nodes(parent,path,entry_type,bytes,files,changed,hint)
         VALUES (?1,?2,?3,?4,?5,?6,?7)",
        params![
            parent,
            path,
            entry_type,
            bytes,
            f.is_file(),
            meta.mtime(),
            classify::kind(path, f.is_dir()).is_some()
        ],
    )?;
    Ok(db.last_insert_rowid())
}

fn allocated(meta: &Metadata, counted: bool) -> i64 {
    bytes_from_blocks(meta.blocks(), counted)
}

fn bytes_from_blocks(blocks: u64, counted: bool) -> i64 {
    if counted {
        i64::try_from(blocks.saturating_mul(512)).unwrap_or(i64::MAX)
    } else {
        0
    }
}

fn keep_file(bytes: i64, min_kib: u64) -> bool {
    (bytes / 1024) as u64 >= min_kib
}

fn is_git(path: &Path, dir: bool) -> bool {
    let name = path.file_name().unwrap_or_default();
    name == ".git" || (dir && name.to_string_lossy().ends_with(".git"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn allocation_and_listing_use_disk_blocks_not_length() {
        for (blocks, counted, expected) in [(0, true, 0), (3, true, 1536), (19, false, 0)] {
            assert_eq!(bytes_from_blocks(blocks, counted), expected);
        }
        for (bytes, threshold, keep) in [(1023, 1, false), (1024, 1, true), (0, 0, true)] {
            assert_eq!(keep_file(bytes, threshold), keep);
        }
    }

    #[test]
    fn recognizes_bare_repository_names_only_on_directories() {
        for (label, dir, expected) in [
            (".git", false, true),
            ("project.git", true, true),
            ("project.git", false, false),
            ("git", true, false),
        ] {
            assert_eq!(is_git(Path::new(label), dir), expected);
        }
    }
}

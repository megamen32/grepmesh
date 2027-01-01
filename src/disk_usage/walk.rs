//! A one-filesystem post-order walk. The stack and its effects commit together.
use super::{index, Entry, Totals};
use anyhow::{ensure, Context, Result};
use globset::GlobSet;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, VecDeque},
    fs,
    os::unix::{
        fs::{MetadataExt, OpenOptionsExt},
        io::AsRawFd,
    },
    path::Path,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Identity {
    device: u64,
    inode: u64,
}

impl From<&fs::Metadata> for Identity {
    fn from(meta: &fs::Metadata) -> Self {
        Self {
            device: meta.dev(),
            inode: meta.ino(),
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Rollup {
    blocks: u64,
    changed: i64,
    files: u64,
}

impl Rollup {
    fn include(&mut self, other: Self) {
        self.blocks = self.blocks.saturating_add(other.blocks);
        self.changed = self.changed.max(other.changed);
        self.files = self.files.saturating_add(other.files);
    }
}

/// Directory listings are repeated after a restart. Count a conservative
/// lower bound on omitted entries, not the number of times we listed them.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct ListingGaps {
    non_utf8: u64,
    unreadable: u64,
}

impl ListingGaps {
    fn include(&mut self, observed: Self) -> Self {
        let added = Self {
            non_utf8: observed.non_utf8.saturating_sub(self.non_utf8),
            unreadable: observed.unreadable.saturating_sub(self.unreadable),
        };
        self.non_utf8 = self.non_utf8.max(observed.non_utf8);
        self.unreadable = self.unreadable.max(observed.unreadable);
        added
    }
}

#[derive(Serialize, Deserialize)]
struct Frame {
    path: String,
    id: Identity,
    after: Option<String>,
    sum: Rollup,
    #[serde(default)]
    listing_gaps: ListingGaps,
}

// Earlier staging snapshots lack per-frame coverage and cannot be resumed
// without potentially counting the same omitted entries twice.
const PROGRESS_VERSION: u32 = 1;

#[derive(Serialize, Deserialize)]
pub struct Progress {
    #[serde(default)]
    version: u32,
    pub started: i64,
    pub totals: Totals,
    root_id: Identity,
    settings: String,
    stack: Vec<Frame>,
}

impl Progress {
    pub fn check_root(&self, root: &Path) -> Result<()> {
        let meta = fs::symlink_metadata(root)?;
        ensure!(
            meta.is_dir() && Identity::from(&meta) == self.root_id,
            "{} changed during the scan; retaining the previous snapshot",
            root.display()
        );
        Ok(())
    }
}

struct Observation {
    id: Identity,
    dir: bool,
    regular: bool,
    blocks: u64,
    mtime: i64,
    links: u64,
}

impl From<&fs::Metadata> for Observation {
    fn from(meta: &fs::Metadata) -> Self {
        Self {
            id: meta.into(),
            dir: meta.is_dir(),
            regular: meta.is_file(),
            blocks: meta.blocks(),
            mtime: meta.mtime(),
            links: meta.nlink(),
        }
    }
}

impl Observation {
    fn rollup(&self, counted: bool) -> Rollup {
        Rollup {
            blocks: if counted { self.blocks } else { 0 },
            changed: self.mtime,
            files: u64::from(self.regular),
        }
    }
}

fn may_resume(progress: &Progress, id: Identity, settings: &str) -> bool {
    progress.version == PROGRESS_VERSION && progress.root_id == id && progress.settings == settings
}

fn next_names(mut names: Vec<String>, after: Option<&str>) -> VecDeque<String> {
    names.retain(|name| after.is_none_or(|after| name.as_str() > after));
    names.sort_unstable();
    names.into()
}

fn materialize(path: String, dir: bool, sum: &Rollup, min_kib: u64) -> Option<Entry> {
    let kib = sum.blocks / 2 + sum.blocks % 2;
    (dir || kib >= min_kib).then_some(Entry {
        path,
        kib,
        changed: sum.changed,
        dir,
        files: Some(sum.files),
    })
}

pub fn lock(path: &Path) -> Result<fs::File> {
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(path)?;
    // SAFETY: the File owns the live descriptor; dropping it releases the lock.
    let locked = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    ensure!(locked == 0, "another disk scan owns {}", path.display());
    Ok(file)
}

pub fn stage(path: &Path) -> Result<Connection> {
    fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(path)?;
    let db = Connection::open(path)?;
    db.execute_batch(
        "PRAGMA journal_mode=DELETE;
         CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS entries(
           path TEXT PRIMARY KEY, parent TEXT, kib INTEGER NOT NULL,
           changed INTEGER NOT NULL, dir INTEGER NOT NULL, files INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS children ON entries(parent,kib DESC,path);
         CREATE TABLE IF NOT EXISTS links(inode INTEGER PRIMARY KEY);
         CREATE TABLE IF NOT EXISTS git(path TEXT PRIMARY KEY);",
    )?;
    Ok(db)
}

pub fn put(db: &Connection, key: &str, value: &impl Serialize) -> Result<()> {
    db.execute(
        "INSERT OR REPLACE INTO meta VALUES (?1,?2)",
        params![key, serde_json::to_string(value)?],
    )?;
    Ok(())
}

pub fn measure(
    db: &mut Connection,
    root: &Path,
    exclude: &GlobSet,
    min_kib: u64,
    settings: String,
    started: i64,
    budget: (usize, &mut dyn FnMut() -> bool),
) -> Result<Progress> {
    let (batch, may_continue) = budget;
    let root_path = root.to_str().context("disk_usage root is not UTF-8")?;
    let meta = fs::symlink_metadata(root)?;
    ensure!(meta.is_dir(), "{} is not a directory", root.display());
    let root_id = (&meta).into();
    let mut progress = match index::get(db, "progress")? {
        Some(old) if may_resume(&old, root_id, &settings) => old,
        _ => {
            let tx = db.transaction()?;
            tx.execute_batch(
                "DELETE FROM entries; DELETE FROM links; DELETE FROM git; DELETE FROM meta;",
            )?;
            let progress = Progress {
                version: PROGRESS_VERSION,
                started,
                totals: Totals {
                    seen: 1,
                    ..Default::default()
                },
                root_id,
                settings,
                stack: vec![Frame {
                    path: root_path.to_owned(),
                    id: root_id,
                    after: None,
                    sum: Observation::from(&meta).rollup(true),
                    listing_gaps: ListingGaps::default(),
                }],
            };
            put(&tx, "progress", &progress)?;
            tx.commit()?;
            progress
        }
    };
    let mut lists = HashMap::new();
    while !progress.stack.is_empty() {
        ensure!(may_continue(), "stopped: the host is busy; progress saved");
        let tx = db.transaction()?;
        for _ in 0..batch {
            if progress.stack.is_empty() {
                break;
            }
            step(&tx, &mut progress, &mut lists, exclude, min_kib)?;
        }
        put(&tx, "progress", &progress)?;
        tx.commit()?;
    }
    let mut stmt = db.prepare("SELECT path FROM git")?;
    progress.totals.git = stmt
        .query_map([], |r| r.get::<_, String>(0).map(Into::into))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(progress)
}

fn step(
    db: &Connection,
    progress: &mut Progress,
    lists: &mut HashMap<String, VecDeque<String>>,
    exclude: &GlobSet,
    min_kib: u64,
) -> Result<()> {
    let frame = progress.stack.last_mut().expect("nonempty walk stack");
    let list = lists
        .entry(frame.path.clone())
        .or_insert_with(|| {
            let (names, observed) = children(frame);
            let added = frame.listing_gaps.include(observed);
            progress.totals.non_utf8 += added.non_utf8;
            progress.totals.unreadable += added.unreadable;
            names
        });
    let Some(name) = list.pop_front() else {
        let done = progress.stack.pop().expect("nonempty walk stack");
        lists.remove(&done.path);
        let parent = progress.stack.last_mut();
        record(db, parent.as_deref(), &done.path, true, &done.sum, min_kib)?;
        if let Some(parent) = parent {
            parent.sum.include(done.sum);
        }
        return Ok(());
    };

    let path = Path::new(&frame.path).join(&name);
    frame.after = Some(name);
    if exclude.is_match(&path) {
        progress.totals.excluded += 1;
        return Ok(());
    }
    let meta = match fs::symlink_metadata(&path) {
        Ok(meta) => Observation::from(&meta),
        Err(_) => {
            progress.totals.unreadable += 1;
            return Ok(());
        }
    };
    if meta.id.device != progress.root_id.device {
        progress.totals.other_filesystems += 1;
        return Ok(());
    }
    progress.totals.seen += 1;
    let path = path.to_str().expect("path composed from UTF-8");
    if is_git(path, meta.dir) {
        db.execute("INSERT OR IGNORE INTO git VALUES (?1)", [path])?;
    }
    if meta.dir {
        progress.stack.push(Frame {
            path: path.into(),
            id: meta.id,
            after: None,
            sum: meta.rollup(true),
            listing_gaps: ListingGaps::default(),
        });
    } else {
        // Keep one allocated-block charge per hard-linked inode across checkpoints.
        let inode = meta.id.inode as i64;
        let counted = if meta.links > 1 {
            db.execute("INSERT OR IGNORE INTO links VALUES (?1)", [inode])? != 0
        } else {
            !db.query_row(
                "SELECT EXISTS(SELECT 1 FROM links WHERE inode = ?1)",
                [inode],
                |r| r.get::<_, bool>(0),
            )?
        };
        let sum = meta.rollup(counted);
        record(db, Some(frame), path, false, &sum, min_kib)?;
        frame.sum.include(sum);
    }
    Ok(())
}

fn record(
    db: &Connection,
    parent: Option<&Frame>,
    path: &str,
    dir: bool,
    sum: &Rollup,
    min_kib: u64,
) -> Result<()> {
    if let Some(entry) = materialize(path.into(), dir, sum, min_kib) {
        db.prepare_cached("INSERT INTO entries VALUES (?1,?2,?3,?4,?5,?6)")?
            .execute(params![
                entry.path,
                parent.map(|f| f.path.as_str()),
                entry.kib,
                entry.changed,
                entry.dir,
                sum.files
            ])?;
    }
    Ok(())
}

fn children(frame: &Frame) -> (VecDeque<String>, ListingGaps) {
    let mut gaps = ListingGaps::default();
    let path = Path::new(&frame.path);
    let same_dir = fs::symlink_metadata(path)
        .is_ok_and(|meta| meta.is_dir() && Identity::from(&meta) == frame.id);
    let mut names = Vec::new();
    if same_dir {
        if let Ok(entries) = fs::read_dir(path) {
            for result in entries {
                match result.map(|entry| entry.file_name().into_string()) {
                    Ok(Ok(name)) => names.push(name),
                    Ok(Err(_)) => gaps.non_utf8 += 1,
                    Err(_) => gaps.unreadable += 1,
                }
            }
            return (next_names(names, frame.after.as_deref()), gaps);
        }
    }
    gaps.unreadable += 1;
    (names.into(), gaps)
}

fn is_git(path: &str, dir: bool) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    name == ".git" || (dir && name.ends_with(".git"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resumed_directory_counts_missing_names_only_once() {
        use std::{ffi::OsString, os::unix::ffi::OsStringExt};
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        fs::create_dir(&root).unwrap();
        for name in ["a", "b", "c"] {
            fs::write(root.join(name), name).unwrap();
        }
        fs::write(root.join(OsString::from_vec(vec![0xff])), "unreadable name").unwrap();
        let path = temp.path().join("checkpoint.sqlite");
        let exclude = globset::GlobSetBuilder::new().build().unwrap();
        for started in 100..103 {
            let mut db = stage(&path).unwrap();
            let mut turns = 0;
            assert!(measure(
                &mut db,
                &root,
                &exclude,
                0,
                "fixture".into(),
                started,
                (1, &mut || {
                    turns += 1;
                    turns == 1
                })
            )
            .is_err());
        }
        let mut db = stage(&path).unwrap();
        let progress = measure(
            &mut db,
            &root,
            &exclude,
            0,
            "fixture".into(),
            200,
            (1, &mut || true),
        )
        .unwrap();
        assert_eq!(progress.started, 100);
        assert_eq!(progress.totals.seen, 4);
        assert_eq!(
            progress.totals.non_utf8, 1,
            "one missing name, even after multiple resumed listings"
        );
    }

    #[test]
    fn legacy_checkpoint_restarts_instead_of_recounting_unknown_coverage() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        fs::create_dir(&root).unwrap();
        fs::write(root.join("a"), "file").unwrap();
        let path = temp.path().join("checkpoint.sqlite");
        let exclude = globset::GlobSetBuilder::new().build().unwrap();
        let mut db = stage(&path).unwrap();
        let mut turns = 0;
        assert!(measure(
            &mut db,
            &root,
            &exclude,
            0,
            "fixture".into(),
            100,
            (1, &mut || {
                turns += 1;
                turns == 1
            })
        )
        .is_err());
        let mut legacy: serde_json::Value = index::get(&db, "progress").unwrap().unwrap();
        legacy.as_object_mut().unwrap().remove("version");
        legacy["stack"][0]
            .as_object_mut()
            .unwrap()
            .remove("listing_gaps");
        legacy["totals"]["non_utf8"] = 4.into();
        put(&db, "progress", &legacy).unwrap();
        drop(db);

        let mut db = stage(&path).unwrap();
        let progress = measure(
            &mut db,
            &root,
            &exclude,
            0,
            "fixture".into(),
            200,
            (1, &mut || true),
        )
        .unwrap();
        assert_eq!(progress.started, 200);
        assert_eq!(progress.totals.seen, 2);
        assert_eq!(progress.totals.non_utf8, 0);
    }

    #[test]
    fn listing_gap_counts_do_not_repeat_or_erase_previous_missing_coverage() {
        let mut counted = ListingGaps::default();
        for (observed, added) in [
            ((1, 2), (1, 2)),
            ((1, 2), (0, 0)),
            ((0, 0), (0, 0)),
            ((3, 1), (2, 0)),
            ((2, 4), (0, 2)),
        ] {
            let added_now = counted.include(ListingGaps {
                non_utf8: observed.0,
                unreadable: observed.1,
            });
            assert_eq!((added_now.non_utf8, added_now.unreadable), added);
        }
        assert_eq!((counted.non_utf8, counted.unreadable), (3, 4));
    }

    #[test]
    fn cursor_is_exclusive_and_ordered() {
        for (after, expected) in [
            (None, vec!["a", "b", "c"]),
            (Some("a"), vec!["b", "c"]),
            (Some("z"), vec![]),
        ] {
            let names = ["c", "a", "b"].map(str::to_owned).to_vec();
            assert_eq!(next_names(names, after), expected);
        }
    }

    #[test]
    fn rolls_up_files_even_when_storage_is_shared_or_a_child_is_hidden() {
        let id = Identity {
            device: 1,
            inode: 2,
        };
        let mut sum = Rollup {
            blocks: 1,
            changed: 2,
            files: 0,
        };
        for (counted, changed) in [(true, 3), (false, 5)] {
            sum.include(
                Observation {
                    id,
                    dir: false,
                    regular: true,
                    blocks: 3,
                    mtime: changed,
                    links: 2,
                }
                .rollup(counted),
            );
        }
        assert_eq!(
            sum,
            Rollup {
                blocks: 4,
                changed: 5,
                files: 2
            }
        );
        assert!(materialize("/x".into(), false, &sum, 3).is_none());
        assert_eq!(
            materialize("/x".into(), true, &sum, 3).unwrap().files,
            Some(2)
        );
        let mut p = Progress {
            version: PROGRESS_VERSION,
            started: 0,
            totals: Totals::default(),
            root_id: id,
            settings: "match".into(),
            stack: vec![],
        };
        for (device, settings, expected) in [
            (1, "match", true),
            (2, "match", false),
            (1, "changed", false),
        ] {
            assert_eq!(
                may_resume(&p, Identity { device, ..id }, settings),
                expected
            );
        }
        p.version = 0;
        assert!(!may_resume(&p, id, "match"));
        for (path, dir, expected) in [
            ("/a/.git", false, true),
            ("/a/foo.git", true, true),
            ("/a/foo.git", false, false),
        ] {
            assert_eq!(is_git(path, dir), expected);
        }
    }
}

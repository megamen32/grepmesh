//! Files that changed and wait for the index: the only text the index cannot answer for.
//!
//! The watcher writes every change to a queue at once, but reading a changed file into the
//! index can take hours on a busy disk. A live search reads these files first.

use super::{compile_excludes, excluded, IndexManager};
use globset::GlobSet;
use rusqlite::params;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
};
use tokio::time::Instant;

const PAGE_ROWS: usize = 2_000;
/// A fresh checkout or build must not hide the few files a person has just edited.
const FILES_PER_PLACE: usize = 2_000;
/// `/home/user/projects/name`.
const PLACE_DEPTH: usize = 5;

/// Files already chosen, by place.
type Shares = HashMap<PathBuf, usize>;

/// How far one search has come in the queue. A repeated change gets a new, higher version.
pub(crate) struct Progress {
    before: i64,
    shares: Shares,
}

impl Default for Progress {
    fn default() -> Self {
        Self {
            before: i64::MAX,
            shares: Shares::new(),
        }
    }
}

/// Which changed files one search reads.
pub(crate) struct Wanted {
    roots: Vec<PathBuf>,
    excludes: GlobSet,
    includes: Option<GlobSet>,
    rejects: GlobSet,
}

impl Wanted {
    pub(crate) fn new(
        roots: &[&PathBuf],
        path_globs: &[String],
        exclude_globs: &[String],
    ) -> Result<Self, String> {
        let (negative, positive): (Vec<_>, Vec<_>) = path_globs
            .iter()
            .cloned()
            .partition(|glob| glob.starts_with('!'));
        let negative: Vec<_> = negative.iter().map(|glob| glob[1..].to_owned()).collect();
        Ok(Self {
            roots: roots.iter().map(|root| (*root).clone()).collect(),
            excludes: compile_excludes(exclude_globs)?,
            includes: (!positive.is_empty())
                .then(|| compile_excludes(&positive))
                .transpose()?,
            rejects: compile_excludes(&negative)?,
        })
    }

    fn root_of(&self, path: &Path) -> Option<&PathBuf> {
        self.roots.iter().find(|root| path.starts_with(root))
    }

    /// Whether a scan of the tree would enter this directory or come to this file.
    fn enters(&self, path: &Path) -> bool {
        self.root_of(path).is_some_and(|root| {
            path.ancestors()
                .take_while(|part| part != root)
                .all(|part| !excluded(part, root, &self.excludes))
        })
    }

    pub(crate) fn wants(&self, path: &Path) -> bool {
        let Some(root) = self.root_of(path) else {
            return false;
        };
        let relative = path.strip_prefix(root).unwrap_or(path);
        let matches = |globs: &GlobSet| {
            globs.is_match(relative)
                || globs.is_match(path)
                || relative
                    .file_name()
                    .is_some_and(|name| globs.is_match(name))
        };
        !is_database(path)
            && self.includes.as_ref().is_none_or(matches)
            && !matches(&self.rejects)
            && self.enters(path)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    File,
    Dir,
    Other,
}

#[derive(Debug, PartialEq, Eq)]
enum Step {
    Read,
    Enter,
    Pass,
}

impl Wanted {
    /// Like the scan of the tree, this does not follow links.
    fn step(&self, path: &Path, kind: Kind) -> Step {
        match kind {
            Kind::File if self.wants(path) => Step::Read,
            Kind::Dir if self.enters(path) => Step::Enter,
            _ => Step::Pass,
        }
    }
}

fn kind_of(found: std::io::Result<std::fs::FileType>) -> Kind {
    match found {
        Ok(kind) if kind.is_file() => Kind::File,
        Ok(kind) if kind.is_dir() => Kind::Dir,
        _ => Kind::Other,
    }
}

/// Reads a directory that appeared as a whole, the upper levels first. One step for each
/// entry, so that the caller can stop at any of them; `Some` is a file to read.
fn walk<'a>(top: PathBuf, wanted: &'a Wanted) -> impl Iterator<Item = Option<String>> + 'a {
    let mut waiting = VecDeque::from([top]);
    let mut open: Option<std::fs::ReadDir> = None;
    std::iter::from_fn(move || {
        let Some(entry) = open.as_mut().and_then(Iterator::next) else {
            open = std::fs::read_dir(waiting.pop_front()?).ok();
            return Some(None);
        };
        let Ok(entry) = entry else {
            return Some(None);
        };
        let path = entry.path();
        match wanted.step(&path, kind_of(entry.file_type())) {
            Step::Read => Some(path.into_os_string().into_string().ok()),
            Step::Enter => {
                waiting.push_back(path);
                Some(None)
            }
            Step::Pass => Some(None),
        }
    })
}

/// What the queue row stands for: one file, or all files of a new directory.
fn files_of(path: String, whole: bool, wanted: &Wanted, deadline: Instant) -> Vec<String> {
    let place = Path::new(&path);
    let kind = kind_of(std::fs::symlink_metadata(place).map(|found| found.file_type()));
    match wanted.step(place, kind) {
        Step::Read => vec![path],
        Step::Enter if whole => walk(place.to_path_buf(), wanted)
            .take_while(|_| Instant::now() < deadline)
            .flatten()
            .take(FILES_PER_PLACE)
            .collect(),
        _ => Vec::new(),
    }
}

/// Give every place its share of the files.
fn share(files: Vec<String>, shares: Shares) -> (Vec<String>, Shares) {
    files
        .into_iter()
        .fold((Vec::new(), shares), |(mut chosen, mut shares), file| {
            let place = Path::new(&file).components().take(PLACE_DEPTH).collect();
            let taken = shares.entry(place).or_default();
            if *taken < FILES_PER_PLACE {
                *taken += 1;
                chosen.push(file);
            }
            (chosen, shares)
        })
}

fn is_database(path: &Path) -> bool {
    path.to_str().is_some_and(|path| {
        [".db", ".sqlite", ".sqlite3", "-wal", "-shm"]
            .iter()
            .any(|end| path.ends_with(end))
    })
}

impl IndexManager {
    /// One page of changed files, newest first, and the progress for the next page.
    pub(crate) fn recent_changes(
        &self,
        wanted: &Wanted,
        progress: Progress,
        deadline: Instant,
    ) -> Result<(Vec<String>, Option<Progress>), String> {
        let Some(persistent) = self.persistent.as_ref() else {
            return Ok((Vec::new(), None));
        };
        let connection = persistent.read_connection(deadline.into_std())?;
        // The watcher makes the queue when it starts.
        let queue: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='grepmesh_events')",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())?;
        if !queue {
            return Ok((Vec::new(), None));
        }
        let rows = connection
            .prepare_cached(
                "SELECT path,subtree,version FROM grepmesh_events
                 WHERE version<?1 ORDER BY version DESC LIMIT ?2",
            )
            .and_then(|mut statement| {
                statement
                    .query_map(params![progress.before, PAGE_ROWS as i64], |row| {
                        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                    })?
                    .collect::<Result<Vec<(String, bool, i64)>, _>>()
            })
            .map_err(|error| error.to_string())?;
        let before = (rows.len() == PAGE_ROWS).then(|| rows[PAGE_ROWS - 1].2);
        let mut seen = HashSet::new();
        let files = rows
            .into_iter()
            .take_while(|_| Instant::now() < deadline)
            .flat_map(|(path, whole, _)| files_of(path, whole, wanted, deadline))
            .filter(|file| seen.insert(file.clone()))
            .collect();
        let (files, shares) = share(files, progress.shares);
        Ok((files, before.map(|before| Progress { before, shares })))
    }

    #[cfg(test)]
    pub(crate) fn queue_change(&self, path: &Path, whole: bool) {
        let connection = self.persistent.as_ref().unwrap().connection().unwrap();
        super::event_queue::init(&connection).unwrap();
        connection
            .execute(
                "INSERT INTO grepmesh_events(path,count,subtree,renamed,priority,created,attempts,due)
                 VALUES(?1,1,?2,0,0,0,0,0)
                 ON CONFLICT(path) DO UPDATE SET version=excluded.version",
                params![path.to_str().unwrap(), whole],
            )
            .unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_checkout_leaves_room_for_other_changes() {
        let checkout = (0..FILES_PER_PLACE + 5).map(|n| format!("/home/me/work/new/src/{n}.rs"));
        let note = "/home/me/notes/today/a.md".to_owned();
        let (chosen, shares) = share(checkout.chain([note.clone()]).collect(), Shares::new());
        assert_eq!(chosen.len(), FILES_PER_PLACE + 1);
        assert_eq!(chosen.last(), Some(&note));
        let next = vec!["/home/me/work/new/src/z.rs".to_owned(), note.clone()];
        assert_eq!(share(next, shares).0, [note]);
    }

    #[test]
    fn filters_of_the_scan_hold_for_changed_files() {
        let home = PathBuf::from("/home/me");
        let wants = |paths: &[&str], excludes: &[&str], file: &str| {
            let own = |globs: &[&str]| {
                globs
                    .iter()
                    .map(|glob| glob.to_string())
                    .collect::<Vec<_>>()
            };
            Wanted::new(&[&home], &own(paths), &own(excludes))
                .unwrap()
                .wants(Path::new(file))
        };
        assert!(wants(&[], &["**/target/**"], "/home/me/a/b.txt"));
        assert!(!wants(&[], &["**/target/**"], "/home/me/a/target/x/b.txt"));
        assert!(!wants(&[], &["**/private"], "/home/me/a/private/b.txt"));
        assert!(!wants(&[], &[], "/home/me/a/state.sqlite3-wal"));
        assert!(!wants(&[], &[], "/home/you/b.txt"));
        let globs = ["*.md", "!**/old/**"];
        assert!(wants(&globs, &[], "/home/me/a/b/c.md"));
        assert!(!wants(&globs, &[], "/home/me/a/b/c.txt"));
        assert!(!wants(&globs, &[], "/home/me/a/old/c.md"));
    }

    #[test]
    fn a_walk_enters_reads_and_passes() {
        let home = PathBuf::from("/home/me");
        let wanted = Wanted::new(&[&home], &["*.md".into()], &["**/target/**".into()]).unwrap();
        let step = |path: &str, kind| wanted.step(Path::new(path), kind);
        assert_eq!(step("/home/me/a/b.md", Kind::File), Step::Read);
        assert_eq!(step("/home/me/a/b.txt", Kind::File), Step::Pass);
        assert_eq!(step("/home/me/a", Kind::Dir), Step::Enter);
        assert_eq!(step("/home/me/a/target", Kind::Dir), Step::Pass);
        assert_eq!(step("/home/me/a/b.md", Kind::Other), Step::Pass);
    }

    #[test]
    fn a_file_changed_again_comes_first_and_missing_files_take_no_share() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        let index = IndexManager::cached_test_index(&root, root.join("index.sqlite3"), &[]);
        let name = |file: &str| root.join(file).display().to_string();
        for file in ["again.txt", "once.txt"] {
            std::fs::write(root.join(file), "x").unwrap();
            index.queue_change(&root.join(file), false);
        }
        index.queue_change(&root.join("gone.txt"), false);
        index.queue_change(&root.join("again.txt"), false);
        let wanted = Wanted::new(&[&root], &[], &[]).unwrap();
        let full = Shares::from([(
            root.components().take(PLACE_DEPTH).collect(),
            FILES_PER_PLACE - 2,
        )]);
        let progress = Progress {
            shares: full,
            ..Default::default()
        };
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let (files, next) = index.recent_changes(&wanted, progress, deadline).unwrap();
        assert_eq!(files, [name("again.txt"), name("once.txt")]);
        assert!(next.is_none());
    }

    /// The watcher writes one row for a directory that appeared with everything in it.
    #[test]
    fn files_of_a_new_directory_are_read() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        for dir in ["new/a/b", "new/target", "old"] {
            std::fs::create_dir_all(root.join(dir)).unwrap();
            std::fs::write(root.join(dir).join("note.txt"), "x").unwrap();
        }
        let index = IndexManager::cached_test_index(&root, root.join("index.sqlite3"), &[]);
        index.queue_change(&root.join("old"), false);
        index.queue_change(&root.join("new/a/b/note.txt"), false);
        index.queue_change(&root.join("new"), true);
        let wanted = Wanted::new(&[&root], &[], &["**/target/**".into()]).unwrap();
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let (files, _) = index
            .recent_changes(&wanted, Progress::default(), deadline)
            .unwrap();
        assert_eq!(files, [root.join("new/a/b/note.txt").display().to_string()]);
    }
}

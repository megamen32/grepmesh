//! Files that changed and wait for the index: the only text the index cannot answer for.
//!
//! The watcher writes every change to a queue at once, but reading a changed file into the
//! index can take hours on a busy disk. A live search reads these files first.

use super::{compile_excludes, excluded, IndexManager};
use globset::GlobSet;
use rusqlite::params;
use std::{
    collections::HashMap,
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

    fn wants(&self, path: &Path) -> bool {
        let Some(root) = self.roots.iter().find(|root| path.starts_with(root)) else {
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
        // A scan of the tree never enters an excluded directory.
        let mut way = path.ancestors().take_while(|part| part != root);
        !is_database(path)
            && self.includes.as_ref().is_none_or(matches)
            && !matches(&self.rejects)
            && !way.any(|part| excluded(part, root, &self.excludes))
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
                "SELECT path,version FROM grepmesh_events
                 WHERE version<?1 ORDER BY version DESC LIMIT ?2",
            )
            .and_then(|mut statement| {
                statement
                    .query_map(params![progress.before, PAGE_ROWS as i64], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })?
                    .collect::<Result<Vec<(String, i64)>, _>>()
            })
            .map_err(|error| error.to_string())?;
        let before = (rows.len() == PAGE_ROWS).then(|| rows[PAGE_ROWS - 1].1);
        // Like the scan of the tree, this one does not follow links.
        let is_file =
            |path: &String| std::fs::symlink_metadata(path).is_ok_and(|found| found.is_file());
        let files = rows
            .into_iter()
            .map(|(path, _)| path)
            .filter(|path| wanted.wants(Path::new(path)))
            .filter(is_file)
            .collect();
        let (files, shares) = share(files, progress.shares);
        Ok((files, before.map(|before| Progress { before, shares })))
    }

    #[cfg(test)]
    pub(crate) fn queue_change(&self, path: &Path) {
        let connection = self.persistent.as_ref().unwrap().connection().unwrap();
        super::event_queue::init(&connection).unwrap();
        connection
            .execute(
                "INSERT INTO grepmesh_events(path,count,subtree,renamed,priority,created,attempts,due)
                 VALUES(?1,1,0,0,0,0,0,0)
                 ON CONFLICT(path) DO UPDATE SET version=excluded.version",
                params![path.to_str().unwrap()],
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
    fn a_file_changed_again_comes_first_and_missing_files_take_no_share() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        let index = IndexManager::cached_test_index(&root, root.join("index.sqlite3"), &[]);
        let name = |file: &str| root.join(file).display().to_string();
        for file in ["again.txt", "once.txt"] {
            std::fs::write(root.join(file), "x").unwrap();
            index.queue_change(&root.join(file));
        }
        index.queue_change(&root.join("gone.txt"));
        index.queue_change(&root.join("again.txt"));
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
}

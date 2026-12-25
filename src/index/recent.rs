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

/// Newest changes first; continue with the position of the last row.
type Position = (i64, i64);

/// Which changed files one search reads.
pub(crate) struct Wanted {
    roots: Vec<PathBuf>,
    excludes: GlobSet,
    includes: Option<GlobSet>,
    rejects: GlobSet,
    taken: HashMap<PathBuf, usize>,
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
            taken: HashMap::new(),
        })
    }

    /// Whether to read this file. Counts it for its place.
    fn takes(&mut self, path: &Path) -> bool {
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
        let taken = self
            .taken
            .entry(path.components().take(PLACE_DEPTH).collect())
            .or_default();
        let takes = *taken < FILES_PER_PLACE
            && !is_database(path)
            && self.includes.as_ref().is_none_or(matches)
            && !matches(&self.rejects)
            && !excluded(path, root, &self.excludes);
        *taken += usize::from(takes);
        takes
    }
}

fn is_database(path: &Path) -> bool {
    path.to_str().is_some_and(|path| {
        [".db", ".sqlite", ".sqlite3", "-wal", "-shm"]
            .iter()
            .any(|end| path.ends_with(end))
    })
}

impl IndexManager {
    /// One page of changed files, and where the next page starts.
    pub(crate) fn recent_changes(
        &self,
        wanted: &mut Wanted,
        after: Option<Position>,
        deadline: Instant,
    ) -> Result<(Vec<String>, Option<Position>), String> {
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
        let (created, version) = after.unwrap_or((i64::MAX, i64::MAX));
        let rows = connection
            .prepare_cached(
                "SELECT path,created,version FROM grepmesh_events
                 WHERE (created,version)<(?1,?2) ORDER BY created DESC,version DESC LIMIT ?3",
            )
            .and_then(|mut statement| {
                statement
                    .query_map(params![created, version, PAGE_ROWS as i64], |row| {
                        Ok((row.get::<_, String>(0)?, (row.get(1)?, row.get(2)?)))
                    })?
                    .collect::<Result<Vec<(String, Position)>, _>>()
            })
            .map_err(|error| error.to_string())?;
        let next = (rows.len() == PAGE_ROWS).then(|| rows[PAGE_ROWS - 1].1);
        let files = rows
            .into_iter()
            .map(|(path, _)| path)
            // Like the scan of the tree, this one does not follow links.
            .filter(|path| {
                wanted.takes(Path::new(path))
                    && std::fs::symlink_metadata(path).is_ok_and(|found| found.is_file())
            })
            .collect();
        Ok((files, next))
    }

    #[cfg(test)]
    pub(crate) fn queue_change(&self, path: &Path, created: i64) {
        let connection = self.persistent.as_ref().unwrap().connection().unwrap();
        super::event_queue::init(&connection).unwrap();
        connection
            .execute(
                "INSERT INTO grepmesh_events(path,count,subtree,renamed,priority,created,attempts,due)
                 VALUES(?1,1,0,0,0,?2,0,?2)",
                params![path.to_str().unwrap(), created],
            )
            .unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_checkout_leaves_room_for_other_changes() {
        let home = PathBuf::from("/home/me");
        let mut wanted = Wanted::new(&[&home], &[], &["**/target/**".into()]).unwrap();
        let checkout = (0..FILES_PER_PLACE + 5)
            .filter(|n| wanted.takes(&home.join(format!("work/new/src/{n}.rs"))))
            .count();
        assert_eq!(checkout, FILES_PER_PLACE);
        assert!(wanted.takes(Path::new("/home/me/notes/today/a.md")));
        for other in [
            "/home/me/app/target/debug/a.txt",
            "/home/me/app/state.sqlite3-wal",
            "/home/you/a.md",
        ] {
            assert!(!wanted.takes(Path::new(other)), "{other}");
        }
    }

    #[test]
    fn path_filters_hold_for_changed_files() {
        let home = PathBuf::from("/home/me");
        let globs = ["*.md".to_owned(), "!**/old/**".to_owned()];
        let mut wanted = Wanted::new(&[&home], &globs, &[]).unwrap();
        assert!(wanted.takes(Path::new("/home/me/a/b/c.md")));
        assert!(!wanted.takes(Path::new("/home/me/a/b/c.txt")));
        assert!(!wanted.takes(Path::new("/home/me/a/old/c.md")));
    }
}

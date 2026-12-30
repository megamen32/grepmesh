//! Finding files and folders by name.
//!
//! The folders are read level by level from the roots, so a project folder is found before
//! anything deep inside another one, and stopping early leaves out only what lies deeper.

use crate::backend::CompiledExclusions;
use globset::{Glob, GlobMatcher};
use std::{
    collections::BTreeSet,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use tokio::time::Instant;

const READERS: usize = 4;

/// What an answer cut at its limit says, so that the reader can get the rest.
pub(crate) const CUT_NOTE: &str = "The answer is cut at the limit. Names that match come first, \
then what lies inside matching folders; paths nearest to the root come before deeper ones. For \
the rest name a folder in roots, use a longer name, or raise max_matches.";

/// The name or glob somebody looks for.
pub(crate) struct Wanted {
    text: String,
    glob: Option<Option<GlobMatcher>>,
    any_case: bool,
}

/// How a path answers. The order is the order of the results.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Fit {
    /// The match needs the last name of the path.
    Name,
    /// Only a folder above it matches.
    Inside,
}

impl Wanted {
    pub(crate) fn new(text: &str) -> Self {
        Self {
            text: text.to_owned(),
            glob: text
                .contains(['*', '?'])
                .then(|| Glob::new(text).ok().map(|glob| glob.compile_matcher())),
            any_case: false,
        }
    }

    /// `text` is a plain name in small letters.
    pub(crate) fn in_any_case(text: &str) -> Self {
        Self {
            text: text.to_owned(),
            glob: None,
            any_case: true,
        }
    }

    fn matches(&self, path: &str) -> bool {
        match &self.glob {
            Some(glob) => glob.as_ref().is_some_and(|glob| glob.is_match(path)),
            None if self.any_case => path.to_lowercase().contains(&self.text),
            None => path.contains(&self.text),
        }
    }

    /// `path` is written from the root it was found under, or in full.
    pub(crate) fn fit(&self, path: &str) -> Option<Fit> {
        let path = path.trim_end_matches('/');
        // "/name" and "**/name" also mean a name right under the root.
        let found = |path: &str| self.matches(path) || self.matches(&format!("./{path}"));
        if !found(path) {
            return None;
        }
        let above = path.rsplit_once('/').map(|(above, _)| above);
        Some(match above {
            Some(above) if !above.is_empty() && found(above) => Fit::Inside,
            _ => Fit::Name,
        })
    }

    /// Where a full path stands in an answer: the best fit first, then the shallowest.
    pub(crate) fn place(&self, path: &str) -> (Fit, usize) {
        let bare = path.trim_end_matches('/');
        (
            self.fit(bare).unwrap_or(Fit::Inside),
            bare.matches('/').count(),
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kinds {
    All,
    Files,
    Folders,
}

impl Kinds {
    fn admits(self, is_folder: bool) -> bool {
        match self {
            Kinds::All => true,
            Kinds::Files => !is_folder,
            Kinds::Folders => is_folder,
        }
    }
}

pub(crate) struct Walk {
    pub roots: Vec<PathBuf>,
    pub wanted: Wanted,
    pub limit: usize,
    pub max_bytes: usize,
    pub kinds: Kinds,
    /// How many levels below the roots are read, all when none is given.
    pub levels: Option<usize>,
    pub excludes: Arc<CompiledExclusions>,
    pub deadline: Instant,
}

#[derive(Default)]
pub(crate) struct Found {
    /// Folders end with a slash.
    pub paths: Vec<String>,
    pub truncated: bool,
    /// Why something was not searched.
    pub problem: Option<String>,
}

#[derive(Default)]
struct Gathered {
    names: Vec<String>,
    inside: Vec<String>,
    unread: usize,
    first_unread: Option<String>,
    /// All folders were read, or the limit was reached.
    over: bool,
    full: bool,
}

struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Reads until the limit, the deadline or the end. A disk that does not answer cannot keep back
/// what was already found, and a caller who has left stops the reading.
pub(crate) async fn find(walk: Walk) -> Found {
    let stop = Arc::new(AtomicBool::new(false));
    let gathered = Arc::new(Mutex::new(Gathered::default()));
    let (deadline, limit, max_bytes) = (walk.deadline, walk.limit, walk.max_bytes);
    let _stop = StopOnDrop(stop.clone());
    let reading = {
        let gathered = gathered.clone();
        tokio::task::spawn_blocking(move || read_levels(&walk, &stop, &gathered))
    };
    let _ = tokio::time::timeout_at(deadline, reading).await;
    let gathered = std::mem::take(&mut *lock(&gathered));
    answer(gathered, limit, max_bytes)
}

fn lock(gathered: &Mutex<Gathered>) -> std::sync::MutexGuard<'_, Gathered> {
    gathered
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Puts the answer together: names before contents, within the limits of the answer.
fn answer(mut gathered: Gathered, limit: usize, max_bytes: usize) -> Found {
    let shallow = |path: &String| {
        (
            path.trim_end_matches('/').matches('/').count(),
            path.clone(),
        )
    };
    gathered.names.sort_by_cached_key(shallow);
    gathered.inside.sort_by_cached_key(shallow);
    let total = gathered.names.len() + gathered.inside.len();
    let mut bytes = 0usize;
    let paths: Vec<String> = gathered
        .names
        .into_iter()
        .chain(gathered.inside)
        .take(limit)
        .take_while(|path| {
            bytes = bytes.saturating_add(path.len());
            max_bytes == 0 || bytes <= max_bytes
        })
        .collect();
    let problem = if gathered.over {
        gathered
            .first_unread
            .map(|first| format!("{} folders could not be read: {first}", gathered.unread))
    } else {
        Some(
            "path search timed out; deeper folders were not searched, name a folder in roots"
                .to_owned(),
        )
    };
    Found {
        truncated: gathered.full || paths.len() < total,
        paths,
        problem,
    }
}

/// A folder to read and the root it belongs to.
type Folder = (PathBuf, usize);

fn read_levels(walk: &Walk, stop: &AtomicBool, gathered: &Mutex<Gathered>) {
    let roots: BTreeSet<&Path> = walk.roots.iter().map(PathBuf::as_path).collect();
    let devices: Vec<_> = walk.roots.iter().map(|root| device(root)).collect();
    let mut level: Vec<Folder> = walk.roots.iter().cloned().zip(0..).collect();
    let halted = || stop.load(Ordering::Relaxed) || Instant::now() >= walk.deadline;
    let mut levels = 0..walk.levels.unwrap_or(usize::MAX);
    while !level.is_empty() && levels.next().is_some() {
        let next_folder = AtomicUsize::new(0);
        let deeper = Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for _ in 0..READERS.min(level.len()) {
                scope.spawn(|| {
                    while let Some(folder) = level.get(next_folder.fetch_add(1, Ordering::Relaxed))
                    {
                        if halted() || lock(gathered).names.len() >= walk.limit {
                            return;
                        }
                        let below = read_folder(walk, folder, &roots, &devices, gathered);
                        deeper
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .extend(below);
                    }
                });
            }
        });
        if halted() {
            return;
        }
        let mut gathered = lock(gathered);
        if gathered.names.len() + gathered.inside.len() >= walk.limit {
            gathered.full = true;
            break;
        }
        drop(gathered);
        level = deeper
            .into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
    }
    lock(gathered).over = true;
}

#[cfg(unix)]
fn device(path: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    fs::symlink_metadata(path).ok().map(|data| data.dev())
}

#[cfg(not(unix))]
fn device(_: &Path) -> Option<u64> {
    None
}

/// Notes what fits in one folder and returns the folders below it.
fn read_folder(
    walk: &Walk,
    (folder, root_index): &Folder,
    roots: &BTreeSet<&Path>,
    devices: &[Option<u64>],
    gathered: &Mutex<Gathered>,
) -> Vec<Folder> {
    // Another disk mounted inside a root is not part of it.
    if device(folder) != devices[*root_index] {
        return Vec::new();
    }
    let unread = |error: std::io::Error| {
        // Files come and go while we read, and private folders are nobody's fault.
        if !matches!(
            error.kind(),
            ErrorKind::NotFound | ErrorKind::PermissionDenied
        ) {
            let mut gathered = lock(gathered);
            gathered.unread += 1;
            gathered
                .first_unread
                .get_or_insert_with(|| format!("{}: {error}", folder.display()));
        }
    };
    let entries = match fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(error) => {
            unread(error);
            return Vec::new();
        }
    };
    let root = &walk.roots[*root_index];
    let mut below = Vec::new();
    let mut names = Vec::new();
    let mut inside = Vec::new();
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                unread(error);
                continue;
            }
        };
        // Links are not followed: their target is found where it lies.
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if !kind.is_dir() && !kind.is_file() {
            continue;
        }
        let path = entry.path();
        let relative = path.strip_prefix(root).unwrap_or(&path);
        // A root inside another root has its own turn, also when the outer one leaves it out.
        let own_turn = kind.is_dir() && roots.contains(path.as_path());
        if walk.excludes.matches(relative) {
            continue;
        }
        if walk.kinds.admits(kind.is_dir()) {
            let slash = if kind.is_dir() { "/" } else { "" };
            match walk.wanted.fit(&relative.to_string_lossy()) {
                Some(Fit::Name) => names.push(format!("{}{slash}", path.display())),
                Some(Fit::Inside) => inside.push(format!("{}{slash}", path.display())),
                None => {}
            }
        }
        if kind.is_dir() && !own_turn {
            below.push((path, *root_index));
        }
    }
    if !names.is_empty() || !inside.is_empty() {
        let mut gathered = lock(gathered);
        gathered.names.append(&mut names);
        let room = (walk.limit + 1).saturating_sub(gathered.inside.len());
        gathered.inside.extend(inside.into_iter().take(room));
    }
    below
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_stands_before_what_lies_inside_it() {
        for (wanted, path, fit) in [
            ("exmanager", "projects/exmanager", Some(Fit::Name)),
            ("*exmanager*", "projects/exmanager-bench", Some(Fit::Name)),
            ("*exmanager*", "exmanager/src/main.rs", Some(Fit::Inside)),
            (
                "exmanager",
                "exmanager/notes-exmanager.md",
                Some(Fit::Inside),
            ),
            ("exmanager/src", "exmanager/src", Some(Fit::Name)),
            ("/exmanager", "exmanager", Some(Fit::Name)),
            ("*.md", "a.md", Some(Fit::Name)),
            ("**/a.md", "docs/a.md", Some(Fit::Name)),
            ("docs/*.md", "docs/a.md", Some(Fit::Name)),
            ("[*", "a", None),
            ("exmanager", "other/file", None),
            ("", "any/file", Some(Fit::Inside)),
        ] {
            assert_eq!(Wanted::new(wanted).fit(path), fit, "{wanted} in {path}");
        }
        let wanted = Wanted::new("*exmanager*");
        let mut paths = vec![
            "/home/exmanager/src/a.rs",
            "/home/deep/er/exmanager.md",
            "/home/exmanager/",
        ];
        paths.sort_by_key(|path| wanted.place(path));
        assert_eq!(
            paths,
            [
                "/home/exmanager/",
                "/home/deep/er/exmanager.md",
                "/home/exmanager/src/a.rs"
            ]
        );
    }

    #[test]
    fn an_answer_says_what_it_leaves_out() {
        let gathered = |over, full| Gathered {
            names: vec!["/b/c".into(), "/a".into()],
            inside: vec!["/a/d".into()],
            over,
            full,
            ..Default::default()
        };
        let whole = answer(gathered(true, false), 3, 0);
        assert_eq!(whole.paths, ["/a", "/b/c", "/a/d"]);
        assert!(!whole.truncated && whole.problem.is_none());
        let short = answer(gathered(true, false), 2, 0);
        assert_eq!(short.paths, ["/a", "/b/c"]);
        assert!(short.truncated);
        assert_eq!(answer(gathered(true, false), 3, 6).paths, ["/a", "/b/c"]);
        assert!(answer(gathered(true, true), 3, 0).truncated);
        let late = answer(gathered(false, false), 3, 0);
        assert_eq!(late.paths.len(), 3, "what was found stays found");
        assert!(late.problem.unwrap().contains("timed out"));
    }

    #[test]
    fn a_reached_limit_is_not_a_timeout() {
        let home = tempfile::Builder::new().prefix("home").tempdir().unwrap();
        for at in 0..5 {
            std::fs::create_dir_all(home.path().join(format!("project-{at}/deeper"))).unwrap();
        }
        let walk = Walk {
            roots: vec![home.path().to_path_buf()],
            wanted: Wanted::new("project-*"),
            limit: 3,
            max_bytes: 0,
            kinds: Kinds::All,
            levels: None,
            excludes: Arc::new(CompiledExclusions::new(&[])),
            deadline: Instant::now() + std::time::Duration::from_secs(30),
        };
        let gathered = Mutex::new(Gathered::default());
        read_levels(&walk, &AtomicBool::new(false), &gathered);
        let found = answer(gathered.into_inner().unwrap(), walk.limit, 0);
        assert_eq!(found.paths.len(), 3);
        assert!(found.truncated);
        assert_eq!(found.problem, None);
    }
}

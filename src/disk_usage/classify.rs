//! Decides from a path alone what kind of rubbish it may be. It never decides to delete.
use super::Entry;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// Compiler output: comes back with the next build.
    BuildOutput,
    /// node_modules, virtualenvs: come back with an install.
    Dependencies,
    Cache,
    /// backup, old, rollback, trash, quarantine, snapshot.
    OldCopy,
    Archive,
    Log,
    Worktree,
}

impl Kind {
    pub fn why(self) -> &'static str {
        match self {
            Kind::BuildOutput => "build output, the next build recreates it",
            Kind::Dependencies => "installed packages, an install recreates them",
            Kind::Cache => "cache, refills itself",
            Kind::OldCopy => "the name says backup, old, rollback or trash",
            Kind::Archive => "archive, image or dump",
            Kind::Log => "log",
            Kind::Worktree => "git worktree",
        }
    }
}

const DEPENDENCIES: &[&str] = &["node_modules", ".venv", "venv", "Pods", "site-packages"];
const BUILD: &[&str] = &[
    "target",
    ".next",
    ".nuxt",
    ".gradle",
    "DerivedData",
    ".dart_tool",
    ".tox",
    ".turbo",
    "__pycache__",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
];
const CACHES: &[&str] = &[
    ".cache",
    "Cache",
    "Code Cache",
    "GPUCache",
    "ShaderCache",
    "CacheStorage",
    "_cacache",
    ".npm",
    ".pnpm-store",
    "browser-cache",
    "build-cache",
    ".sccache",
];
const COPY_WORDS: &[&str] = &[
    "backup",
    "backups",
    "bak",
    "rollback",
    "quarantine",
    "trash",
    "old",
    "obsolete",
    "archive",
    "archives",
    "snapshot",
    "snapshots",
];
const ARCHIVE_ENDINGS: &[&str] = &[
    ".zip", ".tar", ".tgz", ".tbz2", ".txz", ".gz", ".bz2", ".xz", ".zst", ".7z", ".rar", ".iso",
    ".img", ".qcow2", ".vmdk", ".dump",
];
/// The operating system's own folders are not candidates.
const SYSTEM: &[&str] = &[
    "/usr",
    "/boot",
    "/lib",
    "/snap",
    "/proc",
    "/sys",
    "/var/lib/dpkg",
];
/// Image layers belong to Docker and containerd: only their own prune may touch them.
const CONTAINER_STORES: &[&str] = &["overlay2", "io.containerd.snapshotter.v1.overlayfs"];

pub fn kind(path: &str, dir: bool) -> Option<Kind> {
    if SYSTEM.iter().any(|system| is_inside(path, system))
        || path.split('/').any(|part| CONTAINER_STORES.contains(&part))
    {
        return None;
    }
    let name = path.rsplit('/').next().unwrap_or(path);
    let lower = name.to_lowercase();
    if dir {
        if BUILD.contains(&name) || name.starts_with("target-") || name.ends_with("-target") {
            return Some(Kind::BuildOutput);
        }
        if DEPENDENCIES.contains(&name) {
            return Some(Kind::Dependencies);
        }
        if CACHES.contains(&name) || path.ends_with("/install/cache") || path.ends_with("/pkg/mod")
        {
            return Some(Kind::Cache);
        }
    } else if ARCHIVE_ENDINGS.iter().any(|ending| lower.ends_with(ending)) {
        return Some(Kind::Archive);
    }
    if lower
        .split(['-', '_', '.'])
        .any(|word| COPY_WORDS.contains(&word))
    {
        return Some(Kind::OldCopy);
    }
    let log = if dir {
        matches!(lower.as_str(), "log" | "logs" | "journal")
    } else {
        lower.contains(".log") || lower.ends_with(".jsonl")
    };
    log.then_some(Kind::Log)
}

pub fn is_inside(path: &str, folder: &str) -> bool {
    path == folder
        || path
            .strip_prefix(folder)
            .is_some_and(|rest| rest.starts_with('/') || folder.ends_with('/'))
}

/// The topmost candidate on every branch of the tree, so no byte is counted twice.
pub fn candidates(entries: &[Entry]) -> Vec<(&Entry, Kind)> {
    let mut order: Vec<&Entry> = entries.iter().collect();
    order.sort_by(|a, b| a.path.cmp(&b.path));
    let mut taken: HashSet<&str> = HashSet::new();
    let mut found = Vec::new();
    for entry in order {
        if parents(&entry.path).any(|parent| taken.contains(parent)) {
            continue;
        }
        if let Some(kind) = kind(&entry.path, entry.dir) {
            taken.insert(&entry.path);
            found.push((entry, kind));
        }
    }
    found
}

/// Is this path one of `folders`, or anywhere inside one?
pub fn is_covered(path: &str, folders: &HashSet<&str>) -> bool {
    folders.contains(path) || parents(path).any(|parent| folders.contains(parent))
}

fn parents(path: &str) -> impl Iterator<Item = &str> {
    path.char_indices()
        .filter(|(index, letter)| *index > 0 && *letter == '/')
        .map(move |(index, _)| &path[..index])
}

/// Is anything in `known` (open files, mounts, unit files) at or below this folder?
pub fn in_use(path: &str, known: &BTreeSet<String>) -> bool {
    let below = format!("{path}/");
    known.contains(path)
        || known
            .range(below.clone()..)
            .next()
            .is_some_and(|next| next.starts_with(&below))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(path: &str, dir: bool) -> Entry {
        Entry {
            path: path.into(),
            kib: 2048,
            changed: 0,
            dir,
            files: None,
            allocated_bytes: None,
        }
    }

    #[test]
    fn names_the_kinds_seen_on_server_100() {
        for (path, dir, expected) in [
            (
                "/home/r/work/wt-c-titles/target",
                true,
                Some(Kind::BuildOutput),
            ),
            (
                "/home/r/tgc/target-channel-block",
                true,
                Some(Kind::BuildOutput),
            ),
            ("/home/r/app/node_modules", true, Some(Kind::Dependencies)),
            ("/home/r/go/pkg/mod", true, Some(Kind::Cache)),
            ("/var/lib/tgc-blue/rollback", true, Some(Kind::OldCopy)),
            (
                "/home/r/.omniroute/storage.sqlite.bak-rebuild-2026",
                false,
                Some(Kind::OldCopy),
            ),
            ("/home/r/dist.tar.zst", false, Some(Kind::Archive)),
            (
                "/etc/gptadmin/execution-audit.jsonl",
                false,
                Some(Kind::Log),
            ),
            ("/home/r/goldfish", true, None),
            ("/usr/lib/node_modules", true, None),
            ("/usrdata/node_modules", true, Some(Kind::Dependencies)),
            (
                "/var/lib/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots",
                true,
                None,
            ),
            (
                "/var/lib/docker-ssd/overlay2/d0e7/diff/root/.cache",
                true,
                None,
            ),
            ("/home/r/overlay2-notes/.cache", true, Some(Kind::Cache)),
        ] {
            assert_eq!(kind(path, dir), expected, "{path}");
        }
    }

    #[test]
    fn a_folder_inside_a_candidate_is_not_counted_again() {
        let entries = [
            entry("/a/trash/x/node_modules", true),
            entry("/a/trash", true),
            entry("/a/trash-free", true),
            entry("/a/b/node_modules", true),
        ];
        let paths: Vec<_> = candidates(&entries)
            .into_iter()
            .map(|(entry, _)| entry.path.as_str())
            .collect();
        assert_eq!(paths, ["/a/b/node_modules", "/a/trash", "/a/trash-free"]);
    }

    #[test]
    fn use_is_seen_inside_the_folder_but_not_in_a_neighbour() {
        let known = BTreeSet::from(["/a/app/.venv/bin/python".to_string()]);
        assert!(in_use("/a/app/.venv", &known));
        assert!(!in_use("/a/app/.ven", &known));
        assert!(!in_use("/a/app/.venv/lib", &known));
    }
}

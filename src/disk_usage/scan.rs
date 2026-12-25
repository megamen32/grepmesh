//! The scan itself: measure, ask git about worktrees, save. Reads only; writes one snapshot.
use super::{
    classify::{self, Kind},
    pace,
    snapshot::{self, Candidate, Header, WorktreeState},
    walk,
    worktrees::{self, Verdict},
    DiskUsageConfig, Entry,
};
use anyhow::{ensure, Result};
use globset::{Glob, GlobSet, GlobSetBuilder};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

const UNIT_FOLDERS: &[&str] = &[
    "/etc/systemd",
    "/run/systemd/transient",
    "/etc/cron.d",
    "/etc/nginx",
];

pub fn run(config: &DiskUsageConfig) -> Result<()> {
    ensure!(!config.roots.is_empty(), "disk_usage.roots is empty");
    let exclude = globs(&config.exclude_globs)?;
    let mut turn = || pace::wait_for_turn(config.pause_io_pressure, config.stop_io_pressure);
    for root in &config.roots {
        ensure!(turn(), "stopped: the host is busy");
        let started = now();
        let (entries, totals) = walk::walk(root, &exclude, config.min_kib, &mut turn)?;
        let candidates = find(&entries, &paths_in_use());
        let header = Header::new(root, started, now(), &totals, candidates);
        let file = snapshot::file_for(&config.snapshot_dir, root);
        snapshot::write(&file, &header, &entries)?;
        eprintln!(
            "disk usage of {}: {} files and folders in {} s, {} candidates, {} unreadable folders",
            root.display(),
            totals.seen,
            header.finished - started,
            header.candidates.len(),
            totals.unreadable
        );
    }
    Ok(())
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs() as i64)
}

fn globs(patterns: &[String]) -> Result<GlobSet> {
    let mut set = GlobSetBuilder::new();
    for pattern in patterns {
        set.add(Glob::new(pattern)?);
    }
    Ok(set.build()?)
}

fn find(entries: &[Entry], in_use: &BTreeSet<String>) -> Vec<Candidate> {
    let by_name = classify::candidates(entries);
    let mut states = BTreeMap::new();
    for repository in entries.iter().filter(|e| e.dir && e.path.ends_with(".git")) {
        for listed in worktrees::list(Path::new(&repository.path)) {
            let hidden = by_name
                .iter()
                .any(|(entry, _)| classify::is_inside(&listed.path, &entry.path));
            // A main checkout matters only when a bigger candidate would take it along.
            if states.contains_key(&listed.path) || (listed.main && !hidden) {
                continue;
            }
            let facts = worktrees::inspect(Path::new(&listed.path));
            let state = WorktreeState {
                branch: listed.branch,
                verdict: worktrees::verdict(&facts),
                facts,
            };
            states.insert(listed.path, state);
        }
    }
    combine(entries, by_name, &states, in_use)
}

/// One list without overlaps:
/// a worktree that can go replaces the build folders inside it;
/// a worktree with unsaved work is only a warning, its build folders stay candidates;
/// a folder such as `trash` that holds unsaved work carries that warning itself.
pub fn combine(
    entries: &[Entry],
    by_name: Vec<(&Entry, Kind)>,
    states: &BTreeMap<String, WorktreeState>,
    in_use: &BTreeSet<String>,
) -> Vec<Candidate> {
    let can_go = |state: &WorktreeState| matches!(state.verdict, Verdict::Merged | Verdict::Pushed);
    let inside = |path: &str, folder: &str| path != folder && classify::is_inside(path, folder);
    let mut found: Vec<Candidate> = by_name
        .iter()
        .filter(|(entry, _)| {
            !states
                .iter()
                .any(|(path, state)| can_go(state) && classify::is_inside(&entry.path, path))
        })
        .map(|(entry, kind)| Candidate {
            entry: (*entry).clone(),
            kind: *kind,
            in_use: classify::in_use(&entry.path, in_use),
            worktree: states
                .iter()
                .find(|(path, state)| !can_go(state) && classify::is_inside(path, &entry.path))
                .map(|(_, state)| state.clone()),
        })
        .collect();
    for entry in entries.iter().filter(|entry| entry.dir) {
        let Some(state) = states.get(&entry.path) else {
            continue;
        };
        let taken = by_name
            .iter()
            .any(|(outer, _)| classify::is_inside(&entry.path, &outer.path))
            || states
                .iter()
                .any(|(outer, state)| can_go(state) && inside(&entry.path, outer));
        if !taken {
            found.push(Candidate {
                entry: entry.clone(),
                kind: Kind::Worktree,
                in_use: classify::in_use(&entry.path, in_use),
                worktree: Some(state.clone()),
            });
        }
    }
    found
}

/// Paths that running programs, mounts, units and cron jobs mention. What this user may not
/// read is missed, so an unlisted folder is "not known to be used", never "proven unused".
fn paths_in_use() -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    for process in fs::read_dir("/proc").into_iter().flatten().flatten() {
        let folder = process.path();
        if !process
            .file_name()
            .to_string_lossy()
            .bytes()
            .all(|b| b.is_ascii_digit())
        {
            continue;
        }
        let links = ["exe", "cwd"].map(|name| folder.join(name));
        let files = fs::read_dir(folder.join("fd"))
            .into_iter()
            .flatten()
            .flatten();
        for link in links.into_iter().chain(files.map(|file| file.path())) {
            if let Ok(target) = fs::read_link(link) {
                found.insert(
                    target
                        .to_string_lossy()
                        .trim_end_matches(" (deleted)")
                        .to_owned(),
                );
            }
        }
        for name in ["cmdline", "maps"] {
            found.extend(mentioned(&fs::read(folder.join(name)).unwrap_or_default()));
        }
    }
    found.extend(mentioned(&fs::read("/proc/mounts").unwrap_or_default()));
    let mut folders: Vec<PathBuf> = UNIT_FOLDERS.iter().map(PathBuf::from).collect();
    if let Some(home) = std::env::var_os("HOME") {
        folders.push(Path::new(&home).join(".config/systemd/user"));
    }
    while let Some(folder) = folders.pop() {
        for file in fs::read_dir(folder).into_iter().flatten().flatten() {
            let path = file.path();
            if file.file_type().is_ok_and(|kind| kind.is_dir()) {
                folders.push(path);
            } else if file.metadata().is_ok_and(|meta| meta.len() < 300_000) {
                found.extend(mentioned(&fs::read(&path).unwrap_or_default()));
            }
        }
    }
    found.remove("/");
    found
}

/// Absolute paths in a command line, a unit file or a memory map.
fn mentioned(bytes: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(bytes)
        .split(|c: char| c.is_whitespace() || "\0:\"'=,;".contains(c))
        .filter(|word| word.starts_with('/') && word.len() > 1)
        .map(|word| word.trim_end_matches('/').to_owned())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(path: &str) -> Entry {
        Entry {
            path: path.into(),
            kib: 2048,
            changed: 0,
            dir: true,
        }
    }

    fn state(verdict: Verdict) -> WorktreeState {
        WorktreeState {
            branch: None,
            facts: Default::default(),
            verdict,
        }
    }

    #[test]
    fn overlaps_resolve_towards_what_is_safe_to_offer() {
        let entries = [
            entry("/w/done"),
            entry("/w/done/target"),
            entry("/w/work"),
            entry("/w/work/target"),
            entry("/trash"),
            entry("/trash/kept"),
            entry("/trash/kept/target"),
        ];
        let states = BTreeMap::from([
            ("/w/done".to_string(), state(Verdict::Merged)),
            ("/w/work".to_string(), state(Verdict::HasUnsavedWork)),
            ("/trash/kept".to_string(), state(Verdict::HasUnsavedWork)),
        ]);
        let found = combine(
            &entries,
            classify::candidates(&entries),
            &states,
            &BTreeSet::new(),
        );
        let mut seen: Vec<_> = found
            .iter()
            .map(|c| {
                (
                    c.entry.path.as_str(),
                    c.kind,
                    c.worktree.as_ref().map(|s| s.verdict),
                )
            })
            .collect();
        seen.sort();
        assert_eq!(
            seen,
            [
                ("/trash", Kind::OldCopy, Some(Verdict::HasUnsavedWork)),
                ("/w/done", Kind::Worktree, Some(Verdict::Merged)),
                ("/w/work", Kind::Worktree, Some(Verdict::HasUnsavedWork)),
                ("/w/work/target", Kind::BuildOutput, None),
            ]
        );
    }

    #[test]
    fn paths_are_found_in_units_and_command_lines() {
        assert_eq!(
            mentioned(b"ExecStart=/opt/a/bin/x --dir=/srv/b/ word\0/c"),
            ["/opt/a/bin/x", "/srv/b", "/c"]
        );
    }

    #[test]
    fn a_scan_publishes_a_snapshot_that_the_reader_understands() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("disk");
        fs::create_dir_all(root.join("app/node_modules")).unwrap();
        fs::write(root.join("app/node_modules/x"), vec![1u8; 2 << 20]).unwrap();
        let config = DiskUsageConfig {
            roots: vec![root.clone()],
            snapshot_dir: temp.path().join("out"),
            pause_io_pressure: 101,
            stop_io_pressure: 102,
            ..Default::default()
        };
        run(&config).unwrap();
        let header =
            snapshot::read_header(&snapshot::file_for(&config.snapshot_dir, &root)).unwrap();
        assert_eq!(header.candidates.len(), 1);
        assert_eq!(header.candidates[0].kind, Kind::Dependencies);
    }
}

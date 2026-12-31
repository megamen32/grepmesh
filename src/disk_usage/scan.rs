//! The scan itself: measure, ask git about worktrees, save. Reads only; writes one snapshot.
use super::{
    classify::{self, Kind},
    cloud, indexed, pace,
    snapshot::{self, Candidate, Header, WorktreeState},
    walk,
    worktrees::{self, Verdict},
    DiskUsageConfig, Entry, Totals,
};
use anyhow::{bail, ensure, Result};
use globset::{Glob, GlobSet, GlobSetBuilder};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{BufWriter, Write},
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const UNIT_FOLDERS: &[&str] = &[
    "/etc/systemd",
    "/run/systemd/transient",
    "/etc/cron.d",
    "/etc/nginx",
];

pub fn run(config: &DiskUsageConfig) -> Result<()> {
    ensure!(
        !config.roots.is_empty() || !config.remotes.is_empty(),
        "disk_usage.roots and disk_usage.remotes are empty"
    );
    let exclude = globs(&config.exclude_globs)?;
    fs::create_dir_all(&config.snapshot_dir)?;
    let _lock = scan_lock(&config.snapshot_dir)?;
    let named = |(name, result): (String, Result<()>)| Some(format!("{name}: {:#}", result.err()?));
    // One disk that fails must not cost the others their fresh snapshot. The clouds have a
    // thread of their own: they wait for answers and don't touch the disks.
    let failed: Vec<String> = std::thread::scope(|scope| {
        let clouds = scope.spawn(|| {
            let scans = config
                .remotes
                .iter()
                .map(|remote| (remote.clone(), scan_cloud(config, remote, &exclude)));
            scans.filter_map(named).collect::<Vec<_>>()
        });
        let disks: Vec<_> = config
            .roots
            .iter()
            .map(|root| {
                let name = root.display().to_string();
                (name, scan_disk(config, root, &exclude))
            })
            .filter_map(named)
            .collect();
        let clouds = clouds
            .join()
            .unwrap_or_else(|_| vec!["clouds: the scan crashed".into()]);
        clouds.into_iter().chain(disks).collect()
    });
    if !failed.is_empty() {
        bail!(failed.join("; "));
    }
    Ok(())
}

fn scan_disk(config: &DiskUsageConfig, root: &Path, exclude: &GlobSet) -> Result<()> {
    let host = Path::new(pace::HOST_PRESSURE);
    let mut turn = || pace::wait_for_turn(host, config.pause_io_pressure, config.stop_io_pressure);
    ensure!(turn(), "stopped: the host is busy");
    scan_local(config, root, exclude, now(), &mut turn, 500)
}

fn scan_lock(dir: &Path) -> Result<fs::File> {
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("scan.lock"))?;
    // The fd stays open for the entire run, including publication. The kernel releases it on kill.
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(lock)
}

const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(30);

fn checkpoint_due(first: bool, elapsed: Duration) -> bool {
    first || elapsed >= CHECKPOINT_INTERVAL
}

fn write_checkpoint(path: &Path, state: &walk::Walk) -> Result<()> {
    let temp = tempfile::NamedTempFile::new_in(path.parent().unwrap())?;
    {
        let mut out = BufWriter::new(temp.as_file());
        serde_json::to_writer(&mut out, state)?;
        out.flush()?;
    }
    temp.as_file().sync_all()?;
    temp.persist(path)?;
    Ok(())
}

fn scan_local(
    config: &DiskUsageConfig,
    root: &Path,
    exclude: &GlobSet,
    started: i64,
    mut turn: impl FnMut() -> bool,
    steps: usize,
) -> Result<()> {
    let dir = fs::canonicalize(&config.snapshot_dir)?;
    let file = snapshot::file_for(&dir, root);
    let checkpoint = file.with_extension("walk-v1");
    let mut state = walk::Walk::open(
        root,
        config.min_kib,
        &config.exclude_globs,
        started,
        &checkpoint,
    )?;
    let mut last = None::<Instant>;
    loop {
        let done = state.advance(exclude, &dir, steps);
        if done || checkpoint_due(last.is_none(), last.map_or(Duration::ZERO, |t| t.elapsed())) {
            write_checkpoint(&checkpoint, &state)?;
            last = Some(Instant::now());
        }
        if done {
            break;
        }
        if !turn() {
            write_checkpoint(&checkpoint, &state)?;
            bail!("stopped: the host is busy; scan checkpoint kept");
        }
    }
    let candidates = find(&state.entries, &state.totals.git, &paths_in_use());
    let mut header = Header::new(root, state.started, now(), &state.totals, candidates);
    header.unreadable_entries = Some(state.totals.unreadable_entries);
    header.excluded = Some(state.totals.excluded);
    header.other_filesystems = Some(state.totals.other_filesystems);
    header.min_kib = Some(config.min_kib);
    indexed::write(&indexed::file_for(&file), &header, &state.entries)?;
    fs::remove_file(checkpoint)?;
    eprintln!(
        "disk usage of {}: {} entries, {} unreadable folders, {} unreadable entries, started {}, finished {}",
        root.display(), header.seen, header.unreadable, state.totals.unreadable_entries,
        header.started, header.finished,
    );
    Ok(())
}

/// Small files are kept too: the list is the only way to find a cloud file by name.
fn scan_cloud(config: &DiskUsageConfig, remote: &str, exclude: &GlobSet) -> Result<()> {
    let started = now();
    let (entries, totals) = cloud::list(&config.rclone, remote, exclude)?;
    let candidates = cloud::candidates(&entries, config.min_kib);
    let root = PathBuf::from(cloud::root(remote));
    save(config, &root, started, &entries, &totals, candidates)
}

fn save(
    config: &DiskUsageConfig,
    root: &Path,
    started: i64,
    entries: &[Entry],
    totals: &Totals,
    candidates: Vec<Candidate>,
) -> Result<()> {
    let header = Header::new(root, started, now(), totals, candidates);
    snapshot::write(
        &snapshot::file_for(&config.snapshot_dir, root),
        &header,
        entries,
    )?;
    eprintln!(
        "disk usage of {}: {} files and folders in {} s, {} candidates, {} unreadable",
        root.display(),
        totals.seen,
        header.finished - started,
        header.candidates.len(),
        totals.unreadable
    );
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

/// Effects only: list, inspect. What to ask and what the answers mean is decided in
/// `worktrees::plan`, `settle` and `combine`.
fn find(entries: &[Entry], git: &[PathBuf], in_use: &BTreeSet<String>) -> Vec<Candidate> {
    let by_name = classify::candidates(entries);
    let names: Vec<&str> = by_name
        .iter()
        .map(|(entry, _)| entry.path.as_str())
        .collect();
    let plan = worktrees::plan(&listings(git), &names);
    let mut states: BTreeMap<String, WorktreeState> = plan
        .inspect
        .into_iter()
        .map(|listed| {
            let facts = worktrees::inspect(Path::new(&listed.path));
            let state = WorktreeState {
                branch: listed.branch,
                verdict: worktrees::verdict(&facts),
                facts,
            };
            (listed.path, state)
        })
        .collect();
    states.extend(plan.unknown.into_iter().map(|path| {
        let state = WorktreeState {
            branch: None,
            facts: Default::default(),
            verdict: Verdict::Unknown,
        };
        (path, state)
    }));
    combine(entries, by_name, &settle(states), in_use)
}

/// Asks git once per repository, not once per worktree of it.
fn listings(git: &[PathBuf]) -> Vec<(Option<String>, Vec<worktrees::Listed>)> {
    let mut known = BTreeSet::new();
    let mut found = Vec::new();
    for path in git {
        let checkout = path
            .ends_with(".git")
            .then(|| path.parent())
            .flatten()
            .map(|parent| parent.to_string_lossy().into_owned());
        let submodule = path.is_file()
            && fs::read_to_string(path).is_ok_and(|text| worktrees::is_submodule(&text));
        if submodule || checkout.as_ref().is_some_and(|path| known.contains(path)) {
            continue;
        }
        let listed = worktrees::list(checkout.as_ref().map_or(path, Path::new));
        known.extend(listed.iter().map(|one| one.path.clone()));
        found.push((checkout, listed));
    }
    found
}

fn can_go(state: &WorktreeState) -> bool {
    matches!(state.verdict, Verdict::Merged | Verdict::Pushed)
}

fn inside(path: &str, folder: &str) -> bool {
    path != folder && classify::is_inside(path, folder)
}

/// A checkout can't go while another one inside it has unsaved work.
fn settle(states: BTreeMap<String, WorktreeState>) -> BTreeMap<String, WorktreeState> {
    let held: Vec<(String, Verdict)> = states
        .iter()
        .filter(|(_, state)| !can_go(state))
        .map(|(path, state)| (path.clone(), state.verdict))
        .collect();
    states
        .into_iter()
        .map(|(path, mut state)| {
            if can_go(&state) {
                let nested = held.iter().filter(|(other, _)| inside(other, &path));
                if let Some(verdict) = nested.map(|(_, verdict)| *verdict).min() {
                    state.verdict = verdict;
                }
            }
            (path, state)
        })
        .collect()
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
    let kept: Vec<String> = found.iter().map(|c| c.entry.path.clone()).collect();
    for entry in entries.iter().filter(|entry| entry.dir) {
        let Some(state) = states.get(&entry.path) else {
            continue;
        };
        let taken = kept
            .iter()
            .any(|outer| classify::is_inside(&entry.path, outer))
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
            files: None,
            allocated_bytes: None,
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
    fn a_merged_worktree_stays_while_a_clone_inside_has_unsaved_work() {
        let settled = settle(BTreeMap::from([
            ("/w/a".to_string(), state(Verdict::Merged)),
            ("/w/a/x".to_string(), state(Verdict::Unknown)),
            ("/w/a/y".to_string(), state(Verdict::HasUnsavedWork)),
            ("/w/ab".to_string(), state(Verdict::Pushed)),
        ]));
        let verdicts: Vec<_> = settled.values().map(|state| state.verdict).collect();
        assert_eq!(
            verdicts,
            [
                Verdict::HasUnsavedWork,
                Verdict::Unknown,
                Verdict::HasUnsavedWork,
                Verdict::Pushed
            ]
        );
    }

    #[test]
    fn a_worktree_with_a_candidate_name_replaces_that_candidate() {
        let entries = [entry("/work/old"), entry("/work/old/target")];
        let states = BTreeMap::from([("/work/old".to_string(), state(Verdict::Merged))]);
        let found = combine(
            &entries,
            classify::candidates(&entries),
            &states,
            &BTreeSet::new(),
        );
        let seen: Vec<_> = found
            .iter()
            .map(|c| (c.entry.path.as_str(), c.kind))
            .collect();
        assert_eq!(seen, [("/work/old", Kind::Worktree)]);
    }

    #[test]
    fn a_small_repository_with_unsaved_work_is_seen_inside_trash() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("disk");
        let repository = root.join("trash/project");
        fs::create_dir_all(&repository).unwrap();
        let made = std::process::Command::new("git")
            .args(["init", "-q"])
            .arg(&repository)
            .status();
        assert!(made.unwrap().success());
        fs::write(repository.join("unsaved"), vec![1u8; 2 << 20]).unwrap();
        let config = DiskUsageConfig {
            roots: vec![root.clone()],
            snapshot_dir: temp.path().join("out"),
            pause_io_pressure: 101,
            stop_io_pressure: 102,
            ..Default::default()
        };
        run(&config).unwrap();
        let header = indexed::Reader::open(&snapshot::file_for(&config.snapshot_dir, &root))
            .unwrap()
            .unwrap()
            .header_with_candidates()
            .unwrap();
        let verdicts: Vec<_> = header
            .candidates
            .iter()
            .map(|c| (c.kind, c.worktree.as_ref().map(|state| state.verdict)))
            .collect();
        assert_eq!(verdicts, [(Kind::OldCopy, Some(Verdict::HasUnsavedWork))]);
    }

    #[test]
    fn a_cloud_disk_is_listed_while_a_broken_one_only_reports_itself() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let rclone = temp.path().join("rclone");
        let script = "#!/bin/sh\nfor last; do :; done\n[ \"$last\" = c: ] || exit 3\n\
            echo '[' '\n{\"Path\":\"notes.txt\",\"Size\":9,\"ModTime\":\"2026-01-02T03:04:05Z\"},'\n\
            echo '{\"Path\":\"old/a.zip\",\"Size\":3145728,\"ModTime\":\"2026-01-02T03:04:05Z\"}' '\n]'\n";
        fs::write(&rclone, script).unwrap();
        fs::set_permissions(&rclone, fs::Permissions::from_mode(0o755)).unwrap();
        let config = DiskUsageConfig {
            remotes: vec!["broken:".into(), "c:".into()],
            rclone,
            snapshot_dir: temp.path().join("out"),
            ..Default::default()
        };
        let error = run(&config).unwrap_err().to_string();
        assert!(error.starts_with("broken:"), "{error}");
        let ask = |question: serde_json::Value| {
            let question = serde_json::from_value(question).unwrap();
            super::super::tool::answer(&config, &question, now()).unwrap()
        };
        let found = ask(serde_json::json!({"name": "NOTES"}));
        assert_eq!(found["disks"][1]["found"][0]["path"], "c:/notes.txt");
        let inside = ask(serde_json::json!({"path": "c:old"}));
        assert_eq!(inside["folder"]["children"][0]["path"], "c:/old/a.zip");
        let rubbish = ask(serde_json::json!({}));
        assert_eq!(rubbish["disks"][1]["rubbish"]["groups"][0]["count"], 1);
        assert!(rubbish["disks"][0]["error"].is_string());
    }

    /// Listing a big cloud takes hours of waiting for its answers, and that must not hold up the disks.
    #[test]
    fn disks_are_measured_while_a_cloud_is_still_listed() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("disk");
        fs::create_dir_all(&root).unwrap();
        let snapshot_dir = temp.path().join("out");
        let rclone = temp.path().join("rclone");
        let script = format!(
            "#!/bin/sh\nfor i in 1 2 3 4 5 6 7 8 9 10; do\n\
             [ -e '{}' ] && echo '[]' && exit 0\nsleep 1\ndone\nexit 3\n",
            indexed::file_for(&snapshot::file_for(&snapshot_dir, &root)).display()
        );
        fs::write(&rclone, script).unwrap();
        fs::set_permissions(&rclone, fs::Permissions::from_mode(0o755)).unwrap();
        let config = DiskUsageConfig {
            roots: vec![root],
            remotes: vec!["slow:".into()],
            rclone,
            snapshot_dir,
            pause_io_pressure: 101,
            stop_io_pressure: 102,
            ..Default::default()
        };
        run(&config).unwrap();
    }

    #[test]
    fn paths_are_found_in_units_and_command_lines() {
        assert_eq!(
            mentioned(b"ExecStart=/opt/a/bin/x --dir=/srv/b/ word\0/c"),
            ["/opt/a/bin/x", "/srv/b", "/c"]
        );
    }

    #[test]
    fn checkpoints_at_start_and_at_the_interval() {
        for (first, elapsed, expected) in [
            (true, 0, true),
            (false, 0, false),
            (false, 29, false),
            (false, 30, true),
        ] {
            assert_eq!(
                checkpoint_due(first, Duration::from_secs(elapsed)),
                expected
            );
        }
    }

    #[test]
    fn interrupted_walk_resumes_and_publishes_indexed_folder_pages() {
        use super::super::tool::{answer, Question};
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("disk");
        fs::create_dir_all(root.join("logs")).unwrap();
        fs::write(root.join("logs/old.log"), vec![1u8; 64 << 10]).unwrap();
        fs::write(root.join("notes"), vec![1u8; 128 << 10]).unwrap();
        let config = DiskUsageConfig {
            roots: vec![root.clone()],
            snapshot_dir: temp.path().join("out"),
            min_kib: 0,
            ..Default::default()
        };
        fs::create_dir_all(&config.snapshot_dir).unwrap();
        let input = globs(&[]).unwrap();
        let path = root.to_str().unwrap();
        let page = |offset| Question {
            path: Some(path.into()),
            limit: Some(1),
            offset,
            ..Default::default()
        };
        assert!(scan_local(&config, &root, &input, 100, || false, 1).is_err());
        assert!(answer(&config, &page(0), 110).unwrap()["measured"]["age_seconds"].is_null());
        scan_local(&config, &root, &input, 120, || true, 1).unwrap();
        let first = answer(&config, &page(0), i64::MAX).unwrap();
        assert_eq!(first["measured"]["started_at"], 100);
        assert!(first["measured"]["age_seconds"].is_number());
        assert_eq!(first["folder"]["file_count"], 2);
        assert_eq!(first["folder"]["next_offset"], 1);
        assert_eq!(
            first["folder"]["children"][0]["path"],
            format!("{path}/notes")
        );
        let second = answer(&config, &page(1), i64::MAX).unwrap();
        assert_eq!(second["folder"]["children"][0]["kind"], "log");
        assert_eq!(second["folder"]["children"][0]["file_count"], 1);
        assert!(second["folder"]["children"][0]["changed_at"].is_number());
        assert!(
            second["folder"]["children"][0]["allocated_bytes"]
                .as_u64()
                .unwrap()
                >= 64 << 10
        );
        assert!(second["folder"]["next_offset"].is_null());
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
        let header = indexed::Reader::open(&snapshot::file_for(&config.snapshot_dir, &root))
            .unwrap()
            .unwrap()
            .header_with_candidates()
            .unwrap();
        assert_eq!(header.candidates.len(), 1);
        assert_eq!(header.candidates[0].kind, Kind::Dependencies);
    }
}

//! Linux inotify admission. Nonrecursive registrations cost at most one mark.
use super::{visit_watch_pages, BackgroundIo, IndexSnapshot, SourcePolicy, StartupWatch};
mod startup_attachment;
use globset::GlobSet;
use notify::{ErrorKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, Metadata},
    io::{self, BufRead, BufReader},
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
    path::{Path, PathBuf},
    sync::{mpsc, RwLock},
    time::{Duration, Instant},
};

const SAMPLE_INTERVAL: Duration = Duration::from_secs(60);

fn allowance(limit: usize, others: usize, percent: u8) -> usize {
    ((limit.saturating_sub(others) as u128 * u128::from(percent.min(100))) / 100) as usize
}

fn is_watch_row(line: &[u8]) -> bool {
    line.starts_with(b"inotify wd:")
}

fn effective_uid(status: &str) -> Option<u32> {
    status.lines().find_map(|line| {
        line.strip_prefix("Uid:")?
            .split_whitespace()
            .nth(1)?
            .parse()
            .ok()
    })
}

fn observed_allowance(percent: u8) -> io::Result<usize> {
    let limit = fs::read_to_string("/proc/sys/fs/inotify/max_user_watches")?
        .trim()
        .parse::<usize>()
        .map_err(io::Error::other)?;
    let own_pid = std::process::id();
    let uid = unsafe { libc::geteuid() };
    let mut others = 0usize;
    // procfs is a best-effort snapshot. Duplicated/inherited FDs can overcount;
    // processes hidden by permissions and concurrent allocations can undercount.
    for entry in fs::read_dir("/proc")?.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        let proc = entry.path();
        if pid == own_pid
            || fs::read_to_string(proc.join("status"))
                .ok()
                .as_deref()
                .and_then(effective_uid)
                != Some(uid)
        {
            continue;
        }
        let Ok(fds) = fs::read_dir(proc.join("fd")) else {
            continue;
        };
        for fd in fds.flatten() {
            if !fs::read_link(fd.path()).is_ok_and(|link| {
                matches!(
                    link.as_os_str().as_bytes(),
                    b"anon_inode:inotify" | b"anon_inode:[inotify]"
                )
            }) {
                continue;
            }
            let Ok(file) = File::open(proc.join("fdinfo").join(fd.file_name())) else {
                continue;
            };
            let mut reader = BufReader::new(file);
            let mut line = Vec::new();
            while reader.read_until(b'\n', &mut line).is_ok_and(|n| n > 0) {
                others += usize::from(is_watch_row(&line));
                if others >= limit {
                    return Ok(0);
                }
                line.clear();
            }
        }
    }
    Ok(allowance(limit, others, percent))
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Priority {
    root: bool,
    ordinary: bool,
    modified: (i64, i64),
}

fn priority(relative: &Path, modified: (i64, i64)) -> Priority {
    let cold = relative.iter().any(|name| {
        matches!(
            name.as_bytes(),
            b"archive" | b"archives" | b"node_modules" | b"vendor" | b".venv" | b"target"
        )
    });
    Priority {
        root: relative.as_os_str().is_empty(),
        ordinary: !cold,
        modified,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Identity(u64, u64);

type Ranked = BTreeSet<(Priority, PathBuf, Identity)>;
type Active = BTreeMap<PathBuf, (Priority, Identity)>;

fn keep_best(ranked: &mut Ranked, entry: (Priority, PathBuf, Identity), limit: usize) {
    if limit > 0 && (ranked.len() < limit || ranked.first().is_some_and(|first| &entry > first)) {
        ranked.insert(entry);
        if ranked.len() > limit {
            ranked.pop_first();
        }
    }
}

fn capacity_error(error: &notify::ErrorKind) -> bool {
    matches!(error, ErrorKind::MaxFilesWatch)
        || matches!(error, ErrorKind::Io(e) if e.raw_os_error() == Some(libc::ENOSPC))
}

fn already_removed(error: &ErrorKind) -> bool {
    matches!(error, ErrorKind::WatchNotFound)
        // The kernel automatically drops marks for deleted directories.
        || matches!(error, ErrorKind::Io(e) if e.raw_os_error() == Some(libc::EINVAL))
}

fn owning_root<'a>(roots: &BTreeSet<PathBuf>, path: &'a Path) -> Option<&'a Path> {
    path.ancestors().find(|ancestor| roots.contains(*ancestor))
}

fn should_visit(
    path: &Path,
    root: &Path,
    roots: &BTreeSet<PathBuf>,
    source: Option<&SourcePolicy>,
) -> bool {
    (path == root || !roots.contains(path))
        && source.is_none_or(|policy| policy.directories.contains(path))
}

fn coverage(gaps: usize, watched: usize, total: usize) -> &'static str {
    if gaps > 0 {
        "partial"
    } else if watched < total {
        "watch-and-scan"
    } else {
        "complete"
    }
}

fn obsolete(active: &Active, desired: &Active) -> Vec<PathBuf> {
    active
        .iter()
        .filter(|(p, (_, id))| desired.get(*p).is_none_or(|(_, wanted)| wanted != id))
        .map(|(p, _)| p.clone())
        .collect()
}

fn entry(path: &Path, root: &Path, meta: &Metadata) -> (Priority, Identity) {
    (
        priority(
            path.strip_prefix(root).unwrap_or(path),
            (meta.mtime(), meta.mtime_nsec()),
        ),
        Identity(meta.dev(), meta.ino()),
    )
}

fn drop_lowest(active: &Active, budget: usize) -> Vec<PathBuf> {
    let count = active.len().saturating_sub(budget);
    if count == 0 {
        return Vec::new();
    }
    let mut ranked: Vec<_> = active
        .iter()
        .map(|(path, (rank, _))| (rank, path))
        .collect();
    ranked.sort_unstable();
    ranked
        .into_iter()
        .take(count)
        .map(|(_, path)| path.clone())
        .collect()
}

fn inventory(
    roots: &BTreeSet<PathBuf>,
    excludes: &GlobSet,
    source: Option<&SourcePolicy>,
    limit: usize,
    io: Option<&BackgroundIo>,
    mut startup: Option<&mut StartupWatch<'_>>,
    mut discovered: impl FnMut(usize, &Path, Priority, Identity),
) -> (Ranked, usize, usize) {
    let mut ranked = Ranked::new();
    let mut total = 0;
    let mut gaps = 0;
    for root in roots {
        let failures = visit_watch_pages(
            root,
            root,
            excludes,
            &mut |path, meta| {
                if !should_visit(path, root, roots, source) {
                    return Ok(false);
                }
                total += 1;
                if total % 256 == 0 {
                    crate::rebuild_guard::yield_scan();
                }
                if limit != 0 {
                    let (rank, id) = entry(path, root, meta);
                    discovered(total, path, rank, id);
                    keep_best(&mut ranked, (rank, path.to_path_buf(), id), limit);
                }
                Ok(true)
            },
            256,
            io,
            startup.as_deref_mut(),
        );
        gaps += failures.len();
    }
    (ranked, total, gaps)
}

fn remove(watcher: &mut RecommendedWatcher, active: &mut Active, path: &Path) -> bool {
    match watcher.unwatch(path) {
        Ok(()) => (),
        Err(e) if already_removed(&e.kind) => (),
        Err(_) => return false,
    }
    active.remove(path);
    true
}

fn register(
    watcher: &mut RecommendedWatcher,
    active: &mut Active,
    path: PathBuf,
    entry: (Priority, Identity),
) -> bool {
    match watcher.watch(&path, RecursiveMode::NonRecursive) {
        Ok(()) => {
            active.insert(path, entry);
        }
        Err(e) if capacity_error(&e.kind) => return false,
        Err(_) => (), // The regular scan retains responsibility for this path.
    }
    true
}

fn publish(
    state: &RwLock<IndexSnapshot>,
    budget: usize,
    watched: usize,
    total: usize,
    gaps: usize,
) {
    if let Ok(mut snapshot) = state.write() {
        let status = &mut snapshot.maintenance;
        status.watch_budget = Some(budget);
        status.watched_folders = Some(watched);
        status.scanned_folders = Some(total.saturating_sub(watched));
        status.inaccessible_paths = gaps;
        status.record_watch_coverage(coverage(gaps, watched, total));
    }
}

pub(super) struct Settings<'a> {
    pub(super) roots: Vec<PathBuf>,
    pub(super) excludes: GlobSet,
    pub(super) source: Option<&'a SourcePolicy>,
    pub(super) state: &'a RwLock<IndexSnapshot>,
    pub(super) percent: u8,
    pub(super) scan_interval_ms: u64,
    pub(super) io: &'a BackgroundIo,
}

pub(super) fn run<'a>(
    mut watcher: RecommendedWatcher,
    events: mpsc::Receiver<PathBuf>,
    settings: Settings<'_>,
    load_startup: impl FnOnce() -> Option<StartupWatch<'a>>,
    finish_startup: impl FnOnce(bool, Option<StartupWatch<'a>>, bool),
) {
    let Settings {
        roots,
        excludes,
        source,
        state,
        percent,
        scan_interval_ms,
        io,
    } = settings;
    let mut finish_startup = Some(finish_startup);
    let mut load_startup = Some(load_startup);
    let mut startup = None;
    // Inventory and watch attachment must not race the first full scan.
    // Wait for PSI before touching the source tree or taking a watch census.
    io.wait_for_pressure();
    let roots: BTreeSet<_> = roots.into_iter().collect();
    let mut active = Active::new();
    let (mut budget, mut total, mut gaps) = (0, 0, 0);
    let mut next_sample = Instant::now();
    let mut next_inventory = next_sample;
    let inventory_interval = Duration::from_millis(scan_interval_ms)
        .clamp(SAMPLE_INTERVAL, Duration::from_secs(7 * 24 * 60 * 60));
    let mut saturated = false;
    loop {
        if Instant::now() >= next_sample {
            budget = observed_allowance(percent).unwrap_or(0);
            next_sample = Instant::now() + SAMPLE_INTERVAL;
            saturated = false;
            for path in drop_lowest(&active, budget) {
                if !remove(&mut watcher, &mut active, &path) {
                    // Closing the watcher releases all marks if removal can't be confirmed.
                    drop(watcher);
                    publish(state, budget, 0, total, gaps);
                    return;
                }
            }
            if total != 0 {
                publish(state, budget, active.len(), total, gaps);
            }
        }

        if Instant::now() >= next_inventory {
            // Attach roots before even loading the paced listing cache. As
            // inventory discovers more directories, attach provisional marks
            // without waiting for the final rank order or publishing complete.
            let initial = finish_startup.is_some();
            let limit = budget;
            let (ranked, count, inaccessible, audit_since, lost) = {
                let mut progress = startup_attachment::Progress {
                    watcher: &mut watcher,
                    active: &mut active,
                    budget: &mut budget,
                    saturated: &mut saturated,
                    next_sample: &mut next_sample,
                    limit,
                    percent,
                    state,
                    io,
                    lost: false,
                };
                if let Some(load) = load_startup.take() {
                    progress.roots(&roots, &excludes, source);
                    startup = load();
                }
                let audit_since = startup.as_mut().and_then(|s| s.audit_since.take());
                let (ranked, count, inaccessible) = inventory(
                    &roots,
                    &excludes,
                    source,
                    limit,
                    Some(io),
                    startup.as_mut(),
                    |_, path, rank, id| {
                        if initial {
                            progress.attach(path, rank, id);
                        }
                    },
                );
                (ranked, count, inaccessible, audit_since, progress.lost)
            };
            if lost {
                drop(watcher);
                startup_attachment::publish_partial(state, budget, 0);
                if let Some(finish) = finish_startup.take() {
                    finish(true, None, false);
                }
                return;
            }
            (total, gaps) = (count, inaccessible);
            // Inventory can take a while; re-sample before making new allocations.
            budget = observed_allowance(percent).unwrap_or(0).min(budget);
            let desired: Active = ranked
                .iter()
                .rev()
                .take(budget)
                .map(|(rank, p, id)| (p.clone(), (*rank, *id)))
                .collect();
            // Remove first: a rebalance never temporarily exceeds the limit.
            for path in obsolete(&active, &desired) {
                if !remove(&mut watcher, &mut active, &path) {
                    drop(watcher);
                    publish(state, budget, 0, total, gaps);
                    return;
                }
            }
            saturated = false;
            for (rank, path, id) in ranked.into_iter().rev().take(budget) {
                if active.contains_key(&path) {
                    active.insert(path, (rank, id));
                } else {
                    io.metadata();
                    if !register(&mut watcher, &mut active, path, (rank, id)) {
                        // Another process may have acquired watches since the census.
                        saturated = true;
                        break;
                    }
                }
            }
            if let Some(finish) = finish_startup.take() {
                let mut refresh_cache = false;
                if let (Some(s), Some(since)) = (startup.as_mut(), audit_since) {
                    refresh_cache = s.previous.changed();
                    s.previous = std::mem::take(&mut s.discovered);
                    s.audit_since = Some(since);
                    for root in &roots {
                        let failures = visit_watch_pages(
                            root,
                            root,
                            &excludes,
                            &mut |path, _| Ok(should_visit(path, root, &roots, source)),
                            256,
                            Some(io),
                            Some(s),
                        );
                        s.dirty |= !failures.is_empty();
                    }
                }
                finish(
                    gaps > 0 || startup.as_ref().is_some_and(|s| s.dirty),
                    startup.take(),
                    refresh_cache,
                );
            }
            publish(state, budget, active.len(), total, gaps);
            next_inventory = Instant::now() + inventory_interval;
        }

        let wait = next_sample
            .min(next_inventory)
            .saturating_duration_since(Instant::now());
        let path = match events.recv_timeout(wait) {
            Ok(path) => path,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        };
        // A moved-in tree may already have children. Admit them only while
        // there is room; the durable event intake also indexes the new subtree.
        if let Some(root) = owning_root(&roots, &path) {
            let mut lost_watcher = false;
            let before = active.len();
            visit_watch_pages(
                &path,
                root,
                &excludes,
                &mut |path, meta| {
                    if lost_watcher
                        || saturated
                        || active.len() >= budget
                        || !should_visit(path, root, &roots, source)
                    {
                        return Ok(false);
                    }
                    let candidate = entry(path, root, meta);
                    if let Some(&(_, old_id)) = active.get(path) {
                        if old_id == candidate.1 {
                            return Ok(true);
                        }
                        if !remove(&mut watcher, &mut active, path) {
                            lost_watcher = true;
                            return Ok(false);
                        }
                    }
                    saturated = !register(&mut watcher, &mut active, path.to_owned(), candidate);
                    Ok(!saturated)
                },
                256,
                Some(io),
                None,
            );
            if lost_watcher {
                drop(watcher);
                publish(state, budget, 0, total, gaps);
                return;
            }
            if active.len() != before {
                total = total.max(active.len());
                publish(state, budget, active.len(), total, gaps);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watch_budget_leaves_room() {
        for (limit, others, percent, expected) in [
            (1_048_576, 0, 50, 524_288),
            (1_048_576, 48_576, 50, 500_000),
            (10, 9, 50, 0),
            (10, 11, 50, 0),
            (10, 4, 200, 6),
            (10, 0, 0, 0),
        ] {
            assert_eq!(allowance(limit, others, percent), expected);
        }
        for (text, expected) in [
            ("Name:\tgrepmesh\nUid:\t0\t1000\t0\t0\n", Some(1000)),
            ("Uid: not-a-uid", None),
            ("Gid: 1000", None),
        ] {
            assert_eq!(effective_uid(text), expected);
        }
        assert!(is_watch_row(b"inotify wd:1 ino:10"));
        assert!(!is_watch_row(b"ino:1"));
        assert!(!is_watch_row(b"inotify other"));
        assert!(capacity_error(&ErrorKind::MaxFilesWatch));
        assert!(capacity_error(&ErrorKind::Io(
            io::Error::from_raw_os_error(libc::ENOSPC)
        )));
        assert!(!capacity_error(&ErrorKind::WatchNotFound));

        let mut ranked = Ranked::new();
        for (name, mtime) in [
            ("active", 500),
            ("archive/2026", 800),
            ("old-worktree", 100),
            ("", 0),
        ] {
            let path = PathBuf::from(name);
            keep_best(
                &mut ranked,
                (priority(&path, (mtime, 0)), path, Identity(0, 0)),
                2,
            );
        }
        assert_eq!(
            ranked
                .into_iter()
                .rev()
                .map(|(_, p, _)| p)
                .collect::<Vec<_>>(),
            [PathBuf::new(), PathBuf::from("active")]
        );
    }

    #[test]
    fn watch_budget_leaves_room_when_coverage_changes() {
        let root = PathBuf::from("/root");
        let nested = root.join("nested");
        let roots = BTreeSet::from([root.clone(), nested.clone()]);
        assert_eq!(
            owning_root(&roots, &nested.join("child")),
            Some(nested.as_path())
        );
        assert!(!should_visit(&nested, &root, &roots, None));
        assert!(should_visit(&nested, &nested, &roots, None));
        for (gaps, watched, total, expected) in [
            (0, 0, 0, "complete"),
            (0, 2, 2, "complete"),
            (0, 1, 2, "watch-and-scan"),
            (1, 1, 2, "partial"),
        ] {
            assert_eq!(coverage(gaps, watched, total), expected);
        }
        let hot = priority(Path::new("active"), (5, 0));
        let cold = priority(Path::new("archive"), (50, 0));
        let active = Active::from([
            (root.clone(), (hot, Identity(0, 1))),
            (nested.clone(), (cold, Identity(0, 2))),
        ]);
        assert_eq!(drop_lowest(&active, 1), [nested.clone()]);
        assert!(drop_lowest(&active, 2).is_empty());
        assert!(obsolete(&active, &active).is_empty());
        assert_eq!(
            obsolete(
                &active,
                &Active::from([
                    (root.clone(), (hot, Identity(0, 1))),
                    (nested.clone(), (cold, Identity(0, 3))),
                ])
            ),
            [nested]
        );
        assert!(already_removed(&ErrorKind::WatchNotFound));
        assert!(already_removed(&ErrorKind::Io(
            io::Error::from_raw_os_error(libc::EINVAL)
        )));
        assert!(!already_removed(&ErrorKind::MaxFilesWatch));
    }

    #[test]
    fn watch_budget_leaves_room_with_watch_and_scan_updates() {
        use super::super::{rebuild_index, reconcile_event_paths, PersistentIndex, RebuildState};
        use std::sync::Arc;

        let fixture = tempfile::tempdir().unwrap();
        let base = fixture.path().canonicalize().unwrap();
        let root = base.join("root");
        let hot = root.join("active");
        let cold = root.join("archive");
        fs::create_dir_all(&hot).unwrap();
        fs::create_dir(&cold).unwrap();
        let warm_file = hot.join("one.txt");
        let cold_file = cold.join("two.txt");
        fs::write(&warm_file, "original warm").unwrap();
        fs::write(&cold_file, "original cold").unwrap();

        let roots = BTreeMap::from([("local".into(), vec![root.clone()])]);
        let budget = allowance(6, 2, 50);
        let (ranked, total, gaps) = inventory(
            &BTreeSet::from([root]),
            &GlobSet::default(),
            None,
            budget,
            None,
            None,
            |_, _, _, _| {},
        );
        let (send, receive) = mpsc::channel();
        let mut watcher =
            notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
                if let Ok(event) = event {
                    if matches!(
                        event.kind,
                        notify::EventKind::Access(notify::event::AccessKind::Close(
                            notify::event::AccessMode::Write
                        ))
                    ) {
                        let _ = send.send(event.paths);
                    }
                }
            })
            .unwrap();
        let mut active = Active::new();
        for (rank, path, id) in ranked.into_iter().rev() {
            assert!(register(&mut watcher, &mut active, path, (rank, id)));
        }
        assert_eq!(active.len(), budget);
        assert!(active.contains_key(&hot));
        assert!(!active.contains_key(&cold));

        let state = Arc::new(RwLock::new(IndexSnapshot::default()));
        publish(&state, budget, active.len(), total, gaps);
        let status = state.read().unwrap().maintenance.clone();
        assert_eq!(
            (status.watched_folders, status.scanned_folders),
            (Some(2), Some(1))
        );

        let index = PersistentIndex::open(base.join("index.sqlite")).unwrap();
        let candidates = Arc::new(RwLock::new(BTreeMap::new()));
        let ready = Arc::new(RwLock::new(BTreeSet::new()));
        let config = crate::config::IndexActivityConfig::default();
        let scan = |serving_existing| {
            rebuild_index(
                &roots,
                &[],
                1024,
                None,
                None,
                &config,
                RebuildState {
                    snapshot: &state,
                    candidates: &candidates,
                    ready_roots: &ready,
                    persistent: Some(&index),
                    serving_existing,
                    background_io: index.background_io.as_deref(),
                },
                None,
                &mut 0,
            )
        };
        assert!(scan(false));
        fs::write(&warm_file, "warmedtoken").unwrap();
        fs::write(&cold_file, "cooledtoken").unwrap();
        // Synchronize on the actual close-write event; the timeout only bounds failure.
        let paths = receive.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(paths, [warm_file.clone()]);
        reconcile_event_paths(
            &paths.into_iter().collect(),
            &BTreeMap::new(),
            &roots,
            &[],
            &config,
            &mut BTreeMap::new(),
            &state,
            1024,
            None,
            None,
            &index,
            None,
            None,
        );
        assert_eq!(index.candidates("warmedtoken").unwrap(), [warm_file]);
        assert!(index.candidates("cooledtoken").unwrap().is_empty());
        assert!(scan(true));
        assert_eq!(index.candidates("cooledtoken").unwrap(), [cold_file]);
    }
}

#[cfg(test)]
mod startup_tests;

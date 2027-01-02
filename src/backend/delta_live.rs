//! Only a completed, same-snapshot exact search can rule out a current file.
//! Inventory and live reads are bounded in flight; unreadable inventory is partial.

use super::*;
use crate::{index::LiveIndexCoverage, live_args::inventory_args};
use std::{
    io::{self, ErrorKind, Write},
    sync::Arc,
};

#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, FromRawFd, RawFd};

pub(super) fn delta_live_eligible(query: &str, mode: &SearchMode, globs: &[String]) -> bool {
    cfg!(target_os = "linux")
        && matches!(mode, SearchMode::Literal | SearchMode::Ranked)
        && globs.is_empty()
        && query.len() >= 3
        && query.bytes().all(|b| matches!(b, b' '..=b'~'))
}

#[cfg(unix)]
fn inventory_path(bytes: Vec<u8>) -> PathBuf {
    use std::os::unix::ffi::OsStringExt;
    std::ffi::OsString::from_vec(bytes).into()
}

#[cfg(not(unix))]
fn inventory_path(bytes: Vec<u8>) -> PathBuf {
    PathBuf::from(String::from_utf8_lossy(&bytes).into_owned())
}

// Bound inventory memory and the number of descriptors held by each lane.
// Leave argv headroom for the executable, fixed flags and inherited environment.
const BATCH_FILES: usize = 128;
const INVENTORY_BATCH_BYTES: usize = 64 * 1024;
const FILE_ARGV_BYTES: usize = 64 * 1024;

fn argv_batch_len<'a>(args: impl IntoIterator<Item = &'a str>, mut bytes: usize) -> usize {
    args.into_iter()
        .take_while(|arg| {
            let cost = arg.len() + 1 + std::mem::size_of::<*const u8>();
            if let Some(left) = bytes.checked_sub(cost) {
                bytes = left;
                true
            } else {
                false
            }
        })
        .count()
}

pub(super) struct PinnedFile {
    pub(super) path: PathBuf,
    pub(super) arg: String,
    #[cfg(target_os = "linux")]
    handle: Arc<fs::File>,
}

impl PinnedFile {
    pub(super) async fn open_context(&self) -> Result<tokio::fs::File> {
        #[cfg(target_os = "linux")]
        {
            let handle = self.handle.clone();
            let arg = self.arg.clone();
            // The blocking open can outlive a cancelled context future. Keep
            // the fd pinned until the actual open has finished.
            let file = tokio::task::spawn_blocking(move || {
                let file = fs::File::open(arg);
                drop(handle);
                file
            })
            .await??;
            Ok(tokio::fs::File::from_std(file))
        }
        #[cfg(not(target_os = "linux"))]
        {
            Err(io::Error::from(ErrorKind::Unsupported).into())
        }
    }
}

#[cfg(target_os = "linux")]
fn pin_at(dir: RawFd, path: &Path, flags: i32, resolve: u64) -> io::Result<fs::File> {
    use std::os::unix::ffi::OsStrExt;

    let name = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    let mut how: libc::open_how = unsafe { std::mem::zeroed() };
    how.flags = (libc::O_PATH | libc::O_CLOEXEC | flags) as u64;
    how.resolve = libc::RESOLVE_NO_SYMLINKS | resolve;
    // SAFETY: name and how are initialized and live for the syscall; on
    // success the returned descriptor is new and owned by this adapter.
    let fd = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            dir,
            name.as_ptr(),
            &how,
            std::mem::size_of_val(&how),
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { fs::File::from_raw_fd(fd as RawFd) })
}

#[cfg(target_os = "linux")]
fn pin_root(path: &Path) -> io::Result<fs::File> {
    pin_at(libc::AT_FDCWD, path, libc::O_DIRECTORY, 0)
}

#[cfg(not(target_os = "linux"))]
fn pin_root(_path: &Path) -> io::Result<fs::File> {
    Err(ErrorKind::Unsupported.into())
}

fn tree_fallback_for_pin_error(raw: Option<i32>) -> bool {
    #[cfg(target_os = "linux")]
    {
        // A missing or blocked openat2 is a capability failure, not an
        // inventory result. Never fall back on path failures such as ELOOP.
        matches!(raw, Some(libc::ENOSYS | libc::EPERM | libc::EINVAL))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = raw;
        false
    }
}

#[cfg(target_os = "linux")]
fn pin_member(root: &fs::File, relative: &Path) -> io::Result<fs::File> {
    pin_at(
        root.as_raw_fd(),
        relative,
        0,
        libc::RESOLVE_BENEATH | libc::RESOLVE_NO_XDEV,
    )
}

#[cfg(not(target_os = "linux"))]
fn pin_member(_root: &fs::File, _relative: &Path) -> io::Result<fs::File> {
    Err(ErrorKind::Unsupported.into())
}

#[cfg(target_os = "linux")]
fn inventory_cwd(command: &mut TokioCommand, root: Arc<fs::File>) {
    // SAFETY: the child performs only fchdir on the owned descriptor. The
    // parent keeps the object alive through spawn; executing rg closes it.
    unsafe {
        command.pre_exec(move || {
            if libc::fchdir(root.as_raw_fd()) == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

#[cfg(not(target_os = "linux"))]
fn inventory_cwd(_command: &mut TokioCommand, _root: Arc<fs::File>) {}

pub(super) fn pass_pinned_files(command: &mut TokioCommand, files: &[PinnedFile]) {
    command.args(files.iter().map(|file| &file.arg));
    #[cfg(target_os = "linux")]
    {
        let fds: Vec<_> = files.iter().map(|file| file.handle.as_raw_fd()).collect();
        // SAFETY: all descriptors are owned by files through spawn. Only the
        // child's copies lose CLOEXEC, so concurrent spawns cannot inherit them.
        // No allocation or locks in the child.
        unsafe {
            command.pre_exec(move || {
                for &fd in &fds {
                    if libc::fcntl(fd, libc::F_SETFD, 0) == -1 {
                        return Err(io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
    }
}

fn inventory_batch_limit(index_finished: bool) -> usize {
    if index_finished {
        BATCH_FILES
    } else {
        // Recheck the channel before dispatching more bodies. In flight, a
        // small batch keeps a late snapshot from sitting behind a large read.
        // This is a batch size, not a cutoff on the number of paths searched.
        32
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn scan_uncovered(
    read_budget: &live_read_budget::Budget,
    host_id: &str,
    root: &Path,
    query: &str,
    context_lines: usize,
    mode: &SearchMode,
    path_globs: &[String],
    exclude_globs: &[String],
    archived: &BTreeSet<PathBuf>,
    threads: usize,
    max_file_bytes: u64,
    max_output_bytes: usize,
    deadline: Instant,
    sender: tokio::sync::mpsc::Sender<SearchHit>,
    mut coverage_receiver: tokio::sync::oneshot::Receiver<Option<LiveIndexCoverage>>,
) -> Result<SearchOutcome> {
    if let Some(stop) = read_budget.stop_reason() {
        return Ok(stop.mark(SearchOutcome::default()));
    }
    let root_handle = match pin_root(root) {
        Ok(handle) => Arc::new(handle),
        Err(error) if tree_fallback_for_pin_error(error.raw_os_error()) => {
            return run_live_rg(
                read_budget,
                host_id,
                root,
                query,
                context_lines,
                mode,
                path_globs,
                exclude_globs,
                Target::Tree,
                archived,
                threads,
                max_file_bytes,
                max_output_bytes,
                deadline,
                sender,
            )
            .await;
        }
        Err(error) => {
            return Err(error).with_context(|| format!("pin live search root {}", root.display()));
        }
    };
    let mut command = rg_command().context("live rg unavailable: ripgrep missing")?;
    let archive_config = crate::live_args::archive_globs(root, archived, path_globs, exclude_globs)
        .map_err(anyhow::Error::msg)?;
    let mut config_file = None;
    if let Some(config) = archive_config {
        let mut file = tempfile::NamedTempFile::new().context("create live inventory config")?;
        file.write_all(config.as_bytes())
            .context("write live inventory config")?;
        command.env("RIPGREP_CONFIG_PATH", file.path());
        config_file = Some(file);
    }
    let (path_globs, exclude_globs) = if config_file.is_some() {
        (&[][..], &[][..])
    } else {
        (path_globs, exclude_globs)
    };
    inventory_cwd(&mut command, root_handle.clone());
    let mut child = command
        .args(inventory_args(
            path_globs,
            exclude_globs,
            threads,
            max_file_bytes,
        ))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .context("start live file inventory")?;
    let mut names = BufReader::new(
        child
            .stdout
            .take()
            .context("live inventory has no stdout")?,
    );
    let mut coverage = None;
    let mut remaining = max_output_bytes;
    let mut result = SearchOutcome::default();
    loop {
        if let Some(stop) = read_budget.stop_reason() {
            return Ok(stop.mark(result));
        }
        let mut paths = Vec::new();
        let mut bytes = 0;
        let mut eof = false;
        let max_files = inventory_batch_limit(coverage_receiver.is_terminated());
        while paths.len() < max_files && bytes < INVENTORY_BATCH_BYTES {
            let mut name = Vec::new();
            if tokio::time::timeout_at(deadline, names.read_until(0, &mut name))
                .await
                .context("live file inventory timed out")??
                == 0
            {
                eof = true;
                break;
            }
            bytes += name.len();
            if name.pop() != Some(0) {
                anyhow::bail!("incomplete path in live file inventory");
            }
            let path = inventory_path(name);
            let path = path.strip_prefix(".").unwrap_or(&path);
            anyhow::ensure!(
                path.components()
                    .all(|part| matches!(part, std::path::Component::Normal(_))),
                "unexpected path in live file inventory"
            );
            paths.push(path.to_path_buf());
            // Search the paths we have instead of waiting for the walker to
            // find enough paths to fill a batch.
            if !names.buffer().contains(&0) {
                break;
            }
        }
        if !paths.is_empty() {
            // Coverage is an optimization, not a prerequisite for live hits.
            // If it arrives late, use it for the batches we haven't searched.
            let ready = coverage_receiver.try_recv().ok().flatten();
            let root_owned = root.to_path_buf();
            let pinned_root = root_handle.clone();
            let files;
            let incomplete;
            (coverage, files, incomplete) = tokio::task::spawn_blocking(move || {
                if let Some(snapshot) = ready {
                    snapshot.set_deadline(deadline.into_std());
                    coverage = Some(snapshot);
                }
                let (files, incomplete) = uncovered_files(
                    coverage.as_ref(),
                    &root_owned,
                    &pinned_root,
                    paths,
                    deadline,
                    max_file_bytes,
                );
                (coverage, files, incomplete)
            })
            .await?;
            if incomplete {
                result.partial = true;
                result.partial_error = Some("some inventoried paths could not be verified".into());
            }
            anyhow::ensure!(Instant::now() < deadline, "live file inventory timed out");
            let mut rest = files.as_slice();
            while !rest.is_empty() {
                let take =
                    argv_batch_len(rest.iter().map(|file| file.arg.as_str()), FILE_ARGV_BYTES);
                anyhow::ensure!(take != 0, "live search file argument exceeds argv budget");
                let (batch, tail) = rest.split_at(take);
                rest = tail;
                let (page, read) = run_live_rg_counted(
                    read_budget,
                    host_id,
                    root,
                    query,
                    context_lines,
                    mode,
                    &[],
                    &[],
                    Target::InventoryFiles,
                    archived,
                    threads,
                    max_file_bytes,
                    remaining,
                    deadline,
                    sender.clone(),
                    batch,
                )
                .await?;
                remaining = remaining.saturating_sub(read);
                if read_budget.stop_reason().is_some() && page.truncated {
                    return Ok(page);
                }
                if page.partial {
                    result.partial = true;
                    result.partial_error = page.partial_error.clone();
                }
                if page.truncated || (max_output_bytes != 0 && remaining == 0) {
                    return Ok(SearchOutcome {
                        partial: true,
                        partial_error: Some("live rg output budget left paths unsearched".into()),
                        ..page
                    });
                }
            }
        }
        if eof {
            break;
        }
    }
    let status = tokio::time::timeout_at(deadline, child.wait())
        .await
        .context("live file inventory timed out")??;
    anyhow::ensure!(
        status.success() || status.code() == Some(1),
        "live file inventory incomplete: {status}"
    );
    Ok(result)
}

#[derive(Clone, Copy, Debug)]
enum FileObservation {
    Pending,
    Metadata(Result<Option<u64>, ErrorKind>),
    NegativeCoverage(bool),
}

#[derive(Debug, PartialEq, Eq)]
enum FileDecision {
    Stop,
    Pin,
    CheckCoverage,
    Skip,
    Search,
    Incomplete,
}

fn select_file(
    time_left: Duration,
    max_file_bytes: u64,
    observation: FileObservation,
) -> FileDecision {
    use FileDecision::*;
    use FileObservation::*;

    if time_left.is_zero() {
        return Stop;
    }
    match observation {
        Pending => Pin,
        Metadata(Err(ErrorKind::NotFound | ErrorKind::NotADirectory)) => Skip,
        Metadata(Err(_)) => Incomplete,
        Metadata(Ok(Some(bytes))) if max_file_bytes == 0 || bytes <= max_file_bytes => {
            CheckCoverage
        }
        Metadata(Ok(_)) | NegativeCoverage(true) => Skip,
        NegativeCoverage(false) => Search,
    }
}

fn pin_error_kind(raw: Option<i32>, kind: ErrorKind) -> ErrorKind {
    #[cfg(target_os = "linux")]
    if raw == Some(libc::ELOOP) {
        // A symlink was not eligible for the inventory in the first place.
        return ErrorKind::NotFound;
    }
    let _ = raw;
    kind
}

fn uncovered_files(
    coverage: Option<&LiveIndexCoverage>,
    root: &Path,
    root_handle: &fs::File,
    files: Vec<PathBuf>,
    deadline: Instant,
    max_file_bytes: u64,
) -> (Vec<PinnedFile>, bool) {
    let mut remaining = Vec::new();
    let mut incomplete = false;
    for relative in files {
        let path = root.join(&relative);
        let mut observation = FileObservation::Pending;
        let mut pinned: Option<(fs::File, fs::Metadata)> = None;
        loop {
            match select_file(
                deadline.saturating_duration_since(Instant::now()),
                max_file_bytes,
                observation,
            ) {
                FileDecision::Stop => return (remaining, true),
                FileDecision::Skip => break,
                FileDecision::Incomplete => {
                    incomplete = true;
                    break;
                }
                FileDecision::Search => {
                    let (handle, _) = pinned.take().expect("after pin");
                    #[cfg(not(target_os = "linux"))]
                    let _ = handle;
                    remaining.push(PinnedFile {
                        #[cfg(target_os = "linux")]
                        arg: format!("/proc/self/fd/{}", handle.as_raw_fd()),
                        #[cfg(not(target_os = "linux"))]
                        arg: String::new(),
                        path,
                        #[cfg(target_os = "linux")]
                        handle: Arc::new(handle),
                    });
                    break;
                }
                FileDecision::Pin => {
                    let opened = pin_member(root_handle, &relative)
                        .and_then(|handle| Ok((handle.metadata()?, handle)))
                        .map_err(|error| pin_error_kind(error.raw_os_error(), error.kind()));
                    observation = match opened {
                        Ok((metadata, handle)) => {
                            let size = metadata.is_file().then(|| metadata.len());
                            pinned = Some((handle, metadata));
                            FileObservation::Metadata(Ok(size))
                        }
                        Err(kind) => FileObservation::Metadata(Err(kind)),
                    };
                }
                FileDecision::CheckCoverage => {
                    let (_, metadata) = pinned.as_ref().expect("after pin");
                    observation = FileObservation::NegativeCoverage(
                        coverage.is_some_and(|index| index.proves_no_match(root, &path, metadata)),
                    );
                }
            }
        }
    }
    (remaining, incomplete)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delta_search_requires_an_indexable_exact_literal() {
        for (query, mode, globs, eligible) in [
            ("token", SearchMode::Ranked, vec![], true),
            ("a.b", SearchMode::Literal, vec![], true),
            ("ab", SearchMode::Literal, vec![], false),
            ("a\nbc", SearchMode::Literal, vec![], false),
            ("ébc", SearchMode::Literal, vec![], false),
            ("token", SearchMode::Regex, vec![], false),
            ("token", SearchMode::CaseInsensitiveLiteral, vec![], false),
            (
                "token",
                SearchMode::Literal,
                vec!["*.txt".to_owned()],
                false,
            ),
        ] {
            assert_eq!(
                delta_live_eligible(query, &mode, &globs),
                cfg!(target_os = "linux") && eligible
            );
        }
    }

    #[test]
    fn delta_search_keeps_batches_small_while_coverage_is_pending() {
        for (index_finished, expected) in [(false, 32), (true, BATCH_FILES)] {
            assert_eq!(inventory_batch_limit(index_finished), expected);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn delta_search_only_falls_back_to_tree_for_pin_capability_errors() {
        for (error, expected) in [
            (Some(libc::ENOSYS), true),
            (Some(libc::EPERM), true),
            (Some(libc::EINVAL), true),
            (Some(libc::ELOOP), false),
            (Some(libc::EXDEV), false),
            (Some(libc::EACCES), false),
            (Some(libc::ENOENT), false),
            (None, false),
        ] {
            assert_eq!(tree_fallback_for_pin_error(error), expected, "{error:?}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn delta_search_inventory_preserves_path_bytes() {
        use std::os::unix::ffi::OsStrExt;

        for bytes in [b"./some file.txt".as_slice(), b"./deep/\xff.txt"] {
            assert_eq!(inventory_path(bytes.to_vec()).as_os_str().as_bytes(), bytes);
        }
    }

    #[cfg(not(unix))]
    #[test]
    fn delta_search_inventory_decodes_path_bytes() {
        for (bytes, expected) in [
            (b"./some file.txt".as_slice(), "./some file.txt"),
            (b"./deep/\xff.txt".as_slice(), "./deep/\u{fffd}.txt"),
        ] {
            assert_eq!(inventory_path(bytes.to_vec()), Path::new(expected));
        }
    }

    #[test]
    fn delta_search_batch_counts_actual_argv_bytes() {
        let args = ["/proc/self/fd/7", "/proc/self/fd/12345"];
        let first = args[0].len() + 1 + std::mem::size_of::<*const u8>();
        let both = args[1].len() + 1 + std::mem::size_of::<*const u8>() + first;
        for (limit, expected) in [(0, 0), (first - 1, 0), (first, 1), (both - 1, 1), (both, 2)] {
            assert_eq!(argv_batch_len(args, limit), expected, "{limit}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn delta_search_classifies_paths_outside_inventory_policy() {
        for (raw, kind, expected) in [
            (Some(libc::ELOOP), ErrorKind::Other, ErrorKind::NotFound),
            (Some(libc::EXDEV), ErrorKind::Other, ErrorKind::Other),
            (
                Some(libc::EACCES),
                ErrorKind::PermissionDenied,
                ErrorKind::PermissionDenied,
            ),
            (None, ErrorKind::Other, ErrorKind::Other),
        ] {
            assert_eq!(pin_error_kind(raw, kind), expected);
        }
    }

    #[test]
    fn delta_search_residual_file_decisions() {
        use FileDecision::*;
        use FileObservation::*;

        let time_left = Duration::from_millis(1);
        for (left, max_bytes, observation, expected) in [
            (Duration::ZERO, 10, Pending, Stop),
            (Duration::ZERO, 10, NegativeCoverage(false), Stop),
            (time_left, 10, Pending, Pin),
            (time_left, 10, Metadata(Err(ErrorKind::NotFound)), Skip),
            (
                time_left,
                10,
                Metadata(Err(ErrorKind::PermissionDenied)),
                Incomplete,
            ),
            (time_left, 10, Metadata(Ok(None)), Skip),
            (time_left, 10, Metadata(Ok(Some(11))), Skip),
            (time_left, 10, Metadata(Ok(Some(10))), CheckCoverage),
            (time_left, 0, Metadata(Ok(Some(11))), CheckCoverage),
            (time_left, 10, NegativeCoverage(true), Skip),
            (time_left, 10, NegativeCoverage(false), Search),
        ] {
            assert_eq!(
                select_file(left, max_bytes, observation),
                expected,
                "{observation:?}"
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn delta_search_skips_only_proven_negatives_and_streams_live_gaps() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let root = base.join("root");
        fs::create_dir(&root).unwrap();
        let cold = root.join("cold.txt");
        let edited = root.join("edited.txt");
        let created = root.join("fresh:name.txt");
        let indexed_hit = root.join("indexed.txt");
        let twin = root.join("twin.txt");
        let name_hit = root.join("a-unique-token.txt");
        for (path, body) in [
            (&cold, "unrelated text"),
            (&edited, "old"),
            (&indexed_hit, "unique-token"),
            (&twin, "unique-token"),
            (&name_hit, "only the name matches"),
        ] {
            fs::write(path, body).unwrap();
        }
        let limits = crate::config::LimitsConfig {
            search_budget_ms: 10_000,
            ..Default::default()
        };
        let mut backend = LocalBackend::new("host", &root, limits);
        backend.index = crate::index::IndexManager::cached_test_index(
            &root,
            base.join("idx.sqlite"),
            &[
                (&cold, "unrelated text"),
                (&edited, "old"),
                (&indexed_hit, "unique-token"),
                (&twin, "unique-token"),
                (&name_hit, "only the name matches"),
            ],
        );
        for path in [&cold, &edited, &indexed_hit, &twin, &name_hit] {
            backend.index.stamp_test_index_file(path);
        }
        fs::write(&edited, "unique-token, edited").unwrap();
        fs::write(&created, "before\nunique-token, new\nafter\n").unwrap();

        let outside = base.join("outside.txt");
        fs::write(&outside, "unique-token outside").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("link.txt")).unwrap();
        let pinned = pin_root(&root).unwrap();
        assert!(pin_member(&pinned, Path::new("fresh:name.txt"))
            .unwrap()
            .metadata()
            .unwrap()
            .is_file());
        assert_eq!(
            pin_member(&pinned, Path::new("link.txt"))
                .unwrap_err()
                .raw_os_error(),
            Some(libc::ELOOP)
        );

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let mut coverage = None;
        let page = backend
            .index
            .search_text_hits_and_coverage(
                None,
                "unique-token",
                &root,
                10,
                0,
                true,
                &[],
                &[],
                deadline,
                Some(&mut coverage),
            )
            .unwrap()
            .unwrap();
        assert!(page.problem.is_none() && !page.truncated);
        assert!(page
            .hits
            .iter()
            .any(|hit| hit.path == name_hit && hit.line_number == 0));
        let coverage = coverage.unwrap();
        for (path, negative) in [
            (&cold, true),
            (&name_hit, true),
            (&edited, false),
            (&created, false),
            (&indexed_hit, false),
        ] {
            assert_eq!(
                coverage.proves_no_match(&root, path, &fs::symlink_metadata(path).unwrap()),
                negative,
                "{path:?}"
            );
        }
        drop(coverage);

        let result = backend
            .search_text_parallel(
                "unique-token",
                10,
                10,
                1,
                SearchMode::Literal,
                vec![],
                vec![],
                Duration::from_secs(10),
                None,
            )
            .await
            .unwrap();
        assert!(!result.partial, "{:?}", result.partial_error);
        for path in [&edited, &created, &indexed_hit, &twin, &name_hit] {
            assert!(
                result.hits.iter().any(|hit| Path::new(&hit.path) == path),
                "{path:?}"
            );
        }
        assert!(!result.hits.iter().any(|hit| Path::new(&hit.path) == cold));
        let live_hit = result
            .hits
            .iter()
            .find(|hit| Path::new(&hit.path) == created)
            .unwrap();
        assert_eq!(live_hit.line_number, 2);
        assert!(live_hit.live_rg && live_hit.context.iter().any(|line| line.text == "before"));
    }
}

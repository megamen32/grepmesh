//! Only a completed, same-snapshot exact search can rule out a current file.
//! Inventory and live reads are bounded in flight; unreadable inventory is partial.

use super::*;
use crate::{index::LiveIndexCoverage, live_args::inventory_args};
use std::io::{ErrorKind, Write};

pub(super) fn delta_live_eligible(query: &str, mode: &SearchMode, globs: &[String]) -> bool {
    cfg!(unix)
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

// Bound both the inventory batch and the size of explicit ripgrep argv.
const BATCH_FILES: usize = 1024;
const BATCH_BYTES: usize = 64 * 1024;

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
    ensure_search_root_listable(root, "list live search files")?;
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
    let mut child = command
        .args(inventory_args(
            path_globs,
            exclude_globs,
            threads,
            max_file_bytes,
        ))
        .current_dir(root)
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
        let mut files = Vec::new();
        let mut bytes = 0;
        let mut eof = false;
        let max_files = inventory_batch_limit(coverage_receiver.is_terminated());
        while files.len() < max_files && bytes < BATCH_BYTES {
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
            files.push(root.join(path));
            // Search the paths we have instead of waiting for the walker to
            // find enough paths to fill a batch.
            if !names.buffer().contains(&0) {
                break;
            }
        }
        if !files.is_empty() {
            // Coverage is an optimization, not a prerequisite for live hits.
            // If it arrives late, use it for the batches we haven't searched.
            let ready = coverage_receiver.try_recv().ok().flatten();
            let root_owned = root.to_path_buf();
            let incomplete;
            (coverage, files, incomplete) = tokio::task::spawn_blocking(move || {
                if let Some(snapshot) = ready {
                    snapshot.set_deadline(deadline.into_std());
                    coverage = Some(snapshot);
                }
                let (files, incomplete) = uncovered_files(
                    coverage.as_ref(),
                    &root_owned,
                    files,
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
            if !files.is_empty() {
                let (page, read) = run_live_rg_counted(
                    host_id,
                    root,
                    query,
                    context_lines,
                    mode,
                    &[],
                    &[],
                    Target::InventoryFiles(files),
                    archived,
                    threads,
                    max_file_bytes,
                    remaining,
                    deadline,
                    sender.clone(),
                )
                .await?;
                remaining = remaining.saturating_sub(read);
                if page.partial {
                    result.partial = true;
                    result.partial_error = page.partial_error;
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
    CanonicalPath(Result<bool, ErrorKind>),
}

#[derive(Debug, PartialEq, Eq)]
enum FileDecision {
    Stop,
    Stat,
    CheckCoverage,
    Resolve,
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
        Pending => Stat,
        Metadata(Err(ErrorKind::NotFound)) | CanonicalPath(Err(ErrorKind::NotFound)) => Skip,
        Metadata(Err(_)) | CanonicalPath(Err(_)) => Incomplete,
        Metadata(Ok(Some(bytes))) if max_file_bytes == 0 || bytes <= max_file_bytes => {
            CheckCoverage
        }
        Metadata(Ok(_)) | NegativeCoverage(true) | CanonicalPath(Ok(false)) => Skip,
        NegativeCoverage(false) => Resolve,
        CanonicalPath(Ok(true)) => Search,
    }
}

fn uncovered_files(
    coverage: Option<&LiveIndexCoverage>,
    root: &Path,
    files: Vec<PathBuf>,
    deadline: Instant,
    max_file_bytes: u64,
) -> (Vec<PathBuf>, bool) {
    let mut remaining = Vec::new();
    let mut incomplete = false;
    for path in files {
        let mut observation = FileObservation::Pending;
        let mut metadata = None;
        loop {
            match select_file(
                deadline.saturating_duration_since(Instant::now()),
                max_file_bytes,
                observation,
            ) {
                FileDecision::Stop => return (remaining, true),
                FileDecision::Skip => break,
                FileDecision::Search => {
                    remaining.push(path);
                    break;
                }
                FileDecision::Incomplete => {
                    incomplete = true;
                    break;
                }
                FileDecision::Stat => {
                    // A final-component symlink is never a regular file here.
                    observation = match fs::symlink_metadata(&path) {
                        Ok(stat) => {
                            let len = stat.is_file().then(|| stat.len());
                            metadata = Some(stat);
                            FileObservation::Metadata(Ok(len))
                        }
                        Err(error) => FileObservation::Metadata(Err(error.kind())),
                    };
                }
                FileDecision::CheckCoverage => {
                    observation =
                        FileObservation::NegativeCoverage(coverage.is_some_and(|index| {
                            index.proves_no_match(
                                root,
                                &path,
                                metadata.as_ref().expect("after stat"),
                            )
                        }));
                }
                FileDecision::Resolve => {
                    // Don't turn a path under a raced symlink directory into an
                    // explicitly named rg argument.
                    observation = FileObservation::CanonicalPath(
                        fs::canonicalize(&path)
                            .map(|resolved| resolved == path)
                            .map_err(|error| error.kind()),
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
                cfg!(unix) && eligible
            );
        }
    }

    #[test]
    fn delta_search_keeps_batches_small_while_coverage_is_pending() {
        for (index_finished, expected) in [(false, 32), (true, BATCH_FILES)] {
            assert_eq!(inventory_batch_limit(index_finished), expected);
        }
    }

    #[test]
    fn delta_search_residual_file_decisions() {
        use FileDecision::*;
        use FileObservation::*;

        let time_left = Duration::from_millis(1);
        for (left, max_bytes, observation, expected) in [
            (Duration::ZERO, 10, Pending, Stop),
            (Duration::ZERO, 10, CanonicalPath(Ok(true)), Stop),
            (time_left, 10, Pending, Stat),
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
            (time_left, 10, NegativeCoverage(false), Resolve),
            (time_left, 10, CanonicalPath(Err(ErrorKind::NotFound)), Skip),
            (
                time_left,
                10,
                CanonicalPath(Err(ErrorKind::PermissionDenied)),
                Incomplete,
            ),
            (time_left, 10, CanonicalPath(Ok(false)), Skip),
            (time_left, 10, CanonicalPath(Ok(true)), Search),
        ] {
            assert_eq!(
                select_file(left, max_bytes, observation),
                expected,
                "{observation:?}"
            );
        }
    }

    #[cfg(unix)]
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
        fs::write(&created, "unique-token, new").unwrap();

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
                0,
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
    }
}

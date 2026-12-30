//! Answers for a cloud disk in the same form as another machine, so the console, the command
//! line and MCP need to know nothing about clouds.
use super::{browse, search, CloudContentsConfig, CloudDisk};
use crate::backend::{
    Location, MatchLine, PerHostStatus, ReadChunk, ReadResponse, SearchHit, SearchMode,
    SearchResponse,
};
use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

/// People wait up to a minute; what was found by then is shown as incomplete.
const LONGEST: Duration = Duration::from_secs(55);
const DEFAULT_LIMIT: usize = 64;

/// The scheme of the address under which a cloud stands among the machines.
const SCHEME: &str = "cloud://";

pub(crate) fn as_peer(host: &str) -> crate::topology::PeerConfig {
    let url = format!("{SCHEME}{host}");
    crate::topology::PeerConfig {
        host_id: host.to_owned(),
        local_url: url.clone(),
        routable_url: url,
        gptadmin_proxy_url: None,
        gptadmin_relay_url: None,
    }
}

/// When every root of a question lies on connected clouds, only those are asked.
pub(crate) fn hosts_of_roots(clouds: &CloudContentsConfig, roots: &[String]) -> Vec<String> {
    let host = |root: &String| {
        let mut hosts = clouds.hosts().into_iter();
        hosts.find(|host| super::scope::is_cloud_place(root, host))
    };
    let mut hosts: Vec<String> = roots.iter().map_while(host).collect();
    if hosts.len() < roots.len() {
        return Vec::new();
    }
    hosts.sort();
    hosts.dedup();
    hosts
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Asked {
    query: String,
    mode: Option<SearchMode>,
    roots: Vec<String>,
    path_globs: Vec<String>,
    limit: Option<usize>,
    context_lines: Option<usize>,
    budget_ms: Option<u64>,
    request_id: String,
    origin_host: String,
    path: PathBuf,
    start_line: Option<u64>,
    end_line: Option<u64>,
    filesystem_acl: Option<Value>,
}

/// Leaves time to hand the answer over before the asking side gives up.
fn time_for(budget_ms: Option<u64>) -> Duration {
    budget_ms.map_or(LONGEST, |budget| {
        Duration::from_millis(budget / 10 * 8).min(LONGEST)
    })
}

pub(crate) async fn call(
    clouds: Arc<CloudContentsConfig>,
    host: &str,
    tool: &str,
    arguments: Value,
    max_bytes: usize,
) -> Result<Value> {
    let (host, tool) = (host.to_owned(), tool.to_owned());
    let answer = tokio::task::spawn_blocking(move || {
        keep_no_large_buffers();
        answer(&clouds, &host, &tool, arguments, max_bytes)
    });
    let text = serde_json::to_string(&answer.await.context("cloud search stopped")??)?;
    Ok(json!({"content": [{"type": "text", "text": text}], "isError": false}))
}

/// Packs are unpacked on many threads. By default glibc learns from the first large buffers to
/// keep up to 64 MiB for every thread, for a next search that may come tomorrow. With fixed
/// thresholds large buffers go back to the system as soon as they are dropped.
fn keep_no_large_buffers() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        static ONCE: std::sync::Once = std::sync::Once::new();
        // SAFETY: both only set a number inside the allocator and may be called at any time.
        ONCE.call_once(|| unsafe {
            libc::mallopt(libc::M_MMAP_THRESHOLD, 256 << 10);
            libc::mallopt(libc::M_TRIM_THRESHOLD, 1 << 20);
        });
    }
}

fn answer(
    clouds: &CloudContentsConfig,
    host: &str,
    tool: &str,
    arguments: Value,
    max_bytes: usize,
) -> Result<Value> {
    let asked: Asked = serde_json::from_value(without_nulls(arguments))?;
    // Such a policy lists folders of machines. No cloud place is among them.
    ensure!(
        asked.filesystem_acl.is_none(),
        "this read policy does not include cloud disks"
    );
    let deadline = Instant::now() + time_for(asked.budget_ms);
    let limit = asked.limit.unwrap_or(DEFAULT_LIMIT);
    match tool {
        "search" | "search_text" => {
            let question = search::Question {
                query: asked.query.clone(),
                mode: asked.mode.clone().unwrap_or(SearchMode::Ranked),
                roots: asked.roots.clone(),
                path_globs: asked.path_globs.clone(),
                limit,
                context_lines: asked.context_lines.unwrap_or(0),
                deadline,
            };
            let answer = search::search(clouds, host, &question)?;
            let status = status(host, &answer.coverage);
            page(host, &asked, answer.hits, answer.truncated, status)
        }
        "find_paths" => {
            let (hits, more, problems) =
                browse::paths(clouds, host, &asked.query, &asked.roots, limit, deadline)?;
            page(host, &asked, hits, more, with_problems(host, problems))
        }
        "read_text" => {
            let path = asked.path.to_string_lossy().into_owned();
            let first = asked.start_line.unwrap_or(1).max(1);
            let lines = first..=asked.end_line.unwrap_or(u64::MAX);
            // Quoting and line numbers need room too.
            let bytes = if max_bytes == 0 {
                usize::MAX
            } else {
                max_bytes / 2
            };
            let (lines, more, problems) =
                browse::read_lines(clouds, host, &path, lines, bytes, deadline)?;
            let status = with_problems(host, problems);
            Ok(json!(read_response(
                host, &asked, path, lines, more, status
            )))
        }
        "list_directory" => {
            let path = asked.path.to_string_lossy();
            let (entries, problems) = browse::directory(clouds, host, &path, deadline)?;
            let status = with_problems(host, problems);
            Ok(listed(host, &asked, "entries", json!(entries), status))
        }
        "list_locations" => {
            let locations: Vec<Location> = clouds
                .disks_of(host)
                .map(CloudDisk::root)
                .map(|root| Location {
                    host: host.to_owned(),
                    name: root.clone(),
                    path: root,
                })
                .collect();
            let status = PerHostStatus::complete(host);
            Ok(listed(host, &asked, "locations", json!(locations), status))
        }
        "search_status" => Ok(state(clouds, host, &asked)),
        other => bail!("{other} does not work on a cloud disk"),
    }
}

/// Absent and `null` mean the same to every machine.
fn without_nulls(mut arguments: Value) -> Value {
    if let Some(fields) = arguments.as_object_mut() {
        fields.retain(|_, value| !value.is_null());
    }
    arguments
}

/// An answer from an old catalog says so.
fn with_problems(host: &str, problems: Vec<String>) -> PerHostStatus {
    match problems.is_empty() {
        true => PerHostStatus::complete(host),
        false => PerHostStatus::partial(host, problems.join("; ")),
    }
}

fn status(host: &str, coverage: &super::answer::Coverage) -> PerHostStatus {
    let status = match coverage.missing.is_empty() {
        true => PerHostStatus::complete(host),
        false => PerHostStatus::partial(host, coverage.missing.join("; ")),
    };
    PerHostStatus {
        note: (!coverage.notes.is_empty()).then(|| coverage.notes.join("; ")),
        ..status
    }
}

fn page(
    host: &str,
    asked: &Asked,
    results: Vec<SearchHit>,
    truncated: bool,
    status: PerHostStatus,
) -> Result<Value> {
    Ok(serde_json::to_value(SearchResponse {
        request_id: asked.request_id.clone(),
        origin_host: asked.origin_host.clone(),
        hop_count: 1,
        host_id: host.to_owned(),
        partial: !status.ok,
        truncated,
        results,
        host_status: vec![status],
    })?)
}

fn read_response(
    host: &str,
    asked: &Asked,
    path: String,
    lines: Vec<MatchLine>,
    truncated: bool,
    status: PerHostStatus,
) -> ReadResponse {
    let first = asked.start_line.unwrap_or(1) as usize;
    let start_line = lines.first().map_or(first, |line| line.line_number);
    let end_line = lines.last().map_or(first, |line| line.line_number);
    ReadResponse {
        source_host: None,
        request_id: asked.request_id.clone(),
        origin_host: asked.origin_host.clone(),
        hop_count: 1,
        host_id: host.to_owned(),
        target_host_id: host.to_owned(),
        partial: !status.ok,
        truncated,
        path,
        start_line,
        end_line,
        chunks: vec![ReadChunk {
            start_line,
            end_line,
            lines,
        }],
        host_status: vec![status],
    }
}

fn listed(host: &str, asked: &Asked, field: &str, items: Value, status: PerHostStatus) -> Value {
    json!({
        "request_id": asked.request_id,
        "origin_host": asked.origin_host,
        "hop_count": 1,
        "host_id": host,
        "target_host_id": host,
        "partial": !status.ok,
        "truncated": false,
        "host_status": [status],
        field: items,
    })
}

/// Shown all the time by the console, so it asks no cloud.
fn state(clouds: &CloudContentsConfig, host: &str, asked: &Asked) -> Value {
    let roots: Vec<String> = clouds.disks_of(host).map(CloudDisk::root).collect();
    json!({
        "request_id": asked.request_id,
        "origin_host": asked.origin_host,
        "hop_count": 1,
        "host_id": host,
        "partial": false,
        "host_status": [PerHostStatus::complete(host)],
        "local": {
            "host_id": host,
            "root": roots.first(),
            "roots": roots,
            "backend": "cloud contents",
            "file_count": 0,
            "search_ready": true,
        },
        "topology": crate::topology::TopologyStatus::default(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{backend::StatusResponse, cloud_contents::answer::Coverage};

    fn clouds() -> CloudContentsConfig {
        let disk = |remote: &str| CloudDisk {
            remote: remote.into(),
            index: "box:index".into(),
            exclude_globs: vec![],
        };
        CloudContentsConfig {
            disks: vec![disk("box:docs"), disk("other:")],
            ..CloudContentsConfig::default()
        }
    }

    #[test]
    fn a_question_about_cloud_folders_goes_to_their_clouds_only() {
        let hosts = |roots: &[&str]| {
            let roots: Vec<String> = roots.iter().map(|root| root.to_string()).collect();
            hosts_of_roots(&clouds(), &roots)
        };
        assert_eq!(hosts(&["box:/docs/a", "box:/docs/b"]), ["box"]);
        assert_eq!(hosts(&["other:/x", "box:/docs"]), ["box", "other"]);
        assert!(hosts(&["box:/docs", "/home/me"]).is_empty());
        assert!(hosts(&["unknown:/docs"]).is_empty());
        assert!(hosts(&[]).is_empty());
    }

    #[test]
    fn missing_parts_make_an_answer_partial_and_notes_do_not() {
        let coverage = |missing: &[&str]| Coverage {
            missing: missing.iter().map(|text| text.to_string()).collect(),
            notes: vec!["files as of today".into()],
        };
        let whole = status("box", &coverage(&[]));
        assert!(whole.ok && whole.error.is_none());
        assert_eq!(whole.note.as_deref(), Some("files as of today"));
        let partial = status("box", &coverage(&["a", "b"]));
        assert!(!partial.ok);
        assert_eq!(partial.error.as_deref(), Some("a; b"));
    }

    #[test]
    fn status_and_locations_need_no_cloud_and_fit_the_mesh() {
        let ask = |tool| answer(&clouds(), "box", tool, json!({"request_id": "r"}), 0).unwrap();
        let status: StatusResponse = serde_json::from_value(ask("search_status")).unwrap();
        assert_eq!(status.local.roots, ["box:/docs"]);
        assert_eq!(ask("list_locations")["locations"][0]["path"], "box:/docs");
    }

    #[test]
    fn a_policy_for_machine_folders_opens_no_cloud() {
        let arguments = json!({"query": "x", "filesystem_acl": {"read_roots": ["/"]}});
        let error = answer(&clouds(), "box", "search", arguments, 0).unwrap_err();
        assert!(error.to_string().contains("read policy"));
    }

    #[test]
    fn an_answer_is_ready_before_the_asking_side_gives_up() {
        for (budget, expected) in [
            (None, LONGEST),
            (Some(1_000), Duration::from_millis(800)),
            (Some(75_000), LONGEST),
        ] {
            assert_eq!(time_for(budget), expected);
        }
    }
}

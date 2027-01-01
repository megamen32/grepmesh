//! The disk_usage tool: reads saved measurements. Peers answer for themselves.
use super::{
    catalog::{self, Cursor, View},
    classify, cloud, query, snapshot, DiskUsageConfig,
};
use anyhow::{anyhow, ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

#[derive(Debug, Default, Deserialize)]
pub struct Question {
    #[serde(default)]
    pub path: Option<String>,
    /// Find files and folders by a part of their name, inside path if it is given.
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub kind: Option<classify::Kind>,
    #[serde(default)]
    pub idle_days: Option<i64>,
    #[serde(default)]
    pub limit: Option<usize>,
    /// Opaque cursor returned by a previous page of this folder and snapshot.
    #[serde(default)]
    pub cursor: Option<Cursor>,
}

const DEFAULT_IDLE_DAYS: i64 = 7;
const DEFAULT_LIMIT: usize = 15;
const MAX_LIMIT: usize = 500;

pub fn schema() -> Value {
    json!({
        "type": "object",
        "required": ["host"],
        "properties": {
            "host": {"type": "string"},
            "path": {"type": "string", "description": "Absolute folder, or a cloud folder such as yadisk:/photos: list its biggest children. Omit it to get rubbish candidates grouped by kind."},
            "name": {"type": "string", "description": "Part of a file or folder name, any letter case: list the matches, biggest first. Cloud disks know every file; local disks only big ones."},
            "kind": {"type": "string", "enum": ["build_output", "dependencies", "cache", "old_copy", "archive", "log", "worktree"]},
            "idle_days": {"type": "integer", "minimum": 0, "default": DEFAULT_IDLE_DAYS, "description": "Only candidates unchanged for this many days."},
            "limit": {"type": "integer", "minimum": 1, "maximum": MAX_LIMIT, "default": DEFAULT_LIMIT, "description": "Items per folder page or candidate group."},
            "cursor": {"type": "object", "description": "Pass folder.next_cursor unchanged for the next page of the same host and folder."}
        }
    })
}

/// The root whose filesystem holds this path: the longest one that contains it.
fn root_of<'a>(roots: &'a [PathBuf], path: &str) -> Option<&'a PathBuf> {
    roots
        .iter()
        .filter(|root| Path::new(path).starts_with(root))
        .max_by_key(|root| root.as_os_str().len())
}

pub fn answer(config: &DiskUsageConfig, question: &Question, now: i64) -> Result<Value> {
    let roots = config.all_roots();
    if roots.is_empty() {
        return Ok(json!({
            "measured": unavailable(None, "this host has no configured disk-usage roots, mounts or remotes"),
            "folder": null
        }));
    }
    let limit = question.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    let path = question.path.as_deref().map(tidy);
    ensure!(
        question.cursor.is_none() || (path.is_some() && question.name.is_none()),
        "disk_usage cursor requires a folder path without a name filter"
    );
    if let Some(name) = &question.name {
        return find(config, &roots, name, path.as_deref(), limit, now);
    }
    if let Some(path) = path.as_deref() {
        return folder(config, &roots, path, limit, question.cursor.as_ref(), now);
    }
    let filter = query::Filter {
        kind: question.kind,
        idle_days: question.idle_days.unwrap_or(DEFAULT_IDLE_DAYS).max(0),
        limit,
    };
    let rubbish = |root: &PathBuf| -> Result<Value> {
        let (measured, candidates) = match local_view(config, root)? {
            Some(view) => (measured_local(root, &view, now), view.candidates()?),
            None => {
                let header = read_header(&snapshot::file_for(&config.snapshot_dir, root), root)?;
                (measured_legacy(&header, now), header.candidates)
            }
        };
        Ok(json!({"measured": measured, "rubbish": query::rubbish(&candidates, &filter, now)}))
    };
    // One root without a snapshot must not hide the others.
    let disks: Vec<_> = roots
        .iter()
        .map(|root| rubbish(root).unwrap_or_else(|error| missing_disk(root, &error)))
        .collect();
    Ok(json!({
        "note": "Candidates only, nothing is deleted. in_use is what this service could see; ask the owner before deleting.",
        "disks": disks
    }))
}

fn local_view(config: &DiskUsageConfig, root: &Path) -> Result<Option<View>> {
    if config.local_roots().any(|local| local == root) {
        return View::open(
            &config.snapshot_dir,
            catalog::root_text(root.to_str().context("non-UTF-8 scan root")?),
        );
    }
    Ok(None)
}

fn folder(
    config: &DiskUsageConfig,
    roots: &[PathBuf],
    path: &str,
    limit: usize,
    cursor: Option<&Cursor>,
    now: i64,
) -> Result<Value> {
    let Some(root) = root_of(roots, path) else {
        return Ok(json!({
            "measured": unavailable(None, "path is outside the configured scan roots"),
            "folder": null
        }));
    };
    if let Some(view) = local_view(config, root)? {
        let folder = view.folder(path, limit, cursor, now)?;
        let mut measured = measured_local(root, &view, now);
        if folder.is_none() {
            measured["missing"]["path"] =
                json!("not recorded; omitted, excluded, unreadable or newer than the scan");
        }
        return Ok(json!({"measured": measured, "folder": folder}));
    }
    ensure!(
        cursor.is_none(),
        "this snapshot has no page index; request a fresh scan"
    );
    let file = snapshot::file_for(&config.snapshot_dir, root);
    let header = match read_header(&file, root) {
        Ok(header) => header,
        Err(error) => {
            return Ok(json!({
                "measured": unavailable(Some(root), &error.to_string()),
                "folder": null
            }))
        }
    };
    let rows = snapshot::read_entries(&file, |entry| query::is_level(&entry.path, path))?;
    let mut measured = measured_legacy(&header, now);
    let folder = query::folder(&rows, path, limit, now);
    if folder.is_none() {
        measured["missing"]["path"] = json!("not recorded in this snapshot");
    }
    Ok(json!({"measured": measured, "folder": folder}))
}

fn missing_disk(root: &Path, error: &anyhow::Error) -> Value {
    let reason = error.to_string();
    json!({"root": root, "error": reason, "measured": unavailable(Some(root), &reason)})
}

/// Trim trailing slashes; normalize cloud spelling such as yadisk:a to yadisk:/a.
fn tidy(path: &str) -> String {
    match path.trim_end_matches('/') {
        "" => "/".to_owned(),
        local if local.starts_with('/') => local.to_owned(),
        remote => cloud::root(remote),
    }
}

fn find(
    config: &DiskUsageConfig,
    roots: &[PathBuf],
    name: &str,
    inside: Option<&str>,
    limit: usize,
    now: i64,
) -> Result<Value> {
    let name = name.trim().to_lowercase();
    ensure!(!name.is_empty(), "name is empty");
    let one = inside
        .map(|path| {
            root_of(roots, path).ok_or_else(|| anyhow!("{path} is outside the measured roots"))
        })
        .transpose()?;
    let search = |root: &PathBuf| -> Result<Value> {
        if let Some(view) = local_view(config, root)? {
            let (count, found) = view.named(&name, inside, limit, now)?;
            return Ok(
                json!({"measured": measured_local(root, &view, now), "count": count, "found": found}),
            );
        }
        let file = snapshot::file_for(&config.snapshot_dir, root);
        let header = read_header(&file, root)?;
        let entries = snapshot::read_entries(&file, |entry| {
            query::has_name(&entry.path, &name)
                && inside.is_none_or(|folder| classify::is_inside(&entry.path, folder))
        })?;
        Ok(json!({
            "measured": measured_legacy(&header, now),
            "count": entries.len(),
            "found": query::named(entries, limit, now),
        }))
    };
    let disks: Vec<Value> = roots
        .iter()
        .filter(|root| one.is_none_or(|only| only == *root))
        .map(|root| search(root).unwrap_or_else(|error| missing_disk(root, &error)))
        .collect();
    Ok(json!({"disks": disks}))
}

fn read_header(file: &Path, root: &Path) -> Result<snapshot::Header> {
    snapshot::read_header(file).with_context(|| {
        format!(
            "no snapshot of {} yet, run --disk-usage-scan",
            root.display()
        )
    })
}

fn measured_local(root: &Path, view: &catalog::View, now: i64) -> Value {
    let scan = &view.scan;
    json!({
        "root": root,
        "status": "snapshot",
        "refresh_pending": view.refresh_pending,
        "age_seconds": age(now, scan.started),
        "started_unix": scan.started,
        "finished_unix": scan.finished,
        "hours_ago": age(now, scan.finished) / 3600,
        "seen": scan.seen,
        "min_kib": scan.min_kib,
        "unreadable_folders": scan.missing.unreadable,
        "missing": scan.missing,
    })
}

fn measured_legacy(header: &snapshot::Header, now: i64) -> Value {
    json!({
        "root": header.root,
        "status": "legacy",
        "age_seconds": age(now, header.started),
        "started_unix": header.started,
        "finished_unix": header.finished,
        "hours_ago": age(now, header.finished) / 3600,
        "seen": header.seen,
        "unreadable_folders": header.unreadable,
        "missing": {"unreadable": header.unreadable, "detail": "no indexed pages, allocated bytes or file counts in this format"},
    })
}

fn unavailable(root: Option<&Path>, reason: &str) -> Value {
    json!({"root": root, "status": "unavailable", "age_seconds": null, "missing": {"detail": reason}})
}

fn age(now: i64, started: i64) -> i64 {
    now.saturating_sub(started).max(0)
}

#[cfg(test)]
mod tests {
    use super::super::{classify, snapshot::Header, Entry, Totals};
    use super::*;

    #[test]
    fn age_is_in_seconds_and_never_negative_for_a_skewed_clock() {
        for (now, started, expected) in [(31, 5, 26), (3, 5, 0), (i64::MAX, -1, i64::MAX)] {
            assert_eq!(age(now, started), expected);
        }
    }

    fn config(dir: &Path) -> DiskUsageConfig {
        DiskUsageConfig {
            roots: vec!["/".into(), "/srv/storage".into()],
            snapshot_dir: dir.into(),
            ..Default::default()
        }
    }

    #[test]
    fn answers_folders_and_rubbish_and_names_the_disk_that_was_not_measured() {
        let temp = tempfile::tempdir().unwrap();
        let config = config(temp.path());
        let entry = |path: &str, kib| Entry {
            path: path.into(),
            kib,
            changed: 0,
            dir: true,
        };
        let entries = [
            entry("/", 4 << 20),
            entry("/a", 3 << 20),
            entry("/a/node_modules", 3 << 20),
        ];
        let candidates = classify::candidates(&entries)
            .into_iter()
            .map(|(entry, kind)| snapshot::Candidate {
                entry: entry.clone(),
                kind,
                in_use: false,
                worktree: None,
            })
            .collect();
        let header = Header::new(Path::new("/"), 0, 0, &Totals::default(), candidates);
        snapshot::write(
            &snapshot::file_for(temp.path(), Path::new("/")),
            &header,
            &entries,
        )
        .unwrap();
        let now = 10 * 86_400;
        let rubbish = answer(&config, &Question::default(), now).unwrap();
        assert_eq!(
            rubbish["disks"][0]["rubbish"]["groups"][0]["kind"],
            "dependencies"
        );
        assert!(rubbish["disks"][1]["error"]
            .as_str()
            .unwrap()
            .contains("/srv/storage"));
        let inside = |path: &str| {
            answer(
                &config,
                &Question {
                    path: Some(path.into()),
                    ..Default::default()
                },
                now,
            )
        };
        assert_eq!(inside("/a/").unwrap()["folder"]["children"][0]["gib"], 3.0);
        assert_eq!(
            inside("/srv/storage/x").unwrap()["measured"]["status"],
            "unavailable"
        );
        assert_eq!(
            answer(&DiskUsageConfig::default(), &Question::default(), now).unwrap()["measured"]
                ["status"],
            "unavailable"
        );
    }
}

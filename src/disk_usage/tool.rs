//! The `disk_usage` tool: answers from this host's snapshot. Peers answer for themselves.
use super::{
    catalog::{self, Catalog, Cursor},
    classify::{self, Kind},
    cloud, query, snapshot, snapshot_index, DiskUsageConfig,
};
use anyhow::{anyhow, ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Question {
    /// Show what is inside this folder. Without it: what looks like rubbish.
    #[serde(default)]
    pub path: Option<String>,
    /// Find files and folders by a part of their name, inside `path` if it is given.
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub kind: Option<Kind>,
    #[serde(default)]
    pub idle_days: Option<i64>,
    #[serde(default)]
    pub limit: Option<usize>,
    /// Opaque continuation token from the same folder and scan or snapshot.
    #[serde(default)]
    pub cursor: Option<Value>,
}

const DEFAULT_IDLE_DAYS: i64 = 7;
const DEFAULT_LIMIT: usize = 15;
const MAX_LIMIT: usize = snapshot_index::MAX_PAGE_ITEMS;

pub fn schema() -> Value {
    json!({
        "type": "object",
        "required": ["host"],
        "properties": {
            "host": {"type": "string", "description": "Host id, or \"*\" to collect every connected machine."},
            "path": {"type": "string", "description": "Absolute folder, or a cloud folder such as yadisk:/photos: list its biggest children. Omit it to get rubbish candidates grouped by kind."},
            "name": {"type": "string", "description": "Part of a file or folder name, any letter case: list the matches, biggest first. Cloud disks know every file; local disks only big ones."},
            "kind": {"type": "string", "enum": ["build_output", "dependencies", "cache", "old_copy", "archive", "log", "worktree"]},
            "idle_days": {"type": "integer", "minimum": 0, "default": DEFAULT_IDLE_DAYS, "description": "Only candidates unchanged for this many days."},
            "limit": {"type": "integer", "minimum": 1, "maximum": MAX_LIMIT, "default": DEFAULT_LIMIT, "description": "Items per folder page or group."},
            "cursor": {"oneOf": [{"type": "object"}, {"type": "string", "maxLength": 16384}], "description": "Pass folder.next_cursor unchanged. Resumable local catalogs return an object; immutable snapshot indexes return a string."}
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
    if config.roots.is_empty() && config.remotes.is_empty() {
        return Ok(json!({
            "disks": [],
            "measured": {"status": "unavailable", "age_seconds": null, "missing": "no disk_usage roots or remotes configured"},
        }));
    }
    let roots = config.all_roots();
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
        let Some(root) = root_of(&roots, path) else {
            return Ok(unavailable(
                Path::new(path),
                "outside the configured scan roots",
            ));
        };
        return folder_answer(config, root, path, limit, question.cursor.as_ref(), now);
    }
    let filter = query::Filter {
        kind: question.kind,
        idle_days: question.idle_days.unwrap_or(DEFAULT_IDLE_DAYS).max(0),
        limit,
    };
    // One root without a snapshot must not hide the others.
    let disks: Vec<Value> = roots
        .iter()
        .map(|root| {
            let report = || -> Result<Value> {
                if let Some(scan) = local_catalog(config, root)? {
                    let header = scan.header()?;
                    return Ok(json!({
                        "measured": local_measured(root, &header, now),
                        "rubbish": query::rubbish(&scan.candidates()?, &filter, now),
                    }));
                }
                let header = read_header(&snapshot::file_for(&config.snapshot_dir, root), root)?;
                Ok(json!({
                    "measured": measured(&header, now),
                    "rubbish": query::rubbish(&header.candidates, &filter, now),
                }))
            };
            report().unwrap_or_else(|error| unavailable(root, &error.to_string()))
        })
        .collect();
    Ok(json!({
        "note": "Candidates only, nothing is deleted. in_use is what this service could see; ask the owner before deleting.",
        "disks": disks,
    }))
}

fn local_catalog(config: &DiskUsageConfig, root: &Path) -> Result<Option<Catalog>> {
    let path = catalog::file_for(&config.snapshot_dir, root);
    path.try_exists()?.then(|| Catalog::open(&path)).transpose()
}

fn folder_answer(
    config: &DiskUsageConfig,
    root: &Path,
    path: &str,
    limit: usize,
    cursor: Option<&Value>,
    now: i64,
) -> Result<Value> {
    let (measured, folder) = if let Some(scan) = local_catalog(config, root)? {
        let header = scan.header()?;
        let local_cursor = cursor
            .cloned()
            .map(|value| {
                serde_json::from_value::<Cursor>(value).context("invalid local catalog cursor")
            })
            .transpose()?;
        (
            local_measured(root, &header, now),
            scan.folder(path, header.started, limit, local_cursor.as_ref(), now)?,
        )
    } else {
        let file = snapshot::file_for(&config.snapshot_dir, root);
        let header = match read_header(&file, root) {
            Ok(header) => header,
            Err(error) => return Ok(unavailable(root, &error.to_string())),
        };
        let folder = if let Some(generation) = &header.generation {
            ensure!(
                cursor.is_none_or(Value::is_string),
                "snapshot index cursors must be strings; restart from the first page"
            );
            let raw_cursor = cursor.and_then(Value::as_str);
            let page = snapshot_index::page(&file, generation, path, raw_cursor, limit)?;
            let children: Vec<_> = page.children.iter().collect();
            Some(serde_json::to_value(query::page(
                &page.own,
                &children,
                now,
                page.next_cursor,
                "cursor",
            ))?)
        } else {
            ensure!(
                cursor.is_none(),
                "this legacy snapshot has no folder index; rescan before paging"
            );
            let level = snapshot::read_entries(&file, |entry| query::is_level(&entry.path, path))?;
            query::folder(&level, path, limit, now)
                .map(serde_json::to_value)
                .transpose()?
        };
        (measured(&header, now), folder)
    };
    match folder {
        Some(folder) => Ok(json!({"measured": measured, "folder": folder})),
        None => Ok(json!({
            "measured": measured, "folder": null, "path": path,
            "error": "folder not in this snapshot: excluded, unreadable, outside its filesystem, or newer",
        })),
    }
}

/// `/a/` is `/a`; `yadisk:a` is `yadisk:/a`.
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
    let one = inside.map(|path| {
        root_of(roots, path).ok_or_else(|| anyhow!("{path} is outside the measured roots"))
    });
    let one = one.transpose()?;
    let search = |root: &PathBuf| -> Result<Value> {
        if let Some(scan) = local_catalog(config, root)? {
            let header = scan.header()?;
            let (count, found) = scan.named(&name, inside, limit, now)?;
            return Ok(
                json!({"measured": local_measured(root, &header, now), "count": count, "found": found}),
            );
        }
        let file = snapshot::file_for(&config.snapshot_dir, root);
        let header = read_header(&file, root)?;
        let entries = snapshot::read_entries(&file, |entry| {
            query::has_name(&entry.path, &name)
                && inside.is_none_or(|folder| classify::is_inside(&entry.path, folder))
        })?;
        Ok(json!({
            "measured": measured(&header, now),
            "count": entries.len(),
            "found": query::named(entries, limit, now),
        }))
    };
    let disks: Vec<Value> = roots
        .iter()
        .filter(|root| one.is_none_or(|only| only == *root))
        .map(|root| search(root).unwrap_or_else(|error| unavailable(root, &error.to_string())))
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

fn unavailable(root: &Path, error: &str) -> Value {
    json!({
        "root": root, "error": error,
        "measured": {"root": root, "status": "unavailable", "age_seconds": null, "missing": "no snapshot for this scope"},
    })
}

fn local_measured(root: &Path, header: &catalog::Header, now: i64) -> Value {
    let age = now.saturating_sub(header.finished).max(0);
    json!({
        "root": root,
        "status": "last_complete_scan",
        "started_at_unix": header.started / 1_000_000_000,
        "oldest_age_seconds": now.saturating_sub(header.started / 1_000_000_000).max(0),
        "finished_at_unix": header.finished,
        "age_seconds": age,
        "hours_ago": age / 3600,
        "entries_seen": header.seen,
        "min_file_kib": header.min_file_kib,
        "unreadable_folders": header.missing.unreadable,
        "missing": header.missing,
    })
}

fn measured(header: &snapshot::Header, now: i64) -> Value {
    let age = now.saturating_sub(header.finished).max(0);
    json!({
        "root": header.root,
        "status": if header.generation.is_some() {
            "indexed_snapshot"
        } else {
            "legacy_unpaged_snapshot"
        },
        "started": header.started,
        "finished": header.finished,
        "started_at_unix": header.started,
        "finished_at_unix": header.finished,
        "entries_seen": header.seen,
        "age_seconds": age,
        "hours_ago": age / 3600,
        "unreadable_folders": header.unreadable,
        "missing": {
            "unreadable_directories": header.unreadable,
            "small_entries": "entries below the scan threshold are not listed",
            "other_filesystems": "separate filesystems require their own configured root",
            "excluded_entries": "configured exclusions are not listed",
            "detailed_index": if header.generation.is_some() { "generation recorded" } else { "legacy snapshot" },
            "other_coverage": "not recorded by this snapshot format"
        },
    })
}

#[cfg(test)]
mod tests {
    use super::super::{classify, snapshot::Header, Entry, Totals};
    use super::*;

    #[test]
    fn cursor_input_preserves_local_object_and_snapshot_string_tokens() {
        for cursor in [
            serde_json::json!({
                "started": "123",
                "folder": "/root",
                "after_bytes": 2048,
                "after_path": "/root/child"
            }),
            serde_json::json!("opaque-index-token"),
        ] {
            let question: Question = serde_json::from_value(serde_json::json!({
                "path": "/root",
                "cursor": cursor.clone()
            }))
            .unwrap();
            assert_eq!(question.cursor, Some(cursor));
        }
        let input_schema = schema();
        let cursor_types: Vec<_> = input_schema["properties"]["cursor"]["oneOf"]
            .as_array()
            .unwrap()
            .iter()
            .map(|shape| shape["type"].as_str().unwrap())
            .collect();
        assert_eq!(cursor_types, vec!["object", "string"]);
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
            ..Default::default()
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
        let unconfigured = answer(&DiskUsageConfig::default(), &Question::default(), now).unwrap();
        assert_eq!(unconfigured["measured"]["status"], "unavailable");
        assert!(unconfigured["measured"]["age_seconds"].is_null());
    }
}

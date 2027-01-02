//! The `disk_usage` tool: answers from this host's snapshot. Peers answer for themselves.
use super::{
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
    /// Continue a folder listing from the preceding response.
    #[serde(default)]
    pub cursor: Option<String>,
}

const DEFAULT_IDLE_DAYS: i64 = 7;
const DEFAULT_LIMIT: usize = 15;
const MAX_LIMIT: usize = snapshot_index::MAX_PAGE_ITEMS;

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
            "limit": {"type": "integer", "minimum": 1, "maximum": MAX_LIMIT, "default": DEFAULT_LIMIT, "description": "Items per group or folder page."},
            "cursor": {"type": "string", "maxLength": 16384, "description": "The next_cursor from the previous page of this folder and snapshot."}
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
            "disks": [], "folder": null,
            "measured": {"age_seconds": null, "hours_ago": null,
                         "missing": {"snapshot": true, "unconfigured": true}},
        }));
    }
    let limit = question.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    let path = question.path.as_deref().map(tidy);
    ensure!(
        question.cursor.is_none() || (path.is_some() && question.name.is_none()),
        "a cursor requires a folder path without a name filter"
    );
    if let Some(name) = &question.name {
        return find(config, &roots, name, path.as_deref(), limit, now);
    }
    if let Some(path) = path.as_deref() {
        let root =
            root_of(&roots, path).ok_or_else(|| anyhow!("{path} is outside the measured roots"))?;
        let file = snapshot::file_for(&config.snapshot_dir, root);
        let Some(header) = read_header(&file)? else {
            ensure!(
                question.cursor.is_none(),
                "no completed snapshot; request the first page after scanning"
            );
            return Ok(json!({"measured": missing(config, root), "folder": null}));
        };
        let folder = if let Some(generation) = &header.generation {
            let page =
                snapshot_index::page(&file, generation, path, question.cursor.as_deref(), limit)?;
            let children: Vec<_> = page.children.iter().collect();
            query::page(&page.own, &children, now, page.next_cursor, "cursor")
        } else {
            ensure!(
                question.cursor.is_none(),
                "this legacy snapshot has no folder index; rescan before paging"
            );
            let level = snapshot::read_entries(&file, |entry| query::is_level(&entry.path, path))?;
            query::folder(&level, path, limit, now).ok_or_else(|| {
                anyhow!(
                    "{path} is not in the snapshot: smaller than {} KiB, excluded, or newer",
                    config.min_kib
                )
            })?
        };
        return Ok(
            json!({"measured": measured(&header, now, scan_pending(config, root)), "folder": folder}),
        );
    }
    let filter = query::Filter {
        kind: question.kind,
        idle_days: question.idle_days.unwrap_or(DEFAULT_IDLE_DAYS).max(0),
        limit,
    };
    // One root without a snapshot must not hide the others.
    let disks: Vec<Value> = roots
        .iter()
        .map(
            |root| match read_header(&snapshot::file_for(&config.snapshot_dir, root)) {
                Ok(Some(header)) => json!({
                    "measured": measured(&header, now, scan_pending(config, root)),
                    "rubbish": query::rubbish(&header.candidates, &filter, now),
                }),
                Ok(None) => json!({"root": root, "measured": missing(config, root),
                                  "error": "no snapshot yet, run --disk-usage-scan"}),
                Err(error) => json!({"root": root, "error": error.to_string()}),
            },
        )
        .collect();
    Ok(json!({
        "note": "Candidates only, nothing is deleted. in_use is what this service could see; ask the owner before deleting.",
        "disks": disks,
    }))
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
        let file = snapshot::file_for(&config.snapshot_dir, root);
        let Some(header) = read_header(&file)? else {
            return Ok(json!({"root": root, "measured": missing(config, root),
                            "error": "no snapshot yet, run --disk-usage-scan"}));
        };
        let entries = snapshot::read_entries(&file, |entry| {
            query::has_name(&entry.path, &name)
                && inside.is_none_or(|folder| classify::is_inside(&entry.path, folder))
        })?;
        Ok(json!({
            "measured": measured(&header, now, scan_pending(config, root)),
            "count": entries.len(),
            "found": query::named(entries, limit, now),
        }))
    };
    let disks: Vec<Value> = roots
        .iter()
        .filter(|root| one.is_none_or(|only| only == *root))
        .map(|root| {
            search(root).unwrap_or_else(|error| json!({"root": root, "error": error.to_string()}))
        })
        .collect();
    Ok(json!({"disks": disks}))
}

fn read_header(file: &Path) -> Result<Option<snapshot::Header>> {
    match snapshot::read_header(file) {
        Ok(header) => Ok(Some(header)),
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound) =>
        {
            Ok(None)
        }
        Err(error) => {
            Err(error).with_context(|| format!("reading disk snapshot {}", file.display()))
        }
    }
}

fn scan_pending(config: &DiskUsageConfig, root: &Path) -> bool {
    #[cfg(unix)]
    {
        config.roots.iter().any(|local| local == root)
            && super::walk::pending(&config.snapshot_dir, root)
    }
    #[cfg(not(unix))]
    {
        let _ = (config, root);
        false
    }
}

fn missing(config: &DiskUsageConfig, root: &Path) -> Value {
    json!({
        "root": root, "age_seconds": null, "hours_ago": null,
        "missing": {"snapshot": true, "scan_pending": scan_pending(config, root)},
    })
}

fn measured(header: &snapshot::Header, now: i64, scan_pending: bool) -> Value {
    json!({
        "root": header.root,
        "started": header.started,
        "finished": header.finished,
        "age_seconds": now.saturating_sub(header.finished).max(0),
        "hours_ago": now.saturating_sub(header.finished).max(0) / 3600,
        "unreadable_folders": header.unreadable,
        "missing": {
            "unreadable_directories": header.unreadable,
            "scan_pending": scan_pending,
            "excluded_count": header.coverage.map(|coverage| coverage.excluded),
            "other_filesystems_count": header.coverage.map(|coverage| coverage.other_filesystems),
            "small_entries": "entries below the scan threshold are not listed",
            "other_filesystems": "separate filesystems require their own configured root",
            "excluded_entries": "configured exclusions are not listed",
            "detailed_index": if header.generation.is_some() { "generation recorded" } else { "legacy snapshot" }
        },
    })
}

#[cfg(test)]
mod tests {
    use super::super::{classify, snapshot::Header, Entry, Totals};
    use super::*;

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
        assert!(inside("/srv/storage/x").is_err());
        assert!(answer(&DiskUsageConfig::default(), &Question::default(), now).is_err());
    }
}

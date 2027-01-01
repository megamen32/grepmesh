//! The `disk_usage` tool: answers from this host's snapshot. Peers answer for themselves.
use super::{
    classify::{self, Kind},
    cloud, inventory, query, snapshot, DiskUsageConfig,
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
    /// Continue a folder page from the same completed local snapshot.
    #[serde(default)]
    pub cursor: Option<String>,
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
            "cursor": {"type": "string", "description": "next_cursor from a previous local folder page; omit to start over."},
            "limit": {"type": "integer", "minimum": 1, "maximum": MAX_LIMIT, "default": DEFAULT_LIMIT, "description": "Items per group."}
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
        "cursor requires local folder mode"
    );
    if let Some(name) = &question.name {
        return find(config, &roots, name, path.as_deref(), limit, now);
    }
    if let Some(path) = path.as_deref() {
        let root =
            root_of(&roots, path).ok_or_else(|| anyhow!("{path} is outside the measured roots"))?;
        let local = config.roots.contains(root);
        if local {
            if let Some(answer) = inventory::folder(
                &config.snapshot_dir,
                root,
                path,
                limit,
                question.cursor.as_deref(),
                now,
            )? {
                return Ok(answer);
            }
        }
        ensure!(
            question.cursor.is_none(),
            "pagination requires a completed local inventory"
        );
        let file = snapshot::file_for(&config.snapshot_dir, root);
        if !file.try_exists()? {
            return Ok(
                json!({"measured": missing(config, root)?, "folder": null, "missing_path": path}),
            );
        }
        let header = read_header(&file, root)?;
        let level = snapshot::read_entries(&file, |entry| query::is_level(&entry.path, path))?;
        let folder = query::folder(&level, path, limit, now);
        let missing_path = folder.is_none().then_some(path);
        return Ok(
            json!({"measured": measured(&header, now), "folder": folder, "missing_path": missing_path}),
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
            |root| match read_header(&snapshot::file_for(&config.snapshot_dir, root), root) {
                Ok(header) => json!({
                    "measured": measured(&header, now),
                    "rubbish": query::rubbish(&header.candidates, &filter, now),
                }),
                Err(error) => json!({"root": root, "error": error.to_string(), "measured": missing(config, root).unwrap_or_else(|_| inventory::missing_snapshot(root, false))}),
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
        .map(|root| {
            search(root).unwrap_or_else(|error| json!({"root": root, "error": error.to_string(), "measured": missing(config, root).unwrap_or_else(|_| inventory::missing_snapshot(root, false))}))
        })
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

fn missing(config: &DiskUsageConfig, root: &Path) -> Result<Value> {
    Ok(inventory::missing_snapshot(
        root,
        inventory::pending(&config.snapshot_dir, root)?,
    ))
}

fn measured(header: &snapshot::Header, now: i64) -> Value {
    json!({
        "root": header.root,
        "started_at": header.started,
        "finished_at": header.finished,
        "age_seconds": now.saturating_sub(header.finished).max(0),
        "hours_ago": now.saturating_sub(header.finished).max(0) / 3600,
        "unreadable_folders": header.unreadable,
        "missing": {"unreadable_or_changed": header.unreadable, "indexed_folder_coverage": false},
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
            inside("/srv/storage/x").unwrap()["measured"]["missing"]["snapshot"],
            true
        );
        let unconfigured = answer(&DiskUsageConfig::default(), &Question::default(), now).unwrap();
        assert_eq!(unconfigured["measured"]["missing"]["unconfigured"], true);
    }
}

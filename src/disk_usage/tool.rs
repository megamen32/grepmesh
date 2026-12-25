//! The `disk_usage` tool: answers from this host's snapshot. Peers answer for themselves.
use super::{classify::Kind, query, snapshot, DiskUsageConfig};
use anyhow::{anyhow, ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Question {
    /// Show what is inside this folder. Without it: what looks like rubbish.
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub kind: Option<Kind>,
    #[serde(default)]
    pub idle_days: Option<i64>,
    #[serde(default)]
    pub limit: Option<usize>,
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
            "path": {"type": "string", "description": "Absolute folder: list its biggest children. Omit it to get rubbish candidates grouped by kind."},
            "kind": {"type": "string", "enum": ["build_output", "dependencies", "cache", "old_copy", "archive", "log", "worktree"]},
            "idle_days": {"type": "integer", "minimum": 0, "default": DEFAULT_IDLE_DAYS, "description": "Only candidates unchanged for this many days."},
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
    ensure!(
        !config.roots.is_empty(),
        "this host has no disk_usage.roots in its config"
    );
    let limit = question.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    if let Some(path) = &question.path {
        let path = if path.len() > 1 {
            path.trim_end_matches('/')
        } else {
            path
        };
        let root = root_of(&config.roots, path)
            .ok_or_else(|| anyhow!("{path} is outside the measured roots"))?;
        let file = snapshot::file_for(&config.snapshot_dir, root);
        let header = read_header(&file, root)?;
        let level = snapshot::read_entries(&file, |entry| query::is_level(&entry.path, path))?;
        let folder = query::folder(&level, path, limit, now).ok_or_else(|| {
            anyhow!(
                "{path} is not in the snapshot: smaller than {} KiB, excluded, or newer",
                config.min_kib
            )
        })?;
        return Ok(json!({"measured": measured(&header, now), "folder": folder}));
    }
    let filter = query::Filter {
        kind: question.kind,
        idle_days: question.idle_days.unwrap_or(DEFAULT_IDLE_DAYS).max(0),
        limit,
    };
    // One root without a snapshot must not hide the others.
    let disks: Vec<Value> = config
        .roots
        .iter()
        .map(
            |root| match read_header(&snapshot::file_for(&config.snapshot_dir, root), root) {
                Ok(header) => json!({
                    "measured": measured(&header, now),
                    "rubbish": query::rubbish(&header.candidates, &filter, now),
                }),
                Err(error) => json!({"root": root, "error": error.to_string()}),
            },
        )
        .collect();
    Ok(json!({
        "note": "Candidates only, nothing is deleted. in_use is what this service could see; ask the owner before deleting.",
        "disks": disks,
    }))
}

fn read_header(file: &Path, root: &Path) -> Result<snapshot::Header> {
    snapshot::read_header(file).with_context(|| {
        format!(
            "no snapshot of {} yet, run --disk-usage-scan",
            root.display()
        )
    })
}

fn measured(header: &snapshot::Header, now: i64) -> Value {
    json!({
        "root": header.root,
        "hours_ago": (now - header.finished).max(0) / 3600,
        "unreadable_folders": header.unreadable,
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
        assert!(inside("/srv/storage/x").is_err());
        assert!(answer(&DiskUsageConfig::default(), &Question::default(), now).is_err());
    }
}

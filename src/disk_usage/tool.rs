//! The `disk_usage` tool: answers from this host's snapshot. Peers answer for themselves.
use super::{
    classify::{self, Kind},
    cloud, indexed, query, snapshot, DiskUsageConfig,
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
    #[serde(default)]
    pub offset: u32,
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
            "offset": {"type": "integer", "minimum": 0, "maximum": u32::MAX, "default": 0, "description": "Folder children only: use next_offset from the previous page."},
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
        !config.roots.is_empty() || !config.remotes.is_empty(),
        "this host has no disk_usage.roots or remotes in its config"
    );
    let roots = config.all_roots();
    let limit = question.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    let path = question.path.as_deref().map(tidy);
    if let Some(name) = &question.name {
        return find(config, &roots, name, path.as_deref(), limit, now);
    }
    if let Some(path) = path.as_deref() {
        let root =
            root_of(&roots, path).ok_or_else(|| anyhow!("{path} is outside the measured roots"))?;
        let file = snapshot::file_for(&config.snapshot_dir, root);
        let reader = indexed::Reader::open(&file)?;
        let header = match read_header(reader.as_ref(), &file, root) {
            Ok(header) => header,
            Err(error) => return Ok(missing(root, &error.to_string())),
        };
        let level = match reader {
            Some(reader) => reader.folder(path, limit + 1, question.offset)?,
            None => query::level_page(
                snapshot::read_entries(&file, |entry| query::is_level(&entry.path, path))?,
                path,
                limit,
                question.offset,
            ),
        };
        let measured = measured(&header, now);
        return Ok(match query::folder(&level, limit, question.offset, now) {
            Some(folder) => json!({"measured": measured, "folder": folder}),
            None => json!({
                "measured": measured, "folder": null, "partial": true,
                "error": format!("{path} is not a measured folder: absent, excluded, unreadable, or below the local scan size floor")
            }),
        });
    }
    let filter = query::Filter {
        kind: question.kind,
        idle_days: question.idle_days.unwrap_or(DEFAULT_IDLE_DAYS).max(0),
        limit,
    };
    // One root without a snapshot must not hide the others.
    let disks: Vec<Value> = roots
        .iter()
        .map(|root| match header_for(config, root) {
            Ok(header) => json!({
                "measured": measured(&header, now),
                "rubbish": query::rubbish(&header.candidates, &filter, now),
            }),
            Err(error) => missing(root, &error.to_string()),
        })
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
        let reader = indexed::Reader::open(&file)?;
        let header = read_header(reader.as_ref(), &file, root)?;
        let keep = |entry: &super::Entry| {
            query::has_name(&entry.path, &name)
                && inside.is_none_or(|folder| classify::is_inside(&entry.path, folder))
        };
        let entries = match reader {
            Some(reader) => reader.read_entries(keep)?,
            None => snapshot::read_entries(&file, keep)?,
        };
        Ok(json!({
            "measured": measured(&header, now),
            "count": entries.len(),
            "found": query::named(entries, limit, now),
        }))
    };
    let disks: Vec<Value> = roots
        .iter()
        .filter(|root| one.is_none_or(|only| only == *root))
        .map(|root| search(root).unwrap_or_else(|error| missing(root, &error.to_string())))
        .collect();
    Ok(json!({"disks": disks}))
}

fn header_for(config: &DiskUsageConfig, root: &Path) -> Result<snapshot::Header> {
    let file = snapshot::file_for(&config.snapshot_dir, root);
    match indexed::Reader::open(&file)? {
        Some(reader) => reader.header_with_candidates(),
        None => read_header(None, &file, root),
    }
}

fn read_header(
    reader: Option<&indexed::Reader>,
    file: &Path,
    root: &Path,
) -> Result<snapshot::Header> {
    match reader {
        Some(reader) => reader.header(),
        None => snapshot::read_header(file),
    }
    .with_context(|| {
        format!(
            "no readable snapshot of {} yet; run --disk-usage-scan",
            root.display()
        )
    })
}

fn missing(root: &Path, error: &str) -> Value {
    json!({"root": root, "error": error, "partial": true,
        "measured": {"root": root, "age_seconds": null, "hours_ago": null}})
}

fn measured(header: &snapshot::Header, now: i64) -> Value {
    let age = now.saturating_sub(header.finished).max(0);
    json!({
        "root": header.root,
        "started_at": header.started,
        "finished_at": header.finished,
        "age_seconds": age,
        "hours_ago": age / 3600,
        "seen": header.seen,
        "unreadable_folders": header.unreadable,
        "unreadable_entries": header.unreadable_entries,
        "excluded_entries": header.excluded,
        "other_filesystems": header.other_filesystems,
        "min_kib": header.min_kib,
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
            files: None,
            allocated_bytes: None,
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
        assert!(inside("/srv/storage/x").unwrap()["measured"]["age_seconds"].is_null());
        assert!(answer(&DiskUsageConfig::default(), &Question::default(), now).is_err());
    }
}

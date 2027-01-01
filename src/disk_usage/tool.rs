//! The `disk_usage` tool: answers from this host's snapshot. Peers answer for themselves.
use super::{
    classify::{self, Kind},
    cloud, index, query, snapshot, DiskUsageConfig,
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
    pub offset: Option<i64>,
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
            "offset": {"type": "integer", "minimum": 0, "default": 0, "description": "Folder page offset returned as next_offset."},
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
        let offset = question.offset.unwrap_or(0).max(0);
        let source = Source::open(config, root)?;
        let header = match source.header() {
            Ok(header) => header,
            Err(error) => return Ok(missing_snapshot(root, &error)),
        };
        let folder = source.folder(path, offset, limit, now)?;
        return Ok(match folder {
            Some(folder) => json!({"measured": measured(&header, now), "folder": folder}),
            None => json!({"measured": measured(&header, now), "folder": null,
                "missing_path": path, "error": "path excluded, unreadable, not yet scanned, or below the file size threshold"}),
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
        .map(|root| {
            let one = || -> Result<Value> {
                let source = Source::open(config, root)?;
                let mut header = source.header()?;
                if let Source::Local(db) = source {
                    header.candidates = index::get(&db, "rubbish")?.unwrap_or_default();
                }
                Ok(json!({
                    "measured": measured(&header, now),
                    "rubbish": query::rubbish(&header.candidates, &filter, now),
                }))
            };
            one().unwrap_or_else(|error| missing_snapshot(root, &error))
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
        let source = Source::open(config, root)?;
        let header = source.header()?;
        let keep = |entry: &super::Entry| {
            query::has_name(&entry.path, &name)
                && inside.is_none_or(|folder| classify::is_inside(&entry.path, folder))
        };
        let entries = match source {
            Source::Local(db) => index::read_entries(&db, keep)?,
            Source::Legacy(file) => snapshot::read_entries(&file, keep)?,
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
        .map(|root| search(root).unwrap_or_else(|error| missing_snapshot(root, &error)))
        .collect();
    Ok(json!({"disks": disks}))
}

enum Source {
    Local(rusqlite::Connection),
    Legacy(PathBuf),
}

impl Source {
    fn open(config: &DiskUsageConfig, root: &Path) -> Result<Self> {
        Ok(
            match index::open(&index::file_for(&config.snapshot_dir, root))? {
                Some(db) => Self::Local(db),
                None => Self::Legacy(snapshot::file_for(&config.snapshot_dir, root)),
            },
        )
    }

    fn header(&self) -> Result<snapshot::Header> {
        match self {
            Self::Local(db) => index::header(db),
            Self::Legacy(file) => snapshot::read_header(file)
                .context("no readable snapshot yet; run --disk-usage-scan"),
        }
    }

    fn folder(
        &self,
        path: &str,
        offset: i64,
        limit: usize,
        now: i64,
    ) -> Result<Option<query::Folder>> {
        match self {
            Self::Local(db) => index::folder(db, path, offset, limit, now),
            Self::Legacy(file) => {
                let entries =
                    snapshot::read_entries(file, |entry| query::is_level(&entry.path, path))?;
                Ok(query::legacy_folder(&entries, path, offset, limit, now))
            }
        }
    }
}

fn missing_snapshot(root: &Path, error: &anyhow::Error) -> Value {
    json!({
        "root": root,
        "error": format!("{}: {error}", root.display()),
        "measured": {"root": root, "age_seconds": null, "missing": {"snapshot": true}},
    })
}

fn measured(header: &snapshot::Header, now: i64) -> Value {
    let age = now.saturating_sub(header.finished).max(0);
    let oldest_age = now.saturating_sub(header.started).max(0);
    json!({
        "root": header.root,
        "hours_ago": age / 3600,
        "age_seconds": age,
        "oldest_observation_age_seconds": oldest_age,
        "started_at_unix_s": header.started,
        "finished_at_unix_s": header.finished,
        "unreadable_folders": header.unreadable,
        "missing": {
            "unreadable_entries": header.unreadable,
            "excluded": header.local_coverage.as_ref().map(|coverage| coverage.excluded),
            "other_filesystems": header.local_coverage.as_ref().map(|coverage| coverage.other_filesystems),
            "non_utf8": header.local_coverage.as_ref().map(|coverage| coverage.non_utf8),
            "files_below_kib": header.local_coverage.as_ref().map(|coverage| coverage.min_file_kib),
        }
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
        assert!(answer(&DiskUsageConfig::default(), &Question::default(), now).is_err());
    }
}

//! The saved result of one scan: a JSON header line, then one line per big folder or file.
use super::{classify::Kind, snapshot_index, worktrees, Entry, Totals};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::{BufRead, BufReader, BufWriter, Write},
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Candidate {
    #[serde(flatten)]
    pub entry: Entry,
    pub kind: Kind,
    /// A running program, a mount or a unit file points at it.
    pub in_use: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<WorktreeState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeState {
    pub branch: Option<String>,
    #[serde(flatten)]
    pub facts: worktrees::Facts,
    pub verdict: worktrees::Verdict,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Header {
    pub root: String,
    pub started: i64,
    pub finished: i64,
    pub seen: u64,
    pub unreadable: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coverage: Option<super::ScanCoverage>,
    pub candidates: Vec<Candidate>,
    /// Identifies the matching folder index; absent in legacy snapshots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
}

impl Header {
    pub fn new(
        root: &Path,
        started: i64,
        finished: i64,
        totals: &Totals,
        candidates: Vec<Candidate>,
    ) -> Self {
        Self {
            root: root.to_string_lossy().into_owned(),
            started,
            finished,
            seen: totals.seen,
            unreadable: totals.unreadable,
            coverage: totals.coverage,
            candidates,
            generation: None,
        }
    }
}

pub fn file_for(dir: &Path, root: &Path) -> PathBuf {
    let name = root.to_string_lossy().trim_matches('/').replace('/', "%");
    let name = if name.is_empty() { "root" } else { &name };
    dir.join(format!("{name}.usage"))
}

fn encode(entry: &Entry) -> Result<String> {
    Ok(serde_json::to_string(&(
        entry.kib,
        entry.changed,
        entry.dir as u8,
        &entry.path,
    ))?)
}

fn decode(line: &str) -> Result<Entry> {
    let (kib, changed, dir, path): (u64, i64, u8, String) = serde_json::from_str(line)?;
    Ok(Entry {
        path,
        kib,
        changed,
        dir: dir == 1,
        ..Default::default()
    })
}

/// True only for our own abandoned temporary files or obsolete indexes.
fn obsolete_file(snapshot: &str, name: &str, current: Option<&str>) -> bool {
    let random_id = |id: &str| id.len() == 12 && id.bytes().all(|b| b.is_ascii_alphanumeric());
    let temporary = ["snapshot", "index"].iter().any(|kind| {
        name.strip_prefix(&format!(".{snapshot}.{kind}-"))
            .is_some_and(random_id)
    });
    let generation = name
        .strip_prefix(&format!("{snapshot}."))
        .and_then(|rest| rest.strip_suffix(".sqlite3"));
    temporary
        || generation.is_some_and(|generation| {
            generation.strip_prefix('g').is_some_and(random_id) && Some(generation) != current
        })
}

/// Written beside the old snapshot and renamed, so readers never meet half a file.
pub fn write(file: &Path, header: &Header, entries: &[Entry]) -> Result<()> {
    let dir = file.parent().context("snapshot has no folder")?;
    fs::create_dir_all(dir)?;
    let name = file
        .file_name()
        .and_then(|name| name.to_str())
        .context("invalid snapshot name")?;
    let lock = OpenOptions::new()
        .create(true)
        .write(true)
        .open(dir.join(format!(".{name}.lock")))?;
    lock.try_lock()
        .context("another writer is saving this disk usage snapshot")?;
    // A corrupt previous snapshot is not replaced or used to select files for cleanup.
    let previous = if file.try_exists()? {
        Some(read_header(file)?)
    } else {
        None
    };
    let current = previous
        .as_ref()
        .and_then(|header| header.generation.as_deref());
    for candidate in fs::read_dir(dir)? {
        let candidate = candidate?;
        if candidate
            .file_name()
            .to_str()
            .is_some_and(|candidate| obsolete_file(name, candidate, current))
        {
            fs::remove_file(candidate.path())?;
        }
    }
    let previous = previous.and_then(|header| header.generation);
    let snapshot_prefix = format!(".{name}.snapshot-");
    let index_prefix = format!(".{name}.index-");
    let temp = tempfile::Builder::new()
        .prefix(&snapshot_prefix)
        .rand_bytes(12)
        .tempfile_in(dir)?;
    let index = tempfile::Builder::new()
        .prefix(&index_prefix)
        .rand_bytes(12)
        .tempfile_in(dir)?;
    let index_name = index
        .path()
        .file_name()
        .and_then(|name| name.to_str())
        .context("invalid temporary index name")?;
    let generation = format!(
        "g{}",
        index_name
            .strip_prefix(&index_prefix)
            .context("invalid temporary index prefix")?
    );
    snapshot_index::write(index.path(), &generation, entries)?;
    let mut published = header.clone();
    published.generation = Some(generation.clone());
    {
        let mut out = BufWriter::new(temp.as_file());
        writeln!(out, "{}", serde_json::to_string(&published)?)?;
        for entry in entries {
            writeln!(out, "{}", encode(entry)?)?;
        }
        out.flush()?;
    }
    index.as_file().sync_all()?;
    temp.as_file().sync_all()?;
    // Publish the immutable index before its JSONL pointer. If interrupted, the
    // previous snapshot remains readable. Old binaries understand the JSONL rows.
    index.persist_noclobber(snapshot_index::file_for(file, &generation)?)?;
    temp.persist(file)?;
    if let Some(previous) = previous {
        if let Ok(path) = snapshot_index::file_for(file, &previous) {
            let _ = std::fs::remove_file(path);
        }
    }
    Ok(())
}

pub fn read_header(file: &Path) -> Result<Header> {
    let mut line = String::new();
    BufReader::new(std::fs::File::open(file)?).read_line(&mut line)?;
    Ok(serde_json::from_str(&line)?)
}

/// Entries that satisfy `keep`; the file is streamed, not held in memory.
pub fn read_entries(file: &Path, mut keep: impl FnMut(&Entry) -> bool) -> Result<Vec<Entry>> {
    let mut found = Vec::new();
    for line in BufReader::new(std::fs::File::open(file)?).lines().skip(1) {
        let entry = decode(&line?)?;
        if keep(&entry) {
            found.push(entry);
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_only_selects_our_abandoned_files() {
        let cases = [
            (
                ".root.usage.snapshot-123456abcdef",
                Some("g123456abcdef"),
                true,
            ),
            (
                ".root.usage.index-123456abcdef",
                Some("g123456abcdef"),
                true,
            ),
            (
                "root.usage.g123456abcdef.sqlite3",
                Some("g123456abcdef"),
                false,
            ),
            (
                "root.usage.g123456abcdef.sqlite3",
                Some("g999999abcdef"),
                true,
            ),
            ("root.usage.g123456abcde.sqlite3", None, false),
            ("other.usage.g123456abcdef.sqlite3", None, false),
            ("root.usage", None, false),
        ];
        for (name, current, expected) in cases {
            assert_eq!(
                obsolete_file("root.usage", name, current),
                expected,
                "{name}"
            );
        }
    }

    #[test]
    fn a_snapshot_survives_odd_names_and_is_found_by_root() {
        let temp = tempfile::tempdir().unwrap();
        let file = file_for(temp.path(), Path::new("/srv/storage"));
        assert!(file.ends_with("srv%storage.usage"));
        assert!(file_for(temp.path(), Path::new("/")).ends_with("root.usage"));
        let entries = vec![Entry {
            path: "/a/new\nline\t\"x\"".into(),
            kib: 5,
            changed: -3,
            dir: true,
            ..Default::default()
        }];
        let header = Header::new(
            Path::new("/srv/storage"),
            1,
            2,
            &Totals {
                seen: 9,
                unreadable: 1,
                ..Default::default()
            },
            vec![],
        );
        write(&file, &header, &entries).unwrap();
        assert_eq!(read_entries(&file, |_| true).unwrap(), entries);
        assert_eq!(read_header(&file).unwrap().seen, 9);
    }
}

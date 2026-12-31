//! The saved result of one scan: a JSON header line, then one line per big folder or file.
use super::{classify::Kind, worktrees, Entry, Totals};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{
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
    #[serde(default)]
    pub unreadable_entries: Option<u64>,
    #[serde(default)]
    pub excluded: Option<u64>,
    #[serde(default)]
    pub other_filesystems: Option<u64>,
    #[serde(default)]
    pub min_kib: Option<u64>,
    pub candidates: Vec<Candidate>,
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
            unreadable_entries: None,
            excluded: None,
            other_filesystems: None,
            min_kib: None,
            candidates,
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
        files: None,
        allocated_bytes: None,
    })
}

/// Written beside the old snapshot and renamed, so readers never meet half a file.
pub fn write(file: &Path, header: &Header, entries: &[Entry]) -> Result<()> {
    let dir = file.parent().context("snapshot has no folder")?;
    std::fs::create_dir_all(dir)?;
    let temp = tempfile::NamedTempFile::new_in(dir)?;
    {
        let mut out = BufWriter::new(temp.as_file());
        writeln!(out, "{}", serde_json::to_string(header)?)?;
        for entry in entries {
            writeln!(out, "{}", encode(entry)?)?;
        }
        out.flush()?;
    }
    temp.persist(file)?;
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
            files: None,
            allocated_bytes: None,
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

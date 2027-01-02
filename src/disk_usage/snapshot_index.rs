//! A generation-bound, read-only folder index beside each legacy snapshot.
//!
//! The scanner builds this in a temporary file. Only a complete index is renamed
//! into place; readers reject an index from a different snapshot generation.
use super::{query, Entry};
use anyhow::{anyhow, ensure, Context, Result};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

const MAX_CURSOR_BYTES: usize = 16 * 1024;
pub const MAX_PAGE_ITEMS: usize = 500;
// A temporary index cannot consume an unlimited amount of host storage.
const MAX_INDEX_PAGES: u64 = 262_144; // 1 GiB at 4096 bytes/page

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Cursor {
    generation: String,
    folder: String,
    kib: u64,
    path: String,
}

// Pure pagination decisions; database adapters only gather observed rows.
fn smaller_query_limit(limit: usize, tied_rows: usize) -> usize {
    limit.saturating_add(1).saturating_sub(tied_rows)
}

fn finish_page(mut children: Vec<Entry>, limit: usize) -> (Vec<Entry>, bool) {
    let more = children.len() > limit;
    children.truncate(limit);
    (children, more)
}

fn decode_cursor(raw: Option<&str>, generation: &str, folder: &str) -> Result<Option<Cursor>> {
    let Some(raw) = raw else { return Ok(None) };
    ensure!(
        raw.len() <= MAX_CURSOR_BYTES,
        "disk usage cursor is too large"
    );
    let cursor: Cursor = serde_json::from_str(raw).context("invalid disk usage cursor")?;
    ensure!(
        cursor.generation == generation,
        "disk usage snapshot changed; start again"
    );
    ensure!(
        cursor.folder == folder && query::parent(&cursor.path) == Some(folder),
        "disk usage cursor belongs to a different folder"
    );
    Ok(Some(cursor))
}

fn next_cursor(generation: &str, folder: &str, last: &Entry) -> Result<String> {
    Ok(serde_json::to_string(&Cursor {
        generation: generation.into(),
        folder: folder.into(),
        kib: last.kib,
        path: last.path.clone(),
    })?)
}

pub fn file_for(snapshot: &Path, generation: &str) -> Result<PathBuf> {
    ensure!(
        !generation.is_empty()
            && generation.len() <= 64
            && generation.bytes().all(|byte| byte.is_ascii_alphanumeric()),
        "invalid disk usage index generation"
    );
    let mut name = snapshot.as_os_str().to_os_string();
    name.push(format!(".{generation}.sqlite3"));
    Ok(PathBuf::from(name))
}

/// A not-yet-published index may be discarded after interruption. The previous
/// published snapshot and its index are never edited.
pub fn write(path: &Path, generation: &str, entries: &[Entry]) -> Result<()> {
    let mut db = Connection::open(path)?;
    db.execute_batch(&format!(
        "PRAGMA page_size=4096; PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
         PRAGMA max_page_count={MAX_INDEX_PAGES};
         CREATE TABLE generation (value TEXT NOT NULL);
         CREATE TABLE entries (
           path TEXT PRIMARY KEY, parent TEXT, kib INTEGER NOT NULL,
           changed INTEGER NOT NULL, dir INTEGER NOT NULL,
           allocated_bytes INTEGER, files INTEGER, filesystem_kind TEXT
         ) WITHOUT ROWID;
         CREATE INDEX children ON entries(parent, kib DESC, path ASC);"
    ))?;
    let tx = db.transaction()?;
    tx.execute("INSERT INTO generation VALUES (?1)", [generation])?;
    {
        let mut insert =
            tx.prepare_cached("INSERT INTO entries VALUES (?1,?2,?3,?4,?5,?6,?7,?8)")?;
        for entry in entries {
            insert.execute(params![
                entry.path,
                query::parent(&entry.path),
                entry.kib,
                entry.changed,
                entry.dir,
                entry.allocated_bytes,
                entry.files,
                entry.filesystem_kind
            ])?;
        }
    }
    tx.commit()?;
    drop(db);
    Ok(())
}

pub struct Page {
    pub own: Entry,
    pub children: Vec<Entry>,
    pub next_cursor: Option<String>,
}

fn entry(row: &Row<'_>) -> rusqlite::Result<Entry> {
    Ok(Entry {
        path: row.get(0)?,
        kib: row.get(1)?,
        changed: row.get(2)?,
        dir: row.get(3)?,
        allocated_bytes: row.get(4)?,
        files: row.get(5)?,
        filesystem_kind: row.get(6)?,
    })
}

pub fn page(
    snapshot: &Path,
    generation: &str,
    folder: &str,
    raw_cursor: Option<&str>,
    limit: usize,
) -> Result<Page> {
    ensure!(
        (1..=MAX_PAGE_ITEMS).contains(&limit),
        "invalid disk usage page size"
    );
    let cursor = decode_cursor(raw_cursor, generation, folder)?;
    let db = Connection::open_with_flags(
        file_for(snapshot, generation)?,
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .context("disk usage folder index is missing")?;
    let actual: String = db.query_row("SELECT value FROM generation", [], |row| row.get(0))?;
    ensure!(
        actual == generation,
        "disk usage folder index is being replaced; retry"
    );
    let columns = "path,kib,changed,dir,allocated_bytes,files,filesystem_kind";
    let own = db
        .query_row(
            &format!("SELECT {columns} FROM entries WHERE path=?1"),
            [folder],
            entry,
        )
        .optional()?
        .ok_or_else(|| anyhow!("{folder} is not in the snapshot"))?;

    let mut children = Vec::new();
    if let Some(cursor) = cursor {
        // Seek within the size tie first, then seek strictly smaller entries.
        // Both queries can use the whole (parent, kib, path) index instead of
        // walking all prior pages of a very large folder.
        let mut tied = db.prepare(&format!(
            "SELECT {columns} FROM entries WHERE parent=?1 AND kib=?2 AND path>?3
             ORDER BY path ASC LIMIT ?4"
        ))?;
        let rows = tied.query_map(params![folder, cursor.kib, cursor.path, limit + 1], entry)?;
        for row in rows {
            children.push(row?);
        }
        let remaining = smaller_query_limit(limit, children.len());
        if remaining > 0 {
            let mut smaller = db.prepare(&format!(
                "SELECT {columns} FROM entries WHERE parent=?1 AND kib<?2
                 ORDER BY kib DESC, path ASC LIMIT ?3"
            ))?;
            let rows = smaller.query_map(params![folder, cursor.kib, remaining], entry)?;
            for row in rows {
                children.push(row?);
            }
        }
    } else {
        let mut statement = db.prepare(&format!(
            "SELECT {columns} FROM entries WHERE parent=?1
             ORDER BY kib DESC, path ASC LIMIT ?2"
        ))?;
        let rows = statement.query_map(params![folder, limit + 1], entry)?;
        for row in rows {
            children.push(row?);
        }
    }
    let (children, more) = finish_page(children, limit);
    let next_cursor = more
        .then(|| {
            children
                .last()
                .map(|last| next_cursor(generation, folder, last))
        })
        .flatten()
        .transpose()?;
    Ok(Page {
        own,
        children,
        next_cursor,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pagination_decisions_cover_ties_boundaries_and_cursor_emission() {
        assert_eq!(smaller_query_limit(4, 0), 5);
        assert_eq!(smaller_query_limit(4, 3), 2);
        assert_eq!(smaller_query_limit(4, 5), 0);
        let rows = |n: usize| {
            (0..n)
                .map(|i| Entry {
                    path: format!("/a/{i}"),
                    ..Default::default()
                })
                .collect()
        };
        let (page, more) = finish_page(rows(4), 4);
        assert_eq!(page.len(), 4);
        assert!(!more);
        let (page, more) = finish_page(rows(5), 4);
        assert_eq!(page.len(), 4);
        assert!(more);
        assert_eq!(page.last().unwrap().path, "/a/3");
    }

    #[test]
    fn generation_cannot_escape_the_snapshot_directory() {
        let path = Path::new("/snapshots/root.usage");
        assert_eq!(
            file_for(path, "tmp123").unwrap(),
            PathBuf::from("/snapshots/root.usage.tmp123.sqlite3")
        );
        for invalid in ["", "../other", "x/y", "a.b"] {
            assert!(file_for(path, invalid).is_err());
        }
    }

    #[test]
    fn cursor_is_bound_to_snapshot_and_folder() {
        let entry = Entry {
            path: "/a/child".into(),
            kib: 7,
            ..Default::default()
        };
        let cursor = next_cursor("one", "/a", &entry).unwrap();
        assert_eq!(
            decode_cursor(Some(&cursor), "one", "/a")
                .unwrap()
                .unwrap()
                .kib,
            7
        );
        assert!(decode_cursor(Some(&cursor), "two", "/a").is_err());
        assert!(decode_cursor(Some(&cursor), "one", "/b").is_err());
        assert!(decode_cursor(Some("broken"), "one", "/a").is_err());
        assert!(decode_cursor(Some(&"x".repeat(MAX_CURSOR_BYTES + 1)), "one", "/a").is_err());
        assert!(decode_cursor(None, "one", "/a").unwrap().is_none());
    }
}

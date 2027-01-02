//! Indexed, immutable local snapshots. A reader opens just one generation for the
//! header and page; publishing a finished catalog never replaces an open handle.
use super::{classify, query, snapshot::Candidate};
use anyhow::{ensure, Result};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

pub(crate) fn file_for(dir: &Path, root: &Path) -> PathBuf {
    let normal: PathBuf = root.components().collect();
    let name = Sha256::digest(normal.as_os_str().as_encoded_bytes());
    dir.join(format!("{name:x}.sqlite3"))
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct Missing {
    pub unreadable: u64,
    pub excluded: u64,
    pub mount_boundaries: u64,
    pub vanished_or_unrepresentable: u64,
    pub entries_below_file_threshold: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Header {
    pub started: i64, // nanoseconds also identify the generation for cursors
    pub finished: i64,
    pub seen: u64,
    pub min_file_kib: u64,
    pub missing: Missing,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Cursor {
    started: String,
    folder: String,
    after_bytes: u64,
    after_path: String,
}

#[derive(Debug)]
struct Item {
    path: String,
    bytes: u64,
    changed: i64,
    file_count: u64,
    node_type: String,
}

impl Item {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            path: row.get(0)?,
            bytes: row.get(1)?,
            changed: row.get(2)?,
            file_count: row.get(3)?,
            node_type: row.get(4)?,
        })
    }

    fn json(&self, now: i64) -> Value {
        let kind = classify::kind(&self.path, self.node_type == "directory")
            .map_or_else(|| json!(self.node_type), |kind| json!(kind));
        json!({
            "path": self.path,
            "gib": query::gib(self.bytes / 1024),
            "idle_days": now.saturating_sub(self.changed).max(0) / 86_400,
            "allocated_bytes": self.bytes,
            "file_count": self.file_count,
            "last_change_unix": self.changed,
            "node_type": self.node_type,
            "kind": kind,
        })
    }
}

fn validate_cursor(cursor: &Cursor, started: i64, folder: &str) -> bool {
    cursor.started == started.to_string()
        && cursor.folder == folder
        && cursor.after_bytes <= i64::MAX as u64
        && Path::new(&cursor.after_path).parent() == Some(Path::new(folder))
}

pub(crate) struct Catalog(Connection);

impl Catalog {
    pub fn open(path: &Path) -> Result<Self> {
        Ok(Self(Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?))
    }

    pub fn header(&self) -> Result<Header> {
        let header: String = self
            .0
            .query_row("SELECT header FROM publication", [], |row| row.get(0))?;
        Ok(serde_json::from_str(&header)?)
    }

    pub fn candidates(&self) -> Result<Vec<Candidate>> {
        let candidates: String =
            self.0
                .query_row("SELECT candidates FROM publication", [], |row| row.get(0))?;
        Ok(serde_json::from_str(&candidates)?)
    }

    pub fn folder(
        &self,
        path: &str,
        started: i64,
        limit: usize,
        cursor: Option<&Cursor>,
        now: i64,
    ) -> Result<Option<Value>> {
        let own = self.0.query_row(
            "SELECT path, bytes, changed, files, node_type FROM entries WHERE path=?1 AND node_type='directory'",
            [path], Item::read,
        ).optional()?;
        let Some(own) = own else { return Ok(None) };
        let mut children = match cursor {
            Some(cursor) => {
                ensure!(validate_cursor(cursor, started, path), "disk_usage cursor is for a different folder or scan; restart from the first page");
                let mut stmt = self.0.prepare(
                    "SELECT path, bytes, changed, files, node_type FROM entries
                     WHERE parent=?1 AND (bytes, path)<(?2, ?3)
                     ORDER BY bytes DESC, path DESC LIMIT ?4",
                )?;
                let rows = stmt.query_map(
                    params![path, cursor.after_bytes, cursor.after_path, limit + 1],
                    Item::read,
                )?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            }
            None => {
                let mut stmt = self.0.prepare(
                    "SELECT path, bytes, changed, files, node_type FROM entries
                     WHERE parent=?1 ORDER BY bytes DESC, path DESC LIMIT ?2",
                )?;
                let rows = stmt.query_map(params![path, limit + 1], Item::read)?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            }
        };
        let has_more = children.len() > limit;
        children.truncate(limit);
        let next = children.last().filter(|_| has_more).map(|item| Cursor {
            started: started.to_string(),
            folder: path.to_owned(),
            after_bytes: item.bytes,
            after_path: item.path.clone(),
        });
        let shown = children.iter().map(|item| item.bytes).sum::<u64>();
        let mut folder = own.json(now);
        folder["children"] = json!(children
            .iter()
            .map(|item| item.json(now))
            .collect::<Vec<_>>());
        folder["other_gib"] = json!(query::gib(own.bytes.saturating_sub(shown) / 1024));
        folder["next_cursor"] = json!(next);
        Ok(Some(folder))
    }

    pub fn named(
        &self,
        name: &str,
        inside: Option<&str>,
        limit: usize,
        now: i64,
    ) -> Result<(u64, Vec<Value>)> {
        // Name search is deliberately not the folder-page query. Keep only the best
        // `limit` rows in memory; use existing Unicode and path-boundary semantics.
        let mut stmt = self.0.prepare(
            "SELECT path, bytes, changed, files, node_type FROM entries
             INDEXED BY by_size ORDER BY bytes DESC, path DESC",
        )?;
        let mut rows = stmt.query([])?;
        let mut page = Vec::new();
        let mut count = 0;
        while let Some(row) = rows.next()? {
            let path: &str = row.get_ref(0)?.as_str()?;
            if query::has_name(path, name)
                && inside.is_none_or(|folder| classify::is_inside(path, folder))
            {
                count += 1;
                if page.len() < limit {
                    page.push(Item::read(row)?.json(now));
                }
            }
        }
        Ok((count, page))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_matches_its_generation_and_parent() {
        for (started, folder, after_path, valid) in [
            (3, "/a", "/a/1", true),
            (2, "/a", "/a/1", false),
            (3, "/b", "/a/1", false),
            (3, "/a", "/ab/1", false),
            (3, "/a", "/a/b/1", false),
        ] {
            let cursor = Cursor {
                started: started.to_string(),
                folder: folder.into(),
                after_bytes: 0,
                after_path: after_path.into(),
            };
            assert_eq!(validate_cursor(&cursor, 3, "/a"), valid);
        }
    }

    #[test]
    fn allocated_bytes_are_not_rounded_and_classification_falls_back_to_type() {
        for (path, node_type, kind) in [
            ("/app/node_modules", "directory", "dependencies"),
            ("/app/readme", "file", "file"),
        ] {
            let item = Item {
                path: path.into(),
                bytes: 512,
                changed: 9,
                file_count: 7,
                node_type: node_type.into(),
            };
            let json = item.json(10);
            assert_eq!(json["kind"], kind);
            assert_eq!(json["allocated_bytes"], 512);
            assert_eq!(json["file_count"], 7);
            assert_eq!(json["last_change_unix"], 9);
        }
    }
}

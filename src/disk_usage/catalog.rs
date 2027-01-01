//! Indexed local snapshots. A published database has no writers or sidecars.
use super::{classify, query, snapshot::Candidate, Entry};
use anyhow::{ensure, Result};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    cmp::Reverse,
    collections::BTreeMap,
    path::{Path, PathBuf},
};

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Missing {
    pub excluded: u64,
    pub other_filesystems: u64,
    pub unreadable: u64,
    pub non_utf8: u64,
    pub small_files: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Scan {
    pub generation: String,
    pub started: i64,
    pub finished: i64,
    pub seen: u64,
    pub min_kib: u64,
    pub missing: Missing,
}

/// Order is descending by both columns, so SQLite can seek in the page index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    snapshot: String,
    folder: String,
    allocated_bytes: i64,
    path: String,
}

#[derive(Debug)]
pub(super) struct Node {
    pub id: i64,
    pub path: String,
    pub bytes: i64,
    pub files: u64,
    pub changed: i64,
    pub entry_type: String,
}

impl Node {
    pub fn entry(self) -> Entry {
        Entry {
            dir: self.entry_type == "directory",
            path: self.path,
            kib: (self.bytes / 1024) as u64,
            changed: self.changed,
        }
    }

    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            path: row.get(1)?,
            bytes: row.get(2)?,
            files: row.get(3)?,
            changed: row.get(4)?,
            entry_type: row.get(5)?,
        })
    }

    fn item(&self, now: i64) -> serde_json::Value {
        serde_json::json!({
            "path": self.path,
            "allocated_bytes": self.bytes,
            "file_count": self.files,
            "last_change_unix": self.changed,
            "kind": classify::kind(&self.path, self.entry_type == "directory")
                .map_or_else(|| serde_json::json!(self.entry_type), |kind| serde_json::json!(kind)),
            "entry_type": self.entry_type,
            "gib": query::gib((self.bytes / 1024) as u64),
            "idle_days": now.saturating_sub(self.changed).max(0) / 86_400,
        })
    }
}

const NODE_COLUMNS: &str = "id, path, bytes, files, changed, entry_type";

pub(super) fn root_text(root: &str) -> &str {
    let path = root.trim_end_matches('/');
    if path.is_empty() && root.starts_with('/') {
        "/"
    } else {
        path
    }
}

pub(super) fn path_for(dir: &Path, root: &str) -> PathBuf {
    dir.join(format!(
        "local-v1-{:x}.sqlite",
        Sha256::digest(root.as_bytes())
    ))
}

pub(super) fn node(db: &Connection, path: &str) -> Result<Option<Node>> {
    Ok(db
        .query_row(
            &format!("SELECT {NODE_COLUMNS} FROM nodes WHERE path=?1"),
            [path],
            Node::from_row,
        )
        .optional()?)
}

pub(super) struct View {
    db: Connection,
    pub scan: Scan,
    pub refresh_pending: bool,
}

impl View {
    pub fn open(dir: &Path, root: &str) -> Result<Option<Self>> {
        let path = path_for(dir, root);
        if !path.try_exists()? {
            return Ok(None);
        }
        let db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let refresh_pending = path.with_extension("staging").try_exists()?;
        let finished: String = db.query_row("SELECT published FROM scan", [], |row| row.get(0))?;
        let scan = serde_json::from_str(&finished)?;
        Ok(Some(Self {
            db,
            scan,
            refresh_pending,
        }))
    }

    pub fn folder(
        &self,
        path: &str,
        limit: usize,
        cursor: Option<&Cursor>,
        now: i64,
    ) -> Result<Option<serde_json::Value>> {
        if let Some(cursor) = cursor {
            ensure!(
                cursor_matches(cursor, &self.scan.generation, path),
                "disk_usage cursor is for a different folder or scan; restart from the first page"
            );
        }
        let Some(own) = node(&self.db, path)? else {
            return Ok(None);
        };
        let order = "ORDER BY bytes DESC, path DESC";
        let size = limit + 1;
        let rows = if let Some(after) = cursor {
            let mut statement = self.db.prepare(&format!(
                "SELECT {NODE_COLUMNS} FROM nodes WHERE parent=?1 AND (bytes,path)<(?2,?3)
                 {order} LIMIT ?4"
            ))?;
            let mapped = statement.query_map(
                params![own.id, after.allocated_bytes, after.path, size],
                Node::from_row,
            )?;
            mapped.collect::<rusqlite::Result<Vec<_>>>()?
        } else {
            let mut statement = self.db.prepare(&format!(
                "SELECT {NODE_COLUMNS} FROM nodes WHERE parent=?1 {order} LIMIT ?2"
            ))?;
            let mapped = statement.query_map(params![own.id, size], Node::from_row)?;
            mapped.collect::<rusqlite::Result<Vec<_>>>()?
        };
        let next = next_cursor(&rows, limit, &self.scan.generation, path);
        let children: Vec<_> = rows
            .iter()
            .take(limit)
            .map(|child| child.item(now))
            .collect();
        let other = own
            .bytes
            .saturating_sub(rows.iter().take(limit).map(|child| child.bytes).sum());
        let mut folder = own.item(now);
        folder["children"] = serde_json::json!(children);
        folder["next_cursor"] = serde_json::json!(next);
        folder["other_gib"] = serde_json::json!(query::gib((other / 1024) as u64));
        Ok(Some(folder))
    }

    pub fn candidates(&self) -> Result<Vec<Candidate>> {
        let found: String = self
            .db
            .query_row("SELECT candidates FROM scan", [], |row| row.get(0))?;
        Ok(serde_json::from_str(&found)?)
    }

    /// Keep the legacy case-insensitive Unicode match. Memory is bounded even when every name matches.
    pub fn named(
        &self,
        needle: &str,
        inside: Option<&str>,
        limit: usize,
        now: i64,
    ) -> Result<(usize, Vec<query::Item>)> {
        let mut statement = self
            .db
            .prepare(&format!("SELECT {NODE_COLUMNS} FROM nodes"))?;
        let mut rows = statement.query([])?;
        let mut found = BTreeMap::new();
        let mut count = 0;
        while let Some(row) = rows.next()? {
            let item = Node::from_row(row)?;
            if inside.is_none_or(|path| classify::is_inside(&item.path, path))
                && query::has_name(&item.path, needle)
            {
                count += 1;
                let entry = item.entry();
                found.insert((Reverse(entry.kib), entry.path.clone()), entry);
                if found.len() > limit {
                    found.pop_last();
                }
            }
        }
        Ok((
            count,
            query::named(found.into_values().collect(), limit, now),
        ))
    }
}

fn cursor_matches(cursor: &Cursor, generation: &str, path: &str) -> bool {
    cursor.snapshot == generation && cursor.folder == path && cursor.allocated_bytes >= 0
}

fn next_cursor(rows: &[Node], limit: usize, snapshot: &str, folder: &str) -> Option<Cursor> {
    if rows.len() <= limit {
        return None;
    }
    let last = rows.get(limit.checked_sub(1)?)?;
    Some(Cursor {
        snapshot: snapshot.to_owned(),
        folder: folder.to_owned(),
        allocated_bytes: last.bytes,
        path: last.path.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_trailing_slashes_for_snapshot_identity() {
        for (root, expected) in [("/", "/"), ("/srv/storage/", "/srv/storage"), ("", "")] {
            assert_eq!(root_text(root), expected);
        }
    }

    #[test]
    fn cursor_is_after_the_last_shown_row_and_bound_to_its_snapshot_and_folder() {
        let rows: Vec<_> = [("/a/b", 21), ("/a/a", 21), ("/a/c", 3)]
            .into_iter()
            .map(|(path, bytes)| Node {
                id: 0,
                path: path.into(),
                bytes,
                files: 1,
                changed: 0,
                entry_type: "file".into(),
            })
            .collect();
        for (limit, expected) in [(0, None), (1, Some("/a/b")), (2, Some("/a/a")), (3, None)] {
            let cursor = next_cursor(&rows, limit, "scan", "/a");
            assert_eq!(cursor.as_ref().map(|one| one.path.as_str()), expected);
            if let Some(cursor) = cursor {
                for (id, path, accepts) in [
                    ("scan", "/a", true),
                    ("scan2", "/a", false),
                    ("scan", "/", false),
                ] {
                    assert_eq!(cursor_matches(&cursor, id, path), accepts);
                }
            }
        }
    }
}

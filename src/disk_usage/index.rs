//! Local snapshots: a private staging database becomes an immutable answer by rename.
use super::{query, snapshot, Entry};
use anyhow::{Context, Result};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Row};
use serde::de::DeserializeOwned;
use std::path::{Path, PathBuf};

pub fn file_for(dir: &Path, root: &Path) -> PathBuf {
    let name = root
        .to_string_lossy()
        .replace('%', "%25")
        .replace('/', "%2F");
    dir.join(format!("{name}.sqlite"))
}

pub fn open(file: &Path) -> Result<Option<Connection>> {
    match std::fs::metadata(file) {
        Ok(_) => Ok(Some(Connection::open_with_flags(
            file,
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub fn header(db: &Connection) -> Result<snapshot::Header> {
    get(db, "header")?.context("local snapshot has no completion record")
}

pub fn get<T: DeserializeOwned>(db: &Connection, key: &str) -> Result<Option<T>> {
    let json: Option<String> = db
        .query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0))
        .optional()?;
    Ok(json.map(|v| serde_json::from_str(&v)).transpose()?)
}

pub fn read_entries(db: &Connection, keep: impl Fn(&Entry) -> bool) -> Result<Vec<Entry>> {
    let mut stmt = db.prepare("SELECT path,kib,changed,dir,files FROM entries")?;
    let mut rows = stmt.query([])?;
    let mut found = Vec::new();
    while let Some(row) = rows.next()? {
        let entry = read_entry(row)?;
        if keep(&entry) {
            found.push(entry);
        }
    }
    Ok(found)
}

fn read_entry(row: &Row<'_>) -> rusqlite::Result<Entry> {
    Ok(Entry {
        path: row.get(0)?,
        kib: row.get(1)?,
        changed: row.get(2)?,
        dir: row.get(3)?,
        files: Some(row.get(4)?),
    })
}

/// The header and page are read from the same inode, even during publication.
pub fn folder(
    db: &Connection,
    path: &str,
    offset: i64,
    limit: usize,
    now: i64,
) -> Result<Option<query::Folder>> {
    let Some(own) = db
        .query_row(
            "SELECT path,kib,changed,dir,files FROM entries WHERE path = ?1",
            [path],
            read_entry,
        )
        .optional()?
    else {
        return Ok(None);
    };
    let mut stmt = db.prepare_cached(
        "SELECT path,kib,changed,dir,files FROM entries
         WHERE parent = ?1 ORDER BY kib DESC, path LIMIT ?2 OFFSET ?3",
    )?;
    let children = stmt
        .query_map(params![path, (limit + 1) as i64, offset], read_entry)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(Some(query::folder_page(
        &own, &children, offset, limit, now,
    )))
}

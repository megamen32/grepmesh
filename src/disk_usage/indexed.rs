//! Local snapshots use a ordered child index for folder pages. Readers see either the
//! previous database or the complete replacement, never the walk/checkpoint in progress.
#[cfg(unix)]
use super::query;
use super::{snapshot::Header, Entry};
#[cfg(unix)]
use anyhow::Context;
use anyhow::Result;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use std::path::{Path, PathBuf};

pub fn file_for(legacy: &Path) -> PathBuf {
    legacy.with_extension("usage.sqlite")
}

#[cfg(unix)]
pub fn write(file: &Path, header: &Header, entries: &[Entry]) -> Result<()> {
    let dir = file.parent().context("snapshot has no directory")?;
    let temp = tempfile::NamedTempFile::new_in(dir)?;
    let mut db = Connection::open(temp.path())?;
    db.execute_batch(
        "PRAGMA journal_mode=DELETE;
         CREATE TABLE header (data TEXT NOT NULL, candidates TEXT NOT NULL);
         CREATE TABLE entries (path TEXT PRIMARY KEY, parent TEXT, kib INTEGER NOT NULL, data TEXT NOT NULL);",
    )?;
    let txn = db.transaction()?;
    let mut metadata = header.clone();
    let candidates = std::mem::take(&mut metadata.candidates);
    txn.execute(
        "INSERT INTO header VALUES (?1, ?2)",
        params![
            serde_json::to_string(&metadata)?,
            serde_json::to_string(&candidates)?
        ],
    )?;
    {
        let mut insert = txn.prepare("INSERT INTO entries VALUES (?1, ?2, ?3, ?4)")?;
        for entry in entries {
            insert.execute(params![
                entry.path,
                query::parent(&entry.path),
                entry.kib,
                serde_json::to_string(entry)?
            ])?;
        }
    }
    txn.execute_batch("CREATE INDEX children ON entries(parent, kib DESC, path);")?;
    txn.commit()?;
    db.close().map_err(|(_, error)| error)?;
    temp.persist(file)?;
    Ok(())
}

pub struct Reader(Connection);

impl Reader {
    pub fn open(legacy: &Path) -> Result<Option<Self>> {
        let file = file_for(legacy);
        match file.metadata() {
            Ok(_) => Ok(Some(Self(Connection::open_with_flags(
                file,
                OpenFlags::SQLITE_OPEN_READ_ONLY,
            )?))),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub fn header(&self) -> Result<Header> {
        let data: String = self
            .0
            .query_row("SELECT data FROM header", [], |row| row.get(0))?;
        Ok(serde_json::from_str(&data)?)
    }

    pub fn header_with_candidates(&self) -> Result<Header> {
        let mut header = self.header()?;
        let data: String = self
            .0
            .query_row("SELECT candidates FROM header", [], |row| row.get(0))?;
        header.candidates = serde_json::from_str(&data)?;
        Ok(header)
    }

    pub fn folder(&self, path: &str, limit: usize, offset: u32) -> Result<Vec<Entry>> {
        let own: Option<String> = self
            .0
            .query_row("SELECT data FROM entries WHERE path = ?1", [path], |row| {
                row.get(0)
            })
            .optional()?;
        let Some(own) = own else {
            return Ok(Vec::new());
        };
        let mut entries = vec![serde_json::from_str(&own)?];
        let mut stmt = self.0.prepare(
            "SELECT data FROM entries WHERE parent = ?1 ORDER BY kib DESC, path LIMIT ?2 OFFSET ?3",
        )?;
        let mut rows = stmt.query(params![path, limit as i64, offset])?;
        while let Some(row) = rows.next()? {
            entries.push(serde_json::from_str(&row.get::<_, String>(0)?)?);
        }
        Ok(entries)
    }

    pub fn read_entries(&self, mut keep: impl FnMut(&Entry) -> bool) -> Result<Vec<Entry>> {
        let mut stmt = self.0.prepare("SELECT data FROM entries")?;
        let mut rows = stmt.query([])?;
        let mut entries = Vec::new();
        while let Some(row) = rows.next()? {
            let entry = serde_json::from_str(&row.get::<_, String>(0)?)?;
            if keep(&entry) {
                entries.push(entry);
            }
        }
        Ok(entries)
    }
}

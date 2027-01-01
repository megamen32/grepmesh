//! Resumable local scan and immutable, indexed folder pages. The staging
//! database holds both the work frontier and its results in the same journal.
use super::classify;
use anyhow::{ensure, Context, Result};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

#[cfg(unix)]
const SCHEMA: &str = "
    CREATE TABLE scan (
        id INTEGER PRIMARY KEY CHECK(id=1), settings TEXT NOT NULL,
        generation TEXT NOT NULL, started INTEGER NOT NULL, finished INTEGER,
        unreadable INTEGER NOT NULL DEFAULT 0, excluded INTEGER NOT NULL DEFAULT 0,
        other_filesystem INTEGER NOT NULL DEFAULT 0, seen INTEGER NOT NULL DEFAULT 1
    );
    CREATE TABLE node (
        id INTEGER PRIMARY KEY, parent INTEGER NOT NULL, name TEXT NOT NULL,
        kind TEXT NOT NULL, phase INTEGER NOT NULL, blocks INTEGER NOT NULL,
        changed INTEGER NOT NULL, files INTEGER NOT NULL
    );
    CREATE UNIQUE INDEX lookup ON node(parent, name);
    CREATE INDEX listing ON node(id) WHERE phase = 3;
    CREATE INDEX todo ON node(id DESC) WHERE phase != 2;
    CREATE INDEX page ON node(parent, blocks DESC, id DESC);
    CREATE TABLE hardlink (ino INTEGER PRIMARY KEY);
    CREATE TABLE repo (path TEXT PRIMARY KEY);
";

fn files(dir: &Path, root: &Path) -> (PathBuf, PathBuf) {
    use sha2::{Digest, Sha256};
    let name = format!("{:x}", Sha256::digest(root.as_os_str().as_encoded_bytes()));
    (
        dir.join(format!("{name}.tree-v1.sqlite")),
        dir.join(format!("{name}.tree-v1.in-progress")),
    )
}

fn join(folder: &str, name: &str) -> String {
    format!("{}/{name}", folder.trim_end_matches('/'))
}

fn child_id(db: &Connection, parent: i64, name: &str) -> Result<Option<i64>> {
    Ok(db
        .query_row(
            "SELECT id FROM node WHERE parent=? AND name=?",
            params![parent, name],
            |r| r.get(0),
        )
        .optional()?)
}

fn lookup(db: &Connection, root: &Path, path: &str) -> Result<Option<i64>> {
    let relative = Path::new(path).strip_prefix(root)?;
    let mut id = 1;
    for element in relative.components() {
        let std::path::Component::Normal(name) = element else {
            return Ok(None);
        };
        let Some(next) = child_id(db, id, name.to_str().context("not UTF-8")?)? else {
            return Ok(None);
        };
        id = next;
    }
    Ok(Some(id))
}

#[cfg(unix)]
fn full_path(db: &Connection, root: &str, mut id: i64) -> Result<String> {
    let mut names = Vec::new();
    let mut stmt = db.prepare_cached("SELECT parent,name FROM node WHERE id=?")?;
    while id != 1 {
        let (parent, name) = stmt.query_row([id], |r| Ok((r.get(0)?, r.get::<_, String>(1)?)))?;
        names.push(name);
        id = parent;
    }
    if names.is_empty() {
        return Ok(root.into());
    }
    names.reverse();
    Ok(join(root, &names.join("/")))
}

#[derive(Debug, PartialEq, Eq)]
struct Cursor<'a> {
    generation: &'a str,
    parent: i64,
    blocks: i64,
    id: i64,
}

fn boundary(cursor: Option<&str>, generation: &str, parent: i64) -> Result<(i64, i64)> {
    let Some(token) = cursor else {
        return Ok((i64::MAX, i64::MAX));
    };
    let bad = || anyhow::anyhow!("invalid cursor; request the first page again");
    let mut parts = token.split(':');
    let parsed = Cursor {
        generation: parts.next().ok_or_else(bad)?,
        parent: parts.next().ok_or_else(bad)?.parse()?,
        blocks: parts.next().ok_or_else(bad)?.parse()?,
        id: parts.next().ok_or_else(bad)?.parse()?,
    };
    ensure!(
        parts.next().is_none()
            && parsed.generation == generation
            && parsed.parent == parent
            && parsed.id > 0
            && parsed.blocks >= 0,
        "cursor is for a different folder or snapshot; request the first page again"
    );
    Ok((parsed.blocks, parsed.id))
}

pub fn missing_snapshot(root: &Path, in_progress: bool) -> Value {
    json!({"root": root, "age_seconds": null, "hours_ago": null,
           "missing": {"snapshot": true, "scan_pending": in_progress}})
}

pub fn folder(
    dir: &Path,
    root: &Path,
    path: &str,
    limit: usize,
    cursor: Option<&str>,
    now: i64,
) -> Result<Option<Value>> {
    let (published, staging) = files(dir, root);
    let db = match Connection::open_with_flags(&published, OpenFlags::SQLITE_OPEN_READ_ONLY) {
        Ok(db) => db,
        Err(_) if !published.try_exists()? => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let (generation, started, finished, unreadable, excluded, other): (_, i64, i64, i64, i64, i64) =
        db.query_row(
            "SELECT generation,started,finished,unreadable,excluded,other_filesystem FROM scan",
            [],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )?;
    let measured = json!({
        "root": root,
        "started_at": started,
        "finished_at": finished,
        "age_seconds": now.saturating_sub(finished).max(0),
        "hours_ago": now.saturating_sub(finished).max(0) / 3600,
        "missing": {
            "unreadable_or_changed": unreadable, "excluded": excluded,
            "other_filesystem": other, "scan_pending": staging.try_exists()?
        }
    });
    let mut row =
        db.prepare_cached("SELECT name,kind,blocks,changed,files,id FROM node WHERE id=?")?;
    let own = match lookup(&db, root, path)? {
        Some(id) => row.query_row([id], Node::read).optional()?,
        None => None,
    };
    let Some(own) = own else {
        ensure!(
            cursor.is_none(),
            "folder no longer present; request its parent"
        );
        return Ok(Some(
            json!({"measured": measured, "folder": null, "missing_path": path}),
        ));
    };
    let (blocks, id) = boundary(cursor, &generation, own.id)?;
    // Two index ranges rather than walking a giant equal-size group for deep
    // pages of empty files. The first page can skip the equal-size range.
    let mut rows = Vec::new();
    if cursor.is_some() {
        let mut tied = db.prepare(
            "SELECT name,kind,blocks,changed,files,id FROM node
             WHERE parent=? AND blocks=? AND id<? ORDER BY id DESC LIMIT ?",
        )?;
        rows = tied
            .query_map(params![own.id, blocks, id, limit + 1], Node::read)?
            .collect::<rusqlite::Result<_>>()?;
    }
    let remaining = limit + 1 - rows.len();
    if remaining != 0 {
        let mut smaller = db.prepare(
            "SELECT name,kind,blocks,changed,files,id FROM node
             WHERE parent=? AND blocks<? ORDER BY blocks DESC,id DESC LIMIT ?",
        )?;
        for row in smaller.query_map(params![own.id, blocks, remaining], Node::read)? {
            rows.push(row?);
        }
    }
    let more = rows.len() > limit;
    rows.truncate(limit);
    let next = rows
        .last()
        .filter(|_| more)
        .map(|r| format!("{generation}:{}:{}:{}", own.id, r.blocks, r.id));
    let shown = rows.iter().map(|r| r.blocks).sum::<i64>();
    let children: Vec<_> = rows
        .iter()
        .map(|r| r.item(&join(path, &r.name), now))
        .collect();
    let mut result = own.item(path, now);
    result["children"] = json!(children);
    result["next_cursor"] = json!(next);
    result["other_gib"] = json!(gib(own.blocks.saturating_sub(shown)));
    Ok(Some(json!({"measured": measured, "folder": result})))
}

pub fn pending(dir: &Path, root: &Path) -> Result<bool> {
    Ok(files(dir, root).1.try_exists()?)
}

struct Node {
    name: String,
    kind: String,
    blocks: i64,
    changed: i64,
    files: i64,
    id: i64,
}

fn gib(blocks: i64) -> f64 {
    blocks as f64 / (1 << 21) as f64
}

impl Node {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            name: row.get(0)?,
            kind: row.get(1)?,
            blocks: row.get(2)?,
            changed: row.get(3)?,
            files: row.get(4)?,
            id: row.get(5)?,
        })
    }

    fn item(&self, path: &str, now: i64) -> Value {
        json!({
            "path": path, "kind": self.kind, "allocated_bytes": self.blocks.saturating_mul(512),
            "gib": gib(self.blocks), "file_count": self.files, "changed_at": self.changed,
            "idle_days": now.saturating_sub(self.changed).max(0) / 86_400,
            "category": classify::kind(path, self.kind == "directory"),
        })
    }
}

#[cfg(unix)]
pub use scanner::{build, lock};
#[cfg(unix)]
mod scanner;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_units_do_not_depend_on_the_live_filesystem() {
        assert_eq!(join("/", "file"), "/file");
        assert_eq!(join("/a", "file"), "/a/file");
        let dir = Path::new("/out");
        assert_ne!(files(dir, Path::new("/root")), files(dir, Path::new("/")));
        assert_ne!(files(dir, Path::new("/a%b")), files(dir, Path::new("/a/b")));
        assert_eq!(
            missing_snapshot(Path::new("/"), true)["missing"]["scan_pending"],
            true
        );
        let example = Node {
            name: "file".into(),
            kind: "file".into(),
            blocks: 1 << 21,
            changed: 100,
            files: 1,
            id: 2,
        };
        let item = example.item("/file", 200);
        assert_eq!(item["gib"], 1.0);
        assert_eq!(item["allocated_bytes"], 1 << 30);
        assert_eq!(item["changed_at"], 100);
        assert_eq!(item["file_count"], 1);
    }

    #[test]
    fn pagination_cursors_are_bound_to_the_folder_and_snapshot() {
        for (cursor, expected) in [(None, (i64::MAX, i64::MAX)), (Some("gen:9:0:77"), (0, 77))] {
            assert_eq!(boundary(cursor, "gen", 9).unwrap(), expected);
        }
        for cursor in [
            "previous:9:0:77",
            "gen:8:0:77",
            "gen:9:-1:77",
            "gen:9:0:0",
            "gen:9:0:77:1",
        ] {
            assert!(boundary(Some(cursor), "gen", 9).is_err());
        }
    }
}

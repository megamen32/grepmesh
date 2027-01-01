use super::*;

pub(super) fn fingerprint(meta: &fs::Metadata) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        format!(
            "{}:{}:{}:{}:{}:{}",
            meta.dev(),
            meta.ino(),
            meta.ctime(),
            meta.ctime_nsec(),
            meta.len(),
            metadata_mtime_ns(meta)
        )
    }
    #[cfg(not(unix))]
    {
        format!(
            "{}:{}:{:?}",
            meta.len(),
            metadata_mtime_ns(meta),
            meta.created().ok()
        )
    }
}

pub(super) fn ensure_body_stamp(c: &Connection) -> Result<(), String> {
    let present = || {
        table_columns(c, "grepmesh_file_versions")
            .map(|columns| columns.iter().any(|name| name == "body_stamp"))
    };
    if !present()? {
        if let Err(error) =
            c.execute_batch("ALTER TABLE grepmesh_file_versions ADD COLUMN body_stamp TEXT")
        {
            if !present()? {
                return Err(error.to_string());
            }
        }
    }
    Ok(())
}

pub(super) fn remember(
    c: &Connection,
    path: &Path,
    stamp: &str,
    body_read: bool,
) -> rusqlite::Result<()> {
    // A nullable stamp, rather than a flag, keeps a legacy application's
    // update of stamp from lending old provenance to a new file version.
    c.execute(
        "INSERT INTO grepmesh_file_versions(path,stamp,body_stamp) VALUES(?1,?2,?3)
         ON CONFLICT(path) DO UPDATE SET stamp=excluded.stamp, body_stamp=excluded.body_stamp
         WHERE stamp<>excluded.stamp OR body_stamp IS NOT excluded.body_stamp",
        params![name(path)?, stamp, body_read.then_some(stamp)],
    )?;
    Ok(())
}

pub(super) fn unchanged(
    c: &Connection,
    path: &Path,
    meta: &fs::Metadata,
) -> rusqlite::Result<bool> {
    c.prepare_cached("SELECT EXISTS(SELECT 1 FROM grepmesh_file_versions v JOIN grepmesh_extraction_cache x ON x.path=v.path WHERE v.path=?1 AND v.stamp=?2 AND v.body_stamp=?2 AND x.size=?3 AND x.mtime_ns=?4 AND NOT EXISTS(SELECT 1 FROM grepmesh_pending_ocr WHERE path=?1))")?.query_row(params![name(path)?,fingerprint(meta),meta.len(),metadata_mtime_ns(meta).to_string()],|r|r.get(0))
}

fn name(path: &Path) -> rusqlite::Result<&str> {
    path.to_str()
        .ok_or_else(|| rusqlite::Error::InvalidPath(path.to_owned()))
}

pub(super) fn cycle_start(c: &Connection) -> rusqlite::Result<Option<u64>> {
    c.query_row(
        "SELECT CAST(value AS INTEGER) FROM grepmesh_metadata WHERE key='last_scan_start_ms'",
        [],
        |r| r.get(0),
    )
    .optional()
}

pub(super) fn completed_scope(c: &Connection) -> rusqlite::Result<Option<String>> {
    c.query_row(
        "SELECT value FROM grepmesh_metadata WHERE key='last_scan_scope'",
        [],
        |r| r.get(0),
    )
    .optional()
}

pub(super) fn has_active_cycle(c: &Connection) -> rusqlite::Result<bool> {
    let exists: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='grepmesh_scan' AND type='table')",
        [],
        |r| r.get(0),
    )?;
    if exists {
        c.query_row(
            "SELECT EXISTS(SELECT 1 FROM grepmesh_scan WHERE id=1)",
            [],
            |r| r.get(0),
        )
    } else {
        Ok(false)
    }
}

pub(super) fn finish_cycle(c: &Connection) -> rusqlite::Result<()> {
    c.execute("INSERT OR REPLACE INTO grepmesh_metadata(key,value) SELECT 'last_scan_start_ms',generation FROM grepmesh_scan WHERE id=1",[])?;
    // A resumed pass cannot cover notifications lost after it started.
    c.execute("DELETE FROM grepmesh_metadata WHERE key='watch_recovery' AND value=(SELECT value FROM grepmesh_metadata WHERE key='scan_watch_recovery')", [])?;
    c.execute(
        "DELETE FROM grepmesh_metadata WHERE key='scan_watch_recovery'",
        [],
    )?;
    c.execute("DELETE FROM grepmesh_scan WHERE id=1", [])?;
    Ok(())
}

pub(super) fn begin(c: &mut Connection, scope: &str, now: u64) -> rusqlite::Result<u64> {
    let tx = c.transaction()?;
    tx.execute_batch("CREATE TABLE IF NOT EXISTS grepmesh_metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS grepmesh_scan(id INTEGER PRIMARY KEY,scope TEXT,generation INTEGER,checked INTEGER,last_check INTEGER);
        CREATE TABLE IF NOT EXISTS grepmesh_scan_roots(root TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS grepmesh_scan_mounts(root TEXT PRIMARY KEY,device TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS grepmesh_mount_approvals(root TEXT PRIMARY KEY,previous TEXT NOT NULL,replacement TEXT NOT NULL);
        CREATE TRIGGER IF NOT EXISTS grepmesh_consume_mount AFTER UPDATE OF device ON grepmesh_scan_mounts BEGIN DELETE FROM grepmesh_mount_approvals WHERE root=NEW.root; END;
        CREATE TABLE IF NOT EXISTS grepmesh_scan_skipped(root TEXT,path TEXT,reason TEXT,PRIMARY KEY(root,path));
        CREATE TABLE IF NOT EXISTS grepmesh_scan_queue(root TEXT,path TEXT, UNIQUE(root,path));")?;
    let active: Option<u64> = tx
        .query_row(
            "SELECT generation FROM grepmesh_scan WHERE id=1 AND scope=?1",
            [scope],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(generation) = active {
        tx.commit()?;
        return Ok(generation);
    }
    tx.execute_batch("DELETE FROM grepmesh_scan_queue; DELETE FROM grepmesh_scan_roots; DELETE FROM grepmesh_scan_skipped;
        DELETE FROM grepmesh_metadata WHERE key='scan_watch_recovery';
        INSERT INTO grepmesh_metadata(key,value) SELECT 'scan_watch_recovery',value FROM grepmesh_metadata WHERE key='watch_recovery';")?;
    tx.execute(
        "INSERT OR REPLACE INTO grepmesh_scan VALUES(1,?1,?2,0,NULL)",
        params![scope, now],
    )?;
    tx.commit()?;
    Ok(now)
}

pub(super) fn same_mount(
    c: &Connection,
    root: &Path,
    device: Option<u64>,
) -> rusqlite::Result<bool> {
    let Some(device) = device else {
        return Ok(true);
    };
    let root = name(root)?;
    c.execute(
        "INSERT OR IGNORE INTO grepmesh_scan_mounts VALUES(?1,?2)",
        params![root, device.to_string()],
    )?;
    // A replacement needs explicit approval and a fresh root traversal.
    c.execute("UPDATE grepmesh_scan_mounts SET device=?2 WHERE root=?1 AND device<>?2
        AND NOT EXISTS(SELECT 1 FROM grepmesh_scan_roots WHERE root=?1)
        AND EXISTS(SELECT 1 FROM grepmesh_mount_approvals WHERE root=?1 AND previous=grepmesh_scan_mounts.device AND replacement=?2)",params![root,device.to_string()])?;
    c.query_row(
        "SELECT device=?2 FROM grepmesh_scan_mounts WHERE root=?1",
        params![root, device.to_string()],
        |r| r.get(0),
    )
}

pub(super) fn skipped(c: &Connection) -> rusqlite::Result<BTreeSet<PathBuf>> {
    let mut stmt = c.prepare("SELECT DISTINCT path FROM grepmesh_scan_skipped")?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(0).map(PathBuf::from))?;
    rows.collect()
}

pub(super) fn seeded(c: &Connection, root: &Path) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM grepmesh_scan_roots WHERE root=?1)",
        [name(root)?],
        |r| r.get(0),
    )
}

const PAGE_BYTES: usize = 64 * 1024;

fn page_full(count: usize, bytes: usize, elapsed: Duration) -> bool {
    count >= 128 || bytes >= PAGE_BYTES || elapsed >= Duration::from_millis(100)
}

fn pages(
    entries: impl Iterator<Item = Result<PathBuf, String>>,
    mut commit: impl FnMut(&[PathBuf]) -> Result<(), String>,
    mut now: impl FnMut() -> Duration,
) -> Result<(), String> {
    let mut started = now();
    let mut page = Vec::with_capacity(128);
    let mut bytes = 0;
    for entry in entries {
        let path = entry?;
        let len = path.as_os_str().len();
        if !page.is_empty() && bytes + len > PAGE_BYTES {
            commit(&page)?;
            page.clear();
            bytes = 0;
            started = now();
        }
        bytes += len;
        page.push(path);
        if page_full(page.len(), bytes, now().saturating_sub(started)) {
            commit(&page)?;
            page.clear();
            bytes = 0;
            started = now();
        }
    }
    if !page.is_empty() {
        commit(&page)?;
    }
    Ok(())
}

pub(super) fn skip(
    index: &PersistentIndex,
    c: &Connection,
    root: &Path,
    path: &Path,
    reason: &str,
) -> Result<(), String> {
    let _lease = index.write_lease()?;
    c.execute(
        "INSERT OR REPLACE INTO grepmesh_scan_skipped VALUES(?1,?2,?3)",
        params![root.to_string_lossy(), path.to_string_lossy(), reason],
    )
    .map(|_| ())
    .map_err(|e| e.to_string())
}

#[cfg(test)]
pub(super) fn enqueue_directory(
    index: &PersistentIndex,
    c: &mut Connection,
    root: &Path,
    dir: &Path,
) -> Result<(), String> {
    let mut cursor = None;
    while !directory_step(index, c, root, dir, &mut cursor)? {}
    Ok(())
}

pub(super) fn directory_step(
    index: &PersistentIndex,
    c: &mut Connection,
    root: &Path,
    dir: &Path,
    cursor: &mut Option<fs::ReadDir>,
) -> Result<bool, String> {
    let mut entries = match cursor.take().map_or_else(|| fs::read_dir(dir), Ok) {
        Ok(entries) => entries,
        Err(e) => {
            skip(index, c, root, dir, &e.to_string())?;
            return Ok(true);
        }
    };
    // Keep the parent queued until EOF. Restart replays only names, deduplicated by (root,path).
    let clock = Instant::now();
    let mut bytes = 0;
    let mut batch = Vec::new();
    let mut eof = false;
    let mut skipped = None;
    for i in 0..128 {
        if let Some(io) = &index.background_io {
            io.metadata();
        }
        if i > 0 && page_full(i, bytes, clock.elapsed()) {
            break;
        }
        match entries.next() {
            Some(Ok(entry)) if entry.path().to_str().is_some() => {
                let path = entry.path();
                bytes += path.as_os_str().len();
                batch.push(Ok(path));
            }
            Some(Ok(_)) => {
                skipped = Some("unsupported non-UTF8 name");
            }
            Some(Err(error)) => {
                let reason = error.to_string();
                skip(index, c, root, dir, &reason)?;
                eof = true;
                break;
            }
            None => {
                eof = true;
                break;
            }
        }
    }
    if let Some(reason) = skipped {
        skip(index, c, root, dir, reason)?;
    }
    pages(
        batch.into_iter(),
        |page| {
            crate::rebuild_guard::yield_scan();
            if let Some(reason) = crate::rebuild_guard::disk_block(&index.path) {
                return Err(reason);
            }
            let _lease = index.write_lease()?;
            let tx = c.transaction().map_err(|e| e.to_string())?;
            append(&tx, root, page).map_err(|e| e.to_string())?;
            tx.commit().map_err(|e| e.to_string())
        },
        || clock.elapsed(),
    )?;
    if !eof {
        *cursor = Some(entries);
    }
    Ok(eof)
}

fn append(c: &Connection, root: &Path, paths: &[PathBuf]) -> rusqlite::Result<()> {
    let mut insert =
        c.prepare_cached("INSERT OR IGNORE INTO grepmesh_scan_queue(root,path) VALUES(?1,?2)")?;
    for path in paths {
        insert.execute(params![name(root)?, name(path)?])?;
    }
    Ok(())
}

pub(super) fn seed(c: &mut Connection, root: &Path, paths: &[PathBuf]) -> rusqlite::Result<()> {
    let tx = c.transaction()?;
    append(&tx, root, paths)?;
    tx.execute("INSERT INTO grepmesh_scan_roots VALUES(?1)", [name(root)?])?;
    tx.commit()
}

pub(super) fn next(c: &Connection, root: &Path) -> rusqlite::Result<Vec<PathBuf>> {
    let mut q = c.prepare_cached(
        "SELECT path FROM grepmesh_scan_queue WHERE root=?1 ORDER BY path LIMIT 64",
    )?;
    let rows = q.query_map([name(root)?], |r| r.get::<_, String>(0).map(PathBuf::from))?;
    rows.collect()
}

pub(super) fn finish_page(
    c: &mut Connection,
    root: &Path,
    paths: &[PathBuf],
    children: &[PathBuf],
    now: u64,
) -> rusqlite::Result<u64> {
    let tx = c.transaction()?;
    let removed = {
        let mut delete =
            tx.prepare_cached("DELETE FROM grepmesh_scan_queue WHERE root=?1 AND path=?2")?;
        paths.iter().try_fold(0u64, |total, path| {
            delete
                .execute(params![name(root)?, name(path)?])
                .map(|n| total + n as u64)
        })?
    };
    if removed > 0 {
        append(&tx, root, children)?;
        tx.execute(
            "UPDATE grepmesh_scan SET checked=checked+?1,last_check=?2 WHERE id=1",
            params![removed, now],
        )?;
    }
    tx.commit()?;
    Ok(removed)
}

#[cfg(test)]
mod tests {
    #[test]
    fn replaced_mount_cannot_authorize_cleanup() {
        let mut c = Connection::open_in_memory().unwrap();
        begin(&mut c, "scope", 1).unwrap();
        let root = Path::new("/docs");
        assert!(same_mount(&c, root, Some(11)).unwrap());
        finish_cycle(&c).unwrap();
        begin(&mut c, "scope", 2).unwrap();
        assert!(!same_mount(&c, root, Some(12)).unwrap());
        assert!(same_mount(&c, root, Some(11)).unwrap());
        c.execute(
            "INSERT INTO grepmesh_mount_approvals VALUES('/docs','11','12')",
            [],
        )
        .unwrap();
        assert!(!same_mount(&c, root, Some(13)).unwrap());
        assert!(same_mount(&c, root, Some(12)).unwrap());
        assert!(!same_mount(&c, root, Some(11)).unwrap());
        assert_eq!(
            c.query_row("SELECT count(*) FROM grepmesh_mount_approvals", [], |r| {
                r.get::<_, usize>(0)
            })
            .unwrap(),
            0
        );
    }

    #[cfg(unix)]
    #[test]
    fn unsupported_names_preserve_valid_siblings() {
        use std::os::unix::ffi::OsStrExt;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("files");
        fs::create_dir(&root).unwrap();
        for i in 0..10u8 {
            fs::write(root.join(std::ffi::OsStr::from_bytes(&[255, 65 + i])), "x").unwrap();
            fs::write(root.join(i.to_string()), "y").unwrap();
        }
        let index = PersistentIndex::open(dir.path().join("index.db")).unwrap();
        let mut c = index.connection().unwrap();
        begin(&mut c, "scope", 1).unwrap();
        enqueue_directory(&index, &mut c, &root, &root).unwrap();
        assert_eq!(next(&c, &root).unwrap().len(), 10);
        assert!(skipped(&c).unwrap().contains(&root));
    }
    #[test]
    fn scheduled_directory_returns_before_eof_and_replays_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("docs");
        fs::create_dir(&root).unwrap();
        for i in 0..300 {
            fs::write(root.join(i.to_string()), "x").unwrap();
        }
        let index = PersistentIndex::open(dir.path().join("index.db")).unwrap();
        let mut c = index.connection().unwrap();
        begin(&mut c, "scope", 1).unwrap();
        seed(&mut c, &root, std::slice::from_ref(&root)).unwrap();
        let count = |c: &Connection| {
            c.query_row("SELECT count(*) FROM grepmesh_scan_queue", [], |r| {
                r.get::<_, usize>(0)
            })
            .unwrap()
        };
        assert!(!directory_step(&index, &mut c, &root, &root, &mut None).unwrap());
        assert!((2..=129).contains(&count(&c)));
        drop(c);
        let mut c = index.connection().unwrap();
        let mut cursor = None;
        for _ in 0..301 {
            if directory_step(&index, &mut c, &root, &root, &mut cursor).unwrap() {
                break;
            }
        }
        assert_eq!(count(&c), 301);
        assert!(cursor.is_none());
    }
    #[test]
    fn scan_pages_flush_slow_and_large_names_without_losing_entries() {
        let names = ["a".repeat(33000), "b".repeat(33000), "c".into(), "d".into()];
        let mut sizes = Vec::new();
        let mut seen = Vec::new();
        let mut ticks = [0, 0, 0, 0, 100, 100, 100].into_iter();
        pages(
            names.iter().map(|name| Ok(PathBuf::from(name))),
            |page| {
                sizes.push(page.len());
                seen.extend_from_slice(page);
                Ok(())
            },
            || Duration::from_millis(ticks.next().unwrap_or(100)),
        )
        .unwrap();
        assert_eq!(sizes, [1, 2, 1]);
        assert_eq!(seen, names.map(PathBuf::from));
    }
    use super::*;

    #[cfg(unix)]
    #[test]
    fn unchanged_file_skips_body_and_replacement_with_same_time_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source");
        fs::write(&path, "old").unwrap();
        let index = PersistentIndex::open(dir.path().join("db")).unwrap();
        index.replace_document(&path, "old").unwrap();
        let mut c = index.connection().unwrap();
        begin(&mut c, "scope", 42).unwrap();
        let meta = fs::metadata(&path).unwrap();
        let stamp = fingerprint(&meta);
        remember(&c, &path, &stamp, true).unwrap();
        assert!(unchanged(&c, &path, &meta).unwrap());
        let other = dir.path().join("other");
        fs::write(&other, "new").unwrap();
        fs::File::options()
            .write(true)
            .open(&other)
            .unwrap()
            .set_modified(meta.modified().unwrap())
            .unwrap();
        fs::rename(other, &path).unwrap();
        assert!(!unchanged(&c, &path, &fs::metadata(&path).unwrap()).unwrap());
    }

    #[test]
    fn interrupted_directory_keeps_parent_and_deduplicates_replayed_pages() {
        let mut c = Connection::open_in_memory().unwrap();
        let root = Path::new("/docs");
        begin(&mut c, "docs", 1).unwrap();
        seed(&mut c, root, &[root.to_owned()]).unwrap();
        let files = (0..301).map(|i| Ok(root.join(i.to_string())));
        let mut sizes = Vec::new();
        let result = pages(
            files.clone(),
            |page| {
                sizes.push(page.len());
                if sizes.len() == 2 {
                    return Err("interrupted".into());
                }
                append(&c, root, page).map_err(|e| e.to_string())
            },
            || Duration::ZERO,
        );
        assert!(result.is_err());
        assert_eq!(sizes, vec![128, 128]);
        assert_eq!(next(&c, root).unwrap()[0], root);
        pages(
            files,
            |page| append(&c, root, page).map_err(|e| e.to_string()),
            || Duration::ZERO,
        )
        .unwrap();
        finish_page(&mut c, root, &[root.to_owned()], &[], 2).unwrap();
        assert_eq!(
            c.query_row("SELECT count(*) FROM grepmesh_scan_queue", [], |r| r
                .get::<_, usize>(0))
                .unwrap(),
            301
        );
    }

    #[test]
    fn interrupted_completion_page_replays_without_double_counting() -> rusqlite::Result<()> {
        let mut c = Connection::open_in_memory()?;
        let root = Path::new("/docs");
        begin(&mut c, "scope", 1)?;
        let page = vec![root.join("a"), root.join("b")];
        seed(&mut c, root, &page)?;
        c.execute_batch("CREATE TRIGGER stop BEFORE DELETE ON grepmesh_scan_queue WHEN OLD.path='/docs/b' BEGIN SELECT RAISE(ABORT,'interrupted'); END;")?;
        assert!(finish_page(&mut c, root, &page, &[], 2).is_err());
        assert_eq!(next(&c, root)?, page);
        c.execute_batch("DROP TRIGGER stop")?;
        assert_eq!(finish_page(&mut c, root, &page, &[], 3)?, 2);
        assert_eq!(finish_page(&mut c, root, &page, &[], 4)?, 0);
        assert_eq!(
            c.query_row("SELECT checked FROM grepmesh_scan", [], |r| r
                .get::<_, usize>(0))?,
            2
        );
        Ok(())
    }

    #[test]
    fn restart_resumes_pending_children_only() -> rusqlite::Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("scan.sqlite");
        let root = dir.path();
        let child = root.join("child");
        let mut c = Connection::open(&db)?;
        let generation = begin(&mut c, "scope", 100)?;
        seed(&mut c, root, &[child.clone()])?;
        finish_page(
            &mut c,
            root,
            std::slice::from_ref(&child),
            &[child.join("a"), child.join("b")],
            101,
        )?;
        finish_page(&mut c, root, &[child.join("a")], &[], 102)?;
        drop(c);
        let mut c = Connection::open(db)?;
        assert_eq!(begin(&mut c, "scope", 200)?, generation);
        assert_eq!(next(&c, root)?, vec![child.join("b")]);
        assert_ne!(begin(&mut c, "different", 300)?, generation);
        assert!(next(&c, root)?.is_empty());
        Ok(())
    }
}

use super::*;

fn bounds(source: &str) -> (String, String) {
    (
        format!("{source}{}", std::path::MAIN_SEPARATOR),
        format!(
            "{source}{}",
            char::from(std::path::MAIN_SEPARATOR as u8 + 1)
        ),
    )
}

pub(super) fn retire_page(
    index: &PersistentIndex,
    c: &mut Connection,
    dir: &Path,
) -> Result<bool, String> {
    if row_evidence(dir) != RowEvidence::Missing {
        return Ok(false);
    }
    let (prefix, end) = bounds(dir.to_str().ok_or("non-UTF8 directory")?);
    let paths = {
        let mut stmt=c.prepare_cached("SELECT path FROM grepmesh_document_rows WHERE path>=?1 AND path<?2 UNION ALL SELECT path FROM grepmesh_path_bodies WHERE path>=?1 AND path<?2 LIMIT 17").map_err(|e|e.to_string())?;
        let rows = stmt
            .query_map(params![prefix, end], |r| r.get::<_, String>(0))
            .map_err(|e| e.to_string())?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|e| e.to_string())?
    };
    for path in paths.iter().take(16) {
        if row_evidence(dir) != RowEvidence::Missing {
            return Ok(false);
        }
        index.remove_document_with_connection(c, Path::new(path))?;
    }
    Ok(paths.len() <= 16)
}

pub(super) fn apply(
    index: &PersistentIndex,
    jobs: &mut BTreeMap<PathBuf, event_queue::Job>,
    roots: &BTreeMap<String, Vec<PathBuf>>,
    excludes: &[String],
    activity: &IndexActivityConfig,
) -> Result<(), String> {
    let mut c = index.connection()?;
    let matcher = compile_excludes(
        &excludes
            .iter()
            .chain(&activity.exclude_globs)
            .chain(&activity.metadata_only_globs)
            .cloned()
            .collect::<Vec<_>>(),
    )?;
    let allowed = |path: &Path| {
        roots
            .values()
            .flatten()
            .filter(|r| path.starts_with(r))
            .max_by_key(|r| r.components().count())
            .is_some_and(|root| {
                path.ancestors()
                    .take_while(|p| *p != root)
                    .all(|p| !excluded(p, root, &matcher))
            })
    };
    let mut pending = BTreeSet::new();
    for (path, _) in jobs.iter().filter(|(_, j)| j.event.renamed) {
        if pending.contains(path) {
            continue;
        }
        let pair = c
            .query_row(
                "SELECT source,target FROM grepmesh_renames WHERE target=?1 OR source=?1 LIMIT 1",
                [path.to_string_lossy().as_ref()],
                |r| {
                    Ok((
                        PathBuf::from(r.get::<_, String>(0)?),
                        PathBuf::from(r.get::<_, String>(1)?),
                    ))
                },
            )
            .optional()
            .map_err(|e| e.to_string())?;
        if let Some((src, dst)) = pair {
            if allowed(&src) && (src.extension() == dst.extension() || dst.is_dir()) {
                if relocate_page(index, &mut c, &src, &dst, allowed)
                    .map_err(|e| e.to_string())?
                    .1
                {
                    pending.extend([src, dst]);
                }
            }
        }
    }
    jobs.retain(|p, _| !pending.contains(p));
    Ok(())
}

fn same_file(old: &str, new: &str) -> bool {
    if old == new {
        return true;
    }
    // A rename changes ctime on Unix. Retain the device, inode, length and nanosecond mtime checks.
    let fields = |s: &str| s.split(':').map(str::to_owned).collect::<Vec<_>>();
    let (a, b) = (fields(old), fields(new));
    cfg!(unix) && a.len() == 6 && b.len() == 6 && a[..2] == b[..2] && a[4..] == b[4..]
}

fn matches_digest(path: &Path, expected: Option<&str>) -> bool {
    let Some(expected) = expected else {
        return false;
    };
    let Ok(mut file) = fs::File::open(path) else {
        return false;
    };
    let mut sha = Sha256::new();
    std::io::copy(&mut file, &mut sha).is_ok() && format!("{:x}", sha.finalize()) == expected
}

#[cfg(test)]
fn relocate(
    index: &PersistentIndex,
    c: &mut Connection,
    src: &Path,
    dst: &Path,
    allowed: impl Fn(&Path) -> bool,
) -> rusqlite::Result<usize> {
    event_queue::init(c)?;
    c.execute(
        "INSERT OR IGNORE INTO grepmesh_renames VALUES(?1,?2)",
        params![dst.to_str(), src.to_str()],
    )?;
    relocate_page(index, c, src, dst, allowed).map(|p| p.0)
}

#[derive(Debug, PartialEq)]
enum Reuse {
    Skip,
    Move,
    VerifyDigest,
}

fn reuse(
    permitted: bool,
    regular: bool,
    same_device: bool,
    canonical: bool,
    direct: bool,
    stamp: &str,
    current: &str,
) -> Reuse {
    if !(permitted && regular && same_device && canonical) {
        Reuse::Skip
    } else if stamp == current {
        Reuse::Move
    } else if direct && same_file(stamp, current) {
        Reuse::VerifyDigest
    } else {
        Reuse::Skip
    }
}

fn relocate_page(
    index: &PersistentIndex,
    c: &mut Connection,
    src: &Path,
    dst: &Path,
    allowed: impl Fn(&Path) -> bool,
) -> rusqlite::Result<(usize, bool)> {
    if row_evidence(src) != RowEvidence::Missing || !allowed(dst) {
        return Ok((0, false));
    }
    let Ok(meta) = fs::symlink_metadata(dst) else {
        return Ok((0, false));
    };
    if !(meta.is_file() || meta.is_dir()) {
        return Ok((0, false));
    }
    let Some(source) = src.to_str() else {
        return Ok((0, false));
    };
    let (prefix, end) = bounds(source);
    let after = c
        .query_row(
            "SELECT after FROM grepmesh_rename_cursor WHERE target=?1",
            [dst.to_str()],
            |r| r.get::<_, String>(0),
        )
        .optional()?
        .unwrap_or_default();
    let rows = {
        let mut stmt=c.prepare("SELECT v.path,v.stamp,x.content_hash FROM grepmesh_file_versions v JOIN grepmesh_extraction_cache x ON x.path=v.path WHERE v.path=?1 AND ?5='' UNION ALL SELECT path,stamp,NULL FROM grepmesh_file_versions WHERE ?4 AND path>=?2 AND path<?3 AND path>?5 ORDER BY path LIMIT 128")?;
        let rows = stmt.query_map(params![source, prefix, end, meta.is_dir(), after], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
            ))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    let next = rows.get(127).map(|r| r.0.clone());
    let moves = rows
        .into_iter()
        .filter_map(|(old, stamp, digest)| {
            let path = if old == source {
                dst.to_owned()
            } else {
                dst.join(old.strip_prefix(&prefix)?)
            };
            let m = fs::symlink_metadata(&path).ok()?;
            let permitted = allowed(&path) && index.source_allows_file(&path);
            let canonical = fs::canonicalize(&path).ok()? == path;
            let current = scan_journal::fingerprint(&m);
            let eligible = match reuse(
                permitted,
                m.is_file(),
                device_id(&m) == device_id(&meta),
                canonical,
                old == source,
                &stamp,
                &current,
            ) {
                Reuse::Skip => false,
                Reuse::Move => true,
                Reuse::VerifyDigest => matches_digest(&path, digest.as_deref()),
            };
            eligible.then_some((old, path, stamp, current))
        })
        .collect::<Vec<_>>();
    let _lease = index
        .write_lease()
        .map_err(|_| rusqlite::Error::InvalidQuery)?;
    let tx = c.transaction()?;
    if !tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM grepmesh_renames WHERE target=?1 AND source=?2)",
        params![dst.to_str(), source],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok((0, false));
    }
    let mut moved = 0;
    for (old, path, stamp, current) in moves {
        let Some(new) = path.to_str() else { continue };
        if !fs::symlink_metadata(&path).is_ok_and(|m| scan_journal::fingerprint(&m) == current)
            || row_evidence(src) != RowEvidence::Missing
        {
            continue;
        }
        let id=tx.query_row("SELECT d.fts_rowid FROM grepmesh_document_paths d JOIN grepmesh_file_versions v ON v.path=d.path
            WHERE d.path=?1 AND v.stamp=?2 AND NOT EXISTS(SELECT 1 FROM grepmesh_extraction_cache WHERE path=?3)
            AND NOT EXISTS(SELECT 1 FROM grepmesh_pending_ocr WHERE path IN (?1,?3))",params![old,stamp,new],|r|r.get::<_,i64>(0)).optional()?;
        let Some(id) = id else { continue };
        // Move the legacy mapping out of the cache trigger's way, then restore it.
        let legacy = tx.execute("DELETE FROM grepmesh_document_rows WHERE path=?1", [&old])?;
        tx.execute(
            "UPDATE grepmesh_extraction_cache SET path=?2 WHERE path=?1",
            params![old, new],
        )?;
        if legacy == 1 {
            tx.execute(
                "INSERT INTO grepmesh_document_rows(path,fts_rowid) VALUES(?1,?2)",
                params![new, id],
            )?;
        }
        tx.execute(
            "UPDATE grepmesh_path_bodies SET path=?2 WHERE path=?1",
            params![old, new],
        )?;
        tx.execute(
            "UPDATE grepmesh_documents SET path=?2 WHERE rowid=?3 AND path=?1",
            params![old, new, id],
        )?;
        tx.execute(
            "UPDATE grepmesh_file_versions SET path=?2,stamp=?3,
                body_stamp=CASE WHEN body_stamp=stamp THEN ?3 ELSE NULL END WHERE path=?1",
            params![old, new, current],
        )?;
        moved += 1;
    }
    if moved > 0 {
        tx.execute(
            "INSERT OR REPLACE INTO grepmesh_metadata(key,value) VALUES('document_rows_v1','1')",
            [],
        )?;
    }
    if let Some(last) = &next {
        tx.execute("INSERT OR REPLACE INTO grepmesh_rename_cursor SELECT target,?3 FROM grepmesh_renames WHERE target=?1 AND source=?2",params![dst.to_str(),source,last])?;
    }
    tx.commit()?;
    Ok((moved, next.is_some()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wide_rename_reuses_later_pages() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("old");
        let dst = dir.path().join("new");
        fs::create_dir(&src).unwrap();
        let index = PersistentIndex::open(dir.path().join("db")).unwrap();
        let mut c = index.connection().unwrap();
        for i in 0..132 {
            let path = src.join(format!("{i}.txt"));
            fs::write(&path, "old").unwrap();
            index.replace_document(&path, "old").unwrap();
            scan_journal::remember(
                &c,
                &path,
                &scan_journal::fingerprint(&fs::metadata(&path).unwrap()),
                true,
            )
            .unwrap();
        }
        fs::rename(&src, &dst).unwrap();
        event_queue::init(&c).unwrap();
        let changes = BTreeMap::from([
            (
                src.clone(),
                PendingIndexEvent {
                    renamed: true,
                    ..Default::default()
                },
            ),
            (
                dst.clone(),
                PendingIndexEvent {
                    source: Some(src.clone()),
                    renamed: true,
                    new_subtree: true,
                    count: 1,
                },
            ),
            (dir.path().join("ordinary"), PendingIndexEvent::default()),
        ]);
        event_queue::enqueue(&mut c, &changes, 1).unwrap();
        let roots = BTreeMap::from([("docs".into(), vec![dir.path().to_owned()])]);
        let turn = |c: &Connection| {
            let mut jobs = event_queue::select_page(event_queue::candidates(c, 2, 0).unwrap());
            apply(&index, &mut jobs, &roots, &[], &Default::default()).unwrap();
            jobs
        };
        assert_eq!(
            turn(&c).into_keys().collect::<Vec<_>>(),
            vec![dir.path().join("ordinary")]
        );
        assert_eq!(
            index
                .candidates("old")
                .unwrap()
                .iter()
                .filter(|p| p.starts_with(&dst))
                .count(),
            128
        );
        drop(c);
        let c = index.connection().unwrap();
        assert_eq!(turn(&c).len(), 3);
        assert_eq!(
            index
                .candidates("old")
                .unwrap()
                .iter()
                .filter(|p| p.starts_with(&dst))
                .count(),
            132
        );
    }

    #[test]
    fn late_rename_event_cannot_move_a_newer_file_with_restored_mtime() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("old.txt");
        let dst = dir.path().join("new.txt");
        let index = PersistentIndex::open(dir.path().join("db")).unwrap();
        let mut c = index.connection().unwrap();
        fs::write(&src, "old").unwrap();
        let m = fs::metadata(&src).unwrap();
        index.replace_document(&src, "old").unwrap();
        scan_journal::remember(&c, &src, &scan_journal::fingerprint(&m), true).unwrap();
        fs::rename(&src, &dst).unwrap();
        fs::write(&dst, "new").unwrap();
        fs::File::open(&dst)
            .unwrap()
            .set_modified(m.modified().unwrap())
            .unwrap();
        assert_eq!(relocate(&index, &mut c, &src, &dst, |_| true).unwrap(), 0);
    }

    #[test]
    fn confirmed_directory_removal_retires_nested_rows_only() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let index = PersistentIndex::open(root.join("index.db")).unwrap();
        let mut c = index.connection().unwrap();
        event_queue::init(&c).unwrap();
        let gone = root.join("gone");
        let keep = root.join("gone2/note");
        for path in [gone.join("sub/note"), keep.clone()] {
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, "directory_token").unwrap();
            index.replace_document(&path, "directory_token").unwrap();
        }
        assert!(!retire_page(&index, &mut c, &gone).unwrap());
        fs::remove_dir_all(&gone).unwrap();
        assert!(retire_page(&index, &mut c, &gone).unwrap());
        assert_eq!(index.candidates("directory_token").unwrap(), vec![keep]);
    }

    #[test]
    fn rename_does_not_make_unproven_body_coverage_current() {
        for body_stamp in [None, Some("stale")] {
            let dir = tempfile::tempdir().unwrap();
            let src = dir.path().join("old.txt");
            let dst = dir.path().join("new.txt");
            let index = PersistentIndex::open(dir.path().join("db")).unwrap();
            let mut c = index.connection().unwrap();
            fs::write(&src, "rename_token").unwrap();
            index.replace_document(&src, "rename_token").unwrap();
            scan_journal::remember(
                &c,
                &src,
                &scan_journal::fingerprint(&fs::metadata(&src).unwrap()),
                false,
            )
            .unwrap();
            c.execute(
                "UPDATE grepmesh_file_versions SET body_stamp=?2 WHERE path=?1",
                params![src.to_str(), body_stamp],
            )
            .unwrap();
            fs::rename(&src, &dst).unwrap();
            assert_eq!(relocate(&index, &mut c, &src, &dst, |_| true).unwrap(), 1);
            assert!(!scan_journal::unchanged(&c, &dst, &fs::metadata(&dst).unwrap()).unwrap());
        }
    }

    #[test]
    fn paired_rename_moves_text_without_extraction_and_keeps_changed_child_pending() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let index = PersistentIndex::open(root.join("index.db")).unwrap();
        let mut c = index.connection().unwrap();
        event_queue::init(&c).unwrap();
        let src = root.join("old");
        let dst = root.join("new");
        fs::create_dir(&src).unwrap();
        for name in ["first.txt", "second.txt", "third.txt"] {
            let path = src.join(name);
            fs::write(&path, "rename_token").unwrap();
            index.replace_document(&path, "rename_token").unwrap();
            scan_journal::remember(
                &c,
                &path,
                &scan_journal::fingerprint(&fs::metadata(&path).unwrap()),
                true,
            )
            .unwrap();
        }
        fs::rename(&src, &dst).unwrap();
        fs::write(dst.join("third.txt"), "edited").unwrap();
        c.execute_batch("CREATE TRIGGER reject_move BEFORE UPDATE OF path ON grepmesh_extraction_cache WHEN old.path LIKE '%second.txt' BEGIN SELECT RAISE(ABORT,'rollback'); END;").unwrap();
        assert!(relocate(&index, &mut c, &src, &dst, |_| true).is_err());
        assert!(index
            .candidates("rename_token")
            .unwrap()
            .iter()
            .all(|p| p.starts_with(&src)));
        c.execute_batch("DROP TRIGGER reject_move").unwrap();
        assert_eq!(relocate(&index, &mut c, &src, &dst, |_| true).unwrap(), 2);
        let old = dst.join("first.txt");
        let new = dst.join("renamed.txt");
        fs::rename(&old, &new).unwrap();
        assert_eq!(relocate(&index, &mut c, &old, &new, |_| true).unwrap(), 1);
        assert!(scan_journal::unchanged(&c, &new, &fs::metadata(&new).unwrap()).unwrap());
        assert!(index.candidates("rename_token").unwrap().contains(&new));
    }
}

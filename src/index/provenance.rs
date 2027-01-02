//! A paced, resumable upgrade for pre-body_stamp file versions.
//! Only reads a fixed window of version keys, never scans FTS or extraction bodies.
use super::*;
use std::io::Read;

const CURSOR: &str = "raw_body_provenance_v1";
const ROWS: usize = 32;
const MAX_FILE: u64 = 128 * 1024;
pub(super) const INTERVAL: Duration = Duration::from_secs(5);

pub(super) struct Scope {
    roots: Vec<PathBuf>,
    excludes: GlobSet,
    metadata_only: GlobSet,
    policy: Option<Arc<SourcePolicy>>,
}

impl Scope {
    pub(super) fn new(
        roots: Vec<PathBuf>,
        excludes: &[String],
        metadata_only: &[String],
        policy: Option<Arc<SourcePolicy>>,
    ) -> Result<Self, String> {
        Ok(Self {
            roots,
            excludes: compile_excludes(excludes)?,
            metadata_only: compile_excludes(metadata_only)?,
            policy,
        })
    }

    fn allows(&self, path: &Path) -> bool {
        can_use_raw_index_text(path)
            && self
                .policy
                .as_ref()
                .is_none_or(|policy| policy.allows_file(path))
            && allowed_by_roots(path, &self.roots, &self.excludes, &self.metadata_only)
    }
}

// Backfill does not walk the tree: apply the same exclusion admission to
// each ancestor a regular walk would have had to enter. A nested configured
// root must not bypass an excluded ancestor under another admitted root.
fn allowed_by_roots(
    path: &Path,
    roots: &[PathBuf],
    excludes: &GlobSet,
    metadata_only: &GlobSet,
) -> bool {
    roots.iter().any(|root| path.starts_with(root))
        && roots
            .iter()
            .filter(|root| path.starts_with(root))
            .all(|root| {
                path.ancestors()
                    .take_while(|ancestor| ancestor.starts_with(root))
                    .all(|ancestor| {
                        !excluded(ancestor, root, excludes)
                            && !excluded(ancestor, root, metadata_only)
                    })
            })
}

#[derive(Debug, PartialEq, Eq)]
enum Cursor {
    After(i64),
    Done,
}

fn next_cursor(rows: usize, last: i64) -> Cursor {
    if rows < ROWS {
        Cursor::Done
    } else {
        Cursor::After(last)
    }
}

fn accept_body(expected: &str, before: &str, after: &str, hash: &str, text: &str) -> bool {
    before == expected
        && after == expected
        && !text.contains('\0')
        && body_content_hash(text) == hash
}

type Version = (i64, String, String, Option<String>);
type Proof = (String, String, String);

pub(super) struct Backfill {
    scope: Scope,
    cursor: Option<Cursor>,
}

impl Backfill {
    pub(super) fn new(scope: Scope) -> Self {
        Self {
            scope,
            cursor: None,
        }
    }

    pub(super) fn tick(
        &mut self,
        c: &mut Connection,
        writer: &Mutex<()>,
        index_path: &Path,
        io: Option<&BackgroundIo>,
    ) -> Result<(), String> {
        self.step(c, writer, index_path, io)
            .map_err(|e| e.to_string())
    }

    fn step(
        &mut self,
        c: &mut Connection,
        writer: &Mutex<()>,
        index_path: &Path,
        io: Option<&BackgroundIo>,
    ) -> rusqlite::Result<()> {
        if self.cursor.is_none() {
            let saved = c
                .query_row(
                    "SELECT value FROM grepmesh_metadata WHERE key=?1",
                    [CURSOR],
                    |r| r.get::<_, String>(0),
                )
                .optional()?;
            self.cursor = Some(match saved.as_deref() {
                Some("done") => Cursor::Done,
                saved => Cursor::After(saved.and_then(|s| s.parse().ok()).unwrap_or(i64::MIN)),
            });
        }
        let Some(Cursor::After(after)) = self.cursor else {
            return Ok(());
        };
        let rows: Vec<Version> = {
            let mut query = c.prepare_cached(
                "SELECT rowid,path,stamp,body_stamp FROM grepmesh_file_versions
                 WHERE rowid>?1 ORDER BY rowid LIMIT ?2",
            )?;
            let rows = query.query_map(params![after, ROWS], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })?;
            rows.collect::<Result<_, _>>()?
        };
        let next = next_cursor(rows.len(), rows.last().map_or(after, |row| row.0));
        let mut proofs = Vec::new();
        for (_, name, stamp, body_stamp) in rows {
            let path = Path::new(&name);
            if body_stamp.as_deref() == Some(&stamp) || !self.scope.allows(path) {
                continue;
            }
            if let Some(io) = io {
                io.metadata();
            }
            if is_index_storage_path(path, index_path) {
                continue;
            }
            let cached: Option<(u64, String)> = c
                .prepare_cached(
                    "SELECT size,content_hash FROM grepmesh_extraction_cache
                 WHERE path=?1 AND size BETWEEN 1 AND ?2 AND content_hash IS NOT NULL",
                )?
                .query_row(params![name, MAX_FILE], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()?;
            if let Some((size, hash)) = cached {
                if let Some(body) = verify_source(path, size, &stamp, &hash, io) {
                    proofs.push((name, stamp, body));
                }
            }
        }
        // Never hold the write gate while opening or hashing source files.
        let Ok(_lease) = writer.try_lock() else {
            return Ok(());
        };
        persist(c, &proofs, &next)?;
        self.cursor = Some(next);
        Ok(())
    }
}

fn verify_source(
    path: &Path,
    size: u64,
    stamp: &str,
    hash: &str,
    io: Option<&BackgroundIo>,
) -> Option<String> {
    let source = crate::ranked::open_regular_source(path).ok()?;
    let metadata = source.metadata().ok()?;
    let before = scan_journal::fingerprint(&metadata);
    if before != stamp || metadata.len() != size {
        return None;
    }
    if let Some(io) = io {
        io.charge_file(size + 1);
    }
    let mut body = String::new();
    let mut reader = source.take(size + 1);
    reader.read_to_string(&mut body).ok()?;
    let after = scan_journal::fingerprint(&reader.get_ref().metadata().ok()?);
    (body.len() as u64 == size && accept_body(stamp, &before, &after, hash, &body)).then_some(body)
}

fn persist(c: &mut Connection, proofs: &[Proof], cursor: &Cursor) -> rusqlite::Result<()> {
    let tx = c.transaction()?;
    {
        let mut remember = tx.prepare_cached(
            "UPDATE grepmesh_file_versions AS v SET body_stamp=?2
             WHERE path=?1 AND stamp=?2 AND body_stamp IS NOT ?2
               AND EXISTS(SELECT 1 FROM grepmesh_documents
                  WHERE rowid=COALESCE(
                    (SELECT fts_rowid FROM grepmesh_document_rows WHERE path=v.path),
                    (SELECT b.fts_rowid FROM grepmesh_path_bodies p
                     JOIN grepmesh_body_refs b ON b.content_hash=p.content_hash WHERE p.path=v.path)
                  ) AND body=?3)",
        )?;
        for (path, stamp, text) in proofs {
            remember.execute(params![path, stamp, text])?;
        }
    }
    let saved = match cursor {
        Cursor::After(rowid) => rowid.to_string(),
        Cursor::Done => "done".to_owned(),
    };
    tx.execute(
        "INSERT INTO grepmesh_metadata(key,value) VALUES(?1,?2)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![CURSOR, saved],
    )?;
    tx.commit()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backfill_advances_only_from_a_full_keyset_window() {
        for (rows, last, expected) in [
            (0, 0, Cursor::Done),
            (ROWS - 1, 41, Cursor::Done),
            (ROWS, 124, Cursor::After(124)),
        ] {
            assert_eq!(next_cursor(rows, last), expected);
        }
    }

    #[test]
    fn matching_size_and_stamp_do_not_certify_an_old_body() {
        let hash = body_content_hash("fresh");
        for (before, after, body, expected) in [
            ("v1", "v1", "fresh", true),
            ("v1", "v1", "stale", false),
            ("v1", "v2", "fresh", false),
            ("v2", "v1", "fresh", false),
        ] {
            assert_eq!(accept_body("v1", before, after, &hash, body), expected);
        }
    }

    #[test]
    fn backfill_certifies_current_raw_text_without_rewriting_fts() {
        let db = tempfile::tempdir().unwrap();
        let db_path = db.path().join("index.sqlite");
        let index = PersistentIndex::open(db_path.clone()).unwrap();
        let mut c = index.connection().unwrap();
        let root = db.path().canonicalize().unwrap();
        for (name, body, old_index_body) in [
            ("current.txt", "fresh", "fresh"),
            ("stale.txt", "fresh", "stale"),
            ("excluded.txt", "fresh", "fresh"),
        ] {
            let path = root.join(name);
            fs::write(&path, body).unwrap();
            let metadata = fs::symlink_metadata(&path).unwrap();
            let stamp = scan_journal::fingerprint(&metadata);
            let name = path.to_str().unwrap();
            let hash = body_content_hash(body);
            write_shared_body(&c, name, old_index_body).unwrap();
            // The cache alone says the stale body is current; the FTS row must agree too.
            upsert_shared_fingerprint(
                &c,
                name,
                metadata.len(),
                metadata_mtime_ns(&metadata),
                &hash,
            )
            .unwrap();
            scan_journal::remember(&c, &path, &stamp, false).unwrap();
        }
        c.execute_batch(
            "CREATE TRIGGER no_fts_body_update BEFORE UPDATE ON grepmesh_documents_content
                         BEGIN SELECT RAISE(FAIL,'backfill must not rewrite FTS content'); END;",
        )
        .unwrap();
        let scope = Scope::new(vec![root.clone()], &[], &["**/excluded.txt".into()], None).unwrap();
        let mut backfill = Backfill::new(scope);
        backfill
            .tick(&mut c, &index.writer, &db_path, None)
            .unwrap();
        for (name, expected) in [
            ("current.txt", true),
            ("stale.txt", false),
            ("excluded.txt", false),
        ] {
            let path = root.join(name);
            let metadata = fs::symlink_metadata(&path).unwrap();
            assert_eq!(
                scan_journal::unchanged(&c, &path, &metadata).unwrap(),
                expected,
                "{name}"
            );
        }
        assert_eq!(backfill.cursor, Some(Cursor::Done));
    }
    #[test]
    fn ancestor_admission_uses_configured_root_boundaries() {
        let root = PathBuf::from("/docs");
        let roots = vec![root.clone(), root.join("blocked/sub")];
        let excludes = compile_excludes(&["blocked".into(), "**/skip".into()]).unwrap();
        let metadata_only = compile_excludes(&["metadata".into()]).unwrap();
        for (path, expected) in [
            ("/outside/note.txt", false),
            ("/docs/blocked/sub/note.txt", false),
            ("/docs/metadata/sub/note.txt", false),
            ("/docs/other/skip/sub/note.txt", false),
            ("/docs/blocked-sibling/note.txt", true),
            ("/docs/allowed/note.txt", true),
        ] {
            assert_eq!(
                allowed_by_roots(Path::new(path), &roots, &excludes, &metadata_only),
                expected,
                "{path}"
            );
        }
    }

    #[test]
    fn backfill_never_reads_files_below_excluded_or_metadata_only_directories() {
        let db = tempfile::tempdir().unwrap();
        let db_path = db.path().join("index.sqlite");
        let index = PersistentIndex::open(db_path.clone()).unwrap();
        let mut c = index.connection().unwrap();
        let root = db.path().canonicalize().unwrap().join("docs");
        let names = [
            "blocked/sub/note.txt",
            "metadata/sub/note.txt",
            "allowed/sub/note.txt",
        ];
        for name in names {
            let path = root.join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, "fixture text").unwrap();
            let metadata = fs::symlink_metadata(&path).unwrap();
            let stamp = scan_journal::fingerprint(&metadata);
            let hash = body_content_hash("fixture text");
            write_shared_body(&c, path.to_str().unwrap(), "fixture text").unwrap();
            upsert_shared_fingerprint(
                &c,
                path.to_str().unwrap(),
                metadata.len(),
                metadata_mtime_ns(&metadata),
                &hash,
            )
            .unwrap();
            scan_journal::remember(&c, &path, &stamp, false).unwrap();
        }
        // On Linux, observe source opens directly, without relying on atime
        // or file permissions (the hosted test user may be privileged).
        #[cfg(target_os = "linux")]
        let watched = {
            use std::os::fd::{FromRawFd, OwnedFd};
            use std::os::unix::ffi::OsStrExt;
            let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
            assert!(fd >= 0);
            let owned = unsafe { OwnedFd::from_raw_fd(fd) };
            for name in &names[..2] {
                let path = root.join(name);
                let path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
                assert!(
                    unsafe {
                        libc::inotify_add_watch(fd, path.as_ptr(), libc::IN_OPEN | libc::IN_ACCESS)
                    } >= 0
                );
            }
            fs::File::from(owned)
        };
        let scope = Scope::new(
            vec![root.clone()],
            &["blocked".into()],
            &["metadata".into()],
            None,
        )
        .unwrap();
        let mut backfill = Backfill::new(scope);
        backfill
            .tick(&mut c, &index.writer, &db_path, None)
            .unwrap();
        #[cfg(target_os = "linux")]
        {
            let mut buffer = [0_u8; 1024];
            let mut watched = watched;
            assert!(
                matches!(watched.read(&mut buffer), Err(error) if error.kind() == ErrorKind::WouldBlock),
                "backfill opened an excluded or metadata-only source"
            );
        }
        for (name, expected) in names.into_iter().zip([false, false, true]) {
            let path = root.join(name);
            let metadata = fs::symlink_metadata(&path).unwrap();
            assert_eq!(
                scan_journal::unchanged(&c, &path, &metadata).unwrap(),
                expected,
                "{name}"
            );
        }
    }
}

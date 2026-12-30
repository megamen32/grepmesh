//! SQLite effects for a version already confirmed by the archive reader.
use super::*;
use anyhow::{Context, Result};
use std::io::Read;

// Limits both recovery after a route change and the per-query rg exclusion
// snapshot. If the ledger is full we leave further candidates in the live FTS.
const MAX_RETIRED: usize = 4096;

#[derive(Clone, Debug)]
pub(crate) struct Candidate {
    pub(crate) path: String,
    pub(crate) hash: String,
    stamp: String,
    size: u64,
    mtime_ns: String,
}

impl Candidate {
    pub(crate) fn size(&self) -> u64 {
        self.size
    }
    pub(crate) fn modified(&self) -> Option<SystemTime> {
        UNIX_EPOCH.checked_add(Duration::from_nanos(self.mtime_ns.parse().ok()?))
    }

    pub(crate) fn matches_bytes(&self) -> bool {
        let read = || -> Result<bool> {
            let path = Path::new(&self.path);
            let before = fs::symlink_metadata(path)?;
            if fs::canonicalize(path)? != path
                || self.size > crate::live_or_cloud::MAX_BODY
                || !matching_version(&before, &self.stamp)
            {
                return Ok(false);
            }
            let file = fs::File::open(path)?;
            if !matching_version(&file.metadata()?, &self.stamp) {
                return Ok(false);
            }
            let mut raw = Vec::new();
            file.take(self.size + 1).read_to_end(&mut raw)?;
            Ok(raw.len() as u64 == self.size && format!("{:x}", Sha256::digest(&raw)) == self.hash)
        };
        read().unwrap_or(false)
    }
}

fn matching_version(metadata: &fs::Metadata, stamp: &str) -> bool {
    metadata.is_file() && scan_journal::fingerprint(metadata) == stamp
}

pub(super) fn schema(c: &Connection) -> rusqlite::Result<()> {
    c.execute_batch(
        "CREATE TABLE IF NOT EXISTS grepmesh_archived_versions(
           path TEXT PRIMARY KEY, stamp TEXT NOT NULL, scope TEXT NOT NULL);
         CREATE TRIGGER IF NOT EXISTS grepmesh_archive_restore_insert AFTER INSERT ON grepmesh_extraction_cache
           BEGIN DELETE FROM grepmesh_archived_versions WHERE path=NEW.path; END;
         CREATE TRIGGER IF NOT EXISTS grepmesh_archive_restore_update AFTER UPDATE ON grepmesh_extraction_cache
           BEGIN DELETE FROM grepmesh_archived_versions WHERE path=NEW.path; END;",
    )
}

pub(super) fn any_archived(c: &Connection) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM grepmesh_archived_versions)",
        [],
        |r| r.get(0),
    )
}

pub(super) fn has_stamp(c: &Connection, path: &Path, stamp: &str) -> bool {
    c.prepare_cached("SELECT stamp FROM grepmesh_archived_versions WHERE path=?1")
        .and_then(|mut s| {
            s.query_row([path.to_str().unwrap_or_default()], |r| {
                r.get::<_, String>(0)
            })
        })
        .is_ok_and(|saved| saved == stamp)
}

pub(super) fn still_archived(c: &Connection, path: &Path, meta: &fs::Metadata) -> bool {
    meta.is_file() && has_stamp(c, path, &scan_journal::fingerprint(meta))
}

pub(super) fn retirement_current(c: &Connection, candidate: &Candidate) -> Result<bool, String> {
    let current = fs::symlink_metadata(&candidate.path)
        .is_ok_and(|meta| matching_version(&meta, &candidate.stamp));
    if !current {
        return Ok(false);
    }
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM grepmesh_extraction_cache x
           JOIN grepmesh_file_versions v USING(path) WHERE x.path=?1
           AND x.content_hash=?2 AND v.stamp=?3
           AND NOT EXISTS(SELECT 1 FROM grepmesh_pending_ocr WHERE path=x.path))
         AND (SELECT count(*) FROM grepmesh_archived_versions) < ?4",
        params![candidate.path, candidate.hash, candidate.stamp, MAX_RETIRED],
        |r| r.get(0),
    )
    .map_err(|error| error.to_string())
}

pub(super) fn remember(
    c: &Connection,
    path: &str,
    retirement: Option<(&Candidate, &str)>,
) -> rusqlite::Result<()> {
    if let Some((candidate, scope)) = retirement {
        c.execute(
            "INSERT INTO grepmesh_archived_versions VALUES (?1,?2,?3)
             ON CONFLICT(path) DO UPDATE SET stamp=excluded.stamp, scope=excluded.scope",
            params![path, candidate.stamp, scope],
        )?;
    } else {
        c.execute(
            "DELETE FROM grepmesh_archived_versions WHERE path=?1",
            [path],
        )?;
    }
    Ok(())
}

impl IndexManager {
    pub(crate) fn handover_candidates(&self, after: &str, limit: usize) -> Result<Vec<Candidate>> {
        let Some(index) = &self.persistent else {
            return Ok(Vec::new());
        };
        let c = index
            .read_connection(Instant::now() + Duration::from_secs(2))
            .map_err(anyhow::Error::msg)?;
        let full = c.query_row(
            "SELECT count(*) >= ?1 FROM grepmesh_archived_versions",
            [MAX_RETIRED],
            |row| row.get::<_, bool>(0),
        )?;
        if full {
            return Ok(Vec::new());
        }
        // Keyset page on the primary key. Do not fetch bodies or scan the
        // entire corpus to find a page satisfying the age/path policy.
        let mut stmt = c.prepare(
            "SELECT x.path,x.content_hash,v.stamp,x.size,x.mtime_ns
             FROM (SELECT * FROM grepmesh_extraction_cache WHERE path>?1 ORDER BY path LIMIT ?2) x
             LEFT JOIN grepmesh_file_versions v USING(path) ORDER BY x.path",
        )?;
        let rows = stmt.query_map(params![after, limit], |r| {
            Ok(Candidate {
                path: r.get(0)?,
                hash: r.get::<_, Option<String>>(1)?.unwrap_or_default(),
                stamp: r.get::<_, Option<String>>(2)?.unwrap_or_default(),
                size: r.get(3)?,
                mtime_ns: r.get(4)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn retire_to_archive(&self, candidate: &Candidate, scope: &str) -> Result<()> {
        let index = self.persistent.as_ref().context("missing live index")?;
        let mut c = index.connection().map_err(anyhow::Error::msg)?;
        index
            .remove_document_with_empty_on(
                &mut c,
                Path::new(&candidate.path),
                None,
                Some((candidate, scope)),
            )
            .map_err(anyhow::Error::msg)
    }

    pub(crate) fn reset_handover(&self, scope: Option<&str>) -> Result<()> {
        let Some(index) = &self.persistent else {
            return Ok(());
        };
        let mut c = index.connection().map_err(anyhow::Error::msg)?;
        let _writer = index.write_lease().map_err(anyhow::Error::msg)?;
        let tx = c.transaction()?;
        if tx.execute(
            "DELETE FROM grepmesh_archived_versions WHERE ?1 IS NULL OR scope<>?1",
            [scope],
        )? != 0
        {
            // The live rg lane can read these immediately. The ordinary
            // recovery scan repopulates FTS without relying on any new edit.
            event_queue::request_recovery(&tx)?;
        }
        let any = any_archived(&tx)?;
        tx.commit()?;
        index.archived_versions.store(any, Ordering::Relaxed);
        Ok(())
    }

    pub(crate) fn archived_paths(
        &self,
        roots: &[PathBuf],
        deadline: Instant,
    ) -> Result<BTreeSet<PathBuf>> {
        let Some(index) = &self.persistent else {
            return Ok(BTreeSet::new());
        };
        let c = index
            .read_connection(deadline)
            .map_err(anyhow::Error::msg)?;
        let mut stmt = c.prepare("SELECT path,stamp FROM grepmesh_archived_versions")?;
        let mut rows = stmt.query([])?;
        let mut paths = BTreeSet::new();
        while let Some(row) = rows.next()? {
            if Instant::now() >= deadline {
                anyhow::bail!("archive exclusion lookup deadline");
            }
            let path = PathBuf::from(row.get::<_, String>(0)?);
            let stamp: String = row.get(1)?;
            if roots.iter().any(|root| path.starts_with(root))
                && fs::symlink_metadata(&path).is_ok_and(|m| matching_version(&m, &stamp))
            {
                paths.insert(path);
            }
        }
        Ok(paths)
    }

    #[cfg(test)]
    pub(crate) fn apply_test_event(&self, root: &Path, path: &Path) {
        let paths = BTreeSet::from([path.to_owned()]);
        let done = reconcile_event_paths(
            &paths,
            &Default::default(),
            &BTreeMap::from([("local".into(), vec![root.to_owned()])]),
            &[],
            &Default::default(),
            &mut Default::default(),
            &self.snapshot,
            crate::live_or_cloud::MAX_BODY,
            None,
            None,
            self.persistent.as_ref().unwrap(),
            None,
            None,
        );
        assert_eq!(done, paths);
    }
}

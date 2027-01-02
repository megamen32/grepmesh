use super::*;

type Change = (PathBuf, bool, bool);

type Pending = Arc<Mutex<BTreeMap<PathBuf, PendingIndexEvent>>>;

pub(super) struct Intake {
    paths: mpsc::SyncSender<PathBuf>,
    pending: Pending,
    recovery: Option<mpsc::SyncSender<()>>,
}

fn accumulated(event: &PendingIndexEvent, subtree: bool, renamed: bool) -> PendingIndexEvent {
    PendingIndexEvent {
        source: event.source.clone(),
        count: event.count.saturating_add(1),
        new_subtree: event.new_subtree || subtree,
        renamed: event.renamed || renamed,
    }
}

impl Intake {
    fn channel() -> (Self, mpsc::Receiver<PathBuf>) {
        let (paths, rx) = mpsc::sync_channel(4096);
        (
            Self {
                paths,
                pending: Pending::default(),
                recovery: None,
            },
            rx,
        )
    }

    #[cfg(test)]
    fn send(&self, change: Change) -> Result<(), mpsc::SendError<PathBuf>> {
        self.send_from(change, None)
    }

    pub(super) fn recover(&self) {
        if let Some(tx) = &self.recovery {
            let _ = tx.try_send(());
        }
    }

    pub(super) fn send_from(
        &self,
        (path, subtree, renamed): Change,
        source: Option<PathBuf>,
    ) -> Result<(), mpsc::SendError<PathBuf>> {
        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            let event = pending.entry(path.clone()).or_default();
            *event = accumulated(event, subtree, renamed);
            if source.is_some() {
                event.source = source;
            }
            if event.count > 1 {
                return Ok(());
            }
        }
        // Return overflow to the fallback batch instead of stalling the inotify reader.
        self.paths
            .try_send(path)
            .map_err(|e| match e {
                mpsc::TrySendError::Disconnected(p) | mpsc::TrySendError::Full(p) => {
                    mpsc::SendError(p)
                }
            })
            .inspect_err(|err| {
                self.recover();
                self.pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&err.0);
            })
    }
}

fn intake_batch(
    first: PathBuf,
    rx: &mpsc::Receiver<PathBuf>,
    pending: &Pending,
) -> BTreeMap<PathBuf, PendingIndexEvent> {
    // One fixed deadline per group: continuous traffic must not postpone the commit.
    let deadline = Instant::now() + Duration::from_millis(200);
    let mut paths = vec![first];
    while paths.len() < 256 {
        let Some(left) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        let Ok(path) = rx.recv_timeout(left) else {
            break;
        };
        paths.push(path);
    }
    let mut pending = pending.lock().unwrap_or_else(|e| e.into_inner());
    paths
        .into_iter()
        .chain(rx.try_iter())
        .take(4096)
        .map(|path| {
            let event = pending
                .remove(&path)
                .expect("one notification per pending path");
            (path, event)
        })
        .collect()
}

// A single directory burst must not occupy every early writer page.
fn intake_order(
    batch: BTreeMap<PathBuf, PendingIndexEvent>,
) -> impl ExactSizeIterator<Item = (PathBuf, PendingIndexEvent)> {
    let interleave = batch.len() > 256;
    let mut positions = BTreeMap::new();
    let mut entries = batch
        .into_iter()
        .map(|(path, event)| {
            let rank = if interleave {
                let n = positions
                    .entry(path.parent().unwrap_or(&path).to_owned())
                    .or_insert(0usize);
                *n += 1;
                *n
            } else {
                0
            };
            (rank, path, event)
        })
        .collect::<Vec<_>>();
    if interleave {
        entries.sort_by_key(|(rank, _, _)| *rank);
    }
    entries.into_iter().map(|(_, path, event)| (path, event))
}

pub(super) fn intake(
    index: PersistentIndex,
    queue: Arc<Mutex<Option<Connection>>>,
    wake: mpsc::SyncSender<()>,
) -> Intake {
    let (mut tx, rx) = Intake::channel();
    let (signal, recover) = mpsc::sync_channel(1);
    tx.recovery = Some(signal);
    let recovery_index = index.clone();
    thread::spawn(move || {
        while recover.recv().is_ok() {
            while let Err(error) = retry_sqlite_write(|| recovery_index.request_watch_recovery()) {
                tracing::error!(%error,"retaining failed watch recovery request");
                thread::sleep(Duration::from_secs(1));
            }
        }
    });
    let waiting = tx.pending.clone();
    thread::spawn(move || {
        while let Ok(first) = rx.recv() {
            let mut pending = intake_order(intake_batch(first, &rx, &waiting));
            // Yield between full pages so document commits can take the writer.
            loop {
                let mut batch = pending.by_ref().take(256).collect::<BTreeMap<_, _>>();
                if batch.is_empty() {
                    break;
                }
                loop {
                    let result = {
                        let mut slot = queue.lock().unwrap_or_else(|e| e.into_inner());
                        persist(&index, &mut slot, &mut batch, unix_time_ms())
                    };
                    match result {
                        Ok(()) => break,
                        Err(error) => {
                            tracing::error!(%error, "watcher commit failed; retaining batch");
                            let _ = index.request_watch_recovery();
                            thread::sleep(Duration::from_secs(1));
                        }
                    }
                }
                let _ = wake.try_send(());
                if pending.len() != 0 {
                    thread::sleep(Duration::from_millis(5));
                }
            }
        }
    });
    tx
}

pub(super) struct Job {
    tier: (i64, bool),
    pub created: u64,
    pub version: i64,
    pub event: PendingIndexEvent,
}

pub(super) fn stage(
    index: &PersistentIndex,
    queue: &Mutex<Option<Connection>>,
    events: &mut BTreeMap<PathBuf, PendingIndexEvent>,
    now: u64,
) -> Result<ReadSnapshot, String> {
    {
        let mut slot = queue.lock().unwrap_or_else(|e| e.into_inner());
        persist(index, &mut slot, events, now)?;
    }
    index.read_connection(Instant::now() + Duration::from_secs(10))
}

pub(super) fn persist(
    index: &PersistentIndex,
    slot: &mut Option<Connection>,
    events: &mut BTreeMap<PathBuf, PendingIndexEvent>,
    now: u64,
) -> Result<(), String> {
    if slot.is_some() && events.is_empty() {
        return Ok(());
    }
    let _writer = index.write_lease()?;
    let c = match slot {
        Some(c) => c,
        None => {
            let c = index.connection()?;
            init(&c).map_err(|e| e.to_string())?;
            slot.insert(c)
        }
    };
    if !events.is_empty() {
        enqueue(c, events, now).map_err(|e| e.to_string())?;
        events.clear();
    }
    Ok(())
}

fn priority(path: &Path, subtree: bool) -> i64 {
    if path
        .components()
        .any(|c| matches!(c.as_os_str().to_str(), Some("worktrees" | ".worktrees")))
    {
        2
    } else {
        i64::from(subtree)
    }
}

pub(super) fn init(c: &Connection) -> rusqlite::Result<()> {
    c.execute_batch("CREATE TABLE IF NOT EXISTS grepmesh_events(
        version INTEGER PRIMARY KEY AUTOINCREMENT, path TEXT UNIQUE NOT NULL,
        count INTEGER NOT NULL, subtree INTEGER NOT NULL, renamed INTEGER NOT NULL,
        priority INTEGER NOT NULL, created INTEGER NOT NULL, attempts INTEGER NOT NULL, due INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS grepmesh_events_due ON grepmesh_events(due);
        CREATE TABLE IF NOT EXISTS grepmesh_renames(target TEXT PRIMARY KEY,source TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS grepmesh_rename_cursor(target TEXT PRIMARY KEY,after TEXT NOT NULL);
        CREATE TRIGGER IF NOT EXISTS grepmesh_rename_reset AFTER INSERT ON grepmesh_renames BEGIN DELETE FROM grepmesh_rename_cursor WHERE target=NEW.target; END;
        CREATE TRIGGER IF NOT EXISTS grepmesh_rename_clear AFTER DELETE ON grepmesh_renames BEGIN DELETE FROM grepmesh_rename_cursor WHERE target=OLD.target; END;
        CREATE INDEX IF NOT EXISTS grepmesh_rename_source ON grepmesh_renames(source);
        CREATE TRIGGER IF NOT EXISTS grepmesh_rename_done AFTER DELETE ON grepmesh_events WHEN OLD.renamed=1 BEGIN DELETE FROM grepmesh_renames WHERE target=OLD.path; END;
        CREATE INDEX IF NOT EXISTS grepmesh_events_created ON grepmesh_events(created);
        CREATE INDEX IF NOT EXISTS grepmesh_events_age ON grepmesh_events(priority,CASE WHEN attempts>0 THEN due ELSE created END);
        CREATE INDEX IF NOT EXISTS grepmesh_events_stable ON grepmesh_events(priority,due);
        CREATE INDEX IF NOT EXISTS grepmesh_events_elapsed ON grepmesh_events(due-created,due) WHERE attempts=0 AND priority=0 AND due>created;
        CREATE INDEX IF NOT EXISTS grepmesh_events_fresh ON grepmesh_events(priority,
          (path GLOB '*.db' OR path GLOB '*.sqlite' OR path GLOB '*.sqlite3' OR path GLOB '*-wal' OR path GLOB '*-shm'),created DESC);")
}

pub(super) fn recover_children(
    c: &mut Connection,
    children: &[(PathBuf, bool)],
    now: u64,
) -> rusqlite::Result<()> {
    let tx = c.transaction()?;
    {
        let mut stmt = tx.prepare_cached("INSERT INTO grepmesh_events(path,count,subtree,renamed,priority,created,attempts,due)
            VALUES(?1,1,?2,0,?3,?4,0,?4) ON CONFLICT(path) DO UPDATE SET version=excluded.version,subtree=1 WHERE excluded.subtree=1 AND grepmesh_events.subtree=0")?;
        for (path, dir) in children {
            let Some(name) = path.to_str() else {
                request_recovery(&tx)?;
                continue;
            };
            stmt.execute(params![name, dir, priority(path, true), now])?;
        }
    }
    tx.commit()
}

pub(super) fn request_recovery(c: &Connection) -> rusqlite::Result<()> {
    c.execute("INSERT INTO grepmesh_metadata(key,value) VALUES('watch_recovery',1) ON CONFLICT(key) DO UPDATE SET value=CAST(value AS INTEGER)+1",[])?;
    Ok(())
}

pub(super) fn enqueue(
    c: &mut Connection,
    events: &BTreeMap<PathBuf, PendingIndexEvent>,
    now: u64,
) -> rusqlite::Result<()> {
    let tx = c.transaction()?;
    {
        let mut stmt=tx.prepare("INSERT INTO grepmesh_events(path,count,subtree,renamed,priority,created,attempts,due)
            VALUES(?1,?2,?3,?4,?5,?6,0,?6) ON CONFLICT(path) DO UPDATE SET
            version=excluded.version,count=count+excluded.count,subtree=max(subtree,excluded.subtree),
            renamed=max(renamed,excluded.renamed),priority=min(priority,excluded.priority),attempts=0,due=excluded.due")?;
        for (path, event) in events {
            let Some(name) = path.to_str() else {
                request_recovery(&tx)?;
                continue;
            };
            stmt.execute(params![
                name,
                event.count,
                event.new_subtree,
                event.renamed,
                priority(path, event.new_subtree),
                now
            ])?;
            if let Some(source) = event.source.as_deref().and_then(Path::to_str) {
                tx.execute(
                    "INSERT OR REPLACE INTO grepmesh_renames VALUES(?1,?2)",
                    params![name, source],
                )?;
            }
        }
    }
    tx.commit()
}

pub(super) fn backlog(c: &Connection) -> rusqlite::Result<(usize, Option<u64>)> {
    c.query_row(
        "SELECT (SELECT count(*) FROM grepmesh_events),min(created) FROM grepmesh_events",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
}

pub(super) fn oldest(c: &Connection) -> rusqlite::Result<Option<u64>> {
    c.query_row("SELECT min(created) FROM grepmesh_events", [], |row| {
        row.get(0)
    })
}

// Keep the last successful pair together when the periodic read fails.
pub(super) fn publish_backlog(snapshot: &mut IndexSnapshot, sample: Option<(usize, Option<u64>)>) {
    if let Some((count, oldest)) = sample {
        snapshot.pending_events = count;
        snapshot.oldest_pending_event_ms = oldest;
    }
}

pub(super) fn has_backlog(page: &BTreeMap<PathBuf, Job>) -> bool {
    page.len() == 16
}

pub(super) type Candidates = Vec<(PathBuf, Job, bool)>;

/// All reads needed for one durable drain page.
pub(super) struct DrainPage {
    pub candidates: Candidates,
    pub sweep: BTreeMap<i64, PathBuf>,
    pub next_sweep_cursor: i64,
}

pub(super) fn read_drain_page(
    c: &Connection,
    cutoff: u64,
    debounce_ms: u64,
    continuing: bool,
    sweep_cursor: i64,
) -> rusqlite::Result<DrainPage> {
    let candidates = candidates(c, cutoff, debounce_ms)?;
    let (sweep, next_sweep_cursor) = if continuing {
        transient_candidates(c, cutoff, sweep_cursor)?
    } else {
        (BTreeMap::new(), sweep_cursor)
    };
    Ok(DrainPage {
        candidates,
        sweep,
        next_sweep_cursor,
    })
}

pub(super) fn candidates(
    c: &Connection,
    now: u64,
    debounce_ms: u64,
) -> rusqlite::Result<Candidates> {
    let mut stmt = c.prepare(
        // Seek by due time within each tier, even when most jobs are deferred.
        "WITH tiers(p) AS (VALUES(0),(1),(2),(3)), oldest AS MATERIALIZED (
            SELECT e.* FROM tiers CROSS JOIN grepmesh_events AS e WHERE e.version IN (
              SELECT version FROM grepmesh_events INDEXED BY grepmesh_events_stable WHERE priority=p AND due<=?1
              ORDER BY due,version LIMIT 8)),
         aged AS MATERIALIZED (SELECT version FROM oldest
            ORDER BY max(0,priority-(?1-CASE WHEN attempts>0 THEN due ELSE created END)/60000),
              CASE WHEN attempts>0 THEN due ELSE created END,version LIMIT 4),
         stable AS MATERIALIZED (SELECT version FROM oldest
             WHERE due<=?1 AND version NOT IN aged ORDER BY priority,due,version LIMIT 4),
         elapsed AS MATERIALIZED (SELECT version FROM grepmesh_events INDEXED BY grepmesh_events_elapsed
             WHERE due<=?1 AND attempts=0 AND priority=0 AND due>created AND due-created=?2
             ORDER BY due DESC,version DESC LIMIT 2),
         recent AS MATERIALIZED (SELECT version,due FROM grepmesh_events INDEXED BY grepmesh_events_fresh
             ORDER BY priority,(path GLOB '*.db' OR path GLOB '*.sqlite' OR path GLOB '*.sqlite3' OR path GLOB '*-wal' OR path GLOB '*-shm'),created DESC,version LIMIT 524),
         fresh AS (SELECT version FROM recent WHERE due<=?1 UNION ALL SELECT version FROM
             (SELECT version FROM grepmesh_events INDEXED BY grepmesh_events_due WHERE due<=?1 ORDER BY due DESC LIMIT 524))
         SELECT path,version,count,subtree,renamed,version IN aged OR version IN stable OR version IN elapsed AS reserved,created,priority,(path GLOB '*.db' OR path GLOB '*.sqlite' OR path GLOB '*.sqlite3'
             OR path GLOB '*-wal' OR path GLOB '*-shm') AS churn
         FROM grepmesh_events WHERE version IN (SELECT * FROM aged UNION ALL SELECT * FROM stable UNION ALL SELECT * FROM elapsed UNION ALL SELECT * FROM fresh)
         ORDER BY reserved DESC,priority,churn,created DESC,version LIMIT 524",
    )?;
    let rows = stmt.query_map(params![now, debounce_ms], |r| {
        Ok((
            PathBuf::from(r.get::<_, String>(0)?),
            Job {
                created: r.get(6)?,
                tier: (r.get(7)?, r.get(8)?),
                version: r.get(1)?,
                event: PendingIndexEvent {
                    source: None,
                    count: r.get(2)?,
                    new_subtree: r.get(3)?,
                    renamed: r.get(4)?,
                },
            },
            r.get(5)?,
        ))
    })?;
    rows.collect()
}

fn fresh_order(mut rows: Candidates) -> Candidates {
    let fresh = rows.partition_point(|(_, _, reserved)| *reserved);
    let rest = &mut rows[fresh..];
    let Some((_, rest)) = rest.split_first_mut() else {
        return rows;
    };
    let mut counts = BTreeMap::new();
    for (path, _, _) in rest.iter() {
        *counts
            .entry(path.parent().unwrap_or(path).to_owned())
            .or_insert(0usize) += 1;
    }
    // Keep the first fresh slot in SQL order; share the rest with quieter directories.
    rest.sort_by_cached_key(|(path, job, _)| (job.tier, counts[path.parent().unwrap_or(path)]));
    rows
}

pub(super) fn select_page(rows: Candidates) -> BTreeMap<PathBuf, Job> {
    let mut ready = Vec::new();
    let mut fallback = Vec::new();
    for row in rows {
        if row.2 || row.0.is_file() {
            ready.push(row);
            if ready.len() == 48 {
                break;
            }
        } else {
            fallback.push(row);
        }
    }
    fresh_order(ready)
        .into_iter()
        .chain(fallback)
        .take(16)
        .map(|(path, job, _)| (path, job))
        .collect()
}

#[cfg(test)]
fn due(c: &Connection, now: u64) -> rusqlite::Result<BTreeMap<PathBuf, Job>> {
    candidates(c, now, 15_000).map(select_page)
}

pub(super) enum Outcome {
    Done,
    Deferred(u64),
    Retry,
}

pub(super) fn transient_candidates(
    c: &Connection,
    cutoff: u64,
    after: i64,
) -> rusqlite::Result<(BTreeMap<i64, PathBuf>, i64)> {
    // Advance past inaccessible parents even if no event can be acknowledged.
    let mut stmt = c.prepare(
        "WITH eligible AS NOT MATERIALIZED (
            SELECT version,path,due FROM grepmesh_events
            WHERE due<=?1 AND attempts=0 AND subtree=0),
         page AS (SELECT version,path FROM eligible WHERE version>?2 ORDER BY version LIMIT 128),
         newest AS (SELECT version,path FROM eligible ORDER BY due DESC,version DESC LIMIT 128)
         SELECT version,path,1 FROM page UNION ALL SELECT version,path,0 FROM newest",
    )?;
    let mut rows = stmt.query(params![cutoff, after])?;
    let mut page = BTreeMap::new();
    let mut next = 0;
    while let Some(row) = rows.next()? {
        let version = row.get::<_, i64>(0)?;
        if row.get::<_, bool>(2)? {
            next = next.max(version);
        }
        let path = PathBuf::from(row.get::<_, String>(1)?);
        page.insert(version, path);
    }
    Ok((page, next))
}

#[derive(Clone)]
pub(super) struct Missing {
    version: i64,
    covering_parent: Option<PathBuf>,
}

// Probe outside SQLite; the writer must still verify the covering event.
pub(super) fn missing_versions(page: BTreeMap<i64, PathBuf>, aliases: &[PathBuf]) -> Vec<Missing> {
    page.into_iter()
        .filter_map(|(version, path)| {
            if aliases.iter().any(|root| path.starts_with(root)) {
                return None;
            }
            if fs::symlink_metadata(&path).err()?.kind() != ErrorKind::NotFound {
                return None;
            }
            let parent = path.parent()?;
            let covering_parent = if parent.is_dir() {
                None
            } else if row_evidence(parent) == RowEvidence::Missing {
                Some(parent.to_owned())
            } else {
                return None;
            };
            Some(Missing {
                version,
                covering_parent,
            })
        })
        .collect()
}

#[cfg(test)]
fn transient_missing(
    c: &Connection,
    cutoff: u64,
    aliases: &[PathBuf],
    after: i64,
) -> rusqlite::Result<(Vec<Missing>, i64)> {
    transient_candidates(c, cutoff, after)
        .map(|(page, next)| (missing_versions(page, aliases), next))
}

// The same state check is used for the transient sweep and the confirmed
// missing-ancestor retry. It never reads file bodies or scans indexed paths.
pub(super) const UNINDEXED_EVENT: &str =
    "AND NOT EXISTS(SELECT 1 FROM grepmesh_extraction_cache WHERE path=grepmesh_events.path)
    AND NOT EXISTS(SELECT 1 FROM grepmesh_document_rows WHERE path=grepmesh_events.path)
    AND NOT EXISTS(SELECT 1 FROM grepmesh_path_bodies WHERE path=grepmesh_events.path)
    AND NOT EXISTS(SELECT 1 FROM grepmesh_file_versions WHERE path=grepmesh_events.path)
    AND NOT EXISTS(SELECT 1 FROM grepmesh_pending_ocr WHERE path=grepmesh_events.path)
    AND NOT EXISTS(SELECT 1 FROM grepmesh_ocr_holds WHERE path=grepmesh_events.path)
    AND NOT EXISTS(SELECT 1 FROM grepmesh_ocr_results WHERE path=grepmesh_events.path)
    AND NOT EXISTS(SELECT 1 FROM grepmesh_ocr_attempts WHERE path=grepmesh_events.path)
    AND NOT EXISTS(SELECT 1 FROM grepmesh_ocr_empty_results WHERE path=grepmesh_events.path)";

#[cfg(unix)]
fn missing_ancestor_root(root: &Path, path: &Path) -> Option<(u64, u64)> {
    use std::{
        ffi::{CString, OsStr},
        os::{
            fd::{AsRawFd, FromRawFd, OwnedFd},
            unix::{ffi::OsStrExt, fs::MetadataExt},
        },
        path::Component,
    };

    fn open_dir_at(directory: &fs::File, name: &OsStr) -> std::io::Result<fs::File> {
        let name = CString::new(name.as_bytes()).map_err(|_| ErrorKind::InvalidInput)?;
        // SAFETY: valid directory fd and NUL-terminated component string.
        let fd = unsafe {
            libc::openat(
                directory.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: a nonnegative fd from openat is newly owned.
        Ok(fs::File::from(unsafe { OwnedFd::from_raw_fd(fd) }))
    }

    fn open_root(root: &Path) -> Option<fs::File> {
        if !root.is_absolute() {
            return None;
        }
        let mut directory = fs::File::open("/").ok()?;
        for component in root.components() {
            match component {
                Component::RootDir => {}
                Component::Normal(name) => directory = open_dir_at(&directory, name).ok()?,
                _ => return None,
            }
        }
        Some(directory)
    }

    let relative = path.strip_prefix(root).ok()?;
    // A missing leaf with an existing parent is the existing reconciliation
    // path. Only inspect an intermediate component here.
    let parent = relative.parent()?;
    let mut directory = open_root(root)?;
    let metadata = directory.metadata().ok()?;
    let identity = (metadata.dev(), metadata.ino());
    for component in parent.components() {
        let Component::Normal(name) = component else {
            return None;
        };
        match open_dir_at(&directory, name) {
            Ok(next) if next.metadata().ok()?.dev() == identity.0 => directory = next,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                let current = open_root(root)?.metadata().ok()?;
                return ((current.dev(), current.ino()) == identity).then_some(identity);
            }
            _ => return None,
        }
    }
    None
}

/// Plain subtrees additionally need proof that no child work, indexed state,
/// or relocation/reconciliation evidence remains. Every query is a point or
/// path-prefix lookup and executes under the same writer transaction as the
/// versioned event acknowledgement.
#[cfg(unix)]
pub(super) fn subtree_has_evidence(
    c: &Connection,
    root: &Path,
    path: &Path,
) -> rusqlite::Result<bool> {
    let name = path
        .to_str()
        .ok_or_else(|| rusqlite::Error::InvalidPath(path.to_owned()))?;
    let root_name = root
        .to_str()
        .ok_or_else(|| rusqlite::Error::InvalidPath(root.to_owned()))?;
    if name.ends_with('/') {
        return Ok(true);
    }
    // Binary range for descendants only: '/x/...' but never '/x-sibling/...'.
    // No pattern operators, so names containing '%' or '_' are literal.
    let prefix = format!("{name}/");
    let end = format!("{name}0");
    let exact = |table: &str, column: &str, value: &str| -> rusqlite::Result<bool> {
        c.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE {column}=?1)"),
            [value],
            |row| row.get(0),
        )
    };
    let descendant = |table: &str, column: &str| -> rusqlite::Result<bool> {
        c.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE {column}>=?1 AND {column}<?2)"),
            params![prefix, end],
            |row| row.get(0),
        )
    };
    // Exact indexed state is checked again by UNINDEXED_EVENT at deletion.
    for table in [
        "grepmesh_extraction_cache",
        "grepmesh_document_rows",
        "grepmesh_path_bodies",
        "grepmesh_file_versions",
        "grepmesh_pending_ocr",
        "grepmesh_ocr_holds",
        "grepmesh_ocr_results",
        "grepmesh_ocr_attempts",
        "grepmesh_ocr_empty_results",
        "grepmesh_events",
    ] {
        if descendant(table, "path")? {
            return Ok(true);
        }
    }
    let relocation_columns = [
        ("grepmesh_renames", "source"),
        ("grepmesh_renames", "target"),
        ("grepmesh_rename_cursor", "target"),
    ];
    for (table, column) in relocation_columns {
        if exact(table, column, name)? || descendant(table, column)? {
            return Ok(true);
        }
    }
    for table in ["grepmesh_scan_queue", "grepmesh_scan_skipped"] {
        if c.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE root=?1 AND path=?2)"),
            params![root_name, name],
            |row| row.get::<_, bool>(0),
        )? || c.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE root=?1 AND path>=?2 AND path<?3)"),
            params![root_name, prefix, end],
            |row| row.get::<_, bool>(0),
        )? {
            return Ok(true);
        }
    }
    // An enclosing move can cover this subtree even when there is no
    // relocation row below it. Preserve it, and any enclosing scan gap.
    for parent in path.ancestors().skip(1).take_while(|p| p.starts_with(root)) {
        let parent_name = parent
            .to_str()
            .ok_or_else(|| rusqlite::Error::InvalidPath(parent.to_owned()))?;
        for (table, column) in relocation_columns {
            if exact(table, column, parent_name)? {
                return Ok(true);
            }
        }
        if c.query_row(
            "SELECT EXISTS(SELECT 1 FROM grepmesh_scan_skipped WHERE root=?1 AND path=?2)",
            params![root_name, parent_name],
            |row| row.get::<_, bool>(0),
        )? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Retire a failed non-rename event only when its intermediate ancestor is
/// proven absent under the recorded root and no indexed/OCR state exists.
/// Plain subtrees also require all descendant and reconciliation state absent.
/// This never removes any document or child event.
#[cfg(unix)]
pub(super) fn retire_unindexed_missing_ancestor(
    index: &PersistentIndex,
    c: &mut Connection,
    root: &Path,
    path: &Path,
    version: i64,
    subtree: bool,
) -> Result<bool, String> {
    let Some(identity) = missing_ancestor_root(root, path) else {
        return Ok(false);
    };
    let _lease = index.write_lease()?;
    let tx = c.transaction().map_err(|error| error.to_string())?;
    let recorded: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM grepmesh_scan_mounts WHERE root=?1 AND device=?2)",
            params![root.to_str(), identity.0.to_string()],
            |row| row.get(0),
        )
        .unwrap_or(false);
    if !recorded || missing_ancestor_root(root, path) != Some(identity) {
        return Ok(false);
    }
    if subtree
        && (subtree_has_evidence(&tx, root, path).map_err(|error| error.to_string())?
            || missing_ancestor_root(root, path) != Some(identity))
    {
        return Ok(false);
    }
    let removed = tx
        .execute(
            &format!(
                "DELETE FROM grepmesh_events WHERE version=?1 AND path=?2
                 AND attempts>0 AND subtree=?3 AND renamed=0 {UNINDEXED_EVENT}"
            ),
            params![version, path.to_str(), subtree],
        )
        .map_err(|error| error.to_string())?;
    tx.commit().map_err(|error| error.to_string())?;
    Ok(removed != 0)
}

#[cfg(not(unix))]
pub(super) fn retire_unindexed_missing_ancestor(
    _index: &PersistentIndex,
    _c: &mut Connection,
    _root: &Path,
    _path: &Path,
    _version: i64,
    _subtree: bool,
) -> Result<bool, String> {
    Ok(false)
}

pub(super) fn complete(
    index: &PersistentIndex,
    queue: &Mutex<Option<Connection>>,
    outcomes: &[(PathBuf, i64, Outcome)],
    missing: &[Missing],
    now: u64,
) -> Result<(), String> {
    let commit = |finished: &[(PathBuf, i64, Outcome)], sweep: &[Missing]| {
        retry_sqlite_write(|| {
            let mut slot = queue.lock().unwrap_or_else(|e| e.into_inner());
            let c = slot.as_mut().ok_or("event writer unavailable")?;
            let _lease = index.write_lease()?;
            ack_batch(c, finished, sweep, now).map_err(|e| e.to_string())
        })
    };
    commit(outcomes, &[])?;
    // Cold OCR and cache probes yield the writer and intake handle between pages.
    for page in missing.chunks(32) {
        let eligible = page
            .iter()
            .filter(|item| !outcomes.iter().any(|(_, id, _)| *id == item.version))
            .cloned()
            .collect::<Vec<_>>();
        if !eligible.is_empty() {
            commit(&[], &eligible)?;
        }
    }
    Ok(())
}

pub(super) fn ack_batch(
    c: &mut Connection,
    outcomes: &[(PathBuf, i64, Outcome)],
    missing: &[Missing],
    now: u64,
) -> rusqlite::Result<()> {
    let tx = c.transaction()?;
    for (path, version, outcome) in outcomes {
        match outcome {
            Outcome::Deferred(due) => {
                tx.execute(
                    "UPDATE grepmesh_events SET due=?1 WHERE version=?2",
                    params![due, version],
                )?;
            }
            Outcome::Done => finish(&tx, path, *version, true, now)?,
            Outcome::Retry => finish(&tx, path, *version, false, now)?,
        }
    }
    if !missing.is_empty() {
        // Check the version and all stored state under the same writer as the acknowledgement.
        let mut clear = tx.prepare(&format!(
            "DELETE FROM grepmesh_events WHERE version=?1 AND attempts=0
            AND (?2 IS NULL OR EXISTS(SELECT 1 FROM grepmesh_events AS parent WHERE parent.path=?2
                AND parent.subtree=1 AND parent.version>?1 AND parent.attempts=0)) {UNINDEXED_EVENT}"
        ))?;
        for item in missing
            .iter()
            .filter(|item| !outcomes.iter().any(|(_, id, _)| *id == item.version))
        {
            let parent = item
                .covering_parent
                .as_deref()
                .map(|p| {
                    p.to_str()
                        .ok_or_else(|| rusqlite::Error::InvalidPath(p.to_owned()))
                })
                .transpose()?;
            clear.execute(params![item.version, parent])?;
        }
    }
    tx.commit()
}

pub(super) fn finish(
    c: &Connection,
    path: &Path,
    version: i64,
    success: bool,
    now: u64,
) -> rusqlite::Result<()> {
    let name = path
        .to_str()
        .ok_or_else(|| rusqlite::Error::InvalidPath(path.to_owned()))?;
    if success {
        c.execute(
            "DELETE FROM grepmesh_events WHERE path=?1 AND version=?2",
            params![name, version],
        )?;
    } else {
        c.execute("UPDATE grepmesh_events SET due=?3+(1000 << min(attempts,8)), attempts=attempts+1, priority=max(priority,1) WHERE path=?1 AND version=?2",params![name,version,now])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn overflow_persists_recovery_even_without_another_event() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("db")).unwrap();
        let (wake, _) = mpsc::sync_channel(1);
        let queue = Arc::new(Mutex::new(None));
        let tx = intake(index.clone(), queue.clone(), wake);
        let lease = index.write_lease().unwrap();
        for i in 0..10000 {
            let _ = tx.send((PathBuf::from(i.to_string()), false, false));
        }
        drop(lease);
        drop(tx);
        let deadline = Instant::now() + Duration::from_secs(10);
        while Arc::strong_count(&queue) > 1 || index.watch_recovery().unwrap().is_none() {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(20));
        }
    }
    #[test]
    fn slow_sweep_does_not_roll_back_completed_foreground_work() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("db")).unwrap();
        let mut c = index.connection().unwrap();
        init(&c).unwrap();
        enqueue(
            &mut c,
            &BTreeMap::from([
                (PathBuf::from("a"), PendingIndexEvent::default()),
                (PathBuf::from("b"), PendingIndexEvent::default()),
            ]),
            1,
        )
        .unwrap();
        c.execute_batch("CREATE TRIGGER stop_sweep BEFORE DELETE ON grepmesh_events WHEN OLD.path='b' BEGIN SELECT RAISE(ABORT,'sweep failed'); END;").unwrap();
        let queue = Mutex::new(Some(c));
        assert!(complete(
            &index,
            &queue,
            &[(PathBuf::from("a"), 1, Outcome::Done)],
            &[Missing {
                version: 2,
                covering_parent: None
            }],
            2
        )
        .is_err());
        assert_eq!(
            backlog(queue.lock().unwrap().as_ref().unwrap()).unwrap().0,
            1
        );
    }
    #[cfg(unix)]
    #[test]
    fn missing_ancestor_retirement_cannot_acknowledge_replacement_version() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let index = PersistentIndex::open(root.join("index.sqlite")).unwrap();
        let mut c = index.connection().unwrap();
        init(&c).unwrap();
        scan_journal::begin(&mut c, "root", 1).unwrap();
        assert!(scan_journal::same_mount(
            &c,
            &root,
            device_id(&fs::symlink_metadata(&root).unwrap()),
        )
        .unwrap());
        for subtree in [false, true] {
            let path = root.join(format!("gone/deep/file-{subtree}.txt"));
            let events = BTreeMap::from([(
                path.clone(),
                PendingIndexEvent {
                    new_subtree: subtree,
                    ..Default::default()
                },
            )]);
            enqueue(&mut c, &events, 2).unwrap();
            let old = due(&c, 2).unwrap()[&path].version;
            finish(&c, &path, old, false, 2).unwrap();
            enqueue(&mut c, &events, 3).unwrap();
            let new = due(&c, 3).unwrap()[&path].version;
            assert_ne!(old, new);
            assert!(
                !retire_unindexed_missing_ancestor(&index, &mut c, &root, &path, old, subtree)
                    .unwrap()
            );
            assert!(
                !retire_unindexed_missing_ancestor(&index, &mut c, &root, &path, new, subtree)
                    .unwrap()
            );
            assert_eq!(due(&c, 3).unwrap()[&path].version, new);
            finish(&c, &path, new, false, 3).unwrap();
            assert!(
                retire_unindexed_missing_ancestor(&index, &mut c, &root, &path, new, subtree)
                    .unwrap()
            );
            assert_eq!(backlog(&c).unwrap().0, 0);
        }
    }

    #[test]
    fn distinct_burst_returns_overflow_for_durable_fallback() {
        let (tx, rx) = Intake::channel();
        let (sent, done) = mpsc::channel();
        let producer = thread::spawn(move || {
            for i in 0..4096 {
                tx.send((PathBuf::from(i.to_string()), false, false))
                    .unwrap();
            }
            sent.send(tx.send((PathBuf::from("overflow"), true, true)).is_err())
                .unwrap();
        });
        let result = done.recv_timeout(Duration::from_secs(2));
        drop(rx);
        producer.join().unwrap();
        assert_eq!(result, Ok(true));
    }
    #[test]
    fn drain_pages_do_not_recount_the_backlog() -> rusqlite::Result<()> {
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let c = Connection::open_in_memory()?;
        init(&c)?;
        c.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<48)
              INSERT INTO grepmesh_events SELECT i, 'synthetic-queue-event-'||i,1,0,0,0,i,0,i FROM n",
        )?;
        // SQL preparation calls the authorizer, including the COUNT function.
        let count_queries = Arc::new(AtomicUsize::new(0));
        let observed = count_queries.clone();
        c.authorizer(Some(move |ctx: AuthContext<'_>| {
            if matches!(
                ctx.action,
                AuthAction::Function {
                    function_name: "count"
                }
            ) {
                observed.fetch_add(1, Ordering::Relaxed);
            }
            Authorization::Allow
        }));
        let mut cursor = 0;
        for round in 0..3 {
            let page = read_drain_page(&c, 50_000, 15_000, round > 0, cursor)?;
            cursor = page.next_sweep_cursor;
            let jobs = select_page(page.candidates);
            assert_eq!(jobs.len(), 16);
            for (path, job) in jobs {
                finish(&c, &path, job.version, true, 50_000)?;
            }
        }
        assert!(read_drain_page(&c, 50_000, 15_000, true, cursor)?
            .candidates
            .is_empty());
        assert_eq!(
            count_queries.load(Ordering::Relaxed),
            0,
            "draining must not run the queue telemetry aggregate"
        );
        c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
        assert_eq!(backlog(&c)?, (0, None));
        Ok(())
    }

    #[test]
    fn periodic_backlog_metrics_keep_the_last_successful_pair() -> rusqlite::Result<()> {
        let mut c = Connection::open_in_memory()?;
        init(&c)?;
        let mut snapshot = IndexSnapshot::default();
        // Unavailable at startup: do not invent another sample.
        publish_backlog(&mut snapshot, None);
        assert_eq!(
            (snapshot.pending_events, snapshot.oldest_pending_event_ms),
            (0, None)
        );
        enqueue(
            &mut c,
            &BTreeMap::from([(PathBuf::from("old"), PendingIndexEvent::default())]),
            13,
        )?;
        publish_backlog(&mut snapshot, backlog(&c).ok());
        assert_eq!(
            (snapshot.pending_events, snapshot.oldest_pending_event_ms),
            (1, Some(13))
        );
        publish_backlog(&mut snapshot, None);
        assert_eq!(
            (snapshot.pending_events, snapshot.oldest_pending_event_ms),
            (1, Some(13))
        );
        c.execute("DELETE FROM grepmesh_events", [])?;
        publish_backlog(&mut snapshot, backlog(&c).ok());
        assert_eq!(
            (snapshot.pending_events, snapshot.oldest_pending_event_ms),
            (0, None)
        );
        Ok(())
    }

    #[test]
    fn ready_page_cost_is_bounded_on_large_backlogs() -> rusqlite::Result<()> {
        let c = Connection::open_in_memory()?;
        init(&c)?;
        c.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<30000)
            INSERT INTO grepmesh_events SELECT i, 'file'||i,1,0,0,i%3,i,0,i FROM n",
        )?;
        let steps = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = steps.clone();
        c.progress_handler(
            1000,
            Some(move || counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed) > 250),
        );
        let page = candidates(&c, 50000, 15000)?;
        assert_eq!(page.len(), 524);
        assert!(page.iter().any(|(_, j, _)| j.version == 30000));
        c.progress_handler(0, None::<fn() -> bool>);
        c.execute(
            "UPDATE grepmesh_events SET due=60000 WHERE version<>15000",
            [],
        )?;
        steps.store(0, std::sync::atomic::Ordering::Relaxed);
        c.progress_handler(
            1000,
            Some(move || steps.fetch_add(1, std::sync::atomic::Ordering::Relaxed) > 250),
        );
        let page = candidates(&c, 50000, 15000)?;
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].1.version, 15000);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn invalid_name_does_not_poison_adjacent_notifications() {
        use std::os::unix::ffi::OsStrExt;
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("queue.db")).unwrap();
        let mut batch = BTreeMap::from([
            (
                PathBuf::from(std::ffi::OsStr::from_bytes(b"bad\xff")),
                PendingIndexEvent::default(),
            ),
            (PathBuf::from("note"), PendingIndexEvent::default()),
        ]);
        let mut slot = None;
        persist(&index, &mut slot, &mut batch, 1).unwrap();
        assert_eq!(backlog(slot.as_ref().unwrap()).unwrap().0, 1);
        assert!(index.watch_recovery().unwrap().is_some());
    }
    #[test]
    fn isolated_notification_reaches_first_commit_during_directory_burst() {
        let (tx, rx) = Intake::channel();
        for i in 0..1500 {
            tx.send((PathBuf::from(format!("busy/{i}")), false, false))
                .unwrap();
        }
        let quiet = PathBuf::from("quiet/note");
        tx.send((quiet.clone(), false, false)).unwrap();
        let batch = intake_batch(rx.recv().unwrap(), &rx, &tx.pending);
        let mut pending = intake_order(batch);
        let first = pending.by_ref().take(256).collect::<BTreeMap<_, _>>();
        assert!(first.contains_key(&quiet));
        assert_eq!(first.len() + pending.count(), 1501);
    }
    #[test]
    fn stale_missing_backlog_leaves_half_a_page_for_live_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Connection::open_in_memory().unwrap();
        init(&c).unwrap();
        let batch = |prefix: &str| {
            (0..16)
                .map(|i| {
                    (
                        dir.path().join(format!("{prefix}{i}")),
                        PendingIndexEvent::default(),
                    )
                })
                .collect::<BTreeMap<_, _>>()
        };
        enqueue(&mut c, &batch("gone"), 1).unwrap();
        let live = batch("live");
        for path in live.keys() {
            fs::write(path, "body").unwrap();
        }
        enqueue(&mut c, &live, 100000).unwrap();
        let jobs = due(&c, 100001).unwrap();
        assert_eq!(
            jobs.keys().filter(|path| live.contains_key(*path)).count(),
            8
        );
        assert_eq!(jobs.len(), 16);
    }
    #[test]
    fn only_a_newer_queued_missing_subtree_covers_an_unindexed_child() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.db")).unwrap();
        let mut c = index.connection().unwrap();
        init(&c).unwrap();
        let parent = dir.path().join("temporary");
        let child = parent.join("child");
        let saved = parent.join("saved");
        let later = parent.join("later");
        let put = |c: &mut Connection, path: &Path, new_subtree| {
            enqueue(
                c,
                &BTreeMap::from([(
                    path.to_owned(),
                    PendingIndexEvent {
                        new_subtree,
                        ..Default::default()
                    },
                )]),
                1,
            )
            .unwrap()
        };
        put(&mut c, &child, false);
        put(&mut c, &saved, false);
        index.replace_document(&saved, "retained").unwrap();
        put(&mut c, &parent, true);
        put(&mut c, &later, false);
        let missing = transient_missing(&c, 2, &[], 0).unwrap().0;
        ack_batch(&mut c, &[], &missing, 3).unwrap();
        let left = due(&c, 4).unwrap();
        assert!(!left.contains_key(&child));
        assert!(
            left.contains_key(&parent) && left.contains_key(&saved) && left.contains_key(&later)
        );
    }
    #[test]
    fn sweep_checks_recreated_paths_after_releasing_the_read_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.db")).unwrap();
        let mut writer = index.connection().unwrap();
        init(&writer).unwrap();
        let path = dir.path().join("recreated.txt");
        let changes = BTreeMap::from([(path.clone(), PendingIndexEvent::default())]);
        enqueue(&mut writer, &changes, 1).unwrap();
        let page = {
            let reader = index
                .read_connection(Instant::now() + Duration::from_secs(5))
                .unwrap();
            transient_candidates(&reader, 2, 0).unwrap().0
        };
        fs::write(&path, "returned").unwrap();
        let missing = missing_versions(page, &[]);
        ack_batch(&mut writer, &[], &missing, 3).unwrap();
        assert!(due(&writer, 4).unwrap().contains_key(&path));
    }
    // Fast unit (<1s, max 5s): two active directories must not take all fresh slots.
    #[test]
    fn isolated_edit_survives_newer_existing_file_bursts() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Connection::open_in_memory().unwrap();
        init(&c).unwrap();
        let batch = |folder: &str, count: usize| {
            let parent = dir.path().join(folder);
            fs::create_dir(&parent).unwrap();
            (0..count)
                .map(|i| {
                    let path = parent.join(format!("{i}.rs"));
                    fs::write(&path, "body").unwrap();
                    (path, PendingIndexEvent::default())
                })
                .collect()
        };
        enqueue(&mut c, &batch("old", 16), 1).unwrap();
        enqueue(&mut c, &batch("quiet", 1), 2).unwrap();
        enqueue(&mut c, &batch("busy", 12), 3).unwrap();
        enqueue(&mut c, &batch("new", 12), 4).unwrap();
        enqueue(
            &mut c,
            &BTreeMap::from([(dir.path().join("vanished"), PendingIndexEvent::default())]),
            5,
        )
        .unwrap();
        let page = due(&c, 5).unwrap();
        assert!(page.contains_key(&dir.path().join("quiet/0.rs")));
        assert!(page.contains_key(&dir.path().join("old/0.rs")));
        assert!(page.contains_key(&dir.path().join("new/0.rs")));
        assert_eq!(page.len(), 16);
        assert_eq!(backlog(&c).unwrap().0, 42);
    }
    use super::*;
    #[test]
    fn sweep_reaches_middle_even_when_both_ends_are_offline() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.db")).unwrap();
        let mut c = index.connection().unwrap();
        init(&c).unwrap();
        let changes = (0..640)
            .map(|i| {
                let name = if i == 320 {
                    "320.txt".into()
                } else {
                    format!("{i:03}/offline.txt")
                };
                (dir.path().join(name), PendingIndexEvent::default())
            })
            .collect();
        enqueue(&mut c, &changes, 1).unwrap();
        let mut cursor = 0;
        for _ in 0..4 {
            let (missing, next) = transient_missing(&c, 2, &[], cursor).unwrap();
            cursor = next;
            ack_batch(&mut c, &[], &missing, 4).unwrap();
        }
        assert_eq!(backlog(&c).unwrap().0, 639);
    }

    #[test]
    fn elapsed_debounce_survives_newer_file_bursts() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Connection::open_in_memory().unwrap();
        init(&c).unwrap();
        let burst = |prefix| {
            (0..32)
                .map(|i| {
                    let path = dir.path().join(format!("{prefix}{i}.txt"));
                    fs::write(&path, "body").unwrap();
                    (path, PendingIndexEvent::default())
                })
                .collect()
        };
        enqueue(&mut c, &burst("old"), 1).unwrap();
        let note = dir.path().join("note.txt");
        fs::write(&note, "needle").unwrap();
        enqueue(
            &mut c,
            &BTreeMap::from([(note.clone(), PendingIndexEvent::default())]),
            2,
        )
        .unwrap();
        let job = due(&c, 2).unwrap().remove(&note).unwrap();
        ack_batch(
            &mut c,
            &[(note.clone(), job.version, Outcome::Deferred(15002))],
            &[],
            3,
        )
        .unwrap();
        enqueue(&mut c, &burst("new"), 15001).unwrap();
        assert!(!due(&c, 15001).unwrap().contains_key(&note));
        assert!(due(&c, 15002).unwrap().contains_key(&note));
    }

    #[test]
    fn document_between_two_temporary_bursts_survives_sweep() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.db")).unwrap();
        let mut c = index.connection().unwrap();
        init(&c).unwrap();
        let note = dir.path().join("note.txt");
        fs::write(&note, "needle").unwrap();
        let burst = |prefix| {
            (0..256)
                .map(|i| {
                    (
                        dir.path().join(format!("{prefix}{i}.json")),
                        PendingIndexEvent::default(),
                    )
                })
                .collect()
        };
        enqueue(&mut c, &burst("old"), 1).unwrap();
        enqueue(
            &mut c,
            &BTreeMap::from([(note.clone(), PendingIndexEvent::default())]),
            2,
        )
        .unwrap();
        enqueue(&mut c, &burst("new"), 3).unwrap();
        assert!(due(&c, 4).unwrap().contains_key(&note));
        let missing = transient_missing(&c, 4, &[], 0).unwrap().0;
        ack_batch(&mut c, &[], &missing, 4).unwrap();
        assert_eq!(backlog(&c).unwrap().0, 257);
        assert!(due(&c, 4).unwrap().contains_key(&note));
    }
    #[test]
    fn full_page_continues_without_waiting_for_a_new_notification() {
        let mut c = Connection::open_in_memory().unwrap();
        init(&c).unwrap();
        let changes = (0..32)
            .map(|i| {
                (
                    PathBuf::from(format!("{i}.txt")),
                    PendingIndexEvent::default(),
                )
            })
            .collect();
        enqueue(&mut c, &changes, 1).unwrap();
        let page = due(&c, 3000).unwrap();
        assert!(has_backlog(&page));
        assert!(!has_backlog(&BTreeMap::new()));
    }

    #[test]
    fn retries_age_from_eligibility_without_starving_worktrees() {
        let mut c = Connection::open_in_memory().unwrap();
        init(&c).unwrap();
        c.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<16)
            INSERT INTO grepmesh_events SELECT i,'offline/'||i,1,0,0,1,1,18,190000 FROM n;
            INSERT INTO grepmesh_events VALUES(17,'worktrees/note',1,0,0,2,10000,0,10000);
            WITH RECURSIVE n(i) AS (VALUES(18) UNION ALL SELECT i+1 FROM n WHERE i<199)
            INSERT INTO grepmesh_events SELECT i,'fresh/'||i,1,0,0,0,195000,0,195000 FROM n;",
        )
        .unwrap();
        assert!(due(&c, 200000)
            .unwrap()
            .contains_key(Path::new("worktrees/note")));
        assert!(due(&c, 320000)
            .unwrap()
            .contains_key(Path::new("offline/1")));
        assert_eq!(backlog(&c).unwrap().0, 199);
    }

    #[test]
    fn hot_delay_survives_reopen_without_spending_retry_budget() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut c = Connection::open(file.path()).unwrap();
        init(&c).unwrap();
        let path = PathBuf::from("hot.txt");
        enqueue(
            &mut c,
            &BTreeMap::from([(path.clone(), PendingIndexEvent::default())]),
            100,
        )
        .unwrap();
        let job = due(&c, 100).unwrap().remove(&path).unwrap();
        ack_batch(
            &mut c,
            &[(
                path.clone(),
                job.version,
                Outcome::Deferred(job.created + 8000),
            )],
            &[],
            200,
        )
        .unwrap();
        drop(c);
        let c = Connection::open(file.path()).unwrap();
        assert!(due(&c, 8099).unwrap().is_empty());
        assert_eq!(due(&c, 8100).unwrap()[&path].version, job.version);
        assert_eq!(
            c.query_row(
                "SELECT attempts, priority FROM grepmesh_events",
                [],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))
            )
            .unwrap(),
            (0, 0)
        );
    }

    #[test]
    fn existing_document_survives_transient_file_bursts() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Connection::open_in_memory().unwrap();
        init(&c).unwrap();
        let note = dir.path().join("note.txt");
        fs::write(&note, "needle").unwrap();
        for i in 0..129 {
            let path = if i == 65 {
                note.clone()
            } else {
                dir.path().join(format!("{i}.tmp"))
            };
            enqueue(
                &mut c,
                &BTreeMap::from([(path, PendingIndexEvent::default())]),
                i,
            )
            .unwrap();
        }
        let page = due(&c, 130).unwrap();
        assert!(page.contains_key(&note));
        assert!(page.contains_key(&dir.path().join("0.tmp")));
        assert_eq!(page.len(), 16);
        assert_eq!(backlog(&c).unwrap().0, 129);
    }

    #[test]
    fn document_between_two_database_bursts_gets_a_fresh_slot() {
        let mut c = Connection::open_in_memory().unwrap();
        init(&c).unwrap();
        let burst = |prefix| {
            (0..256)
                .map(|i| {
                    (
                        PathBuf::from(format!("{prefix}{i}.db-wal")),
                        PendingIndexEvent::default(),
                    )
                })
                .collect()
        };
        enqueue(&mut c, &burst("old"), 1).unwrap();
        let path = PathBuf::from("note.txt");
        enqueue(
            &mut c,
            &BTreeMap::from([(path.clone(), PendingIndexEvent::default())]),
            2,
        )
        .unwrap();
        enqueue(&mut c, &burst("new"), 3).unwrap();
        let jobs = due(&c, 4).unwrap();
        assert!(jobs.contains_key(&path));
        assert_eq!(jobs.len(), 16);
    }

    #[test]
    fn rewritten_hot_files_do_not_starve_a_stable_change() {
        let mut c = Connection::open_in_memory().unwrap();
        init(&c).unwrap();
        let hot = (0..256)
            .map(|i| {
                (
                    PathBuf::from(format!("hot{i}")),
                    PendingIndexEvent::default(),
                )
            })
            .collect();
        enqueue(&mut c, &hot, 1).unwrap();
        let stable = PathBuf::from("stable.txt");
        enqueue(
            &mut c,
            &BTreeMap::from([(stable.clone(), PendingIndexEvent::default())]),
            2,
        )
        .unwrap();
        enqueue(&mut c, &hot, 3).unwrap();
        let jobs = due(&c, 4).unwrap();
        assert!(jobs.contains_key(&stable));
        assert!(jobs.len() <= 16);
    }

    #[test]
    fn transient_sweep_preserves_offline_indexed_ocr_and_superseded_paths() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.db")).unwrap();
        let mut c = index.connection().unwrap();
        init(&c).unwrap();
        let path = |name: &str| dir.path().join(name);
        let changes = [
            "gone",
            "renamed",
            "subtree",
            "indexed",
            "pending",
            "offline/note",
            "newer",
            "present",
        ]
        .into_iter()
        .map(|name| {
            (
                path(name),
                PendingIndexEvent {
                    renamed: name != "gone",
                    source: None,
                    new_subtree: name == "subtree",
                    count: 1,
                },
            )
        })
        .collect();
        fs::write(path("present"), "keep").unwrap();
        enqueue(&mut c, &changes, 1).unwrap();
        assert!(transient_missing(&c, 2, &[dir.path().to_owned()], 0)
            .unwrap()
            .0
            .is_empty());
        let missing = transient_missing(&c, 2, &[], 0).unwrap().0;
        index.replace_document(&path("indexed"), "keep").unwrap();
        c.execute(
            "INSERT INTO grepmesh_pending_ocr VALUES(?1)",
            [path("pending").to_str().unwrap()],
        )
        .unwrap();
        enqueue(
            &mut c,
            &BTreeMap::from([(path("newer"), PendingIndexEvent::default())]),
            3,
        )
        .unwrap();
        ack_batch(&mut c, &[], &missing, 4).unwrap();
        let remaining = due(&c, 5).unwrap();
        assert!(!remaining.contains_key(&path("renamed")));
        assert!(remaining.contains_key(&path("subtree")));
        assert_eq!(remaining.len(), 6);
        assert!(!remaining.contains_key(&path("gone")));
    }

    #[test]
    fn candidate_snapshot_does_not_hold_the_intake_connection() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.db")).unwrap();
        let queue = Mutex::new(None);
        let mut batch = BTreeMap::from([(PathBuf::from("note.txt"), PendingIndexEvent::default())]);
        let snapshot = stage(&index, &queue, &mut batch, 1).unwrap();
        assert_eq!(backlog(&snapshot).unwrap().0, 1);
        let mut slot = queue.try_lock().expect("candidate scan blocked intake");
        enqueue(
            slot.as_mut().unwrap(),
            &BTreeMap::from([(PathBuf::from("later.txt"), PendingIndexEvent::default())]),
            2,
        )
        .unwrap();
        assert_eq!(candidates(&snapshot, 3, 15_000).unwrap().len(), 1);
        assert_eq!(backlog(slot.as_ref().unwrap()).unwrap().0, 2);
    }

    #[test]
    fn spaced_notifications_share_a_commit_without_waiting_for_quiet() {
        let (tx, rx) = Intake::channel();
        let pending = tx.pending.clone();
        tx.send((PathBuf::from("first"), false, false)).unwrap();
        let producer = thread::spawn(move || {
            for i in 0..30 {
                thread::sleep(Duration::from_millis(3));
                tx.send((PathBuf::from(i.to_string()), false, false))
                    .unwrap();
            }
        });
        let mut commits = 0;
        let mut paths = 0;
        while let Ok(first) = rx.recv() {
            paths += intake_batch(first, &rx, &pending).len();
            commits += 1;
        }
        producer.join().unwrap();
        assert_eq!(paths, 31);
        assert!(commits <= 8, "{commits} commits for 31 paths");
    }

    #[test]
    fn stalled_writer_does_not_block_a_distinct_path_behind_duplicate_notifications() {
        let dir = tempfile::tempdir().unwrap();
        let index = PersistentIndex::open(dir.path().join("index.db")).unwrap();
        let lease = index.write_lease().unwrap();
        let (wake, _rx) = mpsc::sync_channel(1);
        let queue = Arc::new(Mutex::new(None));
        let tx = intake(index.clone(), queue.clone(), wake);
        let (done, ready) = mpsc::channel();
        let sender = thread::spawn(move || {
            for i in 0..20000 {
                tx.send((PathBuf::from("busy.db-wal"), i == 0, i == 19999))
                    .unwrap();
            }
            tx.send((PathBuf::from("note.txt"), false, false)).unwrap();
            let _ = done.send(());
        });
        let sent = ready.recv_timeout(Duration::from_secs(2));
        drop(lease);
        sender.join().unwrap();
        sent.unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let saved = queue.lock().unwrap().as_ref().is_some_and(|c| c.query_row("SELECT count(*)=2 AND sum(count)=20001 AND max(subtree)=1 AND max(renamed)=1 FROM grepmesh_events",[],|r|r.get::<_,bool>(0)).unwrap());
            if saved {
                break;
            }
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn interleaved_bursts_coalesce_across_transaction_boundaries() {
        let (tx, rx) = Intake::channel();
        for i in 0..4000 {
            tx.send((PathBuf::from((i % 400).to_string()), i < 400, i >= 3600))
                .unwrap();
        }
        let batch = intake_batch(rx.recv().unwrap(), &rx, &tx.pending);
        assert_eq!(batch.len(), 400);
        assert!(batch
            .values()
            .all(|e| e.count == 10 && e.new_subtree && e.renamed));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn burst_is_coalesced_before_one_durable_commit() {
        let (tx, rx) = Intake::channel();
        let path = PathBuf::from("note.txt");
        for i in 0..300 {
            tx.send((path.clone(), i == 0, i == 1)).unwrap();
        }
        let batch = intake_batch(rx.recv().unwrap(), &rx, &tx.pending);
        assert_eq!(batch[&path].count, 300);
        assert!(batch[&path].new_subtree && batch[&path].renamed);
        assert!(rx.try_recv().is_err());
        for i in 0..300 {
            tx.send((PathBuf::from(i.to_string()), false, false))
                .unwrap();
        }
        assert_eq!(
            intake_batch(rx.recv().unwrap(), &rx, &tx.pending).len(),
            300
        );
    }

    #[test]
    fn intake_survives_restart_before_debounce() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("index.db");
        let path = dir.path().join("note.txt");
        let index = PersistentIndex::open(db.clone()).unwrap();
        let mut pending = BTreeMap::from([(
            path.clone(),
            PendingIndexEvent {
                count: 1,
                ..Default::default()
            },
        )]);
        let mut slot = None;
        persist(&index, &mut slot, &mut pending, 100).unwrap();
        assert!(pending.is_empty());
        drop(slot);
        let reader = Connection::open(db).unwrap();
        assert_eq!(backlog(&reader).unwrap(), (1, Some(100)));
        assert_eq!(due(&reader, 101).unwrap()[&path].event.count, 1);
    }

    #[test]
    fn worktrees_follow_files_and_recovery() {
        assert_eq!(priority(Path::new("code/a"), false), 0);
        assert_eq!(priority(Path::new("code/new"), true), 1);
        assert_eq!(priority(Path::new("code/.worktrees/a"), false), 2);
    }

    #[test]
    fn restart_deduplicates_and_stale_ack_preserves_new_event() -> rusqlite::Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("events.db");
        let path = PathBuf::from("normal.txt");
        let events = BTreeMap::from([(
            path.clone(),
            PendingIndexEvent {
                count: 1,
                ..Default::default()
            },
        )]);
        let mut c = Connection::open(&db)?;
        init(&c)?;
        enqueue(&mut c, &events, 100)?;
        let old = due(&c, 100)?.remove(&path).unwrap();
        enqueue(&mut c, &events, 101)?;
        finish(&c, &path, old.version, true, 101)?;
        drop(c);
        let c = Connection::open(db)?;
        let new = due(&c, 102)?.remove(&path).unwrap();
        assert_eq!(new.event.count, 2);
        finish(&c, &path, new.version, false, 102)?;
        assert!(due(&c, 103)?.is_empty());
        assert_eq!(due(&c, 100_000)?.len(), 1);
        finish(&c, &path, new.version, true, 100_000)?;
        assert!(due(&c, 100_000)?.is_empty());
        Ok(())
    }
}

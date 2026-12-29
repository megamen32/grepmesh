//! A bounded, incremental full-text index for rclone remotes.
//!
//! The remote listing and downloads are effects at the edge. SQLite and the
//! matching helpers keep the search path shared by MCP, the console, and the
//! command-line client.
use crate::{
    backend::{MatchLine, SearchHit, SearchMode, SearchOutcome},
    cloud_export,
    config::AppConfig,
    disk_usage::{CloudContentIndexConfig, DiskUsageConfig},
};
use anyhow::{anyhow, Context, Result};
use globset::{Glob, GlobSetBuilder};
use regex::Regex;
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone)]
pub struct CloudIndex {
    app: AppConfig,
    remotes: Vec<String>,
    rclone: PathBuf,
    config: CloudContentIndexConfig,
    exclude_globs: globset::GlobSet,
    database: PathBuf,
    refresh_lock: Arc<Mutex<()>>,
}

#[derive(Debug, Clone, Default)]
pub struct RefreshReport {
    pub complete: bool,
    pub files_seen: u64,
    pub files_read: u64,
    pub bytes_read: u64,
    pub skipped: u64,
    pub warning: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Listed {
    path: String,
    #[serde(default)]
    size: i64,
    #[serde(default)]
    mod_time: String,
    #[serde(default)]
    hashes: BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
struct Object {
    path: String,
    size: u64,
    mtime_ns: u128,
    checksum: String,
}

impl CloudIndex {
    pub fn open(config: &DiskUsageConfig, app: &AppConfig) -> Result<Option<Arc<Self>>> {
        if !config.content_index.enabled || config.remotes.is_empty() {
            return Ok(None);
        }
        let state_dir = config
            .content_index
            .state_dir
            .clone()
            .unwrap_or_else(|| config.snapshot_dir.join("cloud-content"));
        fs::create_dir_all(&state_dir)
            .with_context(|| format!("create cloud index state {}", state_dir.display()))?;
        let database = state_dir.join("index.sqlite3");
        let mut excludes = crate::config::secret_exclude_globs(app.redaction.index_secret_files);
        excludes.extend(app.exclude_globs.iter().cloned());
        let mut exclude_builder = GlobSetBuilder::new();
        for pattern in excludes {
            exclude_builder.add(Glob::new(&pattern)?);
        }
        let index = Arc::new(Self {
            app: app.clone(),
            remotes: config.remotes.clone(),
            rclone: config.rclone.clone(),
            config: config.content_index.clone(),
            exclude_globs: exclude_builder.build()?,
            database,
            refresh_lock: Arc::new(Mutex::new(())),
        });
        index.initialize()?;
        Ok(Some(index))
    }

    fn initialize(&self) -> Result<()> {
        let db = Connection::open(&self.database)
            .with_context(|| format!("open cloud index {}", self.database.display()))?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE IF NOT EXISTS cloud_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS cloud_files(
               remote TEXT NOT NULL,path TEXT NOT NULL,size INTEGER NOT NULL,
               mtime_ns TEXT NOT NULL,checksum TEXT NOT NULL,doc_id INTEGER,
               status TEXT NOT NULL,reason TEXT,seen_epoch INTEGER NOT NULL,
               PRIMARY KEY(remote,path));
             CREATE INDEX IF NOT EXISTS cloud_files_checksum ON cloud_files(remote,checksum);
             CREATE TABLE IF NOT EXISTS cloud_documents(
               id INTEGER PRIMARY KEY,sha256 TEXT NOT NULL UNIQUE);
             CREATE VIRTUAL TABLE IF NOT EXISTS cloud_fts USING fts5(
               body,tokenize='trigram');",
        )?;
        Ok(())
    }

    pub fn is_remote_root(&self, value: &str) -> bool {
        self.remote_for_root(value).is_some()
    }

    fn remote_for_root(&self, value: &str) -> Option<&str> {
        self.remotes.iter().find_map(|remote| {
            (value == remote || value == remote_path(remote, "")).then_some(remote.as_str())
        })
    }

    pub fn is_cloud_path(&self, path: &Path) -> bool {
        cloud_path_parts(&self.remotes, &path.to_string_lossy()).is_some()
    }

    pub fn locations(&self) -> impl Iterator<Item = (&str, String)> {
        self.remotes
            .iter()
            .map(|remote| (remote.as_str(), remote_path(remote, "")))
    }

    pub fn refresh_now(&self, budget: Duration) -> Result<RefreshReport> {
        let _lock = self
            .refresh_lock
            .lock()
            .map_err(|_| anyhow!("cloud index refresh lock poisoned"))?;
        self.refresh(Instant::now() + budget)
    }

    fn refresh_if_due(&self, deadline: Instant) -> Result<RefreshReport> {
        let db = Connection::open(&self.database)?;
        let last: Option<u64> = db
            .query_row(
                "SELECT value FROM cloud_meta WHERE key='last_refresh_ms'",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .and_then(|value| value.parse().ok());
        let due = last
            .is_none_or(|last| now_ms().saturating_sub(last) >= self.config.refresh_interval_ms);
        let incomplete = incomplete_count(&db)?;
        if !due {
            return Ok(RefreshReport {
                complete: incomplete == 0,
                skipped: incomplete,
                warning: (incomplete > 0)
                    .then(|| format!("{incomplete} cloud files were not searchable")),
                ..Default::default()
            });
        }
        let _lock = self
            .refresh_lock
            .lock()
            .map_err(|_| anyhow!("cloud index refresh lock poisoned"))?;
        let last_after_lock: Option<u64> = db
            .query_row(
                "SELECT value FROM cloud_meta WHERE key='last_refresh_ms'",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .and_then(|value| value.parse().ok());
        if last_after_lock
            .is_some_and(|last| now_ms().saturating_sub(last) < self.config.refresh_interval_ms)
        {
            return Ok(RefreshReport {
                complete: incomplete == 0,
                skipped: incomplete,
                warning: (incomplete > 0)
                    .then(|| format!("{incomplete} cloud files were not searchable")),
                ..Default::default()
            });
        }
        self.refresh(deadline)
    }

    fn refresh(&self, deadline: Instant) -> Result<RefreshReport> {
        let mut db = Connection::open(&self.database)?;
        let epoch = now_ms();
        let mut report = RefreshReport {
            complete: true,
            ..Default::default()
        };
        let mut refresh_finished = true;
        for remote in &self.remotes {
            if Instant::now() >= deadline {
                report.complete = false;
                refresh_finished = false;
                report.warning = Some("cloud index refresh deadline reached".into());
                break;
            }
            let listing = match list_remote(&self.rclone, remote, deadline) {
                Ok(listing) => listing,
                Err(error) => {
                    report.complete = false;
                    refresh_finished = false;
                    report.warning = Some(format!("{remote}: cloud listing failed"));
                    tracing::warn!(remote, error = %error, "cloud content listing failed");
                    continue;
                }
            };
            let listing_complete = !listing.1;
            if !listing_complete {
                report.complete = false;
                refresh_finished = false;
                report.warning = Some(format!("{remote}: cloud listing was incomplete"));
            }
            let remote_seen = listing.0.len() as u64;
            report.files_seen += remote_seen;
            let mut seen = 0u64;
            let mut remote_finished = true;
            let mut pending = Vec::new();
            for object in listing.0 {
                seen += 1;
                if self.exclude_globs.is_match(&object.path)
                    || self
                        .exclude_globs
                        .is_match(remote_path(remote, &object.path))
                {
                    continue;
                }
                pending.push(object);
            }
            if !pending.is_empty() {
                if Instant::now() >= deadline {
                    report.complete = false;
                    refresh_finished = false;
                    remote_finished = false;
                    report.warning = Some("cloud index refresh deadline reached".into());
                } else {
                    let queue = Arc::new(Mutex::new(VecDeque::from(pending)));
                    let workers = queue.lock().map(|queue| queue.len().min(8)).unwrap_or(0);
                    let outcomes = std::thread::scope(|scope| {
                        (0..workers)
                            .map(|_| {
                                let queue = Arc::clone(&queue);
                                let remote = remote.to_owned();
                                scope.spawn(move || -> Result<(u64, u64, u64)> {
                                    let mut worker_db = Connection::open(&self.database)?;
                                    worker_db.busy_timeout(Duration::from_secs(30))?;
                                    let mut totals = (0, 0, 0);
                                    loop {
                                        let object = queue
                                            .lock()
                                            .map_err(|_| {
                                                anyhow!("cloud index queue lock poisoned")
                                            })?
                                            .pop_front();
                                        let Some(object) = object else { break };
                                        let outcome = self.index_object(
                                            &mut worker_db,
                                            &remote,
                                            &object,
                                            epoch,
                                            deadline,
                                        )?;
                                        totals.0 += outcome.0;
                                        totals.1 += outcome.1;
                                        totals.2 += outcome.2;
                                    }
                                    Ok(totals)
                                })
                            })
                            .collect::<Vec<_>>()
                            .into_iter()
                            .map(|worker| {
                                worker
                                    .join()
                                    .map_err(|_| anyhow!("cloud index worker panicked"))?
                            })
                            .collect::<Result<Vec<_>>>()
                    })?;
                    for outcome in outcomes {
                        report.files_read += outcome.0;
                        report.bytes_read += outcome.1;
                        report.skipped += outcome.2;
                    }
                    if !queue
                        .lock()
                        .map_err(|_| anyhow!("cloud index queue lock poisoned"))?
                        .is_empty()
                    {
                        report.complete = false;
                        refresh_finished = false;
                        remote_finished = false;
                        report.warning = Some("cloud index refresh deadline reached".into());
                    }
                }
            }
            if listing_complete && remote_finished && seen == remote_seen {
                db.execute(
                    "DELETE FROM cloud_files WHERE remote=?1 AND seen_epoch<>?2",
                    params![remote, epoch as i64],
                )?;
            }
            let _ = seen;
        }
        if refresh_finished {
            db.execute(
                "INSERT INTO cloud_meta(key,value) VALUES('last_refresh_ms',?1) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                params![now_ms().to_string()],
            )?;
            db.execute(
                "DELETE FROM cloud_documents WHERE id NOT IN (SELECT doc_id FROM cloud_files WHERE doc_id IS NOT NULL)",
                [],
            )?;
            db.execute_batch(
                "DELETE FROM cloud_fts WHERE rowid NOT IN (SELECT id FROM cloud_documents);",
            )?;
        }
        let incomplete = incomplete_count(&db)?;
        report.skipped = report.skipped.max(incomplete);
        if incomplete > 0 {
            report.complete = false;
            report.warning = Some(format!("{incomplete} cloud files were not searchable"));
        }
        Ok(report)
    }

    fn index_object(
        &self,
        db: &mut Connection,
        remote: &str,
        object: &Object,
        epoch: u64,
        deadline: Instant,
    ) -> Result<(u64, u64, u64)> {
        let old: Option<(u64, String, String, Option<i64>)> = db
            .query_row(
                "SELECT size,mtime_ns,checksum,doc_id FROM cloud_files WHERE remote=?1 AND path=?2",
                params![remote, object.path],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        if old.as_ref().is_some_and(|old| {
            !needs_download(
                Some(old.2.as_str()),
                &object.checksum,
                old.0,
                old.1.parse().unwrap_or_default(),
                object.size,
                object.mtime_ns,
            )
        }) {
            db.execute(
                "UPDATE cloud_files SET seen_epoch=?3 WHERE remote=?1 AND path=?2",
                params![remote, object.path, epoch as i64],
            )?;
            return Ok((0, 0, 0));
        }
        let reused = if object.checksum.starts_with("hash:") {
            db.query_row(
                "SELECT id FROM cloud_documents d JOIN cloud_files f ON f.doc_id=d.id WHERE f.remote=?1 AND f.checksum=?2 AND f.status='indexed' LIMIT 1",
                params![remote, object.checksum],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
        } else {
            None
        };
        let (doc_id, status, reason, read, bytes) = if let Some(doc_id) = reused {
            (Some(doc_id), "indexed", None, 0, 0)
        } else if object.size > self.config.max_file_bytes || object.size as usize > MAX_BODY_BYTES
        {
            (
                None,
                "skipped",
                Some("file exceeds cloud content size limit"),
                0,
                0,
            )
        } else {
            match self.download_and_extract(remote, object, deadline) {
                Ok((body, bytes)) => {
                    let hash = format!("{:x}", Sha256::digest(body.as_bytes()));
                    let tx = db.transaction()?;
                    tx.execute(
                        "INSERT OR IGNORE INTO cloud_documents(sha256) VALUES(?1)",
                        params![hash],
                    )?;
                    let doc_id: i64 = tx.query_row(
                        "SELECT id FROM cloud_documents WHERE sha256=?1",
                        params![hash],
                        |row| row.get(0),
                    )?;
                    let fts_exists: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM cloud_fts WHERE rowid=?1)",
                        params![doc_id],
                        |row| row.get(0),
                    )?;
                    if !fts_exists {
                        tx.execute(
                            "INSERT INTO cloud_fts(rowid,body) VALUES(?1,?2)",
                            params![doc_id, body],
                        )?;
                    }
                    tx.commit()?;
                    (Some(doc_id), "indexed", None, 1, bytes)
                }
                Err(error) => {
                    tracing::warn!(remote, path = %object.path, error = %error, "cloud file skipped");
                    (None, "skipped", Some("file could not be read"), 1, 0)
                }
            }
        };
        db.execute(
            "INSERT INTO cloud_files(remote,path,size,mtime_ns,checksum,doc_id,status,reason,seen_epoch)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
             ON CONFLICT(remote,path) DO UPDATE SET size=excluded.size,mtime_ns=excluded.mtime_ns,
             checksum=excluded.checksum,doc_id=excluded.doc_id,status=excluded.status,reason=excluded.reason,seen_epoch=excluded.seen_epoch",
            params![
                remote,
                object.path,
                object.size as i64,
                object.mtime_ns.to_string(),
                object.checksum,
                doc_id,
                status,
                reason,
                epoch as i64
            ],
        )?;
        Ok((read, bytes, u64::from(status == "skipped")))
    }

    fn download_and_extract(
        &self,
        remote: &str,
        object: &Object,
        deadline: Instant,
    ) -> Result<(String, u64)> {
        let suffix = Path::new(&object.path)
            .extension()
            .map(|extension| format!(".{}", extension.to_string_lossy()))
            .unwrap_or_default();
        let temp = tempfile::Builder::new().suffix(&suffix).tempfile_in(
            self.database
                .parent()
                .ok_or_else(|| anyhow!("cloud index has no parent"))?,
        )?;
        let source = object_source(remote, &object.path);
        let mut child = Command::new(&self.rclone)
            .args(["copyto", "--low-level-retries", "5", "--", &source])
            .arg(temp.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .with_context(|| format!("download {source}"))?;
        loop {
            if let Some(status) = child.try_wait()? {
                if !status.success() {
                    return Err(anyhow!("rclone could not download cloud file"));
                }
                break;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                return Err(anyhow!("cloud file download deadline exceeded"));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let bytes = fs::metadata(temp.path())?.len();
        let body = cloud_export::extract_for_cloud(&self.app, temp.path())?
            .ok_or_else(|| anyhow!("unsupported binary cloud file"))?;
        if body.len() > MAX_BODY_BYTES {
            return Err(anyhow!("extracted cloud file exceeds size limit"));
        }
        Ok((body, bytes))
    }

    pub fn search(
        &self,
        query: &str,
        limit: usize,
        context_lines: usize,
        mode: &SearchMode,
        path_globs: &[String],
        roots: &[String],
        deadline: Instant,
    ) -> Result<SearchOutcome> {
        let refresh = self.refresh_if_due(deadline)?;
        let db = Connection::open(&self.database)?;
        let patterns = path_globs
            .iter()
            .map(|pattern| Glob::new(pattern))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut globs = GlobSetBuilder::new();
        for pattern in patterns {
            globs.add(pattern);
        }
        let globs = globs.build()?;
        let anchor = if matches!(mode, SearchMode::Regex) {
            regex_anchor(query)
        } else {
            Some(query.to_owned())
        };
        let mut sql = String::from(
            "SELECT f.remote,f.path,f.size,f.mtime_ns,f.reason,d.id FROM cloud_files f JOIN cloud_documents d ON d.id=f.doc_id WHERE f.status='indexed'",
        );
        if anchor
            .as_ref()
            .is_some_and(|anchor| anchor.chars().count() >= 3)
        {
            sql.push_str(" AND d.id IN (SELECT rowid FROM cloud_fts WHERE cloud_fts MATCH ?1)");
        }
        if !roots.is_empty() {
            let filters = roots
                .iter()
                .filter(|root| self.is_remote_root(root))
                .map(|_| "f.remote=?")
                .collect::<Vec<_>>();
            if !filters.is_empty() {
                sql.push_str(" AND (");
                sql.push_str(&filters.join(" OR "));
                sql.push(')');
            }
        }
        sql.push_str(" ORDER BY f.remote,f.path");
        let mut statement = db.prepare(&sql)?;
        let mut values = Vec::<String>::new();
        if let Some(anchor) = anchor.as_ref().filter(|anchor| anchor.chars().count() >= 3) {
            values.push(format!("\"{}\"", anchor.replace('"', "\"\"")));
        }
        values.extend(
            roots
                .iter()
                .filter(|root| self.is_remote_root(root))
                .filter_map(|root| self.remote_for_root(root).map(str::to_owned)),
        );
        let mut rows = statement.query(rusqlite::params_from_iter(values.iter()))?;
        let regex = matches!(mode, SearchMode::Regex)
            .then(|| Regex::new(query))
            .transpose()?;
        let mut hits = Vec::new();
        while let Some(row) = rows.next()? {
            if Instant::now() >= deadline {
                return Ok(partial_outcome(
                    hits,
                    "cloud content search deadline reached",
                ));
            }
            let remote: String = row.get(0)?;
            let path: String = row.get(1)?;
            let size: u64 = row.get(2)?;
            let mtime_ns: String = row.get(3)?;
            let doc_id: i64 = row.get(5)?;
            let body: String = db.query_row(
                "SELECT body FROM cloud_fts WHERE rowid=?1",
                params![doc_id],
                |row| row.get(0),
            )?;
            if !matches_path_globs(&globs, path_globs, &remote_path(&remote, &path)) {
                continue;
            }
            let display = remote_path(&remote, &path);
            for (line_number, line) in body.lines().enumerate() {
                let found = match (&regex, mode) {
                    (Some(regex), _) => regex.find(line).map(|found| found.start()),
                    (_, SearchMode::CaseInsensitiveLiteral) => {
                        line.to_lowercase().find(&query.to_lowercase())
                    }
                    _ => line.find(query),
                };
                let Some(column) = found else { continue };
                let context = context_lines_around(&body, line_number, context_lines);
                hits.push(SearchHit {
                    host_id: self.app.host_id.clone(),
                    path: display.clone(),
                    line_number: line_number + 1,
                    text: line.chars().take(1200).collect(),
                    column: column + 1,
                    context,
                    size: Some(size),
                    modified_ms: mtime_ns
                        .parse::<u128>()
                        .ok()
                        .map(|ns| (ns / 1_000_000) as u64),
                    ..Default::default()
                });
                if hits.len() >= limit {
                    return Ok(SearchOutcome {
                        hits,
                        truncated: true,
                        partial: !refresh.complete,
                        partial_error: refresh.warning,
                        ..Default::default()
                    });
                }
            }
        }
        Ok(SearchOutcome {
            truncated: false,
            partial: !refresh.complete,
            partial_error: refresh.warning,
            hits,
            ..Default::default()
        })
    }

    pub fn read_text(
        &self,
        path: &Path,
        start_line: Option<usize>,
        end_line: Option<usize>,
        redaction: Option<&crate::redact::CompiledRedactionPolicy>,
    ) -> Result<Vec<crate::backend::ReadChunk>> {
        let value = path.to_string_lossy();
        let (remote, relative) =
            cloud_path_parts(&self.remotes, &value).ok_or_else(|| anyhow!("unknown cloud path"))?;
        let db = Connection::open(&self.database)?;
        let body: String = db.query_row(
            "SELECT t.body FROM cloud_files f JOIN cloud_documents d ON d.id=f.doc_id JOIN cloud_fts t ON t.rowid=d.id WHERE f.remote=?1 AND f.path=?2 AND f.status='indexed'",
            params![remote, relative],
            |row| row.get(0),
        )?;
        let start = start_line.unwrap_or(1).max(1);
        let end = end_line.unwrap_or(usize::MAX).max(start);
        let lines = body
            .lines()
            .enumerate()
            .filter(|(index, _)| *index + 1 >= start && *index < end)
            .map(|(index, line)| crate::backend::MatchLine {
                line_number: index + 1,
                text: redaction
                    .map(|policy| crate::redact::redact_text_with_policy(line, policy).into_owned())
                    .unwrap_or_else(|| line.to_owned()),
            })
            .collect::<Vec<_>>();
        Ok(vec![crate::backend::ReadChunk {
            start_line: start,
            end_line: start + lines.len().saturating_sub(1),
            lines,
        }])
    }
}

fn partial_outcome(hits: Vec<SearchHit>, warning: &str) -> SearchOutcome {
    SearchOutcome {
        hits,
        partial: true,
        partial_error: Some(warning.into()),
        ..Default::default()
    }
}

fn context_lines_around(body: &str, line: usize, radius: usize) -> Vec<MatchLine> {
    body.lines()
        .enumerate()
        .filter(|(index, _)| index.abs_diff(line) <= radius)
        .map(|(index, text)| MatchLine {
            line_number: index + 1,
            text: text.chars().take(1200).collect(),
        })
        .collect()
}

fn incomplete_count(db: &Connection) -> Result<u64> {
    db.query_row(
        "SELECT count(*) FROM cloud_files WHERE status<>'indexed'",
        [],
        |row| row.get(0),
    )
    .map_err(Into::into)
}

fn matches_path_globs(globs: &globset::GlobSet, patterns: &[String], path: &str) -> bool {
    patterns.is_empty() || globs.is_match(path)
}

fn list_remote(rclone: &Path, remote: &str, deadline: Instant) -> Result<(Vec<Object>, bool)> {
    let mut child = Command::new(rclone)
        .args([
            "lsjson",
            "--recursive",
            "--files-only",
            "--no-mimetype",
            "--hash",
            "--low-level-retries",
            "20",
            "--",
        ])
        .arg(remote)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .with_context(|| format!("start rclone listing {remote}"))?;
    let output = child
        .stdout
        .take()
        .context("rclone has no listing output")?;
    let (tx, rx) = std::sync::mpsc::sync_channel(128);
    std::thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let mut objects = Vec::new();
    let mut incomplete = false;
    loop {
        while let Ok(line) = rx.try_recv() {
            let line = line?.trim().trim_end_matches(',').to_owned();
            if line.is_empty() || line == "[" || line == "]" {
                continue;
            }
            match serde_json::from_str::<Listed>(&line) {
                Ok(file) => {
                    let seconds = parse_seconds(&file.mod_time).unwrap_or_default();
                    let checksum = file
                        .hashes
                        .values()
                        .next()
                        .filter(|value| !value.is_empty())
                        .map(|value| format!("hash:{value}"))
                        .unwrap_or_else(|| format!("meta:{}:{seconds}", file.size.max(0)));
                    objects.push(Object {
                        path: file.path,
                        size: file.size.max(0) as u64,
                        mtime_ns: (seconds.max(0) as u128) * 1_000_000_000,
                        checksum,
                    });
                }
                Err(_) => incomplete = true,
            }
        }
        if let Some(status) = child.try_wait()? {
            if !status.success() {
                return Err(anyhow!("rclone could not list {remote}"));
            }
            while let Ok(line) = rx.recv_timeout(Duration::from_millis(20)) {
                let line = line?.trim().trim_end_matches(',').to_owned();
                if line.is_empty() || line == "[" || line == "]" {
                    continue;
                }
                match serde_json::from_str::<Listed>(&line) {
                    Ok(file) => {
                        let seconds = parse_seconds(&file.mod_time).unwrap_or_default();
                        let checksum = file
                            .hashes
                            .values()
                            .next()
                            .filter(|value| !value.is_empty())
                            .map(|value| format!("hash:{value}"))
                            .unwrap_or_else(|| format!("meta:{}:{seconds}", file.size.max(0)));
                        objects.push(Object {
                            path: file.path,
                            size: file.size.max(0) as u64,
                            mtime_ns: (seconds.max(0) as u128) * 1_000_000_000,
                            checksum,
                        });
                    }
                    Err(_) => incomplete = true,
                }
            }
            return Ok((objects, incomplete));
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Ok((objects, true));
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn parse_seconds(text: &str) -> Option<i64> {
    let (date, rest) = text.split_at_checked(19)?;
    let mut numbers = date.split(['-', 'T', ':']).map(str::parse::<i64>);
    let mut next = || numbers.next()?.ok();
    let (year, month, day, hour, minute, second) =
        (next()?, next()?, next()?, next()?, next()?, next()?);
    let zone = rest.trim_start_matches(|c: char| c == '.' || c.is_ascii_digit());
    let offset = match zone.split_at_checked(1)? {
        ("Z", "") => 0,
        (sign @ ("+" | "-"), ahead) => {
            let (hours, minutes) = ahead.split_once(':')?;
            let ahead = hours.parse::<i64>().ok()? * 3_600 + minutes.parse::<i64>().ok()? * 60;
            if sign == "+" {
                ahead
            } else {
                -ahead
            }
        }
        _ => return None,
    };
    let year = if month <= 2 { year - 1 } else { year };
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let days =
        365 * year + year.div_euclid(4) - year.div_euclid(100) + year.div_euclid(400) + day_of_year
            - 719_468;
    Some(days * 86_400 + hour * 3_600 + minute * 60 + second - offset)
}

fn remote_path(remote: &str, path: &str) -> String {
    let root = crate::disk_usage::cloud::root(remote);
    if path.is_empty() {
        root
    } else {
        format!("{root}/{path}")
    }
}

fn cloud_path_parts<'a>(remotes: &'a [String], value: &'a str) -> Option<(&'a str, &'a str)> {
    remotes.iter().find_map(|remote| {
        let root = remote_path(remote, "");
        if value == root {
            Some((remote.as_str(), ""))
        } else {
            value
                .strip_prefix(&format!("{root}/"))
                .map(|relative| (remote.as_str(), relative))
        }
    })
}

fn object_source(remote: &str, path: &str) -> String {
    if remote.ends_with(':') {
        format!("{remote}{path}")
    } else {
        format!("{}/{}", remote.trim_end_matches('/'), path)
    }
}

include!("cloud_index_helpers.rs");

#[cfg(test)]
mod tests {
    include!("cloud_index_tests.rs");
}

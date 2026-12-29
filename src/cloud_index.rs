//! Content search for rclone remotes.
//!
//! The SQLite cache stores remote metadata and extracted text.  rclone is only
//! used at the edge: listing decides what changed, and copyto downloads those
//! objects into a short-lived file before extraction.  Search itself reads the
//! same persistent FTS cache for MCP, console, and CLI callers.
use crate::config::{CloudIndexConfig, CloudIndexMode};
use anyhow::{Context, Result};
use globset::{Glob, GlobSet, GlobSetBuilder};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{BufRead, BufReader, Read},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{SystemTime, UNIX_EPOCH},
};

const FAST_MAX_BYTES: u64 = 1 << 20;
const MAX_BODY_BYTES: u64 = 64 << 20;
const DOWNLOAD_WORKERS: usize = 8;

#[derive(Debug, Clone, Default, Serialize)]
pub(crate) struct SyncStats {
    pub listed_files: u64,
    pub downloaded_files: u64,
    pub downloaded_bytes: u64,
    pub skipped_files: u64,
    pub not_searched_files: u64,
    pub partial: bool,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct CloudSearch {
    pub remote: String,
    pub path: String,
    pub line_number: usize,
    pub text: String,
}

#[derive(Clone)]
pub(crate) struct CloudIndex {
    config: CloudIndexConfig,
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
struct RemoteFile {
    path: String,
    size: u64,
    mod_time: String,
    checksum: Option<String>,
}

#[derive(Debug)]
struct CachedFile {
    size: u64,
    mod_time: String,
    checksum: Option<String>,
    indexed: bool,
    fts_rowid: Option<i64>,
}

impl CloudIndex {
    pub(crate) fn new(config: CloudIndexConfig) -> Self {
        Self { config }
    }

    pub(crate) fn configured(&self) -> bool {
        !self.config.remotes.is_empty()
    }

    pub(crate) fn sync(&self, force: bool) -> Result<SyncStats> {
        if !self.config.path.as_os_str().is_empty() {
            if let Some(parent) = self
                .config
                .path
                .parent()
                .filter(|path| !path.as_os_str().is_empty())
            {
                fs::create_dir_all(parent).with_context(|| {
                    format!("create cloud index directory {}", parent.display())
                })?;
            }
        }
        let mut connection = open(&self.config.path)?;
        if !force && !stale(&connection, self.config.refresh_ms)? {
            return Ok(SyncStats {
                partial: has_listing_error(&connection)?,
                not_searched_files: not_searched_files(&connection)?,
                ..SyncStats::default()
            });
        }

        let excludes = exclusions(&self.config.exclude_globs)?;
        let mut total = SyncStats::default();
        for remote in &self.config.remotes {
            match sync_remote(&mut connection, &self.config, remote, &excludes) {
                Ok(stats) => total.add(stats),
                Err(error) => {
                    total.partial = true;
                    total.errors.push(format!("{remote}: {error:#}"));
                    connection.execute(
                        "INSERT INTO cloud_meta(key,value) VALUES (?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        params![meta_key(remote, "error"), error.to_string()],
                    )?;
                }
            }
        }
        connection.execute(
            "INSERT INTO cloud_meta(key,value) VALUES ('last_sync_ms',?1) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![now_ms()],
        )?;
        total.partial |= has_listing_error(&connection)?;
        total.not_searched_files = not_searched_files(&connection)?;
        Ok(total)
    }

    pub(crate) fn search(
        &self,
        query: &str,
        root: Option<&str>,
        regex: bool,
        limit: usize,
    ) -> Result<(Vec<CloudSearch>, bool)> {
        let connection = open(&self.config.path)?;
        let pattern = regex
            .then(|| {
                regex::RegexBuilder::new(query)
                    .case_insensitive(true)
                    .build()
            })
            .transpose()?;
        let fts = fts_query(if regex { regex_anchor(query) } else { query });
        let mut statement = if fts.is_empty() {
            connection.prepare("SELECT remote,path,body FROM cloud_fts")?
        } else {
            connection.prepare("SELECT remote,path,body FROM cloud_fts WHERE cloud_fts MATCH ?1")?
        };
        let mut rows = if fts.is_empty() {
            statement.query([])?
        } else {
            statement.query(params![fts])?
        };
        let mut found = Vec::new();
        while let Some(row) = rows.next()? {
            let remote: String = row.get(0)?;
            let path: String = row.get(1)?;
            if root.is_some_and(|root| !under_root(&(cloud_root(&remote) + &path), root)) {
                continue;
            }
            let body: String = row.get(2)?;
            let Some(line) = matching_line(&body, query, regex, pattern.as_ref()) else {
                continue;
            };
            found.push(CloudSearch {
                remote,
                path,
                line_number: line.0,
                text: line.1,
            });
            if found.len() >= limit.max(1) {
                break;
            }
        }
        found.sort_by(|a, b| a.remote.cmp(&b.remote).then(a.path.cmp(&b.path)));
        Ok((found, has_listing_error(&connection)?))
    }

    pub(crate) fn has_unsearched(&self) -> Result<bool> {
        Ok(not_searched_files(&open(&self.config.path)?)? > 0)
    }

    pub(crate) fn search_cli(&self, request: &CliQuery) -> Result<serde_json::Value> {
        self.sync(false)?;
        let (hits, partial) =
            self.search(&request.query, Some(&request.path), request.regex, 1_000)?;
        let not_searched_files = not_searched_files(&open(&self.config.path)?)?;
        Ok(json!({
            "paths": hits.into_iter().map(|hit| format!("{}{}", cloud_root(&hit.remote), hit.path)).collect::<Vec<_>>(),
            "complete": !partial,
            "not_searched_files": not_searched_files,
        }))
    }

    pub(crate) fn update_json(&self) -> Result<serde_json::Value> {
        Ok(serde_json::to_value(self.sync(true)?)?)
    }
}

/// CLI adapter used by the benchmark and by operators doing a one-shot update.
pub fn run_cli(config: &CloudIndexConfig, request: &str) -> Result<serde_json::Value> {
    let request: CliQuery = serde_json::from_str(request).context("parse cloud search JSON")?;
    CloudIndex::new(config.clone()).search_cli(&request)
}

/// Force an incremental update and return only public counters.
pub fn update_cli(config: &CloudIndexConfig) -> Result<serde_json::Value> {
    CloudIndex::new(config.clone()).update_json()
}

#[derive(Debug, Deserialize)]
pub(crate) struct CliQuery {
    pub query: String,
    #[serde(default)]
    pub regex: bool,
    pub path: String,
}

impl SyncStats {
    fn add(&mut self, other: Self) {
        self.listed_files += other.listed_files;
        self.downloaded_files += other.downloaded_files;
        self.downloaded_bytes += other.downloaded_bytes;
        self.skipped_files += other.skipped_files;
        self.not_searched_files += other.not_searched_files;
        self.partial |= other.partial;
        self.errors.extend(other.errors);
    }
}

fn open(path: &Path) -> Result<Connection> {
    let connection =
        Connection::open(path).with_context(|| format!("open cloud index {}", path.display()))?;
    connection.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE IF NOT EXISTS cloud_files(
             remote TEXT NOT NULL, path TEXT NOT NULL, size INTEGER NOT NULL,
             mod_time TEXT NOT NULL, checksum TEXT, indexed INTEGER NOT NULL,
             fts_rowid INTEGER, error TEXT, PRIMARY KEY(remote,path));
         CREATE VIRTUAL TABLE IF NOT EXISTS cloud_fts USING fts5(remote UNINDEXED,path UNINDEXED,body);
         CREATE TABLE IF NOT EXISTS cloud_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);",
    )?;
    Ok(connection)
}

fn stale(connection: &Connection, refresh_ms: u64) -> Result<bool> {
    if refresh_ms == 0 {
        return Ok(true);
    }
    let last: Option<String> = connection
        .query_row(
            "SELECT value FROM cloud_meta WHERE key='last_sync_ms'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    let last = last.and_then(|last| last.parse::<u64>().ok());
    Ok(last.is_none_or(|last| now_ms().saturating_sub(last) >= refresh_ms))
}

fn has_listing_error(connection: &Connection) -> Result<bool> {
    let listing_error: Option<String> = connection
        .query_row(
            "SELECT value FROM cloud_meta WHERE key LIKE 'remote:%:error' LIMIT 1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    Ok(listing_error.is_some())
}

fn not_searched_files(connection: &Connection) -> Result<u64> {
    Ok(connection.query_row(
        "SELECT COUNT(*) FROM cloud_files WHERE error IS NOT NULL",
        [],
        |row| row.get(0),
    )?)
}

fn sync_remote(
    connection: &mut Connection,
    config: &CloudIndexConfig,
    remote: &str,
    excludes: &GlobSet,
) -> Result<SyncStats> {
    connection.execute(
        "DELETE FROM cloud_meta WHERE key=?1",
        params![meta_key(remote, "error")],
    )?;
    let files = list_remote(&config.rclone, remote)?;
    let mut active = BTreeSet::new();
    let mut stats = SyncStats {
        listed_files: files.len() as u64,
        ..SyncStats::default()
    };
    let mut changed = Vec::new();
    for file in files {
        let cloud_path = format!("{}{path}", cloud_root(remote), path = file.path);
        if excludes.is_match(&cloud_path) || !eligible(config, &file) {
            continue;
        }
        active.insert(file.path.clone());
        let cached = cached_file(connection, remote, &file.path)?;
        if cached
            .as_ref()
            .is_some_and(|cached| same_file(cached, &file))
        {
            continue;
        }
        changed.push(file);
    }
    for (file, result) in download_changed(config, remote, &changed) {
        match result {
            Ok(Download::Body { body, bytes }) => {
                replace_body(connection, remote, &file, &body, None)?;
                stats.downloaded_files += 1;
                stats.downloaded_bytes += bytes;
            }
            Ok(Download::Skipped { bytes }) => {
                replace_body(connection, remote, &file, "", None)?;
                stats.downloaded_files += 1;
                stats.downloaded_bytes += bytes;
                stats.skipped_files += 1;
            }
            Err(error) => {
                replace_body(connection, remote, &file, "", Some(&error.to_string()))?;
                stats.downloaded_files += 1;
                stats.downloaded_bytes += file.size;
            }
        }
    }
    let old: Vec<String> = connection
        .prepare("SELECT path FROM cloud_files WHERE remote=?1")?
        .query_map(params![remote], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    for path in old.into_iter().filter(|path| !active.contains(path)) {
        delete_body(connection, remote, &path)?;
    }
    Ok(stats)
}

fn download_changed(
    config: &CloudIndexConfig,
    remote: &str,
    files: &[RemoteFile],
) -> Vec<(RemoteFile, Result<Download>)> {
    if files.is_empty() {
        return Vec::new();
    }
    let workers = files.len().min(DOWNLOAD_WORKERS);
    let chunk_size = files.len().div_ceil(workers);
    std::thread::scope(|scope| {
        let handles = files.chunks(chunk_size).map(|chunk| {
            scope.spawn(|| {
                chunk
                    .iter()
                    .map(|file| (file.clone(), download_and_extract(config, remote, file)))
                    .collect::<Vec<_>>()
            })
        });
        handles
            .map(|handle| handle.join().expect("cloud download worker panicked"))
            .flatten()
            .collect()
    })
}

enum Download {
    Body { body: String, bytes: u64 },
    Skipped { bytes: u64 },
}

fn download_and_extract(
    config: &CloudIndexConfig,
    remote: &str,
    file: &RemoteFile,
) -> Result<Download> {
    let directory = config
        .path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("cloud-downloads");
    fs::create_dir_all(&directory)?;
    let extension = Path::new(&file.path)
        .extension()
        .and_then(|extension| extension.to_str())
        .map(|extension| format!(".{extension}"))
        .unwrap_or_default();
    let name = format!("{:x}{extension}", Sha256::digest(file.path.as_bytes()));
    let target = directory.join(name);
    let status = Command::new(&config.rclone)
        .args(["copyto", "--low-level-retries", "20", "--"])
        .arg(remote_path(remote, &file.path))
        .arg(&target)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .context("start rclone copyto")?;
    if !status.success() {
        anyhow::bail!(
            "rclone could not download {}",
            cloud_root(remote) + &file.path
        );
    }
    let result = extract(&target, file.size, config.mode == CloudIndexMode::Full)?;
    let _ = fs::remove_file(&target);
    Ok(match result {
        Some(body) => Download::Body {
            body,
            bytes: file.size,
        },
        None => Download::Skipped { bytes: file.size },
    })
}

fn extract(path: &Path, size: u64, convert: bool) -> Result<Option<String>> {
    let limit = (MAX_BODY_BYTES + 1).min(size.saturating_add(1));
    let mut file = File::open(path)?.take(limit);
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_BODY_BYTES {
        anyhow::bail!("file exceeds the cloud content limit")
    }
    if !bytes.contains(&0) {
        if let Ok(text) = String::from_utf8(bytes.clone()) {
            return Ok(Some(text));
        }
    }
    if convert && anydoc::Format::from_path(path).is_some() {
        return anydoc::to_markdown(path)
            .map(Some)
            .map_err(|error| anyhow::anyhow!("document extraction failed: {error}"));
    }
    Ok(None)
}

fn cached_file(connection: &Connection, remote: &str, path: &str) -> Result<Option<CachedFile>> {
    Ok(connection
        .query_row(
            "SELECT size,mod_time,checksum,indexed,fts_rowid FROM cloud_files WHERE remote=?1 AND path=?2",
            params![remote, path],
            |row| Ok(CachedFile {
                size: row.get(0)?,
                mod_time: row.get(1)?,
                checksum: row.get(2)?,
                indexed: row.get::<_, i64>(3)? != 0,
                fts_rowid: row.get(4)?,
            }),
        )
        .optional()?)
}

fn same_file(cached: &CachedFile, file: &RemoteFile) -> bool {
    cached.size == file.size
        && cached.mod_time == file.mod_time
        && cached.checksum == file.checksum
        && (cached.indexed || cached.fts_rowid.is_none())
}

fn replace_body(
    connection: &Connection,
    remote: &str,
    file: &RemoteFile,
    body: &str,
    error: Option<&str>,
) -> Result<()> {
    let previous: Option<Option<i64>> = connection
        .query_row(
            "SELECT fts_rowid FROM cloud_files WHERE remote=?1 AND path=?2",
            params![remote, file.path],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    if let Some(rowid) = previous {
        connection.execute("DELETE FROM cloud_fts WHERE rowid=?1", params![rowid])?;
    }
    let (indexed, fts_rowid) = if error.is_none() && !body.is_empty() {
        connection.execute(
            "INSERT INTO cloud_fts(remote,path,body) VALUES (?1,?2,?3)",
            params![remote, file.path, body],
        )?;
        (true, Some(connection.last_insert_rowid()))
    } else {
        (false, None)
    };
    connection.execute(
        "INSERT INTO cloud_files(remote,path,size,mod_time,checksum,indexed,fts_rowid,error)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
         ON CONFLICT(remote,path) DO UPDATE SET size=excluded.size,mod_time=excluded.mod_time,
         checksum=excluded.checksum,indexed=excluded.indexed,fts_rowid=excluded.fts_rowid,error=excluded.error",
        params![remote, file.path, file.size as i64, file.mod_time, file.checksum, indexed as i64, fts_rowid, error],
    )?;
    Ok(())
}

fn delete_body(connection: &Connection, remote: &str, path: &str) -> Result<()> {
    if let Some(rowid) = connection
        .query_row(
            "SELECT fts_rowid FROM cloud_files WHERE remote=?1 AND path=?2",
            params![remote, path],
            |row| row.get::<_, Option<i64>>(0),
        )
        .optional()?
        .flatten()
    {
        connection.execute("DELETE FROM cloud_fts WHERE rowid=?1", params![rowid])?;
    }
    connection.execute(
        "DELETE FROM cloud_files WHERE remote=?1 AND path=?2",
        params![remote, path],
    )?;
    Ok(())
}

fn list_remote(rclone: &Path, remote: &str) -> Result<Vec<RemoteFile>> {
    let mut child = Command::new(rclone)
        .args([
            "lsjson",
            "--recursive",
            "--files-only",
            "--no-mimetype",
            "--low-level-retries",
            "20",
            "--",
        ])
        .arg(remote)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .with_context(|| format!("start rclone lsjson for {remote}"))?;
    let stdout = child
        .stdout
        .take()
        .context("rclone has no listing output")?;
    let mut files = Vec::new();
    for line in BufReader::new(stdout).lines() {
        let line = line?;
        let line = line.trim().trim_end_matches(',');
        if line.is_empty() || line == "[" || line == "]" {
            continue;
        }
        let listed: Listed = serde_json::from_str(line)
            .with_context(|| format!("invalid rclone listing for {remote}"))?;
        files.push(RemoteFile {
            path: listed.path,
            size: listed.size.max(0) as u64,
            mod_time: listed.mod_time,
            checksum: listed
                .hashes
                .get("MD5")
                .or_else(|| listed.hashes.get("SHA-1"))
                .cloned(),
        });
    }
    let status = child.wait()?;
    if !status.success() {
        anyhow::bail!("rclone could not list {remote}")
    }
    Ok(files)
}

fn exclusions(patterns: &[String]) -> Result<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for pattern in patterns
        .iter()
        .map(String::as_str)
        .chain(crate::config::SECRET_EXCLUDE_GLOBS.iter().copied())
    {
        builder.add(Glob::new(pattern)?);
    }
    Ok(builder.build()?)
}

fn eligible(config: &CloudIndexConfig, file: &RemoteFile) -> bool {
    let limit = match config.mode {
        CloudIndexMode::Fast => FAST_MAX_BYTES.min(config.max_file_bytes),
        CloudIndexMode::Full => MAX_BODY_BYTES.min(config.max_file_bytes),
    };
    if file.size > limit || obviously_binary(&file.path) {
        return false;
    }
    config.mode == CloudIndexMode::Full
        || anydoc::Format::from_path(Path::new(&file.path)).is_none()
}

fn obviously_binary(path: &str) -> bool {
    let extension = Path::new(path)
        .extension()
        .and_then(|extension| extension.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    matches!(
        extension.as_str(),
        "7z" | "avi"
            | "bin"
            | "db"
            | "dmg"
            | "exe"
            | "gif"
            | "gz"
            | "iso"
            | "jpg"
            | "jpeg"
            | "mp3"
            | "mp4"
            | "mov"
            | "png"
            | "rar"
            | "tar"
            | "tgz"
            | "webp"
            | "zip"
    )
}

fn fts_query(query: &str) -> String {
    query
        .split(|character: char| !character.is_alphanumeric())
        .filter(|term| !term.is_empty())
        .map(|term| format!("\"{}\"", term.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(" AND ")
}

fn regex_anchor(query: &str) -> &str {
    let Some(start) = query.find(|character: char| character.is_alphanumeric()) else {
        return "";
    };
    let end = query[start..]
        .find(|character: char| !character.is_alphanumeric())
        .map_or(query.len(), |offset| start + offset);
    &query[start..end]
}

fn matching_line(
    body: &str,
    query: &str,
    is_regex: bool,
    pattern: Option<&regex::Regex>,
) -> Option<(usize, String)> {
    body.lines().enumerate().find_map(|(number, line)| {
        let matches = if is_regex {
            pattern.is_some_and(|pattern| pattern.is_match(line))
        } else {
            line.to_lowercase().contains(&query.to_lowercase())
        };
        matches.then(|| (number + 1, line.to_owned()))
    })
}

fn cloud_root(remote: &str) -> String {
    let (name, folder) = remote.split_once(':').unwrap_or((remote, ""));
    match folder.trim_matches('/') {
        "" => format!("{name}:/"),
        folder => format!("{name}:/{folder}/"),
    }
}

pub(crate) fn cloud_root_for_hit(remote: &str) -> String {
    cloud_root(remote)
}

fn remote_path(remote: &str, path: &str) -> String {
    format!("{}{path}", cloud_root(remote))
}

fn under_root(path: &str, root: &str) -> bool {
    let root = root.trim_end_matches('/');
    path == root || path.starts_with(&(root.to_owned() + "/"))
}

fn meta_key(remote: &str, field: &str) -> String {
    format!("remote:{remote}:{field}")
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_paths_keep_the_configured_folder() {
        assert_eq!(cloud_root("yadisk:"), "yadisk:/");
        assert_eq!(cloud_root("yadisk:photos"), "yadisk:/photos/");
        assert_eq!(
            remote_path("local:/tmp/sample", "a b.txt"),
            "local:/tmp/sample/a b.txt"
        );
    }

    #[test]
    fn literal_and_regex_matching_return_the_first_matching_line() {
        assert_eq!(
            matching_line("one\nThe Cedar River\nthree", "cedar river", false, None),
            Some((2, "The Cedar River".into()))
        );
        let pattern = regex::RegexBuilder::new("river_[12]=on")
            .case_insensitive(true)
            .build()
            .unwrap();
        assert_eq!(
            matching_line(
                "river_0=on\nRIVER_1=ON",
                "river_[12]=on",
                true,
                Some(&pattern)
            ),
            Some((2, "RIVER_1=ON".into()))
        );
    }

    #[test]
    fn fast_mode_is_intentionally_incomplete() {
        let file = RemoteFile {
            path: "notes/report.txt".into(),
            size: FAST_MAX_BYTES + 1,
            mod_time: String::new(),
            checksum: None,
        };
        assert!(!eligible(
            &CloudIndexConfig {
                mode: CloudIndexMode::Fast,
                ..Default::default()
            },
            &file
        ));
        assert!(eligible(
            &CloudIndexConfig::default(),
            &RemoteFile { size: 10, ..file }
        ));
    }

    #[test]
    fn fts_query_quotes_terms_and_joins_them() {
        assert_eq!(
            fts_query("The Cedar River"),
            "\"The\" AND \"Cedar\" AND \"River\""
        );
        assert_eq!(regex_anchor("river_[12]=on"), "river");
    }
}

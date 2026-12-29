use crate::config::{default_exclude_globs, default_exclude_globs_for, LimitsConfig};
use crate::index::{
    digest_source,
    recent::{Progress, Wanted},
    DigestSource, IndexManager,
};
use crate::live_args::Target;
use crate::rebuild_guard::RebuildGuardConfig;
use anyhow::{anyhow, Context, Result};
use futures::{stream, FutureExt, StreamExt};
use globset::Glob;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{BufRead, BufReader as StdBufReader, Read},
    path::{Path, PathBuf},
    process::Stdio,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::Command as TokioCommand,
    time::{timeout, Instant},
};

const MAX_BOUNDED_TEXT_READ_BYTES: usize = 1024 * 1024;

// Ripgrep uses --one-file-system, so an ancestor covers a nested root only
// when every component is on the same filesystem.
#[cfg(unix)]
fn live_root_is_covered(parent: &Path, child: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    if parent == child || !child.starts_with(parent) {
        return false;
    }
    let Ok(parent_meta) = fs::metadata(parent) else {
        return false;
    };
    child
        .ancestors()
        .take_while(|path| *path != parent)
        .all(|path| fs::metadata(path).is_ok_and(|metadata| metadata.dev() == parent_meta.dev()))
}

#[cfg(not(unix))]
fn live_root_is_covered(_parent: &Path, _child: &Path) -> bool {
    false
}

fn dedup_live_scan_roots(roots: &[PathBuf]) -> Vec<&PathBuf> {
    roots
        .iter()
        .filter(|child| {
            !roots
                .iter()
                .any(|parent| live_root_is_covered(parent, child))
        })
        .collect()
}

#[cfg(unix)]
fn colocated_hot_index_path(index_path: &Path, requested_path: &Path) -> Option<PathBuf> {
    use std::os::unix::fs::MetadataExt;

    let index_parent = index_path.parent()?;
    let index_device = fs::metadata(index_parent).ok()?.dev();
    let requested_parent = requested_path.parent().unwrap_or_else(|| Path::new("/"));
    let requested_is_colocated =
        fs::metadata(requested_parent).is_ok_and(|metadata| metadata.dev() == index_device);
    let path = if requested_is_colocated {
        requested_path.to_path_buf()
    } else {
        index_parent.join(requested_path.file_name()?)
    };
    if path == index_path || fs::symlink_metadata(&path).is_ok_and(|m| m.file_type().is_symlink()) {
        return None;
    }
    if let (Ok(a), Ok(b)) = (fs::metadata(index_path), fs::metadata(&path)) {
        if (a.dev(), a.ino()) == (b.dev(), b.ino()) {
            return None;
        }
    }
    Some(path)
}

#[cfg(not(unix))]
fn colocated_hot_index_path(_index_path: &Path, requested_path: &Path) -> Option<PathBuf> {
    Some(requested_path.to_path_buf())
}

fn rg_command() -> Option<TokioCommand> {
    #[cfg(test)]
    if let Some(path) = std::env::var_os("GREPMESH_TEST_RG_PATH") {
        return Path::new(&path).is_file().then(|| TokioCommand::new(path));
    }
    let sibling = std::env::current_exe().ok().and_then(|exe| {
        let name = if cfg!(windows) { "rg.exe" } else { "rg" };
        exe.parent().map(|parent| parent.join(name))
    });
    match sibling.filter(|path| path.is_file()) {
        Some(path) => Some(TokioCommand::new(path)),
        None => {
            let name = if cfg!(windows) { "rg.exe" } else { "rg" };
            executable_on_path(name).map(TokioCommand::new)
        }
    }
}

fn executable_on_path(name: &str) -> Option<PathBuf> {
    std::env::var_os("PATH").and_then(|path| {
        std::env::split_paths(&path).find_map(|directory| {
            let candidate = directory.join(name);
            candidate.is_file().then_some(candidate)
        })
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatchLine {
    pub line_number: usize,
    pub text: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SearchHit {
    /// Set only for live ripgrep matches. Older peers and snapshots are index-first.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub live_rg: bool,
    /// Query-relative score over already-authorized match text; not corpus statistics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score: Option<f64>,
    #[serde(default)]
    pub size: Option<u64>,
    #[serde(default)]
    pub modified_ms: Option<u64>,
    #[serde(default)]
    pub created_ms: Option<u64>,
    pub host_id: String,
    /// Original machine for a federated snapshot; host_id names the reader.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_host: Option<String>,
    pub path: String,
    pub line_number: usize,
    pub context: Vec<MatchLine>,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub column: usize,
    /// How many other files hold the same text, when the source stores it once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copies: Option<u64>,
    /// Some of those files.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub copy_paths: Vec<String>,
}

impl SearchHit {
    pub(crate) fn location(&self) -> (String, String, usize) {
        (
            self.source_host.as_ref().unwrap_or(&self.host_id).clone(),
            self.path.clone(),
            self.line_number,
        )
    }

    /// Where the typed text starts in the line, from 1.
    fn with_column(self, query: &str, mode: &SearchMode) -> Self {
        let found = match mode {
            // ripgrep uses the same engine; a pattern only it accepts points at the line.
            SearchMode::Regex => regex::Regex::new(query)
                .ok()
                .and_then(|pattern| pattern.find(&self.text).map(|found| found.start())),
            SearchMode::Ranked | SearchMode::Literal => self.text.find(query),
            SearchMode::CaseInsensitiveLiteral => self
                .text
                .to_ascii_lowercase()
                .find(&query.to_ascii_lowercase()),
        };
        Self {
            column: found.unwrap_or(0) + 1,
            ..self
        }
    }

    /// About how many bytes this hit takes in an answer.
    pub(crate) fn weight(&self) -> usize {
        let lines = self.context.iter().map(|line| 40 + line.text.len());
        let copies = self.copy_paths.iter().map(String::len);
        300 + self.path.len() + self.text.len() + lines.sum::<usize>() + copies.sum::<usize>()
    }
}

#[derive(Debug, Default)]
pub struct SearchOutcome {
    pub hits: Vec<SearchHit>,
    pub truncated: bool,
    pub partial: bool,
    pub partial_error: Option<String>,
    pub failed: bool,
}

/// Streams a candidate file through SHA-256. Fails if the file changes while it
/// is opened or hashed, so a digest always describes one stable version.
fn hash_candidate_from_disk(
    canonical_path: &Path,
    metadata: &fs::Metadata,
    size: u64,
) -> Result<(String, fs::Metadata)> {
    let mut file = fs::File::open(canonical_path)
        .with_context(|| format!("open candidate {}", canonical_path.display()))?;
    let before = file.metadata()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        anyhow::ensure!(
            before.dev() == metadata.dev() && before.ino() == metadata.ino(),
            "candidate changed while opening: {}",
            canonical_path.display()
        );
    }
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    let after = file.metadata()?;
    anyhow::ensure!(
        before.len() == after.len()
            && before.modified().ok() == after.modified().ok()
            && before.len() == size,
        "candidate changed while hashing: {}",
        canonical_path.display()
    );
    Ok((format!("{:x}", hasher.finalize()), after))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DuplicateFileHash {
    pub host_id: String,
    pub path: String,
    pub size: u64,
    pub sha256: String,
    pub allocated_bytes: Option<u64>,
    pub physical_file_id: Option<String>,
    pub hard_link_count: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DuplicateScan {
    pub files: Vec<DuplicateFileHash>,
    pub scanned_files: usize,
    pub bytes_hashed: u64,
    pub skipped_oversized: usize,
    pub skipped_unsafe_paths: usize,
    pub partial: bool,
    pub truncated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SearchMode {
    #[default]
    Ranked,
    Literal,
    Regex,
    CaseInsensitiveLiteral,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum IndexState {
    Ready,
    Building,
    Degraded,
    Corrupt,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadChunk {
    pub start_line: usize,
    pub end_line: usize,
    pub lines: Vec<MatchLine>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Location {
    pub host: String,
    pub name: String,
    pub path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DirectoryEntry {
    pub name: String,
    pub path: String,
    pub kind: String,
    pub size: Option<u64>,
    pub modified_ms: Option<u64>,
    #[serde(default)]
    pub created_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostStatus {
    #[serde(default)]
    pub roots: Vec<String>,
    #[serde(default)]
    pub index_current_path: Option<String>,
    #[serde(default)]
    pub index_db_bytes: Option<u64>,
    pub host_id: String,
    pub root: String,
    pub backend: String,
    pub file_count: usize,
    #[serde(default)]
    pub index_state: Option<IndexState>,
    #[serde(default)]
    pub index_generation: u64,
    #[serde(default)]
    pub indexed_files: usize,
    #[serde(default)]
    pub index_last_error: Option<String>,
    #[serde(default)]
    pub index_directory_activity: Vec<crate::index::IndexDirectoryActivity>,
    /// Rows answer search now; background work never withdraws this.
    #[serde(default)]
    pub index_search_ready: bool,
    #[serde(default)]
    pub index_reconciling: bool,
    #[serde(default)]
    pub search_ready: bool,
    #[serde(default)]
    pub reconciling: bool,
    #[serde(flatten)]
    pub maintenance: crate::index::MaintenanceStatus,
    #[serde(default)]
    pub pending_ocr: usize,
    /// Last successful event queue sample (normally every 60 seconds).
    #[serde(default)]
    pub pending_events: usize,
    #[serde(default)]
    pub oldest_pending_event_ms: Option<u64>,
    #[serde(default)]
    pub recovery_required: bool,
    #[serde(default)]
    pub db_bytes: Option<u64>,
    #[serde(default)]
    pub wal_bytes: Option<u64>,
    #[serde(default)]
    pub free_disk_bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostSearchState {
    Ok,
    Partial,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerHostStatus {
    pub host_id: String,
    pub ok: bool,
    #[serde(default)]
    pub state: Option<HostSearchState>,
    pub error: Option<String>,
}

impl PerHostStatus {
    pub fn complete(host_id: impl Into<String>) -> Self {
        Self {
            host_id: host_id.into(),
            ok: true,
            state: Some(HostSearchState::Ok),
            error: None,
        }
    }

    pub fn partial(host_id: impl Into<String>, error: impl Into<String>) -> Self {
        Self {
            host_id: host_id.into(),
            ok: false,
            state: Some(HostSearchState::Partial),
            error: Some(error.into()),
        }
    }

    pub fn failed(host_id: impl Into<String>, error: impl Into<String>) -> Self {
        Self {
            host_id: host_id.into(),
            ok: false,
            state: Some(HostSearchState::Failed),
            error: Some(error.into()),
        }
    }

    pub fn normalize_legacy(mut self, response_partial: bool) -> Self {
        if self.state.is_none() {
            self.state = Some(if self.ok {
                HostSearchState::Ok
            } else if response_partial {
                HostSearchState::Partial
            } else {
                HostSearchState::Failed
            });
        }
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResponse<T> {
    pub request_id: String,
    pub origin_host: String,
    pub hop_count: u8,
    pub host_id: String,
    pub partial: bool,
    pub truncated: bool,
    pub results: Vec<T>,
    pub host_status: Vec<PerHostStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_host: Option<String>,
    pub request_id: String,
    pub origin_host: String,
    pub hop_count: u8,
    pub host_id: String,
    pub target_host_id: String,
    pub partial: bool,
    pub truncated: bool,
    pub path: String,
    pub start_line: usize,
    pub end_line: usize,
    pub chunks: Vec<ReadChunk>,
    pub host_status: Vec<PerHostStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusResponse {
    pub request_id: String,
    pub origin_host: String,
    pub hop_count: u8,
    pub host_id: String,
    pub partial: bool,
    pub host_status: Vec<PerHostStatus>,
    pub local: HostStatus,
    #[serde(default)]
    pub nodes: Vec<HostStatus>,
    pub topology: crate::topology::TopologyStatus,
}

#[derive(Clone)]
pub struct LocalBackend {
    pub host_id: String,
    pub root: PathBuf,
    pub root_paths: BTreeMap<String, Vec<PathBuf>>,
    pub limits: LimitsConfig,
    pub exclude_globs: Vec<String>,
    pub index: IndexManager,
    pub remote_index: Option<crate::remote_index::RemoteIndexStore>,
    pub cloud_index: Option<std::sync::Arc<crate::cloud_index::CloudIndex>>,
}

impl LocalBackend {
    pub fn new(host_id: impl Into<String>, root: impl Into<PathBuf>, limits: LimitsConfig) -> Self {
        let root = root.into();
        let mut root_paths = BTreeMap::new();
        root_paths.insert("local".to_string(), vec![root.clone()]);
        let excludes = default_exclude_globs();
        let index = IndexManager::start_with_guard(
            root_paths.clone(),
            excludes.clone(),
            limits.max_file_bytes,
            limits.full_rebuild_min_interval_ms,
            RebuildGuardConfig {
                min_free_percent: limits.full_rebuild_min_free_percent,
                max_io_pressure_percent: limits.full_rebuild_max_io_pressure_percent,
            },
            limits.index_activity.clone(),
            None,
            crate::config::SttConfig::default(),
            crate::config::OcrConfig::default(),
        );
        Self {
            host_id: host_id.into(),
            root,
            root_paths,
            limits,
            exclude_globs: excludes,
            index,
            remote_index: None,
            cloud_index: None,
        }
    }

    pub fn from_config(
        host_id: impl Into<String>,
        root: impl Into<PathBuf>,
        limits: LimitsConfig,
        roots: BTreeMap<String, Vec<PathBuf>>,
        exclude_globs: Vec<String>,
        index_path: Option<PathBuf>,
    ) -> Self {
        Self::from_config_with_ingestion(
            host_id,
            root,
            limits,
            roots,
            exclude_globs,
            index_path,
            crate::config::SttConfig::default(),
            crate::config::OcrConfig::default(),
        )
    }

    pub fn from_config_with_ingestion(
        host_id: impl Into<String>,
        root: impl Into<PathBuf>,
        limits: LimitsConfig,
        roots: BTreeMap<String, Vec<PathBuf>>,
        exclude_globs: Vec<String>,
        index_path: Option<PathBuf>,
        stt: crate::config::SttConfig,
        ocr: crate::config::OcrConfig,
    ) -> Self {
        Self::from_config_with_ingestion_and_index_secret_files(
            host_id,
            root,
            limits,
            roots,
            exclude_globs,
            index_path,
            stt,
            ocr,
            false,
        )
    }

    pub fn from_config_with_ingestion_and_index_secret_files(
        host_id: impl Into<String>,
        root: impl Into<PathBuf>,
        limits: LimitsConfig,
        roots: BTreeMap<String, Vec<PathBuf>>,
        exclude_globs: Vec<String>,
        index_path: Option<PathBuf>,
        stt: crate::config::SttConfig,
        ocr: crate::config::OcrConfig,
        index_secret_files: bool,
    ) -> Self {
        let root = root.into();
        let mut root_paths = roots
            .into_iter()
            .filter(|(_, paths)| !paths.is_empty())
            .collect::<BTreeMap<_, _>>();
        root_paths.insert("local".to_string(), vec![root.clone()]);
        let mut excludes = default_exclude_globs_for(index_secret_files);
        let mut limits = limits;
        let own = [exclude_globs, limits.index_activity.exclude_globs.clone()].concat();
        limits
            .search_live_exclude_globs
            .extend(crate::secret_search::own_credential_globs(&own));
        excludes.extend(own);
        excludes.sort();
        excludes.dedup();
        let primary_index_path = index_path.clone();
        let mut index = match index_path {
            Some(index_path) => IndexManager::start_with_guard(
                root_paths
                    .iter()
                    .filter(|(name, _)| {
                        limits.index_activity.indexed_roots.is_empty()
                            || limits.index_activity.indexed_roots.contains(name)
                    })
                    .map(|(name, paths)| (name.clone(), paths.clone()))
                    .collect(),
                excludes.clone(),
                limits.max_file_bytes,
                limits.full_rebuild_min_interval_ms,
                RebuildGuardConfig {
                    min_free_percent: limits.full_rebuild_min_free_percent,
                    max_io_pressure_percent: limits.full_rebuild_max_io_pressure_percent,
                },
                limits.index_activity.clone(),
                Some(index_path),
                stt,
                ocr,
            ),
            None => IndexManager::disabled(),
        };
        let hot_index_path = limits.hot_index_path.as_deref().and_then(|requested| {
            let Some(primary) = primary_index_path.as_deref() else {
                tracing::warn!(
                    requested = %requested.display(),
                    "hot index disabled because the primary index is disabled"
                );
                return None;
            };
            let Some(path) = colocated_hot_index_path(primary, requested) else {
                tracing::warn!(
                    requested = %requested.display(),
                    primary = %primary.display(),
                    "hot index disabled because primary index storage is unavailable"
                );
                return None;
            };
            if path != requested {
                tracing::warn!(
                    requested = %requested.display(),
                    resolved = %path.display(),
                    primary = %primary.display(),
                    "hot index moved beside primary index to avoid SSD writes"
                );
            }
            Some(path)
        });
        if let Some(path) = hot_index_path {
            let hot_roots = root_paths
                .iter()
                .filter(|(name, _)| limits.hot_index_roots.contains(name))
                .map(|(name, paths)| (name.clone(), paths.clone()))
                .collect::<BTreeMap<_, _>>();
            if !hot_roots.is_empty() {
                index.set_hot_index(IndexManager::start(
                    hot_roots,
                    excludes.clone(),
                    limits.max_file_bytes,
                    limits.full_rebuild_min_interval_ms,
                    limits.index_activity.clone(),
                    Some(path),
                    crate::config::SttConfig::default(),
                    crate::config::OcrConfig {
                        enabled: false,
                        ..Default::default()
                    },
                ));
            }
        }
        Self {
            host_id: host_id.into(),
            root,
            root_paths,
            limits,
            exclude_globs: excludes,
            index,
            remote_index: None,
            cloud_index: None,
        }
    }

    pub fn with_remote_index_store(mut self, store: crate::remote_index::RemoteIndexStore) -> Self {
        self.remote_index = Some(store);
        self
    }

    pub fn with_cloud_index(
        mut self,
        index: std::sync::Arc<crate::cloud_index::CloudIndex>,
    ) -> Self {
        self.cloud_index = Some(index);
        self
    }

    pub fn with_excludes(mut self, excludes: Vec<String>) -> Self {
        self.exclude_globs.extend(excludes);
        self.exclude_globs.sort();
        self.exclude_globs.dedup();
        self.index = IndexManager::start_with_guard(
            self.root_paths.clone(),
            self.exclude_globs.clone(),
            self.limits.max_file_bytes,
            self.limits.full_rebuild_min_interval_ms,
            RebuildGuardConfig {
                min_free_percent: self.limits.full_rebuild_min_free_percent,
                max_io_pressure_percent: self.limits.full_rebuild_max_io_pressure_percent,
            },
            self.limits.index_activity.clone(),
            None,
            crate::config::SttConfig::default(),
            crate::config::OcrConfig::default(),
        );
        self
    }

    pub fn with_named_roots(mut self, roots: BTreeMap<String, Vec<PathBuf>>) -> Self {
        let mut configured = BTreeMap::new();
        for (name, paths) in roots {
            let paths = paths
                .into_iter()
                .filter(|path| path.is_absolute())
                .collect::<Vec<_>>();
            if !paths.is_empty() {
                configured.insert(name, paths);
            }
        }
        configured.insert("local".to_string(), vec![self.root.clone()]);
        self.root_paths = configured;
        self.index = IndexManager::start_with_guard(
            self.root_paths.clone(),
            self.exclude_globs.clone(),
            self.limits.max_file_bytes,
            self.limits.full_rebuild_min_interval_ms,
            RebuildGuardConfig {
                min_free_percent: self.limits.full_rebuild_min_free_percent,
                max_io_pressure_percent: self.limits.full_rebuild_max_io_pressure_percent,
            },
            self.limits.index_activity.clone(),
            None,
            crate::config::SttConfig::default(),
            crate::config::OcrConfig::default(),
        );
        self
    }

    pub fn status(&self) -> Result<HostStatus> {
        let index = self.index.status();
        Ok(HostStatus {
            roots: self
                .root_paths
                .values()
                .flatten()
                .map(|p| p.display().to_string())
                .collect(),
            index_current_path: index.current_path,
            index_db_bytes: self.index.database_bytes(),
            host_id: self.host_id.clone(),
            root: self.root.display().to_string(),
            backend: if self.index.is_enabled() {
                "indexed+rg-fallback"
            } else {
                "rg"
            }
            .to_string(),
            file_count: index.indexed_files,
            index_state: Some(index.state),
            index_generation: index.generation,
            indexed_files: index.indexed_files,
            index_last_error: index.last_error,
            index_directory_activity: index.directory_activity,
            index_search_ready: index.search_ready,
            index_reconciling: index.reconciling,
            search_ready: index.search_ready,
            reconciling: index.reconciling,
            maintenance: index.maintenance,
            pending_ocr: index.pending_ocr,
            pending_events: index.pending_events,
            oldest_pending_event_ms: index.oldest_pending_event_ms,
            recovery_required: index.recovery_required,
            db_bytes: index.db_bytes,
            wal_bytes: index.wal_bytes,
            free_disk_bytes: index.free_disk_bytes,
        })
    }

    pub fn list_locations(&self) -> Vec<Location> {
        let mut locations = self
            .root_paths
            .iter()
            .flat_map(|(name, paths)| {
                paths.iter().map(|path| Location {
                    host: self.host_id.clone(),
                    name: name.clone(),
                    path: path.display().to_string(),
                })
            })
            .collect::<Vec<_>>();
        if let Some(index) = &self.cloud_index {
            locations.extend(index.locations().map(|(name, path)| Location {
                host: self.host_id.clone(),
                name: name.to_owned(),
                path,
            }));
        }
        locations
    }

    pub(crate) fn is_cloud_path(&self, path: &Path) -> bool {
        self.cloud_index
            .as_ref()
            .is_some_and(|index| index.is_cloud_path(path))
    }

    pub fn list_directory(&self, path: &Path) -> Result<Vec<DirectoryEntry>> {
        let exclusions = CompiledExclusions::new(&self.exclude_globs);
        let roots = self
            .root_paths
            .values()
            .flatten()
            .filter_map(|root| fs::canonicalize(root).ok())
            .collect::<Vec<_>>();
        let path = fs::canonicalize(path)
            .with_context(|| format!("resolve directory {}", path.display()))?;
        if !roots.iter().any(|root| path.starts_with(root)) {
            return Err(anyhow!(
                "path {} is outside configured roots",
                path.display()
            ));
        }
        if exclusions.excludes(&path, &roots) {
            return Err(anyhow!("path {} is excluded", path.display()));
        }
        if !path.is_dir() {
            return Err(anyhow!("path {} is not a directory", path.display()));
        }

        let mut entries = Vec::new();
        for entry in
            fs::read_dir(&path).with_context(|| format!("list directory {}", path.display()))?
        {
            let Ok(entry) = entry else { continue };
            let Ok(entry_path) = fs::canonicalize(entry.path()) else {
                continue;
            };
            if !roots.iter().any(|root| entry_path.starts_with(root))
                || exclusions.excludes(&entry_path, &roots)
            {
                continue;
            }
            let Ok(metadata) = fs::metadata(&entry_path) else {
                continue;
            };
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            let kind = if metadata.is_dir() {
                "directory"
            } else if metadata.is_file() {
                "file"
            } else {
                "other"
            };
            let modified_ms = metadata
                .modified()
                .ok()
                .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .and_then(|duration| u64::try_from(duration.as_millis()).ok());
            entries.push(DirectoryEntry {
                name,
                path: entry_path.display().to_string(),
                kind: kind.to_string(),
                size: metadata.is_file().then_some(metadata.len()),
                modified_ms,
                created_ms: metadata
                    .created()
                    .ok()
                    .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                    .and_then(|duration| u64::try_from(duration.as_millis()).ok()),
            });
        }
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    }

    pub(crate) fn selected_ranked_roots(&self, names: &[String]) -> Result<Vec<PathBuf>> {
        if names.is_empty() {
            return self.admit_roots(&self.default_search_roots(), false);
        }
        let mut roots = Vec::new();
        for name in names {
            if let Some(paths) = self.root_paths.get(name) {
                roots.extend(paths.iter().cloned());
            } else {
                let requested = fs::canonicalize(name)
                    .map_err(|_| anyhow::anyhow!("unknown ranked search root"))?;
                anyhow::ensure!(
                    self.root_paths
                        .values()
                        .flatten()
                        .any(|root| requested.starts_with(root)),
                    "ranked search root is outside configured roots"
                );
                roots.push(requested);
            }
        }
        roots.sort();
        roots.dedup();
        self.admit_roots(&roots, true)
    }

    // Default searches fail open: excluded roots are skipped. An explicit
    // request fails closed only when every requested root is excluded.
    fn admit_roots(&self, requested: &[PathBuf], explicit: bool) -> Result<Vec<PathBuf>> {
        let admitted = admissible_roots(
            requested,
            self.root_paths.get("owner").map(Vec::as_slice),
            &self.exclude_globs,
        );
        anyhow::ensure!(
            !rejects_explicit_roots(explicit, requested, &admitted),
            "path is excluded"
        );
        Ok(admitted)
    }

    fn selected_roots(&self, names: &[String]) -> Result<Vec<PathBuf>> {
        let mut roots = self.default_search_roots();
        if !names.is_empty() {
            roots.clear();
            for name in names {
                let paths = if let Some(paths) = self.root_paths.get(name) {
                    paths.clone()
                } else {
                    let requested = Path::new(name);
                    let requested = fs::canonicalize(requested)
                        .map_err(|_| anyhow::anyhow!("unknown search root"))?;
                    let allowed = self
                        .root_paths
                        .values()
                        .flatten()
                        .filter_map(|path| fs::canonicalize(path).ok())
                        .any(|path| requested.starts_with(path));
                    if !allowed {
                        anyhow::bail!("search root is outside configured roots");
                    }
                    vec![requested]
                };
                roots.extend(paths);
            }
        }
        roots.sort();
        roots.dedup();
        if roots.is_empty() {
            roots.push(self.root.clone());
        }
        anyhow::ensure!(
            !roots.iter().any(|p| p == Path::new("/")) || !self.root_paths.contains_key("owner"),
            "select a directory below / for live search"
        );
        self.admit_roots(&roots, !names.is_empty())
    }

    fn default_search_roots(&self) -> Vec<PathBuf> {
        let mut roots = self
            .root_paths
            .iter()
            .filter(|(name, _)| !matches!(name.as_str(), "local" | "owner"))
            .flat_map(|(_, paths)| paths.iter().cloned())
            .collect::<Vec<_>>();
        roots.sort();
        roots.dedup();
        if roots.is_empty() {
            roots.push(self.root.clone());
        }
        roots
    }

    pub async fn search_text(
        &self,
        query: &str,
        limit: usize,
        context_lines: usize,
        mode: SearchMode,
        path_globs: Vec<String>,
        root_names: Vec<String>,
    ) -> Result<Vec<SearchHit>> {
        Ok(self
            .search_text_bounded(query, limit, context_lines, mode, path_globs, root_names)
            .await?
            .hits)
    }

    pub async fn search_text_bounded(
        &self,
        query: &str,
        limit: usize,
        context_lines: usize,
        mode: SearchMode,
        path_globs: Vec<String>,
        root_names: Vec<String>,
    ) -> Result<SearchOutcome> {
        self.search_text_parallel(
            query,
            limit,
            limit,
            context_lines,
            mode,
            path_globs,
            root_names,
            Duration::from_millis(self.limits.overall_timeout_ms),
            None,
        )
        .await
    }

    pub(crate) async fn search_text_parallel(
        &self,
        query: &str,
        limit: usize,
        live_limit: usize,
        context_lines: usize,
        mode: SearchMode,
        path_globs: Vec<String>,
        root_names: Vec<String>,
        overall_timeout: Duration,
        read_roots: Option<Vec<String>>,
    ) -> Result<SearchOutcome> {
        self.search_text_parallel_streaming(
            query,
            limit,
            live_limit,
            context_lines,
            mode,
            path_globs,
            root_names,
            overall_timeout,
            read_roots,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn search_text_parallel_streaming(
        &self,
        query: &str,
        limit: usize,
        live_limit: usize,
        context_lines: usize,
        mode: SearchMode,
        path_globs: Vec<String>,
        root_names: Vec<String>,
        overall_timeout: Duration,
        read_roots: Option<Vec<String>>,
        publish: Option<std::sync::Arc<dyn Fn(Vec<SearchHit>, bool) + Send + Sync>>,
    ) -> Result<SearchOutcome> {
        let budget = if publish.is_some() {
            overall_timeout
        } else {
            overall_timeout.min(Duration::from_millis(self.limits.search_budget_ms))
        };
        let deadline = Instant::now() + budget;
        let index_budget = if publish.is_some() {
            Duration::from_millis(self.limits.search_index_lane_timeout_ms)
        } else {
            Duration::from_millis(self.limits.search_budget_ms)
        }
        .min(budget);
        let index_deadline = Instant::now() + index_budget;
        // Reading stops a little earlier, so that the places found so far still arrive.
        let index_reading = index_deadline - (index_budget / 10).min(Duration::from_secs(2));
        let explicitly_scoped = !root_names.is_empty();
        let snapshot_mode = match mode {
            SearchMode::Ranked => SearchMode::Literal,
            ref other => other.clone(),
        };
        let remote_index_only = query.chars().count() >= 3
            && !matches!(mode, SearchMode::Regex)
            && self
                .remote_index
                .as_ref()
                .is_some_and(|store| store.owns_requested_roots(&root_names));
        let cloud_only = self.cloud_index.as_ref().is_some_and(|index| {
            !root_names.is_empty() && root_names.iter().all(|root| index.is_remote_root(root))
        });
        // Root-only files answer a caller with verified roots, for a search of the whole host.
        #[cfg(unix)]
        let places_roots = read_roots.clone().filter(|_| !explicitly_scoped);
        let mut roots = match self.selected_roots(&root_names) {
            Ok(roots) => roots,
            Err(_) if remote_index_only || cloud_only => Vec::new(),
            Err(error) => return Err(error),
        };
        if let Some(allowed) = read_roots.as_ref() {
            let allowed = allowed.iter().map(PathBuf::from).collect::<Vec<_>>();
            roots = roots
                .into_iter()
                .flat_map(|root| {
                    let narrower = allowed
                        .iter()
                        .filter(|candidate| candidate.starts_with(&root))
                        .cloned()
                        .collect::<Vec<_>>();
                    if !narrower.is_empty() {
                        narrower
                    } else if allowed.iter().any(|candidate| root.starts_with(candidate)) {
                        vec![root]
                    } else {
                        Vec::new()
                    }
                })
                .collect();
        }
        // Delegated roots may be symlinks when their canonical target remains
        // inside a configured root. Unresolvable roots are skipped and reported
        // by the normal partial-result path instead of rejecting the request.
        let mut configured = self.default_search_roots();
        if let Some(extra) = self.root_paths.get("owner") {
            configured.extend(extra.iter().cloned());
        }
        let permitted = read_roots
            .as_ref()
            .map(|roots| roots.iter().map(PathBuf::from).collect::<Vec<_>>());
        let mut resolved_roots = Vec::with_capacity(roots.len());
        let mut unresolved_roots = false;
        for root in roots {
            match fs::canonicalize(&root) {
                Ok(canonical)
                    if resolves_within(&canonical, &configured)
                        && permitted
                            .as_ref()
                            .is_none_or(|allowed| resolves_within(&canonical, allowed)) =>
                {
                    resolved_roots.push(canonical)
                }
                Ok(_) => {
                    anyhow::bail!("resolved search root is outside configured or delegated roots")
                }
                Err(error) => {
                    unresolved_roots = true;
                    tracing::warn!(root = %root.display(), %error, "skipping unresolvable delegated search root");
                    if root_names.is_empty() && read_roots.is_none() {
                        resolved_roots.push(root);
                    }
                }
            }
        }
        roots = resolved_roots;
        let exclusions = CompiledExclusions::new(&self.exclude_globs);
        roots.retain(|root| !excluded_path(root, &configured, &exclusions));
        roots.sort();
        roots.dedup();
        // A regular-file root is already canonical and authorized. Apply its
        // path filter before any index or live lane; an empty relative path
        // would otherwise cause a filename exclusion to miss the selected file.
        let mut selected = Vec::with_capacity(roots.len());
        for root in roots {
            if !root.is_file() || wanted_explicit_file(&root, &path_globs, &self.exclude_globs)? {
                selected.push(root);
            }
        }
        let roots = selected;
        let remote_relevant = self.remote_index.as_ref().is_some_and(|store| {
            !explicitly_scoped || remote_index_only || store.overlaps_local_roots(&roots)
        });
        let cloud_relevant = self
            .cloud_index
            .as_ref()
            .is_some_and(|index| !explicitly_scoped || cloud_only);
        let mut pages = stream::FuturesUnordered::new();
        let ranked = matches!(mode, SearchMode::Ranked)
            && self.index.has_search_index()
            && crate::ranked::query_terms(query).is_ok();
        let mut ranked_page = if ranked && !roots.is_empty() {
            let request = crate::ranked::RankedRequest {
                query: query.into(),
                roots: root_names.clone(),
                read_roots: roots
                    .iter()
                    .map(|path| path.display().to_string())
                    .collect(),
                path_globs: path_globs.clone(),
                limit,
                context_lines,
                overall_timeout: index_budget,
            };
            Some(
                async move {
                    let ranked = self.ranked_search_bounded(request).await?;
                    let hits = ranked
                        .hits
                        .into_iter()
                        .map(|hit| SearchHit {
                            host_id: hit.host_id,
                            path: hit.path,
                            line_number: hit.line_number,
                            context: hit
                                .text
                                .lines()
                                .enumerate()
                                .map(|(offset, text)| MatchLine {
                                    line_number: hit.start_line + offset,
                                    text: text.to_owned(),
                                })
                                .collect(),
                            text: hit.text,
                            score: Some(hit.score),
                            column: 1,
                            ..Default::default()
                        })
                        .collect();
                    Ok::<_, anyhow::Error>(SearchOutcome {
                        hits,
                        truncated: ranked.truncated,
                        partial: ranked.partial,
                        partial_error: ranked
                            .warnings
                            .into_iter()
                            .next()
                            .filter(|_| ranked.partial),
                        failed: false,
                    })
                }
                .boxed(),
            )
        } else {
            None
        };
        let mut literal_pages = Vec::new();
        let mut literal_indexes = vec![(self.index.clone(), roots.clone())];
        if let Some(hot) = self.index.hot_index() {
            let hot_roots = self
                .limits
                .hot_index_roots
                .iter()
                .filter_map(|name| self.root_paths.get(name))
                .flatten()
                .filter_map(|path| fs::canonicalize(path).ok())
                .flat_map(|hot_root| {
                    roots.iter().filter_map(move |root| {
                        if hot_root.starts_with(root) {
                            Some(hot_root.clone())
                        } else if root.starts_with(&hot_root) {
                            Some(root.clone())
                        } else {
                            None
                        }
                    })
                })
                .collect();
            literal_indexes.insert(0, (hot, hot_roots));
        }
        for (search_index, search_roots) in literal_indexes {
            if search_index.has_search_index() && !matches!(mode, SearchMode::Regex) {
                for root in &search_roots {
                    let mut backend = self.clone();
                    backend.index = search_index.clone();
                    let root = root.clone();
                    let query = query.to_owned();
                    let globs = path_globs.clone();
                    let case_sensitive = !matches!(mode, SearchMode::CaseInsensitiveLiteral);
                    let column_mode = mode.clone();
                    literal_pages.push(
                        async move {
                            tokio::task::spawn_blocking(move || {
                                let page = backend
                                    .index
                                    .search_text_hits_filtered_until(
                                        &query,
                                        &root,
                                        limit,
                                        context_lines,
                                        case_sensitive,
                                        &globs,
                                        &backend.exclude_globs,
                                        index_reading.into_std(),
                                    )
                                    .map_err(|e| anyhow!("indexed search unavailable: {e}"))?;
                                let Some(page) = page else {
                                    return Ok(SearchOutcome::default());
                                };
                                let hits = page
                                    .hits
                                    .into_iter()
                                    .map(|hit| SearchHit {
                                        host_id: backend.host_id.clone(),
                                        path: hit.path.display().to_string(),
                                        line_number: hit.line_number,
                                        text: hit
                                            .context
                                            .iter()
                                            .find(|(line, _)| *line == hit.line_number)
                                            .map(|(_, text)| text.clone())
                                            .unwrap_or_default(),
                                        context: hit
                                            .context
                                            .into_iter()
                                            .map(|(line_number, text)| MatchLine {
                                                line_number,
                                                text,
                                            })
                                            .collect(),
                                        ..Default::default()
                                    })
                                    .map(|hit| hit.with_column(&query, &column_mode))
                                    .collect();
                                Ok(SearchOutcome {
                                    hits,
                                    truncated: page.truncated,
                                    partial: page.problem.is_some(),
                                    partial_error: page.problem,
                                    ..Default::default()
                                })
                            })
                            .await?
                        }
                        .boxed(),
                    );
                }
            }
        }
        // A ready ranked shard does not imply that it covers every local root.
        // Publish literal index pages independently, without waiting for ranking.
        pages.extend(literal_pages.drain(..));
        if let Some(store) = self
            .remote_index
            .clone()
            .filter(|_| remote_relevant && !matches!(mode, SearchMode::Regex))
        {
            let query = query.to_owned();
            let globs = path_globs.clone();
            let remote_mode = snapshot_mode.clone();
            pages.push(
                async move {
                    let hits = tokio::task::spawn_blocking(move || match read_roots {
                        Some(allowed) => store.search_filtered_authorized(
                            &query,
                            limit,
                            &remote_mode,
                            &globs,
                            &allowed,
                        ),
                        None => store.search_filtered(&query, limit, &remote_mode, &globs),
                    })
                    .await??;
                    Ok(SearchOutcome {
                        hits,
                        ..Default::default()
                    })
                }
                .boxed(),
            );
        }
        if let Some(index) = self.cloud_index.clone().filter(|_| cloud_relevant) {
            let query = query.to_owned();
            let globs = path_globs.clone();
            let selected_roots = root_names.clone();
            let selected_mode = snapshot_mode.clone();
            pages.push(
                async move {
                    let result = tokio::task::spawn_blocking(move || {
                        index.search(
                            &query,
                            limit,
                            context_lines,
                            &selected_mode,
                            &globs,
                            &selected_roots,
                            index_deadline.into(),
                        )
                    })
                    .await??;
                    Ok(result)
                }
                .boxed(),
            );
        }

        let (sender, mut received) = tokio::sync::mpsc::channel(16);
        let mut live_excludes = crate::secret_search::live_exclude_globs(&self.exclude_globs);
        live_excludes.extend(self.limits.search_live_exclude_globs.iter().cloned());
        // Relative path globs can have different meaning for each root.
        let scan_roots = if self.limits.search_live_deduplicate_roots && path_globs.is_empty() {
            dedup_live_scan_roots(&roots)
        } else {
            roots.iter().collect()
        };
        let (file_roots, scan_roots): (Vec<_>, Vec<_>) =
            scan_roots.into_iter().partition(|root| root.is_file());
        let mut pending_scans = Vec::new();
        #[cfg(unix)]
        if let (Some(socket), Some(question), Some(places_roots)) = (
            self.limits.search_places_socket.as_deref(),
            crate::places::question(query, &mode, &path_globs),
            places_roots,
        ) {
            let scan = self.root_only_places(socket, question, places_roots, sender.clone());
            pending_scans.push(scan.boxed());
        }
        let lane_end = || {
            deadline.min(
                Instant::now() + Duration::from_millis(self.limits.search_live_lane_timeout_ms),
            )
        };
        if !scan_roots.is_empty() {
            pending_scans.push(
                self.scan_recent_changes(
                    query,
                    context_lines,
                    &mode,
                    &scan_roots,
                    &path_globs,
                    &live_excludes,
                    lane_end(),
                    sender.clone(),
                )
                .boxed(),
            );
        }
        for file in file_roots {
            pending_scans.push(
                self.scan_selected_file(
                    file,
                    query,
                    context_lines,
                    &mode,
                    &path_globs,
                    &live_excludes,
                    lane_end(),
                    sender.clone(),
                )
                .boxed(),
            );
        }
        for (root, target) in scan_order(&scan_roots) {
            // A slow root must not consume the whole mesh search budget while
            // other configured roots still have useful indexed/live results.
            let sender = sender.clone();
            let mode = &mode;
            let path_globs = &path_globs;
            let live_excludes = &live_excludes;
            let scan = async move {
                search_text_impl(
                    &self.host_id,
                    root,
                    query,
                    context_lines,
                    mode,
                    path_globs,
                    live_excludes,
                    target,
                    self.limits.search_live_threads,
                    self.limits.max_file_bytes,
                    self.limits.search_live_output_bytes,
                    deadline.min(
                        Instant::now()
                            + Duration::from_millis(self.limits.search_live_lane_timeout_ms),
                    ),
                    sender,
                )
                .await
            };
            pending_scans.push(scan.boxed());
        }
        let scans = stream::iter(pending_scans).buffer_unordered(4);
        let mut scans = (!roots.is_empty()).then_some(scans);
        let mut indexed = BTreeMap::new();
        let mut live = BTreeMap::new();
        let mut result = SearchOutcome::default();
        let mut errors = BTreeSet::new();
        let mut index_errors = BTreeSet::new();
        let mut index_done = false;
        loop {
            if !index_done && pages.is_empty() && ranked_page.is_none() {
                index_done = true;
                if let Some(publish) = &publish {
                    publish(Vec::new(), true);
                }
            }
            if indexed.len() + live.len() >= live_limit && scans.is_some() {
                // Dropping in-flight scan futures kills their children via kill_on_drop.
                drop(scans.take());
                result.truncated = true;
            }
            if scans.is_none() && pages.is_empty() && ranked_page.is_none() {
                break;
            }
            let (is_index, page): (bool, Result<SearchOutcome>) = tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => {
                    while let Ok(hit) = received.try_recv() {
                        let key = hit.location();
                        if !indexed.contains_key(&key) && !live.contains_key(&key) {
                            if let Some(publish) = &publish { publish(vec![hit.clone()], false); }
                            live.insert(key, hit);
                        }
                    }
                    errors.insert(if scans.is_some() { "live rg search timed out" } else { "index search timed out" }.to_string());
                    break;
                }
                _ = tokio::time::sleep_until(index_deadline), if !index_done => {
                    pages.clear();
                    ranked_page.take();
                    index_errors.insert("index search timed out".to_string());
                    continue;
                }
                ranked = async { ranked_page.as_mut().unwrap().await }, if ranked_page.is_some() => {
                    ranked_page.take();
                    (true, ranked)
                }
                Some(page) = pages.next(), if !pages.is_empty() => (true, page),
                Some(hit) = received.recv(), if scans.is_some() => {
                    let key = hit.location();
                    if !indexed.contains_key(&key) && !live.contains_key(&key) {
                        if let Some(publish) = &publish { publish(vec![hit.clone()], false); }
                        live.insert(key, hit);
                    }
                    continue;
                }
                scan = async { scans.as_mut().unwrap().next().await }, if scans.is_some() => match scan {
                    Some(scan) => (false, scan),
                    None => {
                        // The last scan can enqueue a line and finish in the same poll.
                        while let Ok(hit) = received.try_recv() {
                            let key = hit.location();
                            if !indexed.contains_key(&key) && !live.contains_key(&key) {
                                if let Some(publish) = &publish { publish(vec![hit.clone()], false); }
                                live.insert(key, hit);
                            }
                        }
                        scans.take();
                        continue;
                    }
                },
            };
            match page {
                Ok(page) => {
                    if let Some(publish) = &publish {
                        if !page.hits.is_empty() {
                            publish(page.hits.clone(), false);
                        }
                    }
                    result.truncated |= page.truncated;
                    result.failed |= page.failed;
                    if page.partial {
                        let destination = if is_index {
                            &mut index_errors
                        } else {
                            &mut errors
                        };
                        destination.insert(
                            page.partial_error
                                .unwrap_or_else(|| "partial search".into()),
                        );
                    }
                    for hit in page.hits {
                        let key = hit.location();
                        live.remove(&key);
                        indexed.entry(key).or_insert(hit);
                    }
                }
                Err(error) => {
                    let message = error.to_string();
                    result.failed |= !is_index;
                    if message.contains("regex parse error:")
                        || message.contains("error parsing glob")
                    {
                        return Err(error);
                    }
                    if is_index {
                        index_errors.insert(message);
                    } else {
                        errors.insert(message);
                    }
                }
            }
        }
        result.hits.extend(indexed.into_values());
        result.hits.extend(live.into_values());
        result.truncated |= result.hits.len() > limit;
        result.hits.truncate(limit);
        if unresolved_roots {
            errors.insert("one delegated search root could not be resolved and was skipped".into());
        }
        errors.extend(index_errors);
        result.failed |= result.hits.is_empty() && unresolved_roots && !errors.is_empty();
        result.partial = !errors.is_empty();
        if result.partial {
            result.partial_error = Some(errors.into_iter().collect::<Vec<_>>().join(", "));
        }
        self.enrich_search_metadata(&mut result.hits);
        Ok(result)
    }

    /// Search a selected regular file directly instead of using it as rg's
    /// working directory. The file selection was already authorized.
    #[allow(clippy::too_many_arguments)]
    async fn scan_selected_file(
        &self,
        file: &Path,
        query: &str,
        context_lines: usize,
        mode: &SearchMode,
        path_globs: &[String],
        exclude_globs: &[String],
        deadline: Instant,
        sender: tokio::sync::mpsc::Sender<SearchHit>,
    ) -> Result<SearchOutcome> {
        let parent = file.parent().context("selected file has no parent")?;
        if !wanted_explicit_file(file, path_globs, exclude_globs)? {
            return Ok(SearchOutcome::default());
        }
        let metadata = fs::symlink_metadata(file).context("read selected file metadata")?;
        anyhow::ensure!(
            metadata.is_file(),
            "selected root is no longer a regular file"
        );
        anyhow::ensure!(
            metadata.len() <= self.limits.max_file_bytes,
            "selected file exceeds the live search size limit"
        );
        let path = file.to_str().context("selected file path is not UTF-8")?;
        search_text_impl(
            &self.host_id,
            parent,
            query,
            context_lines,
            mode,
            &[],
            &[],
            Target::ExactFile(path.to_owned()),
            self.limits.search_live_threads,
            self.limits.max_file_bytes,
            self.limits.search_live_output_bytes,
            deadline,
            sender,
        )
        .await
    }

    /// Files that changed and are not in the index yet, newest first.
    #[allow(clippy::too_many_arguments)]
    async fn scan_recent_changes(
        &self,
        query: &str,
        context_lines: usize,
        mode: &SearchMode,
        roots: &[&PathBuf],
        path_globs: &[String],
        exclude_globs: &[String],
        deadline: Instant,
        sender: tokio::sync::mpsc::Sender<SearchHit>,
    ) -> Result<SearchOutcome> {
        let wanted = Wanted::new(roots, path_globs, exclude_globs).map_err(|e| anyhow!(e))?;
        let wanted = std::sync::Arc::new(wanted);
        let mut progress = Progress::default();
        loop {
            let index = self.index.clone();
            let wanted = wanted.clone();
            let page = tokio::task::spawn_blocking(move || {
                index.recent_changes(&wanted, progress, deadline)
            })
            .await?;
            let (files, next) = page.map_err(|e| anyhow!("changed files were not read: {e}"))?;
            for files in files.chunks(NAMED_FILES) {
                search_text_impl(
                    &self.host_id,
                    Path::new("/"),
                    query,
                    context_lines,
                    mode,
                    &[],
                    &[],
                    Target::Files(files.to_vec()),
                    self.limits.search_live_threads,
                    self.limits.max_file_bytes,
                    self.limits.search_live_output_bytes,
                    deadline,
                    sender.clone(),
                )
                .await?;
            }
            let Some(next) = next else {
                return Ok(SearchOutcome::default());
            };
            progress = next;
        }
    }

    /// Places in files this process cannot read, from the root service. If it does not
    /// answer, the search goes on and says what is missing.
    #[cfg(unix)]
    async fn root_only_places(
        &self,
        socket: &Path,
        question: crate::places::Question,
        read_roots: Vec<String>,
        sender: tokio::sync::mpsc::Sender<SearchHit>,
    ) -> Result<SearchOutcome> {
        let answer = match crate::places::ask(socket, &question).await {
            Ok(answer) => answer,
            Err(error) => {
                tracing::warn!(%error, "root-only files were not searched");
                crate::places::Answer {
                    problems: vec!["root-only files were not searched".into()],
                    ..Default::default()
                }
            }
        };
        for place in answer.places {
            if crate::places::may_see(&place.path, &read_roots) {
                let hit = SearchHit {
                    host_id: self.host_id.clone(),
                    ..place
                };
                sender.send(hit).await.context("live search cancelled")?;
            }
        }
        Ok(SearchOutcome {
            partial: !answer.problems.is_empty(),
            partial_error: (!answer.problems.is_empty()).then(|| answer.problems.join(", ")),
            ..Default::default()
        })
    }

    pub async fn find_paths(
        &self,
        query: &str,
        limit: usize,
        root_names: Vec<String>,
    ) -> Result<Vec<SearchHit>> {
        Ok(self
            .find_paths_bounded(query, limit, root_names)
            .await?
            .hits)
    }

    pub async fn find_paths_bounded(
        &self,
        query: &str,
        limit: usize,
        root_names: Vec<String>,
    ) -> Result<SearchOutcome> {
        let host_id = self.host_id.clone();
        let roots = self.selected_roots(&root_names)?;
        let query = query.to_string();
        let exclude_globs = self.exclude_globs.clone();
        let max_response_bytes = self.limits.max_response_bytes;
        let deadline = Instant::now() + Duration::from_millis(self.limits.overall_timeout_ms);
        let total_roots = roots.len();
        let mut hits = Vec::new();
        let mut truncated = false;
        let mut partial = false;
        let mut partial_error = None;
        let mut successful_roots = 0usize;
        let mut failed_roots = 0usize;
        let mut first_root_error = None;
        for root in roots {
            let remaining = limit.saturating_sub(hits.len());
            if remaining == 0 {
                truncated = true;
                break;
            }
            if deadline.saturating_duration_since(Instant::now()).is_zero() {
                failed_roots += 1;
                first_root_error
                    .get_or_insert_with(|| "local rg path search timed out".to_string());
                partial = true;
                break;
            }
            let outcome = find_paths_impl(
                &host_id,
                &root,
                &query,
                remaining,
                &exclude_globs,
                max_response_bytes,
                deadline,
            )
            .await;
            let outcome = match outcome {
                Ok(outcome) => {
                    successful_roots += 1;
                    outcome
                }
                Err(err) => {
                    failed_roots += 1;
                    first_root_error.get_or_insert_with(|| err.to_string());
                    partial = true;
                    continue;
                }
            };
            hits.extend(outcome.hits);
            partial |= outcome.partial;
            if partial_error.is_none() {
                partial_error = outcome.partial_error;
            }
            if outcome.truncated {
                truncated = true;
                break;
            }
        }
        if successful_roots == 0 && failed_roots > 0 {
            return Err(anyhow!(
                "all selected search roots failed: {}",
                first_root_error.unwrap_or_else(|| "unknown root error".to_string())
            ));
        }
        if failed_roots > 0 && partial_error.is_none() {
            partial_error = Some(format!(
                "{failed_roots} of {total_roots} selected search roots failed"
            ));
        }
        hits.sort_by(|a, b| a.path.cmp(&b.path));
        hits.truncate(limit);
        self.enrich_search_metadata(&mut hits);
        Ok(SearchOutcome {
            hits,
            truncated,
            partial,
            partial_error,
            failed: false,
        })
    }

    pub async fn find_duplicates_bounded(
        &self,
        max_files: usize,
        root_names: Vec<String>,
        requested_paths: Vec<PathBuf>,
    ) -> Result<DuplicateScan> {
        anyhow::ensure!(
            !root_names.is_empty(),
            "find_duplicates requires explicit configured root names"
        );
        let max_files = max_files.clamp(2, 250);
        anyhow::ensure!(
            requested_paths.len() <= 16,
            "at most 16 duplicate-scan paths are allowed"
        );
        let configured_roots = self.selected_roots(&root_names)?;
        let allowed_roots = configured_roots
            .iter()
            .into_iter()
            .filter_map(|root| fs::canonicalize(root).ok())
            .collect::<Vec<_>>();
        let mut truncated = false;
        let mut partial = false;
        let mut hits = Vec::new();
        if requested_paths.is_empty() {
            let result = self.find_paths_bounded("", max_files, root_names).await?;
            hits = result.hits;
            truncated = result.truncated;
            partial = result.partial;
        } else {
            let mut canonical_paths = BTreeSet::new();
            for requested in requested_paths {
                let path = fs::canonicalize(&requested).with_context(|| {
                    format!(
                        "canonicalize requested duplicate root {}",
                        requested.display()
                    )
                })?;
                anyhow::ensure!(
                    allowed_roots.iter().any(|root| path.starts_with(root)),
                    "duplicate scan path is outside the selected configured roots"
                );
                anyhow::ensure!(path.is_dir(), "duplicate scan path must be a directory");
                canonical_paths.insert(path);
            }
            let deadline = Instant::now() + Duration::from_millis(self.limits.overall_timeout_ms);
            for root in canonical_paths {
                let remaining = max_files.saturating_sub(hits.len());
                if remaining == 0 {
                    truncated = true;
                    break;
                }
                let result = find_paths_impl(
                    &self.host_id,
                    &root,
                    "",
                    remaining,
                    &self.exclude_globs,
                    self.limits.max_response_bytes,
                    deadline,
                )
                .await?;
                hits.extend(result.hits);
                partial |= result.partial;
                if result.truncated {
                    truncated = true;
                    break;
                }
            }
        }
        let mut files = Vec::new();
        let mut bytes_hashed = 0u64;
        let mut skipped_oversized = 0usize;
        let mut skipped_unsafe_paths = 0usize;
        let mut seen_paths = BTreeSet::new();
        let hit_paths = hits
            .iter()
            .map(|hit| PathBuf::from(&hit.path))
            .collect::<Vec<_>>();
        let digests = self.index.cached_digests(&hit_paths);
        for hit in &hits {
            let path = PathBuf::from(&hit.path);
            let canonical_path = match fs::canonicalize(&path) {
                Ok(path) if allowed_roots.iter().any(|root| path.starts_with(root)) => path,
                _ => {
                    skipped_unsafe_paths += 1;
                    continue;
                }
            };
            if !seen_paths.insert(canonical_path.clone()) {
                continue;
            }
            let metadata = match fs::metadata(&canonical_path) {
                Ok(metadata) if metadata.is_file() => metadata,
                _ => continue,
            };
            let size = metadata.len();
            if size > 64 * 1024 * 1024 {
                skipped_oversized += 1;
                continue;
            }
            let (sha256, after) = match digest_source(
                digests.get(&path),
                size,
                crate::index::metadata_mtime_ns(&metadata),
            ) {
                DigestSource::Index(sha256) => (sha256, metadata),
                DigestSource::Disk => {
                    if bytes_hashed.saturating_add(size) > 512 * 1024 * 1024 {
                        skipped_oversized += 1;
                        continue;
                    }
                    let hashed = hash_candidate_from_disk(&canonical_path, &metadata, size)?;
                    bytes_hashed += size;
                    hashed
                }
            };
            #[cfg(unix)]
            let (allocated_bytes, physical_file_id, hard_link_count) = {
                use std::os::unix::fs::MetadataExt;
                (
                    Some(after.blocks().saturating_mul(512)),
                    Some(format!("{}:{}", after.dev(), after.ino())),
                    Some(after.nlink()),
                )
            };
            #[cfg(not(unix))]
            let (allocated_bytes, physical_file_id, hard_link_count) = (None, None, None);
            files.push(DuplicateFileHash {
                host_id: self.host_id.clone(),
                path: path.to_string_lossy().to_string(),
                size,
                sha256,
                allocated_bytes,
                physical_file_id,
                hard_link_count,
            });
        }
        Ok(DuplicateScan {
            scanned_files: hits.len(),
            bytes_hashed,
            skipped_oversized,
            skipped_unsafe_paths,
            partial: partial || skipped_oversized > 0 || skipped_unsafe_paths > 0,
            truncated,
            files,
        })
    }

    /// Only stat returned local paths, once per file even with many matching lines.
    fn enrich_search_metadata(&self, hits: &mut [SearchHit]) {
        let mut metadata = BTreeMap::new();
        for hit in hits.iter_mut().filter(|hit| hit.host_id == self.host_id) {
            let meta = metadata
                .entry(hit.path.clone())
                .or_insert_with(|| fs::metadata(&hit.path).ok());
            if let Some(meta) = meta {
                hit.size = meta.is_file().then_some(meta.len());
                let millis = |time: std::io::Result<SystemTime>| {
                    time.ok()
                        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
                };
                hit.modified_ms = millis(meta.modified());
                hit.created_ms = millis(meta.created());
            }
        }
    }

    pub fn read_text(
        &self,
        path: &Path,
        start_line: Option<usize>,
        end_line: Option<usize>,
    ) -> Result<Vec<ReadChunk>> {
        let policy = crate::redact::default_policy();
        self.read_text_with_redaction(path, start_line, end_line, Some(&policy))
    }

    pub(crate) fn read_text_with_redaction(
        &self,
        path: &Path,
        start_line: Option<usize>,
        end_line: Option<usize>,
        redaction: Option<&crate::redact::CompiledRedactionPolicy>,
    ) -> Result<Vec<ReadChunk>> {
        self.read_text_with_acl_roots(path, start_line, end_line, None, redaction)
    }

    pub(crate) fn read_text_with_acl_roots(
        &self,
        path: &Path,
        start_line: Option<usize>,
        end_line: Option<usize>,
        read_roots: Option<&[String]>,
        redaction: Option<&crate::redact::CompiledRedactionPolicy>,
    ) -> Result<Vec<ReadChunk>> {
        if self.is_cloud_path(path) {
            anyhow::ensure!(
                read_roots.is_none(),
                "filesystem ACL is not valid for a local cloud path"
            );
            return self
                .cloud_index
                .as_ref()
                .ok_or_else(|| anyhow!("cloud index is unavailable"))?
                .read_text(path, start_line, end_line, redaction);
        }
        // Search defaults may omit the primary root when named roots exist.
        // Reading a selected result is authorized against every configured root.
        let roots = std::iter::once(self.root.clone())
            .chain(self.root_paths.values().flatten().cloned())
            .collect::<Vec<_>>();
        let abs = normalize_absolute_path_any(&roots, path)?;
        self.admit_roots(std::slice::from_ref(&abs), true)?;
        anyhow::ensure!(abs.is_file(), "not a regular file");
        // Intersect the resolved document with the delegated roots before
        // opening it. A lexical ACL prefix alone admits symlink escapes into
        // another configured root of this native backend.
        if let Some(read_roots) = read_roots {
            let allowed = read_roots.iter().map(PathBuf::from).collect::<Vec<_>>();
            normalize_absolute_path_any(&allowed, &abs)
                .map_err(|_| anyhow!("filesystem ACL denies the resolved document path"))?;
        }
        let size = fs::metadata(&abs)
            .with_context(|| format!("metadata {}", abs.display()))?
            .len();
        if size > self.limits.max_file_bytes {
            return Err(anyhow!(
                "file {} exceeds max_file_bytes {}",
                abs.display(),
                self.limits.max_file_bytes
            ));
        }
        let start = start_line.unwrap_or(1).max(1);
        let mut selected_lines = Vec::new();
        let requested_end = end_line.map(|end| end.max(start));
        let max_read_bytes = if requested_end.is_some() {
            MAX_BOUNDED_TEXT_READ_BYTES
        } else {
            usize::try_from(size).unwrap_or(usize::MAX)
        };
        let mut reader = StdBufReader::new(
            fs::File::open(&abs).with_context(|| format!("read {}", abs.display()))?,
        )
        .take((max_read_bytes as u64).saturating_add(1));
        let mut line_number = 0usize;
        let mut bytes_read = 0usize;
        let mut line = String::new();
        // Secret state is tracked from line 1, so a range that starts inside a
        // private key or a multi-line quoted secret is masked as well.
        let mut secret_state = crate::redact::Open::default();
        loop {
            if requested_end.is_some_and(|end| line_number >= end) {
                break;
            }
            line.clear();
            if reader
                .read_line(&mut line)
                .with_context(|| format!("read {}", abs.display()))?
                == 0
            {
                break;
            }
            bytes_read = bytes_read.saturating_add(line.len());
            if bytes_read > max_read_bytes {
                return Err(anyhow!(
                    "requested text range in {} exceeds the {} byte read limit",
                    abs.display(),
                    max_read_bytes
                ));
            }
            line_number = line_number.saturating_add(1);
            let text = if let Some(without_lf) = line.strip_suffix('\n') {
                without_lf.strip_suffix('\r').unwrap_or(without_lf)
            } else {
                line.as_str()
            };
            let (next, secret) = crate::redact::step(secret_state, text);
            secret_state = next;
            if line_number >= start {
                selected_lines.push(MatchLine {
                    line_number,
                    text: if redaction.is_some() && secret {
                        crate::redact::MASK.to_owned()
                    } else if let Some(policy) = redaction {
                        crate::redact::redact_text_with_policy(text, policy).into_owned()
                    } else {
                        text.to_owned()
                    },
                });
            }
        }
        let end = if line_number < start {
            start
        } else {
            requested_end.unwrap_or(line_number).min(line_number)
        };
        Ok(vec![ReadChunk {
            start_line: start,
            end_line: end,
            lines: selected_lines,
        }])
    }
}

/// Named paths bypass ripgrep's globs. Apply the existing path policy to
/// the basename relative to its parent before passing that one file to rg.
fn wanted_explicit_file(
    file: &Path,
    path_globs: &[String],
    exclude_globs: &[String],
) -> Result<bool> {
    let parent = file
        .parent()
        .context("selected file has no parent")?
        .to_path_buf();
    let wanted = Wanted::new(&[&parent], path_globs, exclude_globs).map_err(|e| anyhow!(e))?;
    Ok(wanted.wants(file))
}

/// Settings and the files people name lie near the top of a tree; a home folder has millions of
/// files below. Start with the settings of all roots, which are few and small, then take the
/// tops, then go through everything.
/// This is an order, not a barrier: one slow root must not hold up the others.
const TOP_LEVELS: usize = 3;

/// How many files one ripgrep process gets by name: a command line has a size limit.
const NAMED_FILES: usize = 2_000;

fn scan_order<'a>(roots: &[&'a PathBuf]) -> Vec<(&'a PathBuf, Target)> {
    [
        Target::Settings(TOP_LEVELS),
        Target::Tops(TOP_LEVELS),
        Target::Tree,
    ]
    .into_iter()
    .flat_map(|target| roots.iter().map(move |root| (*root, target.clone())))
    .collect()
}

#[allow(clippy::too_many_arguments)]
async fn search_text_impl(
    host_id: &str,
    root: &Path,
    query: &str,
    context_lines: usize,
    mode: &SearchMode,
    path_globs: &[String],
    exclude_globs: &[String],
    target: Target,
    threads: usize,
    max_file_bytes: u64,
    max_output_bytes: usize,
    deadline: Instant,
    sender: tokio::sync::mpsc::Sender<SearchHit>,
) -> Result<SearchOutcome> {
    ensure_search_root_listable(root, "start rg search")?;
    let mut command = rg_command().context("live rg unavailable: ripgrep missing")?;
    command.args(crate::live_args::live_args(
        mode,
        path_globs,
        exclude_globs,
        &target,
        threads,
        max_file_bytes,
    ));
    let mut child = command
        .current_dir(root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("start rg search in {}", root.display()))?;
    if let Some(mut stdin) = child.stdin.take() {
        // rg may stop reading early on a bad pattern; its own diagnostic explains that.
        let patterns = crate::secret_search::pattern_lines(query);
        let _ = stdin.write_all(patterns.as_bytes()).await;
    }
    let Some(mut stdout) = child.stdout.take() else {
        terminate_child(&mut child).await;
        return Err(anyhow!("rg search did not provide stdout"));
    };
    let Some(stderr) = child.stderr.take() else {
        terminate_child(&mut child).await;
        return Err(anyhow!("rg search did not provide stderr"));
    };
    let stderr_task = tokio::spawn(async move {
        let mut stderr = BufReader::new(stderr);
        let mut output = Vec::new();
        let mut line = Vec::new();
        let mut overflowed = false;
        let mut saw_diagnostic = false;
        let mut all_diagnostics_benign = true;
        loop {
            line.clear();
            let read = stderr.read_until(b'\n', &mut line).await?;
            if read == 0 {
                break;
            }
            if line.iter().any(|byte| !byte.is_ascii_whitespace()) {
                saw_diagnostic = true;
                all_diagnostics_benign &= permission_only_traversal_diagnostic(&line);
            }
            let remaining = (64 * 1024usize).saturating_sub(output.len());
            let kept = read.min(remaining);
            output.extend_from_slice(&line[..kept]);
            overflowed |= kept != read;
        }
        Ok::<_, std::io::Error>((output, overflowed, saw_diagnostic && all_diagnostics_benign))
    });
    let mut pending = Vec::new();
    let mut stdout_bytes = 0usize;
    // A zero limit means no bound. Otherwise, cap the total bytes consumed from this
    // rg invocation and stop as soon as the global match/byte bound is met.
    let byte_limit = (max_output_bytes != 0).then_some(max_output_bytes);
    let mut stopped_early = false;
    let mut sent_hits = false;
    let mut buffer = [0u8; 8192];

    while !stopped_early {
        let read_size = match byte_limit {
            Some(byte_limit) => {
                let remaining_bytes = byte_limit.saturating_sub(stdout_bytes);
                if remaining_bytes == 0 {
                    stopped_early = true;
                    break;
                }
                remaining_bytes.min(buffer.len())
            }
            None => buffer.len(),
        };
        let read = match timeout(
            deadline.saturating_duration_since(Instant::now()),
            stdout.read(&mut buffer[..read_size]),
        )
        .await
        {
            Ok(Ok(read)) => read,
            Ok(Err(err)) => {
                terminate_child(&mut child).await;
                return Err(err).context("read rg search output");
            }
            Err(_) => {
                terminate_child(&mut child).await;
                return Err(anyhow!("rg search timed out"));
            }
        };
        if read == 0 {
            break;
        }
        stdout_bytes = stdout_bytes.saturating_add(read);
        // Only the new bytes can hold a line end: a line may be megabytes long.
        let mut unread = pending.len();
        pending.extend_from_slice(&buffer[..read]);

        while let Some(line_end) = pending[unread..]
            .iter()
            .position(|byte| *byte == b'\n')
            .map(|found| unread + found)
        {
            unread = 0;
            let line = pending.drain(..=line_end).collect::<Vec<_>>();
            let hit = match search_hit_from_rg_line(
                host_id,
                root,
                query,
                context_lines,
                mode,
                &line,
                deadline,
            )
            .await
            {
                Ok(hit) => hit,
                Err(err) => {
                    terminate_child(&mut child).await;
                    return Err(err);
                }
            };
            if let Some(hit) = hit {
                sent_hits = true;
                sender.send(hit).await.context("live search cancelled")?;
            }
        }
    }

    if !stopped_early && !pending.is_empty() {
        let hit = match search_hit_from_rg_line(
            host_id,
            root,
            query,
            context_lines,
            mode,
            &pending,
            deadline,
        )
        .await
        {
            Ok(hit) => hit,
            Err(err) => {
                terminate_child(&mut child).await;
                return Err(err);
            }
        };
        if let Some(hit) = hit {
            sent_hits = true;
            sender.send(hit).await.context("live search cancelled")?;
        }
    }

    drop(stdout);
    let mut partial = false;
    let mut partial_error = None;
    if stopped_early {
        terminate_child(&mut child).await;
    } else {
        let status = match timeout(
            deadline.saturating_duration_since(Instant::now()),
            child.wait(),
        )
        .await
        {
            Ok(Ok(status)) => status,
            Ok(Err(err)) => return Err(err).context("wait for rg search"),
            Err(_) => {
                terminate_child(&mut child).await;
                return Err(anyhow!("rg search timed out"));
            }
        };
        let (stderr, stderr_overflowed, all_diagnostics_benign) = stderr_task
            .await
            .context("collect rg search diagnostics")??;
        if stderr_overflowed && !all_diagnostics_benign {
            return Err(anyhow!("rg search diagnostics exceeded 65536 bytes"));
        }
        if status.code() == Some(2) {
            // A named file that is gone leaves no message.
            let quiet = matches!(target, Target::Files(_)) && stderr.is_empty();
            if matches!(target, Target::ExactFile(_))
                || !(quiet
                    || all_diagnostics_benign
                    || permission_only_traversal_diagnostic(&stderr))
            {
                let diagnostic = non_readable_traversal_diagnostic(&stderr).ok_or_else(|| {
                    anyhow!(
                        "rg search failed with {}: {}",
                        status,
                        String::from_utf8_lossy(&stderr).trim()
                    )
                })?;
                partial = true;
                partial_error = Some(diagnostic);
            }
        } else if !status.success() && status.code() != Some(1) {
            return Err(anyhow!(
                "rg search failed with {}: {}",
                status,
                String::from_utf8_lossy(&stderr).trim()
            ));
        }
    }
    Ok(SearchOutcome {
        hits: Vec::new(),
        truncated: stopped_early,
        partial,
        partial_error,
        failed: partial && !sent_hits,
    })
}

fn non_readable_traversal_diagnostic(stderr: &[u8]) -> Option<String> {
    let diagnostic = String::from_utf8_lossy(stderr).trim().to_string();
    let mut lines = diagnostic
        .lines()
        .filter(|line| !line.trim().is_empty())
        .peekable();
    lines.peek()?;
    lines
        .all(|line| {
            let line = line.to_ascii_lowercase();
            line.contains("permission denied")
                || line.contains("operation not permitted")
                || line.contains("not readable")
                || line.contains("input/output error")
                || line.contains("resource busy")
                || line.contains("resource deadlock avoided")
                || line.contains("no such file or directory")
                || line.contains("stale file handle")
        })
        .then_some("some configured paths were not readable".to_string())
}

fn permission_only_traversal_diagnostic(stderr: &[u8]) -> bool {
    let diagnostic = String::from_utf8_lossy(stderr);
    let mut lines = diagnostic
        .lines()
        .filter(|line| !line.trim().is_empty())
        .peekable();
    if lines.peek().is_none() {
        return false;
    }
    lines.all(|line| {
        let line = line.to_ascii_lowercase();
        line.contains("permission denied")
            || line.contains("operation not permitted")
            || line.contains("(os error 32)")
            || line.contains("(os error 1920)")
    })
}

fn ensure_search_root_listable(root: &Path, operation: &str) -> Result<()> {
    fs::read_dir(root).with_context(|| format!("{operation} in {}", root.display()))?;
    fs::canonicalize(root.join("."))
        .with_context(|| format!("{operation} in {}", root.display()))?;
    Ok(())
}

async fn terminate_child(child: &mut tokio::process::Child) {
    let _ = child.start_kill();
    let _ = child.wait().await;
}

async fn search_hit_from_rg_line(
    host_id: &str,
    root: &Path,
    query: &str,
    context_lines: usize,
    mode: &SearchMode,
    raw_line: &[u8],
    deadline: Instant,
) -> Result<Option<SearchHit>> {
    let line = String::from_utf8_lossy(raw_line);
    let line = line.strip_suffix('\n').unwrap_or(&line);
    let line = line.strip_suffix('\r').unwrap_or(line);
    let Some((rel_path, line_no, text)) = parse_rg_line(line) else {
        return Ok(None);
    };
    let abs = root.join(strip_current_dir_prefix(rel_path));
    let remaining = deadline.saturating_duration_since(Instant::now());
    let own_line = || {
        vec![MatchLine {
            line_number: line_no,
            text: text.to_owned(),
        }]
    };
    let context =
        if context_lines == 0 || crate::secret_search::is_secret_file(&abs.display().to_string()) {
            own_line()
        } else {
            // A file that is not UTF-8 or has just gone must not end the search of the rest.
            timeout(remaining, read_context(&abs, line_no, context_lines))
                .await
                .map_err(|_| anyhow!("rg search timed out"))?
                .unwrap_or_else(|_| own_line())
        };
    let hit = SearchHit {
        live_rg: true,
        score: None,
        host_id: host_id.to_string(),
        path: abs.display().to_string(),
        line_number: line_no,
        context,
        text: text.to_string(),
        ..Default::default()
    };
    let hit = hit.with_column(query, mode);
    Ok(crate::secret_search::visible_hit(hit, query, mode))
}

async fn find_paths_impl(
    host_id: &str,
    root: &Path,
    query: &str,
    limit: usize,
    exclude_globs: &[String],
    max_response_bytes: usize,
    deadline: Instant,
) -> Result<SearchOutcome> {
    ensure_search_root_listable(root, "run rg --files")?;
    let Some(mut command) = rg_command() else {
        return Err(anyhow!(
            "path search requires rg; install ripgrep (text search falls back to grep)"
        ));
    };
    command
        .arg("--files")
        .arg("--hidden")
        .arg("--no-ignore")
        .arg("--one-file-system");
    for glob in exclude_globs {
        command.arg("--glob").arg(format!("!{glob}"));
    }
    let mut child = command
        .arg(".")
        .current_dir(root)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .with_context(|| "run rg --files")?;
    let Some(mut stdout) = child.stdout.take() else {
        terminate_child(&mut child).await;
        return Err(anyhow!("rg --files did not provide stdout"));
    };
    let Some(mut stderr) = child.stderr.take() else {
        terminate_child(&mut child).await;
        return Err(anyhow!("rg --files did not provide stderr"));
    };
    let stderr_task = tokio::spawn(async move {
        let mut bytes = Vec::new();
        stderr.read_to_end(&mut bytes).await.map(|_| bytes)
    });
    let mut hits = Vec::new();
    let mut pending = Vec::new();
    let mut stdout_bytes = 0usize;
    let byte_limit = (max_response_bytes != 0).then_some(max_response_bytes);
    let mut stopped_early = limit == 0;
    let mut buffer = [0u8; 8192];

    while !stopped_early {
        let read_size = match byte_limit {
            Some(byte_limit) => {
                let remaining_bytes = byte_limit.saturating_sub(stdout_bytes);
                if remaining_bytes == 0 {
                    stopped_early = true;
                    break;
                }
                remaining_bytes.min(buffer.len())
            }
            None => buffer.len(),
        };
        let read = match timeout(
            deadline.saturating_duration_since(Instant::now()),
            stdout.read(&mut buffer[..read_size]),
        )
        .await
        {
            Ok(Ok(read)) => read,
            Ok(Err(err)) => {
                terminate_child(&mut child).await;
                return Err(err).context("read rg path output");
            }
            Err(_) => {
                terminate_child(&mut child).await;
                return Err(anyhow!("rg path search timed out"));
            }
        };
        if read == 0 {
            break;
        }
        stdout_bytes = stdout_bytes.saturating_add(read);
        pending.extend_from_slice(&buffer[..read]);

        while let Some(line_end) = pending.iter().position(|byte| *byte == b'\n') {
            let line = pending.drain(..=line_end).collect::<Vec<_>>();
            if let Some(hit) = path_hit_from_rg_line(host_id, root, query, &line) {
                hits.push(hit);
            }
            if hits.len() >= limit {
                stopped_early = true;
                break;
            }
        }
    }

    if !stopped_early && !pending.is_empty() {
        if let Some(hit) = path_hit_from_rg_line(host_id, root, query, &pending) {
            hits.push(hit);
        }
    }

    drop(stdout);
    if stopped_early {
        terminate_child(&mut child).await;
    } else {
        let status = match timeout(
            deadline.saturating_duration_since(Instant::now()),
            child.wait(),
        )
        .await
        {
            Ok(Ok(status)) => status,
            Ok(Err(err)) => return Err(err).context("wait for rg --files"),
            Err(_) => {
                terminate_child(&mut child).await;
                return Err(anyhow!("rg path search timed out"));
            }
        };
        let stderr = stderr_task
            .await
            .context("collect rg --files diagnostics")??;
        if status.code() == Some(2) {
            if !permission_only_traversal_diagnostic(&stderr) {
                let diagnostic = non_readable_traversal_diagnostic(&stderr).ok_or_else(|| {
                    anyhow!(
                        "rg --files failed with {}: {}",
                        status,
                        String::from_utf8_lossy(&stderr).trim()
                    )
                })?;
                return Ok(SearchOutcome {
                    hits,
                    truncated: false,
                    partial: true,
                    partial_error: Some(diagnostic),
                    failed: true,
                });
            }
        } else if !status.success() && status.code() != Some(1) {
            return Err(anyhow!("rg --files failed with {}", status));
        }
    }
    Ok(SearchOutcome {
        hits,
        truncated: stopped_early,
        partial: false,
        partial_error: None,
        failed: false,
    })
}

fn path_hit_from_rg_line(
    host_id: &str,
    root: &Path,
    query: &str,
    raw_line: &[u8],
) -> Option<SearchHit> {
    let line = String::from_utf8_lossy(raw_line);
    let line = line.strip_suffix('\n').unwrap_or(&line);
    let line = line.strip_suffix('\r').unwrap_or(line);
    if !path_query_matches(query, line) {
        return None;
    }
    let reported_path = Path::new(strip_current_dir_prefix(line));
    let abs = if reported_path.is_absolute() {
        reported_path.to_path_buf()
    } else {
        root.join(reported_path)
    };
    Some(SearchHit {
        score: None,
        host_id: host_id.to_string(),
        path: abs.display().to_string(),
        line_number: 0,
        context: Vec::new(),
        text: String::new(),
        column: 0,
        ..Default::default()
    })
}

fn path_query_matches(pattern: &str, path: &str) -> bool {
    if pattern.contains('*') || pattern.contains('?') {
        return Glob::new(pattern)
            .map(|glob| glob.compile_matcher().is_match(path))
            .unwrap_or(false);
    }
    path.contains(pattern)
}

fn parse_rg_line(line: &str) -> Option<(&str, usize, &str)> {
    let (path, rest) = line.split_once('\0')?;
    let (line_no, text) = rest.split_once(':')?;
    Some((path, line_no.parse().ok()?, text))
}

fn strip_current_dir_prefix(path: &str) -> &str {
    path.strip_prefix("./").unwrap_or(path)
}

async fn read_context(
    path: &Path,
    line_number: usize,
    context_lines: usize,
) -> Result<Vec<MatchLine>> {
    let text = tokio::fs::read_to_string(path)
        .await
        .with_context(|| format!("read {}", path.display()))?;
    let lines: Vec<_> = text.lines().collect();
    let start = line_number.saturating_sub(context_lines).max(1);
    let end = std::cmp::min(lines.len(), line_number + context_lines);
    let mut out = Vec::new();
    for idx in start..=end {
        out.push(MatchLine {
            line_number: idx,
            text: lines[idx - 1].to_string(),
        });
    }
    Ok(out)
}

fn normalize_absolute_path_any(roots: &[PathBuf], path: &Path) -> Result<PathBuf> {
    if !path.is_absolute() {
        return Err(anyhow!("path must be absolute: {}", path.display()));
    }
    let resolved = fs::canonicalize(path).with_context(|| format!("resolve {}", path.display()))?;
    if !roots
        .iter()
        .filter_map(|root| fs::canonicalize(root).ok())
        .any(|root| resolved.starts_with(root))
    {
        return Err(anyhow!(
            "path {} is outside configured roots",
            path.display(),
        ));
    }
    Ok(resolved)
}

// Directory browsing checks many siblings; compile each rule once per listing.
struct CompiledExclusions(Vec<globset::GlobMatcher>);
impl CompiledExclusions {
    fn new(patterns: &[String]) -> Self {
        Self(
            patterns
                .iter()
                // A subtree glob matches its children but not the directory itself.
                .flat_map(|pattern| {
                    std::iter::once(pattern.as_str()).chain(pattern.strip_suffix("/**"))
                })
                .filter_map(|pattern| Glob::new(pattern.trim_start_matches("./")).ok())
                .map(|glob| glob.compile_matcher())
                .collect(),
        )
    }
    fn excludes(&self, path: &Path, roots: &[PathBuf]) -> bool {
        roots.iter().any(|root| {
            path.strip_prefix(root)
                .ok()
                .is_some_and(|relative| self.matches(relative))
        })
    }

    fn matches(&self, relative: &Path) -> bool {
        let path = relative.to_string_lossy().replace('\\', "/");
        self.0.iter().any(|matcher| matcher.is_match(&path))
    }
}

pub(crate) fn resolves_within(path: &Path, roots: &[PathBuf]) -> bool {
    roots
        .iter()
        .filter_map(|root| fs::canonicalize(root).ok())
        .any(|root| path.starts_with(root))
}

// Pure admission rules: no I/O, so the owner boundary decision is unit-tested
// on its own. Owner-excluded roots are dropped; owner_roots = None admits all.
fn admissible_roots(
    requested: &[PathBuf],
    owner_roots: Option<&[PathBuf]>,
    exclude_globs: &[String],
) -> Vec<PathBuf> {
    let Some(roots) = owner_roots else {
        return requested.to_vec();
    };
    let exclusions = CompiledExclusions::new(exclude_globs);
    requested
        .iter()
        .filter(|path| !excluded_path(path, roots, &exclusions))
        .cloned()
        .collect()
}

// An explicit request is rejected only when it named roots and none survived.
fn rejects_explicit_roots(explicit: bool, requested: &[PathBuf], admitted: &[PathBuf]) -> bool {
    explicit && !requested.is_empty() && admitted.is_empty()
}

fn excluded_path(path: &Path, roots: &[PathBuf], exclusions: &CompiledExclusions) -> bool {
    roots
        .iter()
        .filter(|root| path.starts_with(root))
        .max_by_key(|root| root.components().count())
        .and_then(|root| path.strip_prefix(root).ok())
        .is_some_and(|relative| exclusions.matches(relative))
}

#[cfg(test)]
fn excluded_relative_path(path: &Path, exclude_globs: &[String]) -> bool {
    CompiledExclusions::new(exclude_globs).matches(path)
}

pub fn dedup_hits<T, F, K>(items: Vec<T>, key: F) -> Vec<T>
where
    F: Fn(&T) -> K,
    K: Ord,
{
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for item in items {
        let k = key(&item);
        if seen.insert(k) {
            out.push(item);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_then_tops_of_all_roots_are_scanned_before_any_depth() {
        let (home, etc) = (PathBuf::from("/home"), PathBuf::from("/etc"));
        assert_eq!(
            scan_order(&[&home, &etc]),
            [
                (&home, Target::Settings(TOP_LEVELS)),
                (&etc, Target::Settings(TOP_LEVELS)),
                (&home, Target::Tops(TOP_LEVELS)),
                (&etc, Target::Tops(TOP_LEVELS)),
                (&home, Target::Tree),
                (&etc, Target::Tree),
            ]
        );
    }

    #[test]
    fn nested_build_directory_itself_is_excluded() {
        let globs = vec!["**/target/**".to_owned(), "**/.cache/**".to_owned()];
        for path in ["src/pkg/target", "src/pkg/target/file", "src/pkg/.cache"] {
            assert!(
                super::excluded_relative_path(path.as_ref(), &globs),
                "{path}"
            );
        }
        assert!(!super::excluded_relative_path(
            "src/pkg/targeted".as_ref(),
            &globs
        ));
    }

    #[cfg(unix)]
    #[test]
    fn hot_index_cannot_reuse_primary_database() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp.path().join("index.sqlite3");
        let requested = temp.path().join("missing/index.sqlite3");
        assert_eq!(colocated_hot_index_path(&primary, &requested), None);
    }

    #[cfg(unix)]
    #[test]
    fn hot_index_uses_primary_storage_when_requested_parent_is_missing() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp.path().join("index").join("projects.sqlite3");
        fs::create_dir_all(primary.parent().unwrap()).unwrap();
        let requested = temp.path().join("missing-mount").join("docker.sqlite3");

        assert_eq!(
            colocated_hot_index_path(&primary, &requested),
            Some(primary.parent().unwrap().join("docker.sqlite3"))
        );
    }

    #[cfg(unix)]
    #[test]
    fn hot_index_preserves_requested_path_on_same_filesystem() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp.path().join("index.sqlite3");
        let requested = temp.path().join("hot.sqlite3");

        assert_eq!(
            colocated_hot_index_path(&primary, &requested),
            Some(requested)
        );
    }

    #[tokio::test]
    async fn live_excluded_paths_remain_searchable_in_the_index() {
        let temp = tempfile::tempdir().unwrap();
        let trash = temp.path().join("trash");
        std::fs::create_dir(&trash).unwrap();
        let doc = trash.join("fixture.txt");
        std::fs::write(&doc, "scanonlyneedle\n").unwrap();
        let mut backend = super::LocalBackend::new("test", temp.path(), Default::default());
        backend.index = crate::index::IndexManager::cached_test_index(
            temp.path(),
            temp.path().join("index.sqlite"),
            &[(&doc, "scanonlyneedle\n")],
        );
        backend.limits.search_live_exclude_globs = vec!["**/trash/**".into()];
        let result = backend
            .search_text_bounded(
                "scanonlyneedle",
                10,
                0,
                super::SearchMode::Literal,
                vec![],
                vec![],
            )
            .await
            .unwrap();
        assert!(
            result
                .hits
                .iter()
                .any(|hit| hit.path == doc.display().to_string() && !hit.live_rg),
            "{result:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn live_scan_skips_overlapping_roots_without_removing_aliases() {
        let temp = tempfile::tempdir().unwrap();
        let child = temp.path().join("projects");
        std::fs::create_dir(&child).unwrap();
        let roots = vec![temp.path().to_path_buf(), child.clone()];
        let scans = super::dedup_live_scan_roots(&roots);
        assert_eq!(scans, vec![&roots[0]]);
        let backend = super::LocalBackend {
            host_id: "test".into(),
            root: temp.path().to_path_buf(),
            root_paths: std::collections::BTreeMap::from([
                ("home".into(), vec![roots[0].clone()]),
                ("projects".into(), vec![child.clone()]),
            ]),
            limits: Default::default(),
            exclude_globs: Vec::new(),
            index: crate::index::IndexManager::disabled(),
            remote_index: None,
            cloud_index: None,
        };
        assert_eq!(
            backend.selected_roots(&["projects".into()]).unwrap(),
            vec![child]
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn live_scan_keeps_nested_roots_on_other_filesystems() {
        use std::os::unix::fs::MetadataExt;
        let roots = vec![
            std::path::PathBuf::from("/"),
            std::path::PathBuf::from("/proc"),
        ];
        if std::fs::metadata(&roots[0]).unwrap().dev()
            != std::fs::metadata(&roots[1]).unwrap().dev()
        {
            assert_eq!(super::dedup_live_scan_roots(&roots).len(), 2);
        }
    }

    #[cfg(unix)]
    #[test]
    fn live_hit_is_published_while_index_lane_is_blocked() {
        use std::{fs, os::unix::fs::PermissionsExt, process::Command, sync::Arc, time::Duration};
        if let Some(dir) = std::env::var_os("GREPMESH_TEST_BLOCKED_INDEX") {
            let root = std::path::PathBuf::from(dir);
            let doc = root.join("doc");
            let db = root.join("index.sqlite");
            let mut backend = super::LocalBackend::new("test", &root, Default::default());
            backend.index = crate::index::IndexManager::cached_test_index(
                &root,
                db.clone(),
                &[(&doc, "marker\n")],
            );
            let writer = rusqlite::Connection::open(db).unwrap();
            writer.execute_batch("PRAGMA locking_mode=EXCLUSIVE; BEGIN EXCLUSIVE; SELECT count(*) FROM grepmesh_metadata;").unwrap();
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
                let callback = Arc::new(move |hits: Vec<super::SearchHit>, _| {
                    for hit in hits {
                        if hit.live_rg {
                            let _ = tx.send(hit);
                        }
                    }
                });
                let task = tokio::spawn(async move {
                    backend
                        .search_text_parallel_streaming(
                            "marker",
                            10,
                            10,
                            0,
                            super::SearchMode::Literal,
                            vec![],
                            vec![],
                            Duration::from_secs(5),
                            None,
                            Some(callback),
                        )
                        .await
                });
                let hit = tokio::time::timeout(Duration::from_millis(1200), rx.recv()).await;
                drop(writer);
                task.abort();
                assert!(
                    hit.is_ok(),
                    "a live hit was held behind the blocked index lane"
                );
            });
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("doc"), "marker\n").unwrap();
        let rg = temp.path().join("rg");
        fs::write(
            &rg,
            "#!/bin/sh\nprintf './doc\\0001:marker\\n'\nexec /bin/sleep 3\n",
        )
        .unwrap();
        fs::set_permissions(&rg, fs::Permissions::from_mode(0o700)).unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "backend::tests::live_hit_is_published_while_index_lane_is_blocked",
                "--nocapture",
            ])
            .env("GREPMESH_TEST_BLOCKED_INDEX", temp.path())
            .env("GREPMESH_TEST_RG_PATH", rg)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    /// On a home of millions of files the scan of the tree does not end within one search.
    #[cfg(unix)]
    #[test]
    fn recent_changes_and_settings_are_found_before_the_tree_is_read() {
        use std::{fs, os::unix::fs::PermissionsExt, process::Command, time::Duration};
        if let Some(dir) = std::env::var_os("GREPMESH_TEST_RECENT") {
            let root = std::path::PathBuf::from(dir);
            let limits = Default::default();
            let mut backend = super::LocalBackend::new("test", &root, limits);
            let database = root.join("index.sqlite3");
            backend.index = crate::index::IndexManager::cached_test_index(&root, database, &[]);
            backend.index.queue_change(&root.join("a/gone.txt"), false);
            backend
                .index
                .queue_change(&root.join("a/b/c/d/e/new.txt"), false);
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let found = runtime
                .block_on(backend.search_text_parallel(
                    "marker",
                    10,
                    10,
                    0,
                    super::SearchMode::Literal,
                    vec![],
                    vec![],
                    Duration::from_secs(2),
                    None,
                ))
                .unwrap();
            let paths: Vec<_> = found.hits.iter().map(|hit| hit.path.clone()).collect();
            let wanted = [
                "a/b/c/d/e/new.txt",
                "app/.token",
                "app/settings.json",
                "app/settings.json.bak-1",
            ]
            .map(|name| root.join(name).display().to_string());
            assert_eq!(paths, wanted, "{found:?}");
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let deep = temp.path().join("a/b/c/d/e");
        fs::create_dir_all(&deep).unwrap();
        fs::write(deep.join("new.txt"), "marker\n").unwrap();
        fs::create_dir(temp.path().join("app")).unwrap();
        for name in [
            "settings.json",
            "settings.json.bak-1",
            ".token",
            "other.log",
        ] {
            fs::write(temp.path().join("app").join(name), "marker\n").unwrap();
        }
        let rg = temp.path().join("rg");
        fs::write(
            &rg,
            "#!/bin/sh\ncase \"$*\" in *' --type settings '*) ;; *' -- .') exec /bin/sleep 5;; esac\nexec rg \"$@\"\n",
        )
        .unwrap();
        fs::set_permissions(&rg, fs::Permissions::from_mode(0o700)).unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "backend::tests::recent_changes_and_settings_are_found_before_the_tree_is_read",
                "--nocapture",
            ])
            .env("GREPMESH_TEST_RECENT", temp.path())
            .env("GREPMESH_TEST_RG_PATH", rg)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[cfg(unix)]
    #[test]
    fn queued_live_roots_get_their_own_deadline() {
        use std::{
            collections::BTreeMap, fs, os::unix::fs::PermissionsExt, process::Command, sync::Arc,
            time::Duration,
        };
        if let Some(dir) = std::env::var_os("GREPMESH_TEST_QUEUED_ROOTS") {
            let root = std::path::PathBuf::from(dir);
            let roots = (0..5)
                .map(|i| (format!("r{i}"), vec![root.join(format!("r{i}"))]))
                .collect::<BTreeMap<_, _>>();
            let backend = super::LocalBackend {
                host_id: "test".into(),
                root: root.clone(),
                root_paths: roots,
                limits: crate::config::LimitsConfig {
                    search_live_lane_timeout_ms: 1800,
                    ..Default::default()
                },
                exclude_globs: Vec::new(),
                index: crate::index::IndexManager::disabled(),
                remote_index: None,
                cloud_index: None,
            };
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            let result = runtime
                .block_on(backend.search_text_parallel_streaming(
                    "marker",
                    10,
                    10,
                    0,
                    super::SearchMode::Literal,
                    vec![],
                    vec![],
                    Duration::from_secs(6),
                    None,
                    Some(Arc::new(|_, _| {})),
                ))
                .unwrap();
            assert_eq!(result.hits.len(), 5, "{result:?}");
            assert!(!result.partial, "{result:?}");
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        for i in 0..5 {
            let path = temp.path().join(format!("r{i}"));
            fs::create_dir(&path).unwrap();
            fs::write(path.join("doc"), "marker\n").unwrap();
        }
        let rg = temp.path().join("rg");
        fs::write(
            &rg,
            "#!/bin/sh\n/bin/sleep 1\nprintf './doc\\0001:marker\\n'\n",
        )
        .unwrap();
        fs::set_permissions(&rg, fs::Permissions::from_mode(0o700)).unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "backend::tests::queued_live_roots_get_their_own_deadline",
                "--nocapture",
            ])
            .env("GREPMESH_TEST_QUEUED_ROOTS", temp.path())
            .env("GREPMESH_TEST_RG_PATH", rg)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[tokio::test]
    async fn owner_default_search_skips_excluded_roots_instead_of_failing() {
        let temp = tempfile::tempdir().unwrap();
        let owner = temp.path().to_path_buf();
        let docs = owner.join("docs");
        let sdk = owner.join("Android").join("Sdk");
        std::fs::create_dir_all(&docs).unwrap();
        std::fs::create_dir_all(sdk.join("platform-tools")).unwrap();
        let doc = docs.join("owner-fail-open-needle.txt");
        std::fs::write(&doc, "owner-fail-open-needle\n").unwrap();
        let backend = super::LocalBackend {
            host_id: "test".into(),
            root: owner.clone(),
            root_paths: std::collections::BTreeMap::from([
                ("owner".into(), vec![owner.clone()]),
                ("projects".into(), vec![docs.clone(), sdk.clone()]),
                ("sdk".into(), vec![sdk.clone()]),
            ]),
            limits: Default::default(),
            exclude_globs: crate::config::default_exclude_globs(),
            index: crate::index::IndexManager::disabled(),
            remote_index: None,
            cloud_index: None,
        };
        assert_eq!(
            backend.selected_roots(&[]).unwrap(),
            vec![docs.clone()],
            "default search roots must drop the excluded SDK root"
        );
        let found = backend
            .find_paths_bounded("owner-fail-open-needle", 5, Vec::new())
            .await
            .expect("default search must not fail on an excluded default root");
        assert!(
            found
                .hits
                .iter()
                .any(|hit| hit.path == doc.display().to_string()),
            "default search must find the doc under the admitted root"
        );
        assert!(
            backend.selected_roots(&["sdk".into()]).is_err(),
            "an explicitly requested excluded root must still fail"
        );
    }

    #[test]
    fn admissible_roots_drops_only_owner_excluded_roots() {
        let globs = vec!["**/Android/Sdk/**".to_owned()];
        let owner = vec![std::path::PathBuf::from("/Users")];
        let docs = std::path::PathBuf::from("/Users/me/docs");
        let sdk = std::path::PathBuf::from("/Users/me/Android/Sdk");
        let requested = vec![docs.clone(), sdk.clone()];
        assert_eq!(
            super::admissible_roots(&requested, Some(&owner), &globs),
            vec![docs.clone()]
        );
        assert_eq!(super::admissible_roots(&requested, None, &globs), requested);
        assert!(super::admissible_roots(&[], Some(&owner), &globs).is_empty());
    }

    #[test]
    fn explicit_roots_are_rejected_only_when_all_requested_are_excluded() {
        let docs = std::path::PathBuf::from("/Users/me/docs");
        let sdk = std::path::PathBuf::from("/Users/me/Android/Sdk");
        let cases = [
            (false, vec![sdk.clone()], vec![], false),
            (true, vec![], vec![], false),
            (true, vec![sdk.clone()], vec![], true),
            (
                true,
                vec![docs.clone(), sdk.clone()],
                vec![docs.clone()],
                false,
            ),
            (true, vec![docs.clone()], vec![docs.clone()], false),
        ];
        for (explicit, requested, admitted, expected) in cases {
            assert_eq!(
                super::rejects_explicit_roots(explicit, &requested, &admitted),
                expected,
                "requested={requested:?} admitted={admitted:?}"
            );
        }
    }

    #[test]
    fn explicit_search_root_never_falls_back_to_a_broader_scan() {
        let temp = tempfile::tempdir().unwrap();
        let allowed = temp.path().join("allowed");
        let outside = temp.path().join("outside");
        std::fs::create_dir_all(&allowed).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let backend = super::LocalBackend::new("qa", &allowed, Default::default());
        assert!(backend
            .selected_roots(&[outside.to_string_lossy().into_owned()])
            .is_err());
        assert!(backend.selected_roots(&["missing-root".into()]).is_err());
        assert_eq!(backend.selected_roots(&[]).unwrap(), vec![allowed]);
    }
    #[tokio::test]
    async fn find_duplicates_hashes_only_an_explicit_bounded_root_without_mutating_files() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("docs");
        std::fs::create_dir_all(&root).unwrap();
        let first = root.join("first.md");
        let second = root.join("second.md");
        let unique = root.join("unique.md");
        std::fs::write(&first, b"same content").unwrap();
        std::fs::write(&second, b"same content").unwrap();
        std::fs::write(&unique, b"other content").unwrap();
        let backend = super::LocalBackend {
            host_id: "test".into(),
            root: root.clone(),
            root_paths: std::collections::BTreeMap::from([("docs".into(), vec![root.clone()])]),
            limits: Default::default(),
            exclude_globs: Vec::new(),
            index: crate::index::IndexManager::disabled(),
            remote_index: None,
            cloud_index: None,
        };
        let scan = backend
            .find_duplicates_bounded(10, vec!["docs".into()], vec![root])
            .await
            .unwrap();
        assert_eq!(scan.scanned_files, 3);
        assert_eq!(scan.files.len(), 3);
        assert_eq!(scan.bytes_hashed, 37);
        let duplicate_hashes = scan
            .files
            .iter()
            .filter(|file| file.size == 12)
            .map(|file| file.sha256.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(duplicate_hashes.len(), 1);
        assert!(first.exists() && second.exists() && unique.exists());
    }

    #[tokio::test]
    async fn find_duplicates_takes_digests_from_the_index_without_reading_files() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("docs");
        std::fs::create_dir_all(&root).unwrap();
        let first = root.join("first.md");
        let second = root.join("second.md");
        std::fs::write(&first, b"same content").unwrap();
        std::fs::write(&second, b"same content").unwrap();
        let index = crate::index::IndexManager::cached_test_index(
            &root,
            temp.path().join("index.sqlite"),
            &[
                (first.as_path(), "same content"),
                (second.as_path(), "same content"),
            ],
        );
        // Replace each file with same-length different bytes and restore its
        // recorded mtime. Size and mtime still match the index, so only a disk
        // read could observe the change.
        for path in [&first, &second] {
            let mtime = std::fs::metadata(path).unwrap().modified().unwrap();
            std::fs::write(path, b"changed text").unwrap();
            std::fs::File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(mtime)
                .unwrap();
        }
        let backend = super::LocalBackend {
            host_id: "test".into(),
            root: root.clone(),
            root_paths: std::collections::BTreeMap::from([("docs".into(), vec![root.clone()])]),
            limits: Default::default(),
            exclude_globs: Vec::new(),
            index,
            remote_index: None,
            cloud_index: None,
        };
        let scan = backend
            .find_duplicates_bounded(10, vec!["docs".into()], vec![root])
            .await
            .unwrap();
        let expected = crate::index::body_content_hash("same content");
        assert_eq!(scan.files.len(), 2);
        assert!(scan.files.iter().all(|file| file.sha256 == expected));
        assert_eq!(scan.bytes_hashed, 0);
    }

    #[cfg(unix)]
    #[test]
    fn rg_children_stop_on_limit_and_deadline() {
        use crate::{
            backend::{LocalBackend, SearchMode},
            config::LimitsConfig,
        };
        use std::{
            fs,
            os::unix::fs::PermissionsExt,
            process::Command,
            time::{Duration, Instant},
        };

        // Isolate the fake executable in this test subprocess.
        if let Some(dir) = std::env::var_os("GREPMESH_TEST_PRIVATE_RG_DIR") {
            let root = std::path::PathBuf::from(dir);
            let limits = LimitsConfig {
                search_budget_ms: 1500,
                ..Default::default()
            };
            let backend = LocalBackend::new("fixture", &root, limits);
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            for limit in [1, 2] {
                let started = Instant::now();
                let outcome = runtime
                    .block_on(backend.search_text_bounded(
                        "marker",
                        limit,
                        0,
                        SearchMode::Literal,
                        vec![],
                        vec![],
                    ))
                    .unwrap();
                assert!(started.elapsed() < Duration::from_secs(2));
                assert_eq!(outcome.hits.len(), 1, "{outcome:?}");
                assert!(outcome.hits[0].live_rg);
                if limit == 1 {
                    assert!(outcome.truncated && !outcome.partial);
                } else {
                    assert!(outcome.partial_error.unwrap().contains("timed out"));
                }
                let pid = fs::read_to_string(root.join("pid"))
                    .unwrap()
                    .trim()
                    .parse()
                    .unwrap();
                let until = Instant::now() + Duration::from_secs(1);
                while unsafe { libc::kill(pid, 0) } == 0 {
                    assert!(Instant::now() < until, "rg child {pid} survived");
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            fs::remove_file(root.join("rg")).unwrap();
            let outcome = runtime
                .block_on(backend.search_text_bounded(
                    "marker",
                    2,
                    0,
                    SearchMode::Literal,
                    vec![],
                    vec![],
                ))
                .unwrap();
            assert!(outcome.partial_error.unwrap().contains("ripgrep missing"));
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let command = temp.path().join("rg");
        fs::write(
            &command,
            "#!/bin/bash\necho $$ > pid.$$; mv pid.$$ pid\nprintf './doc\\0001:marker\\n'\nexec /bin/sleep 20\n",
        )
        .unwrap();
        fs::set_permissions(command, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(temp.path().join("doc"), "marker\n").unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "backend::tests::rg_children_stop_on_limit_and_deadline",
                "--nocapture",
            ])
            .env("GREPMESH_TEST_PRIVATE_RG_DIR", temp.path())
            .env("GREPMESH_TEST_RG_PATH", temp.path().join("rg"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delegated_symlink_must_resolve_within_configured_root() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("configured");
        let inside = root.join("documents");
        let outside = temp.path().join("other");
        std::fs::create_dir_all(&inside).unwrap();
        std::fs::create_dir(&outside).unwrap();
        let backend = super::LocalBackend::new("host", &root, Default::default());
        for (name, target) in [("accepted", inside), ("rejected", outside)] {
            std::fs::write(target.join("marker.txt"), "marker").unwrap();
            let alias = root.join(name);
            std::os::unix::fs::symlink(target, &alias).unwrap();
            let outcome = backend
                .search_text_parallel(
                    "marker",
                    4,
                    4,
                    0,
                    super::SearchMode::Literal,
                    vec![],
                    vec![],
                    std::time::Duration::from_secs(2),
                    Some(vec![alias.display().to_string()]),
                )
                .await;
            if name == "accepted" {
                assert_eq!(outcome.unwrap().hits.len(), 1);
            } else {
                assert!(outcome.unwrap_err().to_string().contains("outside"));
            }
        }
    }

    #[tokio::test]
    async fn scoped_search_keeps_indexed_extracted_text() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("docs");
        std::fs::create_dir(&root).unwrap();
        let file = root.join("scan.pdf");
        std::fs::write(&file, b"\0binary image").unwrap();
        let mut backend = super::LocalBackend::new("host", &root, Default::default());
        backend.index = crate::index::IndexManager::cached_test_index(
            &root,
            temp.path().join("index.sqlite3"),
            &[(&file, "extracted needle")],
        );
        let result = backend
            .search_text_bounded(
                "extracted needle",
                5,
                0,
                super::SearchMode::Literal,
                vec![],
                vec![root.display().to_string()],
            )
            .await
            .unwrap();
        assert!(result
            .hits
            .iter()
            .any(|hit| hit.path == file.display().to_string() && !hit.live_rg));
    }

    #[tokio::test]
    async fn scoped_fresh_search_skips_disjoint_remote_index() {
        let temp = tempfile::tempdir().unwrap();
        let local = temp.path().join("local");
        std::fs::create_dir(&local).unwrap();
        std::fs::write(local.join("fresh.txt"), "scoped fresh needle\n").unwrap();
        let store =
            crate::remote_index::RemoteIndexStore::open(crate::config::RemoteIndexStoreConfig {
                index_host: "host".into(),
                path: temp.path().join("remote.sqlite3"),
                allowed_source_hosts: vec!["other".into()],
                allowed_roots: std::collections::BTreeMap::from([(
                    "other".into(),
                    std::collections::BTreeMap::from([(
                        "docs".into(),
                        temp.path().join("elsewhere"),
                    )]),
                )]),
            })
            .unwrap();
        let mut backend = super::LocalBackend::new("host", &local, Default::default());
        backend.remote_index = Some(store);
        let unrelated = temp.path().join("unrelated.txt");
        std::fs::write(&unrelated, "indexed elsewhere").unwrap();
        backend.index = crate::index::IndexManager::cached_test_index(
            temp.path(),
            temp.path().join("local-index.sqlite3"),
            &[(&unrelated, "indexed elsewhere")],
        );
        let outcome = backend
            .search_text_bounded(
                "scoped fresh needle",
                5,
                0,
                super::SearchMode::Literal,
                vec![],
                vec![local.display().to_string()],
            )
            .await
            .unwrap();
        assert!(!outcome.partial, "{:?}", outcome.partial_error);
        assert!(outcome
            .hits
            .iter()
            .any(|hit| hit.path.ends_with("fresh.txt")));
    }

    #[tokio::test]
    async fn rootless_search_publishes_hot_index_hits() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("catalog.txt");
        std::fs::write(&path, "hot indexed needle\n").unwrap();
        let hot = crate::index::IndexManager::cached_test_index(
            temp.path(),
            temp.path().join("hot.sqlite3"),
            &[(&path, "hot indexed needle\n")],
        );
        let mut backend = super::LocalBackend::new("host", temp.path(), Default::default());
        backend.limits.hot_index_roots = vec!["local".into()];
        backend.index = crate::index::IndexManager::disabled();
        backend.index.set_hot_index(hot);
        let received = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let output = received.clone();
        let publish = std::sync::Arc::new(move |hits: Vec<super::SearchHit>, _: bool| {
            output.lock().unwrap().extend(hits);
        });
        backend
            .search_text_parallel_streaming(
                "hot indexed needle",
                5,
                5,
                0,
                super::SearchMode::Literal,
                vec![],
                vec![],
                std::time::Duration::from_secs(3),
                None,
                Some(publish),
            )
            .await
            .unwrap();
        assert!(received
            .lock()
            .unwrap()
            .iter()
            .any(|hit| hit.path == path.display().to_string() && !hit.live_rg));
    }

    #[tokio::test]
    async fn parallel_search_prefers_index_and_keeps_fresh_lines() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("docs");
        std::fs::create_dir(&root).unwrap();
        let indexed = root.join("z-indexed");
        let fresh = root.join("a-fresh");
        let store =
            crate::remote_index::RemoteIndexStore::open(crate::config::RemoteIndexStoreConfig {
                index_host: "reader".into(),
                path: temp.path().join("snapshot.db"),
                allowed_source_hosts: vec!["host".into()],
                allowed_roots: std::collections::BTreeMap::from([(
                    "host".into(),
                    std::collections::BTreeMap::from([("docs".into(), root.clone())]),
                )]),
            })
            .unwrap();
        store
            .upsert(crate::remote_index::RemoteDocument {
                source_host: "host".into(),
                root_name: "docs".into(),
                path: indexed.clone(),
                size: 16,
                mtime_ns: 1,
                source_read_authorized: true,
                body: "marker snapshot".into(),
            })
            .unwrap();
        std::fs::write(&indexed, "marker disk").unwrap();
        std::fs::write(&fresh, "marker fresh").unwrap();
        let mut backend = super::LocalBackend::new("host", &root, Default::default());
        backend.remote_index = Some(store);
        let published = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = published.clone();
        let callback =
            std::sync::Arc::new(move |hits: Vec<super::SearchHit>, _index_done: bool| {
                recorded.lock().unwrap().extend(hits);
            });
        backend
            .search_text_parallel_streaming(
                "marker",
                5,
                5,
                0,
                super::SearchMode::Ranked,
                vec![],
                vec![],
                std::time::Duration::from_secs(2),
                Some(vec![root.display().to_string()]),
                Some(callback),
            )
            .await
            .unwrap();
        assert!(published
            .lock()
            .unwrap()
            .iter()
            .any(|hit| hit.text == "marker snapshot"));
        let run = || {
            backend.search_text_parallel(
                "marker",
                5,
                5,
                0,
                super::SearchMode::Ranked,
                vec![],
                vec![],
                std::time::Duration::from_secs(2),
                Some(vec![root.display().to_string()]),
            )
        };
        let result = run().await.unwrap();
        assert_eq!(
            result
                .hits
                .iter()
                .map(|hit| hit.text.as_str())
                .collect::<Vec<_>>(),
            ["marker snapshot", "marker fresh"]
        );
        std::fs::remove_dir_all(&root).unwrap();
        let result = run().await.unwrap();
        assert!(result.partial);
        assert_eq!(result.hits[0].text, "marker snapshot");
    }

    #[tokio::test]
    async fn remote_root_alias_search_fails_closed_without_caller_acl() {
        let temp = tempfile::tempdir().unwrap();
        let local_root = temp.path().join("local");
        std::fs::create_dir(&local_root).unwrap();
        let source_root = temp.path().join("source-docs");
        let source_path = source_root.join("pilot.md");
        let store =
            crate::remote_index::RemoteIndexStore::open(crate::config::RemoteIndexStoreConfig {
                index_host: "server-44".into(),
                path: temp.path().join("remote.sqlite3"),
                allowed_source_hosts: vec!["server-100".into()],
                allowed_roots: std::collections::BTreeMap::from([(
                    "server-100".into(),
                    std::collections::BTreeMap::from([("docs".into(), source_root.clone())]),
                )]),
            })
            .unwrap();
        store
            .upsert(crate::remote_index::RemoteDocument {
                source_host: "server-100".into(),
                root_name: "docs".into(),
                path: source_path.clone(),
                size: 40,
                mtime_ns: 1,
                source_read_authorized: true,
                body: "remote scoped pilot marker".into(),
            })
            .unwrap();
        let local_match = local_root.join("unrelated.md");
        std::fs::write(&local_match, "remote scoped pilot marker").unwrap();
        let backend = super::LocalBackend {
            host_id: "server-44".into(),
            root: local_root.clone(),
            root_paths: std::collections::BTreeMap::from([("local".into(), vec![local_root])]),
            limits: Default::default(),
            exclude_globs: Vec::new(),
            index: crate::index::IndexManager::disabled(),
            remote_index: Some(store),
            cloud_index: None,
        };

        let result = backend
            .search_text_bounded(
                "remote scoped pilot",
                5,
                0,
                super::SearchMode::Literal,
                Vec::new(),
                vec!["docs".into()],
            )
            .await
            .unwrap();
        assert!(result.hits.is_empty());
        assert!(result.partial);
        assert!(result
            .partial_error
            .as_deref()
            .unwrap_or_default()
            .contains("caller identity"));

        let excluded = backend
            .search_text_bounded(
                "remote scoped pilot",
                5,
                0,
                super::SearchMode::Literal,
                vec!["!**/pilot.md".into()],
                vec!["docs".into()],
            )
            .await
            .unwrap();
        assert!(excluded.hits.is_empty());
        assert!(excluded.partial);
        assert!(local_match.is_file());
    }

    #[tokio::test]
    async fn live_scans_use_configured_exclusions_not_repository_ignore_files() {
        // Focused integration, expected <1s/max5s. Real rg over an unindexed
        // tree: the index does not interpret repository ignore files either.
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(temp.path().join(".ignore"), "needle.txt\nblocked.txt\n").unwrap();
        let needle = temp.path().join("needle.txt");
        std::fs::write(&needle, "live needle\n").unwrap();
        std::fs::write(temp.path().join("blocked.txt"), "live needle\n").unwrap();
        let backend = super::LocalBackend {
            host_id: "test".into(),
            root: temp.path().into(),
            root_paths: std::collections::BTreeMap::from([(
                "local".into(),
                vec![temp.path().into()],
            )]),
            limits: Default::default(),
            exclude_globs: vec!["**/blocked.txt".into()],
            index: crate::index::IndexManager::disabled(),
            remote_index: None,
            cloud_index: None,
        };
        for mode in [super::SearchMode::Literal, super::SearchMode::Regex] {
            let result = backend
                .search_text_bounded("live needle", 5, 0, mode, vec![], vec!["local".into()])
                .await
                .unwrap();
            assert!(!result.partial);
            assert_eq!(result.hits.len(), 1);
            assert_eq!(result.hits[0].path, needle.display().to_string());
        }
        let paths = backend
            .find_paths_bounded("needle.txt", 5, vec!["local".into()])
            .await
            .unwrap();
        assert!(!paths.partial);
        assert_eq!(paths.hits.len(), 1);
        assert_eq!(paths.hits[0].path, needle.display().to_string());
        let blocked = backend
            .find_paths_bounded("blocked.txt", 5, vec!["local".into()])
            .await
            .unwrap();
        assert!(!blocked.partial);
        assert!(blocked.hits.is_empty());
    }

    #[tokio::test]
    async fn empty_cached_index_does_not_hide_existing_live_text() {
        // Focused integration, expected <1s/max5s. Real SQLite+rg, no watcher
        // timing: model a retained index whose completed baseline missed a file.
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("scope");
        std::fs::create_dir(&root).unwrap();
        let hostname = root.join("hostname");
        std::fs::write(&hostname, "server-100\n").unwrap();
        let backend = super::LocalBackend {
            host_id: "test".into(),
            root: root.clone(),
            root_paths: std::collections::BTreeMap::from([("local".into(), vec![root.clone()])]),
            limits: Default::default(),
            exclude_globs: Vec::new(),
            index: crate::index::IndexManager::cached_test_index(
                &root,
                temp.path().join("index.sqlite"),
                &[],
            ),
            remote_index: None,
            cloud_index: None,
        };
        for globs in [vec![], vec!["**/hostname".into()]] {
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                backend.search_text_bounded(
                    "server",
                    5,
                    0,
                    super::SearchMode::CaseInsensitiveLiteral,
                    globs,
                    vec!["local".into()],
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(!result.partial);
            assert_eq!(result.hits.len(), 1);
            assert_eq!(result.hits[0].path, hostname.display().to_string());
            assert_eq!(result.hits[0].text, "server-100");
        }
    }

    #[tokio::test]
    async fn cached_pdf_text_does_not_fall_back_to_binary_scan() {
        // Focused integration, expected <1s/max5s. Real SQLite cached extraction
        // over a real non-text PDF fixture; success cannot come from raw rg.
        let temp = tempfile::tempdir().unwrap();
        let pdf = temp.path().join("scan.pdf");
        std::fs::write(&pdf, b"%PDF\0raw bytes without extracted text").unwrap();
        let backend = super::LocalBackend {
            host_id: "test".into(),
            root: temp.path().into(),
            root_paths: std::collections::BTreeMap::from([(
                "local".into(),
                vec![temp.path().into()],
            )]),
            limits: Default::default(),
            exclude_globs: Vec::new(),
            index: crate::index::IndexManager::cached_test_index(
                temp.path(),
                temp.path().join("index.sqlite"),
                &[(&pdf, "needle cached PDF extraction")],
            ),
            remote_index: None,
            cloud_index: None,
        };
        let result = backend
            .search_text_bounded(
                "needle",
                5,
                0,
                super::SearchMode::Literal,
                vec!["**/*.pdf".into()],
                vec!["local".into()],
            )
            .await
            .unwrap();
        assert!(!result.partial);
        assert_eq!(result.hits.len(), 1);
        assert_eq!(result.hits[0].text, "needle cached PDF extraction");
    }

    #[tokio::test]
    async fn preview_reads_primary_search_result_with_named_roots_and_rejects_escape() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp.path().join("primary");
        let extra = temp.path().join("extra");
        std::fs::create_dir_all(&primary).unwrap();
        std::fs::create_dir_all(&extra).unwrap();
        let path = primary.join("needle.txt");
        std::fs::write(&path, b"needle preview\n").unwrap();
        std::fs::write(extra.join("extra.txt"), b"extra preview\n").unwrap();
        let outside = temp.path().join("outside.txt");
        std::fs::write(&outside, b"outside\n").unwrap();
        let backend = super::LocalBackend {
            host_id: "test".into(),
            root: primary.clone(),
            root_paths: std::collections::BTreeMap::from([
                ("local".into(), vec![primary.clone()]),
                ("extra".into(), vec![extra.clone()]),
            ]),
            limits: Default::default(),
            exclude_globs: Vec::new(),
            index: crate::index::IndexManager::disabled(),
            remote_index: None,
            cloud_index: None,
        };
        let partial = primary.join("partial.txt");
        std::fs::write(&partial, b"first line\n\xffunreadable trailing bytes").unwrap();
        let preview = backend
            .read_text(&partial, Some(1), Some(1))
            .expect("a bounded line read must not decode bytes beyond its window");
        assert_eq!(preview[0].lines[0].text, "first line");
        assert!(backend.read_text(&partial, None, None).is_err());
        let key = primary.join("notes.md");
        std::fs::write(
            &key,
            b"-----BEGIN OPENSSH PRIVATE KEY-----\nshortbody\n-----END OPENSSH PRIVATE KEY-----\nafter\n",
        )
        .unwrap();
        let ranged = backend.read_text(&key, Some(2), Some(4)).unwrap();
        assert_eq!(
            ranged[0].lines[0].text,
            crate::redact::MASK,
            "range inside a key"
        );
        assert_eq!(ranged[0].lines[2].text, "after");
        let quoted = primary.join("quoted.md");
        std::fs::write(&quoted, b"PASSWORD=\"first\nsecond\"\nvisible\n").unwrap();
        let read = backend.read_text(&quoted, None, None).unwrap();
        let texts = |value: &serde_json::Value| -> Vec<String> {
            value[0]["lines"]
                .as_array()
                .unwrap()
                .iter()
                .map(|line| line["text"].as_str().unwrap().to_owned())
                .collect()
        };
        let once = serde_json::to_value(&read).unwrap();
        let twice = crate::redact::redact_value(once.clone());
        assert!(!once.to_string().contains("first"));
        assert_eq!(texts(&twice)[2], "visible", "response pass keeps visible");
        assert_eq!(texts(&twice), texts(&once));
        let giant_line = primary.join("giant-line.txt");
        std::fs::write(
            &giant_line,
            vec![b'x'; super::MAX_BOUNDED_TEXT_READ_BYTES + 1],
        )
        .unwrap();
        let bounded_error = backend
            .read_text(&giant_line, Some(1), Some(1))
            .expect_err("bounded preview reads must stop at the hard byte limit");
        assert!(bounded_error
            .to_string()
            .contains("1048576 byte read limit"));
        assert_eq!(backend.default_search_roots(), vec![extra.clone()]);
        let found = backend
            .find_paths_bounded("needle", 5, vec!["local".into()])
            .await
            .unwrap();
        assert_eq!(found.hits.len(), 1);
        assert!(!backend
            .read_text(std::path::Path::new(&found.hits[0].path), None, None)
            .unwrap()
            .is_empty());
        assert!(backend
            .read_text(&extra.join("extra.txt"), None, None)
            .is_ok());
        assert!(backend.read_text(&outside, None, None).is_err());
        assert!(backend
            .read_text(&primary.join("../outside.txt"), None, None)
            .is_err());
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&outside, primary.join("escape.txt")).unwrap();
            assert!(backend
                .read_text(&primary.join("escape.txt"), None, None)
                .is_err());
        }
    }
    #[tokio::test]
    async fn local_search_results_include_real_metadata_and_preserve_remote_fields() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("needle.txt");
        std::fs::write(&path, b"needle\n").unwrap();
        let backend = super::LocalBackend {
            host_id: "test".into(),
            root: temp.path().into(),
            root_paths: std::collections::BTreeMap::from([(
                "local".into(),
                vec![temp.path().into()],
            )]),
            limits: Default::default(),
            exclude_globs: Vec::new(),
            index: crate::index::IndexManager::disabled(),
            remote_index: None,
            cloud_index: None,
        };
        let expected = backend.list_directory(temp.path()).unwrap().remove(0);
        let paths = backend
            .find_paths_bounded("needle", 5, Vec::new())
            .await
            .unwrap();
        let text = backend
            .search_text_bounded(
                "needle",
                5,
                0,
                super::SearchMode::Literal,
                Vec::new(),
                Vec::new(),
            )
            .await
            .unwrap();
        for result in [paths, text] {
            assert_eq!(result.hits.len(), 1);
            let hit = &result.hits[0];
            assert_eq!(hit.size, Some(7));
            assert_eq!(hit.modified_ms, expected.modified_ms);
            assert_eq!(hit.created_ms, expected.created_ms);
            let decoded: super::SearchHit =
                serde_json::from_value(serde_json::to_value(hit).unwrap()).unwrap();
            assert_eq!(decoded.size, hit.size);
        }
        let mut remote = vec![super::SearchHit {
            score: None,
            host_id: "other".into(),
            path: path.display().to_string(),
            size: Some(999),
            modified_ms: Some(10),
            created_ms: Some(3),
            ..Default::default()
        }];
        backend.enrich_search_metadata(&mut remote);
        assert_eq!(remote[0].size, Some(999));
        assert_eq!(remote[0].created_ms, Some(3));
        let old: super::SearchHit = serde_json::from_value(
            serde_json::json!({"host_id":"old", "path":"/old", "line_number":0,"context":[]}),
        )
        .unwrap();
        assert_eq!(old.size, None);
        assert_eq!(old.created_ms, None);
    }
    #[test]
    fn browse_creation_time_matches_real_filesystem_metadata() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("file.txt");
        std::fs::write(&path, b"hello").unwrap();
        let backend = super::LocalBackend {
            host_id: "test".into(),
            root: temp.path().into(),
            root_paths: std::collections::BTreeMap::from([(
                "local".into(),
                vec![temp.path().into()],
            )]),
            limits: Default::default(),
            exclude_globs: Vec::new(),
            index: crate::index::IndexManager::disabled(),
            remote_index: None,
            cloud_index: None,
        };
        let entries = backend.list_directory(temp.path()).unwrap();
        let expected = std::fs::metadata(&path)
            .unwrap()
            .created()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .and_then(|duration| u64::try_from(duration.as_millis()).ok());
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].created_ms, expected);
        assert_eq!(entries[0].size, Some(5));
    }
    #[test]
    fn older_directory_metadata_has_unknown_created_date() {
        let entry: super::DirectoryEntry = serde_json::from_value(serde_json::json!({
            "name":"old.txt", "path":"/old.txt", "kind":"file", "size":3, "modified_ms":42
        }))
        .unwrap();
        assert_eq!(entry.created_ms, None);
        assert_eq!(entry.modified_ms, Some(42));
    }
    use super::{non_readable_traversal_diagnostic, permission_only_traversal_diagnostic};

    #[test]
    fn non_readable_traversal_errors_have_one_safe_diagnostic_for_text_and_paths() {
        for stderr in [
            b"rg: ./Library/Mobile Documents: Operation not permitted (os error 1)\n".as_slice(),
            b"rg: ./iCloud: Permission denied (os error 13)\n".as_slice(),
            b"rg: ./volume: Input/output error (os error 5)\n".as_slice(),
            b"rg: ./Library/Mobile Documents: Resource deadlock avoided\n".as_slice(),
        ] {
            assert_eq!(
                non_readable_traversal_diagnostic(stderr).as_deref(),
                Some("some configured paths were not readable")
            );
        }
    }

    #[test]
    fn malformed_queries_are_not_misclassified_as_traversal_errors() {
        assert!(non_readable_traversal_diagnostic(b"regex parse error:\n    (\n").is_none());
    }

    #[test]
    fn only_permission_diagnostics_are_safe_to_ignore() {
        assert!(permission_only_traversal_diagnostic(
            b"rg: ./private: Permission denied (os error 13)\n"
        ));
        assert!(permission_only_traversal_diagnostic(
            b"rg: .\\ntuser.dat.LOG1: file is in use by another process (os error 32)\n"
        ));
        assert!(permission_only_traversal_diagnostic(
            b"rg: .\\OneDrive\\photo.jpg: cloud placeholder unavailable (os error 1920)\n"
        ));
        assert!(permission_only_traversal_diagnostic(
            b"rg: .\\ntuser.dat.LOG1: file is busy (os error 32)\nrg: .\\OneDrive\\photo.jpg: offline placeholder (os error 1920)\n"
        ));
        assert!(!permission_only_traversal_diagnostic(
            b"rg: ./volume: Input/output error (os error 5)\n"
        ));
    }
}

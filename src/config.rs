use crate::topology::PeerConfig;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

/// Credential files never enter the index or live search results.
pub const SECRET_EXCLUDE_GLOBS: &[&str] = &[
    "**/.credentials.json",
    "**/credentials.json",
    "**/.git-credentials",
    "**/.netrc",
    "**/.pgpass",
    "**/.npmrc",
    "**/.pypirc",
    "**/.env",
    "**/.env.*",
    "**/*.env",
    "**/*.env.*",
    "**/.ssh/**",
    "**/.gnupg/**",
    "**/.aws/credentials",
    "**/.docker/config.json",
    "**/.kube/config",
    "**/.config/gh/hosts.yml",
    "**/.codex/auth.json",
    "**/auth.json",
    "**/*.pem",
    "**/*.key",
    "**/*.p12",
    "**/*.pfx",
    "**/id_rsa*",
    "**/id_ecdsa*",
    "**/id_ed25519*",
    "**/*token*.json",
    "**/*secret*",
];

pub fn default_exclude_globs() -> Vec<String> {
    default_exclude_globs_for(false)
}

pub fn default_exclude_globs_for(index_secret_files: bool) -> Vec<String> {
    let secrets =
        (!index_secret_files).then(|| SECRET_EXCLUDE_GLOBS.iter().map(|glob| (*glob).to_owned()));
    secrets
        .into_iter()
        .flatten()
        .chain(base_exclude_globs())
        .collect()
}

fn base_exclude_globs() -> Vec<String> {
    [
        "**/containerd/**",
        "**/herder-artifacts/**",
        "**/overlay2/**",
        "**/avd-download/**",
        "**/captcha_dataset/**",
        "**/captcha-dataset/**",
        "**/captcha_samples/**",
        "**/captcha_rejected/**",
        "**/captcha-rejected/**",
        "**/rutube/state/**/captcha_*/**",
        "**/captcha-train/**",
        "**/captcha-train-*/**",
        "**/captcha_train/**",
        "**/Android/Sdk/**",
        "**/Android/SDK/**",
        "**/.android/**",
        "**/Android/sdk/**",
        "**/android-sdk/**",
        "**/android-sdk-*/**",
        "**/android-studio*/**",
        "**/.npm/**",
        "**/.yarn/cache/**",
        "**/site-packages/**",
        "**/dist-packages/**",
        "**/.virtualenvs/**",
        "**/.venvs/**",
        "**/pyenv/versions/**",
        "**/.pyenv/versions/**",
        "**/.gradle/caches/**",
        "**/.gradle/wrapper/**",
        "**/.m2/repository/**",
        "**/.rustup/toolchains/**",
        "**/Pods/**",
        "**/vendor/bundle/**",
        "**/browser-cache/**",
        "**/pkg/mod/**",
        "**/.nuget/packages/**",
        "**/.pub-cache/**",
        "**/.dart_tool/**",
        "**/Carthage/Checkouts/**",
        "**/Carthage/Build/**",
        "**/Library/Developer/Xcode/DerivedData/**",
        "**/Library/Developer/CoreSimulator/**",
        "**/.qoder-server/extensions/**",
        "**/.qoder/extensions/**",
        "**/.cursor/extensions/**",
        "**/.cursor-server/extensions/**",
        "**/.windsurf/extensions/**",
        "**/.windsurf-server/extensions/**",
        "**/.antigravity/extensions/**",
        "**/.local/share/zed/extensions/**",
        "**/.vscode/extensions/**",
        "**/.vscode-server/extensions/**",
        "**/.vscode-server/bin/**",
        "**/.git/**",
        "**/.svn/**",
        "**/.hg/**",
        "**/node_modules/**",
        "**/.pnpm-store/**",
        "**/bower_components/**",
        "**/venv/**",
        "**/.venv/**",
        "**/__pycache__/**",
        "**/.tox/**",
        "**/.nox/**",
        "**/.pytest_cache/**",
        "**/.mypy_cache/**",
        "**/.ruff_cache/**",
        "**/target/**",
        "**/dist/**",
        "**/build/**",
        "**/out/**",
        "**/.next/**",
        "**/.nuxt/**",
        "**/coverage/**",
        "**/.cache/**",
        "**/cache/**",
        "**/caches/**",
        "**/Caches/**",
        "**/.tmp/**",
        "**/.tmpbin/**",
        "**/forensics_out/**",
        "**/tmp/**",
        "**/temp/**",
        "**/logs/**",
        "**/log/**",
        "**/*.log",
        "**/.cargo/registry/**",
        "**/.cargo/git/**",
        "**/.rustup/**",
        "**/.local/go/**",
        "**/go/pkg/mod/**",
        "**/.browseros/**",
        "**/.playwright-cli/**",
        "**/.agent-browser/**",
        "**/playwright-report/**",
        "**/test-results/**",
        "**/.codex/sessions/**",
        "**/.codex/archived_sessions/**",
        "**/.codex/plugins/cache/**",
        "**/.local/share/Trash/**",
        "**/diag-live/**",
        "**/.grepmesh-jobs/**",
        "proc/**",
        "sys/**",
        "dev/**",
        "run/**",
        "**/proc/**",
        "**/sys/**",
        "**/dev/**",
        "**/run/**",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LimitsConfig {
    #[serde(default = "default_max_results")]
    pub max_results: usize,
    #[serde(default = "default_context_lines")]
    pub context_lines: usize,
    #[serde(default = "default_max_response_bytes")]
    pub max_response_bytes: usize,
    #[serde(default = "default_peer_timeout_ms")]
    pub peer_timeout_ms: u64,
    #[serde(default = "default_overall_timeout_ms")]
    pub overall_timeout_ms: u64,
    #[serde(default = "default_search_budget_ms")]
    pub search_budget_ms: u64,
    /// Maximum time for the background index lane.
    #[serde(default = "default_search_index_lane_timeout_ms")]
    pub search_index_lane_timeout_ms: u64,
    /// Maximum time for the background live ripgrep lane.
    #[serde(default = "default_search_live_lane_timeout_ms")]
    pub search_live_lane_timeout_ms: u64,
    /// Stop one live scan after this much raw ripgrep output (0: no bound). Not the size of the
    /// answer: that is paged.
    #[serde(default = "default_search_live_output_bytes")]
    pub search_live_output_bytes: usize,
    /// Threads of one live scan (0: ripgrep chooses). A large home on a fast disk needs more than
    /// the default, which spares slow disks and small machines.
    #[serde(default = "default_search_live_threads")]
    pub search_live_threads: usize,
    /// Additional exclusions for live ripgrep only; the index remains searchable.
    #[serde(default)]
    pub search_live_exclude_globs: Vec<String>,
    /// Socket of the root service that finds a typed value in files this user cannot read
    /// (see `grepmesh-mcp --places`). Without it such files stay unsearched.
    #[serde(default)]
    pub search_places_socket: Option<PathBuf>,
    /// Skip nested live scan roots when an ancestor covers the same filesystem.
    #[serde(default)]
    pub search_live_deduplicate_roots: bool,
    /// Optional small, independently maintained index for latency-sensitive roots.
    #[serde(default)]
    pub hot_index_path: Option<PathBuf>,
    #[serde(default)]
    pub hot_index_roots: Vec<String>,
    /// Signed loopback cloud bridges serve historical corpora whose bounded
    /// scan can exceed a LAN peer's interactive budget. This deadline is
    /// independent of peer_timeout_ms so a slow corpus is reported as a slow
    /// partial source instead of a failed transport.
    #[serde(default = "default_cloud_timeout_ms")]
    pub cloud_timeout_ms: u64,
    #[serde(default = "default_max_file_bytes")]
    pub max_file_bytes: u64,
    /// Independent ceiling for an asynchronous search job. This must exceed
    /// the foreground wait budget; it is not the synchronous fan-out timeout.
    #[serde(default = "default_search_job_timeout_ms")]
    pub search_job_timeout_ms: u64,
    /// After the first host finishes, hosts still running get this long before
    /// the job reports them partial. Late hits are still appended. 0 disables.
    #[serde(default = "default_search_straggler_grace_ms")]
    pub search_straggler_grace_ms: u64,
    #[serde(default = "default_search_job_ttl_ms")]
    pub search_job_ttl_ms: u64,
    #[serde(default = "default_search_job_max_bytes")]
    pub search_job_max_bytes: u64,
    #[serde(default = "default_search_job_store_max_bytes")]
    pub search_job_store_max_bytes: u64,
    /// Minimum delay between automatic full index reconciliations. Watcher
    /// events during the delay are coalesced into one later pass.
    #[serde(default = "default_full_rebuild_min_interval_ms")]
    pub full_rebuild_min_interval_ms: u64,
    #[serde(default = "default_full_rebuild_min_free_percent")]
    pub full_rebuild_min_free_percent: f64,
    #[serde(default = "default_full_rebuild_max_io_pressure_percent")]
    pub full_rebuild_max_io_pressure_percent: f64,
    #[serde(default)]
    pub index_activity: IndexActivityConfig,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IndexActivityConfig {
    /// Optional subset of named search roots to watch and index locally.
    #[serde(default)]
    pub indexed_roots: Vec<String>,
    /// Positive source-only allowlist: JSON {"version":1,"files":[absolute paths]}.
    /// Loaded at startup; invalid/missing manifests fail closed.
    #[serde(default)]
    pub source_manifest: Option<PathBuf>,
    #[serde(default = "default_activity_window_ms")]
    pub window_ms: u64,
    #[serde(default = "default_hot_event_threshold")]
    pub hot_event_threshold: u64,
    #[serde(default = "default_hot_changed_bytes_threshold")]
    pub hot_changed_bytes_threshold: u64,
    #[serde(default = "default_hot_debounce_ms")]
    pub hot_debounce_ms: u64,
    #[serde(default = "default_hot_cooldown_ms")]
    pub hot_cooldown_ms: u64,
    #[serde(default)]
    pub metadata_only_globs: Vec<String>,
    #[serde(default)]
    pub exclude_globs: Vec<String>,
    /// Runtime-only roots that need independent activity buckets. The server
    /// populates this from explicitly configured remote index source roots.
    #[serde(skip)]
    pub activity_bucket_roots: Vec<PathBuf>,
}

fn default_activity_window_ms() -> u64 {
    60_000
}
fn default_hot_event_threshold() -> u64 {
    300
}
fn default_hot_changed_bytes_threshold() -> u64 {
    256 * 1024 * 1024
}
fn default_hot_debounce_ms() -> u64 {
    30_000
}
fn default_hot_cooldown_ms() -> u64 {
    60 * 60 * 1_000
}

impl Default for IndexActivityConfig {
    fn default() -> Self {
        Self {
            window_ms: default_activity_window_ms(),
            source_manifest: None,
            indexed_roots: Vec::new(),
            hot_event_threshold: default_hot_event_threshold(),
            hot_changed_bytes_threshold: default_hot_changed_bytes_threshold(),
            hot_debounce_ms: default_hot_debounce_ms(),
            hot_cooldown_ms: default_hot_cooldown_ms(),
            metadata_only_globs: Vec::new(),
            exclude_globs: Vec::new(),
            activity_bucket_roots: Vec::new(),
        }
    }
}

/// A caller may ask for this many results; `max_results` is what it gets without asking.
const MOST_RESULTS: usize = crate::secret_search::EVERY_PLACE;

impl LimitsConfig {
    pub(crate) fn result_limit(&self, asked: Option<usize>) -> usize {
        asked.map_or(self.max_results, |asked| {
            asked.min(self.max_results.max(MOST_RESULTS))
        })
    }
}

fn default_max_results() -> usize {
    64
}
fn default_context_lines() -> usize {
    2
}
fn default_max_response_bytes() -> usize {
    128 * 1024
}
fn default_peer_timeout_ms() -> u64 {
    2_000
}
fn default_search_budget_ms() -> u64 {
    1_500
}
fn default_search_index_lane_timeout_ms() -> u64 {
    // Long searches run as MCP tasks, so a lane is bounded by the job deadline,
    // not by a synchronous-call budget.
    10 * 60 * 1_000
}
fn default_search_live_threads() -> usize {
    2
}
fn default_search_live_output_bytes() -> usize {
    64 * 1024 * 1024
}
fn default_search_live_lane_timeout_ms() -> u64 {
    10 * 60 * 1_000
}
fn default_overall_timeout_ms() -> u64 {
    5_000
}
fn default_cloud_timeout_ms() -> u64 {
    75_000
}
fn default_max_file_bytes() -> u64 {
    16 * 1024 * 1024
}
fn default_search_straggler_grace_ms() -> u64 {
    20_000
}
fn default_search_job_timeout_ms() -> u64 {
    10 * 60 * 1_000
}
fn default_search_job_ttl_ms() -> u64 {
    30 * 60 * 1_000
}
fn default_search_job_max_bytes() -> u64 {
    8 * 1024 * 1024
}
fn default_search_job_store_max_bytes() -> u64 {
    64 * 1024 * 1024
}
fn default_full_rebuild_min_interval_ms() -> u64 {
    7 * 24 * 60 * 60 * 1_000
}
fn default_full_rebuild_min_free_percent() -> f64 {
    20.0
}
fn default_full_rebuild_max_io_pressure_percent() -> f64 {
    20.0
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_results: default_max_results(),
            context_lines: default_context_lines(),
            max_response_bytes: default_max_response_bytes(),
            peer_timeout_ms: default_peer_timeout_ms(),
            overall_timeout_ms: default_overall_timeout_ms(),
            search_budget_ms: default_search_budget_ms(),
            search_index_lane_timeout_ms: default_search_index_lane_timeout_ms(),
            search_live_lane_timeout_ms: default_search_live_lane_timeout_ms(),
            search_live_output_bytes: default_search_live_output_bytes(),
            search_live_threads: default_search_live_threads(),
            search_live_exclude_globs: Vec::new(),
            search_places_socket: None,
            search_live_deduplicate_roots: false,
            hot_index_path: None,
            hot_index_roots: Vec::new(),
            cloud_timeout_ms: default_cloud_timeout_ms(),
            max_file_bytes: default_max_file_bytes(),
            search_job_timeout_ms: default_search_job_timeout_ms(),
            search_straggler_grace_ms: default_search_straggler_grace_ms(),
            search_job_ttl_ms: default_search_job_ttl_ms(),
            search_job_max_bytes: default_search_job_max_bytes(),
            search_job_store_max_bytes: default_search_job_store_max_bytes(),
            full_rebuild_min_interval_ms: default_full_rebuild_min_interval_ms(),
            full_rebuild_min_free_percent: default_full_rebuild_min_free_percent(),
            full_rebuild_max_io_pressure_percent: default_full_rebuild_max_io_pressure_percent(),
            index_activity: IndexActivityConfig::default(),
        }
    }
}

/// Persistent content index for files reachable through rclone.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct CloudIndexConfig {
    /// Rclone paths such as `yadisk:` or `local:/tmp/sample`.
    pub remotes: Vec<String>,
    /// SQLite database containing remote metadata and extracted bodies.
    pub path: PathBuf,
    /// rclone executable used for listing and downloads.
    pub rclone: PathBuf,
    /// `fast` indexes only small plain files; `full` also converts Office/PDF files.
    pub mode: CloudIndexMode,
    /// Maximum object size read by the content index.
    pub max_file_bytes: u64,
    /// A successful update is reused for this many milliseconds by searches.
    pub refresh_ms: u64,
    /// Additional remote-path globs to skip.
    pub exclude_globs: Vec<String>,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CloudIndexMode {
    Fast,
    Full,
}

impl Default for CloudIndexMode {
    fn default() -> Self {
        Self::Full
    }
}

impl Default for CloudIndexConfig {
    fn default() -> Self {
        Self {
            remotes: Vec::new(),
            path: PathBuf::from("/var/lib/grepmesh-mcp/cloud-index.sqlite3"),
            rclone: PathBuf::from("rclone"),
            mode: CloudIndexMode::Full,
            max_file_bytes: 64 * 1024 * 1024,
            refresh_ms: 60_000,
            exclude_globs: Vec::new(),
        }
    }
}

const DEFAULT_BACKUP_CATALOG_STALE_AFTER_MS: u64 = 24 * 60 * 60 * 1_000;

/// Optional, fixture-only configuration for the local backup catalog.
///
/// It names no object-store endpoint or credential. `fixture_path` remains
/// process configuration and is not part of the browser-facing catalog model.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct BackupCatalogConfig {
    #[serde(default)]
    pub provider_alias: Option<String>,
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub fixture_path: Option<PathBuf>,
    #[serde(default = "default_backup_catalog_stale_after_ms")]
    pub stale_after_ms: u64,
}

fn default_backup_catalog_stale_after_ms() -> u64 {
    DEFAULT_BACKUP_CATALOG_STALE_AFTER_MS
}

impl BackupCatalogConfig {
    pub fn effective_stale_after_ms(&self) -> u64 {
        if self.stale_after_ms == 0 {
            DEFAULT_BACKUP_CATALOG_STALE_AFTER_MS
        } else {
            self.stale_after_ms
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct OcrConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// local or mesh; mesh never falls back to CPU inference on the client.
    #[serde(default = "default_ocr_backend")]
    pub backend: String,
    #[serde(default = "default_ocr_provider")]
    pub execution_provider: String,
    #[serde(default)]
    pub gpu_device_id: i32,
    #[serde(default = "default_ocr_gpu_memory")]
    pub gpu_mem_limit_bytes: usize,
    #[serde(default)]
    pub mesh_peers: Vec<PeerConfig>,
    /// Optional host scope for background OCR dispatch; empty permits configured peers.
    #[serde(default)]
    pub mesh_worker_hosts: Vec<String>,
    #[serde(default)]
    pub mesh_topology_cache_path: Option<PathBuf>,
    #[serde(default)]
    pub mesh_peer_token_env: Option<String>,
    #[serde(default)]
    pub mesh_relay_token_env: Option<String>,
    #[serde(default)]
    pub mesh_relay_origin: Option<String>,
    #[serde(default = "default_ocr_remote_timeout")]
    pub remote_timeout_ms: u64,
    #[serde(default = "default_ocr_det_model")]
    pub det_model: String,
    #[serde(default = "default_ocr_rec_model")]
    pub rec_model: String,
    #[serde(default = "default_ocr_dict")]
    pub dict: String,
    #[serde(default = "default_true")]
    pub pdf_fallback: bool,
    #[serde(default = "default_ocr_min_pdf_text_chars")]
    pub min_pdf_text_chars: usize,
    #[serde(default = "default_ocr_pdf_dpi")]
    pub pdf_dpi: u32,
    #[serde(default = "default_ocr_max_pdf_pages")]
    pub max_pdf_pages: usize,
    #[serde(default = "default_ocr_max_image_bytes")]
    pub max_image_bytes: u64,
    #[serde(default = "default_ocr_max_input_bytes")]
    pub max_input_bytes: u64,
    #[serde(default = "default_ocr_max_response_bytes")]
    pub max_response_bytes: u64,
}

impl Default for OcrConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            backend: default_ocr_backend(),
            execution_provider: default_ocr_provider(),
            gpu_device_id: 0,
            gpu_mem_limit_bytes: default_ocr_gpu_memory(),
            mesh_peers: Vec::new(),
            mesh_worker_hosts: Vec::new(),
            mesh_topology_cache_path: None,
            mesh_peer_token_env: None,
            mesh_relay_token_env: None,
            mesh_relay_origin: None,
            remote_timeout_ms: default_ocr_remote_timeout(),
            det_model: default_ocr_det_model(),
            rec_model: default_ocr_rec_model(),
            dict: default_ocr_dict(),
            pdf_fallback: true,
            min_pdf_text_chars: default_ocr_min_pdf_text_chars(),
            pdf_dpi: default_ocr_pdf_dpi(),
            max_pdf_pages: default_ocr_max_pdf_pages(),
            max_image_bytes: default_ocr_max_image_bytes(),
            max_input_bytes: default_ocr_max_input_bytes(),
            max_response_bytes: default_ocr_max_response_bytes(),
        }
    }
}

fn default_ocr_backend() -> String {
    "local".into()
}
fn default_ocr_provider() -> String {
    "cpu".into()
}
fn default_ocr_gpu_memory() -> usize {
    512 * 1024 * 1024
}
fn default_ocr_remote_timeout() -> u64 {
    90_000
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct ComputeConfig {
    pub enabled: bool,
    /// Explicit native execution provider: cuda (default), cpu, or Apple coreml.
    pub execution_provider: String,
    pub gpu_device_id: i32,
    pub max_payload_bytes: usize,
    pub min_free_vram_mb: u64,
    pub max_gpu_utilization_percent: u64,
    pub temp_dir: PathBuf,
}

impl Default for ComputeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            execution_provider: "cuda".into(),
            gpu_device_id: 0,
            max_payload_bytes: 32 * 1024 * 1024,
            min_free_vram_mb: 2560,
            max_gpu_utilization_percent: 70,
            temp_dir: PathBuf::from(".tmp/compute"),
        }
    }
}

fn default_ocr_det_model() -> String {
    "pp-ocrv6_tiny_det.onnx".to_string()
}
fn default_ocr_rec_model() -> String {
    "eslav_pp-ocrv5_mobile_rec.onnx".to_string()
}
fn default_ocr_dict() -> String {
    "ppocrv5_eslav_dict.txt".to_string()
}
fn default_ocr_min_pdf_text_chars() -> usize {
    64
}
fn default_ocr_pdf_dpi() -> u32 {
    180
}
fn default_ocr_max_pdf_pages() -> usize {
    200
}
fn default_ocr_max_image_bytes() -> u64 {
    256 * 1024 * 1024
}
fn default_ocr_max_input_bytes() -> u64 {
    32 * 1024 * 1024
}
fn default_ocr_max_response_bytes() -> u64 {
    64 * 1024 * 1024
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct SttConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_stt_backend")]
    pub backend: String,
    #[serde(default = "default_stt_model")]
    pub model: String,
    #[serde(default)]
    pub model_dir: Option<PathBuf>,
    #[serde(default)]
    pub remote_base_url: Option<String>,
    #[serde(default = "default_stt_api_key_env")]
    pub api_key_env: String,
    #[serde(default = "default_true")]
    pub auto_download: bool,
    #[serde(default = "default_max_media_bytes")]
    pub max_media_bytes: u64,
}

impl Default for SttConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            backend: default_stt_backend(),
            model: default_stt_model(),
            model_dir: None,
            remote_base_url: None,
            api_key_env: default_stt_api_key_env(),
            auto_download: true,
            max_media_bytes: default_max_media_bytes(),
        }
    }
}

fn default_stt_backend() -> String {
    "auto".to_string()
}
fn default_stt_model() -> String {
    "auto".to_string()
}
fn default_stt_api_key_env() -> String {
    "GREPMESH_STT_API_KEY".to_string()
}
fn default_true() -> bool {
    true
}
fn default_max_media_bytes() -> u64 {
    4 * 1024 * 1024 * 1024
}

/// Opt-in UserIO message cache adapter. Renders cached chat messages from a
/// local Universal UserIO SQLite store into plain-text conversation files
/// under `cache_dir`, and (per-stage, also opt-in) materializes chat
/// attachments there so the regular extraction pipeline indexes documents
/// (anydoc) and audio/video (whisper STT). Disabled by default: message
/// bodies are private and indexing them must be an explicit choice.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct UserioConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_userio_sqlite_path")]
    pub sqlite_path: PathBuf,
    #[serde(default = "default_userio_cache_dir")]
    pub cache_dir: PathBuf,
    #[serde(default = "default_userio_poll_interval_ms")]
    pub poll_interval_ms: u64,
    /// Restrict rendering to these UserIO user ids; empty means all users.
    #[serde(default)]
    pub user_ids: Vec<String>,
    /// Cap on cache files written per sync pass. One atomic write emits
    /// several inotify events, so this must stay well below the index
    /// activity hot_event_threshold (default 120 events per window): batches
    /// above it degrade the whole cache directory to metadata-only indexing
    /// for the hot cooldown.
    #[serde(default = "default_userio_max_writes_per_sync")]
    pub max_writes_per_sync: usize,
    /// Restrict rendering to these message sources (gmail, telegram,
    /// whatsapp, sms, vk, matrix, chatgpt:*); empty means all sources.
    #[serde(default)]
    pub include_sources: Vec<String>,
    #[serde(default)]
    pub attachments: UserioAttachmentsConfig,
    #[serde(default = "default_userio_api_base")]
    pub api_base: String,
    #[serde(default = "default_userio_token_env")]
    pub token_env: String,
    /// Attachment downloads that fail are retried at most this many times
    /// per process before being skipped for the remainder of the run.
    #[serde(default = "default_userio_download_attempts")]
    pub max_download_attempts: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct UserioAttachmentsConfig {
    /// Materialize document attachments (PDF/office/text) so anydoc
    /// extraction indexes their text. In-DB transcripts are always inlined
    /// into the conversation render regardless of these flags.
    #[serde(default)]
    pub docs: bool,
    /// Materialize audio/video attachments so the STT stage transcribes
    /// them. Attachments that already carry a transcript in the UserIO
    /// store are only inlined, never downloaded, unless
    /// `materialize_transcribed` is set.
    #[serde(default)]
    pub media: bool,
    #[serde(default)]
    pub materialize_transcribed: bool,
    #[serde(default = "default_userio_max_attachment_bytes")]
    pub max_bytes: u64,
}

impl Default for UserioConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            sqlite_path: default_userio_sqlite_path(),
            cache_dir: default_userio_cache_dir(),
            poll_interval_ms: default_userio_poll_interval_ms(),
            user_ids: Vec::new(),
            max_writes_per_sync: default_userio_max_writes_per_sync(),
            include_sources: Vec::new(),
            attachments: UserioAttachmentsConfig::default(),
            api_base: default_userio_api_base(),
            token_env: default_userio_token_env(),
            max_download_attempts: default_userio_download_attempts(),
        }
    }
}

impl Default for UserioAttachmentsConfig {
    fn default() -> Self {
        Self {
            docs: false,
            media: false,
            materialize_transcribed: false,
            max_bytes: default_userio_max_attachment_bytes(),
        }
    }
}

fn default_userio_sqlite_path() -> PathBuf {
    PathBuf::from("/var/lib/universal-userio/userio.sqlite3")
}
fn default_userio_cache_dir() -> PathBuf {
    PathBuf::from("/var/lib/grepmesh-mcp/userio-cache")
}
fn default_userio_poll_interval_ms() -> u64 {
    60_000
}
fn default_userio_max_writes_per_sync() -> usize {
    12
}
fn default_userio_api_base() -> String {
    "http://127.0.0.1:18093".to_string()
}
fn default_userio_token_env() -> String {
    "GREPMESH_USERIO_TOKEN".to_string()
}
fn default_userio_download_attempts() -> u32 {
    3
}
fn default_userio_max_attachment_bytes() -> u64 {
    256 * 1024 * 1024
}

impl UserioConfig {
    /// A UserIO adapter that never contacts the UserIO API. Used when only
    /// inline (already transcribed) attachment text is wanted.
    pub fn downloads_enabled(&self) -> bool {
        self.attachments.docs || self.attachments.media
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AppConfig {
    pub host_id: String,
    #[serde(default = "default_bind")]
    pub bind: SocketAddr,
    #[serde(default)]
    pub local_bind: Option<SocketAddr>,
    pub root: PathBuf,
    #[serde(default)]
    pub roots: BTreeMap<String, Vec<PathBuf>>,
    #[serde(default)]
    pub peers: Vec<PeerConfig>,
    #[serde(default)]
    pub limits: LimitsConfig,
    #[serde(default)]
    pub exclude_globs: Vec<String>,
    /// Folder sizes for the `disk_usage` tool. Off while `roots` is empty.
    #[serde(default)]
    pub disk_usage: crate::disk_usage::DiskUsageConfig,
    #[serde(default)]
    pub cloud_index: CloudIndexConfig,
    #[serde(default)]
    pub topology_cache_path: Option<PathBuf>,
    /// Optional local operational-state parent. Does not add search/read roots.
    /// Keep durable jobs out of cloud-backed or protected document folders.
    #[serde(default)]
    pub search_job_store_root: Option<PathBuf>,
    /// Set false on relay-only nodes that must use ripgrep without a persistent index.
    #[serde(default = "default_index_enabled")]
    pub index_enabled: bool,
    /// Local persistent full-text index. Enabled by default; every GrepMesh node
    /// indexes its own configured roots and mesh fan-out provides one logical
    /// cross-host index without copying documents to a central server.
    #[serde(default)]
    pub index_path: Option<PathBuf>,
    /// A host that owns remote SQLite indexes for one or more source hosts.
    #[serde(default)]
    pub remote_index_store: Option<RemoteIndexStoreConfig>,
    /// Source-side projection into a remote index host. Originals stay local.
    #[serde(default)]
    pub remote_index_source: Option<RemoteIndexSourceConfig>,
    #[serde(default)]
    pub gptadmin_topology_url: Option<String>,
    #[serde(default)]
    pub gptadmin_token_env: Option<String>,
    #[serde(default)]
    pub peer_auth_token_env: Option<String>,
    /// Dedicated bearer token for remote SQLite index status/upsert/delete.
    /// Kept separate from the general peer MCP token so securing index writes
    /// does not change the authorization contract of existing mesh peers.
    #[serde(default)]
    pub remote_index_auth_token_env: Option<String>,
    #[serde(default)]
    pub backup_catalog: Option<BackupCatalogConfig>,
    #[serde(default)]
    pub stt: SttConfig,
    #[serde(default)]
    pub ocr: OcrConfig,
    #[serde(default)]
    pub compute: ComputeConfig,
    #[serde(default)]
    pub userio: UserioConfig,
    #[serde(default)]
    pub redaction: RedactionConfig,
    #[serde(default = "default_topology_ttl_ms")]
    pub topology_ttl_ms: u64,
    #[serde(skip)]
    pub config_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RemoteIndexStoreConfig {
    pub index_host: String,
    pub path: PathBuf,
    /// Per-source named roots. Incoming paths are rejected unless they stay
    /// under the exact root configured here.
    #[serde(default)]
    pub allowed_roots: BTreeMap<String, BTreeMap<String, PathBuf>>,
    #[serde(default)]
    pub allowed_source_hosts: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RemoteIndexSourceConfig {
    pub source_host: String,
    pub index_host: String,
    pub endpoint: String,
    /// Named, bounded source roots eligible for this remote index.
    pub roots: BTreeMap<String, Vec<PathBuf>>,
    #[serde(default)]
    pub state_path: Option<PathBuf>,
    #[serde(default = "default_remote_index_sync_interval_ms")]
    pub sync_interval_ms: u64,
}

fn default_remote_index_sync_interval_ms() -> u64 {
    30_000
}

fn default_bind() -> SocketAddr {
    "127.0.0.1:9419".parse().expect("valid default bind")
}

fn default_index_enabled() -> bool {
    true
}

fn default_index_path_for(host_id: &str, root: &Path) -> Option<PathBuf> {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in root.as_os_str().to_string_lossy().bytes() {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    std::env::var_os("HOME").map(PathBuf::from).map(|home| {
        let safe_host = host_id
            .chars()
            .map(|ch| {
                if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_') {
                    ch
                } else {
                    '_'
                }
            })
            .collect::<String>();
        home.join(".cache/grepmesh")
            .join(format!("{safe_host}-{hash:016x}.sqlite3"))
    })
}

fn default_topology_ttl_ms() -> u64 {
    30_000
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum McpRedactionMode {
    Mask,
    Off,
}

impl Default for McpRedactionMode {
    fn default() -> Self {
        Self::Mask
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConsoleRedactionMode {
    Mask,
    RevealOnRequest,
    Off,
}

impl Default for ConsoleRedactionMode {
    fn default() -> Self {
        Self::RevealOnRequest
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq, Eq)]
pub struct RedactionConfig {
    #[serde(default)]
    pub mcp: McpRedactionMode,
    #[serde(default)]
    pub console: ConsoleRedactionMode,
    #[serde(default)]
    pub extra_patterns: Vec<String>,
    #[serde(default)]
    pub index_secret_files: bool,
    /// Fingerprints of known secrets (no values): results show a secret's name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub known_secrets_file: Option<PathBuf>,
}

impl RedactionConfig {
    /// Apply a settings form: a field the form does not have keeps its value.
    pub(crate) fn updated(&self, form: &serde_json::Value) -> serde_json::Result<Self> {
        let mut merged = serde_json::to_value(self)?;
        if let (Some(merged), Some(form)) = (merged.as_object_mut(), form.as_object()) {
            merged.extend(form.clone());
        }
        serde_json::from_value(merged)
    }
}

impl AppConfig {
    pub fn from_path(path: impl AsRef<Path>) -> Result<Self> {
        let bytes = fs::read(path.as_ref())
            .with_context(|| format!("read config {}", path.as_ref().display()))?;
        let mut cfg: AppConfig = serde_json::from_slice(&bytes).context("parse config JSON")?;
        cfg.config_path = Some(path.as_ref().to_path_buf());
        if cfg
            .search_job_store_root
            .as_ref()
            .is_some_and(|root| !root.is_absolute())
        {
            anyhow::bail!("search_job_store_root must be absolute");
        }
        if cfg.limits.max_results == 0 {
            cfg.limits.max_results = default_max_results();
        }
        if cfg.limits.max_file_bytes == 0 {
            cfg.limits.max_file_bytes = default_max_file_bytes();
        }
        if cfg.cloud_index.remotes.is_empty() {
            cfg.cloud_index.remotes = cfg.disk_usage.remotes.clone();
        }
        if cfg.cloud_index.rclone == PathBuf::from("rclone") {
            cfg.cloud_index.rclone = cfg.disk_usage.rclone.clone();
        }
        if let Some(source) = cfg.remote_index_source.as_ref() {
            if source.source_host != cfg.host_id {
                anyhow::bail!("remote_index_source.source_host must match host_id");
            }
            if source.index_host == source.source_host {
                anyhow::bail!("remote_index_source index_host must be a different host");
            }
            if source.endpoint.trim().is_empty() || source.roots.is_empty() {
                anyhow::bail!("remote_index_source requires endpoint and at least one named root");
            }
        }
        if let Some(store) = cfg.remote_index_store.as_ref() {
            if store.index_host != cfg.host_id {
                anyhow::bail!("remote_index_store.index_host must match host_id");
            }
            if !store.path.is_absolute() {
                anyhow::bail!("remote_index_store.path must be absolute");
            }
        }
        if (cfg.remote_index_source.is_some() || cfg.remote_index_store.is_some())
            && cfg
                .remote_index_auth_token_env
                .as_deref()
                .map_or(true, |name| name.trim().is_empty())
        {
            anyhow::bail!("remote index requires remote_index_auth_token_env");
        }
        for name in &cfg.limits.index_activity.indexed_roots {
            anyhow::ensure!(
                cfg.roots.contains_key(name),
                "unknown local index root {name}"
            );
        }
        for name in &cfg.limits.hot_index_roots {
            anyhow::ensure!(
                cfg.roots.contains_key(name),
                "unknown hot index root {name}"
            );
        }
        if let Some(path) = &cfg.limits.hot_index_path {
            anyhow::ensure!(path.is_absolute(), "hot_index_path must be absolute");
        }
        if !cfg.index_enabled {
            cfg.index_path = None;
        } else if cfg.index_path.is_none() {
            cfg.index_path = default_index_path_for(&cfg.host_id, &cfg.root);
        }
        Ok(cfg)
    }

    pub fn peer_timeout(&self) -> Duration {
        Duration::from_millis(self.limits.peer_timeout_ms)
    }

    pub fn job_store_root(&self) -> PathBuf {
        self.search_job_store_root
            .clone()
            .unwrap_or_else(|| self.root.clone())
    }

    pub fn overall_timeout(&self) -> Duration {
        Duration::from_millis(self.limits.overall_timeout_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::{default_exclude_globs, default_exclude_globs_for, AppConfig};

    #[test]
    fn a_caller_may_ask_for_more_results_than_the_default() {
        let limits = super::LimitsConfig::default();
        let given = [None, Some(5), Some(400), Some(5000)].map(|asked| limits.result_limit(asked));
        assert_eq!(given, [limits.max_results, 5, 400, 1000]);
    }

    #[test]
    fn a_settings_form_keeps_fields_it_does_not_have() {
        let current = super::RedactionConfig {
            known_secrets_file: Some("/var/lib/known.json".into()),
            index_secret_files: true,
            ..Default::default()
        };
        let saved = current
            .updated(&serde_json::json!({"mcp": "off", "index_secret_files": false}))
            .unwrap();
        assert_eq!(saved.known_secrets_file, current.known_secrets_file);
        assert_eq!(saved.mcp, super::McpRedactionMode::Off);
        assert!(!saved.index_secret_files);
        assert!(current.updated(&serde_json::json!({"mcp": "?"})).is_err());
    }

    #[test]
    fn index_secret_files_omits_only_the_builtin_secret_globs() {
        let secret = "**/.env".to_owned();
        assert!(default_exclude_globs_for(false).contains(&secret));
        assert!(!default_exclude_globs_for(true).contains(&secret));
        assert!(default_exclude_globs_for(true).contains(&"**/target/**".to_owned()));
    }

    #[test]
    fn operational_job_store_does_not_change_search_roots() {
        let original: AppConfig = serde_json::from_value(serde_json::json!({
            "host_id":"test","root":"/documents","roots":{"extra":["/extra"]}
        }))
        .unwrap();
        assert_eq!(original.job_store_root(), original.root);
        let mut with_state = original.clone();
        with_state.search_job_store_root = Some("/local/state/grepmesh".into());
        assert_eq!(
            with_state.job_store_root(),
            std::path::PathBuf::from("/local/state/grepmesh")
        );
        assert_eq!(with_state.root, original.root);
        assert_eq!(with_state.roots, original.roots);
    }

    #[test]
    fn relative_operational_job_store_is_rejected() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("config.json");
        std::fs::write(
            &path,
            br#"{"host_id":"test","root":"/documents","search_job_store_root":"relative"}"#,
        )
        .unwrap();
        assert!(AppConfig::from_path(path)
            .unwrap_err()
            .to_string()
            .contains("must be absolute"));
    }

    #[test]
    fn remote_index_requires_a_dedicated_auth_env() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("config.json");
        std::fs::write(
            &path,
            br#"{"host_id":"server-100","root":"/home/roomhacker","remote_index_source":{"source_host":"server-100","index_host":"server-44","endpoint":"http://192.168.2.5:9419","roots":{"docs":["/home/roomhacker/agents-projects/grepmesh/docs"]}}}"#,
        )
        .unwrap();
        assert!(AppConfig::from_path(&path)
            .unwrap_err()
            .to_string()
            .contains("remote_index_auth_token_env"));
        let config = std::fs::read_to_string(&path).unwrap().replace(
            "\"remote_index_source\"",
            "\"remote_index_auth_token_env\":\"GREPMESH_REMOTE_INDEX_TOKEN\",\"remote_index_source\"",
        );
        std::fs::write(&path, config).unwrap();
        assert!(AppConfig::from_path(&path).is_ok());
    }

    #[test]
    fn defaults_exclude_runtime_pseudo_filesystems() {
        let excludes = default_exclude_globs();
        for pattern in [
            "proc/**",
            "sys/**",
            "dev/**",
            "run/**",
            "**/.cache/**",
            "**/.venvs/**",
            "**/logs/**",
            "**/*.log",
            "**/build/**",
            "**/target/**",
            "**/.tmp/**",
            "**/.tmpbin/**",
            "**/forensics_out/**",
            "**/.local/go/**",
            "**/.browseros/**",
            "**/.playwright-cli/**",
            "**/.agent-browser/**",
            "**/playwright-report/**",
            "**/test-results/**",
            "**/.codex/sessions/**",
            "**/.codex/plugins/cache/**",
        ] {
            assert!(excludes.contains(&pattern.to_string()), "missing {pattern}");
        }
    }

    #[test]
    fn bind_defaults_to_loopback() {
        let config: AppConfig = serde_json::from_value(serde_json::json!({
            "host_id": "local-test",
            "root": "/tmp"
        }))
        .unwrap();

        assert_eq!(config.bind.to_string(), "127.0.0.1:9419");
        assert!(config.peers.is_empty());
        assert!(config.peer_auth_token_env.is_none());
        assert!(config.remote_index_auth_token_env.is_none());
        assert!(config.index_path.is_none());
        assert!(config.index_enabled);
    }

    #[test]
    fn explicit_index_disabled_skips_default_and_explicit_paths() {
        let directory = tempfile::tempdir().unwrap();
        for (name, index_path) in [
            ("missing", None),
            ("null", Some(serde_json::Value::Null)),
            (
                "explicit",
                Some(serde_json::json!(directory
                    .path()
                    .join("must-not-be-used.sqlite3"))),
            ),
        ] {
            let path = directory.path().join(format!("{name}.json"));
            let mut value = serde_json::json!({
                "host_id": "relay-only",
                "root": directory.path(),
                "index_enabled": false
            });
            if let Some(index_path) = index_path {
                value["index_path"] = index_path;
            }
            std::fs::write(&path, value.to_string()).unwrap();
            let config = AppConfig::from_path(path).unwrap();
            assert!(!config.index_enabled);
            assert!(config.index_path.is_none());
        }
    }

    #[test]
    fn live_scan_excludes_are_configurable_separately() {
        let limits: super::LimitsConfig = serde_json::from_value(
            serde_json::json!({"search_live_exclude_globs": ["**/trash/**"]}),
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(limits).unwrap()["search_live_exclude_globs"],
            serde_json::json!(["**/trash/**"])
        );
    }

    #[test]
    fn streaming_index_budget_is_configurable_and_longer_than_foreground() {
        let limits = super::LimitsConfig::default();
        let value = serde_json::to_value(&limits).unwrap();
        assert!(value["search_index_lane_timeout_ms"].as_u64().unwrap() > limits.search_budget_ms);
        let configured: super::LimitsConfig =
            serde_json::from_value(serde_json::json!({"search_index_lane_timeout_ms": 45000}))
                .unwrap();
        assert_eq!(
            serde_json::to_value(configured).unwrap()["search_index_lane_timeout_ms"],
            45000
        );
    }

    #[test]
    fn enabled_index_defaults_or_preserves_its_path() {
        let directory = tempfile::tempdir().unwrap();
        for (name, explicit_path) in [
            ("default", None),
            ("explicit", Some(directory.path().join("explicit.sqlite3"))),
        ] {
            let path = directory.path().join(format!("{name}.json"));
            let mut value = serde_json::json!({
                "host_id": "indexed",
                "root": directory.path()
            });
            if let Some(explicit_path) = &explicit_path {
                value["index_path"] = serde_json::json!(explicit_path);
            }
            std::fs::write(&path, value.to_string()).unwrap();
            let config = AppConfig::from_path(path).unwrap();
            assert!(config.index_enabled);
            assert!(config.index_path.is_some());
            if let Some(explicit_path) = explicit_path {
                assert_eq!(config.index_path.as_deref(), Some(explicit_path.as_path()));
            }
        }
    }
}

#[cfg(test)]
mod secret_exclude_tests {
    #[test]
    fn credential_files_are_excluded_and_source_files_are_not() {
        let mut builder = globset::GlobSetBuilder::new();
        for glob in super::default_exclude_globs() {
            builder.add(globset::Glob::new(&glob).unwrap());
        }
        let set = builder.build().unwrap();
        for path in [
            ".claude/.credentials.json",
            "home/worktrees/project/task/.env",
            "project/.worktrees/task/target/debug/app",
            "etc/grepmesh-mcp/peer.env",
            "project/.env",
            "project/.env.local",
            ".ssh/id_ed25519",
            ".codex/auth.json",
            "certs/server.key",
        ] {
            assert!(set.is_match(path), "{path} must be excluded");
        }
        for path in [
            "src/auth.rs",
            "home/worktrees/project/task/src/lib.rs",
            "project/.worktrees/task/src/main.rs",
            "docs/oauth.md",
            "project/env.rs",
            "README.md",
        ] {
            assert!(!set.is_match(path), "{path} must stay searchable");
        }
    }
}

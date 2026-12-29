//! Folder sizes for "what fills this disk", kept apart from the text index.
//!
//! The text index skips `node_modules`, build output and caches, which are often the
//! biggest folders. A scan (`grepmesh-mcp --disk-usage-scan`) walks one filesystem,
//! writes a small snapshot file, and the `disk_usage` tool only reads that file. Cloud disks
//! are listed through rclone into the same kind of file.
//! Nothing in this module deletes anything.
pub mod classify;
pub mod cloud;
pub mod pace;
pub mod query;
#[cfg(unix)]
pub mod scan;
pub mod snapshot;
pub mod tool;
#[cfg(unix)]
pub mod walk;
pub mod worktrees;

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// One folder or file that is at least `min_kib` big.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub path: String,
    pub kib: u64,
    /// Newest change anywhere inside, unix seconds.
    pub changed: i64,
    pub dir: bool,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Totals {
    pub seen: u64,
    pub unreadable: u64,
    /// Every `.git` (folder or file) and bare repository, however small.
    pub git: Vec<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DiskUsageConfig {
    /// Filesystem roots to measure. No roots and no remotes: the tool and the scan are off.
    pub roots: Vec<PathBuf>,
    /// Cloud disks to list, by their rclone names: `yadisk:`, `gdrive:photos`.
    pub remotes: Vec<String>,
    pub rclone: PathBuf,
    pub snapshot_dir: PathBuf,
    /// Never measured and never shown.
    pub exclude_globs: Vec<String>,
    pub min_kib: u64,
    /// The scan pauses above this share of time stalled on IO, percent.
    pub pause_io_pressure: u32,
    /// The scan gives up above this share and keeps the previous snapshot.
    pub stop_io_pressure: u32,
    /// Optional full-text index for the configured rclone remotes.
    #[serde(default)]
    pub content_index: CloudContentIndexConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CloudContentIndexConfig {
    /// Search cloud contents only when explicitly enabled.
    pub enabled: bool,
    /// Local SQLite state. The default is below `snapshot_dir`.
    pub state_dir: Option<PathBuf>,
    /// Maximum downloaded object size; larger files remain visible as skipped.
    pub max_file_bytes: u64,
    /// Do not list a remote again inside this interval.
    pub refresh_interval_ms: u64,
}

impl Default for CloudContentIndexConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            state_dir: None,
            max_file_bytes: 64 * 1024 * 1024,
            refresh_interval_ms: 60_000,
        }
    }
}

impl DiskUsageConfig {
    /// Everything that has a snapshot: filesystem roots, then cloud disks.
    pub fn all_roots(&self) -> Vec<PathBuf> {
        let clouds = self.remotes.iter().map(|remote| cloud::root(remote).into());
        self.roots.iter().cloned().chain(clouds).collect()
    }
}

impl Default for DiskUsageConfig {
    fn default() -> Self {
        Self {
            roots: Vec::new(),
            remotes: Vec::new(),
            rclone: PathBuf::from("rclone"),
            snapshot_dir: PathBuf::from("/var/lib/grepmesh-mcp/disk-usage"),
            exclude_globs: Vec::new(),
            min_kib: 1024,
            pause_io_pressure: 25,
            stop_io_pressure: 50,
            content_index: CloudContentIndexConfig::default(),
        }
    }
}

//! Folder sizes for "what fills this disk", kept apart from the text index.
//!
//! The text index skips `node_modules`, build output and caches, which are often the
//! biggest folders. A scan (`grepmesh-mcp --disk-usage-scan`) walks one filesystem,
//! writes a small snapshot file, and the `disk_usage` tool only reads that file. Cloud disks
//! are listed through rclone into the same kind of file.
//! Nothing in this module deletes anything.
pub mod classify;
pub mod cloud;
pub mod index;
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
    /// Number of regular file names, including those below the display threshold.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<u64>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Totals {
    pub seen: u64,
    pub unreadable: u64,
    pub excluded: u64,
    pub other_filesystems: u64,
    pub non_utf8: u64,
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
    /// Do not measure the underlying mountpoint directory if a disk is absent.
    pub mount_roots: Vec<PathBuf>,
    /// Minimum hours between scans of selected roots; unchecked roots run every timer tick.
    pub rescan_after_hours: std::collections::BTreeMap<PathBuf, u32>,
    /// The scan pauses above this share of time stalled on IO, percent.
    pub pause_io_pressure: u32,
    /// The scan gives up above this share and keeps the previous snapshot.
    pub stop_io_pressure: u32,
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
            mount_roots: Vec::new(),
            rescan_after_hours: Default::default(),
            pause_io_pressure: 25,
            stop_io_pressure: 50,
        }
    }
}

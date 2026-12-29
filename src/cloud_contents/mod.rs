//! Text search inside the files of a cloud disk, through any rclone remote.
//!
//! An update (`grepmesh-mcp --cloud-contents-update`) lists the disk, downloads only contents
//! it has not seen, takes their text and writes it as packs into an index folder that lies on
//! a cloud disk too. A search asks small filters which packs can hold the query, downloads
//! those and reads the text itself, so an answer never depends on a filter being right.
//! On this machine there is only a bounded cache; without it a search is slower, not poorer.
//! Files of the disk are only read, and nothing in the index folder is changed or deleted.
pub mod answer;
pub mod browse;
pub mod catalog;
pub mod grams;
pub mod kinds;
pub mod listing;
pub mod pack;
pub(crate) mod peer;
pub mod plan;
pub mod query;
pub mod rclone;
pub mod scope;
pub mod search;
pub mod store;
pub mod update;

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CloudContentsConfig {
    /// No disks: the update and the search are off.
    pub disks: Vec<CloudDisk>,
    pub rclone: PathBuf,
    pub cache_dir: PathBuf,
    /// The cache on this machine stays below this. 0 keeps nothing between searches.
    pub cache_mib: u64,
    /// Files moved at the same time.
    pub parallel: usize,
    /// Larger text files and documents are not searched, and the answers say so.
    pub max_file_mib: u64,
    /// Read scanned PDFs with this host's `ocr` settings.
    pub ocr: bool,
    /// An update waits before each batch of downloads while this share of time, in percent,
    /// everything counted in `pressure_file` stands still for its disks (`full avg60`).
    pub pause_io_pressure: u32,
    /// The whole host, or the `io.pressure` of the cgroup of a service that must not suffer.
    pub pressure_file: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudDisk {
    /// What to search, by its rclone name: `yadisk:`, `gdrive:documents`.
    pub remote: String,
    /// The folder for the index, on the same or another remote.
    pub index: String,
    #[serde(default)]
    pub exclude_globs: Vec<String>,
}

impl CloudDisk {
    /// The place as people see it: `yadisk:/documents`.
    pub fn root(&self) -> String {
        crate::disk_usage::cloud::root(&self.remote)
    }

    /// The folder of the cloud that is searched, empty for all of it.
    pub fn folder(&self) -> String {
        let root = self.root();
        let folder = root.split_once(':').map_or("", |(_, folder)| folder);
        folder.trim_matches('/').to_owned()
    }

    /// What an update leaves out and a search cannot find.
    pub fn excludes(&self) -> Vec<String> {
        scope::excludes(&self.remote, &self.index, &self.exclude_globs)
    }

    /// The name of the place among the machines: `yadisk`.
    pub fn host(&self) -> &str {
        self.remote.split(':').next().unwrap_or(&self.remote)
    }
}

impl CloudContentsConfig {
    pub fn disks_of<'a>(&'a self, host: &'a str) -> impl Iterator<Item = &'a CloudDisk> {
        self.disks.iter().filter(move |disk| disk.host() == host)
    }

    /// Without the disks whose name already belongs to a machine: the machine keeps it.
    pub fn without_names(mut self, taken: impl Fn(&str) -> bool) -> Self {
        self.disks.retain(|disk| {
            let clash = taken(disk.host());
            if clash {
                tracing::error!("{} is not searched: a host has this name", disk.remote);
            }
            !clash
        });
        self
    }

    pub fn hosts(&self) -> std::collections::BTreeSet<String> {
        let hosts = self.disks.iter().map(|disk| disk.host().to_owned());
        hosts.filter(|host| !host.is_empty()).collect()
    }
}

impl Default for CloudContentsConfig {
    fn default() -> Self {
        Self {
            disks: Vec::new(),
            rclone: PathBuf::from("rclone"),
            cache_dir: PathBuf::from("/var/lib/grepmesh-mcp/cloud-contents"),
            cache_mib: 512,
            parallel: 8,
            max_file_mib: 256,
            ocr: false,
            pause_io_pressure: 25,
            pressure_file: PathBuf::from(crate::disk_usage::pace::HOST_PRESSURE),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disks_of_one_cloud_are_one_place_to_search() {
        let config: CloudContentsConfig = serde_json::from_str(
            r#"{"disks":[{"remote":"box:a/","index":"box:i"},{"remote":"box:b","index":"box:j"},
                {"remote":"other:","index":"box:k"}]}"#,
        )
        .unwrap();
        assert_eq!(Vec::from_iter(config.hosts()), ["box", "other"]);
        let roots: Vec<_> = config.disks_of("box").map(CloudDisk::root).collect();
        assert_eq!(roots, ["box:/a", "box:/b"]);
    }

    fn disk(remote: &str) -> CloudDisk {
        CloudDisk {
            remote: remote.into(),
            index: "box:index".into(),
            exclude_globs: vec![],
        }
    }

    #[test]
    fn a_machine_keeps_its_name() {
        let config = CloudContentsConfig {
            disks: vec![disk("box:docs"), disk("other:")],
            ..CloudContentsConfig::default()
        };
        let left = config.without_names(|name| name == "box");
        assert_eq!(left.disks, [disk("other:")]);
    }

    #[test]
    fn the_folder_of_a_disk_has_no_outer_slashes() {
        assert_eq!(disk("box:").folder(), "");
        assert_eq!(disk("box:/a/b/").folder(), "a/b");
        assert_eq!(disk("box:a").folder(), "a");
    }
}

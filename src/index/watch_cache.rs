//! Recorded directory listings let the next watcher attach without opening
//! unchanged directories. Every directory is still stat'ed and watched again.
use super::{background_io::BackgroundIo, scan_journal};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
};

#[derive(Default, Deserialize, Serialize)]
#[serde(transparent)]
pub(super) struct WatchCache {
    listings: BTreeMap<PathBuf, Listing>,
    #[serde(skip)]
    changed: bool,
}

#[derive(Deserialize, Serialize)]
struct Listing {
    stamp: String,
    children: Vec<PathBuf>,
}

pub(super) fn path_for(index: &Path) -> PathBuf {
    let mut name = index.as_os_str().to_os_string();
    name.push(".watch-dirs.json");
    name.into()
}

pub(super) fn is_cache_file(path: &Path, index: &Path) -> bool {
    path == path_for(index)
        || (path.parent() == index.parent()
            && path.file_name().is_some_and(|name| {
                name.as_encoded_bytes()
                    .starts_with(b".grepmesh-watch-dirs-")
            }))
}

impl WatchCache {
    pub(super) fn load(index: &Path, io: &BackgroundIo) -> Self {
        io.read(&path_for(index))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default()
    }

    pub(super) fn take_unchanged(
        &mut self,
        dir: &Path,
        metadata: &fs::Metadata,
    ) -> Option<Vec<PathBuf>> {
        let listing = self
            .listings
            .remove(dir)
            .filter(|listing| reusable(dir, &scan_journal::fingerprint(metadata), listing));
        self.changed |= listing.is_none();
        listing.map(|listing| listing.children)
    }

    pub(super) fn changed(&self) -> bool {
        self.changed
    }

    pub(super) fn record(&mut self, dir: PathBuf, metadata: &fs::Metadata, children: Vec<PathBuf>) {
        if dir.to_str().is_some() && children.iter().all(|child| child.to_str().is_some()) {
            self.listings.insert(
                dir,
                Listing {
                    stamp: scan_journal::fingerprint(metadata),
                    children,
                },
            );
        }
    }

    pub(super) fn save(&self, index: &Path) -> io::Result<()> {
        let path = path_for(index);
        let parent = index
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut temp = tempfile::Builder::new()
            .prefix(".grepmesh-watch-dirs-")
            .tempfile_in(parent)?;
        let mut writer = BufWriter::new(temp.as_file_mut());
        serde_json::to_writer(&mut writer, self)?;
        writer.flush()?;
        drop(writer);
        temp.persist(path)?;
        Ok(())
    }
}

fn reusable(dir: &Path, stamp: &str, listing: &Listing) -> bool {
    listing.stamp == stamp
        && listing
            .children
            .iter()
            .all(|child| child.parent() == Some(dir))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_matching_directory_listings_can_be_replayed() {
        let dir = Path::new("root/dir");
        for (stamp, child, expected) in [
            ("same", "root/dir/child", true),
            ("different", "root/dir/child", false),
            ("same", "root/other/child", false),
        ] {
            assert_eq!(
                reusable(
                    dir,
                    "same",
                    &Listing {
                        stamp: stamp.into(),
                        children: vec![child.into()],
                    }
                ),
                expected
            );
        }
    }
}

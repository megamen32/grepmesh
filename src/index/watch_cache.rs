//! Recorded directory listings let the next watcher attach without opening
//! unchanged directories. Cached file names also allow a metadata-only audit
//! of changes the watcher could not observe during startup.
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
    entries: DirectoryEntries,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub(super) struct DirectoryEntries {
    pub(super) children: Vec<PathBuf>,
    pub(super) files: Vec<PathBuf>,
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

    pub(super) fn unchanged(
        &mut self,
        dir: &Path,
        metadata: &fs::Metadata,
    ) -> Option<DirectoryEntries> {
        let listing = self
            .listings
            .get(dir)
            .filter(|listing| reusable(dir, &scan_journal::fingerprint(metadata), listing));
        self.changed |= listing.is_none();
        listing.map(|listing| listing.entries.clone())
    }

    pub(super) fn changed(&self) -> bool {
        self.changed
    }

    pub(super) fn record(
        &mut self,
        dir: PathBuf,
        metadata: &fs::Metadata,
        entries: DirectoryEntries,
    ) {
        if dir.to_str().is_some()
            && entries
                .children
                .iter()
                .chain(&entries.files)
                .all(|path| path.to_str().is_some())
        {
            self.listings.insert(
                dir,
                Listing {
                    stamp: scan_journal::fingerprint(metadata),
                    entries,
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
            .entries
            .children
            .iter()
            .chain(&listing.entries.files)
            .all(|child| child.parent() == Some(dir))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn saving_in_the_watched_directory_does_not_invalidate_its_listing() {
        use std::{
            fs::FileTimes,
            num::NonZeroU32,
            time::{Duration, SystemTime},
        };

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let index = root.join("index.sqlite");
        let file = root.join("document.txt");
        fs::write(&file, "content").unwrap();
        let set_directory_time = |time| {
            fs::File::open(&root)
                .unwrap()
                .set_times(FileTimes::new().set_modified(time))
                .unwrap();
        };
        let io = BackgroundIo::new(NonZeroU32::new(u32::MAX).unwrap(), root.join("no-pressure"));
        let entries = DirectoryEntries {
            children: Vec::new(),
            files: vec![file.clone()],
        };
        let mut cache = WatchCache::default();
        set_directory_time(SystemTime::UNIX_EPOCH);
        cache.record(
            root.clone(),
            &fs::symlink_metadata(&root).unwrap(),
            entries.clone(),
        );
        cache.save(&index).unwrap();
        let mut loaded = WatchCache::load(&index, &io);
        assert!(loaded
            .unchanged(&root, &fs::symlink_metadata(&root).unwrap())
            .is_some());
        assert!(!loaded.changed());

        // A legitimate cache refresh must not cause another restart walk, either.
        set_directory_time(SystemTime::UNIX_EPOCH);
        loaded.record(
            root.clone(),
            &fs::symlink_metadata(&root).unwrap(),
            entries.clone(),
        );
        loaded.save(&index).unwrap();
        let mut loaded = WatchCache::load(&index, &io);
        assert!(loaded
            .unchanged(&root, &fs::symlink_metadata(&root).unwrap())
            .is_some());
        assert!(!loaded.changed());

        // A real user change between discovery and the save must not receive the
        // new stamp. A later successful enumeration can repair that stale entry.
        let new_file = root.join("new.txt");
        fs::write(&new_file, "more").unwrap();
        set_directory_time(SystemTime::UNIX_EPOCH + Duration::from_secs(30));
        loaded.save(&index).unwrap();
        let mut loaded = WatchCache::load(&index, &io);
        assert!(loaded
            .unchanged(&root, &fs::symlink_metadata(&root).unwrap())
            .is_none());

        // An interrupted/corrupt cache is discarded, never trusted as coverage.
        fs::write(path_for(&index), b"not JSON").unwrap();
        let mut recovered = WatchCache::load(&index, &io);
        assert!(recovered
            .unchanged(&root, &fs::symlink_metadata(&root).unwrap())
            .is_none());
        recovered.record(
            root.clone(),
            &fs::symlink_metadata(&root).unwrap(),
            DirectoryEntries {
                children: Vec::new(),
                files: vec![file, new_file],
            },
        );
        recovered.save(&index).unwrap();
        let mut recovered = WatchCache::load(&index, &io);
        assert!(recovered
            .unchanged(&root, &fs::symlink_metadata(&root).unwrap())
            .is_some());
    }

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
                        entries: DirectoryEntries {
                            children: vec![child.into()],
                            files: vec![dir.join("file")],
                        },
                    }
                ),
                expected
            );
        }
    }
}

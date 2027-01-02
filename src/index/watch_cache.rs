//! Recorded directory listings let the next watcher attach without opening
//! unchanged directories. Cached file names also allow a metadata-only audit
//! of changes the watcher could not observe during startup.
use super::{background_io::BackgroundIo, scan_journal};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, BufWriter, Seek, Write},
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

    pub(super) fn save(mut self, index: &Path, io: &BackgroundIo) -> io::Result<()> {
        let path = path_for(index);
        let parent = index
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        // Creating and persisting the temporary file changes its parent stamp.
        // Omit the parent's listing from the first write: an old fingerprint
        // can recur in the same filesystem timestamp tick, so leaving an
        // invalidated listing serialized with that stamp is unsafe.
        io.metadata();
        let mut parents = BTreeSet::from([parent.to_path_buf()]);
        parents.extend(fs::canonicalize(parent).ok());
        let mut candidates = Vec::new();
        for dir in parents {
            let Some(listing) = self.listings.remove(&dir) else {
                continue;
            };
            io.metadata();
            let before_stamp = fs::symlink_metadata(&dir)
                .ok()
                .filter(|meta| meta.is_dir())
                .map(|meta| scan_journal::fingerprint(&meta));
            if hold_for_replacement(&dir, before_stamp.as_deref(), &listing) {
                candidates.push((dir, listing));
            }
        }
        let mut temp = tempfile::Builder::new()
            .prefix(".grepmesh-watch-dirs-")
            .tempfile_in(parent)?;
        let mut writer = BufWriter::new(temp.as_file_mut());
        serde_json::to_writer(&mut writer, &self)?;
        writer.flush()?;
        drop(writer);
        let mut saved = temp.persist(&path)?;

        let mut restored = false;
        if let Some(name) = path.file_name() {
            for (dir, mut listing) in candidates {
                if let Some(stamp) = matching_directory_stamp(&dir, &dir.join(name), &listing, io) {
                    listing.stamp = stamp;
                    self.listings.insert(dir, listing);
                    restored = true;
                }
            }
        }
        if restored {
            // Do not replace the directory entry a second time. Write through
            // our retained inode, never reopen an existing untrusted sidecar.
            // An interrupted write leaves invalid JSON, which load discards.
            saved.set_len(0)?;
            saved.rewind()?;
            let mut writer = BufWriter::new(saved);
            serde_json::to_writer(&mut writer, &self)?;
            writer.flush()?;
        }
        Ok(())
    }
}

fn matching_directory_stamp(
    dir: &Path,
    cache_path: &Path,
    listing: &Listing,
    io: &BackgroundIo,
) -> Option<String> {
    io.metadata();
    let before = fs::symlink_metadata(dir).ok()?;
    if !before.is_dir() {
        return None;
    }
    let mut entries = DirectoryEntries::default();
    for entry in fs::read_dir(dir).ok()? {
        io.metadata();
        let entry = entry.ok()?;
        let kind = entry.file_type().ok()?;
        if kind.is_dir() {
            entries.children.push(entry.path());
        } else if kind.is_file() {
            entries.files.push(entry.path());
        }
    }
    io.metadata();
    let after = fs::symlink_metadata(dir).ok()?;
    let stamp = scan_journal::fingerprint(&after);
    // A user addition/deletion/type change must stay invalidated, and a
    // listing that moved while we read it is not evidence of anything.
    restore_replacement_stamp(
        after.is_dir(),
        &scan_journal::fingerprint(&before),
        stamp,
        &listing.entries,
        &entries,
        cache_path,
    )
}

/// A removed parent listing may be held outside the initial write only if the
/// pre-write directory observation still proves it reusable. Otherwise discard.
fn hold_for_replacement(dir: &Path, before_stamp: Option<&str>, listing: &Listing) -> bool {
    before_stamp.is_some_and(|stamp| reusable(dir, stamp, listing))
}

/// Restore a held listing only with stable, matching post-write evidence.
fn restore_replacement_stamp(
    after_is_dir: bool,
    before_stamp: &str,
    after_stamp: String,
    expected: &DirectoryEntries,
    actual: &DirectoryEntries,
    cache_path: &Path,
) -> Option<String> {
    (after_is_dir && before_stamp == after_stamp && same_entries(expected, actual, cache_path))
        .then_some(after_stamp)
}

fn same_entries(expected: &DirectoryEntries, actual: &DirectoryEntries, cache_path: &Path) -> bool {
    expected.children.iter().collect::<BTreeSet<_>>()
        == actual.children.iter().collect::<BTreeSet<_>>()
        && expected
            .files
            .iter()
            .filter(|path| path.as_path() != cache_path)
            .collect::<BTreeSet<_>>()
            == actual
                .files
                .iter()
                .filter(|path| path.as_path() != cache_path)
                .collect::<BTreeSet<_>>()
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
        cache.save(&index, &io).unwrap();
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
        loaded.save(&index, &io).unwrap();
        let mut loaded = WatchCache::load(&index, &io);
        assert!(loaded
            .unchanged(&root, &fs::symlink_metadata(&root).unwrap())
            .is_some());
        assert!(!loaded.changed());

        // A real user change between discovery and the save must not receive the
        // new stamp. A later successful enumeration can repair that stale entry.
        let old_metadata = fs::symlink_metadata(&root).unwrap();
        let new_file = root.join("new.txt");
        fs::write(&new_file, "more").unwrap();
        set_directory_time(SystemTime::UNIX_EPOCH + Duration::from_secs(30));
        loaded.save(&index, &io).unwrap();
        let mut loaded = WatchCache::load(&index, &io);
        // Replay the original fingerprint to model a cache replacement in the
        // same filesystem timestamp tick. Once stale, this entry must not be
        // accepted even when a later stat happens to match its old fingerprint.
        assert!(loaded.unchanged(&root, &old_metadata).is_none());
        assert!(loaded
            .unchanged(&root, &fs::symlink_metadata(&root).unwrap())
            .is_none());

        // Simulate aliasing even before the cache write: the observed stamp
        // matches, but an added file is missing from the recorded listing.
        let aliased_metadata = fs::symlink_metadata(&root).unwrap();
        loaded.record(root.clone(), &aliased_metadata, entries);
        loaded.save(&index, &io).unwrap();
        let mut loaded = WatchCache::load(&index, &io);
        assert!(loaded.unchanged(&root, &aliased_metadata).is_none());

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
        recovered.save(&index, &io).unwrap();
        let mut recovered = WatchCache::load(&index, &io);
        assert!(recovered
            .unchanged(&root, &fs::symlink_metadata(&root).unwrap())
            .is_some());
    }

    #[test]
    fn only_proved_parent_listings_are_held_for_replacement() {
        let dir = Path::new("root");
        for (before_stamp, child, hold) in [
            (None, "root/child", false),
            (Some("stale"), "root/child", false),
            (Some("current"), "other/child", false),
            (Some("current"), "root/child", true),
        ] {
            let listing = Listing {
                stamp: "current".into(),
                entries: DirectoryEntries {
                    children: vec![child.into()],
                    files: vec![dir.join("file")],
                },
            };
            assert_eq!(hold_for_replacement(dir, before_stamp, &listing), hold);
        }
    }

    #[test]
    fn restore_requires_stable_directory_and_matching_entries() {
        let dir = Path::new("root");
        let sidecar = dir.join("index.watch-dirs.json");
        let expected = DirectoryEntries {
            children: vec![dir.join("child")],
            files: vec![dir.join("file")],
        };
        let mut same = expected.clone();
        same.files.push(sidecar.clone());
        let mut changed = same.clone();
        changed.files.push(dir.join("unexpected"));
        for (is_dir, before, after, actual, restore) in [
            (false, "current", "current", &same, false),
            (true, "old", "current", &same, false),
            (true, "current", "current", &changed, false),
            (true, "current", "current", &same, true),
        ] {
            assert_eq!(
                restore_replacement_stamp(
                    is_dir,
                    before,
                    after.into(),
                    &expected,
                    actual,
                    &sidecar,
                ),
                restore.then(|| after.to_owned())
            );
        }
    }

    #[test]
    fn restamping_ignores_only_its_own_sidecar_file() {
        let dir = Path::new("root");
        let own = dir.join("index.watch-dirs.json");
        let listed = |children: &[&str], files: &[&str]| DirectoryEntries {
            children: children.iter().map(|name| dir.join(name)).collect(),
            files: files.iter().map(|name| dir.join(name)).collect(),
        };
        let expected = listed(&["a", "b"], &["file", "other"]);
        for (actual, equal) in [
            (
                listed(&["b", "a"], &["other", "index.watch-dirs.json", "file"]),
                true,
            ),
            (listed(&["a", "b"], &["file"]), false),
            (listed(&["a", "b"], &["file", "other", "new"]), false),
            (
                listed(
                    &["a", "b"],
                    &["file", "other", "index.watch-dirs.json.copy"],
                ),
                false,
            ),
            (
                listed(&["a", "b", "index.watch-dirs.json"], &["file", "other"]),
                false,
            ),
            (listed(&["a", "b", "file"], &["other"]), false),
        ] {
            assert_eq!(same_entries(&expected, &actual, &own), equal);
        }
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

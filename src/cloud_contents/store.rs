//! The index folder in the cloud with a bounded cache in front of it.
use super::{
    catalog::Catalog,
    pack,
    rclone::{place, Rclone},
    CloudContentsConfig,
};
use anyhow::{ensure, Context, Result};
use std::{
    fs,
    path::{Path, PathBuf},
    time::{Instant, SystemTime},
};

pub const CATALOGS: &str = "catalogs";
pub const FILTERS: &str = "filters";
pub const PACKS: &str = "packs";
/// Older catalogs to try when the newest one is damaged.
const TRIES: usize = 3;

pub struct Store {
    pub rclone: Rclone,
    index: String,
    /// Shared by all disks, so that the bound holds for all of them together.
    cache: PathBuf,
    folder: PathBuf,
    limit: u64,
}

struct Cached {
    path: PathBuf,
    bytes: u64,
    used: SystemTime,
    is_pack: bool,
}

/// What has to go for the cache to fit: packs first, and of each kind the longest unused.
fn surplus(mut files: Vec<Cached>, limit: u64) -> Vec<PathBuf> {
    files.sort_by_key(|file| (!file.is_pack, file.used));
    let mut total: u64 = files.iter().map(|file| file.bytes).sum();
    files
        .into_iter()
        .take_while(|file| {
            let over = total > limit;
            total = total.saturating_sub(file.bytes);
            over
        })
        .map(|file| file.path)
        .collect()
}

/// The newest first.
fn by_age(names: Vec<String>) -> Vec<String> {
    let mut numbers: Vec<u64> = names.iter().filter_map(|n| Catalog::number_of(n)).collect();
    numbers.sort_by(|a, b| b.cmp(a));
    numbers.into_iter().map(Catalog::file_name).collect()
}

/// Packs and filters are named after their bytes.
fn is_whole(folder: &str, name: &str, bytes: &[u8]) -> bool {
    folder == CATALOGS || name.split('.').next() == Some(pack::id(bytes).as_str())
}

impl Store {
    pub fn new(config: &CloudContentsConfig, index: &str) -> Self {
        Self {
            rclone: Rclone::new(&config.rclone, config.parallel),
            index: index.to_owned(),
            cache: config.cache_dir.clone(),
            folder: config.cache_dir.join(&pack::id(index.as_bytes())[..12]),
            limit: config.cache_mib << 20,
        }
    }

    pub fn place(&self, folder: &str) -> String {
        place(&self.index, folder)
    }

    /// The bytes of one object of the index, from the cache if they are there.
    pub fn read(&self, folder: &str, name: &str, deadline: Option<Instant>) -> Result<Vec<u8>> {
        if self.limit == 0 {
            self.shrink();
        }
        let cached = self.folder.join(folder).join(name);
        if let Ok(bytes) = fs::read(&cached) {
            if is_whole(folder, name, &bytes) {
                let now = SystemTime::now();
                // Only for the order in which the cache forgets.
                let _ = fs::File::open(&cached).and_then(|file| file.set_modified(now));
                return Ok(bytes);
            }
        }
        fs::create_dir_all(&self.cache)
            .with_context(|| format!("cannot use the cache {}", self.cache.display()))?;
        let incoming = tempfile::Builder::new()
            .prefix("incoming-")
            .tempdir_in(&self.cache)?;
        let file = incoming.path().join(name);
        self.rclone
            .download_one(&place(&self.place(folder), name), &file, deadline)?;
        let bytes = fs::read(&file)?;
        ensure!(is_whole(folder, name, &bytes), "{folder}/{name} is damaged");
        if bytes.len() as u64 <= self.limit {
            // A full disk only costs the cache.
            if let Err(error) = self.keep(&file, &cached) {
                tracing::warn!("cloud contents cache: {error:#}");
            }
        }
        Ok(bytes)
    }

    fn keep(&self, file: &Path, cached: &Path) -> Result<()> {
        fs::create_dir_all(cached.parent().context("a cache without a folder")?)?;
        fs::rename(file, cached)?;
        self.shrink();
        Ok(())
    }

    fn shrink(&self) {
        for path in surplus(self.cached_files(), self.limit) {
            let _ = fs::remove_file(path);
        }
    }

    fn cached_files(&self) -> Vec<Cached> {
        let entries = |path: &Path| fs::read_dir(path).into_iter().flatten().flatten();
        entries(&self.cache)
            .filter(|disk| !disk.file_name().to_string_lossy().contains('-'))
            .flat_map(|disk| [CATALOGS, FILTERS, PACKS].map(|kind| disk.path().join(kind)))
            .flat_map(|kind| entries(&kind).map(move |file| (kind.ends_with(PACKS), file)))
            .filter_map(|(is_pack, file)| {
                let meta = file.metadata().ok()?;
                Some(Cached {
                    path: file.path(),
                    bytes: meta.len(),
                    used: meta.modified().ok()?,
                    is_pack,
                })
            })
            .collect()
    }

    /// The newest catalog, or `None` for a new index. An update must not take a cloud that
    /// does not answer for an empty one, so every other problem is an error.
    pub fn newest(&self, deadline: Option<Instant>) -> Result<Option<Catalog>> {
        let place = self.place(CATALOGS);
        let Some(names) = self.rclone.names(&place, deadline)? else {
            return Ok(None);
        };
        self.first_whole(by_age(names), deadline)
    }

    fn first_whole(
        &self,
        names: Vec<String>,
        deadline: Option<Instant>,
    ) -> Result<Option<Catalog>> {
        let mut problem = None;
        for name in names.iter().take(TRIES) {
            let read = self.read(CATALOGS, name, deadline);
            match read.and_then(|bytes| Catalog::decode(&bytes)) {
                Ok(catalog) => {
                    self.forget_catalogs_before(name);
                    return Ok(Some(catalog));
                }
                Err(error) => {
                    tracing::warn!("{}/{name}: {error:#}", self.place(CATALOGS));
                    // It may have been read while it was still being written.
                    let _ = fs::remove_file(self.folder.join(CATALOGS).join(name));
                    problem.get_or_insert(error);
                }
            }
        }
        problem.map_or(Ok(None), Err)
    }

    /// For a search: when the cloud does not answer, the catalog in the cache will do.
    pub fn newest_or_cached(
        &self,
        deadline: Option<Instant>,
    ) -> Result<(Option<Catalog>, Option<String>)> {
        let error = match self.newest(deadline) {
            Ok(catalog) => return Ok((catalog, None)),
            Err(error) => error,
        };
        let cached = fs::read_dir(self.folder.join(CATALOGS));
        let names = cached
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().into_owned());
        match self.first_whole(by_age(names.collect()), deadline) {
            Ok(Some(catalog)) => Ok((
                Some(catalog),
                Some(format!("the newest index could not be read: {error:#}")),
            )),
            _ => Err(error),
        }
    }

    fn forget_catalogs_before(&self, newest: &str) {
        let entries = fs::read_dir(self.folder.join(CATALOGS));
        for entry in entries.into_iter().flatten().flatten() {
            if entry.file_name().to_string_lossy().as_ref() < newest {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn the_cache_forgets_old_packs_before_anything_else() {
        let file = |path: &str, bytes, used, is_pack| Cached {
            path: path.into(),
            bytes,
            used: SystemTime::UNIX_EPOCH + Duration::from_secs(used),
            is_pack,
        };
        let files = || {
            vec![
                file("filter", 5, 1, false),
                file("new pack", 5, 9, true),
                file("old pack", 5, 2, true),
            ]
        };
        for (limit, expected) in [
            (15, vec![]),
            (14, vec!["old pack"]),
            (5, vec!["old pack", "new pack"]),
            (0, vec!["old pack", "new pack", "filter"]),
        ] {
            let gone: Vec<_> = surplus(files(), limit);
            assert_eq!(gone, Vec::from_iter(expected.iter().map(PathBuf::from)));
        }
    }

    #[test]
    fn the_newest_catalog_comes_first_and_strange_names_are_ignored() {
        let names = ["0000000002.zst", "note.txt", "0000000010.zst"];
        assert_eq!(
            by_age(names.map(str::to_owned).to_vec()),
            ["0000000010.zst", "0000000002.zst"]
        );
    }

    #[test]
    fn a_changed_object_is_noticed_by_its_name() {
        let name = format!("{}.zst", pack::id(b"abc"));
        assert!(is_whole(PACKS, &name, b"abc"));
        assert!(!is_whole(PACKS, &name, b"abd"));
    }
}

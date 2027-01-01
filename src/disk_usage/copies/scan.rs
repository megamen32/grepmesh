//! Read-only filesystem probes for the staged copies comparison.
use super::{Kind, Probe, Sample, Stage, Verified};
use crate::disk_usage::DiskUsageConfig;
use anyhow::{Context, Result};
use globset::{Glob, GlobSet, GlobSetBuilder};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::Mutex,
    time::Instant,
};

const END_BYTES: u64 = 64 * 1024;
const MAX_FILES: usize = 100_000;
static PROBE_SLOT: Mutex<()> = Mutex::new(());

#[derive(Clone, Debug)]
struct FileNode {
    path: PathBuf,
    relative: Vec<u8>,
    size: u64,
    changed: u128,
    identity: String,
}

#[derive(Clone, Debug)]
struct DirectoryNode {
    path: PathBuf,
    changed: u128,
    files: std::ops::Range<usize>,
    descendants: std::ops::Range<usize>,
}

#[derive(Clone, Debug)]
struct Candidate {
    kind: Kind,
    path: PathBuf,
    logical_bytes: u64,
    revision: String,
    shape: String,
    files: Vec<FileNode>,
    directories: Vec<Vec<u8>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CachedHash {
    kind: Kind,
    size: u64,
    revision: String,
    ends: Option<String>,
    full: Option<String>,
}

type Cache = BTreeMap<String, CachedHash>;

/// Probe only explicitly configured roots. The caller chooses one stage so a peer never
/// receives file contents or full hashes before the previous stage found a collision.
pub(crate) fn probe(config: &DiskUsageConfig, stage: &Stage, deadline: Instant) -> Result<Probe> {
    let Ok(_slot) = PROBE_SLOT.try_lock() else {
        return Ok(Probe {
            partial: true,
            ..Probe::default()
        });
    };
    #[cfg(target_os = "linux")]
    let _idle = IdleIo::enter()?;
    let mut exclude = GlobSetBuilder::new();
    for pattern in &config.exclude_globs {
        exclude.add(Glob::new(pattern)?);
    }
    let exclude = exclude.build()?;
    let visible_roots: Vec<_> = config
        .roots
        .iter()
        .filter_map(|root| root.canonicalize().ok())
        .collect();
    let mut candidates = Vec::new();
    let mut partial = false;
    let mut owned_files = HashSet::new();
    let mut seen_folders = HashSet::new();
    for configured in &config.copy_roots {
        if Instant::now() >= deadline {
            partial = true;
            break;
        }
        let Ok(root) = configured.canonicalize() else {
            partial = true;
            continue;
        };
        if !root_is_visible(&root, &visible_roots, &exclude) {
            partial = true;
            continue;
        }
        let mut files = Vec::new();
        let mut directories = Vec::new();
        if let Err(error) = collect(
            &root,
            &exclude,
            &mut files,
            &mut directories,
            &mut partial,
            deadline,
        ) {
            partial = true;
            if files.is_empty() && directories.is_empty() {
                return Err(error);
            }
        }
        // Directory snapshots refer to contiguous ranges in traversal order. Use a
        // sorted view for standalone files so hard links have a stable representative.
        let mut by_path: Vec<_> = files.iter().collect();
        by_path.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        for file in by_path {
            if file.size > config.copy_min_bytes && owned_files.insert(file.identity.clone()) {
                candidates.push(Candidate {
                    kind: Kind::File,
                    path: file.path.clone(),
                    logical_bytes: file.size,
                    revision: file.changed.to_string(),
                    shape: format!("file:{}", file.size),
                    files: vec![file.clone()],
                    directories: Vec::new(),
                });
            }
        }
        for directory in &directories {
            if Instant::now() >= deadline {
                partial = true;
                break;
            }
            if seen_folders.insert(directory.path.clone()) {
                candidates.extend(folder_candidate(
                    directory,
                    &files[directory.files.clone()],
                    &directories[directory.descendants.clone()],
                    config.copy_min_bytes,
                ));
            }
        }
    }

    if matches!(stage, Stage::Sizes) {
        return Ok(Probe {
            shapes: candidates
                .into_iter()
                .map(|candidate| candidate.shape)
                .collect(),
            partial,
            ..Probe::default()
        });
    }
    let mut cache = read_cache(&config.snapshot_dir)?;
    let result = match stage {
        Stage::Sizes => unreachable!(),
        Stage::Ends { shapes } => {
            let mut samples = Vec::new();
            for candidate in candidates {
                if !shapes.contains(&candidate.shape) {
                    continue;
                }
                if Instant::now() >= deadline {
                    partial = true;
                    break;
                }
                let ends = cached_or_hash_ends(&mut cache, &candidate, deadline)?;
                samples.push(Sample {
                    shape: candidate.shape,
                    ends,
                });
            }
            Probe {
                samples,
                partial,
                ..Probe::default()
            }
        }
        Stage::Full { samples } => {
            let shapes: HashSet<_> = samples.iter().map(|sample| &sample.shape).collect();
            let mut verified = Vec::new();
            for candidate in candidates {
                if !shapes.contains(&candidate.shape) {
                    continue;
                }
                if Instant::now() >= deadline {
                    partial = true;
                    break;
                }
                let ends = cached_or_hash_ends(&mut cache, &candidate, deadline)?;
                if !samples.contains(&Sample {
                    shape: candidate.shape.clone(),
                    ends,
                }) {
                    continue;
                }
                let hash = cached_or_hash_full(&mut cache, &candidate, deadline)?;
                verified.push(Verified {
                    kind: candidate.kind,
                    logical_bytes: candidate.logical_bytes,
                    hash,
                    path: candidate.path.to_string_lossy().into_owned(),
                    private_bytes: private_total(candidate.files.iter().map(observe_private_bytes)),
                });
            }
            Probe {
                verified,
                partial,
                ..Probe::default()
            }
        }
    };
    write_cache(&config.snapshot_dir, &cache)?;
    Ok(Probe {
        partial: partial || result.partial,
        ..result
    })
}

// Compare names relative to the candidate folder, not the configured scan root.
fn folder_candidate(
    directory: &DirectoryNode,
    files: &[FileNode],
    descendants: &[DirectoryNode],
    min_bytes: u64,
) -> Option<Candidate> {
    let logical_bytes = files
        .iter()
        .fold(0u64, |sum, file| sum.saturating_add(file.size));
    if logical_bytes <= min_bytes {
        return None;
    }
    let mut member_files = files.to_vec();
    for file in &mut member_files {
        file.relative = relative(&directory.path, &file.path);
    }
    member_files.sort_unstable_by(|a, b| a.relative.cmp(&b.relative));
    let mut child_dirs: Vec<_> = descendants
        .iter()
        .map(|child| (relative(&directory.path, &child.path), child.changed))
        .collect();
    child_dirs.sort_unstable();
    let mut revision = Sha256::new();
    revision.update(directory.changed.to_le_bytes());
    for file in &member_files {
        update_name(&mut revision, &file.relative);
        revision.update(file.size.to_le_bytes());
        revision.update(file.changed.to_le_bytes());
    }
    for (name, changed) in &child_dirs {
        update_name(&mut revision, name);
        revision.update(changed.to_le_bytes());
    }
    Some(Candidate {
        kind: Kind::Folder,
        path: directory.path.clone(),
        logical_bytes,
        revision: format!("{:x}", revision.finalize()),
        shape: format!("folder:{logical_bytes}:{}", member_files.len()),
        files: member_files,
        directories: child_dirs.into_iter().map(|(name, _)| name).collect(),
    })
}

fn root_is_visible(path: &Path, visible_roots: &[PathBuf], exclude: &GlobSet) -> bool {
    visible_roots.iter().any(|root| path.starts_with(root))
        && !path.ancestors().any(|ancestor| exclude.is_match(ancestor))
}

fn collect(
    path: &Path,
    exclude: &GlobSet,
    files: &mut Vec<FileNode>,
    directories: &mut Vec<DirectoryNode>,
    partial: &mut bool,
    deadline: Instant,
) -> Result<()> {
    if files.len() >= MAX_FILES || Instant::now() >= deadline || exclude.is_match(path) {
        *partial = true;
        return Ok(());
    }
    let metadata = fs::symlink_metadata(path).with_context(|| path.display().to_string())?;
    if metadata.is_file() {
        files.push(FileNode {
            path: path.to_owned(),
            relative: Vec::new(),
            size: metadata.len(),
            changed: changed(&metadata),
            identity: identity(&metadata, path),
        });
        return Ok(());
    }
    if !metadata.is_dir() {
        // We cannot certify a whole folder when it contains an entry we did not compare.
        *partial = true;
        return Ok(());
    }
    let first_file = files.len();
    let first_directory = directories.len();
    let mut subtree_partial = false;
    for entry in fs::read_dir(path)? {
        let child = entry?.path();
        collect(
            &child,
            exclude,
            files,
            directories,
            &mut subtree_partial,
            deadline,
        )?;
        if files.len() >= MAX_FILES || Instant::now() >= deadline {
            subtree_partial = true;
            break;
        }
    }
    if subtree_partial {
        *partial = true;
    } else {
        directories.push(DirectoryNode {
            path: path.to_owned(),
            changed: changed(&metadata),
            files: first_file..files.len(),
            descendants: first_directory..directories.len(),
        });
    }
    Ok(())
}

fn relative(root: &Path, path: &Path) -> Vec<u8> {
    let relative = path.strip_prefix(root).unwrap_or(path);
    let mut bytes = Vec::new();
    for component in relative.components() {
        bytes.extend_from_slice(component.as_os_str().as_encoded_bytes());
        // NUL cannot be present in a filesystem name on our platforms.
        bytes.push(0);
    }
    bytes
}

fn changed(meta: &fs::Metadata) -> u128 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let seconds = meta.mtime().max(0) as u128;
        seconds
            .saturating_mul(1_000_000_000)
            .saturating_add(meta.mtime_nsec().max(0) as u128)
    }
    #[cfg(not(unix))]
    {
        meta.modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |time| time.as_nanos())
    }
}

fn private_total(observations: impl Iterator<Item = Option<u64>>) -> Option<u64> {
    observations.flatten().reduce(u64::saturating_add)
}

// Observe allocation only after a candidate reaches full verification. The
// size and end-sample passes need no extent queries.
#[cfg(target_os = "linux")]
fn observe_private_bytes(node: &FileNode) -> Option<u64> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&node.path)
        .ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file()
        || identity(&metadata, &node.path) != node.identity
        || metadata.len() != node.size
        || changed(&metadata) != node.changed
    {
        return None;
    }
    // Entries with other hard links cannot independently release blocks.
    if metadata.nlink() > 1 || metadata.blocks() == 0 {
        return Some(0);
    }
    Some(shared_extent_free_bytes(&file)?.min(metadata.blocks().saturating_mul(512)))
}

#[cfg(not(target_os = "linux"))]
fn observe_private_bytes(_node: &FileNode) -> Option<u64> {
    // Without extent-sharing information, do not claim that deleting
    // a possible clone would free any space.
    None
}

#[cfg(target_os = "linux")]
#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FiemapExtent {
    logical: u64,
    physical: u64,
    length: u64,
    reserved64: [u64; 2],
    flags: u32,
    reserved: [u32; 3],
}

#[cfg(target_os = "linux")]
#[repr(C)]
struct Fiemap {
    start: u64,
    length: u64,
    flags: u32,
    mapped_extents: u32,
    extent_count: u32,
    reserved: u32,
    extents: [FiemapExtent; 32],
}

/// Return the known private subset of the first batch of extents. Unsupported
/// filesystems return `None`; an allocation without evidence is not credited.
#[cfg(target_os = "linux")]
fn shared_extent_free_bytes(file: &fs::File) -> Option<u64> {
    use std::os::fd::AsRawFd;
    const FS_IOC_FIEMAP: libc::c_ulong = 0xc020_660b;
    // Skip extents that are unknown, delayed, encoded, or shared.
    const NOT_KNOWN_PRIVATE: u32 = 0x0000_0002 | 0x0000_0004 | 0x0000_0008 | 0x0000_2000;
    let mut map = Fiemap {
        start: 0,
        length: u64::MAX,
        flags: 0,
        mapped_extents: 0,
        extent_count: 32,
        reserved: 0,
        extents: [FiemapExtent::default(); 32],
    };
    // FIEMAP is an observation ioctl; it does not alter the file.
    let result = unsafe { libc::ioctl(file.as_raw_fd(), FS_IOC_FIEMAP, &mut map) };
    if result != 0 || map.mapped_extents == 0 {
        return None;
    }
    Some(
        map.extents[..map.mapped_extents.min(map.extent_count) as usize]
            .iter()
            .filter(|extent| extent.flags & NOT_KNOWN_PRIVATE == 0)
            .map(|extent| extent.length)
            .sum(),
    )
}

fn identity(meta: &fs::Metadata, _path: &Path) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        format!("{}:{}", meta.dev(), meta.ino())
    }
    #[cfg(not(unix))]
    {
        path.to_string_lossy().into_owned()
    }
}

fn cache_file(dir: &Path) -> PathBuf {
    dir.join("copy-hashes.json")
}

fn read_cache(dir: &Path) -> Result<Cache> {
    let file = cache_file(dir);
    if !file.exists() {
        return Ok(Cache::new());
    }
    let text = fs::read_to_string(&file).with_context(|| file.display().to_string())?;
    Ok(serde_json::from_str(&text).unwrap_or_default())
}

fn write_cache(dir: &Path, cache: &Cache) -> Result<()> {
    fs::create_dir_all(dir)?;
    let mut temporary = tempfile::NamedTempFile::new_in(dir)?;
    serde_json::to_writer(temporary.as_file_mut(), cache)?;
    temporary.persist(cache_file(dir))?;
    Ok(())
}

fn cached_or_hash_ends(
    cache: &mut Cache,
    candidate: &Candidate,
    deadline: Instant,
) -> Result<String> {
    let key = candidate.path.to_string_lossy().into_owned();
    if let Some(entry) = cache.get(&key) {
        if entry.kind == candidate.kind
            && entry.size == candidate.logical_bytes
            && entry.revision == candidate.revision
        {
            if let Some(hash) = &entry.ends {
                return Ok(hash.clone());
            }
        }
    }
    let mut hasher = Sha256::new();
    update_structure(&mut hasher, candidate);
    for file in &candidate.files {
        if Instant::now() >= deadline {
            anyhow::bail!("copy scan deadline exceeded")
        }
        update_name(&mut hasher, &file.relative);
        hasher.update(file.size.to_le_bytes());
        let mut handle = fs::File::open(&file.path)?;
        update_ends(&mut handle, file.size, &mut hasher)?;
    }
    for directory in &candidate.directories {
        update_name(&mut hasher, directory);
    }
    let hash = format!("{:x}", hasher.finalize());
    let full = cache.get(&key).and_then(|entry| {
        (entry.kind == candidate.kind
            && entry.size == candidate.logical_bytes
            && entry.revision == candidate.revision)
            .then(|| entry.full.clone())
            .flatten()
    });
    cache.insert(
        key,
        CachedHash {
            kind: candidate.kind,
            size: candidate.logical_bytes,
            revision: candidate.revision.clone(),
            ends: Some(hash.clone()),
            full,
        },
    );
    Ok(hash)
}

fn cached_or_hash_full(
    cache: &mut Cache,
    candidate: &Candidate,
    deadline: Instant,
) -> Result<String> {
    let key = candidate.path.to_string_lossy().into_owned();
    if let Some(entry) = cache.get(&key) {
        if entry.kind == candidate.kind
            && entry.size == candidate.logical_bytes
            && entry.revision == candidate.revision
        {
            if let Some(hash) = &entry.full {
                return Ok(hash.clone());
            }
        }
    }
    let mut hasher = Sha256::new();
    update_structure(&mut hasher, candidate);
    for file in &candidate.files {
        if Instant::now() >= deadline {
            anyhow::bail!("copy scan deadline exceeded")
        }
        update_name(&mut hasher, &file.relative);
        hasher.update(file.size.to_le_bytes());
        let mut handle = fs::File::open(&file.path)?;
        let mut buffer = [0u8; 64 * 1024];
        loop {
            if Instant::now() >= deadline {
                anyhow::bail!("copy scan deadline exceeded")
            }
            let read = handle.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        let after = handle.metadata()?;
        if after.len() != file.size || changed(&after) != file.changed {
            anyhow::bail!("candidate changed while hashing: {}", file.path.display());
        }
    }
    for directory in &candidate.directories {
        update_name(&mut hasher, directory);
    }
    let hash = format!("{:x}", hasher.finalize());
    let ends = cache.get(&key).and_then(|entry| {
        (entry.kind == candidate.kind
            && entry.size == candidate.logical_bytes
            && entry.revision == candidate.revision)
            .then(|| entry.ends.clone())
            .flatten()
    });
    cache.insert(
        key,
        CachedHash {
            kind: candidate.kind,
            size: candidate.logical_bytes,
            revision: candidate.revision.clone(),
            ends,
            full: Some(hash.clone()),
        },
    );
    Ok(hash)
}

fn update_name(hasher: &mut Sha256, name: &[u8]) {
    hasher.update((name.len() as u64).to_le_bytes());
    hasher.update(name);
}

fn update_structure(hasher: &mut Sha256, candidate: &Candidate) {
    hasher.update([match candidate.kind {
        Kind::File => b'f',
        Kind::Folder => b'd',
    }]);
    hasher.update(candidate.logical_bytes.to_le_bytes());
    hasher.update((candidate.files.len() as u64).to_le_bytes());
    hasher.update((candidate.directories.len() as u64).to_le_bytes());
}

fn update_ends(handle: &mut fs::File, size: u64, hasher: &mut Sha256) -> Result<()> {
    let amount = size.min(END_BYTES) as usize;
    let mut first = vec![0u8; amount];
    handle.read_exact(&mut first)?;
    hasher.update(&first);
    if size > END_BYTES {
        handle.seek(SeekFrom::End(-(END_BYTES as i64)))?;
        let mut last = vec![0u8; amount];
        handle.read_exact(&mut last)?;
        hasher.update(&last);
    }
    Ok(())
}

/// Change only the blocking thread running this probe, then restore its old
/// priority before Tokio reuses it for work unrelated to disk copies.
#[cfg(target_os = "linux")]
struct IdleIo(libc::c_long);

#[cfg(target_os = "linux")]
impl IdleIo {
    fn enter() -> Result<Self> {
        const PROCESS: libc::c_int = 1;
        const IDLE: libc::c_int = 3 << 13;
        // A zero `who` selects the calling thread.
        let old = unsafe { libc::syscall(libc::SYS_ioprio_get, PROCESS, 0) };
        if old < 0 || unsafe { libc::syscall(libc::SYS_ioprio_set, PROCESS, 0, IDLE) } < 0 {
            return Err(std::io::Error::last_os_error()).context("set idle disk priority");
        }
        Ok(Self(old))
    }
}

#[cfg(target_os = "linux")]
impl Drop for IdleIo {
    fn drop(&mut self) {
        let restored = unsafe { libc::syscall(libc::SYS_ioprio_set, 1, 0, self.0) };
        if restored < 0 {
            tracing::warn!("could not restore blocking worker I/O priority");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copies_private_total_credits_only_observed_private_bytes() {
        for (observations, total) in [
            ([None, None, None], None),
            ([None, Some(0), None], Some(0)),
            ([Some(1024), None, Some(512)], Some(1536)),
        ] {
            assert_eq!(private_total(observations.into_iter()), total);
        }
    }

    #[test]
    fn copies_roots_respect_visible_disks_and_exclusions() {
        let roots = [PathBuf::from("/volume")];
        let excludes = GlobSetBuilder::new()
            .add(Glob::new("/volume/private").unwrap())
            .build()
            .unwrap();
        for (path, expected) in [
            ("/volume", true),
            ("/volume/share", true),
            ("/volume/private/share", false),
            ("/volume-elsewhere", false),
        ] {
            assert_eq!(
                root_is_visible(Path::new(path), &roots, &excludes),
                expected
            );
        }
    }

    #[test]
    fn copies_folder_revision_uses_each_member_timestamp() {
        let directory = DirectoryNode {
            path: "/root/copy".into(),
            changed: 100,
            files: 0..1,
            descendants: 0..0,
        };
        let mut file = FileNode {
            path: directory.path.join("data"),
            relative: Vec::new(),
            size: 20,
            changed: 10,
            identity: "test".into(),
        };
        let old = folder_candidate(&directory, std::slice::from_ref(&file), &[], 19).unwrap();
        assert_eq!(old.files[0].relative, b"data\0");
        assert!(folder_candidate(&directory, std::slice::from_ref(&file), &[], 20).is_none());
        for stamp in [10, 11] {
            file.changed = stamp;
            let current =
                folder_candidate(&directory, std::slice::from_ref(&file), &[], 19).unwrap();
            assert_eq!(current.revision == old.revision, stamp == 10);
        }
    }
}

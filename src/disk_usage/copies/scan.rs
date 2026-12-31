//! Read-only filesystem probes for the staged copies comparison.
use super::{Kind, Probe, Sample, Stage, Verified};
use crate::disk_usage::DiskUsageConfig;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    time::Instant,
};

const END_BYTES: u64 = 64 * 1024;
const MAX_FILES: usize = 100_000;

#[derive(Clone, Debug)]
struct FileNode {
    path: PathBuf,
    relative: String,
    size: u64,
    changed: u128,
    private_bytes: u64,
    identity: String,
}

#[derive(Clone, Debug)]
struct DirectoryNode {
    path: PathBuf,
    changed: u128,
    files: Vec<FileNode>,
    directories: Vec<String>,
}

#[derive(Clone, Debug)]
struct Candidate {
    kind: Kind,
    path: PathBuf,
    logical_bytes: u64,
    changed: u128,
    private_bytes: u64,
    shape: String,
    files: Vec<FileNode>,
    directories: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CachedHash {
    kind: Kind,
    size: u64,
    changed: u128,
    ends: Option<String>,
    full: Option<String>,
}

type Cache = BTreeMap<String, CachedHash>;

/// Probe only explicitly configured roots. The caller chooses one stage so a peer never
/// receives file contents or full hashes before the previous stage found a collision.
pub(crate) fn probe(
    config: &DiskUsageConfig,
    roots: &[PathBuf],
    _exclude: &[PathBuf],
    _pressure_file: Option<&Path>,
    stage: &Stage,
    deadline: Instant,
) -> Result<Probe> {
    let mut candidates = Vec::new();
    let mut partial = false;
    for root in roots {
        if Instant::now() >= deadline {
            partial = true;
            break;
        }
        let mut files = Vec::new();
        let mut directories = Vec::new();
        if let Err(error) = collect(
            root,
            root,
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
        // Direct files are candidates independently. Directory candidates use logical bytes
        // counted once per physical inode, so a hard link cannot inflate room.
        let mut owned_files = HashSet::new();
        let mut root_dirs = directories;
        root_dirs.sort_by(|a, b| a.path.cmp(&b.path));
        for file in files.iter().cloned() {
            if owned_files.insert(file.identity.clone()) && file.size > config.copy_min_bytes {
                candidates.push(Candidate {
                    kind: Kind::File,
                    path: file.path.clone(),
                    logical_bytes: file.size,
                    changed: file.changed,
                    private_bytes: file.private_bytes,
                    shape: format!("file:{}", file.size),
                    files: vec![file],
                    directories: Vec::new(),
                });
            }
        }
        for directory in root_dirs {
            let mut seen = HashSet::new();
            let mut logical_bytes = 0u64;
            let mut private_bytes = 0u64;
            let mut member_files = Vec::new();
            for file in directory.files {
                if seen.insert(file.identity.clone()) {
                    logical_bytes = logical_bytes.saturating_add(file.size);
                    private_bytes = private_bytes.saturating_add(file.private_bytes);
                    member_files.push(file);
                }
            }
            member_files.sort_by(|a, b| a.relative.cmp(&b.relative));
            if logical_bytes > config.copy_min_bytes {
                let shape = format!("folder:{}:{}", logical_bytes, member_files.len());
                candidates.push(Candidate {
                    kind: Kind::Folder,
                    path: directory.path,
                    logical_bytes,
                    changed: directory.changed,
                    private_bytes,
                    shape,
                    files: member_files,
                    directories: directory.directories,
                });
            }
        }
    }

    // A second folder made entirely from hard links has no additional occupied blocks. This
    // ownership pass is deliberately separate from hashing, and never mutates the files.
    let mut owned_by_kind = BTreeMap::<Kind, HashSet<String>>::new();
    for candidate in &mut candidates {
        let owned = owned_by_kind.entry(candidate.kind).or_default();
        let mut private_bytes = 0u64;
        for file in &candidate.files {
            if owned.insert(file.identity.clone()) {
                private_bytes = private_bytes.saturating_add(file.private_bytes);
            }
        }
        candidate.private_bytes = private_bytes;
    }

    let mut cache = read_cache(&config.snapshot_dir)?;
    let result = match stage {
        Stage::Sizes => Probe {
            shapes: candidates
                .into_iter()
                .map(|candidate| candidate.shape)
                .collect(),
            partial,
            ..Probe::default()
        },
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
            let wanted: HashSet<_> = samples.iter().cloned().collect();
            let mut verified = Vec::new();
            for candidate in candidates {
                if Instant::now() >= deadline {
                    partial = true;
                    break;
                }
                let ends = cached_or_hash_ends(&mut cache, &candidate, deadline)?;
                if !wanted.contains(&Sample {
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
                    private_bytes: Some(candidate.private_bytes),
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

fn collect(
    root: &Path,
    path: &Path,
    files: &mut Vec<FileNode>,
    directories: &mut Vec<DirectoryNode>,
    partial: &mut bool,
    deadline: Instant,
) -> Result<()> {
    if files.len() >= MAX_FILES || Instant::now() >= deadline {
        *partial = true;
        return Ok(());
    }
    let metadata = fs::symlink_metadata(path).with_context(|| path.display().to_string())?;
    if metadata.is_file() {
        files.push(FileNode {
            path: path.to_owned(),
            relative: relative(root, path),
            size: metadata.len(),
            changed: changed(&metadata),
            private_bytes: allocated(&metadata, path),
            identity: identity(&metadata, path),
        });
        return Ok(());
    }
    if !metadata.is_dir() {
        return Ok(());
    }
    let mut own_files = Vec::new();
    let mut child_dirs = Vec::new();
    let entries = match fs::read_dir(path) {
        Ok(entries) => entries,
        Err(_) => {
            *partial = true;
            return Ok(());
        }
    };
    for entry in entries {
        let Ok(entry) = entry else {
            *partial = true;
            continue;
        };
        let child = entry.path();
        let before = fs::symlink_metadata(&child);
        let Ok(before) = before else {
            *partial = true;
            continue;
        };
        if before.is_dir() {
            collect(root, &child, files, directories, partial, deadline)?;
            child_dirs.push(relative(root, &child));
        } else if before.is_file() {
            collect(root, &child, files, directories, partial, deadline)?;
        }
        if files.len() >= MAX_FILES || Instant::now() >= deadline {
            *partial = true;
            break;
        }
    }
    let mut newest = changed(&metadata);
    let mut seen = HashSet::new();
    for file in files.iter().filter(|file| file.path.starts_with(path)) {
        newest = newest.max(file.changed);
        if seen.insert(file.identity.clone()) {
            own_files.push(file.clone());
        }
    }
    for directory in directories
        .iter()
        .filter(|directory| directory.path.starts_with(path))
    {
        newest = newest.max(directory.changed);
    }
    directories.push(DirectoryNode {
        path: path.to_owned(),
        changed: newest,
        files: own_files,
        directories: child_dirs,
    });
    Ok(())
}

fn relative(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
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

fn allocated(meta: &fs::Metadata, path: &Path) -> u64 {
    #[cfg(target_os = "linux")]
    if let Some(bytes) = shared_extent_free_bytes(path) {
        return bytes;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        meta.blocks().saturating_mul(512)
    }
    #[cfg(not(unix))]
    {
        meta.len()
    }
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

/// Return allocated bytes that are not marked shared by the filesystem. An unsupported
/// filesystem simply returns `None`, retaining the conservative `st_blocks` estimate.
#[cfg(target_os = "linux")]
fn shared_extent_free_bytes(path: &Path) -> Option<u64> {
    use std::{fs::File, os::fd::AsRawFd};
    const FS_IOC_FIEMAP: libc::c_ulong = 0xc020_660b;
    const FIEMAP_EXTENT_SHARED: u32 = 0x0000_2000;
    let file = File::open(path).ok()?;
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
            .filter(|extent| extent.flags & FIEMAP_EXTENT_SHARED == 0)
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
    let file = cache_file(dir);
    let temporary = file.with_extension("json.tmp");
    let text = serde_json::to_vec(cache)?;
    fs::write(&temporary, text)?;
    fs::rename(temporary, file)?;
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
            && entry.changed == candidate.changed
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
        hasher.update(file.relative.as_bytes());
        hasher.update(file.size.to_le_bytes());
        let mut handle = fs::File::open(&file.path)?;
        update_ends(&mut handle, file.size, &mut hasher)?;
    }
    for directory in &candidate.directories {
        hasher.update(directory.as_bytes());
    }
    let hash = format!("{:x}", hasher.finalize());
    let full = cache.get(&key).and_then(|entry| {
        (entry.kind == candidate.kind
            && entry.size == candidate.logical_bytes
            && entry.changed == candidate.changed)
            .then(|| entry.full.clone())
            .flatten()
    });
    cache.insert(
        key,
        CachedHash {
            kind: candidate.kind,
            size: candidate.logical_bytes,
            changed: candidate.changed,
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
            && entry.changed == candidate.changed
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
        hasher.update(file.relative.as_bytes());
        hasher.update(file.size.to_le_bytes());
        let mut handle = fs::File::open(&file.path)?;
        let mut buffer = [0u8; 64 * 1024];
        loop {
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
        hasher.update(directory.as_bytes());
    }
    let hash = format!("{:x}", hasher.finalize());
    let ends = cache.get(&key).and_then(|entry| {
        (entry.kind == candidate.kind
            && entry.size == candidate.logical_bytes
            && entry.changed == candidate.changed)
            .then(|| entry.ends.clone())
            .flatten()
    });
    cache.insert(
        key,
        CachedHash {
            kind: candidate.kind,
            size: candidate.logical_bytes,
            changed: candidate.changed,
            ends,
            full: Some(hash.clone()),
        },
    );
    Ok(hash)
}

fn update_structure(hasher: &mut Sha256, candidate: &Candidate) {
    hasher.update([match candidate.kind {
        Kind::File => b'f',
        Kind::Folder => b'd',
    }]);
    hasher.update(candidate.logical_bytes.to_le_bytes());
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

//! Resumable, single-filesystem metadata walk. A checkpoint includes the DFS frontier,
//! completed entries and hard-link accounting; all are committed together.
use super::{Entry, Totals};
use anyhow::{ensure, Context, Result};
use globset::GlobSet;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct Size {
    blocks: u64,
    changed: i64,
    files: u64,
}

impl Size {
    fn add(&mut self, other: Self) {
        self.blocks = self.blocks.saturating_add(other.blocks);
        self.changed = self.changed.max(other.changed);
        self.files = self.files.saturating_add(other.files);
    }
}

#[derive(Serialize, Deserialize)]
struct Frame {
    path: PathBuf,
    size: Size,
    pending: Vec<String>,
}

#[derive(Serialize, Deserialize)]
pub struct Walk {
    pub started: i64,
    device: u64,
    inode: u64,
    min_kib: u64,
    patterns: Vec<String>,
    hard_links: HashSet<u64>,
    pub totals: Totals,
    pub entries: Vec<Entry>,
    stack: Vec<Frame>,
}

impl Walk {
    pub fn open(
        root: &Path,
        min_kib: u64,
        patterns: &[String],
        started: i64,
        checkpoint: &Path,
    ) -> Result<Self> {
        let meta = fs::symlink_metadata(root).with_context(|| root.display().to_string())?;
        ensure!(
            root.is_absolute() && root.to_str().is_some() && meta.is_dir(),
            "scan root must be an absolute UTF-8 directory, not a symlink"
        );
        match fs::File::open(checkpoint) {
            Ok(file) => {
                let state: Self = serde_json::from_reader(std::io::BufReader::new(file))?;
                if state.matches(meta.dev(), meta.ino(), min_kib, patterns) {
                    return Ok(state);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let mut state = Self {
            started,
            device: meta.dev(),
            inode: meta.ino(),
            min_kib,
            patterns: patterns.into(),
            hard_links: HashSet::new(),
            totals: Totals::default(),
            entries: Vec::new(),
            stack: Vec::new(),
        };
        state.visit(root.to_owned(), &meta);
        Ok(state)
    }

    fn matches(&self, device: u64, inode: u64, min_kib: u64, patterns: &[String]) -> bool {
        (
            self.device,
            self.inode,
            self.min_kib,
            self.patterns.as_slice(),
        ) == (device, inode, min_kib, patterns)
    }

    pub fn advance(&mut self, exclude: &GlobSet, state_dir: &Path, steps: usize) -> bool {
        for _ in 0..steps {
            let Some(frame) = self.stack.last_mut() else {
                return true;
            };
            let Some(name) = frame.pending.pop() else {
                let frame = self.stack.pop().unwrap();
                self.finish(frame.path, frame.size, true);
                continue;
            };
            let path = frame.path.join(name);
            if path.starts_with(state_dir) || exclude.is_match(&path) {
                self.totals.excluded += 1;
                continue;
            }
            match fs::symlink_metadata(&path) {
                Ok(meta) if meta.dev() == self.device => self.visit(path, &meta),
                Ok(_) => self.totals.other_filesystems += 1,
                Err(_) => self.totals.unreadable_entries += 1,
            }
        }
        self.stack.is_empty()
    }

    fn visit(&mut self, path: PathBuf, meta: &fs::Metadata) {
        self.totals.seen += 1;
        if is_git(&path, meta.is_dir()) {
            self.totals.git.push(path.clone());
        }
        let shared = !meta.is_dir() && meta.nlink() > 1;
        let blocks = if !shared || self.hard_links.insert(meta.ino()) {
            meta.blocks()
        } else {
            0
        };
        let size = Size {
            blocks,
            changed: meta.mtime(),
            files: u64::from(meta.is_file()),
        };
        if !meta.is_dir() {
            self.finish(path, size, false);
            return;
        }
        let mut pending = Vec::new();
        match fs::read_dir(&path) {
            Ok(entries) => {
                for entry in entries {
                    match entry
                        .ok()
                        .and_then(|entry| entry.file_name().into_string().ok())
                    {
                        Some(name) => pending.push(name),
                        None => self.totals.unreadable_entries += 1,
                    }
                }
            }
            Err(_) => self.totals.unreadable += 1,
        }
        self.stack.push(Frame {
            path,
            size,
            pending,
        });
    }

    fn finish(&mut self, path: PathBuf, size: Size, dir: bool) {
        let root = self.stack.is_empty();
        if let Some(parent) = self.stack.last_mut() {
            parent.size.add(size);
        }
        if root || size.blocks / 2 >= self.min_kib {
            self.entries.push(Entry {
                path: path
                    .into_os_string()
                    .into_string()
                    .expect("checked UTF-8 path"),
                kib: size.blocks / 2,
                changed: size.changed,
                dir,
                files: Some(size.files),
                allocated_bytes: Some(size.blocks.saturating_mul(512)),
            });
        }
    }
}

fn is_git(path: &Path, dir: bool) -> bool {
    let name = path.file_name().unwrap_or_default();
    name == ".git" || (dir && name.to_string_lossy().ends_with(".git"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sums_subtree_size_and_uses_newest_change() {
        for (changes, newest) in [([-4, -7, -5], -4), ([4, 9, 0], 9)] {
            let mut size = Size {
                blocks: 1,
                changed: changes[0],
                files: 0,
            };
            for changed in &changes[1..] {
                size.add(Size {
                    blocks: 2,
                    changed: *changed,
                    files: 1,
                });
            }
            assert_eq!((size.blocks, size.changed, size.files), (5, newest, 2));
        }
    }

    #[test]
    fn checkpoint_identity_includes_mount_and_settings() {
        let state = Walk {
            started: 0,
            device: 1,
            inode: 2,
            min_kib: 3,
            patterns: vec!["a".into()],
            hard_links: Default::default(),
            totals: Default::default(),
            entries: vec![],
            stack: vec![],
        };
        for (device, inode, min, patterns, yes) in [
            (1, 2, 3, vec!["a".into()], true),
            (2, 2, 3, vec!["a".into()], false),
            (1, 4, 3, vec!["a".into()], false),
            (1, 2, 7, vec!["a".into()], false),
            (1, 2, 3, vec![], false),
        ] {
            assert_eq!(state.matches(device, inode, min, &patterns), yes);
        }
    }

    #[test]
    fn git_is_a_folder_a_file_or_a_bare_repository() {
        for (path, dir, expected) in [
            ("/a/.git", true, true),
            ("/a/.git", false, true),
            ("/a/bare.git", true, true),
            ("/a/notes.git", false, false),
            ("/a/.github", true, false),
        ] {
            assert_eq!(is_git(Path::new(path), dir), expected, "{path} {dir}");
        }
    }
}

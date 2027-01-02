//! Measures one filesystem: allocated size and newest change of every big folder and file.
use super::{Entry, Totals};
use anyhow::{bail, Context, Result};
use globset::GlobSet;
use std::{collections::HashSet, fs, os::unix::fs::MetadataExt, path::Path};

struct Walk<'a> {
    device: u64,
    exclude: &'a GlobSet,
    min_kib: u64,
    hard_links: HashSet<u64>,
    totals: Totals,
    entries: Vec<Entry>,
    may_continue: &'a mut dyn FnMut() -> bool,
}

/// Every `CHECK_EVERY` files the walk asks `may_continue`; false ends it with an error,
/// so a half-measured disk is never published.
const CHECK_EVERY: u64 = 5_000;

pub fn walk(
    root: &Path,
    exclude: &GlobSet,
    min_kib: u64,
    may_continue: &mut dyn FnMut() -> bool,
) -> Result<(Vec<Entry>, Totals)> {
    let meta = fs::symlink_metadata(root).with_context(|| root.display().to_string())?;
    let mut walk = Walk {
        device: meta.dev(),
        exclude,
        min_kib,
        hard_links: HashSet::new(),
        totals: Totals::default(),
        entries: Vec::new(),
        may_continue,
    };
    walk.visit(root, &meta)?;
    Ok((walk.entries, walk.totals))
}

impl Walk<'_> {
    /// Returns 512-byte blocks, newest change and the number of regular-file entries.
    fn visit(&mut self, path: &Path, meta: &fs::Metadata) -> Result<(u64, i64, u64)> {
        self.totals.seen += 1;
        if self.totals.seen.is_multiple_of(CHECK_EVERY) && !(self.may_continue)() {
            bail!("stopped: the host is busy");
        }
        if is_git(path, meta.is_dir()) {
            self.totals.git.push(path.to_owned());
        }
        let shared = !meta.is_dir() && meta.nlink() > 1;
        let counted = !shared || self.hard_links.insert(meta.ino());
        let mut blocks = if counted { meta.blocks() } else { 0 };
        let mut changed = meta.mtime();
        let mut files = u64::from(meta.is_file());
        if meta.is_dir() {
            match fs::read_dir(path) {
                Ok(children) => {
                    for child in children.flatten() {
                        let child = child.path();
                        // A file may vanish between listing and reading.
                        let Ok(meta) = fs::symlink_metadata(&child) else {
                            continue;
                        };
                        if meta.dev() != self.device || self.exclude.is_match(&child) {
                            continue;
                        }
                        let (inside, newest, count) = self.visit(&child, &meta)?;
                        blocks += inside;
                        changed = changed.max(newest);
                        files += count;
                    }
                }
                Err(_) => self.totals.unreadable += 1,
            }
        }
        if blocks / 2 >= self.min_kib {
            self.entries.push(Entry {
                path: path.to_string_lossy().into_owned(),
                kib: blocks / 2,
                changed,
                dir: meta.is_dir(),
                allocated_bytes: Some(blocks.saturating_mul(512)),
                files: Some(files),
                filesystem_kind: Some(
                    filesystem_kind(meta.is_dir(), meta.is_file(), meta.file_type().is_symlink())
                        .to_owned(),
                ),
            });
        }
        Ok((blocks, changed, files))
    }
}

fn filesystem_kind(dir: bool, file: bool, symlink: bool) -> &'static str {
    if dir {
        "directory"
    } else if file {
        "file"
    } else if symlink {
        "symlink"
    } else {
        "other"
    }
}

fn is_git(path: &Path, dir: bool) -> bool {
    let name = path.file_name().unwrap_or_default();
    name == ".git" || (dir && name.to_string_lossy().ends_with(".git"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use globset::{Glob, GlobSetBuilder};

    #[test]
    fn sums_folders_counts_hard_links_once_and_skips_excluded_names() {
        let temp = tempfile::tempdir().unwrap();
        let project = temp.path().join("project/node_modules");
        fs::create_dir_all(&project).unwrap();
        fs::create_dir_all(temp.path().join("private")).unwrap();
        fs::write(project.join("big"), vec![7u8; 2 << 20]).unwrap();
        fs::hard_link(project.join("big"), temp.path().join("same")).unwrap();
        fs::write(temp.path().join("private/big"), vec![7u8; 2 << 20]).unwrap();
        fs::write(temp.path().join("small"), b"x").unwrap();
        let exclude = GlobSetBuilder::new()
            .add(Glob::new("**/private").unwrap())
            .build()
            .unwrap();
        let (entries, totals) = walk(temp.path(), &exclude, 1024, &mut || true).unwrap();
        let kib = |suffix: &str| {
            entries
                .iter()
                .find(|entry| entry.path.ends_with(suffix))
                .map(|entry| entry.kib)
        };
        let root = entries.last().unwrap();
        assert_eq!(root.path, temp.path().to_string_lossy());
        assert!((2048..3000).contains(&root.kib), "{}", root.kib);
        assert_eq!(kib("private"), None);
        assert_eq!(kib("small"), None);
        assert_eq!(totals.unreadable, 0);
    }

    #[test]
    fn reports_filesystem_kind_from_observed_type() {
        for (dir, file, link, expected) in [
            (true, false, false, "directory"),
            (false, true, false, "file"),
            (false, false, true, "symlink"),
            (false, false, false, "other"),
        ] {
            assert_eq!(filesystem_kind(dir, file, link), expected);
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

    #[test]
    fn a_refused_turn_is_an_error_not_a_short_list() {
        let temp = tempfile::tempdir().unwrap();
        for index in 0..CHECK_EVERY {
            fs::write(temp.path().join(index.to_string()), b"").unwrap();
        }
        let none = GlobSet::empty();
        assert!(walk(temp.path(), &none, 1024, &mut || false).is_err());
    }
}

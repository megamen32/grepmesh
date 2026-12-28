//! Measures a cloud disk through rclone, so every cloud rclone can reach works the same way.
//!
//! rclone only lists names, sizes and dates; no file content is downloaded.
use super::{Entry, Totals};
use anyhow::{ensure, Context, Result};
use globset::GlobSet;
use std::{
    collections::HashMap,
    io::{BufRead, BufReader},
    path::Path,
    process::{Command, Stdio},
};

/// How a remote is shown: `yadisk:` stays, `yadisk:photos/` becomes `yadisk:/photos`.
pub fn root(remote: &str) -> String {
    let (name, folder) = remote.split_once(':').unwrap_or((remote, ""));
    match folder.trim_matches('/') {
        "" => format!("{name}:"),
        folder => format!("{name}:/{folder}"),
    }
}

/// One line of `rclone lsf --format stp`: size, time in UTC, path.
fn parse(line: &str) -> Option<(u64, i64, &str)> {
    let mut parts = line.splitn(3, '\t');
    // Documents that a cloud generates on the fly report size -1.
    let size = parts.next()?.parse::<i64>().ok()?.max(0) as u64;
    let changed = seconds(parts.next()?)?;
    let path = parts.next().filter(|path| !path.is_empty())?;
    Some((size, changed, path))
}

/// `2026-12-28 18:30:05` as unix seconds.
fn seconds(text: &str) -> Option<i64> {
    let mut numbers = text.split(['-', ' ', ':']).map(str::parse::<i64>);
    let mut next = || numbers.next()?.ok();
    let (year, month, day) = (next()?, next()?, next()?);
    let (hour, minute, second) = (next()?, next()?, next()?);
    // Days since 1970-01-01 in the Gregorian calendar, counting years from March.
    let year = if month <= 2 { year - 1 } else { year };
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let days =
        365 * year + year.div_euclid(4) - year.div_euclid(100) + year.div_euclid(400) + day_of_year
            - 719_468;
    Some(days * 86_400 + hour * 3_600 + minute * 60 + second)
}

/// Adds files up into folders.
struct Tree<'a> {
    root: &'a str,
    exclude: &'a GlobSet,
    files: Vec<Entry>,
    folders: HashMap<String, (u64, i64)>,
    totals: Totals,
}

impl<'a> Tree<'a> {
    fn new(root: &'a str, exclude: &'a GlobSet) -> Self {
        Self {
            root,
            exclude,
            files: Vec::new(),
            folders: HashMap::from([(root.to_owned(), (0, 0))]),
            totals: Totals::default(),
        }
    }

    fn add(&mut self, line: &str) {
        self.totals.seen += 1;
        let Some((size, changed, path)) = parse(line) else {
            self.totals.unreadable += 1;
            return;
        };
        let path = format!("{}/{path}", self.root);
        let above = || {
            path.match_indices('/')
                .map(|(end, _)| &path[..end])
                .filter(|folder| folder.len() >= self.root.len())
        };
        if self.exclude.is_match(&path) || above().any(|folder| self.exclude.is_match(folder)) {
            return;
        }
        for folder in above() {
            let sum = self.folders.entry(folder.to_owned()).or_default();
            sum.0 += size;
            sum.1 = sum.1.max(changed);
        }
        self.files.push(entry(path, size, changed, false));
    }

    fn finish(self) -> (Vec<Entry>, Totals) {
        let mut entries = self.files;
        entries.extend(
            self.folders
                .into_iter()
                .map(|(path, (size, changed))| entry(path, size, changed, true)),
        );
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        (entries, self.totals)
    }
}

fn entry(path: String, bytes: u64, changed: i64, dir: bool) -> Entry {
    Entry {
        path,
        kib: bytes.div_ceil(1024),
        changed,
        dir,
    }
}

/// Every file and folder of the remote. A listing that rclone could not finish is an error,
/// so the previous snapshot stays.
pub fn list(rclone: &Path, remote: &str, exclude: &GlobSet) -> Result<(Vec<Entry>, Totals)> {
    let mut child = Command::new(rclone)
        .args(["lsf", "--recursive", "--files-only", "--format", "stp"])
        .args(["--separator", "\t", "--low-level-retries", "20", "--"])
        .arg(remote)
        .env("TZ", "UTC")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .with_context(|| format!("cannot start {}", rclone.display()))?;
    let output = child.stdout.take().context("rclone has no output")?;
    let root = root(remote);
    let mut tree = Tree::new(&root, exclude);
    for line in BufReader::new(output).split(b'\n') {
        tree.add(&String::from_utf8_lossy(&line?));
    }
    let status = child.wait()?;
    ensure!(status.success(), "rclone could not list {remote}: {status}");
    Ok(tree.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use globset::{Glob, GlobSetBuilder};

    #[test]
    fn a_remote_is_shown_like_a_folder() {
        for (remote, shown) in [
            ("yadisk:", "yadisk:"),
            ("yadisk:/", "yadisk:"),
            ("yadisk:photos/2026/", "yadisk:/photos/2026"),
            ("yadisk", "yadisk:"),
        ] {
            assert_eq!(root(remote), shown);
        }
    }

    #[test]
    fn dates_become_unix_seconds() {
        for (text, expected) in [
            ("1970-01-01 00:00:00", 0),
            ("2000-02-29 00:00:01", 951_782_401),
            ("2026-12-28 18:30:05", 1_798_482_605),
        ] {
            assert_eq!(seconds(text), Some(expected), "{text}");
        }
        assert_eq!(seconds("yesterday"), None);
    }

    #[test]
    fn files_add_up_into_folders_and_excluded_ones_are_not_shown() {
        let exclude = GlobSetBuilder::new()
            .add(Glob::new("**/private").unwrap())
            .build()
            .unwrap();
        let mut tree = Tree::new("c:", &exclude);
        for line in [
            "2048\t1970-01-01 00:00:05\ta/b/one.zip",
            "1\t1970-01-01 00:00:09\ta/two words",
            "-1\t1970-01-01 00:00:01\tsheet",
            "9999\t1970-01-01 00:00:01\tprivate/x",
            "the rest of a name with a line break",
        ] {
            tree.add(line);
        }
        let (entries, totals) = tree.finish();
        let seen: Vec<_> = entries
            .iter()
            .map(|e| (e.path.as_str(), e.kib, e.changed, e.dir))
            .collect();
        assert_eq!(
            seen,
            [
                ("c:", 3, 9, true),
                ("c:/a", 3, 9, true),
                ("c:/a/b", 2, 5, true),
                ("c:/a/b/one.zip", 2, 5, false),
                ("c:/a/two words", 1, 9, false),
                ("c:/sheet", 0, 1, false),
            ]
        );
        assert_eq!((totals.seen, totals.unreadable), (5, 1));
    }
}

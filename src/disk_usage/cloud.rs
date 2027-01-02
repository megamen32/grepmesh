//! Measures a cloud disk through rclone, so every cloud rclone can reach works the same way.
//!
//! rclone only lists names, sizes and dates; no file content is downloaded.
use super::{classify, snapshot::Candidate, Entry, Totals};
use anyhow::{ensure, Context, Result};
use globset::GlobSet;
use serde::Deserialize;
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

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Listed {
    path: String,
    /// Documents that a cloud generates on the fly report -1.
    size: i64,
    mod_time: String,
}

#[derive(Debug, PartialEq)]
enum Line {
    File(u64, i64, String),
    /// The brackets around the list.
    Frame,
    Unreadable,
}

/// `rclone lsjson` prints a JSON list with one file per line, names escaped.
fn parse(line: &str) -> Line {
    let line = line.trim().trim_end_matches(',');
    if matches!(line, "" | "[" | "]") {
        return Line::Frame;
    }
    let listed: Option<Listed> = serde_json::from_str(line).ok();
    listed
        .and_then(|file| {
            let changed = seconds(&file.mod_time)?;
            Some(Line::File(file.size.max(0) as u64, changed, file.path))
        })
        .unwrap_or(Line::Unreadable)
}

/// RFC 3339 (`2026-12-28T21:30:05.12+03:00`) as unix seconds.
pub(crate) fn seconds(text: &str) -> Option<i64> {
    let (date, rest) = text.split_at_checked(19)?;
    let mut numbers = date.split(['-', 'T', ':']).map(str::parse::<i64>);
    let mut next = || numbers.next()?.ok();
    let (year, month, day) = (next()?, next()?, next()?);
    let (hour, minute, second) = (next()?, next()?, next()?);
    let zone = rest.trim_start_matches(|c: char| c == '.' || c.is_ascii_digit());
    let offset = match zone.split_at_checked(1)? {
        ("Z", "") => 0,
        (sign @ ("+" | "-"), ahead) => {
            let (hours, minutes) = ahead.split_once(':')?;
            let ahead = hours.parse::<i64>().ok()? * 3_600 + minutes.parse::<i64>().ok()? * 60;
            if sign == "+" {
                ahead
            } else {
                -ahead
            }
        }
        _ => return None,
    };
    // Days since 1970-01-01 in the Gregorian calendar, counting years from March.
    let year = if month <= 2 { year - 1 } else { year };
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let days =
        365 * year + year.div_euclid(4) - year.div_euclid(100) + year.div_euclid(400) + day_of_year
            - 719_468;
    Some(days * 86_400 + hour * 3_600 + minute * 60 + second - offset)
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
        let (size, changed, path) = match parse(line) {
            Line::Frame => return,
            Line::File(size, changed, path) => (size, changed, path),
            Line::Unreadable => {
                self.totals.seen += 1;
                self.totals.unreadable += 1;
                return;
            }
        };
        self.totals.seen += 1;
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
        // A cloud reports logical size, not allocated physical disk blocks.
        allocated_bytes: None,
        files: if dir { None } else { Some(1) },
        filesystem_kind: Some(if dir { "directory" } else { "file" }.into()),
    }
}

/// A cloud has no running programs and no git here, so only names and sizes decide.
pub fn candidates(entries: &[Entry], min_kib: u64) -> Vec<Candidate> {
    classify::candidates(entries)
        .into_iter()
        .filter(|(entry, _)| entry.kib >= min_kib)
        .map(|(entry, kind)| Candidate {
            entry: entry.clone(),
            kind,
            in_use: false,
            worktree: None,
        })
        .collect()
}

/// Every file and folder of the remote. A listing that rclone could not finish is an error,
/// so the previous snapshot stays.
pub fn list(rclone: &Path, remote: &str, exclude: &GlobSet) -> Result<(Vec<Entry>, Totals)> {
    let mut child = Command::new(rclone)
        .args(["lsjson", "--recursive", "--files-only", "--no-mimetype"])
        .args(["--low-level-retries", "20", "--"])
        .arg(remote)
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
            ("1970-01-01T00:00:00Z", 0),
            ("2000-02-29T00:00:01.000000000Z", 951_782_401),
            ("2026-12-28T21:30:05+03:00", 1_798_482_605),
            ("2026-12-28T13:00:05.5-05:30", 1_798_482_605),
        ] {
            assert_eq!(seconds(text), Some(expected), "{text}");
        }
        for text in [
            "yesterday",
            "2026-12-28T21:30:05",
            "2026-12-28T21:30:05 local",
        ] {
            assert_eq!(seconds(text), None, "{text}");
        }
    }

    #[test]
    fn files_add_up_into_folders_and_excluded_ones_are_not_shown() {
        let exclude = GlobSetBuilder::new()
            .add(Glob::new("**/private").unwrap())
            .build()
            .unwrap();
        let mut tree = Tree::new("c:", &exclude);
        for line in [
            "[",
            r#"{"Path":"a/b/one.zip","Name":"one.zip","Size":2048,"ModTime":"1970-01-01T00:00:05Z","IsDir":false},"#,
            r#"{"Path":"a/two\nlines","Size":1,"ModTime":"1970-01-01T00:00:09Z"},"#,
            r#"{"Path":"sheet","Size":-1,"ModTime":"1970-01-01T00:00:01Z"},"#,
            r#"{"Path":"private/x","Size":9999,"ModTime":"1970-01-01T00:00:01Z"},"#,
            r#"{"Path":"broken"}"#,
            "]",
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
                ("c:/a/two\nlines", 1, 9, false),
                ("c:/sheet", 0, 1, false),
            ]
        );
        assert_eq!((totals.seen, totals.unreadable), (5, 1));
    }

    #[test]
    fn only_big_rubbish_becomes_a_candidate() {
        let entries = [
            entry("c:/a.zip".into(), 5 << 20, 0, false),
            entry("c:/b.zip".into(), 5, 0, false),
            entry("c:/photo.raw".into(), 5 << 20, 0, false),
        ];
        let found = candidates(&entries, 1024);
        let paths: Vec<_> = found.iter().map(|c| c.entry.path.as_str()).collect();
        assert_eq!(paths, ["c:/a.zip"]);
        assert!(!found[0].in_use);
    }
}

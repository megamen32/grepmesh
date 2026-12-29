//! What `rclone lsjson` says about a disk, and which folders it could not list.
use crate::disk_usage::cloud::seconds;
use serde::Deserialize;
use std::collections::BTreeMap;

/// One file as the cloud describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub path: String,
    /// Online documents have no size.
    pub size: Option<u64>,
    /// Unix seconds.
    pub changed: i64,
    /// `MD5:…`; some clouds have none.
    pub hash: Option<String>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Listing {
    pub files: BTreeMap<String, Listed>,
    /// Folders the cloud did not list; an empty name is the whole disk.
    pub unlisted: Vec<String>,
    /// Lines that could not be understood.
    pub unreadable: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Line {
    path: String,
    size: i64,
    mod_time: String,
    #[serde(default)]
    hashes: BTreeMap<String, String>,
}

pub fn joined(folder: &str, name: &str) -> String {
    match folder {
        "" => name.to_owned(),
        folder => format!("{folder}/{name}"),
    }
}

/// `Some(None)` is a line that names a file but cannot be understood.
fn parse(line: &str, folder: &str) -> Option<Option<Listed>> {
    let line = line.trim().trim_end_matches(',');
    if matches!(line, "" | "[" | "]" | "[]") {
        return None;
    }
    let listed = serde_json::from_str::<Line>(line).ok().and_then(|file| {
        Some(Listed {
            path: joined(folder, &file.path),
            size: u64::try_from(file.size).ok(),
            changed: seconds(&file.mod_time)?,
            hash: file
                .hashes
                .into_iter()
                .find(|(_, value)| !value.is_empty())
                .map(|(kind, value)| format!("{kind}:{value}")),
        })
    });
    Some(listed)
}

/// Folders named in rclone's messages. One that vanished meanwhile is simply gone, unless it
/// is the place asked for. `failed` without a named folder makes the whole listing doubtful.
pub fn unlisted(messages: &str, folder: &str, failed: bool) -> Vec<String> {
    let mut named = false;
    let mut folders: Vec<String> = messages
        .lines()
        .filter_map(|line| {
            line.split_once("ERROR : ")?
                .1
                .split_once(": error listing: ")
        })
        .inspect(|_| named = true)
        .filter(|(name, why)| name.is_empty() || !why.contains("directory not found"))
        .map(|(name, _)| match name {
            "" => folder.to_owned(),
            name => joined(folder, name),
        })
        .collect();
    if failed && !named {
        folders.push(folder.to_owned());
    }
    folders.sort();
    folders.dedup();
    folders
}

impl Listing {
    /// Adds what the cloud printed about `folder`.
    pub fn with_lines(mut self, folder: &str, lines: impl IntoIterator<Item = String>) -> Self {
        for line in lines.into_iter().filter_map(|line| parse(&line, folder)) {
            match line {
                Some(file) => {
                    self.files.insert(file.path.clone(), file);
                }
                None => self.unreadable += 1,
            }
        }
        self
    }

    /// `folder` was asked for, and these folders at or below it were not listed.
    pub fn with_unlisted(mut self, folder: &str, unlisted: Vec<String>) -> Self {
        self.unlisted.retain(|known| known != folder);
        self.unlisted.extend(unlisted);
        self.unlisted.sort();
        self.unlisted.dedup();
        self
    }
}

/// Whether `path` is `folder` or lies in it. The empty folder holds everything.
pub fn is_inside(path: &str, folder: &str) -> bool {
    folder.is_empty()
        || path
            .strip_prefix(folder)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_listing_is_read_line_by_line() {
        let output = r#"[
{"Path":"a/ж.txt","Name":"ж.txt","Size":5,"ModTime":"1970-01-01T00:00:09.5Z","IsDir":false,"Hashes":{"MD5":"00ff"}},
{"Path":"sheet","Size":-1,"ModTime":"1970-01-01T00:00:01Z"},
{"Path":"broken"}
]"#;
        let lines = output.lines().map(str::to_owned);
        let listing = Listing::default().with_lines("", lines);
        let file = |path: &str, size, changed, hash: Option<&str>| Listed {
            path: path.into(),
            size,
            changed,
            hash: hash.map(str::to_owned),
        };
        assert_eq!(
            Vec::from_iter(listing.files.into_values()),
            [
                file("a/ж.txt", Some(5), 9, Some("MD5:00ff")),
                file("sheet", None, 1, None)
            ]
        );
        assert_eq!(listing.unreadable, 1);
    }

    #[test]
    fn a_folder_that_failed_can_be_listed_later() {
        let first = Listing::default().with_unlisted("", vec!["a/b".into()]);
        let line = r#"{"Path":"c.txt","Size":1,"ModTime":"1970-01-01T00:00:01Z"}"#;
        let second = first
            .with_lines("a/b", [line.to_owned()])
            .with_unlisted("a/b", vec!["a/b/d".into()]);
        assert_eq!(Vec::from_iter(second.files.keys()), ["a/b/c.txt"]);
        assert_eq!(second.unlisted, ["a/b/d"]);
    }

    #[test]
    fn messages_name_the_folders_that_were_not_listed() {
        let busy = "2026/12/29 08:13:59 ERROR : photos/2019: error listing: [429 - Too Many]\n";
        let gone = "2026/12/29 08:13:59 ERROR : old: error listing: directory not found\n";
        let whole = "2026/12/29 08:13:59 ERROR : : error listing: directory not found\n";
        for (messages, folder, failed, expected) in [
            ("", "", false, vec![]),
            (busy, "", true, vec!["photos/2019"]),
            (busy, "x", true, vec!["x/photos/2019"]),
            (gone, "", true, vec![]),
            (whole, "x", true, vec!["x"]),
            ("Failed to lsjson: no such host", "", true, vec![""]),
        ] {
            assert_eq!(unlisted(messages, folder, failed), expected, "{messages}");
        }
    }

    #[test]
    fn a_folder_holds_itself_and_what_is_below() {
        for (path, folder, expected) in [
            ("a/b", "", true),
            ("a/b", "a", true),
            ("a", "a", true),
            ("ab", "a", false),
        ] {
            assert_eq!(is_inside(path, folder), expected);
        }
    }
}

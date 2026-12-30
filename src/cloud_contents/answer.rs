//! What an answer says about its own limits.
use super::{
    catalog::{Catalog, State},
    scope::Scope,
};
use anyhow::Result;

/// Names shown before "and N more".
const NAMED: usize = 5;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Coverage {
    /// Why something that should have been searched was not. The answer is then partial.
    pub missing: Vec<String>,
    /// What is never searched, and how old the index is.
    pub notes: Vec<String>,
}

fn named(names: &[String]) -> String {
    let more = names.len().saturating_sub(NAMED);
    let shown = names[..names.len() - more].join(", ");
    match more {
        0 => shown,
        more => format!("{shown} and {more} more"),
    }
}

/// `YYYY-MM-DD HH:MM UTC`.
pub fn date(unix: i64) -> String {
    let (days, seconds) = (unix.div_euclid(86_400), unix.rem_euclid(86_400));
    // Days since 0000-03-01 in the Gregorian calendar.
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day = days.rem_euclid(146_097);
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let of_year = day - (365 * year + year / 4 - year / 100);
    let month = (5 * of_year + 2) / 153;
    let of_month = of_year - (153 * month + 2) / 5 + 1;
    let (month, next) = match month {
        0..=9 => (month + 3, 0),
        _ => (month - 9, 1),
    };
    let year = year + era * 400 + next;
    let (hour, minute) = (seconds / 3_600, seconds / 60 % 60);
    format!("{year:04}-{month:02}-{of_month:02} {hour:02}:{minute:02} UTC")
}

/// `excludes`: what an update of this disk leaves out, see `scope::excludes`.
pub fn coverage(catalog: &Catalog, scope: &Scope, excludes: &[String]) -> Result<Coverage> {
    let head = &catalog.head;
    let rows = || catalog.rows.iter().filter(|row| scope.holds(&row.path));
    let waiting: Vec<String> = rows()
        .filter(|row| row.state == State::Waiting)
        .map(|row| row.path.clone())
        .collect();
    let unlisted: Vec<String> = head
        .unlisted
        .iter()
        .filter(|folder| scope.touches(folder))
        .map(|folder| format!("/{folder}"))
        .collect();
    let mut unread: Vec<(String, String)> = Vec::new();
    let mut not_text = 0;
    for row in rows() {
        match &row.state {
            State::Unread { why } if why == NOT_TEXT => not_text += 1,
            State::Unread { why } => unread.push((row.path.clone(), why.clone())),
            _ => {}
        }
    }
    let mut missing = Vec::new();
    if !waiting.is_empty() {
        missing.push(format!(
            "{} files are not downloaded yet: {}",
            waiting.len(),
            named(&waiting)
        ));
    }
    if !unlisted.is_empty() {
        missing.push(format!(
            "the cloud did not list these folders, new files there are unknown: {}",
            named(&unlisted)
        ));
    }
    if head.unreadable > 0 {
        missing.push(format!(
            "{} lines of the listing could not be understood",
            head.unreadable
        ));
    }
    let left_out = scope.left_out(excludes)?;
    if !left_out.is_empty() {
        let left_out: Vec<String> = left_out.iter().map(|at| format!("/{at}")).collect();
        missing.push(format!(
            "these places are left out of the index: {}",
            named(&left_out)
        ));
    }
    let never: u64 = head.left.values().map(|count| *count as u64).sum();
    Ok(Coverage {
        missing,
        notes: vec![
            format!("files as of {}", date(head.listed)),
            left_unsearched(&unread, not_text, never),
        ],
    })
}

/// One short line, because every answer carries it. A few files are named, many are counted.
fn left_unsearched(unread: &[(String, String)], not_text: usize, never: u64) -> String {
    let unread_line = match unread.len() {
        0 => None,
        1..=UNREAD_NAMED => {
            let named: Vec<String> = unread
                .iter()
                .map(|(path, why)| format!("{path} ({why})"))
                .collect();
            Some(format!("could not be read: {}", named.join(", ")))
        }
        many => {
            let scans = unread.iter().filter(|(_, why)| why.contains("OCR")).count();
            Some(format!(
                "{many} files could not be read, {scans} of them need OCR"
            ))
        }
    };
    let counted = |count: u64, what: &str| (count > 0).then(|| format!("{count} {what}"));
    let parts: Vec<String> = [
        unread_line,
        counted(not_text as u64, "files without text"),
        counted(
            never,
            "archives, pictures, programs, possible keys and the like",
        ),
        Some("build and cache folders".to_owned()),
    ]
    .into_iter()
    .flatten()
    .collect();
    format!("not searched: {}", parts.join("; "))
}

/// Up to this many unread files are named with the reason.
const UNREAD_NAMED: usize = 2;

pub const NOT_TEXT: &str = "not text";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cloud_contents::catalog::{Head, Row};
    use std::collections::BTreeMap;

    #[test]
    fn dates_are_readable() {
        for (unix, expected) in [
            (0, "1970-01-01 00:00 UTC"),
            (951_782_401, "2000-02-29 00:00 UTC"),
            (1_798_482_605, "2026-12-28 18:30 UTC"),
        ] {
            assert_eq!(date(unix), expected);
        }
    }

    #[test]
    fn an_answer_names_what_was_not_searched() {
        let row = |path: &str, state| Row {
            path: path.into(),
            size: 1,
            changed: 1,
            hash: None,
            state,
        };
        let unread = |why: &str| State::Unread { why: why.into() };
        let catalog = Catalog {
            head: Head {
                unlisted: vec!["busy".into()],
                left: BTreeMap::from([("archives".into(), 2)]),
                ..Head::default()
            },
            packs: vec![],
            rows: vec![
                row("a/broken.docx", unread("bad zip")),
                row("a/data", unread(NOT_TEXT)),
                row("b/late.txt", State::Waiting),
            ],
        };
        let about = |root: &str| {
            let scope = Scope::new("box:", &[root.to_owned()], &[])
                .unwrap()
                .unwrap();
            coverage(&catalog, &scope, &["skipped/**".to_owned()]).unwrap()
        };
        let a = about("box:/a");
        assert!(a.missing.is_empty(), "{a:?}");
        let notes = a.notes.join("\n");
        for part in [
            "1970",
            "a/broken.docx (bad zip)",
            "1 files without text",
            "2 archives",
            "cache folders",
        ] {
            assert!(notes.contains(part), "{part} in {notes}");
        }
        let skipped = about("box:/skipped/deep").missing.join("\n");
        assert!(skipped.contains("/skipped/deep"), "{skipped}");
        let all = about("box:").missing.join("\n");
        assert!(all.contains("b/late.txt") && all.contains("/busy"), "{all}");
    }

    #[test]
    fn many_unread_files_make_one_short_line() {
        let unread: Vec<(String, String)> = (0..676)
            .map(|n| {
                (
                    format!("a/rather/long/path/to/scan-{n}.pdf"),
                    "all 10 pages need OCR".to_owned(),
                )
            })
            .collect();
        let line = left_unsearched(&unread, 9_567, 16_122);
        assert!(line.contains("676 files could not be read, 676 of them need OCR"));
        assert!(!line.contains("scan-") && line.len() < 250, "{line}");
    }

    #[test]
    fn a_file_named_after_ocr_does_not_need_it() {
        let unread =
            [("OCR/notes.docx", "bad zip"); 3].map(|(path, why)| (path.to_owned(), why.to_owned()));
        let line = left_unsearched(&unread, 0, 0);
        assert!(
            line.contains("3 files could not be read, 0 of them need OCR"),
            "{line}"
        );
    }

    #[test]
    fn long_lists_are_cut() {
        let names: Vec<String> = (1..=7).map(|n| n.to_string()).collect();
        assert_eq!(named(&names), "1, 2, 3, 4, 5 and 2 more");
        assert_eq!(named(&names[..2]), "1, 2");
    }
}

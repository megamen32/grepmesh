//! Ordinary search also covers files that hold credentials (`.env`, `*.key`, ...).
//!
//! Those files stay out of the index. A live hit there is reported only when the typed text
//! is a whole value, and only the place is shown. So "where is this password written?" works,
//! while guessing a secret letter by letter, or with a regex, does not.

use crate::{
    backend::{MatchLine, SearchHit, SearchMode},
    config::SECRET_EXCLUDE_GLOBS,
    redact::MASK,
};
use globset::{Glob, GlobSet, GlobSetBuilder};
use regex::Regex;
use std::sync::LazyLock;

/// Shorter text is too easy to guess and matches everywhere.
const SHORTEST_VALUE: usize = 4;

static SECRET_FILES: LazyLock<GlobSet> = LazyLock::new(|| {
    SECRET_EXCLUDE_GLOBS
        .iter()
        // A subtree glob matches the children only, a name glob the entry only.
        .flat_map(|glob| [glob.to_string(), format!("{glob}/**")])
        .fold(GlobSetBuilder::new(), |mut set, glob| {
            set.add(Glob::new(&glob).expect("valid built-in glob"));
            set
        })
        .build()
        .expect("valid built-in globs")
});

/// `NAME=value`, `name: value` or `"name": value` at the start of a line. Text that only
/// ends in `=` is base64 padding, not a name.
static NAMED_VALUE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"^\s*(?:export\s+|-\s+)?["']?([A-Za-z_][A-Za-z0-9_.-]{0,79})["']?\s*([=:])\s*[^\s=]"#,
    )
    .expect("valid named value regex")
});

pub(crate) fn is_secret_file(path: &str) -> bool {
    SECRET_FILES.is_match(path.trim_start_matches('/'))
}

/// Globs for the live scan: the built-in credential globs guard the index only.
/// `limits.search_live_exclude_globs` still removes any file from the live scan.
pub(crate) fn live_exclude_globs(index_globs: &[String]) -> Vec<String> {
    index_globs
        .iter()
        .filter(|glob| !SECRET_EXCLUDE_GLOBS.contains(&glob.as_str()))
        .cloned()
        .collect()
}

/// Whether `value` stands in `line` on its own, not as a part of a longer word.
pub(crate) fn holds_whole_value(line: &str, value: &str, ignore_case: bool) -> bool {
    if value.trim().chars().count() < SHORTEST_VALUE {
        return false;
    }
    let (line, value) = if ignore_case {
        (line.to_ascii_lowercase(), value.to_ascii_lowercase())
    } else {
        (line.to_owned(), value.to_owned())
    };
    let word = |c: Option<char>| c.is_some_and(|c| c.is_alphanumeric() || c == '_');
    line.char_indices().any(|(at, _)| {
        line[at..].starts_with(&value)
            && !word(line[..at].chars().next_back())
            && !word(line[at + value.len()..].chars().next())
    })
}

/// Keep the setting's name, hide the rest of the line.
pub(crate) fn mask_line(line: &str) -> String {
    match NAMED_VALUE.captures(line) {
        Some(parts) => format!("{}{}{MASK}", &parts[1], &parts[2]),
        None => MASK.to_owned(),
    }
}

/// One pattern per typed line. An empty line would match every line of every file.
pub(crate) fn pattern_lines(query: &str) -> String {
    let lines: Vec<_> = query.lines().filter(|line| !line.is_empty()).collect();
    lines.join("\n")
}

/// Decide what a live hit may show: ordinary files pass through unchanged.
pub(crate) fn visible_hit(hit: SearchHit, query: &str, mode: &SearchMode) -> Option<SearchHit> {
    if !is_secret_file(&hit.path) {
        return Some(hit);
    }
    let ignore_case = match mode {
        SearchMode::Regex => return None,
        SearchMode::CaseInsensitiveLiteral => true,
        SearchMode::Ranked | SearchMode::Literal => false,
    };
    only_place(hit, query, ignore_case)
}

/// Turn a line into a place if it holds the whole typed value.
pub(crate) fn only_place(hit: SearchHit, query: &str, ignore_case: bool) -> Option<SearchHit> {
    let holds = |value| holds_whole_value(&hit.text, value, ignore_case);
    query.lines().any(holds).then(|| {
        let text = mask_line(&hit.text);
        SearchHit {
            context: vec![MatchLine {
                line_number: hit.line_number,
                text: text.clone(),
            }],
            text,
            column: 1,
            ..hit
        }
    })
}

/// What search history keeps instead of the typed text, which may be a password.
pub(crate) fn query_shape(query: &str) -> String {
    format!(
        "{} words, {} characters",
        query.split_whitespace().count(),
        query.chars().count()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALUE: &str = "Xy7$fake/pass+9";

    fn hit(path: &str, text: &str) -> SearchHit {
        SearchHit {
            path: path.into(),
            line_number: 3,
            text: text.into(),
            context: vec![
                MatchLine {
                    line_number: 2,
                    text: "OTHER=neighbour-secret".into(),
                },
                MatchLine {
                    line_number: 3,
                    text: text.into(),
                },
            ],
            ..Default::default()
        }
    }

    #[test]
    fn credential_files_are_recognised_by_path() {
        for path in [
            "/etc/app/service.env",
            "/etc/app/service.env.bak-1",
            "/home/me/.ssh/id_ed25519",
            "/srv/my-secrets/readme.md",
            "/x/server.key",
        ] {
            assert!(is_secret_file(path), "{path}");
        }
        for path in [
            "/etc/default/app",
            "/etc/app/config.json",
            "/x/environment.md",
        ] {
            assert!(!is_secret_file(path), "{path}");
        }
    }

    #[test]
    fn live_scan_drops_only_the_builtin_credential_globs() {
        let globs = ["**/.env", "**/node_modules/**", "**/mine.env"].map(String::from);
        assert_eq!(
            live_exclude_globs(&globs),
            ["**/node_modules/**", "**/mine.env"]
        );
    }

    #[test]
    fn a_value_is_found_whole_but_not_piece_by_piece() {
        let line = format!("PASSWORD={VALUE}");
        assert!(holds_whole_value(&line, VALUE, false));
        assert!(holds_whole_value(&line, "password", true));
        assert!(!holds_whole_value(&line, "password", false));
        for part in ["PASSWORD=X", "PASSWORD=Xy", "Xy7$fak", "pas", ""] {
            assert!(!holds_whole_value(&line, part, false), "{part}");
        }
        assert!(holds_whole_value("ключ: пароль-мой", "пароль-мой", false));
    }

    #[test]
    fn a_masked_line_keeps_the_name_only() {
        let name = |text: &str| mask_line(text);
        assert_eq!(name(&format!("DB_PASS={VALUE}")), "DB_PASS=[REDACTED]");
        assert_eq!(name("  export A.b-c = x y"), "A.b-c=[REDACTED]");
        assert_eq!(name(r#"  "token": "abc","#), "token:[REDACTED]");
        for text in ["QWxhZGRpbg==", "machine host password abc", VALUE] {
            assert_eq!(name(text), MASK, "{text}");
        }
    }

    #[test]
    fn a_hit_in_a_credential_file_shows_the_place_not_the_value() {
        let line = format!("DB_PASS={VALUE}");
        let found = visible_hit(hit("/etc/a.env", &line), VALUE, &SearchMode::Ranked).unwrap();
        assert_eq!((found.path.as_str(), found.line_number), ("/etc/a.env", 3));
        let shown = serde_json::to_string(&found).unwrap();
        assert!(shown.contains("DB_PASS=[REDACTED]"), "{shown}");
        assert!(
            !shown.contains(VALUE) && !shown.contains("neighbour"),
            "{shown}"
        );
        for (query, mode) in [
            ("DB_PASS=X", SearchMode::Literal),
            ("Xy7.*", SearchMode::Regex),
            (VALUE, SearchMode::Regex),
        ] {
            assert!(visible_hit(hit("/etc/a.env", &line), query, &mode).is_none());
        }
    }

    #[test]
    fn a_pasted_line_break_changes_nothing() {
        for (typed, patterns) in [("a b\n", "a b"), ("a\r\n\n\nb", "a\nb"), ("\n", "")] {
            assert_eq!(pattern_lines(typed), patterns);
        }
        let pasted = format!("{VALUE}\n");
        let found = visible_hit(hit("/etc/a.env", VALUE), &pasted, &SearchMode::Ranked);
        assert_eq!(found.unwrap().text, MASK);
    }

    #[test]
    fn ordinary_files_pass_through() {
        let found = visible_hit(hit("/etc/a.conf", "x = 1"), "zzz", &SearchMode::Regex).unwrap();
        assert_eq!(found.context.len(), 2);
    }

    #[test]
    fn history_keeps_the_shape_of_a_query_not_its_text() {
        assert_eq!(query_shape(VALUE), "1 words, 15 characters");
        assert_eq!(query_shape(" два слова "), "2 words, 11 characters");
    }
}

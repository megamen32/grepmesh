//! Ordinary search also covers files that hold credentials (`.env`, `*.key`, ...).
//!
//! Those files stay out of the index. A live hit there is reported only when the typed text
//! is a whole value, and only the place is shown. So "where is this password written?" works,
//! while guessing a secret letter by letter, or with a regex, does not.

use crate::{
    backend::{MatchLine, SearchHit, SearchMode},
    config::SECRET_EXCLUDE_GLOBS,
    old_copy::is_old_copy,
    redact::MASK,
};
use globset::{Glob, GlobSet, GlobSetBuilder};
use regex::Regex;
use std::{ops::Range, sync::LazyLock};

/// Shorter text is too easy to guess and matches everywhere.
const SHORTEST_VALUE: usize = 4;
/// The most places one search may return.
pub(crate) const EVERY_PLACE: usize = 1000;
/// So many letters and digits typed in one run are not found by trying in a reasonable time.
const LONG_RUN: usize = 8;

/// What a kind of key starts with. It tells which service a key is for and nothing about the
/// key itself, so it may be typed alone. Only these exact texts: one more letter would be guessing.
const KEY_KINDS: &[&str] = &[
    "gptk_",
    "sk-ant-",
    "sk-proj-",
    "ghp_",
    "gho_",
    "ghu_",
    "ghs_",
    "ghr_",
    "github_pat_",
    "glpat-",
    "xoxb-",
    "xoxp-",
    "AKIA",
    "AIza",
    "ya29.",
];

static SECRET_FILES: LazyLock<GlobSet> = LazyLock::new(|| {
    // A subtree glob matches the children only, a name glob the entry only.
    built_in_set(|glob| [glob.to_string(), format!("{glob}/**")])
});

/// `credentials.json.bak`: the name of a credential file with something after it.
static SECRET_FILE_COPIES: LazyLock<GlobSet> =
    LazyLock::new(|| built_in_set(|glob| [format!("{glob}{{.,-,_,~}}*")]));

fn built_in_set<const N: usize>(patterns: impl Fn(&str) -> [String; N]) -> GlobSet {
    SECRET_EXCLUDE_GLOBS
        .iter()
        .flat_map(|glob| patterns(glob))
        .fold(GlobSetBuilder::new(), |mut set, glob| {
            set.add(Glob::new(&glob).expect("valid built-in glob"));
            set
        })
        .build()
        .expect("valid built-in globs")
}

/// `NAME=value`, `name: value` or `"name": value` at the start of a line. Text that only
/// ends in `=` is base64 padding, not a name.
static NAMED_VALUE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"^\s*(?:export\s+|-\s+)?["']?([A-Za-z_][A-Za-z0-9_.-]{0,79})["']?\s*([=:])\s*[^\s=]"#,
    )
    .expect("valid named value regex")
});

pub(crate) fn is_secret_file(path: &str) -> bool {
    let relative = path.trim_start_matches('/');
    SECRET_FILES.is_match(relative) || (is_old_copy(path) && SECRET_FILE_COPIES.is_match(relative))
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

/// Credential globs the owner wrote into the settings: these files stay unsearched.
pub(crate) fn own_credential_globs(settings: &[String]) -> Vec<String> {
    settings
        .iter()
        .filter(|glob| SECRET_EXCLUDE_GLOBS.contains(&glob.as_str()))
        .cloned()
        .collect()
}

/// Where `value` stands in `line` on its own, not as a part of a longer value.
///
/// A delimiter such as `=`, `:` or a quote ends a value. Punctuation that passwords contain
/// ends one only beside a long run of typed letters and digits, so that short parts of a password
/// (`fake` in `Xy7$fake/pass`) cannot be tried one after another.
fn whole_value(line: &str, value: &str, ignore_case: bool) -> Option<Range<usize>> {
    if value.trim().chars().count() < SHORTEST_VALUE {
        return None;
    }
    let (line, value) = if ignore_case {
        (line.to_ascii_lowercase(), value.to_ascii_lowercase())
    } else {
        (line.to_owned(), value.to_owned())
    };
    let delimiter = |c: char| c.is_whitespace() || "\"'`=:,;@<>()[]{}|&\\".contains(c);
    let word = |c: char| c.is_alphanumeric() || c == '_';
    let long = |run: usize| run >= LONG_RUN;
    let long_start = long(value.chars().take_while(|c| word(*c)).count());
    let long_end = long(value.chars().rev().take_while(|c| word(*c)).count());
    let ends = |next: Option<char>, long_run: bool| {
        next.is_none_or(|c| delimiter(c) || (long_run && !word(c)))
    };
    line.match_indices(&value)
        .map(|(at, _)| at..at + value.len())
        .find(|found| {
            let before = &line[..found.start];
            // `${NAME:-value}` in a shell script.
            (before.ends_with(":-") || ends(before.chars().next_back(), long_start))
                && ends(line[found.end..].chars().next(), long_end)
        })
}

/// Where a key of the typed kind starts in `line`.
fn key_of_kind(line: &str, kind: &str, ignore_case: bool) -> Option<Range<usize>> {
    // ASCII letters keep their place when the case is dropped.
    let plain = |text: &str| match ignore_case {
        true => text.to_ascii_lowercase(),
        false => text.to_owned(),
    };
    let (line, kind) = (plain(line), plain(kind.trim()));
    KEY_KINDS
        .iter()
        .any(|known| plain(known) == kind)
        .then_some(())?;
    line.match_indices(&kind)
        .map(|(at, _)| at..at + kind.len())
        .find(|found| !line[..found.start].ends_with(|c: char| c.is_alphanumeric() || c == '_'))
}

/// Keep the setting's name, hide the rest of the line. A "name" that is a part of the found
/// value is no name.
fn mask_line(line: &str, found: &Range<usize>) -> String {
    NAMED_VALUE
        .captures(line)
        .filter(|parts| {
            let name = parts.get(1).expect("name group");
            found.start >= name.end() || found.end <= name.end()
        })
        .map_or_else(
            || MASK.to_owned(),
            |parts| format!("{}{}{MASK}", &parts[1], &parts[2]),
        )
}

/// Whether a line was already reduced to a place.
#[cfg(unix)]
pub(crate) fn is_place(text: &str) -> bool {
    mask_line(text, &(text.len()..text.len())) == text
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

/// Turn a line into a place if it holds the whole typed value or a key of the typed kind.
pub(crate) fn only_place(hit: SearchHit, query: &str, ignore_case: bool) -> Option<SearchHit> {
    let found = query.lines().find_map(|value| {
        whole_value(&hit.text, value, ignore_case)
            .or_else(|| key_of_kind(&hit.text, value, ignore_case))
    })?;
    let text = mask_line(&hit.text, &found);
    Some(SearchHit {
        context: vec![MatchLine {
            line_number: hit.line_number,
            text: text.clone(),
        }],
        text,
        column: 1,
        ..hit
    })
}

/// How many places to return. Someone who types a key or a password wants every place, not the
/// first few; for ordinary text the settings decide.
pub(crate) fn asked_results(query: &str, asked: Option<usize>) -> Option<usize> {
    asked.or(looks_like_a_secret(query).then_some(EVERY_PLACE))
}

/// A typed key or password, as far as its shape tells.
pub(crate) fn looks_like_a_secret(query: &str) -> bool {
    let value = query.trim();
    let one_word = !value.contains(char::is_whitespace);
    let mixed = value.contains(|c: char| c.is_ascii_digit()) && value.contains(char::is_alphabetic);
    KEY_KINDS.contains(&value) || (one_word && mixed && value.chars().count() >= LONG_RUN)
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
    fn a_typed_key_or_password_asks_for_every_place() {
        for value in ["gptk_", "Xy7$fake/pass", "a1b2c3d4e5f6", " gho_\n"] {
            assert_eq!(asked_results(value, None), Some(EVERY_PLACE), "{value}");
            assert_eq!(asked_results(value, Some(5)), Some(5), "{value}");
        }
        for text in [
            "needle",
            "retry 3 times in 20s",
            "x86_64",
            "search_live_threads",
        ] {
            assert_eq!(asked_results(text, None), None, "{text}");
        }
    }

    #[test]
    fn a_saved_copy_of_a_credential_file_is_guarded_too() {
        for path in [
            "/home/me/.config/app/credentials.json.bak",
            "/home/me/.codex/auth.json.before-login",
            "/home/me/.kube/config.bak-20261225",
            "/srv/tls/site.key.old",
            "/home/me/.npmrc~",
        ] {
            assert!(is_secret_file(path), "{path}");
        }
        for path in ["/srv/src/api.key.ts", "/home/me/app/config.json.bak"] {
            assert!(!is_secret_file(path), "{path}");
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
        assert_eq!(own_credential_globs(&globs), ["**/.env"]);
    }

    #[test]
    fn a_value_is_found_whole_but_not_piece_by_piece() {
        let found = |line: &str, value: &str| whole_value(line, value, false).is_some();
        let line = format!("PASSWORD={VALUE}");
        for whole in [
            line.clone(),
            format!("url: 'postgres://me:{VALUE}@host/db'"),
            format!("x=\"${{PASSWORD:-{VALUE}}}\""),
            format!(r#"{{"a":"{VALUE}\n"}}"#),
            VALUE.to_owned(),
        ] {
            assert!(found(&whole, VALUE), "{whole}");
        }
        assert!(whole_value(&line, "password", true).is_some());
        assert!(!found(&line, "password"));
        for part in [
            "PASSWORD=X",
            "PASSWORD=Xy7",
            "Xy7$fak",
            "Xy7$fake",
            "fake",
            "pass",
            "pas",
            "",
        ] {
            assert!(!found(&line, part), "{part}");
        }
        assert!(found("ключ: пароль-мой", "пароль-мой"));
        // The last part of a webhook address is long enough to be typed alone.
        let hook = "HOOK=https://hooks.example/services/T000/abcdefghijkl";
        assert!(found(hook, "abcdefghijkl"));
        assert!(!found(hook, "T000"));
        // A product name is found inside a path.
        assert!(found("BIN=/opt/gptadmin-node/run", "gptadmin"));
    }

    #[test]
    fn a_masked_line_keeps_the_name_only() {
        let name =
            |text: &str, value: &str| mask_line(text, &whole_value(text, value, false).unwrap());
        assert_eq!(
            name(&format!("DB_PASS={VALUE}"), VALUE),
            "DB_PASS=[REDACTED]"
        );
        assert_eq!(name("  export A.b-c = long y", "long"), "A.b-c=[REDACTED]");
        assert_eq!(name(r#"  "token": "abcd","#, "abcd"), "token:[REDACTED]");
        assert_eq!(name("OLD_TOKEN=abcd", "OLD_TOKEN"), "OLD_TOKEN=[REDACTED]");
        for text in ["QWxhZGRpbg==", "machine host password abc", VALUE] {
            assert_eq!(name(text, text), MASK, "{text}");
        }
        // The first part of a bare password only looks like a name.
        assert_eq!(name("alpha:bravo-charlie", "alpha:bravo-charlie"), MASK);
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
    fn a_kind_of_key_is_found_by_its_beginning_but_not_letter_by_letter() {
        let line = "HUB_TOKEN=gptk_Ab3dE6gH9jK2mN5p";
        let shown = |query: &str| {
            visible_hit(hit("/etc/a.env", line), query, &SearchMode::Ranked).map(|hit| hit.text)
        };
        assert_eq!(shown("gptk_").as_deref(), Some("HUB_TOKEN=[REDACTED]"));
        for guess in ["gptk", "gptk_A", "gptk_Ab3", "ptk_"] {
            assert_eq!(shown(guess), None, "{guess}");
        }
        let any_case = |query: &str| {
            let mode = SearchMode::CaseInsensitiveLiteral;
            visible_hit(hit("/etc/a.env", line), query, &mode).is_some()
        };
        assert!(any_case("GPTK_") && !any_case("GPTK_A") && shown("GPTK_").is_none());
        assert!(key_of_kind("task_ghp_x", "ghp_", false).is_none());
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

//! Which files a person or an agent most likely looks for: those of a project named like the
//! query, then documents and code, then the rest, and last what programs write for themselves.

use regex::Regex;
use std::{path::Path, sync::LazyLock, time::Duration};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Standing {
    /// In a folder that the query names.
    Project,
    /// Documents and code.
    Document,
    #[default]
    Other,
    /// Settings, state, logs, copies: what programs keep for themselves.
    Service,
}

/// A shorter word is in too many names to name a project.
const SHORTEST_PROJECT_NAME: usize = 4;
/// How long an index search looks for better files before it takes what programs wrote.
const PREFER_FOR: Duration = Duration::from_secs(3);

const DOCUMENTS: &[&str] = &[
    "md", "rst", "txt", "adoc", "org", "html", "pdf", "docx", "odt", "rs", "py", "ts", "tsx", "js",
    "jsx", "mjs", "go", "java", "kt", "swift", "c", "h", "cc", "cpp", "hpp", "cs", "rb", "php",
    "sh", "sql", "vue", "svelte", "css", "ipynb",
];
const SERVICE_FILES: &[&str] = &["jsonl", "log", "lock", "db", "sqlite", "sqlite3", "pid"];

static STATE_FILE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(token|session|state|cache|history|receipt)[^/]*\.(json|ya?ml|toml|txt)$")
        .expect("valid state file regex")
});

/// The project name in a query of one word. A password is no project.
pub(crate) fn project_name(query: &str) -> Option<String> {
    let name = query.trim();
    (!crate::secret_search::looks_like_a_secret(name)
        && name.chars().count() >= SHORTEST_PROJECT_NAME
        && name.chars().any(char::is_alphabetic)
        && name
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '-' | '_' | '.')))
    .then(|| name.to_lowercase())
}

/// `project` in small letters, see `project_name`.
pub(crate) fn standing(path: &str, project: Option<&str>) -> Standing {
    let mut parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    let hidden = |part: &&str| part.starts_with('.') && part.len() > 1 && *part != ".github";
    if parts.iter().any(hidden) || STATE_FILE.is_match(path) || crate::old_copy::is_old_copy(path) {
        return Standing::Service;
    }
    let extension = Path::new(path)
        .extension()
        .and_then(|extension| extension.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    if SERVICE_FILES.contains(&extension.as_str()) {
        return Standing::Service;
    }
    parts.pop();
    if project.is_some_and(|name| parts.iter().any(|part| part.to_lowercase().contains(name))) {
        return Standing::Project;
    }
    if DOCUMENTS.contains(&extension.as_str()) {
        Standing::Document
    } else {
        Standing::Other
    }
}

/// Whether an index search has looked long enough for something better.
pub(crate) fn is_patience_over(searched: Duration) -> bool {
    searched >= PREFER_FOR
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_of_the_named_project_stand_first_and_program_state_last() {
        for (path, expected) in [
            ("/home/me/projects/ExManager/README.md", Standing::Project),
            (
                "/home/me/projects/exmanager-bench/data.bin",
                Standing::Project,
            ),
            ("/home/me/notes/exmanager.md", Standing::Document),
            ("/home/me/app/.github/build.sh", Standing::Document),
            ("/etc/letsencrypt/renewal/exmanager.conf", Standing::Other),
            ("/home/me/.codex/session_index.jsonl", Standing::Service),
            ("/home/me/projects/exmanager/.env", Standing::Service),
            ("/home/me/projects/exmanager/run.log", Standing::Service),
            ("/home/me/app/token_state.json", Standing::Service),
            ("/home/me/exmanager.bak-20261019/a.md", Standing::Service),
        ] {
            assert_eq!(standing(path, Some("exmanager")), expected, "{path}");
        }
        assert_eq!(standing("/a/exmanager/x.md", None), Standing::Document);
    }

    #[test]
    fn only_one_plain_word_names_a_project() {
        assert_eq!(project_name(" ExManager "), Some("exmanager".into()));
        assert_eq!(project_name("agent-herder"), Some("agent-herder".into()));
        for query in [
            "Xy7fakepass9Q1w2e3r4t5y6u7",
            "api",
            "two words",
            "a/path",
            "1234567",
            "fn(x)",
            "",
        ] {
            assert_eq!(project_name(query), None, "{query}");
        }
    }
}

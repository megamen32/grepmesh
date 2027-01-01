//! Which documents a ranked search reads, best first.
//!
//! A document with every word of the query is worth more than one with a common word of it, so
//! those are asked for first. No question sorts or merges its rows: the first document arrives
//! at once, and what was found before the deadline stays found.

use super::{exact_glob_basenames, fts_literal_query, INDEXED_BODY_QUESTION};
use rusqlite::{types::Value, Connection};

// Repeated basenames such as README.md can be dense. A bounded prefilter
// makes the rowid-constrained FTS lookup worthwhile only for small sets.
const EXACT_CANDIDATE_LIMIT: usize = 128;
/// Each word left out adds an alternative with all the others.
const MOST_WORDS_TO_LEAVE_ONE_OUT: usize = 8;

/// One round of questions, in the order they are asked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Round {
    /// The text has every word.
    AllWords,
    /// The path has every word.
    PathNames,
    /// The text has every word but one.
    AllButOne,
    /// The text has at least one word.
    AnyWord,
}

pub(super) const ROUNDS: [Round; 4] = [
    Round::AllWords,
    Round::PathNames,
    Round::AllButOne,
    Round::AnyWord,
];

impl Round {
    /// Weaker documents are read only while the better ones do not fill the answer.
    pub(super) fn is_needed(self, words: usize, found: usize, limit: usize) -> bool {
        match self {
            Round::AllWords => true,
            Round::PathNames => found < limit,
            Round::AllButOne => leaves_one_out(words) && found < limit,
            Round::AnyWord if words < 2 => false,
            Round::AnyWord if leaves_one_out(words) => found == 0,
            Round::AnyWord => found < limit,
        }
    }
}

fn leaves_one_out(words: usize) -> bool {
    // With two words "all but one" and "any" are the same question.
    (3..=MOST_WORDS_TO_LEAVE_ONE_OUT).contains(&words)
}

/// The words a document is looked up by. A structured name such as `a_b.rs` is also a term as a
/// whole, for the score; its parts already find it, so it counts only when it has no parts.
pub(super) fn words(terms: &[String]) -> Vec<&str> {
    let parts: Vec<&str> = terms
        .iter()
        .map(String::as_str)
        .filter(|term| !term.starts_with("literal:"))
        .collect();
    if !parts.is_empty() {
        return parts;
    }
    terms
        .iter()
        .map(|term| term.strip_prefix("literal:").unwrap_or(term))
        .collect()
}

fn all_of(words: &[&str]) -> String {
    // A longer exact trigram phrase already implies its literal substrings.
    // Avoid opening those additional postings streams (e.g. "write" for
    // "paced_write") without changing which rows the conjunction can match.
    words
        .iter()
        .filter(|word| {
            !words
                .iter()
                .any(|other| other.len() > word.len() && other.contains(**word))
        })
        .map(|word| fts_literal_query(word))
        .collect::<Vec<_>>()
        .join(" AND ")
}

fn body_question(round: Round, words: &[&str]) -> String {
    match round {
        Round::AllWords | Round::PathNames => all_of(words),
        Round::AllButOne => (0..words.len())
            .map(|left_out| {
                let kept: Vec<&str> = words
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| *index != left_out)
                    .map(|(_, word)| *word)
                    .collect();
                format!("({})", all_of(&kept))
            })
            .collect::<Vec<_>>()
            .join(" OR "),
        Round::AnyWord => words
            .iter()
            .map(|word| fts_literal_query(word))
            .collect::<Vec<_>>()
            .join(" OR "),
    }
}

/// The borders of one root in the path index: itself, and everything from `prefix` to `upper`.
pub(super) struct Scope {
    stem: String,
    prefix: String,
    upper: String,
}

impl Scope {
    pub(super) fn new(root: &str) -> Self {
        let separator = std::path::MAIN_SEPARATOR;
        let trimmed = root.trim_end_matches(separator);
        Self {
            stem: root.to_owned(),
            prefix: format!("{trimmed}{separator}"),
            upper: format!("{trimmed}{}", char::from_u32(separator as u32 + 1).unwrap()),
        }
    }

    fn arguments(&self, question: String) -> Vec<Value> {
        vec![
            question.into(),
            self.stem.clone().into(),
            self.prefix.clone().into(),
            self.upper.clone().into(),
        ]
    }
}

const IN_SCOPE: &str = "(path=?2 OR (path>=?3 AND path<?4))";

fn like(word: &str) -> Value {
    format!(
        "%{}%",
        word.replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_")
    )
    .into()
}

fn path_clauses(words: &[&str], joined_by: &str) -> String {
    (0..words.len())
        .map(|i| format!("lower(path) LIKE ?{} ESCAPE '\\'", i + 5))
        .collect::<Vec<_>>()
        .join(joined_by)
}

/// The rows of one round: `fts_rowid, path`.
pub(super) fn question(round: Round, words: &[&str], scope: &Scope) -> (String, Vec<Value>) {
    let mut arguments = scope.arguments(body_question(round, words));
    if round == Round::PathNames {
        arguments.extend(words.iter().map(|word| like(word)));
        // SQLite wants every numbered parameter used, so ?1 stands in a test that is always true.
        return (
            format!(
                "SELECT
                   (SELECT d.fts_rowid FROM grepmesh_document_rows AS d WHERE d.path=n.path),n.path
                 FROM grepmesh_document_rows AS n
                 WHERE ?1 IS NOT NULL AND {IN_SCOPE} AND {clause}
                 UNION ALL SELECT
                   (SELECT b.fts_rowid FROM grepmesh_path_bodies AS p
                    JOIN grepmesh_body_refs AS b ON b.content_hash=p.content_hash WHERE p.path=n.path),n.path
                 FROM grepmesh_path_bodies AS n
                 WHERE {IN_SCOPE} AND {clause}",
                clause = path_clauses(words, " AND "),
            ),
            arguments,
        );
    }
    (INDEXED_BODY_QUESTION.to_owned(), arguments)
}

/// A few files asked for by their exact name are looked up by that name, in one question.
pub(super) fn named_files(
    connection: &Connection,
    words: &[&str],
    scope: &Scope,
    positive_globs: &[String],
) -> Result<Option<(String, Vec<Value>)>, String> {
    let Some(names) = exact_glob_basenames(positive_globs) else {
        return Ok(None);
    };
    let mut arguments = scope.arguments(body_question(Round::AnyWord, words));
    arguments.extend(words.iter().map(|word| like(word)));
    let mut suffixes = Vec::new();
    for name in names {
        arguments.push(format!("{}{name}", std::path::MAIN_SEPARATOR).into());
        let parameter = arguments.len();
        suffixes.push(format!("substr(path,-length(?{parameter}))=?{parameter}"));
    }
    let candidates = format!(
        "SELECT DISTINCT fts_rowid,path FROM grepmesh_document_paths WHERE {IN_SCOPE} AND ({})",
        suffixes.join(" OR ")
    );
    // Both reads use the same pinned ReadSnapshot. Bound the preflight
    // rather than the actual results, so dense names never omit matches.
    let count: usize = connection
        .query_row(
            &format!(
                "SELECT count(*) FROM ({candidates} LIMIT {})",
                EXACT_CANDIDATE_LIMIT + 1
            ),
            rusqlite::params_from_iter(arguments.iter()),
            |row| row.get(0),
        )
        .map_err(|e| e.to_string())?;
    if count > EXACT_CANDIDATE_LIMIT {
        return Ok(None);
    }
    // Exact basenames are only a conservative prefilter. Keep the same
    // body/filename term predicate before spending the candidate budget.
    let any_name = path_clauses(words, " OR ");
    Ok(Some((
        format!(
            "WITH candidates AS MATERIALIZED ({candidates}) \
             SELECT fts_rowid,path FROM candidates WHERE ({any_name}) OR EXISTS(\
             SELECT 1 FROM grepmesh_documents WHERE rowid=candidates.fts_rowid AND body MATCH ?1)"
        ),
        arguments,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weaker_documents_are_read_only_while_they_are_needed() {
        use Round::*;
        for (round, words, found, needed) in [
            (AllWords, 1, 0, true),
            (PathNames, 1, 9, true),
            (PathNames, 1, 10, false),
            (AnyWord, 1, 0, false),
            (AllButOne, 2, 0, false),
            (AnyWord, 2, 9, true),
            (AnyWord, 2, 10, false),
            (AllButOne, 3, 9, true),
            (AllButOne, 3, 10, false),
            (AnyWord, 3, 0, true),
            (AnyWord, 3, 1, false),
            (AllButOne, 9, 0, false),
            (AnyWord, 9, 9, true),
        ] {
            assert_eq!(
                round.is_needed(words, found, 10),
                needed,
                "{round:?} for {words} words after {found} found"
            );
        }
    }

    #[test]
    fn every_round_asks_for_fewer_words() {
        let words = ["alpha", "be\"ta", "gamma"];
        for (round, asked) in [
            (Round::AllWords, r#""alpha" AND "be""ta" AND "gamma""#),
            (
                Round::AllButOne,
                r#"("be""ta" AND "gamma") OR ("alpha" AND "gamma") OR ("alpha" AND "be""ta")"#,
            ),
            (Round::AnyWord, r#""alpha" OR "be""ta" OR "gamma""#),
        ] {
            assert_eq!(body_question(round, &words), asked);
        }
    }

    #[test]
    fn conjunction_does_not_open_postings_for_implied_terms() {
        for (words, expected) in [
            (&["paced", "paced_write", "write"][..], r#""paced_write""#),
            (&["bar", "foobar", "other"][..], r#""foobar" AND "other""#),
            (&["alpha", "beta"][..], r#""alpha" AND "beta""#),
        ] {
            assert_eq!(body_question(Round::AllWords, words), expected);
        }
    }

    #[test]
    fn a_structured_name_is_looked_up_by_its_parts() {
        let own = |terms: &[&str]| terms.iter().map(|t| t.to_string()).collect::<Vec<_>>();
        assert_eq!(
            words(&own(&["index", "literal:docs/index", "docs"])),
            ["index", "docs"]
        );
        assert_eq!(words(&own(&["literal:a/bc"])), ["a/bc"]);
    }
}

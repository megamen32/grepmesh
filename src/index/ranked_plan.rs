//! Which documents a ranked search reads, best first.
//!
//! A document with every word of the query is worth more than one with a common word of it, so
//! those are asked for first. No question sorts or merges its rows: the first document arrives
//! at once, and what was found before the deadline stays found.

use super::{exact_glob_basenames, fts_literal_query, INDEXED_BODY_QUESTION};
use rusqlite::{types::Value, Connection};
use std::path::Path;

pub(super) type Sql = (String, Vec<Value>);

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

const ROUNDS: [Round; 4] = [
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

/// Path-name round: `fts_rowid, path`.
fn path_question(words: &[&str], scope: &Scope) -> Sql {
    let mut arguments = scope.arguments(body_question(Round::PathNames, words));
    arguments.extend(words.iter().map(|word| like(word)));
    // Keep the scope's numbered arguments shared with the body query.
    (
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
    )
}

// Even hundreds of delegated roots must stay below SQLite's bind limit.
const BODY_SCOPE_BATCH: usize = 128;

/// Body round: `fts_rowid, path` and, for multiple scopes, a scope ordinal.
/// Keep the MATCH cursor outside the scope loop so each batch visits the
/// global postings once. Single-root searches keep the direct scoped query.
fn body_batch(round: Round, words: &[&str], scopes: &[&Scope]) -> Sql {
    debug_assert!(!scopes.is_empty() && scopes.len() <= BODY_SCOPE_BATCH);
    let term = body_question(round, words);
    if let [scope] = scopes {
        return (INDEXED_BODY_QUESTION.to_owned(), scope.arguments(term));
    }
    let mut arguments = vec![term.into()];
    let values = scopes
        .iter()
        .enumerate()
        .map(|(ordinal, scope)| {
            let first = arguments.len() + 1;
            arguments.extend([
                Value::from(scope.stem.clone()),
                Value::from(scope.prefix.clone()),
                Value::from(scope.upper.clone()),
            ]);
            format!("({ordinal},?{first},?{},?{})", first + 1, first + 2)
        })
        .collect::<Vec<_>>()
        .join(",");
    (
        format!(
            "WITH scopes(ordinal,stem,prefix,upper) AS (VALUES {values})
             SELECT f.rowid,COALESCE(d.path,p.path),s.ordinal
             FROM grepmesh_documents AS f
             LEFT JOIN grepmesh_document_rows AS d ON d.fts_rowid=f.rowid
             LEFT JOIN grepmesh_body_refs AS b ON b.fts_rowid=f.rowid
             LEFT JOIN grepmesh_path_bodies AS p ON p.content_hash=b.content_hash
             CROSS JOIN scopes AS s
             WHERE f.body MATCH ?1
               AND (COALESCE(d.path,p.path)=s.stem
                 OR (COALESCE(d.path,p.path)>=s.prefix AND COALESCE(d.path,p.path)<s.upper))"
        ),
        arguments,
    )
}

pub(super) struct ScopedRoot<'a> {
    pub root: &'a Path,
    pub scope: Scope,
    pub named: Option<Sql>,
}

pub(super) struct Question<'a> {
    pub round: Round,
    pub roots: Vec<&'a Path>,
    pub sql: Sql,
}

/// Named fast paths are complete for their roots and must not go through
/// the broad rounds again. Only body questions can share a postings cursor.
pub(super) fn questions<'a>(words: &[&str], scopes: Vec<ScopedRoot<'a>>) -> Vec<Question<'a>> {
    let (broad, named): (Vec<_>, Vec<_>) =
        scopes.into_iter().partition(|root| root.named.is_none());
    let mut questions: Vec<_> = named
        .into_iter()
        .filter_map(|root| {
            Some(Question {
                round: Round::AllWords,
                roots: vec![root.root],
                sql: root.named?,
            })
        })
        .collect();
    for round in ROUNDS
        .into_iter()
        .filter(|round| round.is_needed(words.len(), 0, 1))
    {
        if round == Round::PathNames {
            questions.extend(broad.iter().map(|root| Question {
                round,
                roots: vec![root.root],
                sql: path_question(words, &root.scope),
            }));
        } else {
            questions.extend(broad.chunks(BODY_SCOPE_BATCH).map(|batch| Question {
                round,
                roots: batch.iter().map(|root| root.root).collect(),
                sql: body_batch(
                    round,
                    words,
                    &batch.iter().map(|root| &root.scope).collect::<Vec<_>>(),
                ),
            }));
        }
    }
    questions
}

/// A few files asked for by their exact name are looked up by that name, in one question.
pub(super) fn named_files(
    connection: &Connection,
    words: &[&str],
    scope: &Scope,
    positive_globs: &[String],
) -> Result<Option<Sql>, String> {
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
    fn only_broad_roots_join_global_body_rounds() {
        let home = Path::new("/home");
        let opt = Path::new("/opt");
        let named = Path::new("/named");
        let questions = questions(
            &["needle"],
            vec![
                ScopedRoot {
                    root: home,
                    scope: Scope::new("/home"),
                    named: None,
                },
                ScopedRoot {
                    root: named,
                    scope: Scope::new("/named"),
                    named: Some(("named".into(), vec![])),
                },
                ScopedRoot {
                    root: opt,
                    scope: Scope::new("/opt"),
                    named: None,
                },
            ],
        );
        assert_eq!(
            questions
                .iter()
                .map(|q| (q.round, q.roots.as_slice()))
                .collect::<Vec<_>>(),
            [
                (Round::AllWords, &[named][..]),
                (Round::AllWords, &[home, opt]),
                (Round::PathNames, &[home]),
                (Round::PathNames, &[opt]),
            ]
        );
        assert_eq!(questions[0].sql.0, "named");
    }

    #[test]
    fn body_batches_bind_root_ranges_and_one_match_expression() {
        let home = Scope::new("/home");
        let opt = Scope::new("/opt");
        let root_args = |stem: &str| Scope::new(stem).arguments("unused".to_owned());
        for scopes in [vec![&home], vec![&home, &opt]] {
            let (sql, args) = body_batch(Round::AllWords, &["paced_write", "write"], &scopes);
            let expected: Vec<_> = std::iter::once(Value::from(r#""paced_write""#.to_owned()))
                .chain(
                    scopes
                        .iter()
                        .flat_map(|scope| root_args(&scope.stem).into_iter().skip(1)),
                )
                .collect();
            assert_eq!(args, expected);
            assert_eq!(sql.matches("f.body MATCH ?1").count(), 1);
            assert_eq!(sql.contains("CROSS JOIN scopes"), scopes.len() > 1);
        }
    }

    #[test]
    fn ranked_body_batch_streams_one_fts_cursor_for_several_roots() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE VIRTUAL TABLE grepmesh_documents USING fts5(body, tokenize='trigram');
             CREATE TABLE grepmesh_document_rows(path TEXT PRIMARY KEY, fts_rowid INTEGER UNIQUE);
             CREATE TABLE grepmesh_body_refs(content_hash TEXT PRIMARY KEY, fts_rowid INTEGER);
             CREATE INDEX body_rowid ON grepmesh_body_refs(fts_rowid);
             CREATE TABLE grepmesh_path_bodies(path TEXT PRIMARY KEY, content_hash TEXT);
             CREATE INDEX path_hash ON grepmesh_path_bodies(content_hash);
             INSERT INTO grepmesh_documents(rowid,body) VALUES(1,'needle'),(2,'needle'),(3,'other'),(4,'needle');
             INSERT INTO grepmesh_document_rows VALUES('/docs',1),('/opt/no-match',3),('/docside/no',4);
             INSERT INTO grepmesh_body_refs VALUES('shared',2);
             INSERT INTO grepmesh_path_bodies VALUES
                ('/docs/shared','shared'),('/opt/twin','shared'),('/docside/no-alias','shared');",
        )
        .unwrap();
        let scopes = [
            Scope::new("/docs"),
            Scope::new("/opt"),
            Scope::new("/docs/shared"),
        ];
        let (sql, args) = body_batch(
            Round::AllWords,
            &["needle"],
            &scopes.iter().collect::<Vec<_>>(),
        );
        let mut plan = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let loops: Vec<String> = plan
            .query_map(rusqlite::params_from_iter(&args), |r| r.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let fts = loops
            .iter()
            .position(|line| line.contains("SCAN f VIRTUAL TABLE INDEX"))
            .expect("postings scan");
        let scope = loops
            .iter()
            .position(|line| line == "SCAN s")
            .expect("scope loop");
        assert!(fts < scope, "{loops:?}");
        let mut query = c.prepare(&sql).unwrap();
        let matches: std::collections::BTreeSet<(i64, String, usize)> = query
            .query_map(rusqlite::params_from_iter(&args), |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            matches,
            std::collections::BTreeSet::from([
                (1, "/docs".into(), 0),
                (2, "/docs/shared".into(), 0),
                (2, "/opt/twin".into(), 1),
                (2, "/docs/shared".into(), 2),
            ])
        );
    }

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

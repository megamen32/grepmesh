//! One question to one cloud: the catalog, the filters, then only the packs that may match.
use super::{
    answer::{self, Coverage},
    catalog::{Catalog, Pack, Row, State},
    grams::{self, Need},
    pack::{self, Part},
    query::{Found, Query},
    scope::Scope,
    store::{Store, FILTERS, PACKS},
    CloudContentsConfig, CloudDisk,
};
use crate::backend::{MatchLine, SearchHit, SearchMode};
use anyhow::{Context, Result};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    },
    thread,
    time::Instant,
};

/// Of a longer line only the part around the match is handed on.
const LONGEST_LINE: usize = 64 << 10;

pub struct Question {
    pub query: String,
    pub mode: SearchMode,
    pub roots: Vec<String>,
    pub path_globs: Vec<String>,
    pub limit: usize,
    pub context_lines: usize,
    pub deadline: Instant,
}

#[derive(Debug, Default)]
pub struct Answer {
    pub hits: Vec<SearchHit>,
    pub truncated: bool,
    pub coverage: Coverage,
}

/// Asks every configured disk of this cloud. One that fails does not cost the others.
pub fn search(config: &CloudContentsConfig, host: &str, question: &Question) -> Result<Answer> {
    let query = Query::new(&question.query, &question.mode)?;
    let mut all = Answer::default();
    for disk in config.disks_of(host) {
        let root = disk.root();
        let Some(scope) = Scope::new(&root, &question.roots, &question.path_globs)? else {
            continue;
        };
        match search_disk(config, disk, &scope, &query, question) {
            Ok(answer) => {
                let tell = |texts: Vec<String>| {
                    let some = !texts.is_empty();
                    some.then(|| format!("{}: {}", root.trim_end_matches(':'), texts.join("; ")))
                };
                let Coverage { missing, notes } = answer.coverage;
                all.hits.extend(answer.hits);
                all.truncated |= answer.truncated;
                all.coverage.missing.extend(tell(missing));
                all.coverage.notes.extend(tell(notes));
            }
            Err(error) => all.coverage.missing.push(format!("{root}: {error:#}")),
        }
    }
    all.truncated |= all.hits.len() > question.limit;
    all.hits.truncate(question.limit);
    Ok(all)
}

/// The catalog of a disk and what may be wrong with it.
pub(super) fn catalog(
    store: &Store,
    disk: &CloudDisk,
    deadline: Instant,
) -> Result<(Catalog, Vec<String>)> {
    let (catalog, problem) = store.newest_or_cached(Some(deadline))?;
    let catalog = catalog.context("there is no index yet; run --cloud-contents-update")?;
    anyhow::ensure!(
        catalog.head.root == disk.root(),
        "{} holds the index of {}",
        disk.index,
        catalog.head.root
    );
    Ok((catalog, problem.into_iter().collect()))
}

fn search_disk(
    config: &CloudContentsConfig,
    disk: &CloudDisk,
    scope: &Scope,
    query: &Query,
    question: &Question,
) -> Result<Answer> {
    let store = Store::new(config, &disk.index);
    let (catalog, problems) = catalog(&store, disk, question.deadline)?;
    let files = files_by_text(&catalog.rows, scope);
    let packs = packs_with(&catalog.packs, &files);
    let packs = match filters_pay(&packs, &catalog.packs) && query.need != Need::Anything {
        true => filtered(
            &store,
            config.parallel,
            packs,
            &query.need,
            question.deadline,
        ),
        false => packs,
    };
    let enough = AtomicUsize::new(0);
    let results = in_parallel(&packs, config.parallel, |pack| {
        if enough.load(Ordering::Relaxed) > question.limit {
            return Read::Skipped;
        }
        if Instant::now() >= question.deadline {
            return Read::Failed("no time left".to_owned());
        }
        let bytes = store.read(PACKS, &format!("{}.zst", pack.id), Some(question.deadline));
        match bytes.and_then(|bytes| pack::decode(&bytes)) {
            Ok(parts) => {
                let hits = hits(&parts, pack, &files, query, question, disk);
                enough.fetch_add(hits.len(), Ordering::Relaxed);
                Read::Hits(hits)
            }
            Err(error) => Read::Failed(format!("{error:#}")),
        }
    });
    let mut answer = settle(results, question.limit);
    let mut coverage = answer::coverage(&catalog, scope, &disk.excludes())?;
    coverage.missing.extend(problems);
    coverage.missing.append(&mut answer.coverage.missing);
    Ok(Answer { coverage, ..answer })
}

#[derive(Debug)]
enum Read {
    Hits(Vec<SearchHit>),
    /// There were enough hits already.
    Skipped,
    Failed(String),
}

/// Puts the results of all packs together, in the order of paths and lines.
fn settle(results: Vec<Read>, limit: usize) -> Answer {
    let total = results.len();
    let mut answer = Answer::default();
    let mut failed = Vec::new();
    for result in results {
        match result {
            Read::Hits(hits) => answer.hits.extend(hits),
            Read::Skipped => answer.truncated = true,
            Read::Failed(why) => failed.push(why),
        }
    }
    answer
        .hits
        .sort_by(|a, b| (&a.path, a.line_number).cmp(&(&b.path, b.line_number)));
    // A text that was stored twice is still one place.
    answer
        .hits
        .dedup_by(|a, b| (&a.path, a.line_number, a.column) == (&b.path, b.line_number, b.column));
    answer.truncated |= answer.hits.len() > limit;
    answer.hits.truncate(limit);
    if let Some(why) = failed.first() {
        let count = failed.len();
        let text = format!("{count} of {total} index parts were not searched: {why}");
        answer.coverage.missing.push(text);
    }
    answer
}

type Files<'a> = HashMap<&'a str, Vec<&'a Row>>;

fn files_by_text<'a>(rows: &'a [Row], scope: &Scope) -> Files<'a> {
    let mut files = Files::new();
    for row in rows.iter().filter(|row| scope.holds(&row.path)) {
        if let State::Text(id) = &row.state {
            files.entry(id).or_default().push(row);
        }
    }
    files
}

fn packs_with<'a>(packs: &'a [Pack], files: &Files) -> Vec<&'a Pack> {
    let wanted = |pack: &&Pack| pack.docs.iter().any(|doc| files.contains_key(&**doc));
    packs.iter().filter(wanted).collect()
}

/// Reading a few packs is cheaper than reading the filters of the whole disk first.
fn filters_pay(wanted: &[&Pack], all: &[Pack]) -> bool {
    let files: HashSet<&str> = wanted.iter().map(|pack| &*pack.filter.0).collect();
    let filters: usize = all
        .iter()
        .filter(|pack| files.contains(&*pack.filter.0))
        .map(|pack| pack.filter.2)
        .sum();
    wanted.iter().map(|pack| pack.stored).sum::<u64>() > filters as u64
}

/// A filter that cannot be read lets its packs through: that only takes longer.
fn filtered<'a>(
    store: &Store,
    parallel: usize,
    packs: Vec<&'a Pack>,
    need: &Need,
    deadline: Instant,
) -> Vec<&'a Pack> {
    let names: BTreeSet<&str> = packs.iter().map(|pack| &*pack.filter.0).collect();
    let names = Vec::from_iter(names);
    let read = in_parallel(&names, parallel, |name| {
        store
            .read(FILTERS, name, Some(deadline))
            .inspect_err(|error| tracing::warn!("filter {name}: {error:#}"))
            .unwrap_or_default()
    });
    let filters: HashMap<&str, Vec<u8>> = names.into_iter().zip(read).collect();
    packs
        .into_iter()
        .filter(|pack| {
            let (file, at, length) = &pack.filter;
            let bits = filters[&**file].get(*at..*at + *length);
            bits.is_none_or(|bits| grams::may_hold(bits, need))
        })
        .collect()
}

/// Results in the order of `items`.
fn in_parallel<T: Sync, R: Send>(
    items: &[T],
    threads: usize,
    work: impl Fn(&T) -> R + Sync,
) -> Vec<R> {
    let next = AtomicUsize::new(0);
    let results = Mutex::new(BTreeMap::new());
    thread::scope(|scope| {
        for _ in 0..threads.clamp(1, items.len().max(1)) {
            scope.spawn(|| loop {
                let at = next.fetch_add(1, Ordering::Relaxed);
                let Some(item) = items.get(at) else {
                    break;
                };
                let result = work(item);
                results
                    .lock()
                    .expect("no panic with the lock")
                    .insert(at, result);
            });
        }
    });
    let results = results.into_inner().expect("no panic with the lock");
    results.into_values().collect()
}

fn hits(
    parts: &[Part],
    pack: &Pack,
    files: &Files,
    query: &Query,
    question: &Question,
    disk: &CloudDisk,
) -> Vec<SearchHit> {
    let listed: HashSet<&str> = pack.docs.iter().map(String::as_str).collect();
    let root = disk.root();
    let mut hits = Vec::new();
    for part in parts.iter().filter(|part| listed.contains(&*part.doc)) {
        let Some(rows) = files.get(&*part.doc) else {
            continue;
        };
        // One more than asked for tells that the list is cut.
        for found in query.lines(part, question.limit + 1) {
            let context = context(part, &found, question.context_lines);
            let (text, at) = shortened(&part.text[found.span.clone()], found.at);
            let room = question.limit + 1 - hits.len();
            hits.extend(rows.iter().take(room).map(|row| SearchHit {
                host_id: disk.host().to_owned(),
                path: shown(&root, &row.path),
                line_number: found.line as usize,
                column: at + 1,
                text: text.clone(),
                context: context.clone(),
                size: Some(row.size),
                modified_ms: u64::try_from(row.changed).ok().map(|s| s * 1000),
                ..SearchHit::default()
            }));
            if hits.len() > question.limit {
                return hits;
            }
        }
    }
    hits
}

/// The whole name of a file, `yadisk:/documents/a.txt`.
pub fn shown(root: &str, path: &str) -> String {
    format!("{root}/{path}")
}

/// The part of a very long line around the match, and where the match is in it.
fn shortened(line: &str, at: usize) -> (String, usize) {
    if line.len() <= LONGEST_LINE {
        return (line.to_owned(), at);
    }
    let border = |mut at: usize| {
        while !line.is_char_boundary(at) {
            at -= 1;
        }
        at
    };
    let start = border(at.saturating_sub(LONGEST_LINE / 2));
    let end = border((at + LONGEST_LINE / 2).min(line.len()));
    (line[start..end].to_owned(), at - start)
}

/// The matching line with `around` lines on each side, as far as they lie in the same part.
fn context(part: &Part, found: &Found, around: usize) -> Vec<MatchLine> {
    let text = &part.text;
    let before = text[..found.span.start].lines().rev().take(around);
    let mut lines: Vec<&str> = before.collect();
    let first = found.line as usize - lines.len();
    lines.reverse();
    let after = text[found.span.start..].lines().take(around + 1);
    lines
        .into_iter()
        .chain(after)
        .zip(first..)
        .map(|(line, line_number)| {
            let at = if line_number == found.line as usize {
                found.at
            } else {
                0
            };
            MatchLine {
                line_number,
                text: shortened(line, at).0,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pack(id: &str, stored: u64, docs: &[&str]) -> Pack {
        Pack {
            id: id.into(),
            raw: 100,
            stored,
            filter: ("f".into(), 0, 50),
            docs: docs.iter().map(|doc| doc.to_string()).collect(),
        }
    }

    fn row(path: &str, doc: &str) -> Row {
        Row {
            path: path.into(),
            size: 3,
            changed: 2,
            hash: None,
            state: State::Text(doc.into()),
        }
    }

    fn question(limit: usize) -> Question {
        Question {
            query: "needle".into(),
            mode: SearchMode::Literal,
            roots: vec![],
            path_globs: vec![],
            limit,
            context_lines: 1,
            deadline: Instant::now(),
        }
    }

    fn disk() -> CloudDisk {
        CloudDisk {
            remote: "box:docs".into(),
            index: "box:index".into(),
            exclude_globs: vec![],
        }
    }

    #[test]
    fn every_file_with_the_text_is_a_hit_and_forgotten_texts_are_not() {
        let rows = [row("a.txt", "d1"), row("b/a.txt", "d1"), row("c.txt", "d2")];
        let scope = Scope::new("box:/docs", &[], &[]).unwrap().unwrap();
        let files = files_by_text(&rows, &scope);
        let part = |doc: &str| Part {
            doc: doc.into(),
            first_line: 5,
            text: "one\na needle\nthree\nfour".into(),
        };
        let parts = [part("d1"), part("d2")];
        let question = question(9);
        let query = Query::new(&question.query, &question.mode).unwrap();
        // The pack still holds the text d2, but the catalog has it from another pack.
        let pack = pack("p", 1, &["d1"]);
        let hits = hits(&parts, &pack, &files, &query, &question, &disk());
        let seen: Vec<_> = hits
            .iter()
            .map(|hit| (&*hit.path, hit.line_number))
            .collect();
        assert_eq!(seen, [("box:/docs/a.txt", 6), ("box:/docs/b/a.txt", 6)]);
        assert_eq!((hits[0].column, &*hits[0].host_id), (3, "box"));
        assert_eq!(hits[0].modified_ms, Some(2000));
        let context: Vec<_> = hits[0]
            .context
            .iter()
            .map(|line| (line.line_number, &*line.text))
            .collect();
        assert_eq!(context, [(5, "one"), (6, "a needle"), (7, "three")]);
    }

    #[test]
    fn an_answer_says_when_it_is_cut_or_when_a_part_failed() {
        let hit = |path: &str| SearchHit {
            path: path.into(),
            ..SearchHit::default()
        };
        let whole = settle(
            vec![Read::Hits(vec![hit("b")]), Read::Hits(vec![hit("a")])],
            2,
        );
        let paths: Vec<_> = whole.hits.iter().map(|hit| &*hit.path).collect();
        assert_eq!(paths, ["a", "b"]);
        assert!(!whole.truncated && whole.coverage.missing.is_empty());
        let cut = settle(vec![Read::Hits(vec![hit("a"), hit("b")]), Read::Skipped], 1);
        assert!(cut.truncated && cut.hits.len() == 1);
        let failed = settle(vec![Read::Failed("busy".into()), Read::Hits(vec![])], 1);
        assert_eq!(
            failed.coverage.missing,
            ["1 of 2 index parts were not searched: busy"]
        );
    }

    #[test]
    fn filters_are_read_only_when_they_are_smaller_than_the_packs() {
        let all = [pack("a", 10, &["d1"]), pack("b", 1000, &["d2"])];
        let files = |doc| Files::from([(doc, vec![])]);
        assert!(!filters_pay(&packs_with(&all, &files("d1")), &all));
        assert!(filters_pay(&packs_with(&all, &files("d2")), &all));
    }

    #[test]
    fn work_in_parallel_keeps_the_order() {
        let items: Vec<u64> = (0..100).collect();
        assert_eq!(
            in_parallel(&items, 7, |n| n * 2),
            Vec::from_iter((0..100).map(|n| n * 2))
        );
        assert!(in_parallel(&[0u8; 0], 7, |n| *n).is_empty());
    }

    #[test]
    fn a_very_long_line_is_cut_around_the_match() {
        let line = format!(
            "{}needle{}",
            "ж".repeat(LONGEST_LINE),
            "ж".repeat(LONGEST_LINE)
        );
        let (text, at) = shortened(&line, 2 * LONGEST_LINE);
        assert!(text.len() <= LONGEST_LINE + 2 && text[at..].starts_with("needle"));
        assert_eq!(shortened("a needle", 2), ("a needle".into(), 2));
    }
}

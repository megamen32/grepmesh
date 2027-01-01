//! Turns a snapshot into an answer: what is in a folder, or what looks like rubbish.
use super::{classify::Kind, snapshot::Candidate, worktrees::Verdict, Entry};
use serde::Serialize;
use std::collections::BTreeMap;

const DAY: i64 = 86_400;

#[derive(Debug, Clone, Default)]
pub struct Filter {
    pub kind: Option<Kind>,
    /// Only what has not changed for this many days.
    pub idle_days: i64,
    pub limit: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Item {
    pub path: String,
    pub gib: f64,
    pub allocated_kib: u64,
    pub files: Option<u64>,
    pub changed_at_unix_s: i64,
    pub kind: String,
    pub idle_days: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worktree: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Group {
    pub kind: Kind,
    pub why: &'static str,
    pub gib: f64,
    pub count: usize,
    pub items: Vec<Item>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Rubbish {
    pub gib: f64,
    pub groups: Vec<Group>,
    /// Left out: a running program, a mount or a unit file points at them.
    pub in_use_gib: f64,
    /// Left out: worktrees with uncommitted files or commits that exist nowhere else.
    pub unsaved_work: Vec<Item>,
}

pub fn gib(kib: u64) -> f64 {
    (kib as f64 / 1_048_576.0 * 100.0).round() / 100.0
}

fn item(candidate: &Candidate, now: i64) -> Item {
    let mut row = plain(&candidate.entry, now);
    row.kind = kind_name(Some(candidate.kind), candidate.entry.dir);
    row.worktree = candidate
        .worktree
        .as_ref()
        .and_then(|state| serde_json::to_value(state).ok());
    row
}

/// Biggest first: files and folders whose own name contains the text, any letter case.
pub fn named(mut entries: Vec<Entry>, limit: usize, now: i64) -> Vec<Item> {
    entries.sort_by(|a, b| b.kib.cmp(&a.kib).then(a.path.cmp(&b.path)));
    entries.truncate(limit);
    entries.iter().map(|entry| plain(entry, now)).collect()
}

pub fn has_name(path: &str, lowercase_text: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    name.to_lowercase().contains(lowercase_text)
}

fn kind_name(kind: Option<Kind>, dir: bool) -> String {
    match kind {
        Some(kind) => serde_json::to_value(kind)
            .ok()
            .and_then(|value| value.as_str().map(str::to_owned))
            .unwrap_or_default(),
        None if dir => "folder".into(),
        None => "file".into(),
    }
}

fn plain(entry: &Entry, now: i64) -> Item {
    Item {
        path: entry.path.clone(),
        gib: gib(entry.kib),
        allocated_kib: entry.kib,
        files: entry.files,
        changed_at_unix_s: entry.changed,
        kind: kind_name(super::classify::kind(&entry.path, entry.dir), entry.dir),
        idle_days: idle(entry, now),
        worktree: None,
    }
}

fn idle(entry: &Entry, now: i64) -> i64 {
    (now - entry.changed).max(0) / DAY
}

fn loses_work(candidate: &Candidate) -> bool {
    candidate
        .worktree
        .as_ref()
        .is_some_and(|state| !matches!(state.verdict, Verdict::Merged | Verdict::Pushed))
}

pub fn rubbish(candidates: &[Candidate], filter: &Filter, now: i64) -> Rubbish {
    let mut wanted: Vec<&Candidate> = candidates
        .iter()
        .filter(|candidate| filter.kind.is_none_or(|kind| kind == candidate.kind))
        .filter(|candidate| idle(&candidate.entry, now) >= filter.idle_days)
        .collect();
    wanted.sort_by(|a, b| {
        b.entry
            .kib
            .cmp(&a.entry.kib)
            .then(a.entry.path.cmp(&b.entry.path))
    });
    let (in_use, free): (Vec<_>, Vec<_>) = wanted.into_iter().partition(|c| c.in_use);
    let (unsaved, free): (Vec<_>, Vec<_>) = free.into_iter().partition(|c| loses_work(c));
    let sum = |list: &[&Candidate]| list.iter().map(|c| c.entry.kib).sum::<u64>();
    let mut by_kind: BTreeMap<Kind, Vec<&Candidate>> = BTreeMap::new();
    for candidate in &free {
        by_kind.entry(candidate.kind).or_default().push(candidate);
    }
    let mut groups: Vec<(u64, Group)> = by_kind
        .into_iter()
        .map(|(kind, list)| {
            let kib = sum(&list);
            let items = list
                .iter()
                .take(filter.limit)
                .map(|c| item(c, now))
                .collect();
            (
                kib,
                Group {
                    kind,
                    why: kind.why(),
                    gib: gib(kib),
                    count: list.len(),
                    items,
                },
            )
        })
        .collect();
    groups.sort_by_key(|(kib, _)| std::cmp::Reverse(*kib));
    Rubbish {
        gib: gib(sum(&free)),
        groups: groups.into_iter().map(|(_, group)| group).collect(),
        in_use_gib: gib(sum(&in_use)),
        unsaved_work: unsaved
            .iter()
            .take(filter.limit)
            .map(|c| item(c, now))
            .collect(),
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Folder {
    pub path: String,
    pub gib: f64,
    pub allocated_kib: u64,
    pub files: Option<u64>,
    pub changed_at_unix_s: i64,
    pub kind: String,
    pub idle_days: i64,
    pub children: Vec<Item>,
    pub next_offset: Option<i64>,
    /// Small files and children below the limit.
    pub other_gib: f64,
}

/// Is this entry the folder itself or directly inside it?
pub fn is_level(path: &str, folder: &str) -> bool {
    path == folder || parent(path) == Some(folder)
}

fn parent(path: &str) -> Option<&str> {
    match path.rfind('/') {
        Some(0) if path.len() > 1 => Some("/"),
        Some(index) if index > 0 => Some(&path[..index]),
        _ => None,
    }
}

/// `entries` holds the folder and its direct children, as `is_level` selects them.
pub fn folder(entries: &[Entry], path: &str, limit: usize, now: i64) -> Option<Folder> {
    legacy_folder(entries, path, 0, limit, now)
}

pub fn legacy_folder(
    entries: &[Entry],
    path: &str,
    offset: i64,
    limit: usize,
    now: i64,
) -> Option<Folder> {
    let own = entries.iter().find(|entry| entry.path == path)?;
    let mut children: Vec<&Entry> = entries.iter().filter(|entry| entry.path != path).collect();
    children.sort_unstable_by(|a, b| b.kib.cmp(&a.kib).then(a.path.cmp(&b.path)));
    let page: Vec<Entry> = children
        .into_iter()
        .skip(offset as usize)
        .take(limit + 1)
        .cloned()
        .collect();
    Some(folder_page(own, &page, offset, limit, now))
}

pub fn folder_page(own: &Entry, children: &[Entry], offset: i64, limit: usize, now: i64) -> Folder {
    let page = &children[..children.len().min(limit)];
    let shown: u64 = page.iter().map(|entry| entry.kib).sum();
    let own = plain(own, now);
    Folder {
        path: own.path,
        gib: own.gib,
        allocated_kib: own.allocated_kib,
        files: own.files,
        changed_at_unix_s: own.changed_at_unix_s,
        kind: own.kind,
        idle_days: own.idle_days,
        other_gib: gib(own.allocated_kib.saturating_sub(shown)),
        children: page.iter().map(|entry| plain(entry, now)).collect(),
        next_offset: (children.len() > limit).then(|| offset.saturating_add(limit as i64)),
    }
}

#[cfg(test)]
mod tests {
    use super::super::{snapshot::WorktreeState, worktrees::Facts};
    use super::*;

    const G: u64 = 1_048_576;

    fn candidate(path: &str, kib: u64, kind: Kind, verdict: Option<Verdict>) -> Candidate {
        Candidate {
            entry: Entry {
                path: path.into(),
                kib,
                changed: 0,
                dir: true,
                files: None,
            },
            kind,
            in_use: path.contains("live"),
            worktree: verdict.map(|verdict| WorktreeState {
                branch: None,
                facts: Facts::default(),
                verdict,
            }),
        }
    }

    #[test]
    fn used_folders_and_unsaved_work_never_enter_the_total() {
        let all = [
            candidate("/a/target", 3 * G, Kind::BuildOutput, None),
            candidate("/b/live/target", 9 * G, Kind::BuildOutput, None),
            candidate("/w/done", 2 * G, Kind::Worktree, Some(Verdict::Merged)),
            candidate(
                "/w/work",
                4 * G,
                Kind::Worktree,
                Some(Verdict::HasUnsavedWork),
            ),
            candidate("/w/dark", G, Kind::Worktree, Some(Verdict::Unknown)),
        ];
        let filter = Filter {
            limit: 10,
            idle_days: 7,
            kind: None,
        };
        let answer = rubbish(&all, &filter, 8 * DAY);
        assert_eq!((answer.gib, answer.in_use_gib), (5.0, 9.0));
        assert_eq!(answer.groups[0].kind, Kind::BuildOutput);
        let unsaved: Vec<_> = answer
            .unsaved_work
            .iter()
            .map(|i| i.path.as_str())
            .collect();
        assert_eq!(unsaved, ["/w/work", "/w/dark"]);
        assert_eq!(rubbish(&all, &filter, 6 * DAY).gib, 0.0);
    }

    #[test]
    fn a_folder_lists_its_level_and_accounts_for_the_rest() {
        let entry = |path: &str, kib| Entry {
            path: path.into(),
            kib,
            changed: 0,
            dir: true,
            files: None,
        };
        let all = [
            entry("/", 10 * G),
            entry("/home", 6 * G),
            entry("/home/r", 5 * G),
            entry("/opt", G),
        ];
        let level: Vec<_> = all
            .iter()
            .filter(|e| is_level(&e.path, "/"))
            .cloned()
            .collect();
        let answer = folder(&level, "/", 1, DAY).unwrap();
        assert_eq!(answer.children.len(), 1);
        assert_eq!(
            (answer.children[0].path.as_str(), answer.other_gib),
            ("/home", 4.0)
        );
        assert!(folder(&level, "/missing", 1, DAY).is_none());
        assert!(is_level("/home/r", "/home") && !is_level("/home/r", "/"));
    }

    #[test]
    fn a_name_matches_the_last_part_only_in_any_letter_case() {
        for (path, text, expected) in [
            ("c:/Photos/Wedding.MOV", "wedding", true),
            ("c:/Photos/Свадьба.mov", "свадьба", true),
            ("c:/wedding/one.mov", "wedding", false),
            ("c:", "c:", true),
        ] {
            assert_eq!(has_name(path, text), expected, "{path} {text}");
        }
    }

    #[test]
    fn matches_come_biggest_first_then_by_path_up_to_the_limit() {
        let one = |path: &str, kib| Entry {
            path: path.into(),
            kib,
            changed: 0,
            dir: false,
            files: None,
        };
        let entries = vec![one("/b", 5), one("/small", 1), one("/a", 5), one("/big", 9)];
        let found = named(entries, 3, 2 * DAY);
        let paths: Vec<_> = found.iter().map(|item| item.path.as_str()).collect();
        assert_eq!(paths, ["/big", "/a", "/b"]);
        assert_eq!(found[0].idle_days, 2);
    }
}

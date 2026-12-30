//! Reading one file from the index, and looking around in the catalog.
use super::{
    catalog::{Row, State},
    pack::{self, Part},
    scope::Scope,
    search::{catalog, shown},
    store::{Store, PACKS},
    CloudContentsConfig,
};
use crate::backend::{DirectoryEntry, MatchLine, SearchHit};
use anyhow::{bail, Context, Result};
use std::{collections::BTreeMap, time::Instant};

/// Lines of one file as far as `bytes` allow, and whether there are more.
pub fn read_lines(
    config: &CloudContentsConfig,
    host: &str,
    path: &str,
    lines: std::ops::RangeInclusive<u64>,
    bytes: usize,
    deadline: Instant,
) -> Result<(Vec<MatchLine>, bool, Vec<String>)> {
    let place = [path.to_owned()];
    for disk in config.disks_of(host) {
        let root = disk.root();
        if Scope::new(&root, &place, &[])?.is_none() {
            continue;
        }
        let store = Store::new(config, &disk.index);
        let (catalog, problems) = catalog(&store, disk, deadline)?;
        let Some(row) = catalog
            .rows
            .iter()
            .find(|row| shown(&root, &row.path) == path)
        else {
            continue;
        };
        let id = match &row.state {
            State::Text(id) => id,
            State::Unread { why } => bail!("the file could not be read: {why}"),
            State::Waiting => bail!("the file is not downloaded yet"),
        };
        let mut parts = Vec::new();
        for pack in catalog.packs.iter().filter(|pack| pack.docs.contains(id)) {
            let name = format!("{}.zst", pack.id);
            let bytes = store.read(PACKS, &name, Some(deadline))?;
            parts.extend(
                pack::decode(&bytes)?
                    .into_iter()
                    .filter(|part| part.doc == *id),
            );
        }
        let (lines, more) = cut_out(parts, lines, bytes);
        return Ok((lines, more, problems));
    }
    bail!("{path} is not in the index of this cloud disk")
}

fn cut_out(
    mut parts: Vec<Part>,
    lines: std::ops::RangeInclusive<u64>,
    bytes: usize,
) -> (Vec<MatchLine>, bool) {
    parts.sort_by_key(|part| part.first_line);
    parts.dedup_by_key(|part| part.first_line);
    let mut left = bytes;
    let wanted = parts
        .iter()
        .flat_map(|part| (part.first_line..).zip(part.text.lines()))
        .filter(|(number, _)| lines.contains(number));
    let mut out = Vec::new();
    for (number, line) in wanted {
        if line.len() > left && !out.is_empty() {
            return (out, true);
        }
        let mut end = line.len().min(left);
        while !line.is_char_boundary(end) {
            end -= 1;
        }
        left -= end;
        out.push(MatchLine {
            line_number: number as usize,
            text: line[..end].to_owned(),
        });
        if end < line.len() {
            return (out, true);
        }
    }
    (out, false)
}

/// The files and folders right below `path` that the catalog knows.
pub fn directory(
    config: &CloudContentsConfig,
    host: &str,
    path: &str,
    deadline: Instant,
) -> Result<(Vec<DirectoryEntry>, Vec<String>)> {
    let path = path.trim_end_matches('/');
    let mut known = None;
    for disk in config.disks_of(host) {
        let root = disk.root();
        let folder = match path.strip_prefix(&*root) {
            Some("") => "",
            Some(rest) if rest.starts_with('/') => &rest[1..],
            _ => continue,
        };
        let store = Store::new(config, &disk.index);
        let (catalog, problems) = catalog(&store, disk, deadline)?;
        let entries = children(&catalog.rows, &root, folder);
        // Another disk may cover the same folder.
        if !entries.is_empty() {
            return Ok((entries, problems));
        }
        known.get_or_insert((entries, problems));
    }
    known.with_context(|| format!("{path} is not on a connected cloud disk"))
}

fn children(rows: &[Row], root: &str, folder: &str) -> Vec<DirectoryEntry> {
    let below = |row: &Row| match folder {
        "" => Some(0),
        _ => {
            let rest = row.path.strip_prefix(folder)?;
            rest.starts_with('/').then_some(folder.len() + 1)
        }
    };
    let mut entries = BTreeMap::new();
    for row in rows {
        let Some(start) = below(row) else {
            continue;
        };
        let end = row.path[start..].find('/').map(|at| start + at);
        let path = &row.path[..end.unwrap_or(row.path.len())];
        let is_file = end.is_none();
        entries.entry(path).or_insert_with(|| DirectoryEntry {
            name: path[start..].to_owned(),
            path: shown(root, path),
            kind: if is_file { "file" } else { "directory" }.to_owned(),
            size: is_file.then_some(row.size),
            modified_ms: u64::try_from(row.changed)
                .ok()
                .filter(|_| is_file)
                .map(|seconds| seconds * 1000),
            created_ms: None,
        });
    }
    entries.into_values().collect()
}

/// Files by name, and whether there are more than `limit`.
pub fn paths(
    config: &CloudContentsConfig,
    host: &str,
    pattern: &str,
    roots: &[String],
    limit: usize,
    deadline: Instant,
) -> Result<(Vec<SearchHit>, bool, Vec<String>)> {
    let wanted = crate::path_walk::Wanted::new(pattern);
    let mut hits: Vec<SearchHit> = Vec::new();
    let mut problems = Vec::new();
    for disk in config.disks_of(host) {
        let root = disk.root();
        let Some(scope) = Scope::new(&root, roots, &[])? else {
            continue;
        };
        let store = Store::new(config, &disk.index);
        let (catalog, problem) = catalog(&store, disk, deadline).context(root.clone())?;
        problems.extend(problem);
        let found = catalog
            .rows
            .iter()
            .filter(|row| scope.holds(&row.path))
            .map(|row| shown(&root, &row.path))
            .filter(|path| wanted.fit(path).is_some())
            .map(|path| SearchHit {
                host_id: host.to_owned(),
                path,
                ..SearchHit::default()
            });
        hits.extend(found);
    }
    hits.sort_by_cached_key(|hit| (wanted.place(&hit.path), hit.path.clone()));
    let more = hits.len() > limit;
    hits.truncate(limit);
    Ok((hits, more, problems))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_folder_shows_what_is_right_below_it() {
        let row = |path: &str| Row {
            path: path.into(),
            size: 3,
            changed: 2,
            hash: None,
            state: State::Waiting,
        };
        let rows = ["a.txt", "b/c.txt", "b/d/e.txt", "b/d/f.txt", "bb/x"].map(row);
        let names = |folder| -> Vec<(String, String)> {
            children(&rows, "box:", folder)
                .into_iter()
                .map(|entry| (entry.path, entry.kind))
                .collect()
        };
        let entry = |path: &str, kind: &str| (path.to_owned(), kind.to_owned());
        assert_eq!(
            names(""),
            [
                entry("box:/a.txt", "file"),
                entry("box:/b", "directory"),
                entry("box:/bb", "directory")
            ]
        );
        assert_eq!(
            names("b"),
            [
                entry("box:/b/c.txt", "file"),
                entry("box:/b/d", "directory")
            ]
        );
        assert!(names("nowhere").is_empty());
    }

    #[test]
    fn lines_come_from_all_parts_up_to_the_byte_limit() {
        let part = |first_line, text: &str| Part {
            doc: "d".into(),
            first_line,
            text: text.into(),
        };
        let parts = || vec![part(3, "three\nfour\n"), part(1, "one\ntwo\n")];
        let read = |lines, bytes| {
            let (lines, more) = cut_out(parts(), lines, bytes);
            let lines: Vec<_> = lines.into_iter().map(|l| (l.line_number, l.text)).collect();
            (lines, more)
        };
        let line = |number, text: &str| (number, text.to_owned());
        assert_eq!(
            read(2..=3, 100),
            (vec![line(2, "two"), line(3, "three")], false)
        );
        assert_eq!(
            read(1..=u64::MAX, 6),
            (vec![line(1, "one"), line(2, "two")], true)
        );
        assert_eq!(read(3..=3, 2), (vec![line(3, "th")], true));
        assert_eq!(read(9..=9, 2), (vec![], false));
    }
}

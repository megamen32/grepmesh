//! Decides what an update has to download, from the last catalog and a fresh listing.
use super::{
    catalog::{Catalog, Pack, Row, State},
    kinds::{self, Kind},
    listing::{is_inside, joined, Listed, Listing},
};
use globset::GlobSet;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// One content to download, and every file that holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetch {
    pub path: String,
    pub size: u64,
    pub rows: Vec<usize>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Plan {
    pub rows: Vec<Row>,
    pub fetch: Vec<Fetch>,
    pub left: BTreeMap<String, u64>,
}

/// Same place and same content. A checksum decides when the cloud gives one, else the date.
fn unchanged(row: &Row, file: &Listed, size: u64) -> bool {
    row.size == size
        && match (&row.hash, &file.hash) {
            (Some(before), Some(now)) => before == now,
            _ => row.changed == file.changed,
        }
}

/// `folder` is the place of the listing on its cloud: `.aws` tells what `credentials` are.
pub fn plan(
    old: &Catalog,
    listing: &Listing,
    exclude: &GlobSet,
    largest: u64,
    folder: &str,
) -> Plan {
    let by_path: HashMap<&str, &Row> = old.rows.iter().map(|row| (&*row.path, row)).collect();
    let by_hash: HashMap<(&str, u64), &State> = old
        .rows
        .iter()
        .filter(|row| matches!(row.state, State::Text(_)))
        .filter_map(|row| Some(((row.hash.as_deref()?, row.size), &row.state)))
        .collect();
    let mut left = BTreeMap::new();
    let mut rows = BTreeMap::new();
    for file in listing.files.values() {
        if exclude.is_match(&file.path) {
            continue;
        }
        if let Kind::Leave(why) = kinds::kind(&joined(folder, &file.path), file.size, largest) {
            *left.entry(why.to_owned()).or_default() += 1;
            continue;
        }
        let size = file.size.unwrap_or(0);
        let same_place = by_path
            .get(&*file.path)
            .filter(|row| unchanged(row, file, size))
            .map(|row| &row.state);
        let same_content = || by_hash.get(&(file.hash.as_deref()?, size)).copied();
        let row = Row {
            path: file.path.clone(),
            size,
            changed: file.changed,
            hash: file.hash.clone(),
            state: same_place
                .or_else(same_content)
                .cloned()
                .unwrap_or(State::Waiting),
        };
        rows.insert(row.path.clone(), row);
    }
    // What the cloud did not show this time is most likely still there.
    for row in &old.rows {
        let hidden = listing.unlisted.iter().any(|at| is_inside(&row.path, at));
        if hidden && !exclude.is_match(&row.path) {
            rows.entry(row.path.clone()).or_insert_with(|| row.clone());
        }
    }
    let rows: Vec<Row> = rows.into_values().collect();
    Plan {
        fetch: fetches(&rows),
        rows,
        left,
    }
}

/// Equal checksums are downloaded once.
fn fetches(rows: &[Row]) -> Vec<Fetch> {
    let mut known: HashMap<(&str, u64), usize> = HashMap::new();
    let mut fetch: Vec<Fetch> = Vec::new();
    let waiting = |row: &&Row| row.state == State::Waiting;
    for (at, row) in rows.iter().enumerate().filter(|(_, row)| waiting(row)) {
        let next = fetch.len();
        let place = match row.hash.as_deref() {
            Some(hash) => *known.entry((hash, row.size)).or_insert(next),
            None => next,
        };
        match fetch.get_mut(place) {
            Some(same) => same.rows.push(at),
            None => fetch.push(Fetch {
                path: row.path.clone(),
                size: row.size,
                rows: vec![at],
            }),
        }
    }
    fetch
}

/// Splits the downloads so that one batch fits the scratch folder. A larger file goes alone.
pub fn batches(fetch: Vec<Fetch>, files: usize, bytes: u64) -> Vec<Vec<Fetch>> {
    let mut batches: Vec<Vec<Fetch>> = Vec::new();
    let mut size = 0;
    for one in fetch {
        match batches.last_mut() {
            Some(batch) if batch.len() < files && size + one.size <= bytes => {
                size += one.size;
                batch.push(one);
            }
            _ => {
                size = one.size;
                batches.push(vec![one]);
            }
        }
    }
    batches
}

/// Texts that a file still has.
pub fn live(rows: &[Row]) -> HashSet<&str> {
    rows.iter()
        .filter_map(|row| match &row.state {
            State::Text(id) => Some(id.as_str()),
            _ => None,
        })
        .collect()
}

/// Many small packs are written anew as one, or a search would have to fetch each of them.
pub fn packs_to_join(packs: &[Pack], small: u64, many: usize) -> BTreeSet<String> {
    let small: BTreeSet<String> = packs
        .iter()
        .filter(|pack| pack.raw < small)
        .map(|pack| pack.id.clone())
        .collect();
    match small.len() >= many {
        true => small,
        false => BTreeSet::new(),
    }
}

/// Texts that no file has any more leave the list, and so do packs without any other.
/// What is left of them inside a pack is never looked at again.
pub fn packs_in_use(packs: Vec<Pack>, live: &HashSet<&str>) -> Vec<Pack> {
    packs
        .into_iter()
        .map(|pack| Pack {
            docs: pack
                .docs
                .into_iter()
                .filter(|doc| live.contains(&**doc))
                .collect(),
            ..pack
        })
        .filter(|pack| !pack.docs.is_empty())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cloud_contents::catalog::Head;

    fn row(path: &str, hash: Option<&str>, changed: i64, state: State) -> Row {
        Row {
            path: path.into(),
            size: 5,
            changed,
            hash: hash.map(str::to_owned),
            state,
        }
    }

    fn text(id: &str) -> State {
        State::Text(id.into())
    }

    fn listing(files: &[(&str, Option<&str>, i64)]) -> Listing {
        let files = files.iter().map(|(path, hash, changed)| {
            let file = Listed {
                path: path.to_string(),
                size: Some(5),
                changed: *changed,
                hash: hash.map(str::to_owned),
            };
            (path.to_string(), file)
        });
        Listing {
            files: files.collect(),
            ..Listing::default()
        }
    }

    fn old(rows: Vec<Row>) -> Catalog {
        Catalog {
            head: Head::default(),
            packs: vec![],
            rows,
        }
    }

    fn states(plan: &Plan) -> Vec<(&str, &State)> {
        plan.rows.iter().map(|r| (&*r.path, &r.state)).collect()
    }

    #[test]
    fn only_new_contents_are_downloaded() {
        let old = old(vec![
            row("changed.txt", Some("1"), 1, text("d1")),
            row("deleted.txt", Some("2"), 1, text("d2")),
            row("old-name.txt", Some("3"), 1, text("d3")),
            row("same.txt", Some("4"), 1, text("d4")),
            row("touched.txt", Some("5"), 1, text("d5")),
            row("waited.txt", Some("6"), 1, State::Waiting),
        ]);
        let now = listing(&[
            ("added.txt", Some("7"), 2),
            ("changed.txt", Some("8"), 2),
            ("copy of added.txt", Some("7"), 2),
            ("new-name.txt", Some("3"), 1),
            ("same.txt", Some("4"), 1),
            ("touched.txt", Some("5"), 9),
            ("waited.txt", Some("6"), 1),
        ]);
        let plan = plan(&old, &now, &GlobSet::empty(), 100, "");
        assert_eq!(
            states(&plan),
            [
                ("added.txt", &State::Waiting),
                ("changed.txt", &State::Waiting),
                ("copy of added.txt", &State::Waiting),
                ("new-name.txt", &text("d3")),
                ("same.txt", &text("d4")),
                ("touched.txt", &text("d5")),
                ("waited.txt", &State::Waiting),
            ]
        );
        let fetch: Vec<_> = plan.fetch.iter().map(|f| (&*f.path, &*f.rows)).collect();
        assert_eq!(
            fetch,
            [
                ("added.txt", &[0, 2][..]),
                ("changed.txt", &[1]),
                ("waited.txt", &[6])
            ]
        );
    }

    #[test]
    fn without_checksums_the_date_decides_and_a_broken_file_is_not_read_again() {
        let broken = State::Unread {
            why: "broken".into(),
        };
        let old = old(vec![
            row("a.txt", None, 1, text("d1")),
            row("b.txt", None, 1, text("d2")),
            row("c.docx", None, 1, broken.clone()),
        ]);
        let now = listing(&[("a.txt", None, 1), ("b.txt", None, 2), ("c.docx", None, 1)]);
        let plan = plan(&old, &now, &GlobSet::empty(), 100, "");
        assert_eq!(
            states(&plan),
            [
                ("a.txt", &text("d1")),
                ("b.txt", &State::Waiting),
                ("c.docx", &broken)
            ]
        );
    }

    #[test]
    fn files_of_an_unlisted_folder_stay_and_other_kinds_are_counted() {
        let old = old(vec![
            row("busy/a.txt", None, 1, text("d1")),
            row("gone/b.txt", None, 1, text("d2")),
        ]);
        let mut now = listing(&[
            ("x.zip", None, 1),
            ("y.zip", None, 1),
            ("skip/z.txt", None, 1),
        ]);
        now.unlisted = vec!["busy".into()];
        let exclude = globset::GlobSetBuilder::new()
            .add(globset::Glob::new("skip/**").unwrap())
            .build()
            .unwrap();
        let plan = plan(&old, &now, &exclude, 100, "");
        assert_eq!(states(&plan), [("busy/a.txt", &text("d1"))]);
        assert_eq!(plan.left, BTreeMap::from([("archives".into(), 2)]));
    }

    #[test]
    fn batches_keep_to_both_limits() {
        let one = |size| Fetch {
            path: String::new(),
            size,
            rows: vec![],
        };
        let sizes = |sizes: &[u64], files, bytes| -> Vec<Vec<u64>> {
            batches(sizes.iter().map(|s| one(*s)).collect(), files, bytes)
                .iter()
                .map(|batch| batch.iter().map(|f| f.size).collect())
                .collect()
        };
        assert_eq!(
            sizes(&[1, 2, 3, 9, 1], 9, 5),
            [vec![1, 2], vec![3], vec![9], vec![1]]
        );
        assert_eq!(sizes(&[1, 1, 1], 2, 5), [vec![1, 1], vec![1]]);
        assert!(sizes(&[], 2, 5).is_empty());
    }

    #[test]
    fn small_packs_are_joined_only_when_there_are_many_and_dead_ones_leave() {
        let pack = |id: &str, raw| Pack {
            id: id.into(),
            raw,
            stored: 1,
            filter: ("f".into(), 0, 128),
            docs: vec![format!("doc of {id}"), format!("other of {id}")],
        };
        let packs = vec![pack("a", 1), pack("b", 100), pack("c", 2)];
        assert_eq!(Vec::from_iter(packs_to_join(&packs, 10, 2)), ["a", "c"]);
        assert!(packs_to_join(&packs, 10, 3).is_empty());
        let kept = packs_in_use(packs, &HashSet::from(["doc of b"]));
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].id, "b");
        assert_eq!(kept[0].docs, ["doc of b"]);
    }

    #[test]
    fn the_folder_of_the_remote_tells_which_files_hold_keys() {
        let files = |path: &str| {
            let file = Listed {
                path: path.into(),
                size: Some(10),
                changed: 1,
                hash: None,
            };
            Listing {
                files: [(file.path.clone(), file)].into_iter().collect(),
                ..Listing::default()
            }
        };
        for (folder, path) in [
            ("", "backup/.aws/credentials"),
            ("backup/.aws", "credentials"),
        ] {
            let old = Catalog::default();
            let plan = plan(&old, &files(path), &GlobSet::empty(), 100, folder);
            assert!(plan.fetch.is_empty(), "{folder}/{path}");
        }
    }
}

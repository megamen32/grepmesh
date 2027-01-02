//! Fleet-wide duplicate detection. Each stage exchanges only the fingerprints
//! needed to choose the next stage; callers get paths and space, not hashes.
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) mod scan;

pub(crate) const MAX_KEYS: usize = 512;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "stage", rename_all = "snake_case")]
pub(crate) enum Stage {
    Sizes,
    Ends { shapes: BTreeSet<String> },
    Full { samples: BTreeSet<Sample> },
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct Sample {
    pub shape: String,
    pub ends: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct Probe {
    pub shapes: Vec<String>,
    pub samples: Vec<Sample>,
    pub verified: Vec<Verified>,
    pub partial: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Verified {
    pub kind: Kind,
    pub logical_bytes: u64,
    pub hash: String,
    pub path: String,
    pub private_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    File,
    Folder,
}

#[derive(Debug, Serialize)]
pub(crate) struct Member {
    pub host: String,
    pub path: String,
    pub private_bytes: Option<u64>,
}

#[derive(Debug, Serialize)]
pub(crate) struct Group {
    pub kind: Kind,
    pub logical_bytes: u64,
    /// Lower bound when keeping the first listed member. Unknown space is not credited.
    pub reclaimable_bytes: u64,
    pub members: Vec<Member>,
}

#[derive(Debug)]
pub(crate) struct Comparison {
    pub groups: Vec<Group>,
    pub statuses: BTreeMap<String, Option<String>>,
    pub partial: bool,
    pub truncated: bool,
}

fn repeated<T: Ord>(keys: impl Iterator<Item = T>) -> (BTreeSet<T>, bool) {
    let mut seen = BTreeSet::new();
    let mut repeated = BTreeSet::new();
    for key in keys {
        if let Some(first) = seen.take(&key) {
            repeated.insert(first);
        } else if !repeated.contains(&key) {
            seen.insert(key);
        }
    }
    let truncated = repeated.len() > MAX_KEYS;
    (repeated.into_iter().take(MAX_KEYS).collect(), truncated)
}

fn collect(
    results: Vec<(String, Result<Probe>)>,
    statuses: &mut BTreeMap<String, Option<String>>,
) -> Vec<(String, Probe)> {
    let mut probes = Vec::new();
    for (host, result) in results {
        let status = statuses.entry(host.clone()).or_default();
        match result {
            Ok(probe) => {
                if probe.partial && status.is_none() {
                    *status = Some(
                        "copy scan incomplete (busy, changed, unreadable, or over budget)".into(),
                    );
                }
                probes.push((host, probe));
            }
            Err(error) => *status = Some(error.to_string()),
        }
    }
    probes
}

fn groups(probes: Vec<(String, Probe)>, limit: usize, budget: usize) -> (Vec<Group>, bool) {
    let mut by_hash = BTreeMap::<_, BTreeMap<_, _>>::new();
    for (host, probe) in probes {
        for verified in probe.verified {
            by_hash
                .entry((verified.kind, verified.logical_bytes, verified.hash))
                .or_default()
                .insert((host.clone(), verified.path), verified.private_bytes);
        }
    }
    let mut groups: Vec<_> = by_hash
        .into_iter()
        .filter(|(_, paths)| paths.len() > 1)
        .map(|((kind, logical_bytes, _), paths)| {
            let mut members: Vec<_> = paths
                .into_iter()
                .map(|((host, path), private_bytes)| Member {
                    host,
                    path,
                    private_bytes,
                })
                .collect();
            // Keep the member with the fewest private blocks. Each other member
            // independently releases only its own blocks; shared blocks are not credited.
            members.sort_by(|a, b| {
                a.private_bytes
                    .unwrap_or(0)
                    .cmp(&b.private_bytes.unwrap_or(0))
                    .then_with(|| (&a.host, &a.path).cmp(&(&b.host, &b.path)))
            });
            let reclaimable_bytes = members[1..].iter().fold(0u64, |sum, member| {
                sum.saturating_add(member.private_bytes.unwrap_or(0))
            });
            Group {
                kind,
                logical_bytes,
                reclaimable_bytes,
                members,
            }
        })
        .collect();
    groups.sort_by(|a, b| {
        b.reclaimable_bytes
            .cmp(&a.reclaimable_bytes)
            .then_with(|| a.kind.cmp(&b.kind))
            .then_with(|| {
                (&a.members[0].host, &a.members[0].path)
                    .cmp(&(&b.members[0].host, &b.members[0].path))
            })
    });
    let count = groups.len();
    let mut used = 0usize;
    groups.truncate(limit);
    groups.retain(|group| {
        let size = serde_json::to_string(group).map_or(usize::MAX, |json| json.len() + 1);
        used = used.saturating_add(size);
        used <= budget
    });
    let truncated = groups.len() < count;
    (groups, truncated)
}

pub(crate) async fn compare<F, Fut>(limit: usize, budget: usize, mut probe: F) -> Comparison
where
    F: FnMut(Stage) -> Fut,
    Fut: std::future::Future<Output = Vec<(String, Result<Probe>)>>,
{
    let mut statuses = BTreeMap::new();
    let sizes = collect(probe(Stage::Sizes).await, &mut statuses);
    let (shapes, sizes_cut) = repeated(sizes.into_iter().flat_map(|(_, p)| p.shapes));
    let ends = if shapes.is_empty() {
        Vec::new()
    } else {
        collect(probe(Stage::Ends { shapes }).await, &mut statuses)
    };
    let (samples, ends_cut) = repeated(ends.into_iter().flat_map(|(_, p)| p.samples));
    let full = if samples.is_empty() {
        Vec::new()
    } else {
        collect(probe(Stage::Full { samples }).await, &mut statuses)
    };
    let (groups, groups_cut) = groups(full, limit, budget);
    Comparison {
        groups,
        partial: sizes_cut || ends_cut || statuses.values().any(Option::is_some),
        statuses,
        truncated: sizes_cut || ends_cut || groups_cut,
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "tests.rs"]
mod fixture;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copies_repeated_returns_only_keys_seen_more_than_once() {
        let (keys, truncated) = repeated(["a", "b", "a", "c", "b"].into_iter());
        assert_eq!(keys, BTreeSet::from(["a", "b"]));
        assert!(!truncated);
    }

    #[test]
    fn copies_hard_link_with_no_private_blocks_does_not_count() {
        let result = groups(
            vec![(
                "host".into(),
                Probe {
                    verified: vec![
                        Verified {
                            kind: Kind::File,
                            logical_bytes: 20,
                            hash: "same".into(),
                            path: "/first".into(),
                            private_bytes: Some(0),
                        },
                        Verified {
                            kind: Kind::File,
                            logical_bytes: 20,
                            hash: "same".into(),
                            path: "/hard-link".into(),
                            private_bytes: Some(0),
                        },
                    ],
                    ..Probe::default()
                },
            )],
            10,
            64 * 1024,
        );
        assert_eq!(result.0.len(), 1);
        assert_eq!(result.0[0].reclaimable_bytes, 0);
    }
}

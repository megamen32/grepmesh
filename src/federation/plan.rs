//! Pure decisions: which sources to ask, for how long, and what the outcome
//! means. No I/O and no source names.
use super::{Capabilities, Page};
use anyhow::Result;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

pub(super) const MAX_BUDGET_MS: u64 = 20_000;

/// What the core knows about a source.
pub(super) struct Candidate {
    pub id: &'static str,
    pub default_on: bool,
    pub budget_ms: u64,
    pub configured: bool,
    /// The caller has the owner's own access.
    pub owner: bool,
    pub capabilities: Capabilities,
}

/// What the caller asked for.
pub(super) struct Selection<'a> {
    pub sources: Option<&'a BTreeSet<String>>,
    pub require: &'a BTreeSet<String>,
    pub budget_ms: Option<u64>,
    pub source_budget_ms: &'a BTreeMap<String, u64>,
}

#[derive(Debug, PartialEq)]
pub(super) enum Step {
    Run { index: usize, timeout_ms: u64 },
    Skip { id: String, outcome: Outcome },
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(super) enum Outcome {
    Ok {
        hits: usize,
        partial: bool,
        truncated: bool,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        degraded: Vec<&'static str>,
    },
    /// The deadline passed; hits found before it may still be present.
    #[serde(rename = "timeout")]
    PartialTimeout {
        hits: usize,
        partial: bool,
        truncated: bool,
    },
    Timeout,
    Error {
        message: String,
    },
    Unknown,
    Unsupported,
    Unconfigured,
    /// Holds personal data and the caller is not the owner.
    OwnerOnly,
    /// Left out by the caller's own `require` filter.
    LacksCapability {
        missing: Vec<String>,
    },
}

impl Outcome {
    pub fn of_page(page: &Page) -> Self {
        let (hits, partial, truncated) = (page.hits.len(), page.partial, page.truncated);
        if page.timed_out {
            Self::PartialTimeout {
                hits,
                partial,
                truncated,
            }
        } else {
            Self::Ok {
                hits,
                partial,
                truncated,
                degraded: page.degraded.clone(),
            }
        }
    }

    /// Whether the answer misses something the caller expected.
    pub fn is_partial(&self) -> bool {
        match self {
            Self::Ok { partial, .. } => *partial,
            Self::Unconfigured | Self::OwnerOnly | Self::LacksCapability { .. } => false,
            _ => true,
        }
    }

    pub fn is_truncated(&self) -> bool {
        matches!(
            self,
            Self::Ok {
                truncated: true,
                ..
            } | Self::PartialTimeout {
                truncated: true,
                ..
            }
        )
    }
}

pub(super) fn plan(candidates: &[Candidate], selection: &Selection<'_>) -> Result<Vec<Step>> {
    for name in selection.require {
        anyhow::ensure!(
            Capabilities::names().contains(&name.as_str()),
            "unknown capability {name:?}; known: {}",
            Capabilities::names().join(", ")
        );
    }
    let unknown = selection
        .sources
        .into_iter()
        .flatten()
        .filter(|id| !candidates.iter().any(|candidate| candidate.id == *id))
        .map(|id| Step::Skip {
            id: id.clone(),
            outcome: Outcome::Unknown,
        });
    let known = candidates
        .iter()
        .enumerate()
        .filter(|(_, candidate)| match selection.sources {
            Some(ids) => ids.contains(candidate.id),
            None => candidate.default_on,
        })
        .map(
            |(index, candidate)| match refusal(candidate, selection.require) {
                Some(outcome) => Step::Skip {
                    id: candidate.id.to_owned(),
                    outcome,
                },
                None => Step::Run {
                    index,
                    timeout_ms: timeout_ms(candidate, selection),
                },
            },
        );
    Ok(unknown.chain(known).collect())
}

fn refusal(candidate: &Candidate, require: &BTreeSet<String>) -> Option<Outcome> {
    if !candidate.capabilities.search {
        return Some(Outcome::Unsupported);
    }
    let missing: Vec<_> = require
        .iter()
        .filter(|name| candidate.capabilities.has(name) != Some(true))
        .cloned()
        .collect();
    if !missing.is_empty() {
        return Some(Outcome::LacksCapability { missing });
    }
    if !may_search(candidate.capabilities, candidate.owner) {
        return Some(Outcome::OwnerOnly);
    }
    (!candidate.configured).then_some(Outcome::Unconfigured)
}

pub(super) fn may_search(capabilities: Capabilities, owner: bool) -> bool {
    owner || !capabilities.private
}

fn timeout_ms(candidate: &Candidate, selection: &Selection<'_>) -> u64 {
    let own = selection.source_budget_ms.get(candidate.id).copied();
    let shared = selection.budget_ms;
    match (own, shared) {
        (Some(own), Some(shared)) => own.min(shared),
        (own, shared) => own.or(shared).unwrap_or(candidate.budget_ms),
    }
    .clamp(1, MAX_BUDGET_MS)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidate(id: &'static str) -> Candidate {
        Candidate {
            id,
            default_on: true,
            budget_ms: 4000,
            configured: true,
            owner: false,
            capabilities: Capabilities {
                search: true,
                ..Capabilities::NONE
            },
        }
    }
    fn names(ids: &[&str]) -> BTreeSet<String> {
        ids.iter().map(|id| (*id).to_owned()).collect()
    }
    fn run(
        candidates: &[Candidate],
        sources: Option<&[&str]>,
        require: &[&str],
    ) -> Result<Vec<Step>> {
        plan(
            candidates,
            &Selection {
                sources: sources.map(names).as_ref(),
                require: &names(require),
                budget_ms: None,
                source_budget_ms: &BTreeMap::new(),
            },
        )
    }
    fn go(index: usize) -> Step {
        Step::Run {
            index,
            timeout_ms: 4000,
        }
    }
    fn skip(id: &str, outcome: Outcome) -> Step {
        Step::Skip {
            id: id.into(),
            outcome,
        }
    }

    #[test]
    fn opt_in_sources_run_only_when_named() {
        let web = Candidate {
            default_on: false,
            ..candidate("web")
        };
        let all = [candidate("files"), web];
        assert_eq!(run(&all, None, &[]).unwrap(), [go(0)]);
        assert_eq!(run(&all, Some(&["web"]), &[]).unwrap(), [go(1)]);
        assert_eq!(
            run(&all, Some(&["web", "nope"]), &[]).unwrap(),
            [skip("nope", Outcome::Unknown), go(1)]
        );
    }

    #[test]
    fn required_capabilities_filter_sources() {
        let smart = Candidate {
            capabilities: Capabilities {
                search: true,
                semantic: true,
                ..Capabilities::NONE
            },
            ..candidate("smart")
        };
        let missing = vec!["semantic".to_owned()];
        assert_eq!(
            run(&[candidate("plain"), smart], None, &["semantic"]).unwrap(),
            [skip("plain", Outcome::LacksCapability { missing }), go(1)]
        );
        let error = run(&[], None, &["telepathy"]).unwrap_err().to_string();
        assert!(error.contains("telepathy") && error.contains("semantic"));
    }

    #[test]
    fn sources_that_cannot_run_say_why() {
        let off = Candidate {
            configured: false,
            ..candidate("off")
        };
        let mute = Candidate {
            capabilities: Capabilities::NONE,
            ..candidate("mute")
        };
        assert_eq!(
            run(&[off, mute], None, &[]).unwrap(),
            [
                skip("off", Outcome::Unconfigured),
                skip("mute", Outcome::Unsupported)
            ]
        );
    }

    #[test]
    fn private_sources_answer_only_the_owner() {
        let chats = |owner| Candidate {
            owner,
            capabilities: Capabilities {
                search: true,
                private: true,
                ..Capabilities::NONE
            },
            ..candidate("chats")
        };
        for named in [None, Some(&["chats"][..])] {
            assert_eq!(
                run(&[chats(false)], named, &[]).unwrap(),
                [skip("chats", Outcome::OwnerOnly)]
            );
            assert_eq!(run(&[chats(true)], named, &[]).unwrap(), [go(0)]);
        }
        assert!(!Outcome::OwnerOnly.is_partial());
    }

    #[test]
    fn the_shortest_requested_deadline_wins() {
        let cases = [
            (None, None, 4000),
            (Some(9000), None, 9000),
            (None, Some(7000), 7000),
            (Some(500), Some(7000), 500),
            (Some(7000), Some(500), 500),
            (Some(0), None, 1),
            (Some(99_000), None, MAX_BUDGET_MS),
        ];
        for (shared, own, expected) in cases {
            let own: BTreeMap<_, _> = own.map(|ms| ("a".to_owned(), ms)).into_iter().collect();
            let selection = Selection {
                sources: None,
                require: &BTreeSet::new(),
                budget_ms: shared,
                source_budget_ms: &own,
            };
            assert_eq!(timeout_ms(&candidate("a"), &selection), expected);
        }
    }

    #[test]
    fn only_expected_gaps_make_an_answer_partial() {
        let page = |partial, timed_out| Page {
            partial,
            timed_out,
            ..Page::default()
        };
        assert!(!Outcome::of_page(&page(false, false)).is_partial());
        assert!(Outcome::of_page(&page(true, false)).is_partial());
        assert!(Outcome::of_page(&page(false, true)).is_partial());
        assert!(!Outcome::Unconfigured.is_partial());
        assert!(!Outcome::LacksCapability { missing: vec![] }.is_partial());
        assert!(Outcome::Unknown.is_partial());
        assert_eq!(
            serde_json::to_value(Outcome::of_page(&page(true, true))).unwrap()["state"],
            "timeout"
        );
    }
}

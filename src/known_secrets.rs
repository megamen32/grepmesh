//! Shows a known secret by its name instead of its value.
//!
//! The list is an optional local file of fingerprints, written now and then by another tool
//! (agent-herder's `leakwatch fingerprint` uses this format). It holds no values, GrepMesh
//! never asks anyone for it while searching, and without it search works the same.

use crate::redact::SharedRedactionPolicy;
use anyhow::{Context, Result};
use hmac::{Hmac, Mac};
use serde::Deserialize;
use sha2::Sha256;
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    fs,
    ops::Range,
    path::Path,
    sync::Arc,
    time::Duration,
};

const REFRESH: Duration = Duration::from_secs(30);

#[derive(Deserialize)]
struct Item {
    name: String,
    len: usize,
    roll: u32,
    mac: String,
}

#[derive(Deserialize)]
struct Fingerprints {
    key: String,
    items: Vec<Item>,
}

#[derive(Debug)]
struct Candidate {
    name: String,
    mac: String,
}

#[derive(Debug)]
struct SameLength {
    /// base^len, removes the byte that leaves the window.
    power: u64,
    by_roll: HashMap<u32, Vec<Candidate>>,
}

#[derive(Debug, Default)]
pub(crate) struct KnownSecrets {
    key: String,
    base: u64,
    by_len: BTreeMap<usize, SameLength>,
}

fn mac(key: &str, data: &[u8]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).expect("any key length");
    mac.update(data);
    format!("{:x}", mac.finalize().into_bytes())
}

/// The multiplier of the rolling hash: odd and derived from the key.
fn base(key: &str) -> u64 {
    u64::from_str_radix(&mac(key, b"rolling base")[..16], 16).expect("hex digest") | 1
}

fn step(hash: u64, base: u64, byte: u8) -> u64 {
    hash.wrapping_mul(base).wrapping_add(u64::from(byte) + 1)
}

fn top(hash: u64) -> u32 {
    (hash >> 32) as u32
}

/// One word without quotes, so that masking a masked line changes nothing.
fn mark(name: &str) -> String {
    let name: String = name
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || "._-".contains(c) {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!("[REDACTED:{name}]")
}

pub(crate) fn is_mark(value: &str) -> bool {
    value
        .strip_prefix("[REDACTED:")
        .and_then(|rest| rest.strip_suffix(']'))
        .is_some_and(|name| !name.contains([' ', '[', ']']))
}

impl KnownSecrets {
    pub(crate) fn parse(bytes: &[u8]) -> Result<Self> {
        let prints: Fingerprints =
            serde_json::from_slice(bytes).context("parse known secret fingerprints")?;
        let base = base(&prints.key);
        let mut by_len: BTreeMap<usize, SameLength> = BTreeMap::new();
        for item in prints.items.into_iter().filter(|item| item.len > 0) {
            by_len
                .entry(item.len)
                .or_insert_with(|| SameLength {
                    power: base.wrapping_pow(item.len as u32),
                    by_roll: HashMap::new(),
                })
                .by_roll
                .entry(item.roll)
                .or_default()
                .push(Candidate {
                    name: item.name,
                    mac: item.mac,
                });
        }
        Ok(Self {
            key: prints.key,
            base,
            by_len,
        })
    }

    /// Places of known secrets, longest first where they overlap.
    fn find(&self, text: &str) -> Vec<(Range<usize>, &str)> {
        let bytes = text.as_bytes();
        let mut found: Vec<(Range<usize>, &str)> = Vec::new();
        for (&len, same) in self
            .by_len
            .iter()
            .rev()
            .filter(|(len, _)| **len <= bytes.len())
        {
            let mut hash = 0u64;
            for (i, &byte) in bytes.iter().enumerate() {
                hash = step(hash, self.base, byte);
                if i >= len {
                    let gone = u64::from(bytes[i - len]) + 1;
                    hash = hash.wrapping_sub(same.power.wrapping_mul(gone));
                }
                let Some(candidates) = (i + 1 >= len)
                    .then(|| same.by_roll.get(&top(hash)))
                    .flatten()
                else {
                    continue;
                };
                let place = i + 1 - len..i + 1;
                let whole_chars =
                    text.is_char_boundary(place.start) && text.is_char_boundary(place.end);
                let free = found
                    .iter()
                    .all(|(taken, _)| taken.end <= place.start || place.end <= taken.start);
                if whole_chars && free {
                    let window = mac(&self.key, &bytes[place.clone()]);
                    if let Some(hit) = candidates.iter().find(|c| c.mac == window) {
                        found.push((place, &hit.name));
                    }
                }
            }
        }
        found.sort_by_key(|(place, _)| place.start);
        found
    }

    pub(crate) fn mask<'a>(&self, text: &'a str) -> Cow<'a, str> {
        let found = self.find(text);
        if found.is_empty() {
            return Cow::Borrowed(text);
        }
        let mut out = String::with_capacity(text.len());
        let mut end = 0;
        for (place, name) in found {
            out.push_str(&text[end..place.start]);
            out.push_str(&mark(name));
            end = place.end;
        }
        out.push_str(&text[end..]);
        Cow::Owned(out)
    }
}

/// Read the list if there is one. A missing or broken list never stops masking or search.
pub(crate) fn load(path: Option<&Path>) -> KnownSecrets {
    let Some(path) = path else {
        return KnownSecrets::default();
    };
    match fs::read(path)
        .map_err(Into::into)
        .and_then(|bytes| KnownSecrets::parse(&bytes))
    {
        Ok(known) => known,
        Err(error) => {
            tracing::warn!(path = %path.display(), %error, "known secrets list ignored");
            KnownSecrets::default()
        }
    }
}

type Changed = Option<std::time::SystemTime>;

/// The first look only remembers the state: the list was read at start.
fn must_reload(seen: Option<Changed>, now: Changed) -> bool {
    seen.is_some_and(|seen| seen != now)
}

/// Take over a list that was synced again, without a restart.
pub(crate) fn spawn_refresh(policy: SharedRedactionPolicy) {
    tokio::spawn(async move {
        let mut seen = None;
        loop {
            let path = policy.read().ok().and_then(|p| p.known_file.clone());
            let state = path
                .as_deref()
                .and_then(|path| fs::metadata(path).ok()?.modified().ok());
            if must_reload(seen, state) {
                let known = load(path.as_deref());
                if let Ok(mut policy) = policy.write() {
                    policy.known = Arc::new(known);
                }
            }
            seen = Some(state);
            tokio::time::sleep(REFRESH).await;
        }
    });
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    pub(crate) const VALUE: &str = "Zx9-fake/TOKEN_4417abQ";

    pub(crate) fn file(secrets: &[(&str, &str)]) -> Vec<u8> {
        let key = "test key";
        let items: Vec<_> = secrets
            .iter()
            .map(|(name, value)| {
                let hash = value
                    .bytes()
                    .fold(0, |hash, byte| step(hash, base(key), byte));
                json!({"name": name, "len": value.len(), "roll": top(hash),
                       "mac": mac(key, value.as_bytes()), "version": "v"})
            })
            .collect();
        serde_json::to_vec(&json!({"key": key, "items": items, "too_simple": ["pin"]})).unwrap()
    }

    #[test]
    fn a_known_value_becomes_its_name() {
        let known = KnownSecrets::parse(&file(&[("db main", VALUE), ("other", "Never_here_991x")]))
            .unwrap();
        for before in ["", "ключ=", "x"] {
            assert_eq!(
                known.mask(&format!("{before}{VALUE}; {VALUE}")),
                format!("{before}[REDACTED:db_main]; [REDACTED:db_main]")
            );
        }
        assert!(matches!(known.mask(&VALUE[1..]), Cow::Borrowed(_)));
        assert!(matches!(known.mask(""), Cow::Borrowed(_)));
    }

    #[test]
    fn the_longer_of_two_overlapping_secrets_wins() {
        let long = format!("{VALUE}-suffix");
        let known = KnownSecrets::parse(&file(&[("short", VALUE), ("long", &long)])).unwrap();
        assert_eq!(known.mask(&long), "[REDACTED:long]");
        assert_eq!(known.mask(VALUE), "[REDACTED:short]");
    }

    /// Made with `leakwatch fingerprint`, so both programs keep the same format.
    #[test]
    fn reads_a_file_written_by_leakwatch() {
        let known =
            KnownSecrets::parse(include_bytes!("../tests/fixtures/leakwatch.json")).unwrap();
        assert_eq!(known.mask(VALUE), "[REDACTED:tok]");
    }

    #[test]
    fn a_missing_or_broken_list_masks_nothing_by_name() {
        assert_eq!(KnownSecrets::default().mask(VALUE), VALUE);
        assert!(KnownSecrets::parse(b"not json").is_err());
    }

    #[test]
    fn marks_are_recognised() {
        assert!(is_mark(&mark("a \"b\"]")));
        assert!(!is_mark("[REDACTED]") && !is_mark("x[REDACTED:a]"));
    }

    #[test]
    fn the_list_is_read_again_only_after_a_change() {
        let at = |seconds| Some(std::time::UNIX_EPOCH + Duration::from_secs(seconds));
        for (seen, now, reload) in [
            (None, at(1), false),
            (Some(at(1)), at(1), false),
            (Some(at(1)), at(2), true),
            (Some(at(1)), None, true),
            (Some(None), None, false),
            (Some(None), at(1), true),
        ] {
            assert_eq!(must_reload(seen, now), reload, "{seen:?} {now:?}");
        }
    }
}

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
    cmp::Reverse,
    collections::{BTreeMap, HashMap},
    fs,
    ops::Range,
    path::Path,
    sync::Arc,
    time::Duration,
};

const REFRESH: Duration = Duration::from_secs(30);

/// Bytes scanned at a time, so that the hashes stay in the processor's cache.
const BLOCK: usize = 4 * 1024;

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
    /// One bit for the low half of each roll. It rejects nearly every place in a
    /// long line without a look into `by_roll`.
    maybe: Vec<u64>,
    by_roll: HashMap<u32, Vec<Candidate>>,
}

impl SameLength {
    fn new(power: u64) -> Self {
        Self {
            power,
            maybe: vec![0; 1 << 10],
            by_roll: HashMap::new(),
        }
    }

    fn add(&mut self, roll: u32, candidate: Candidate) {
        self.maybe[(roll as u16 >> 6) as usize] |= 1 << (roll & 63);
        self.by_roll.entry(roll).or_default().push(candidate);
    }

    fn may_have(&self, roll: u32) -> bool {
        self.maybe[(roll as u16 >> 6) as usize] >> (roll & 63) & 1 == 1
    }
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
pub(crate) fn mark(name: &str) -> String {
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
                .or_insert_with(|| SameLength::new(base.wrapping_pow(item.len as u32)))
                .add(
                    item.roll,
                    Candidate {
                        name: item.name,
                        mac: item.mac,
                    },
                );
        }
        Ok(Self {
            key: prints.key,
            base,
            by_len,
        })
    }

    /// Places of known secrets, longest first where they overlap.
    pub(crate) fn find(&self, text: &str) -> Vec<(Range<usize>, &str)> {
        // The list may name any length; only what fits into the text counts.
        let Some((&longest, _)) = self.by_len.range(..=text.len()).next_back() else {
            return Vec::new();
        };
        let mut hashes = Vec::with_capacity(text.len().min(BLOCK + longest) + 1);
        let found = (0..text.len())
            .step_by(BLOCK)
            .flat_map(|start| self.find_from(text, start, longest, &mut hashes))
            .collect();
        without_overlaps(found)
    }

    /// Known secrets that start in the block at `start`. `hashes` is room for its work.
    fn find_from(
        &self,
        text: &str,
        start: usize,
        longest: usize,
        hashes: &mut Vec<u64>,
    ) -> Vec<(Range<usize>, &str)> {
        let end = text.len().min(start + BLOCK + longest);
        let bytes = &text.as_bytes()[start..end];
        // The hash of a part is the hash up to its end without the hash up to its start.
        hashes.clear();
        hashes.push(0);
        hashes.extend(bytes.iter().scan(0, |hash, &byte| {
            *hash = step(*hash, self.base, byte);
            Some(*hash)
        }));
        let mut found = Vec::new();
        for (&len, same) in self.by_len.range(..=bytes.len()) {
            for (at, (&before, &after)) in hashes.iter().zip(&hashes[len..]).enumerate().take(BLOCK)
            {
                let roll = top(after.wrapping_sub(before.wrapping_mul(same.power)));
                if same.may_have(roll) {
                    let place = start + at..start + at + len;
                    found.extend(
                        self.name(text, &place, same, roll)
                            .map(|name| (place, name)),
                    );
                }
            }
        }
        found
    }

    fn name<'a>(
        &self,
        text: &str,
        place: &Range<usize>,
        same: &'a SameLength,
        roll: u32,
    ) -> Option<&'a str> {
        let candidates = same.by_roll.get(&roll)?;
        let window = mac(&self.key, text.get(place.clone())?.as_bytes());
        let hit = candidates.iter().find(|c| c.mac == window)?;
        Some(&hit.name)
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

/// Of overlapping places keep the longest, then the first; in the order of the text.
fn without_overlaps(mut found: Vec<(Range<usize>, &str)>) -> Vec<(Range<usize>, &str)> {
    found.sort_by_key(|(place, _)| (Reverse(place.len()), place.start));
    let mut kept: BTreeMap<usize, (usize, &str)> = BTreeMap::new();
    for (place, name) in found {
        let before = kept.range(..place.end).next_back();
        if before.is_none_or(|(_, (end, _))| *end <= place.start) {
            kept.insert(place.start, (place.end, name));
        }
    }
    kept.into_iter()
        .map(|(start, (end, name))| (start..end, name))
        .collect()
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

/// When the file was last written; none if there is no file.
pub(crate) type Written = Option<std::time::SystemTime>;

pub(crate) fn written(path: Option<&Path>) -> Written {
    fs::metadata(path?).ok()?.modified().ok()
}

/// A list read from `path` counts only if the settings still name that file and it is not
/// the one in use already.
fn takes_over(current: (Option<&Path>, Written), read: (Option<&Path>, Written)) -> bool {
    current.0 == read.0 && current.1 != read.1
}

/// Take over a list that was synced again, without a restart.
pub(crate) fn spawn_refresh(policy: SharedRedactionPolicy) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(REFRESH).await;
            let Some((path, used)) = policy
                .read()
                .ok()
                .map(|policy| (policy.known_file.clone(), policy.known_written))
            else {
                continue;
            };
            // Noted before reading: a write in between is then seen as a change next time.
            let now = written(path.as_deref());
            if !takes_over((path.as_deref(), used), (path.as_deref(), now)) {
                continue;
            }
            let known = Arc::new(load(path.as_deref()));
            if let Ok(mut policy) = policy.write() {
                let current = (policy.known_file.as_deref(), policy.known_written);
                if takes_over(current, (path.as_deref(), now)) {
                    policy.known = known;
                    policy.known_written = now;
                }
            }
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

    /// As many different lengths as a real list has.
    pub(crate) fn many() -> KnownSecrets {
        let values: Vec<_> = (0..60)
            .map(|n| format!("{VALUE}{}", "q".repeat(n)))
            .collect();
        let named: Vec<_> = values.iter().map(|value| ("db", value.as_str())).collect();
        KnownSecrets::parse(&file(&named)).unwrap()
    }

    #[test]
    #[ignore = "prints how fast long lines are masked: --release -- --ignored --nocapture"]
    fn speed_on_a_long_line() {
        let (known, text) = (many(), "let a=b.c(d,1);".repeat(70_000));
        let started = std::time::Instant::now();
        assert!(known.find(&text).is_empty());
        println!("{} bytes in {:?}", text.len(), started.elapsed());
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

    #[test]
    fn a_secret_is_found_wherever_the_blocks_of_a_long_line_meet() {
        let known = many();
        for before in [
            0,
            1,
            BLOCK - VALUE.len(),
            BLOCK - 5,
            BLOCK - 1,
            BLOCK,
            3 * BLOCK + 7,
        ] {
            let text = format!(
                "{}{VALUE}qq;{VALUE}",
                "я".repeat(before / 2) + &"-".repeat(before % 2)
            );
            let found: Vec<_> = known
                .find(&text)
                .into_iter()
                .map(|(place, _)| place)
                .collect();
            let second = before + VALUE.len() + 3;
            let expected = [before..second - 1, second..second + VALUE.len()];
            assert_eq!(found, expected, "after {before} bytes");
        }
    }

    #[test]
    fn of_overlapping_places_the_longest_then_the_first_stays() {
        for (found, expected) in [
            (
                vec![(0..5, "a"), (3..12, "b"), (12..14, "c")],
                vec![(3..12, "b"), (12..14, "c")],
            ),
            (
                vec![(4..8, "b"), (0..4, "a"), (6..10, "c")],
                vec![(0..4, "a"), (4..8, "b")],
            ),
            (vec![(2..4, "in"), (0..9, "out")], vec![(0..9, "out")]),
        ] {
            assert_eq!(without_overlaps(found), expected);
        }
    }

    /// Made with `leakwatch fingerprint`, so both programs keep the same format.
    #[test]
    fn reads_a_file_written_by_leakwatch() {
        let known =
            KnownSecrets::parse(include_bytes!("../tests/fixtures/leakwatch.json")).unwrap();
        assert_eq!(known.mask(VALUE), "[REDACTED:tok]");
    }

    #[test]
    fn an_impossible_length_in_the_list_does_not_stop_the_others() {
        let mut list: serde_json::Value = serde_json::from_slice(&file(&[("db", VALUE)])).unwrap();
        let mut odd = list["items"][0].clone();
        odd["len"] = json!(usize::MAX);
        list["items"].as_array_mut().unwrap().push(odd);
        let known = KnownSecrets::parse(list.to_string().as_bytes()).unwrap();
        for (text, shown) in [("", ""), ("a", "a"), (VALUE, "[REDACTED:db]")] {
            assert_eq!(known.mask(text), shown);
        }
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
    fn a_list_takes_over_only_if_newer_and_still_wanted() {
        let at = |seconds| Some(std::time::UNIX_EPOCH + Duration::from_secs(seconds));
        let (one, two) = (Some(Path::new("/1")), Some(Path::new("/2")));
        for (current, read, expected) in [
            ((one, at(1)), (one, at(1)), false),
            ((one, at(1)), (one, at(2)), true),
            ((one, at(1)), (one, None), true),
            ((one, None), (one, at(1)), true),
            ((None, None), (None, None), false),
            // The settings were saved with another file while this one was read.
            ((two, at(1)), (one, at(2)), false),
        ] {
            assert_eq!(takes_over(current, read), expected, "{current:?} {read:?}");
        }
    }
}

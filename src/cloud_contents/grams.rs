//! A small filter per pack: can this text be in there? It may say yes in vain, never no in vain.
//!
//! The filter is one bit per hash of every run of 3 and of 5 characters, without case.
//! Runs do not cross lines, because a query does not either.

/// What a text must contain to match a query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Need {
    /// Nothing is known: every pack has to be read.
    Anything,
    /// This text, already without case.
    Text(String),
    All(Vec<Need>),
    Either(Vec<Need>),
}

const LONG: usize = 5;
const SHORT: usize = 3;
const LARGEST: u32 = 25;
const SMALLEST: u32 = 10;

/// One form for all cases of a letter, including `ſ`/`s` and `ς`/`σ`. The regex engine treats
/// fewer characters as equal than this does.
pub fn fold(c: char) -> char {
    if c.is_ascii() {
        return c.to_ascii_lowercase();
    }
    let single = |mut all: std::char::ToUppercase| all.next().filter(|_| all.next().is_none());
    let upper = single(c.to_uppercase()).unwrap_or(c);
    let mut lower = upper.to_lowercase();
    lower
        .next()
        .filter(|_| lower.next().is_none())
        .unwrap_or(upper)
}

fn hash(run: &[char]) -> u64 {
    let mixed = run.iter().fold(run.len() as u64, |sum, c| {
        (sum ^ u64::from(u32::from(*c))).wrapping_mul(0x9E37_79B9_7F4A_7C15)
    });
    mixed ^ (mixed >> 29) ^ (mixed >> 47)
}

fn set(bits: &mut [u8], hash: u64) {
    let at = hash as usize & (bits.len() * 8 - 1);
    bits[at / 8] |= 1 << (at % 8);
}

fn is_set(bits: &[u8], hash: u64) -> bool {
    let at = hash as usize & (bits.len() * 8 - 1);
    bits[at / 8] & (1 << (at % 8)) != 0
}

/// The filter of all `texts`, halved until about a third of its bits would be set.
pub fn build<'a>(texts: impl IntoIterator<Item = &'a str>) -> Vec<u8> {
    let mut bits = vec![0u8; 1 << (LARGEST - 3)];
    let mut run = ['\n'; LONG];
    for text in texts {
        let mut known = 0;
        for c in text.chars() {
            if c == '\n' {
                known = 0;
                continue;
            }
            run.rotate_left(1);
            run[LONG - 1] = fold(c);
            known += 1;
            if known >= SHORT {
                set(&mut bits, hash(&run[LONG - SHORT..]));
            }
            if known >= LONG {
                set(&mut bits, hash(&run));
            }
        }
    }
    shrink(bits)
}

fn shrink(bits: Vec<u8>) -> Vec<u8> {
    let half = bits.len() / 2;
    if half < 1 << (SMALLEST - 3) {
        return bits;
    }
    let (low, high) = bits.split_at(half);
    let folded: Vec<u8> = low.iter().zip(high).map(|(a, b)| a | b).collect();
    let used: usize = folded.iter().map(|byte| byte.count_ones() as usize).sum();
    match used * 3 <= folded.len() * 8 {
        true => shrink(folded),
        false => bits,
    }
}

pub fn may_hold(filter: &[u8], need: &Need) -> bool {
    match need {
        Need::Anything => true,
        Need::All(needs) => needs.iter().all(|need| may_hold(filter, need)),
        Need::Either(needs) => needs.iter().any(|need| may_hold(filter, need)),
        Need::Text(text) => {
            let text: Vec<char> = text.chars().collect();
            let length = if text.len() >= LONG { LONG } else { SHORT };
            // A filter of an impossible size proves nothing.
            !filter.len().is_power_of_two()
                || text.windows(length).all(|run| is_set(filter, hash(run)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(text: &str) -> Need {
        Need::Text(text.chars().map(fold).collect())
    }

    #[test]
    fn a_filter_never_misses_a_text_and_mostly_rejects_others() {
        let lines: Vec<String> = (0..20_000)
            .map(|i| format!("line {i} Договор №{} подписан", i * 7919))
            .collect();
        let filter = build(lines.iter().map(String::as_str));
        for line in &lines {
            assert!(may_hold(&filter, &text(line)), "{line}");
        }
        let wrong = (0..1000)
            .filter(|i| may_hold(&filter, &text(&format!("zq{i}xj{i}"))))
            .count();
        assert!(wrong < 20, "{wrong} of 1000 let through");
    }

    #[test]
    fn needs_combine_and_short_texts_are_let_through() {
        let filter = build(["The Report is ready\nsecond"]);
        for (need, expected) in [
            (text("REPORT"), true),
            (text("rep"), true),
            (text("absent words"), false),
            (text("xq"), true),
            (text("ready second"), false),
            (Need::Anything, true),
            (Need::All(vec![text("report"), text("missing")]), false),
            (Need::Either(vec![text("report"), text("missing")]), true),
        ] {
            assert_eq!(may_hold(&filter, &need), expected, "{need:?}");
        }
        assert!(filter.len() <= 1 << (SMALLEST - 3));
        assert!(may_hold(&[], &text("report")));
    }

    #[test]
    fn letters_that_the_search_treats_as_equal_have_one_form() {
        for (a, b) in [
            ('A', 'a'),
            ('Ж', 'ж'),
            ('ſ', 'S'),
            ('ς', 'Σ'),
            ('\u{212A}', 'k'),
            ('µ', 'μ'),
            ('ẞ', 'ß'),
        ] {
            let equal = regex::Regex::new(&format!("(?i)^{a}$")).unwrap();
            assert!(equal.is_match(&b.to_string()), "{a} {b}");
            assert_eq!(fold(a), fold(b), "{a} {b}");
        }
    }

    #[test]
    fn every_pair_the_regex_engine_calls_equal_has_one_form() {
        // Letters whose case forms lie in the Latin, Greek, Cyrillic and Armenian blocks.
        for c in ('\u{41}'..'\u{588}').chain('\u{1E00}'..'\u{2000}') {
            for other in c.to_lowercase().chain(c.to_uppercase()) {
                let equal = regex::Regex::new(&format!("(?i)^{}$", regex::escape(&c.to_string())));
                if equal.unwrap().is_match(&other.to_string()) {
                    assert_eq!(fold(c), fold(other), "{c} {other}");
                }
            }
        }
    }
}

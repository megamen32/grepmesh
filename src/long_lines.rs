//! A match may stand in a line of megabytes (minified JSON, logs). What travels is the part
//! around the match; `read_text` shows the rest.

use serde_json::{json, Value};
use std::ops::Range;

/// Kept from a raw line, before secrets are masked. Far wider than what is shown, so that a
/// secret cut in half here never comes near the shown part.
const RAW_REACH: usize = 16 * 1024;
/// Shown on each side of the match, after secrets are masked.
const SHOWN_REACH: usize = 1_000;
/// Hits on one page. A verbose answer carries them twice and quotes them, and another machine
/// takes at most 128 KiB.
const PAGE_BYTES: usize = 32 * 1024;

/// The part of `text` within `reach` bytes of `at`, on character borders.
fn around(text: &str, at: usize, reach: usize) -> Range<usize> {
    let border = |mut index: usize| {
        while !text.is_char_boundary(index) {
            index -= 1;
        }
        index
    };
    let at = at.min(text.len());
    border(at.saturating_sub(reach))..border((at + reach).min(text.len()))
}

/// The part around `at`, with the cut ends marked.
fn cut(text: &str, at: usize, reach: usize) -> Option<String> {
    let kept = around(text, at, reach);
    (kept.len() < text.len()).then(|| {
        let mark = |cut: bool| if cut { "…" } else { "" };
        format!(
            "{}{}{}",
            mark(kept.start > 0),
            &text[kept.clone()],
            mark(kept.end < text.len())
        )
    })
}

/// Keep a stored line small. `column` (from 1) still points at the match afterwards.
pub(crate) fn store(text: String, column: usize) -> (String, usize) {
    let at = column.saturating_sub(1);
    match cut(&text, at, RAW_REACH) {
        None => (text, column),
        Some(kept) => {
            let start = around(&text, at, RAW_REACH).start;
            let mark = if start > 0 { "…".len() } else { 0 };
            (kept, at.min(text.len()) - start + mark + 1)
        }
    }
}

/// Whether `store` left a part of this line out.
pub(crate) fn was_cut(text: &str) -> bool {
    text.len() >= RAW_REACH && (text.starts_with('…') || text.ends_with('…'))
}

/// Cut the long lines of an answer. `mask` hides the secrets first, while the setting's name
/// and its value still stand together.
pub(crate) fn show(mut data: Value, mask: impl Fn(Value) -> Value) -> Value {
    for list in ["results", "matches"] {
        let rows = data.get_mut(list).and_then(Value::as_array_mut);
        for row in rows.into_iter().flatten() {
            let lines = row["context"].as_array().into_iter().flatten();
            if lines
                .chain([&*row])
                .all(|line| line["text"].as_str().map_or(0, str::len) <= 2 * SHOWN_REACH)
            {
                continue;
            }
            let text = row["text"].as_str().unwrap_or_default();
            let column = row["column"].as_u64().unwrap_or(1) as usize;
            // Masking moves the match, so ask where its line start ends up.
            let start = around(text, column.saturating_sub(1), 0).start;
            let at = mask(json!(text[..start])).as_str().map_or(0, str::len);
            let own_line = row["line_number"].clone();
            *row = mask(row.take());
            let shorten = |text: &mut Value, at: usize| {
                if let Some(kept) = text.as_str().and_then(|text| cut(text, at, SHOWN_REACH)) {
                    *text = json!(kept);
                }
            };
            shorten(&mut row["text"], at);
            for line in row["context"].as_array_mut().into_iter().flatten() {
                let at = if line["line_number"] == own_line {
                    at
                } else {
                    0
                };
                shorten(&mut line["text"], at);
            }
        }
    }
    data
}

/// About how many bytes a hit takes on a page once its lines are cut.
pub(crate) fn weight<'a>(path: &str, lines: impl Iterator<Item = &'a str>) -> usize {
    300 + path.len()
        + lines
            .map(|line| 40 + line.len().min(2 * SHOWN_REACH))
            .sum::<usize>()
}

/// How many of the next hits fit on one page: at least one, so that paging always moves on.
pub(crate) fn page_length(weights: impl Iterator<Item = usize>, most: usize) -> usize {
    weights
        .take(most)
        .scan(0usize, |sum, weight| {
            *sum = sum.saturating_add(weight);
            Some(*sum)
        })
        .enumerate()
        .take_while(|(index, sum)| *index == 0 || *sum <= PAGE_BYTES)
        .count()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_line_keeps_the_part_around_the_match() {
        let line = format!("{}needle{}", "я".repeat(20_000), "b".repeat(50_000));
        let (kept, column) = store(line, 40_001);
        assert!(kept.len() < 2 * RAW_REACH + 10);
        assert!(kept.starts_with('…') && kept.ends_with('…'));
        assert!(kept[column - 1..].starts_with("needle"));
        assert!(was_cut(&kept) && !was_cut("so on…"));
        assert_eq!(store("short".into(), 3), ("short".to_owned(), 3));
        // A column past the end of the line cuts nothing out of range.
        assert_eq!(store("x".repeat(40_000), 90_000).0.len(), RAW_REACH + 3);
    }

    #[test]
    fn secrets_are_masked_before_a_line_is_cut() {
        let secret = "s".repeat(1_500);
        let text = format!("{}\"key\":\"{secret}\" needle", "a".repeat(3_000));
        let column = text.find("needle").unwrap() + 1;
        let row = json!({"line_number":2,"column":column,"text":text,
            "context":[{"line_number":1,"text":"c".repeat(5_000)},{"line_number":2,"text":text}]});
        let mask = |value: Value| {
            serde_json::from_str(&value.to_string().replace(&secret, "[HIDDEN]")).unwrap()
        };
        let shown = show(json!({"results":[row]}), mask);
        let row = &shown["results"][0];
        for line in [&row["text"], &row["context"][1]["text"]] {
            let line = line.as_str().unwrap();
            assert!(
                line.ends_with("needle") && line.contains("[HIDDEN]"),
                "{line}"
            );
            assert!(!line.contains("ssss") && line.len() < 2_100);
        }
        assert_eq!(
            row["context"][0]["text"].as_str().unwrap().len(),
            SHOWN_REACH + 3
        );
    }

    #[test]
    fn short_answers_pass_unchanged() {
        let data = json!({"results":[{"text":"a","column":1,"context":[]}],"state":"complete"});
        assert_eq!(show(data.clone(), |_| panic!("nothing to mask")), data);
        assert_eq!(show(json!({"state":"running"}), |v| v)["state"], "running");
    }

    #[test]
    fn a_page_ends_before_it_gets_too_big_but_always_moves_on() {
        let length = |weights: &[usize], most| page_length(weights.iter().copied(), most);
        assert_eq!(length(&[100; 50], 32), 32);
        assert_eq!(length(&[PAGE_BYTES / 2; 5], 32), 2);
        assert_eq!(length(&[PAGE_BYTES * 9, 1], 32), 1);
        assert_eq!(length(&[], 32), 0);
        assert!(weight("/p", ["x".repeat(1 << 20).as_str()].into_iter()) < 3_000);
    }
}

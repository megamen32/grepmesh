//! A match may stand in a line of megabytes (minified JSON, logs). What is kept is the part
//! around the match; `read_text` shows the rest.

use serde_json::{json, Value};
use std::ops::Range;

/// Kept on each side of the match.
const REACH: usize = 1_000;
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

/// The part around `at` with the cut ends marked, and where `at` is in it.
fn cut(text: &str, at: usize) -> (String, usize) {
    let kept = around(text, at, REACH);
    let mark = |cut: bool| if cut { "…" } else { "" };
    let (before, after) = (mark(kept.start > 0), mark(kept.end < text.len()));
    let moved = at.min(text.len()) - kept.start + before.len();
    (format!("{before}{}{after}", &text[kept]), moved)
}

fn is_long(text: &Value) -> bool {
    text.as_str().is_some_and(|text| text.len() > 2 * REACH)
}

/// Whether a part of this line was left out.
pub(crate) fn was_cut(text: &str) -> bool {
    text.len() >= REACH && (text.starts_with('…') || text.ends_with('…'))
}

/// Cut the long lines of the hits in `data`. `mask` hides the secrets first, over the whole
/// line: a cut may part a value from the name that tells it is a secret.
/// `column` still points at the match afterwards.
pub(crate) fn shorten(mut data: Value, mask: impl Fn(Value) -> Value) -> Value {
    let rows = data.get_mut("results").and_then(Value::as_array_mut);
    for row in rows.into_iter().flatten() {
        let context = row["context"].as_array();
        let long_context = context.is_some_and(|lines| lines.iter().any(|l| is_long(&l["text"])));
        if !is_long(&row["text"]) && !long_context {
            continue;
        }
        let text = row["text"].as_str().unwrap_or_default();
        let column = row["column"].as_u64().unwrap_or(1) as usize;
        // Masking moves the match, so ask where the text before it ends up.
        let start = around(text, column.saturating_sub(1), 0).start;
        let at = mask(json!(text[..start])).as_str().map_or(0, str::len);
        let own_line = row["line_number"].clone();
        *row = mask(row.take());
        if is_long(&row["text"]) {
            let (text, at) = cut(row["text"].as_str().unwrap_or_default(), at);
            row["text"] = json!(text);
            row["column"] = json!(at + 1);
        }
        for line in row["context"].as_array_mut().into_iter().flatten() {
            if is_long(&line["text"]) {
                let at = if line["line_number"] == own_line {
                    at
                } else {
                    0
                };
                line["text"] = json!(cut(line["text"].as_str().unwrap_or_default(), at).0);
            }
        }
    }
    data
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

    fn row(text: &str, needle: &str) -> Value {
        json!({"results":[{"line_number":2,"column":text.find(needle).unwrap() + 1,"text":text,
            "context":[{"line_number":1,"text":"я".repeat(5_000)},{"line_number":2,"text":text}]}]})
    }

    #[test]
    fn a_long_line_keeps_the_part_around_the_match() {
        let text = format!("{}needle{}", "я".repeat(20_000), "b".repeat(50_000));
        let short = shorten(row(&text, "needle"), |value| value);
        let row = &short["results"][0];
        let (text, column) = (
            row["text"].as_str().unwrap(),
            row["column"].as_u64().unwrap(),
        );
        assert!(text.len() < 2 * REACH + 10 && was_cut(text), "{text}");
        assert!(text.starts_with('…') && text.ends_with('…'));
        assert!(text[column as usize - 1..].starts_with("needle"));
        assert_eq!(row["context"][1]["text"], row["text"]);
        assert_eq!(row["context"][0]["text"].as_str().unwrap().len(), REACH + 3);
        assert!(!was_cut("so on…"));
        // A column past the end of the line cuts nothing out of range.
        assert_eq!(cut(&"x".repeat(4_000), 9_000).0.len(), REACH + 3);
    }

    #[test]
    fn no_part_of_a_secret_is_left_by_a_cut() {
        let mask = |value| crate::redact::redact_value(value);
        let secret = |letters: &str| letters.repeat(10_000);
        let texts = [
            // The match stands inside the secret.
            format!("password=\"{}needle{}\"", secret("a!"), secret("b!")),
            // Masking a near secret brings the end of a far one close to the match.
            format!(
                "password=\"{}\" token=\"{}\" needle",
                secret("a!"),
                secret("b!")
            ),
        ];
        for text in texts {
            let short = shorten(row(&text, "needle"), mask).to_string();
            assert!(!short.contains("a!") && !short.contains("b!"), "{short}");
        }
    }

    #[test]
    fn short_answers_pass_unchanged() {
        let data = json!({"results":[{"text":"a","column":1,"context":[]}],"state":"complete"});
        assert_eq!(shorten(data.clone(), |_| panic!("nothing to mask")), data);
        assert_eq!(
            shorten(json!({"state":"running"}), |v| v),
            json!({"state":"running"})
        );
    }

    #[test]
    fn a_page_ends_before_it_gets_too_big_but_always_moves_on() {
        let length = |weights: &[usize], most| page_length(weights.iter().copied(), most);
        assert_eq!(length(&[100; 50], 32), 32);
        assert_eq!(length(&[PAGE_BYTES / 2; 5], 32), 2);
        assert_eq!(length(&[PAGE_BYTES * 9, 1], 32), 1);
        assert_eq!(length(&[], 32), 0);
    }
}

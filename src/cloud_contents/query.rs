//! What a search looks for: which lines match, and what a pack must contain to be worth reading.
use super::{
    grams::{fold, Need},
    pack::Part,
};
use crate::backend::SearchMode;
use anyhow::{ensure, Result};
use regex::{Regex, RegexBuilder};
use regex_syntax::hir::{Class, Hir, HirKind};

pub struct Query {
    find: Regex,
    /// Other words that the same line must hold.
    also: Vec<Regex>,
    /// A pattern may match a line end, so it sees one line at a time.
    line_by_line: bool,
    pub need: Need,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found {
    pub line: u64,
    /// Byte offset of the match in the line.
    pub at: usize,
    /// The line in the text of the part.
    pub span: std::ops::Range<usize>,
}

fn folded(text: &str) -> Need {
    Need::Text(text.chars().map(fold).collect())
}

fn literal(text: &str, any_case: bool) -> Result<Regex> {
    Ok(RegexBuilder::new(&regex::escape(text))
        .case_insensitive(any_case)
        .build()?)
}

impl Query {
    /// `Ranked` finds lines that hold every word of the query, in any order and case.
    pub fn new(query: &str, mode: &SearchMode) -> Result<Self> {
        ensure!(!query.trim().is_empty(), "query must not be empty");
        match mode {
            SearchMode::Regex => Ok(Self {
                find: Regex::new(query)?,
                also: Vec::new(),
                line_by_line: true,
                need: need(&regex_syntax::parse(query)?),
            }),
            SearchMode::Ranked => {
                let mut words: Vec<&str> = query.split_whitespace().collect();
                words.sort_by_key(|word| std::cmp::Reverse(word.len()));
                let (longest, others) = words.split_first().expect("not empty");
                Ok(Self {
                    find: literal(longest, true)?,
                    also: others
                        .iter()
                        .map(|word| literal(word, true))
                        .collect::<Result<_>>()?,
                    line_by_line: false,
                    need: Need::All(words.iter().map(|word| folded(word)).collect()),
                })
            }
            SearchMode::Literal | SearchMode::CaseInsensitiveLiteral => {
                // Like the live search: every typed line is a text of its own.
                let texts: Vec<&str> = query.lines().filter(|line| !line.is_empty()).collect();
                let any = texts.iter().map(|text| regex::escape(text));
                Ok(Self {
                    find: RegexBuilder::new(&Vec::from_iter(any).join("|"))
                        .case_insensitive(matches!(mode, SearchMode::CaseInsensitiveLiteral))
                        .build()?,
                    also: Vec::new(),
                    line_by_line: false,
                    need: Need::Either(texts.into_iter().map(folded).collect()),
                })
            }
        }
    }

    /// The first `limit` matching lines of a part.
    pub fn lines(&self, part: &Part, limit: usize) -> Vec<Found> {
        match self.line_by_line {
            true => self.each_line(part, limit),
            false => self.whole_text(part, limit),
        }
    }

    fn each_line(&self, part: &Part, limit: usize) -> Vec<Found> {
        let mut start = 0;
        part.text
            .split_inclusive('\n')
            .zip(part.first_line..)
            .filter_map(|(line, number)| {
                let span = start..start + line.trim_end_matches(['\n', '\r']).len();
                start += line.len();
                let at = self.find.find(&part.text[span.clone()])?.start();
                Some(Found {
                    line: number,
                    at,
                    span,
                })
            })
            .take(limit)
            .collect()
    }

    fn whole_text(&self, part: &Part, limit: usize) -> Vec<Found> {
        let text = &part.text;
        let mut found = Vec::new();
        let (mut from, mut counted, mut line) = (0, 0, part.first_line);
        while found.len() < limit {
            let Some(hit) = text.get(from..).and_then(|rest| self.find.find(rest)) else {
                break;
            };
            let at = from + hit.start();
            let start = text[..at].rfind('\n').map_or(0, |end| end + 1);
            let end = text[at..].find('\n').map_or(text.len(), |end| at + end);
            line += super::pack::lines_in(&text[counted..start]);
            counted = start;
            let span = start..start + text[start..end].trim_end_matches('\r').len();
            if self
                .also
                .iter()
                .all(|word| word.is_match(&text[span.clone()]))
            {
                found.push(Found {
                    line,
                    at: at - start,
                    span,
                });
            }
            from = end + 1;
        }
        found
    }
}

/// The texts that every match of a pattern holds. When in doubt, `Anything`.
fn need(pattern: &Hir) -> Need {
    match pattern.kind() {
        HirKind::Capture(capture) => need(&capture.sub),
        HirKind::Repetition(repetition) if repetition.min > 0 => need(&repetition.sub),
        HirKind::Alternation(parts) => Need::Either(parts.iter().map(need).collect()),
        HirKind::Concat(parts) => all_of(parts),
        _ => fixed(pattern).map_or(Need::Anything, Need::Text),
    }
}

/// Neighbours with one fixed text each make one longer text.
fn all_of(parts: &[Hir]) -> Need {
    let mut needs = Vec::new();
    let mut text = String::new();
    for part in parts {
        match fixed(part) {
            Some(more) => text.push_str(&more),
            None => {
                needs.push(Need::Text(std::mem::take(&mut text)));
                needs.push(need(part));
            }
        }
    }
    needs.push(Need::Text(text));
    needs.retain(|need| !matches!(need, Need::Text(text) if text.is_empty()));
    Need::All(needs)
}

/// The text without case, if the pattern can match only one.
fn fixed(pattern: &Hir) -> Option<String> {
    match pattern.kind() {
        HirKind::Literal(literal) => {
            let text = std::str::from_utf8(&literal.0).ok()?;
            Some(text.chars().map(fold).collect())
        }
        HirKind::Class(Class::Unicode(class)) => {
            let mut forms = class.iter().flat_map(|range| range.start()..=range.end());
            let first = fold(forms.next()?);
            // A class of one letter in all its cases is small; stop at the first other letter.
            forms.all(|c| fold(c) == first).then(|| first.to_string())
        }
        HirKind::Class(Class::Bytes(class)) => {
            let mut forms = class.iter().flat_map(|range| range.start()..=range.end());
            let first = forms.next().filter(u8::is_ascii)?.to_ascii_lowercase();
            forms
                .all(|c| c.to_ascii_lowercase() == first)
                .then(|| char::from(first).to_string())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn found(query: &str, mode: SearchMode, text: &str) -> Vec<(u64, usize, String)> {
        let part = Part {
            doc: String::new(),
            first_line: 10,
            text: text.into(),
        };
        let hits = Query::new(query, &mode).unwrap().lines(&part, 3);
        hits.into_iter()
            .map(|hit| (hit.line, hit.at, part.text[hit.span].to_owned()))
            .collect()
    }

    #[test]
    fn lines_are_found_with_their_numbers() {
        let text = "one\r\nThe Report\r\n\nдоговор Подписан report\nreport report";
        let hit = |line, at, text: &str| (line, at, text.to_owned());
        use SearchMode::*;
        for (query, mode, expected) in [
            (
                "report",
                CaseInsensitiveLiteral,
                vec![
                    hit(11, 4, "The Report"),
                    hit(13, 32, "договор Подписан report"),
                    hit(14, 0, "report report"),
                ],
            ),
            ("Report", Literal, vec![hit(11, 4, "The Report")]),
            (
                "ДОГОВОР подписан",
                CaseInsensitiveLiteral,
                vec![hit(13, 0, "договор Подписан report")],
            ),
            (
                "one\nПодписан",
                Literal,
                vec![hit(10, 0, "one"), hit(13, 15, "договор Подписан report")],
            ),
            (
                "report договор",
                Ranked,
                vec![hit(13, 0, "договор Подписан report")],
            ),
            ("^[Tt]he R.*t$", Regex, vec![hit(11, 0, "The Report")]),
            ("one\\s+The", Regex, vec![]),
            ("a.b", Literal, vec![]),
        ] {
            assert_eq!(found(query, mode, text), expected, "{query}");
        }
        assert_eq!(found("x", Literal, "x\nx\nx\nx\nx").len(), 3);
    }

    #[test]
    fn a_pattern_tells_which_texts_it_needs() {
        let text = |text: &str| Need::Text(text.into());
        for (pattern, expected) in [
            (
                "Word_10[02]=on",
                Need::All(vec![text("word_10"), Need::Anything, text("=on")]),
            ),
            ("(?i)Жук", Need::All(vec![text("жук")])),
            ("one|two", Need::Either(vec![text("one"), text("two")])),
            ("(one)+x*", Need::All(vec![text("one"), Need::Anything])),
            (".*", Need::Anything),
        ] {
            let parsed = regex_syntax::parse(pattern).unwrap();
            assert_eq!(need(&parsed), expected, "{pattern}");
        }
    }

    #[test]
    fn a_bad_pattern_or_an_empty_query_is_an_error() {
        assert!(Query::new("(", &SearchMode::Regex).is_err());
        assert!(Query::new(" ", &SearchMode::Literal).is_err());
    }
}

//! Which parts of a line are hidden, decided on the original text. Rules never see text that
//! another rule has already changed, so none can switch another one off.

use std::ops::Range;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Hidden<'a> {
    /// Everything replaced, quotes included.
    pub range: Range<usize>,
    /// Quote to keep around the replacement.
    pub quote: Option<char>,
    /// The name of the secret, if exactly this value is a known one.
    pub name: Option<&'a str>,
}

impl Hidden<'_> {
    fn value(&self) -> Range<usize> {
        let quote = self.quote.map_or(0, char::len_utf8);
        self.range.start + quote..self.range.end - quote
    }
}

/// Join overlapping parts. A name stays only where it covers all that is hidden there.
pub(crate) fn joined(mut parts: Vec<Hidden<'_>>) -> Vec<Hidden<'_>> {
    parts.sort_by_key(|part| (part.range.start, std::cmp::Reverse(part.range.end)));
    parts.into_iter().fold(Vec::new(), |mut done, part| {
        match done.last_mut() {
            Some(last) if part.range.start < last.range.end => {
                if part.range.end > last.range.end {
                    *last = Hidden {
                        range: last.range.start..part.range.end,
                        quote: None,
                        name: None,
                    };
                } else if last.name.is_none()
                    && (part.range == last.range || part.range == last.value())
                {
                    last.name = part.name;
                }
            }
            _ => done.push(part),
        }
        done
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(range: Range<usize>, quote: Option<char>, name: Option<&str>) -> Hidden<'_> {
        Hidden { range, quote, name }
    }

    #[test]
    fn a_name_is_kept_only_for_the_whole_hidden_value() {
        let known = |range| part(range, None, Some("db"));
        let plain = |range| part(range, None, None);
        let quoted = |range| part(range, Some('"'), None);
        for (parts, expected) in [
            (vec![known(5..9), plain(5..9)], known(5..9)),
            (vec![plain(5..9), known(5..9)], known(5..9)),
            (
                vec![known(6..9), quoted(5..10)],
                part(5..10, Some('"'), Some("db")),
            ),
            // A known value inside a longer one says nothing about the rest.
            (vec![known(6..8), plain(5..9)], plain(5..9)),
            (vec![known(5..9), plain(7..12)], plain(5..12)),
            (vec![quoted(5..10), plain(8..12)], plain(5..12)),
            (vec![known(5..12), plain(7..9)], known(5..12)),
        ] {
            assert_eq!(joined(parts.clone()), [expected], "{parts:?}");
        }
        assert_eq!(joined(vec![plain(4..6), plain(1..4)]).len(), 2);
    }
}

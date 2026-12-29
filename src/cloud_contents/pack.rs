//! A pack is one compressed object with the texts of many files. A large text is cut at line
//! ends into parts that may lie in several packs; each part knows its first line number.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Text in one pack. Compressed it is about 2 to 4 MiB: one quick download.
pub const PACK_BYTES: usize = 16 << 20;
const LEVEL: i32 = 9;
/// A damaged pack must not claim all memory. The longest single line is one part.
const LARGEST: usize = 1 << 30;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Part {
    /// The content it belongs to.
    pub doc: String,
    pub first_line: u64,
    pub text: String,
}

/// Name of content: the first half of its SHA-256.
pub fn id(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest[..16].iter().map(|b| format!("{b:02x}")).collect()
}

/// Cuts a text after line ends into pieces of at most `limit` bytes; a longer line stays whole.
pub fn cut(text: &str, limit: usize) -> Vec<(u64, &str)> {
    let mut parts = Vec::new();
    let (mut rest, mut line) = (text, 1);
    while rest.len() > limit {
        let bytes = rest.as_bytes();
        let end = bytes[..limit]
            .iter()
            .rposition(|b| *b == b'\n')
            .or_else(|| bytes.iter().position(|b| *b == b'\n'))
            .map_or(rest.len(), |at| at + 1);
        let (part, after) = rest.split_at(end);
        parts.push((line, part));
        line += lines_in(part);
        rest = after;
    }
    if !rest.is_empty() || parts.is_empty() {
        parts.push((line, rest));
    }
    parts
}

pub fn lines_in(text: &str) -> u64 {
    text.bytes().filter(|b| *b == b'\n').count() as u64
}

#[derive(Serialize, Deserialize)]
struct Header(Vec<(String, u64, usize)>);

pub fn encode(parts: &[Part]) -> Result<Vec<u8>> {
    let rows = parts
        .iter()
        .map(|part| (part.doc.clone(), part.first_line, part.text.len()));
    let mut raw = serde_json::to_vec(&Header(rows.collect()))?;
    raw.push(b'\n');
    for part in parts {
        raw.extend_from_slice(part.text.as_bytes());
    }
    Ok(zstd::bulk::compress(&raw, LEVEL)?)
}

pub fn decode(bytes: &[u8]) -> Result<Vec<Part>> {
    let size = zstd::zstd_safe::get_frame_content_size(bytes)
        .ok()
        .flatten()
        .context("not a pack")?;
    ensure!(size <= LARGEST as u64, "a pack of {size} bytes");
    let raw = String::from_utf8(zstd::bulk::decompress(bytes, size as usize)?)?;
    let (header, mut texts) = raw.split_once('\n').context("a pack without a header")?;
    let Header(rows) = serde_json::from_str(header)?;
    rows.into_iter()
        .map(|(doc, first_line, length)| {
            let (text, rest) = texts.split_at_checked(length).context("a cut pack")?;
            texts = rest;
            Ok(Part {
                doc,
                first_line,
                text: text.to_owned(),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_is_cut_only_after_line_ends() {
        for (text, limit, expected) in [
            ("", 4, vec![(1, "")]),
            ("a\nb\n", 10, vec![(1, "a\nb\n")]),
            ("a\nb\nc\nd", 4, vec![(1, "a\nb\n"), (3, "c\nd")]),
            (
                "a\nlong line\nb",
                4,
                vec![(1, "a\n"), (2, "long line\n"), (3, "b")],
            ),
            ("long line", 4, vec![(1, "long line")]),
            ("жжж\nж", 5, vec![(1, "жжж\n"), (2, "ж")]),
        ] {
            assert_eq!(cut(text, limit), expected, "{text:?}");
        }
    }

    #[test]
    fn a_pack_gives_back_its_parts_and_damage_is_noticed() {
        let part = |doc: &str, first_line, text: &str| Part {
            doc: doc.into(),
            first_line,
            text: text.into(),
        };
        let parts = [
            part("a", 1, "one\nдва\n"),
            part("b", 7, ""),
            part("c", 1, "x"),
        ];
        let packed = encode(&parts).unwrap();
        assert_eq!(decode(&packed).unwrap(), parts);
        assert!(decode(&packed[..packed.len() / 2]).is_err());
        assert!(decode(b"").is_err());
    }
}

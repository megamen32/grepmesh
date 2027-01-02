//! Context belongs to the same bounded live search as ripgrep's matching lines.
use super::{delta_live::PinnedFile, live_read_budget::Budget, MatchLine};
use anyhow::{anyhow, ensure, Context, Result};
use std::path::Path;
use tokio::io::{AsyncRead, AsyncReadExt};

pub(super) async fn read_context(
    path: &Path,
    line_number: usize,
    context_lines: usize,
    pinned: Option<&PinnedFile>,
    budget: &Budget,
    max_file_bytes: u64,
) -> Result<Vec<MatchLine>> {
    // Use the display path for redaction and attribution, never to reopen a
    // pinned result. Metadata is read from the exact opened file.
    let mut file = match pinned {
        Some(file) => file.open_context().await,
        None => tokio::fs::File::open(path).await.map_err(Into::into),
    }
    .with_context(|| format!("read {}", path.display()))?;
    let metadata = file.metadata().await?;
    ensure!(metadata.is_file(), "context is not a regular file");
    // Include one byte to detect a growing file without reading beyond the
    // reservation; the same per-file cap applies as in the rg command.
    let bytes = context_reservation(metadata.len(), max_file_bytes)
        .ok_or_else(|| anyhow!("context file exceeds its size allowance"))?;
    ensure!(
        budget.reserve_context(bytes),
        "live context read budget reached"
    );
    let text = read_reserved(&mut file, bytes).await?;
    Ok(context(&text, line_number, context_lines))
}

fn context_reservation(len: u64, max_file_bytes: u64) -> Option<u64> {
    if len <= max_file_bytes {
        len.checked_add(1)
    } else {
        None
    }
}

async fn read_reserved(reader: &mut (impl AsyncRead + Unpin), reservation: u64) -> Result<String> {
    let mut contents = Vec::new();
    reader.take(reservation).read_to_end(&mut contents).await?;
    ensure!(
        contents.len() as u64 != reservation,
        "context file grew since admission"
    );
    Ok(String::from_utf8(contents)?)
}

fn context(text: &str, line_number: usize, context_lines: usize) -> Vec<MatchLine> {
    let start = line_number.saturating_sub(context_lines).max(1);
    let end = line_number.saturating_add(context_lines);
    if end < start {
        return Vec::new();
    }
    text.lines()
        .enumerate()
        .skip(start - 1)
        .take(end - start + 1)
        .map(|(index, text)| MatchLine {
            line_number: index + 1,
            text: text.to_owned(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserve_one_growth_probe_byte_inside_the_file_cap() {
        for (len, cap, expected) in [
            (0, 10, Some(1)),
            (10, 10, Some(11)),
            (11, 10, None),
            (u64::MAX, u64::MAX, None),
        ] {
            assert_eq!(context_reservation(len, cap), expected);
        }
    }

    #[test]
    fn context_preserves_numbered_lines_and_handles_the_end() {
        for (line, count, expected) in [
            (1, 2, vec![(1, "before"), (2, "match"), (3, "after")]),
            (2, 0, vec![(2, "match")]),
            (3, 1, vec![(2, "match"), (3, "after")]),
        ] {
            let actual = context("before\nmatch\nafter\n", line, count);
            assert_eq!(
                actual
                    .iter()
                    .map(|line| (line.line_number, line.text.as_str()))
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn actual_reader_never_consumes_more_than_reserved_even_when_file_grew() {
        // The cursor position is the actual number of bytes consumed through
        // AsyncRead, not the budget's estimated counter.
        let mut stable = std::io::Cursor::new(b"abc\n".to_vec());
        assert_eq!(read_reserved(&mut stable, 5).await.unwrap(), "abc\n");
        assert_eq!(stable.position(), 4);

        let mut grew = std::io::Cursor::new(b"abc\nmore data after admission".to_vec());
        assert!(read_reserved(&mut grew, 5).await.is_err());
        assert_eq!(grew.position(), 5);
    }
}

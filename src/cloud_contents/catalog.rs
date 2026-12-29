//! The table of contents of an index: which file has which text, and which pack holds it.
//! A new one is written after every update; the old ones stay as they are.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const FORMAT: u32 = 1;
const LEVEL: i32 = 12;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum State {
    /// The id of its text.
    Text(String),
    /// Downloaded, but no text came out of it.
    Unread { why: String },
    /// Not downloaded yet.
    Waiting,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub path: String,
    pub size: u64,
    pub changed: i64,
    pub hash: Option<String>,
    pub state: State,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pack {
    pub id: String,
    /// Bytes of text.
    pub raw: u64,
    /// Bytes in the cloud.
    pub stored: u64,
    /// Where its filter lies: file, offset, length.
    pub filter: (String, usize, usize),
    pub docs: Vec<String>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Head {
    pub format: u32,
    /// The place it describes, so that an index is never used for another disk.
    pub root: String,
    pub number: u64,
    /// When the disk was listed, unix seconds.
    pub listed: i64,
    /// Folders the cloud did not list this time.
    pub unlisted: Vec<String>,
    /// Lines of the listing that could not be understood.
    pub unreadable: u64,
    /// Files that are not searched because of their kind, by reason.
    pub left: BTreeMap<String, u64>,
    pub packs: usize,
    pub files: usize,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Catalog {
    pub head: Head,
    pub packs: Vec<Pack>,
    /// Sorted by path.
    pub rows: Vec<Row>,
}

type Line = (String, u64, i64, Option<String>, State);

impl Catalog {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let head = Head {
            format: FORMAT,
            packs: self.packs.len(),
            files: self.rows.len(),
            ..self.head.clone()
        };
        let mut raw = serde_json::to_vec(&head)?;
        for pack in &self.packs {
            raw.push(b'\n');
            serde_json::to_writer(&mut raw, pack)?;
        }
        for row in &self.rows {
            raw.push(b'\n');
            serde_json::to_writer(
                &mut raw,
                &(&row.path, row.size, row.changed, &row.hash, &row.state),
            )?;
        }
        Ok(zstd::encode_all(raw.as_slice(), LEVEL)?)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let raw = String::from_utf8(zstd::decode_all(bytes)?)?;
        // Not `lines`: names may hold other line ends, which JSON keeps as they are.
        let mut lines = raw.split('\n');
        let head: Head = serde_json::from_str(lines.next().context("an empty catalog")?)?;
        ensure!(
            head.format == FORMAT,
            "the index has format {}, this program reads {FORMAT}",
            head.format
        );
        let packs = lines
            .by_ref()
            .take(head.packs)
            .map(serde_json::from_str)
            .collect::<Result<Vec<Pack>, _>>()?;
        let rows = lines
            .map(|line| {
                let (path, size, changed, hash, state): Line = serde_json::from_str(line)?;
                Ok(Row {
                    path,
                    size,
                    changed,
                    hash,
                    state,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            packs.len() == head.packs && rows.len() == head.files,
            "the catalog is cut"
        );
        Ok(Self { head, packs, rows })
    }

    /// Every update adds one, so names sort by age.
    pub fn file_name(number: u64) -> String {
        format!("{number:010}.zst")
    }

    pub fn number_of(file_name: &str) -> Option<u64> {
        file_name.strip_suffix(".zst")?.parse().ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog() -> Catalog {
        let row = |path: &str, state| Row {
            path: path.into(),
            size: 5,
            changed: 7,
            hash: Some("MD5:00".into()),
            state,
        };
        Catalog {
            head: Head {
                format: FORMAT,
                root: "box:".into(),
                number: 3,
                left: BTreeMap::from([("archives".into(), 2)]),
                packs: 1,
                files: 3,
                ..Head::default()
            },
            packs: vec![Pack {
                id: "p".into(),
                raw: 10,
                stored: 4,
                filter: ("f".into(), 0, 128),
                docs: vec!["d".into()],
            }],
            rows: vec![
                row("a\u{2028}\nb", State::Text("d".into())),
                row(
                    "b",
                    State::Unread {
                        why: "broken".into(),
                    },
                ),
                row("c", State::Waiting),
            ],
        }
    }

    #[test]
    fn a_catalog_survives_the_way_to_the_cloud_and_back() {
        let bytes = catalog().encode().unwrap();
        assert_eq!(Catalog::decode(&bytes).unwrap(), catalog());
        assert!(Catalog::decode(&bytes[..bytes.len() / 2]).is_err());
    }

    #[test]
    fn another_format_is_refused() {
        let raw = r#"{"format":2,"root":"box:","number":1,"listed":0,"unlisted":[],"unreadable":0,"left":{},"packs":0,"files":0}"#;
        let bytes = zstd::encode_all(raw.as_bytes(), 1).unwrap();
        let error = Catalog::decode(&bytes).unwrap_err().to_string();
        assert!(error.contains("format 2"), "{error}");
    }

    #[test]
    fn names_sort_by_number() {
        assert_eq!(Catalog::file_name(12), "0000000012.zst");
        assert_eq!(Catalog::number_of("0000000012.zst"), Some(12));
        assert_eq!(Catalog::number_of("other"), None);
    }
}

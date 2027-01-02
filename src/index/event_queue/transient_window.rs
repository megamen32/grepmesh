//! Bounded read-only sweep windows. A cursor advances over examined rows, not
//! only eligible ones; retained retries cannot force a scan to the next match.
use super::*;

struct SweepRow {
    version: i64,
    path: PathBuf,
    advances: bool,
    eligible: bool,
}

fn select(rows: impl IntoIterator<Item = SweepRow>) -> (BTreeMap<i64, PathBuf>, i64) {
    let mut page = BTreeMap::new();
    let mut next = 0;
    for row in rows {
        if row.advances {
            next = next.max(row.version);
        }
        if row.eligible {
            page.insert(row.version, row.path);
        }
    }
    (page, next)
}

pub(super) fn read(
    c: &Connection,
    cutoff: u64,
    after: i64,
) -> rusqlite::Result<(BTreeMap<i64, PathBuf>, i64)> {
    // LIMIT each indexed window before applying the sparse eligibility filter.
    // The next cursor must include ineligible examined versions; only an empty
    // ascending window wraps it. Future events are reconsidered on the next lap.
    let mut stmt = c.prepare(
        "WITH page AS MATERIALIZED (
           SELECT version,path,due,attempts,subtree FROM grepmesh_events
           WHERE version>?2 ORDER BY version LIMIT 128),
         newest AS MATERIALIZED (
           SELECT version,path,attempts,subtree FROM grepmesh_events INDEXED BY grepmesh_events_due
           WHERE due<=?1 ORDER BY due DESC,version DESC LIMIT 128)
         SELECT version,path,1,due<=?1 AND attempts=0 AND subtree=0 FROM page
         UNION ALL SELECT version,path,0,attempts=0 AND subtree=0 FROM newest",
    )?;
    let rows = stmt
        .query_map(params![cutoff, after], |row| {
            Ok(SweepRow {
                version: row.get(0)?,
                path: PathBuf::from(row.get::<_, String>(1)?),
                advances: row.get(2)?,
                eligible: row.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(select(rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_follows_examined_window_and_wraps_only_when_empty() {
        let row = |version, advances, eligible| SweepRow {
            version,
            path: PathBuf::from(version.to_string()),
            advances,
            eligible,
        };
        let cases = [
            (vec![], vec![], 0),
            (vec![row(3, true, false), row(8, true, false)], vec![], 8),
            (
                vec![row(2, true, true), row(3, true, false), row(8, false, true)],
                vec![2, 8],
                3,
            ),
            (vec![row(8, false, true)], vec![8], 0),
            (vec![row(2, true, true), row(2, false, true)], vec![2], 2),
        ];
        for (rows, expected, cursor) in cases {
            let (selected, next) = select(rows);
            assert_eq!(selected.into_keys().collect::<Vec<_>>(), expected);
            assert_eq!(next, cursor);
        }
    }
}

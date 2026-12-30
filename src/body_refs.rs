//! Pure decisions for the shared body table: one FTS body per content hash.
//! No I/O here. Callers read the rows, call these functions, then apply the result.

/// The shared body row that a content hash currently maps to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BodyRef {
    pub fts_rowid: i64,
    pub refs: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BodyAction {
    /// The path already holds this hash, so nothing is written.
    Keep,
    /// No body exists for the new hash: insert one FTS row and its ref row.
    InsertBody,
    /// A body exists for the new hash: reference it instead of inserting.
    ReuseBody { fts_rowid: i64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyWritePlan {
    pub action: BodyAction,
    /// Previous hash of the path, whose reference must be released when the path moves to another body.
    pub release_previous: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyRelease {
    Keep,
    DeleteBody,
}

pub fn plan_body_write(
    existing: Option<BodyRef>,
    previous_hash_of_path: Option<&str>,
    new_hash: &str,
) -> BodyWritePlan {
    if previous_hash_of_path == Some(new_hash) {
        return BodyWritePlan {
            action: BodyAction::Keep,
            release_previous: None,
        };
    }
    let action = match existing {
        Some(body) => BodyAction::ReuseBody {
            fts_rowid: body.fts_rowid,
        },
        None => BodyAction::InsertBody,
    };
    BodyWritePlan {
        action,
        release_previous: previous_hash_of_path.map(str::to_owned),
    }
}

/// A body row with no remaining references is deleted; any other count keeps it.
pub fn plan_body_release(refs_after: i64) -> BodyRelease {
    if refs_after > 0 {
        BodyRelease::Keep
    } else {
        BodyRelease::DeleteBody
    }
}

/// The path that keeps a shared body once \`released\` leaves it. Only a body
/// whose search path is \`released\` needs a new one; \`remaining\` is any other
/// path still referencing that body.
pub fn next_representative(
    current: &str,
    released: &str,
    remaining: Option<&str>,
) -> Option<String> {
    if current != released {
        return None;
    }
    remaining.map(str::to_owned)
}

/// A re-index may keep the stored body untouched when the path already holds
/// this hash and the body row still exists.
pub fn can_reuse_stored_body(stored: Option<&str>, new_hash: &str, body_present: bool) -> bool {
    stored == Some(new_hash) && body_present
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_body_write_table() {
        let body = Some(BodyRef {
            fts_rowid: 7,
            refs: 2,
        });
        let cases: [(Option<BodyRef>, Option<&str>, &str, BodyWritePlan); 6] = [
            (
                None,
                None,
                "new",
                BodyWritePlan {
                    action: BodyAction::InsertBody,
                    release_previous: None,
                },
            ),
            (
                body,
                None,
                "new",
                BodyWritePlan {
                    action: BodyAction::ReuseBody { fts_rowid: 7 },
                    release_previous: None,
                },
            ),
            (
                None,
                Some("old"),
                "new",
                BodyWritePlan {
                    action: BodyAction::InsertBody,
                    release_previous: Some("old".into()),
                },
            ),
            (
                body,
                Some("old"),
                "new",
                BodyWritePlan {
                    action: BodyAction::ReuseBody { fts_rowid: 7 },
                    release_previous: Some("old".into()),
                },
            ),
            (
                body,
                Some("new"),
                "new",
                BodyWritePlan {
                    action: BodyAction::Keep,
                    release_previous: None,
                },
            ),
            (
                None,
                Some("new"),
                "new",
                BodyWritePlan {
                    action: BodyAction::Keep,
                    release_previous: None,
                },
            ),
        ];
        for (existing, previous, new_hash, expected) in cases {
            assert_eq!(
                plan_body_write(existing, previous, new_hash),
                expected,
                "existing={existing:?} previous={previous:?}"
            );
        }
    }

    #[test]
    fn plan_body_release_table() {
        let cases = [
            (-1, BodyRelease::DeleteBody),
            (0, BodyRelease::DeleteBody),
            (1, BodyRelease::Keep),
            (5, BodyRelease::Keep),
        ];
        for (refs_after, expected) in cases {
            assert_eq!(
                plan_body_release(refs_after),
                expected,
                "refs_after={refs_after}"
            );
        }
    }
}

#[cfg(test)]
mod wiring_tests {
    use super::*;

    #[test]
    fn next_representative_moves_only_when_the_released_path_held_the_body() {
        let cases: [(&str, &str, Option<&str>, Option<&str>); 4] = [
            ("a", "a", Some("b"), Some("b")),
            ("b", "a", Some("b"), None),
            ("a", "a", None, None),
            ("a", "a", Some("c"), Some("c")),
        ];
        for (current, released, remaining, expected) in cases {
            assert_eq!(
                next_representative(current, released, remaining),
                expected.map(str::to_owned)
            );
        }
    }

    #[test]
    fn stored_body_is_reused_only_for_the_same_hash_with_a_live_body() {
        assert!(can_reuse_stored_body(Some("h1"), "h1", true));
        assert!(!can_reuse_stored_body(Some("h1"), "h2", true));
        assert!(!can_reuse_stored_body(None, "h1", true));
        assert!(!can_reuse_stored_body(Some("h1"), "h1", false));
    }
}

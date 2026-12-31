//! The watcher cannot observe writes before it attaches. Only recent metadata
//! changes warrant a recovery scan; pre-existing offline edits remain on the
//! regular reconciliation schedule.
#[cfg(any(unix, test))]
use std::time::UNIX_EPOCH;
use std::{
    fs::Metadata,
    time::{Duration, SystemTime},
};

// Filesystem timestamps can be coarser than the wall clock used at startup.
const TIMESTAMP_SLOP: Duration = Duration::from_millis(10);

pub(super) fn changed_during_startup(started: SystemTime, metadata: &Metadata) -> bool {
    #[cfg(unix)]
    let changed = {
        use std::os::unix::fs::MetadataExt;
        // ctime also catches in-place changes with a restored mtime.
        u64::try_from(metadata.ctime()).ok().and_then(|secs| {
            UNIX_EPOCH.checked_add(Duration::new(secs, metadata.ctime_nsec() as u32))
        })
    };
    #[cfg(not(unix))]
    let changed = metadata.modified().ok();
    within_startup_window(started, changed)
}

fn within_startup_window(started: SystemTime, changed: Option<SystemTime>) -> bool {
    let earliest = started.checked_sub(TIMESTAMP_SLOP).unwrap_or(started);
    changed.is_some_and(|changed| changed >= earliest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_recent_changes_request_startup_recovery() {
        let started = UNIX_EPOCH + Duration::from_secs(10);
        for (changed, expected) in [
            (None, false),
            (Some(9_989), false),
            (Some(9_990), true),
            (Some(10_000), true),
            (Some(10_001), true),
        ] {
            assert_eq!(
                within_startup_window(
                    started,
                    changed.map(|ms| UNIX_EPOCH + Duration::from_millis(ms))
                ),
                expected
            );
        }
    }
}

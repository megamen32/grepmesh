//! The watcher cannot observe writes before it attaches. Only recent metadata
//! changes warrant a recovery scan; pre-existing offline edits remain on the
//! regular reconciliation schedule.
use std::{
    fs::Metadata,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

// Filesystem timestamps can be coarser than the wall clock used at startup.
const TIMESTAMP_SLOP: Duration = Duration::from_millis(10);
const FAT_TIMESTAMP_TICK: Duration = Duration::from_secs(2);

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
    changed.is_some_and(|changed| {
        let earliest = started.checked_sub(TIMESTAMP_SLOP).unwrap_or(started);
        // FAT can round ctime down to an even whole second. Treat an aligned
        // timestamp as a possible coarse tick, without expanding the window
        // for subsecond timestamps or issuing a filesystem probe per path.
        let coarse = changed.duration_since(UNIX_EPOCH).is_ok_and(|stamp| {
            stamp.subsec_nanos() == 0
                && stamp.as_secs().is_multiple_of(FAT_TIMESTAMP_TICK.as_secs())
        });
        changed >= earliest
            || (coarse
                && changed
                    .checked_add(FAT_TIMESTAMP_TICK)
                    .is_some_and(|end| end > started))
    })
}

/// Only an uninitialized guard for a persistent index needs an audit read.
/// Keep this separate so the worker never takes an unnecessary snapshot lock.
pub(super) fn activity_guard_pending(initialized: bool, persistent: bool) -> bool {
    !initialized && persistent
}

/// Publish a pending guard only after the durable startup audit was acknowledged.
pub(super) fn publish_activity_guard(pending: bool, audit_finished: bool) -> bool {
    pending && audit_finished
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn activity_guard_publication_waits_for_the_durable_ack() {
        for (initialized, persistent, audit_finished, pending, publish) in [
            (false, false, false, false, false),
            (false, false, true, false, false),
            (false, true, false, true, false),
            (false, true, true, true, true),
            (true, false, false, false, false),
            (true, false, true, false, false),
            (true, true, false, false, false),
            (true, true, true, false, false),
        ] {
            let observed_pending = activity_guard_pending(initialized, persistent);
            assert_eq!(observed_pending, pending);
            assert_eq!(
                publish_activity_guard(observed_pending, audit_finished),
                publish
            );
        }
    }

    #[test]
    fn only_recent_changes_request_startup_recovery() {
        let timestamp = |ms| UNIX_EPOCH + Duration::from_millis(ms);
        for (started, changed, expected) in [
            (10_000, None, false),
            (10_000, Some(9_989), false),
            (10_000, Some(9_990), true),
            (10_000, Some(10_000), true),
            (10_000, Some(10_001), true),
            (11_900, Some(10_000), true),
            (11_900, Some(10_001), false),
            (11_900, Some(8_000), false),
            (12_000, Some(10_000), false),
        ] {
            assert_eq!(
                within_startup_window(timestamp(started), changed.map(timestamp)),
                expected,
                "startup={started}, change={changed:?}",
            );
        }
    }
}

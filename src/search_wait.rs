//! Pure decisions about a search that is not finished yet: how long to wait, whom to stop
//! waiting for, and what to tell the caller.

use crate::backend::{HostSearchState, PerHostStatus};
use std::collections::{BTreeMap, BTreeSet};

/// How long an answer with nothing found yet is held back. The first indexed hit ends the wait
/// at once, so only a search that would otherwise answer "nothing so far" uses it up.
pub(crate) const DEFAULT_SEARCH_WAIT_MS: u64 = 20_000;

/// Many agents read `results: []` as "not found" and stop, so say what to call next.
pub(crate) fn running_message(job_id: &str, found: usize) -> String {
    let so_far = if found == 0 {
        "Nothing found YET, this is not a final answer.".to_owned()
    } else {
        format!("{found} places so far, there may be more.")
    };
    format!(
        "Search is still running. {so_far} Call the tool search_status with job_id={job_id} and \
         the returned cursor until state is no longer running. Поиск ещё идёт: вызовите \
         search_status с этим job_id."
    )
}

/// A finished search whose places did not all fit in this answer.
pub(crate) fn more_pages_message(job_id: &str, cursor: &str) -> String {
    format!(
        "The search is finished, but there are more places. Call the tool search_status with \
         job_id={job_id} and cursor={cursor}, and go on until no cursor is returned."
    )
}

/// Whether a host has answered. A host that only failed says nothing about how long a search
/// takes, so it must not start the countdown for the others.
pub(crate) fn any_host_answered(
    statuses: &BTreeMap<String, PerHostStatus>,
    pending: &BTreeSet<String>,
) -> bool {
    statuses.iter().any(|(host, status)| {
        !pending.contains(host) && status.state != Some(HostSearchState::Failed)
    })
}

/// Hosts still pending once the grace period after the first answer is over.
pub(crate) fn expired_stragglers(
    pending: &BTreeSet<String>,
    first_done_ms: Option<u64>,
    now_ms: u64,
    grace_ms: u64,
) -> Vec<String> {
    match first_done_ms {
        Some(first) if grace_ms > 0 && now_ms >= first.saturating_add(grace_ms) => {
            pending.iter().cloned().collect()
        }
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pending(hosts: &[&str]) -> BTreeSet<String> {
        hosts.iter().map(|h| h.to_string()).collect()
    }

    #[test]
    fn a_running_search_names_the_next_call() {
        let nothing = running_message("job-1", 0);
        assert!(nothing.contains("search_status") && nothing.contains("job_id=job-1"));
        assert!(nothing.contains("not a final answer"), "{nothing}");
        assert!(running_message("job-1", 7).contains("7 places so far"));
    }

    #[test]
    fn a_finished_search_with_more_places_names_the_next_page() {
        let message = more_pages_message("job-1", "page-2");
        assert!(message.contains("job_id=job-1") && message.contains("cursor=page-2"));
    }

    #[test]
    fn a_failed_host_does_not_start_the_countdown() {
        let status = |host: &str, status: PerHostStatus| (host.to_owned(), status);
        let waiting = pending(&["slow"]);
        let failed = status("off", PerHostStatus::failed("off", "refused"));
        assert!(!any_host_answered(
            &BTreeMap::from([failed.clone()]),
            &waiting
        ));
        let running = status("slow", PerHostStatus::complete("slow"));
        assert!(!any_host_answered(&BTreeMap::from([running]), &waiting));
        for answered in [
            PerHostStatus::complete("fast"),
            PerHostStatus::partial("fast", "one lane timed out"),
        ] {
            let statuses = BTreeMap::from([failed.clone(), status("fast", answered)]);
            assert!(any_host_answered(&statuses, &waiting));
        }
    }

    #[test]
    fn no_straggler_before_any_host_finishes_or_within_grace() {
        let p = pending(&["mac"]);
        assert!(expired_stragglers(&p, None, 99_000, 20_000).is_empty());
        assert!(expired_stragglers(&p, Some(1_000), 20_999, 20_000).is_empty());
    }

    #[test]
    fn pending_hosts_become_stragglers_after_grace() {
        let p = pending(&["mac", "x"]);
        assert_eq!(
            expired_stragglers(&p, Some(1_000), 21_000, 20_000),
            vec!["mac", "x"]
        );
    }

    #[test]
    fn zero_grace_disables_the_policy() {
        assert!(expired_stragglers(&pending(&["mac"]), Some(0), u64::MAX, 0).is_empty());
    }
}

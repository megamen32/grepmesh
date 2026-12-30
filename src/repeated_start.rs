//! A search asked for twice because its first answer was lost runs once.
use crate::mcp::SearchArgs;
use std::{
    hash::{DefaultHasher, Hash, Hasher},
    time::{Duration, Instant},
};

/// A caller that lost an answer asks again within seconds.
const REMEMBERED: Duration = Duration::from_secs(60);

/// Ids made by `request_id` end in 16 random bytes. A caller's own short id
/// could be guessed, and would open another caller's search.
fn unguessable(id: &str) -> bool {
    id.rsplit('-')
        .next()
        .is_some_and(|tail| tail.len() == 32 && tail.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// What makes two requests the same one. The typed text is not kept.
fn mark(args: &SearchArgs) -> Option<u64> {
    let id = args.request_id.as_ref().filter(|id| unguessable(id))?;
    let mut hasher = DefaultHasher::new();
    (id, format!("{args:?}")).hash(&mut hasher);
    Some(hasher.finish())
}

#[derive(Default)]
pub(crate) struct RecentStarts(Vec<(u64, String, Instant)>);

impl RecentStarts {
    /// The job that already answers this request, if it is still kept.
    pub(crate) fn find(
        &mut self,
        args: &SearchArgs,
        now: Instant,
        kept: impl Fn(&str) -> bool,
    ) -> Option<String> {
        self.0
            .retain(|(_, job, at)| now.duration_since(*at) < REMEMBERED && kept(job));
        let mark = mark(args)?;
        let (_, job, _) = self.0.iter().find(|(seen, _, _)| *seen == mark)?;
        Some(job.clone())
    }

    pub(crate) fn remember(&mut self, args: &SearchArgs, job_id: &str, now: Instant) {
        self.0
            .extend(mark(args).map(|mark| (mark, job_id.to_owned(), now)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        backend::LocalBackend, config::LimitsConfig, jobs::SearchJobs, mcp::MeshService,
        topology::Topology,
    };
    use serde_json::json;

    const A: &str = "mac-0123456789abcdef0123456789abcdef";
    const B: &str = "mac-0123456789abcdef0123456789abcde0";

    fn args(id: Option<&str>, query: &str) -> SearchArgs {
        serde_json::from_value(json!({"request_id": id, "query": query})).unwrap()
    }

    #[test]
    fn only_the_same_request_soon_after_gets_the_same_job() {
        let (start, later) = (Instant::now(), Duration::from_secs);
        let same = || args(Some(A), "cedar");
        for (name, first, second, after, kept, expected) in [
            ("asked again", same(), same(), 5, true, Some("job")),
            ("job dropped", same(), same(), 5, false, None),
            ("another id", same(), args(Some(B), "cedar"), 5, true, None),
            ("another text", same(), args(Some(A), "oak"), 5, true, None),
            ("no id", same(), args(None, "cedar"), 5, true, None),
            ("much later", same(), same(), 60, true, None),
            (
                "an id anyone can guess",
                args(Some("1"), "cedar"),
                args(Some("1"), "cedar"),
                5,
                true,
                None,
            ),
        ] {
            let mut recent = RecentStarts::default();
            recent.remember(&first, "job", start);
            let job = recent.find(&second, start + later(after), |_| kept);
            assert_eq!(job.as_deref(), expected, "{name}");
        }
    }

    #[tokio::test]
    async fn a_start_that_failed_is_not_taken_for_a_running_search() {
        let (files, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let jobs = SearchJobs::persistent(store.path().into(), &LimitsConfig::default()).unwrap();
        let service = || {
            let local = LocalBackend::new("mac", files.path(), Default::default());
            MeshService::new(local, Topology::new("mac", vec![]))
        };
        let folder = store.path().join(".grepmesh-jobs");
        std::fs::remove_dir_all(&folder).unwrap();
        assert!(jobs.start(service(), args(Some(A), "cedar")).is_err());
        assert_eq!(jobs.count(), 0);

        std::fs::create_dir(&folder).unwrap();
        let first = jobs.start(service(), args(Some(A), "cedar")).unwrap();
        let again = jobs.start(service(), args(Some(A), "cedar")).unwrap();
        assert_eq!((first, jobs.count()), (again, 1));
    }

    #[tokio::test]
    async fn a_search_that_cannot_be_saved_leaves_no_job_behind() {
        let (files, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let limits = LimitsConfig {
            search_job_max_bytes: 0,
            ..Default::default()
        };
        let jobs = SearchJobs::persistent(store.path().into(), &limits).unwrap();
        let too_long_to_save = "m".repeat(5_000);
        let local = LocalBackend::new(&too_long_to_save, files.path(), Default::default());
        let service = MeshService::new(local, Topology::new(&too_long_to_save, vec![]));
        for _ in 0..2 {
            assert!(jobs.start(service.clone(), args(Some(A), "cedar")).is_err());
            assert_eq!(jobs.count(), 0);
        }
    }
}

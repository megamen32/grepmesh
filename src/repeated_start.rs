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
    /// The job that already answers this request, or `None` after noting that
    /// `job_id` does.
    pub(crate) fn claim(
        &mut self,
        args: &SearchArgs,
        job_id: &str,
        now: Instant,
    ) -> Option<String> {
        self.0
            .retain(|(_, _, at)| now.duration_since(*at) < REMEMBERED);
        let mark = mark(args)?;
        if let Some((_, job, _)) = self.0.iter().find(|(seen, _, _)| *seen == mark) {
            return Some(job.clone());
        }
        self.0.push((mark, job_id.to_owned(), now));
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_the_same_request_soon_after_gets_the_same_job() {
        let args = |id: Option<&str>, query: &str| -> SearchArgs {
            serde_json::from_value(json!({"request_id": id, "query": query})).unwrap()
        };
        let a = "mac-0123456789abcdef0123456789abcdef";
        let b = "mac-0123456789abcdef0123456789abcde0";
        let (start, later) = (Instant::now(), Duration::from_secs);
        for (name, second, after, expected) in [
            (
                "asked again",
                args(Some(a), "cedar"),
                later(5),
                Some("first"),
            ),
            ("another id", args(Some(b), "cedar"), later(5), None),
            ("another text", args(Some(a), "oak"), later(5), None),
            ("no id", args(None, "cedar"), later(5), None),
            ("much later", args(Some(a), "cedar"), later(60), None),
        ] {
            let mut recent = RecentStarts::default();
            assert_eq!(recent.claim(&args(Some(a), "cedar"), "first", start), None);
            let job = recent.claim(&second, "second", start + after);
            assert_eq!(job.as_deref(), expected, "{name}");
        }
        let mut recent = RecentStarts::default();
        for _ in 0..2 {
            let short_id = recent.claim(&args(Some("1"), "cedar"), "first", start);
            assert_eq!(short_id, None);
        }
    }
}

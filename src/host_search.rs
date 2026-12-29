//! The question a search job sends to one host. Pure: the job's question, the
//! host and the job's result limit go in, the per-host question comes out.
use crate::mcp::{HostsInput, SearchArgs};

/// Each host gets its own mesh request id (a shared id is rejected by the
/// request-loop guard) and stops at the job's own result limit: the merge keeps
/// at most `limit` places anyway, so a host that scans past it only adds
/// latency and response bytes before the first result can be shown.
pub(crate) fn host_search_args(args: &SearchArgs, target: &str, limit: usize) -> SearchArgs {
    let mut host_args = args.clone();
    host_args.hosts = Some(HostsInput::One(target.to_owned()));
    host_args.limit = Some(limit);
    host_args.request_id = None;
    host_args.origin_host = None;
    host_args.hop_count = None;
    host_args.verbose = true;
    host_args
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn args(value: serde_json::Value) -> SearchArgs {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn every_host_stops_at_the_job_limit_with_its_own_request() {
        let cases = [
            (json!({"query":"cedar"}), 64),
            (json!({"query":"cedar", "limit": 500}), 200),
            (
                json!({"query":"cedar", "limit": 10, "request_id":"r", "origin_host":"a",
                       "hop_count": 2, "hosts":"all"}),
                10,
            ),
        ];
        for (input, limit) in cases {
            let asked = args(input);
            let host = host_search_args(&asked, "server-88", limit);
            assert_eq!(host.limit, Some(limit));
            assert!(matches!(&host.hosts, Some(HostsInput::One(h)) if h == "server-88"));
            assert!(host.request_id.is_none() && host.origin_host.is_none());
            assert!(host.hop_count.is_none() && host.verbose);
            assert_eq!(host.query, asked.query);
        }
    }
}

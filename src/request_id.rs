//! Every search on every machine gets an id of its own.
//!
//! mesh-core makes the id from the clock alone. The macOS clock ticks once per microsecond,
//! so searches started together for several machines got one id, and the guard against
//! request loops refused all of them but the first.

use anyhow::Result;
use mesh_core::request::{HostsInput, NormalizedRequest};

fn named(host: &str, random: &[u8]) -> String {
    let hex: String = random.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{host}-{hex}")
}

/// Without random numbers mesh-core's own id is used.
fn fresh(host: &str) -> Option<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).ok()?;
    Some(named(host, &bytes))
}

pub fn normalize_request(
    local_host_id: &str,
    known_hosts: impl IntoIterator<Item = String>,
    hosts: Option<HostsInput>,
    request_id: Option<String>,
    origin_host: Option<String>,
    hop_count: Option<u8>,
) -> Result<NormalizedRequest> {
    mesh_core::request::normalize_request(
        local_host_id,
        known_hosts,
        hosts,
        request_id.or_else(|| fresh(local_host_id)),
        origin_host,
        hop_count,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn id(request_id: Option<&str>) -> String {
        let request_id = request_id.map(str::to_owned);
        normalize_request("mac", [], None, request_id, None, None)
            .unwrap()
            .request_id
    }

    #[test]
    fn searches_started_at_the_same_moment_have_different_ids() {
        let ids: Vec<String> = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| (0..20_000).map(|_| id(None)).collect::<Vec<_>>()))
                .collect();
            threads
                .into_iter()
                .flat_map(|t| t.join().unwrap())
                .collect()
        });
        assert_eq!(ids.iter().collect::<HashSet<_>>().len(), ids.len());
    }

    #[test]
    fn the_id_of_the_caller_is_kept() {
        assert_eq!(id(Some("from-a-peer")), "from-a-peer");
    }

    #[test]
    fn the_id_names_the_machine() {
        assert_eq!(named("mac", &[0, 0xab]), "mac-00ab");
    }
}

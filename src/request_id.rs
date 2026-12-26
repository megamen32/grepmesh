//! Every search on every machine gets an id of its own.
//!
//! mesh-core makes the id from the clock alone. The macOS clock ticks once per microsecond,
//! so searches started together for several machines got one id, and the guard against
//! request loops refused all of them but the first.

use anyhow::Result;
use mesh_core::request::{HostsInput, NormalizedRequest};

/// The caller's id stays. Without random numbers mesh-core's own id is used.
fn choose_id(host: &str, given: Option<String>, random: Option<[u8; 16]>) -> Option<String> {
    given.or_else(|| {
        let hex: String = random?.iter().map(|byte| format!("{byte:02x}")).collect();
        Some(format!("{host}-{hex}"))
    })
}

fn random_bytes() -> Option<[u8; 16]> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).ok().map(|()| bytes)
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
        choose_id(local_host_id, request_id, random_bytes()),
        origin_host,
        hop_count,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn id() -> String {
        normalize_request("mac", [], None, None, None, None)
            .unwrap()
            .request_id
    }

    #[test]
    fn searches_started_at_the_same_moment_have_different_ids() {
        let ids: Vec<String> = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| (0..20_000).map(|_| id()).collect::<Vec<_>>()))
                .collect();
            threads
                .into_iter()
                .flat_map(|t| t.join().unwrap())
                .collect()
        });
        assert_eq!(ids.iter().collect::<HashSet<_>>().len(), ids.len());
    }

    #[test]
    fn the_id_is_the_callers_or_random_or_left_to_mesh_core() {
        let random = Some([0xab; 16]);
        let own = Some(format!("mac-{}", "ab".repeat(16)));
        let given = || Some("from-a-peer".to_owned());
        assert_eq!(choose_id("mac", given(), random), given());
        assert_eq!(choose_id("mac", given(), None), given());
        assert_eq!(choose_id("mac", None, random), own);
        assert_eq!(choose_id("mac", None, None), None);
    }
}

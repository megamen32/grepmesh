//! Which machines are reached through meshd. A machine keeps its route through
//! a short fault: the pinned address behind it may not work at all.
use crate::topology::PeerConfig;
use serde_json::Value;
use std::{cmp::Reverse, collections::BTreeMap};

/// Greetings missed in a row after which the route is given up.
const GIVEN_UP_AFTER: u32 = 3;

/// Machine id to the greetings it missed in a row.
pub(crate) type Routes = BTreeMap<String, u32>;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Greeting {
    Same,
    /// The id answers under another name than the one it was granted.
    Other,
    Missed,
}

/// What the answer to a greeting says about the machine granted as `name`.
pub(crate) fn greeting(answer: Option<&Value>, name: &str) -> Greeting {
    match answer {
        None => Greeting::Missed,
        Some(answer) if answer["host"] == name => Greeting::Same,
        Some(_) => Greeting::Other,
    }
}

/// The routes after one round of greetings. A machine meshd no longer lists has none.
pub(crate) fn next_routes(
    before: &Routes,
    greetings: impl IntoIterator<Item = (String, Greeting)>,
) -> Routes {
    greetings
        .into_iter()
        .filter_map(|(id, greeting)| {
            let missed = match greeting {
                Greeting::Same => 0,
                Greeting::Other => return None,
                Greeting::Missed => before.get(&id)? + 1,
            };
            (missed < GIVEN_UP_AFTER).then_some((id, missed))
        })
        .collect()
}

/// The pinned machines, with a meshd address for each that has a route. A machine
/// granted under two ids gets the one that missed fewer greetings.
pub(crate) fn with_routes(
    pinned: &[PeerConfig],
    routes: &Routes,
    names: &BTreeMap<String, String>,
) -> Vec<PeerConfig> {
    let mut by_missed: Vec<_> = routes.iter().collect();
    by_missed.sort_by_key(|(_, missed)| Reverse(**missed));
    let routed: BTreeMap<&String, String> = by_missed
        .into_iter()
        .filter_map(|(id, _)| Some((names.get(id)?, format!("meshd://{id}"))))
        .collect();
    pinned
        .iter()
        .filter(|peer| !routed.contains_key(&peer.host_id))
        .cloned()
        .chain(routed.iter().map(|(name, url)| PeerConfig {
            host_id: (*name).clone(),
            local_url: url.clone(),
            routable_url: url.clone(),
            gptadmin_proxy_url: None,
            gptadmin_relay_url: None,
        }))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn after(before: Option<u32>, greeting: Greeting) -> Option<u32> {
        let before = before.map(|missed| ("b".to_owned(), missed));
        next_routes(&before.into_iter().collect(), [("b".into(), greeting)])
            .get("b")
            .copied()
    }

    #[test]
    fn a_greeting_counts_as_missed_only_without_an_answer() {
        let answer = |host: &str| Some(serde_json::json!({"host": host}));
        for (answer, expected) in [
            (None, Greeting::Missed),
            (answer("B"), Greeting::Same),
            (answer("C"), Greeting::Other),
            (Some(Value::Null), Greeting::Other),
        ] {
            assert_eq!(greeting(answer.as_ref(), "B"), expected, "{answer:?}");
        }
    }

    #[test]
    fn a_route_outlives_two_missed_greetings() {
        for (before, greeting, expected) in [
            (None, Greeting::Same, Some(0)),
            (Some(2), Greeting::Same, Some(0)),
            (Some(0), Greeting::Missed, Some(1)),
            (Some(1), Greeting::Missed, Some(2)),
            (Some(2), Greeting::Missed, None),
            (None, Greeting::Missed, None),
            (Some(0), Greeting::Other, None),
        ] {
            assert_eq!(after(before, greeting), expected, "{before:?} {greeting:?}");
        }
    }

    #[test]
    fn a_machine_that_is_no_longer_listed_loses_its_route() {
        let before = Routes::from([("b".to_owned(), 0)]);
        assert!(next_routes(&before, []).is_empty());
    }

    #[test]
    fn a_route_replaces_only_the_address_of_its_machine() {
        let peer = |host: &str| PeerConfig {
            host_id: host.into(),
            local_url: "http://pinned".into(),
            routable_url: "http://pinned".into(),
            gptadmin_proxy_url: None,
            gptadmin_relay_url: None,
        };
        let names = BTreeMap::from([("id-b".to_owned(), "B".to_owned())]);
        let routes = Routes::from([("id-b".to_owned(), 1), ("unnamed".to_owned(), 0)]);
        let found: Vec<_> = with_routes(&[peer("B"), peer("C")], &routes, &names)
            .into_iter()
            .map(|p| (p.host_id, p.local_url))
            .collect();
        let expected = [("C", "http://pinned"), ("B", "meshd://id-b")];
        assert_eq!(found, expected.map(|(h, u)| (h.to_owned(), u.to_owned())));
    }

    #[test]
    fn of_two_ids_of_a_machine_the_answering_one_is_used() {
        let names = ["old", "new"].map(|id| (id.to_owned(), "B".to_owned()));
        for (old, new, expected) in [(1, 0, "meshd://new"), (0, 2, "meshd://old")] {
            let routes = Routes::from([("old".to_owned(), old), ("new".to_owned(), new)]);
            let found = with_routes(&[], &routes, &names.clone().into());
            let urls: Vec<_> = found.iter().map(|p| p.local_url.as_str()).collect();
            assert_eq!(urls, [expected]);
        }
    }
}

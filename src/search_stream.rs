//! A search answers one MCP call piece by piece: places go out as progress notifications
//! while slower machines are still looking, and the response carries everything.
//!
//! Used for clients that accept an event stream and sent a progress token; others keep the
//! job and polling envelope.

use serde_json::{json, Value};
use std::{collections::BTreeSet, time::Duration};

/// The whole answer must fit the usual one-minute tool timeout of a client.
const DEFAULT_WAIT: Duration = Duration::from_secs(45);
/// Places written out in one notification; the machine-readable part has all of them.
const SHOWN_PLACES: usize = 10;
const SHOWN_TEXT_CHARS: usize = 160;

/// How long to keep the stream open, or none if this call is not a search to stream.
pub(crate) fn stream_wait(payload: &Value) -> Option<Duration> {
    let params = &payload["params"];
    let search = payload["method"] == "tools/call"
        && payload.get("id").is_some()
        && params["name"]
            .as_str()
            .is_some_and(crate::tasks::is_task_tool)
        && !crate::tasks::client_supports_tasks(params);
    match params["arguments"]["wait_ms"].as_u64() {
        _ if !search => None,
        Some(0) => None,
        Some(ms) => Some(Duration::from_millis(ms).max(DEFAULT_WAIT)),
        None => Some(DEFAULT_WAIT),
    }
}

/// What the client has been told already.
#[derive(Debug, Default)]
pub(crate) struct Told {
    places: BTreeSet<String>,
    hosts_done: usize,
    progress: usize,
}

fn place_key(hit: &Value) -> String {
    json!([
        hit["host_id"],
        hit["source_host"],
        hit["path"],
        hit["line_number"]
    ])
    .to_string()
}

fn place_line(hit: &Value) -> String {
    let text: String = hit["text"]
        .as_str()
        .unwrap_or_default()
        .trim()
        .chars()
        .take(SHOWN_TEXT_CHARS)
        .collect();
    let host = hit["source_host"].as_str().or(hit["host_id"].as_str());
    format!(
        "{}:{}:{}: {text}",
        host.unwrap_or("?"),
        hit["path"].as_str().unwrap_or("?"),
        hit["line_number"]
    )
}

/// The next progress notification for a running search, if there is anything new to tell.
pub(crate) fn news(token: &Value, snapshot: &Value, told: Told) -> (Option<Value>, Told) {
    let results = snapshot["results"]
        .as_array()
        .map_or(&[][..], Vec::as_slice);
    let pending: Vec<_> = snapshot["pending_hosts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let hosts_done = snapshot["host_status"].as_array().map_or(0, Vec::len);
    let new: Vec<_> = results
        .iter()
        .filter(|hit| !told.places.contains(&place_key(hit)))
        .collect();
    if new.is_empty() && hosts_done <= told.hosts_done {
        return (None, told);
    }
    let progress = told.progress + 1;
    let waiting = match pending.is_empty() {
        true => String::new(),
        false => format!("; still searching {}", pending.join(", ")),
    };
    let message = std::iter::once(format!("{} places found{waiting}", results.len()))
        .chain(new.iter().take(SHOWN_PLACES).map(|hit| place_line(hit)))
        .collect::<Vec<_>>()
        .join("\n");
    let notification = json!({
        "jsonrpc": "2.0",
        "method": "notifications/progress",
        "params": {
            "progressToken": token,
            "progress": progress,
            "message": message,
            "_meta": {"grepmesh/partial": {"results": new, "pending_hosts": pending}},
        }
    });
    let places = new.iter().map(|hit| place_key(hit)).collect::<Vec<_>>();
    let told = Told {
        places: told.places.into_iter().chain(places).collect(),
        hosts_done,
        progress,
    };
    (Some(notification), told)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(name: &str, arguments: Value) -> Value {
        json!({"id": 1, "method": "tools/call", "params": {"name": name, "arguments": arguments}})
    }

    #[test]
    fn only_a_foreground_search_is_streamed() {
        let wait = |arguments| stream_wait(&call("search", arguments));
        assert_eq!(wait(json!({"query": "x"})), Some(DEFAULT_WAIT));
        assert_eq!(wait(json!({"wait_ms": 500})), Some(DEFAULT_WAIT));
        assert_eq!(
            wait(json!({"wait_ms": 50_000})),
            Some(Duration::from_secs(50))
        );
        assert_eq!(wait(json!({"wait_ms": 0})), None);
        assert_eq!(stream_wait(&call("read_text", json!({}))), None);
        assert_eq!(stream_wait(&json!({"id": 1, "method": "tools/list"})), None);
    }

    #[test]
    fn each_place_is_told_once_while_hosts_finish() {
        let hit = |path: &str| json!({"host_id": "a", "path": path, "line_number": 3, "text": "  x = 1 "});
        let state = |hits: Vec<Value>, done: Value, pending: Value| json!({"results": hits, "host_status": done, "pending_hosts": pending});
        let token = json!("t");

        let first = state(vec![hit("/1")], json!([]), json!(["a", "b"]));
        let (told_first, told) = news(&token, &first, Told::default());
        let params = &told_first.unwrap()["params"];
        assert_eq!(params["progress"], 1);
        assert_eq!(params["progressToken"], "t");
        assert_eq!(
            params["message"],
            "1 places found; still searching a, b\na:/1:3: x = 1"
        );

        let (nothing, told) = news(&token, &first, told);
        assert!(nothing.is_none());

        // An indexed hit may be put before the one already told.
        let second = state(vec![hit("/0"), hit("/1")], json!([{}]), json!(["b"]));
        let (second, told) = news(&token, &second, told);
        let params = &second.unwrap()["params"];
        assert_eq!(params["progress"], 2);
        let partial = &params["_meta"]["grepmesh/partial"];
        assert_eq!(partial["results"], json!([hit("/0")]));
        assert_eq!(partial["pending_hosts"], json!(["b"]));

        // A machine that found nothing is news too.
        let third = state(vec![hit("/0"), hit("/1")], json!([{}, {}]), json!([]));
        let (third, _) = news(&token, &third, told);
        assert_eq!(third.unwrap()["params"]["message"], "2 places found");
    }
}

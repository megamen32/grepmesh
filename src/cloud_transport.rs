//! Explicit server-owned adapters for the existing private cloud ACL wire contract.
use anyhow::{anyhow, Context, Result};
use base64::Engine;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, time::Duration};

/// The full archive answers from cloud storage: it needs longer than a live host.
#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct Route {
    url: String,
    secret_env: String,
    /// Folders of the archived hosts that this server may search and read.
    /// The policy is signed here, never taken from a caller.
    #[serde(default)]
    read_roots: Vec<String>,
}

impl Route {
    pub(crate) fn covers(&self, path: &std::path::Path) -> bool {
        self.read_roots.iter().any(|root| path.starts_with(root))
    }

    pub(crate) fn as_peer(&self, host_id: &str) -> crate::topology::PeerConfig {
        crate::topology::PeerConfig {
            host_id: host_id.to_owned(),
            local_url: self.url.clone(),
            routable_url: self.url.clone(),
            gptadmin_proxy_url: None,
            gptadmin_relay_url: None,
        }
    }
}

pub(crate) type Routes = BTreeMap<String, Route>;

const ROUTES_ENV: &str = "GREPMESH_CLOUD_SIGNED_ROUTES";
/// An archive answer is trimmed to the caller's limit after merging with other hosts.
const MAX_SEARCH_RESPONSE: usize = 4 * 1024 * 1024;

/// Archives this server can sign for. A broken entry only costs that archive.
pub(crate) fn routes_from_env() -> Routes {
    let Ok(raw) = std::env::var(ROUTES_ENV) else {
        return Routes::new();
    };
    let (routes, problems) = usable_routes(&raw);
    for problem in problems {
        tracing::warn!("cloud archive not connected: {problem}");
    }
    routes
}

fn usable_routes(raw: &str) -> (Routes, Vec<String>) {
    let entries: BTreeMap<String, Value> = match serde_json::from_str(raw) {
        Ok(entries) => entries,
        Err(error) => {
            return (
                Routes::new(),
                vec![format!("invalid {ROUTES_ENV}: {error}")],
            )
        }
    };
    let mut routes = Routes::new();
    let mut problems = Vec::new();
    for (host, entry) in entries {
        match serde_json::from_value::<Route>(entry) {
            Err(error) => problems.push(format!("{host}: {error}")),
            Ok(route) if !valid_read_roots(&route.read_roots) => problems.push(format!(
                "{host}: read_roots must list absolute folders below /"
            )),
            Ok(route) => {
                routes.insert(host, route);
            }
        }
    }
    (routes, problems)
}

/// The reader refuses the filesystem root and device tree, so refuse them here too.
fn valid_read_roots(roots: &[String]) -> bool {
    !roots.is_empty()
        && roots.iter().all(|root| {
            root.starts_with('/')
                && root != "/"
                && root != "/dev"
                && !root.starts_with("/dev/")
                && !root.ends_with('/')
                && !root.contains("//")
                && !root.split('/').any(|part| part == ".." || part == ".")
        })
}

/// The read policy for one request to an archive.
fn read_policy(host: &str, route: &Route, arguments: &Value) -> Value {
    let hash = |value: &Value| format!("{:x}", Sha256::digest(value.to_string()));
    json!({
        "version": 1,
        "profile_id": "grepmesh-owner",
        "profile_version": 1,
        "roots_digest": hash(&json!(route.read_roots)),
        "job_id": arguments["request_id"].as_str().filter(|id| !id.is_empty()).unwrap_or("grepmesh"),
        "target": host,
        "tool": "mcp_call",
        "args_sha256": hash(arguments),
        "read_roots": route.read_roots,
    })
}

pub(crate) async fn call(
    host: &str,
    route: &Route,
    tool: &str,
    arguments: Value,
    limit: usize,
    timeout_ms: u64,
) -> Result<Value> {
    let (arguments, limit) = prepare(host, route, tool, arguments, limit);
    call_route(route, tool, arguments, limit, timeout_ms).await
}

/// The arguments and response bound to send: content gets a read policy unless
/// the caller already carries one, and a page of hits may be larger than a file.
fn prepare(
    host: &str,
    route: &Route,
    tool: &str,
    mut arguments: Value,
    limit: usize,
) -> (Value, usize) {
    let reads_content = !matches!(tool, "list_locations" | "search_status");
    if reads_content && arguments["filesystem_acl"].is_null() {
        arguments["filesystem_acl"] = read_policy(host, route, &arguments);
    }
    let limit = match tool {
        "search" | "search_text" | "find_paths" => limit.max(MAX_SEARCH_RESPONSE),
        _ => limit,
    };
    (arguments, limit)
}

async fn call_route(
    route: &Route,
    tool: &str,
    arguments: Value,
    limit: usize,
    timeout_ms: u64,
) -> Result<Value> {
    let started = std::time::Instant::now();
    match call_route_once(route, tool, arguments.clone(), limit, timeout_ms).await {
        Err(error)
            if tool == "read_text"
                && arguments
                    .get("start_line")
                    .and_then(Value::as_u64)
                    .unwrap_or(1)
                    == 1
                && error.to_string() == "signed cloud response exceeds limit"
                && limit >= 8192 =>
        {
            // A line window is not a byte bound (JSONL may contain one huge line).
            // Retry only this idempotent read with the reader's existing prefix API.
            let byte_limit = (limit / 16).min(64 * 1024);
            let mut prefix_args = arguments.clone();
            let object = prefix_args
                .as_object_mut()
                .context("cloud arguments must be an object")?;
            object.remove("start_line");
            object.remove("end_line");
            object.insert("byte_offset".into(), json!(0));
            object.insert("byte_limit".into(), json!(byte_limit));
            let remaining = timeout_ms.saturating_sub(started.elapsed().as_millis() as u64);
            anyhow::ensure!(remaining > 0, "signed cloud read deadline exceeded");
            let result = call_route_once(route, tool, prefix_args, limit, remaining).await?;
            bounded_prefix_result(result, &arguments, byte_limit, limit)
        }
        result => result,
    }
}

fn bounded_prefix_result(
    result: Value,
    arguments: &Value,
    byte_limit: usize,
    limit: usize,
) -> Result<Value> {
    let mut data = crate::mcp::decode_tool_result::<Value>(result)?;
    anyhow::ensure!(
        data.get("path") == arguments.get("path")
            && arguments
                .get("source_host")
                .filter(|v| !v.is_null())
                .is_none_or(|v| data.get("source_host") == Some(v))
            && data.get("byte_offset").and_then(Value::as_u64) == Some(0),
        "cloud prefix identity mismatch"
    );
    let encoded = data
        .get("data_base64")
        .and_then(Value::as_str)
        .context("missing cloud prefix bytes")?;
    anyhow::ensure!(
        encoded.len() <= byte_limit.div_ceil(3) * 4,
        "cloud prefix exceeds byte budget"
    );
    let bytes = base64::engine::general_purpose::STANDARD.decode(encoded)?;
    let hash = format!("{:x}", Sha256::digest(&bytes));
    anyhow::ensure!(
        bytes.len() <= byte_limit
            && data.get("part_sha256").and_then(Value::as_str) == Some(hash.as_str())
            && data.get("next_byte_offset").and_then(Value::as_u64) == Some(bytes.len() as u64),
        "cloud prefix integrity mismatch"
    );
    // The byte endpoint can end within the final UTF-8 codepoint; never invent text.
    let text = match std::str::from_utf8(&bytes) {
        Ok(text) => text,
        Err(error) if error.error_len().is_none() => {
            std::str::from_utf8(&bytes[..error.valid_up_to()])?
        }
        Err(error) => return Err(error.into()),
    };
    let max_lines = arguments
        .get("end_line")
        .and_then(Value::as_u64)
        .unwrap_or(200)
        .min(200) as usize;
    let lines: Vec<Value> = text
        .lines()
        .take(max_lines)
        .enumerate()
        .map(|(i, text)| json!({"line_number":i+1,"text":text}))
        .collect();
    let end_line = lines.len();
    data["start_line"] = json!(1);
    data["end_line"] = json!(end_line);
    data["truncated"] = json!(true);
    data["chunks"] = json!([{"start_line":1,"end_line":end_line,"lines":lines}]);
    data.as_object_mut()
        .context("invalid cloud prefix")?
        .remove("data_base64");
    let response =
        json!({"content":[{"type":"text","text":serde_json::to_string(&data)?}],"isError":false});
    anyhow::ensure!(
        serde_json::to_vec(&response)?.len() <= limit,
        "signed cloud prefix response exceeds limit"
    );
    Ok(response)
}

async fn call_route_once(
    route: &Route,
    tool: &str,
    mut arguments: Value,
    limit: usize,
    timeout_ms: u64,
) -> Result<Value> {
    let url = reqwest::Url::parse(&route.url).context("invalid signed cloud endpoint")?;
    anyhow::ensure!(
        url.scheme() == "http"
            && url.host_str() == Some("127.0.0.1")
            && url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/mcp"
            && url.query().is_none()
            && url.fragment().is_none(),
        "signed cloud endpoint must be an explicit loopback MCP route"
    );
    let args = arguments
        .as_object_mut()
        .context("cloud arguments must be an object")?;
    let policy = args
        .remove("filesystem_acl")
        .filter(|value| !value.is_null());
    // Only the mesh's already validated read policy may authorize content access.
    // Metadata authenticates the existing relay, without inventing a read policy.
    match tool {
        "search" | "search_text" | "read_text" | "find_paths" => {
            crate::mcp::validate_filesystem_acl_value(
                policy.as_ref().ok_or_else(|| {
                    anyhow!("The signed cloud reader requires a verified filesystem ACL. Retry {tool} through a GPTAdmin GrepMesh connection whose profile has explicit read_roots for the requested cloud directory.")
                })?,
            )?;
        }
        "list_locations" | "search_status" => {}
        _ => return Err(anyhow!("unsupported signed cloud operation")),
    }
    args.remove("_meta");
    args.retain(|_, value| !value.is_null());
    let body = serde_json::to_vec(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":tool,"arguments":arguments}}))?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_millis(timeout_ms))
        .build()?;
    let mut request = client
        .post(url)
        .header("Content-Type", "application/json")
        .body(body.clone());
    let secret = std::env::var(&route.secret_env).context("cloud signer is not configured")?;
    anyhow::ensure!(secret.len() >= 32, "cloud signer is too short");
    if let Some(policy) = policy {
        let policy = serde_json::to_string(&policy)?;
        let mut mac =
            Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
        mac.update(&body);
        mac.update(b"\n");
        mac.update(policy.as_bytes());
        let signature = mac
            .finalize()
            .into_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        request = request
            .header("X-GrepMesh-Filesystem-Acl", policy)
            .header("X-GrepMesh-Acl-Signature", signature);
    } else {
        // Domain separation prevents this signature from authorizing content.
        let mut mac =
            Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
        mac.update(b"grepmesh-metadata-v1\n");
        mac.update(&body);
        let signature = mac
            .finalize()
            .into_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        request = request.header("X-GrepMesh-Metadata-Signature", signature);
    }
    let mut response = request
        .send()
        .await
        .map_err(|_| anyhow!("signed cloud transport failed"))?;
    anyhow::ensure!(
        response.status().is_success(),
        "signed cloud HTTP status {}",
        response.status()
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| anyhow!("signed cloud response failed"))?
    {
        anyhow::ensure!(
            bytes.len().saturating_add(chunk.len()) <= limit,
            "signed cloud response exceeds limit"
        );
        bytes.extend_from_slice(&chunk);
    }
    let envelope: Value = serde_json::from_slice(&bytes).context("invalid cloud JSON response")?;
    anyhow::ensure!(envelope.get("error").is_none(), "signed cloud RPC failed");
    envelope
        .get("result")
        .cloned()
        .context("missing cloud result")
}

#[cfg(test)]
mod tests {
    use super::*;
    fn byte_result(bytes: &[u8]) -> Value {
        let data = json!({"path":"/docs/huge.jsonl", "source_host":"server-100", "byte_offset":0,
            "next_byte_offset":bytes.len(), "part_sha256":format!("{:x}", Sha256::digest(bytes)),
            "data_base64":base64::engine::general_purpose::STANDARD.encode(bytes), "eof":false});
        json!({"content":[{"type":"text","text":data.to_string()}],"isError":false})
    }

    #[test]
    fn requests_carry_a_read_policy_and_a_fitting_response_bound() {
        let route = Route {
            url: "http://127.0.0.1:1/mcp".into(),
            secret_env: "X".into(),
            read_roots: vec!["/home/u".into()],
        };
        let big = MAX_SEARCH_RESPONSE;
        // (tool, policy added, response bound for a caller limit of 100)
        for (tool, policy, bound) in [
            ("search", true, big),
            ("search_text", true, big),
            ("find_paths", true, big),
            ("read_text", true, 100),
            ("list_locations", false, 100),
            ("search_status", false, 100),
        ] {
            let (sent, limit) = prepare("archive", &route, tool, json!({"request_id":"r1"}), 100);
            assert_eq!(
                (!sent["filesystem_acl"].is_null(), limit),
                (policy, bound),
                "{tool}"
            );
            if policy {
                let acl = &sent["filesystem_acl"];
                assert_eq!(acl["read_roots"], json!(["/home/u"]));
                assert_eq!(
                    (&acl["job_id"], &acl["target"]),
                    (&json!("r1"), &json!("archive"))
                );
                assert_eq!(acl["version"], 1);
            }
        }
        // A policy the server already set is kept, and a larger limit stays.
        let given = json!({"filesystem_acl":{"read_roots":["/home/u/a"]}});
        let (sent, limit) = prepare("archive", &route, "search", given.clone(), big + 1);
        assert_eq!((sent, limit), (given, big + 1));
    }

    #[test]
    fn oversized_prefix_preserves_verified_source_and_utf8_bounds() {
        let args = json!({"path":"/docs/huge.jsonl","source_host":"server-100","end_line":2});
        let bytes = b"first\nsecond\nthird\xd1";
        let value = bounded_prefix_result(byte_result(bytes), &args, 64, 8192).unwrap();
        let data = crate::mcp::decode_tool_result::<Value>(value).unwrap();
        assert_eq!(data["source_host"], "server-100");
        assert_eq!(data["chunks"][0]["lines"].as_array().unwrap().len(), 2);
        assert_eq!(data["chunks"][0]["lines"][1]["text"], "second");
        assert_eq!(data["truncated"], true);
        assert!(data.get("data_base64").is_none());
    }

    #[test]
    fn oversized_prefix_rejects_wrong_identity_hash_and_budget() {
        let args = json!({"path":"/docs/huge.jsonl","source_host":"server-100"});
        for (key, bad) in [
            ("source_host", json!("server-44")),
            ("path", json!("/other")),
            ("part_sha256", json!("wrong")),
            ("next_byte_offset", json!(99)),
        ] {
            let mut data = crate::mcp::decode_tool_result::<Value>(byte_result(b"ok")).unwrap();
            data[key] = bad;
            let value =
                json!({"content":[{"type":"text","text":data.to_string()}],"isError":false});
            assert!(
                bounded_prefix_result(value, &args, 64, 8192).is_err(),
                "accepted {key}"
            );
        }
        assert!(bounded_prefix_result(byte_result(b"too long"), &args, 2, 8192).is_err());
    }

    #[test]
    fn one_broken_archive_does_not_disconnect_the_others() {
        let good =
            json!({"url":"http://127.0.0.1:1/mcp","secret_env":"S","read_roots":["/home/a"]});
        let mut no_roots = good.clone();
        no_roots.as_object_mut().unwrap().remove("read_roots");
        let raw = json!({"archive":good,"old":no_roots,"odd":7}).to_string();
        let (routes, problems) = usable_routes(&raw);
        assert_eq!(routes.keys().collect::<Vec<_>>(), ["archive"]);
        assert_eq!(problems.len(), 2);
        assert_eq!(usable_routes("{").1.len(), 1);
    }

    #[test]
    fn read_roots_never_reach_the_filesystem_root_or_devices() {
        for (roots, valid) in [
            (vec!["/home/a", "/etc"], true),
            (vec![], false),
            (vec!["/"], false),
            (vec!["/home/a", "/dev"], false),
            (vec!["/dev/sda"], false),
            (vec!["home"], false),
            (vec!["/home/../etc"], false),
            (vec!["/home/"], false),
        ] {
            let roots: Vec<String> = roots.into_iter().map(str::to_owned).collect();
            assert_eq!(valid_read_roots(&roots), valid, "{roots:?}");
        }
    }

    #[tokio::test]
    async fn unsigned_content_and_nonloopback_routes_fail_before_network() {
        let local = Route {
            url: "http://127.0.0.1:1/mcp".into(),
            secret_env: "NO_SECRET_FOR_UNSIGNED_TEST".into(),
            read_roots: vec![],
        };
        for tool in ["search_text", "read_text", "find_paths"] {
            let error = call_route(&local, tool, json!({"path":"/home/allowed"}), 1000, 100)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("verified filesystem ACL"));
        }
        for url in [
            "http://example.com/mcp",
            "http://127.0.0.1/mcp?token=x",
            "http://user@127.0.0.1/mcp",
        ] {
            let route = Route {
                url: url.into(),
                secret_env: "NO_SECRET_FOR_UNSIGNED_TEST".into(),
                read_roots: vec![],
            };
            assert!(call_route(&route, "search_status", json!({}), 1000, 100)
                .await
                .unwrap_err()
                .to_string()
                .contains("loopback"));
        }
    }
}

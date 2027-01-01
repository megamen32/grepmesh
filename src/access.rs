//! Only the local administrator can change the set of MCP credentials.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, io::Write, path::PathBuf, sync::Mutex};

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Profile {
    Reader,
    Owner,
    /// Searches across peers; no file reads, directory browsing, OCR or administration.
    Searcher,
}

#[derive(Serialize, Deserialize)]
struct Client {
    profile: Profile,
    sha256: String,
}
type Clients = BTreeMap<String, Client>;
static WRITER: Mutex<()> = Mutex::new(());

fn load() -> Result<(PathBuf, Clients)> {
    let path = PathBuf::from(
        std::env::var_os("GREPMESH_ACCESS_FILE").context("client management not configured")?,
    );
    ensure!(path.is_absolute(), "expected absolute access file");
    let clients = match fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Clients::new(),
        Err(e) => return Err(e.into()),
    };
    Ok((path, clients))
}

pub fn resolve(headers: &axum::http::HeaderMap) -> Option<Profile> {
    let key = headers
        .get("authorization")?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")?;
    if key.len() < 32 {
        return None;
    }
    let hash = format!("{:x}", Sha256::digest(key));
    load()
        .ok()?
        .1
        .values()
        .find(|c| c.sha256 == hash)
        .map(|c| c.profile)
}

/// Folder cursors enumerate names omitted by the old first-page API. Only a
/// trusted owner or peer can use them until caller-scoped paths are available.
pub fn folder_cursor_allowed(payload: &Value, trusted: bool) -> bool {
    trusted
        || payload["method"] != "tools/call"
        || payload["params"]["name"] != "disk_usage"
        || payload["params"]["arguments"]["cursor"].is_null()
}

/// Whether a searcher may issue this JSON-RPC request. Pure: decides from the payload only.
pub fn searcher_allows(payload: &Value) -> bool {
    const TOOLS: [&str; 6] = [
        "search",
        "search_text",
        "search_status",
        "find_paths",
        "list_locations",
        "disk_usage",
    ];
    match payload["method"].as_str().unwrap_or_default() {
        "initialize" | "ping" | "server/discover" | "tools/list" | "tasks/get" | "tasks/update"
        | "tasks/cancel" => true,
        m if m.starts_with("notifications/") => true,
        "tools/call" => payload["params"]["name"]
            .as_str()
            .is_some_and(|name| TOOLS.contains(&name) && folder_cursor_allowed(payload, false)),
        _ => false,
    }
}

pub fn manage(args: Value) -> Result<Value> {
    let _guard = WRITER
        .lock()
        .map_err(|_| anyhow::anyhow!("access writer unavailable"))?;
    let (path, mut clients) = load()?;
    let action = args["action"].as_str().context("missing action")?;
    if action != "list" {
        let name = args["client"].as_str().context("missing client")?;
        ensure!(
            !name.trim().is_empty() && name.len() <= 96,
            "invalid client name"
        );
        match action {
            "grant" => {
                let client: Client = serde_json::from_value(args.clone())?;
                ensure!(
                    client.sha256.len() == 64
                        && client
                            .sha256
                            .bytes()
                            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
                    "expected lowercase SHA-256 digest"
                );
                ensure!(
                    clients
                        .iter()
                        .all(|(n, c)| n == name || c.sha256 != client.sha256),
                    "credential already assigned"
                );
                clients.insert(name.into(), client);
            }
            "revoke" => {
                clients.remove(name);
            }
            _ => anyhow::bail!("unknown access action"),
        }
        let mut tmp =
            tempfile::NamedTempFile::new_in(path.parent().context("missing access directory")?)?;
        tmp.write_all(&serde_json::to_vec(&clients)?)?;
        tmp.as_file().sync_all()?;
        tmp.persist(path)?;
    }
    Ok(
        json!({"clients":clients.iter().map(|(name,c)|json!({"client":name,"profile":c.profile})).collect::<Vec<_>>()}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(name: &str) -> Value {
        json!({"method": "tools/call", "params": {"name": name}})
    }

    #[test]
    fn searcher_can_search_but_not_read_browse_or_administer() {
        for tool in [
            "search",
            "search_text",
            "search_status",
            "find_paths",
            "disk_usage",
        ] {
            assert!(searcher_allows(&call(tool)), "{tool}");
        }
        for tool in [
            "read_text",
            "list_directory",
            "ocr_extract",
            "access",
            "federated_search",
            "find_duplicates",
        ] {
            assert!(!searcher_allows(&call(tool)), "{tool}");
        }
        assert!(searcher_allows(&json!({
            "method": "tools/call", "params": {"name": "disk_usage", "arguments": {"path": "/"}}
        })));
        assert!(!searcher_allows(&json!({
            "method": "tools/call", "params": {"name": "disk_usage",
                "arguments": {"path": "/", "cursor": "next"}}
        })));
        assert!(!searcher_allows(&json!({"method": "tools/call"})));
        assert!(searcher_allows(&json!({"method": "tasks/get"})));
        assert!(!searcher_allows(&json!({"method": "resources/read"})));
    }

    #[test]
    fn folder_cursors_need_a_trusted_owner_or_peer() {
        let page = json!({
            "method": "tools/call", "params": {"name": "disk_usage",
                "arguments": {"path": "/", "cursor": "next"}}
        });
        assert!(!folder_cursor_allowed(&page, false));
        assert!(folder_cursor_allowed(&page, true));
        assert!(folder_cursor_allowed(&call("disk_usage"), false));
        assert!(folder_cursor_allowed(&call("search"), false));
    }

    #[test]
    fn searcher_profile_roundtrips_as_lowercase() {
        let client: Client =
            serde_json::from_value(json!({"profile": "searcher", "sha256": "0".repeat(64)}))
                .unwrap();
        assert!(matches!(client.profile, Profile::Searcher));
    }
}

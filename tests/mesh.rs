use grepmesh::{
    backend::{HostSearchState, LocalBackend, SearchMode},
    config::AppConfig,
    jobs::SearchJobs,
    mcp::{normalize_request, FindPathsArgs, HostsInput, MeshService, SearchArgs},
    topology::{PeerConfig, Topology},
};
use std::{
    fs,
    io::{Read, Write},
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tempfile::TempDir;

#[test]
fn normalize_wildcard_hop_and_dedup_rules() {
    let req = normalize_request(
        "A",
        vec!["A".to_string(), "B".to_string(), "C".to_string()],
        Some(HostsInput::One("*".into())),
        Some("req-1".into()),
        None,
        Some(0),
    )
    .unwrap();
    assert_eq!(req.hosts, vec!["A", "B", "C"]);

    let req = normalize_request(
        "A",
        vec!["A".to_string(), "B".to_string()],
        Some(HostsInput::Many(vec!["A".into(), "B".into(), "A".into()])),
        None,
        None,
        Some(0),
    )
    .unwrap();
    assert_eq!(req.hosts, vec!["A", "B"]);

    assert!(normalize_request(
        "A",
        vec!["A".into(), "B".into()],
        Some(HostsInput::One("*".into())),
        None,
        None,
        Some(2)
    )
    .is_err());
    assert!(normalize_request(
        "A",
        vec!["A".into(), "B".into()],
        Some(HostsInput::Many(vec!["B".into()])),
        None,
        None,
        Some(1)
    )
    .is_err());
}

#[test]
fn missing_search_job_is_explicitly_expired_without_result_payload() {
    let status = SearchJobs::default()
        .status("opaque-missing-job", None, None)
        .unwrap();
    assert_eq!(status["state"], "expired");
    assert_eq!(status["lost"], true);
    assert!(status.get("results").is_none());
    assert!(status.get("matches").is_none());
    assert!(status["error"]
        .as_str()
        .unwrap()
        .contains("expired or was lost"));
}

#[test]
fn read_text_routes_by_host_and_path() {
    let temp = TempDir::new().unwrap();
    let root = temp.path();
    let path = root.join("note.txt");
    fs::write(&path, "hello\nworld\n").unwrap();
    let backend = grepmesh::backend::LocalBackend::new("A", root, Default::default());
    let chunks = backend.read_text(&path, Some(1), Some(2)).unwrap();
    assert_eq!(chunks[0].lines.len(), 2);
    assert_eq!(chunks[0].lines[0].text, "hello");
}

#[test]
fn browse_lists_configured_locations_and_immediate_safe_entries() {
    let temp = TempDir::new().unwrap();
    let workspace = temp.path().join("workspace");
    fs::create_dir_all(workspace.join("nested")).unwrap();
    fs::create_dir_all(workspace.join("node_modules")).unwrap();
    fs::write(workspace.join("note.txt"), "finder canary\n").unwrap();
    fs::write(
        workspace.join("node_modules").join("hidden.js"),
        "ignored\n",
    )
    .unwrap();

    let mut roots = std::collections::BTreeMap::new();
    roots.insert("workspace".to_string(), vec![workspace.clone()]);
    let backend = LocalBackend::new("A", temp.path(), Default::default()).with_named_roots(roots);

    let locations = backend.list_locations();
    assert!(locations
        .iter()
        .any(|location| location.name == "workspace"
            && location.path == workspace.display().to_string()));

    let entries = backend.list_directory(&workspace).unwrap();
    assert!(entries
        .iter()
        .any(|entry| entry.name == "nested" && entry.kind == "directory"));
    assert!(entries
        .iter()
        .any(|entry| entry.name == "note.txt" && entry.kind == "file" && entry.size == Some(14)));
    assert!(!entries.iter().any(|entry| entry.name == "node_modules"));
    assert!(backend
        .list_directory(&temp.path().join("outside"))
        .is_err());
    assert!(backend
        .list_directory(&workspace.join("node_modules"))
        .is_err());
}

#[tokio::test]
async fn malformed_search_inputs_are_failed_partial_mcp_results() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("config.rs"), "SEARCH_INPUT_TOKEN\n").unwrap();
    let service = MeshService::new(
        LocalBackend::from_config(
            "A",
            root.path(),
            Default::default(),
            std::collections::BTreeMap::new(),
            vec![],
            None,
        ),
        Topology::new("A", vec![]),
    );

    for (request_id, query, mode, path_globs) in [
        ("invalid-regex", "(", SearchMode::Regex, vec![]),
        (
            "invalid-glob",
            "SEARCH_INPUT_TOKEN",
            SearchMode::Literal,
            vec!["[".into()],
        ),
    ] {
        let result = service
            .call_search({
                let mut args: SearchArgs =
                    serde_json::from_value(serde_json::json!({"query":"fixture"})).unwrap();
                args.rank = true;
                args.query = query.into();
                args.verbose = false;
                args.hosts = Some(HostsInput::One("local".into()));
                args.request_id = Some(request_id.into());
                args.origin_host = None;
                args.hop_count = None;
                args.limit = Some(10);
                args.context_lines = Some(0);
                args.mode = mode;
                args.path_globs = path_globs;
                args.roots = vec![];
                args
            })
            .await
            .unwrap();

        assert!(result.partial, "{request_id}");
        assert!(result.data["results"].as_array().unwrap().is_empty());
        let status = result
            .host_status
            .iter()
            .find(|status| status.host_id == "A")
            .unwrap();
        assert!(!status.ok, "{request_id}");
        assert!(status
            .error
            .as_deref()
            .is_some_and(|error| !error.is_empty()));
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn permission_denied_descendants_do_not_fail_a_readable_root() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("visible.txt"), "Name=canary\n").unwrap();
    let private = root.path().join("private");
    fs::create_dir(&private).unwrap();
    fs::write(private.join("hidden.txt"), "Name=hidden\n").unwrap();
    fs::set_permissions(&private, fs::Permissions::from_mode(0o000)).unwrap();
    let service = MeshService::new(
        LocalBackend::from_config(
            "A",
            root.path(),
            Default::default(),
            std::collections::BTreeMap::new(),
            vec![],
            None,
        ),
        Topology::new("A", vec![]),
    );
    let result = service
        .call_search({
            let mut args: SearchArgs =
                serde_json::from_value(serde_json::json!({"query":"fixture"})).unwrap();
            args.rank = true;
            args.query = "Name".into();
            args.verbose = false;
            args.hosts = Some(HostsInput::One("local".into()));
            args.request_id = Some("permission-partial".into());
            args.origin_host = None;
            args.hop_count = None;
            args.limit = Some(10);
            args.context_lines = Some(0);
            args.mode = SearchMode::Literal;
            args.path_globs = vec![];
            args.roots = vec![];
            args
        })
        .await;
    fs::set_permissions(&private, fs::Permissions::from_mode(0o700)).unwrap();
    let result = result.unwrap();

    assert!(!result.partial);
    assert!(result.data["results"]
        .as_array()
        .unwrap()
        .iter()
        .any(|hit| hit["data"]
            .as_str()
            .is_some_and(|text| text.contains("Name"))));
    let status = result
        .host_status
        .iter()
        .find(|status| status.host_id == "A")
        .unwrap();
    assert!(status.ok);
    assert_eq!(status.error, None);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn permission_denied_descendants_do_not_fail_path_search() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("visible-canary.txt"), "visible\n").unwrap();
    let private = root.path().join("private");
    fs::create_dir(&private).unwrap();
    fs::write(private.join("hidden-canary.txt"), "hidden\n").unwrap();
    fs::set_permissions(&private, fs::Permissions::from_mode(0o000)).unwrap();
    let service = MeshService::new(
        LocalBackend::from_config(
            "A",
            root.path(),
            Default::default(),
            std::collections::BTreeMap::new(),
            vec![],
            None,
        ),
        Topology::new("A", vec![]),
    );

    let result = service
        .call_find_paths(FindPathsArgs {
            query: "visible-canary".into(),
            hosts: Some(HostsInput::One("local".into())),
            request_id: Some("permission-paths".into()),
            origin_host: None,
            hop_count: None,
            limit: Some(10),
            roots: vec![],
        })
        .await;
    fs::set_permissions(&private, fs::Permissions::from_mode(0o700)).unwrap();
    let result = result.unwrap();

    assert!(!result.partial);
    assert_eq!(result.data["paths"].as_array().unwrap().len(), 1);
    assert!(result.host_status.iter().all(|status| status.ok));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn unreadable_root_remains_a_failed_partial_text_search() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let service = MeshService::new(
        LocalBackend::from_config(
            "A",
            root.path(),
            Default::default(),
            std::collections::BTreeMap::new(),
            vec![],
            None,
        ),
        Topology::new("A", vec![]),
    );
    for mode in [0o111, 0o400] {
        fs::set_permissions(root.path(), fs::Permissions::from_mode(mode)).unwrap();
        let result = service
            .call_search({
                let mut args: SearchArgs =
                    serde_json::from_value(serde_json::json!({"query":"fixture"})).unwrap();
                args.rank = true;
                args.query = "missing".into();
                args.verbose = false;
                args.hosts = Some(HostsInput::One("local".into()));
                args.request_id = Some(format!("unreadable-root-text-{mode:o}"));
                args.origin_host = None;
                args.hop_count = None;
                args.limit = Some(10);
                args.context_lines = Some(0);
                args.mode = SearchMode::Literal;
                args.path_globs = vec![];
                args.roots = vec![];
                args
            })
            .await;
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let result = result.unwrap();

        assert!(result.partial, "mode {mode:o}");
        assert!(
            result.host_status.iter().all(|status| !status.ok),
            "mode {mode:o}"
        );
        assert!(result
            .host_status
            .iter()
            .all(|status| status.state == Some(HostSearchState::Failed)));
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn unreadable_root_remains_a_failed_partial_path_search() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let service = MeshService::new(
        LocalBackend::from_config(
            "A",
            root.path(),
            Default::default(),
            std::collections::BTreeMap::new(),
            vec![],
            None,
        ),
        Topology::new("A", vec![]),
    );
    for mode in [0o111, 0o400] {
        fs::set_permissions(root.path(), fs::Permissions::from_mode(mode)).unwrap();
        let result = service
            .call_find_paths(FindPathsArgs {
                query: "missing".into(),
                hosts: Some(HostsInput::One("local".into())),
                request_id: Some(format!("unreadable-root-paths-{mode:o}")),
                origin_host: None,
                hop_count: None,
                limit: Some(10),
                roots: vec![],
            })
            .await;
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let result = result.unwrap();

        assert!(result.partial, "mode {mode:o}");
        assert!(
            result.host_status.iter().all(|status| !status.ok),
            "mode {mode:o}"
        );
        assert!(result
            .host_status
            .iter()
            .all(|status| status.state == Some(HostSearchState::Failed)));
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn one_failed_root_continues_other_roots_and_reports_partial() {
    use std::os::unix::fs::PermissionsExt;

    let readable = tempfile::tempdir().unwrap();
    let unreadable = tempfile::tempdir().unwrap();
    fs::write(
        readable.path().join("three-state-canary.txt"),
        "GREPMESH_THREE_STATE_CANARY\n",
    )
    .unwrap();
    let roots = std::collections::BTreeMap::from([
        ("readable".to_string(), vec![readable.path().to_path_buf()]),
        (
            "unreadable".to_string(),
            vec![unreadable.path().to_path_buf()],
        ),
    ]);
    let service = MeshService::new(
        LocalBackend::from_config(
            "A",
            readable.path(),
            Default::default(),
            roots,
            vec![],
            None,
        ),
        Topology::new("A", vec![]),
    );
    fs::set_permissions(unreadable.path(), fs::Permissions::from_mode(0o111)).unwrap();
    let result = service
        .call_search({
            let mut args: SearchArgs =
                serde_json::from_value(serde_json::json!({"query":"fixture"})).unwrap();
            args.rank = true;
            args.query = "GREPMESH_THREE_STATE_CANARY".into();
            args.verbose = false;
            args.hosts = Some(HostsInput::One("local".into()));
            args.request_id = Some("three-state-partial".into());
            args.origin_host = None;
            args.hop_count = None;
            args.limit = Some(10);
            args.context_lines = Some(0);
            args.mode = SearchMode::Literal;
            args.path_globs = vec![];
            args.roots = vec!["unreadable".into(), "readable".into()];
            args
        })
        .await;
    fs::set_permissions(unreadable.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let result = result.unwrap();

    assert!(result.partial);
    assert!(result.data["results"]
        .as_array()
        .unwrap()
        .iter()
        .any(|hit| hit["data"]
            .as_str()
            .is_some_and(|text| text.contains("GREPMESH_THREE_STATE_CANARY"))));
    assert_eq!(result.host_status.len(), 1);
    assert_eq!(result.host_status[0].state, Some(HostSearchState::Partial));
    assert_eq!(result.data["host_status"][0]["state"], "partial");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn one_failed_root_continues_other_roots_for_path_search() {
    use std::os::unix::fs::PermissionsExt;

    let readable = tempfile::tempdir().unwrap();
    let unreadable = tempfile::tempdir().unwrap();
    fs::write(readable.path().join("three-state-path.txt"), "canary\n").unwrap();
    let roots = std::collections::BTreeMap::from([
        ("readable".to_string(), vec![readable.path().to_path_buf()]),
        (
            "unreadable".to_string(),
            vec![unreadable.path().to_path_buf()],
        ),
    ]);
    let service = MeshService::new(
        LocalBackend::from_config(
            "A",
            readable.path(),
            Default::default(),
            roots,
            vec![],
            None,
        ),
        Topology::new("A", vec![]),
    );
    fs::set_permissions(unreadable.path(), fs::Permissions::from_mode(0o111)).unwrap();
    let result = service
        .call_find_paths(FindPathsArgs {
            query: "three-state-path".into(),
            hosts: Some(HostsInput::One("local".into())),
            request_id: Some("three-state-path-partial".into()),
            origin_host: None,
            hop_count: None,
            limit: Some(10),
            roots: vec!["unreadable".into(), "readable".into()],
        })
        .await;
    fs::set_permissions(unreadable.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let result = result.unwrap();

    assert!(result.partial);
    assert_eq!(result.data["paths"].as_array().unwrap().len(), 1);
    assert_eq!(result.host_status[0].state, Some(HostSearchState::Partial));
    assert_eq!(result.data["host_status"][0]["state"], "partial");
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn write_config(path: &PathBuf, cfg: &AppConfig) {
    fs::write(path, serde_json::to_vec_pretty(cfg).unwrap()).unwrap();
}

fn test_limits() -> grepmesh::config::LimitsConfig {
    grepmesh::config::LimitsConfig {
        full_rebuild_min_free_percent: 0.0,
        full_rebuild_max_io_pressure_percent: 0.0,
        ..Default::default()
    }
}

fn spawn_server(config: &PathBuf) -> Child {
    Command::new(env!("CARGO_BIN_EXE_grepmesh-mcp"))
        .arg("--config")
        .arg(config)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

async fn rpc(url: &str, method: &str, params: serde_json::Value) -> serde_json::Value {
    let client = reqwest::Client::new();
    let mut request = client
        .post(url)
        .header("Accept", "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2026-07-28")
        .header("Mcp-Method", method);
    if let Some(name) = params.get("name").and_then(|value| value.as_str()) {
        request = request.header("Mcp-Name", name);
    }
    let resp = request
        .json(&serde_json::json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
        .send()
        .await
        .unwrap();
    resp.json::<serde_json::Value>().await.unwrap()
}

async fn wait_for_server(url: &str) {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    for _ in 0..300 {
        if client.get(url).send().await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("test server did not become ready at {url}");
}

async fn wait_for_search_hit(url: &str, query: &str, suffix: &str) {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    for _ in 0..300 {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "search_text",
                "arguments": {"query": query, "hosts": ["local"], "limit": 10}
            }
        });
        if let Ok(response) = client.post(url).json(&body).send().await {
            if let Ok(value) = response.json::<serde_json::Value>().await {
                if let Some(text) = value
                    .pointer("/result/content/0/text")
                    .and_then(serde_json::Value::as_str)
                {
                    if let Ok(data) = serde_json::from_str::<serde_json::Value>(text) {
                        if data["results"].as_array().is_some_and(|results| {
                            results.iter().any(|result| {
                                result["path"]
                                    .as_str()
                                    .is_some_and(|path| path.ends_with(suffix))
                            })
                        }) {
                            return;
                        }
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("search result {suffix} did not become ready at {url}");
}

async fn wait_for_terminal_search(url: &str, mut value: serde_json::Value) -> serde_json::Value {
    let mut collected = value["results"].as_array().cloned().unwrap_or_default();
    for _ in 0..100 {
        if value["state"] != "running" {
            value["results"] = serde_json::Value::Array(collected);
            return value;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let status = rpc(
            url,
            "tools/call",
            serde_json::json!({
                "name": "search_status",
                "arguments": {
                    "job_id": value["job_id"],
                    "cursor": value["cursor"]
                }
            }),
        )
        .await;
        let status_text = status["result"]["content"][0]["text"].as_str().unwrap();
        value = serde_json::from_str(status_text).unwrap();
        collected.extend(value["results"].as_array().cloned().unwrap_or_default());
    }
    panic!("search did not reach a terminal state");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn black_box_two_process_peer_fanout_and_partial_results() {
    let temp_a = TempDir::new().unwrap();
    let temp_b = TempDir::new().unwrap();
    let root_a = temp_a.path().to_path_buf();
    let root_b = temp_b.path().to_path_buf();
    fs::write(root_a.join("a-canary.txt"), "alpha canary from A\n").unwrap();
    fs::write(root_b.join("b-canary.txt"), "bravo canary from B\n").unwrap();
    fs::create_dir(root_b.join("child")).unwrap();
    fs::write(root_b.join("child").join("inside.txt"), "browse child\n").unwrap();
    let port_a = free_port();
    let port_b = free_port();
    let url_a = format!("http://127.0.0.1:{port_a}/mcp");
    let url_b = format!("http://127.0.0.1:{port_b}/mcp");
    let cfg_b = AppConfig {
        host_id: "B".into(),
        bind: format!("127.0.0.1:{port_b}").parse().unwrap(),
        local_bind: None,
        root: root_b.clone(),
        roots: std::collections::BTreeMap::new(),
        peers: vec![],
        limits: test_limits(),
        exclude_globs: vec![],
        topology_cache_path: None,
        search_job_store_root: None,
        index_enabled: true,
        index_path: Some(root_b.join("index.sqlite")),
        remote_index_store: None,
        remote_index_source: None,
        gptadmin_topology_url: None,
        gptadmin_token_env: None,
        peer_auth_token_env: None,
        remote_index_auth_token_env: None,
        backup_catalog: None,
        stt: Default::default(),
        ocr: Default::default(),
        compute: Default::default(),
        userio: Default::default(),
        redaction: Default::default(),
        topology_ttl_ms: 30_000,
        config_path: None,
    };
    let cfg_a = AppConfig {
        host_id: "A".into(),
        bind: format!("127.0.0.1:{port_a}").parse().unwrap(),
        local_bind: None,
        root: root_a.clone(),
        roots: std::collections::BTreeMap::new(),
        peers: vec![PeerConfig {
            host_id: "B".into(),
            local_url: "http://127.0.0.1:1/mcp".into(),
            routable_url: url_b.clone(),
            gptadmin_proxy_url: None,
            gptadmin_relay_url: None,
        }],
        limits: test_limits(),
        exclude_globs: vec![],
        topology_cache_path: None,
        search_job_store_root: None,
        index_enabled: true,
        index_path: Some(root_a.join("index.sqlite")),
        remote_index_store: None,
        remote_index_source: None,
        gptadmin_topology_url: None,
        gptadmin_token_env: None,
        peer_auth_token_env: None,
        remote_index_auth_token_env: None,
        backup_catalog: None,
        stt: Default::default(),
        ocr: Default::default(),
        compute: Default::default(),
        userio: Default::default(),
        redaction: Default::default(),
        topology_ttl_ms: 30_000,
        config_path: None,
    };
    let path_a = temp_a.path().join("a.json");
    let path_b = temp_b.path().join("b.json");
    write_config(&path_a, &cfg_a);
    write_config(&path_b, &cfg_b);
    for (path, legacy_index_path) in [
        (&path_a, temp_a.path().join("legacy-index-a.json")),
        (&path_b, temp_b.path().join("legacy-index-b.json")),
    ] {
        let mut value: serde_json::Value =
            serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        value["index_path"] = serde_json::json!(legacy_index_path);
        fs::write(path, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
    }
    let mut child_b = spawn_server(&path_b);
    let mut child_a = spawn_server(&path_a);
    wait_for_server(&url_b).await;
    wait_for_server(&url_a).await;
    wait_for_search_hit(&url_b, "canary", "b-canary.txt").await;

    let init = rpc(&url_a, "initialize", serde_json::json!({})).await;
    assert_eq!(init["jsonrpc"], "2.0");
    let tools = rpc(&url_a, "tools/list", serde_json::json!({})).await;
    let tool_names = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect::<Vec<_>>();
    assert!(tool_names.contains(&"list_locations"));
    assert!(tool_names.contains(&"list_directory"));

    let status = rpc(
        &url_a,
        "tools/call",
        serde_json::json!({
            "name": "search_status",
            "arguments": {"hosts": "local"}
        }),
    )
    .await;
    let status_text = status["result"]["content"][0]["text"].as_str().unwrap();
    let status_value: serde_json::Value = serde_json::from_str(status_text).unwrap();
    assert_eq!(status_value["local"]["backend"], "indexed+rg-fallback");

    let search = rpc(
        &url_a,
        "tools/call",
        serde_json::json!({
            "name": "search_text",
            "_meta": {"io.gptadmin/filesystem-acl": {
                "version": 1, "profile_id": "fixture", "profile_version": 1,
                "roots_digest": "a".repeat(64), "job_id": "fixture", "target": "fixture",
                "tool": "mcp_call", "args_sha256": "b".repeat(64), "read_roots": [root_a, root_b]
            }},
            "arguments": {"query": "canary", "limit": 10, "wait_ms": 5000}
        }),
    )
    .await;
    let result_text = search["result"]["content"][0]["text"].as_str().unwrap();
    let mut value: serde_json::Value = serde_json::from_str(result_text).unwrap();
    let mut collected = value["results"].as_array().cloned().unwrap_or_default();
    while value["state"] == "running" {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let status = rpc(
            &url_a,
            "tools/call",
            serde_json::json!({
                "name": "search_status",
                "arguments": {
                    "job_id": value["job_id"],
                    "cursor": value["cursor"]
                }
            }),
        )
        .await;
        let status_text = status["result"]["content"][0]["text"].as_str().unwrap();
        value = serde_json::from_str(status_text).unwrap();
        collected.extend(value["results"].as_array().cloned().unwrap_or_default());
    }
    value["results"] = serde_json::Value::Array(collected);
    assert_eq!(value["host_id"], "A");
    let results = value["results"].as_array().unwrap();
    assert!(results.iter().any(|r| r["path"]
        .as_str()
        .is_some_and(|path| path.ends_with("a-canary.txt"))));
    assert!(results.iter().any(|r| r["path"]
        .as_str()
        .is_some_and(|path| path.ends_with("b-canary.txt"))));

    let paths = rpc(
        &url_a,
        "tools/call",
        serde_json::json!({
            "name": "find_paths",
            "_meta": {"io.gptadmin/filesystem-acl": {
                "version": 1, "profile_id": "fixture", "profile_version": 1,
                "roots_digest": "a".repeat(64), "job_id": "fixture", "target": "fixture",
                "tool": "mcp_call", "args_sha256": "b".repeat(64), "read_roots": [root_a, root_b]
            }},
            "arguments": {"pattern": "*canary*", "hosts": "*", "max_matches": 10}
        }),
    )
    .await;
    let paths_text = paths["result"]["content"][0]["text"].as_str().unwrap();
    let paths_value: serde_json::Value = serde_json::from_str(paths_text).unwrap();
    assert!(paths_value["paths"].as_array().unwrap().iter().any(|path| {
        path["host"] == "A" && path["path"].as_str().unwrap().ends_with("a-canary.txt")
    }));
    assert!(paths_value["paths"].as_array().unwrap().iter().any(|path| {
        path["host"] == "B" && path["path"].as_str().unwrap().ends_with("b-canary.txt")
    }));

    let read_remote = rpc(
        &url_a,
        "tools/call",
        serde_json::json!({
            "name": "read_text",
            "_meta": {"io.gptadmin/filesystem-acl": {
                "version": 1,
                "profile_id": "fixture",
                "profile_version": 1,
                "roots_digest": "a".repeat(64),
                "job_id": "fixture",
                "target": "fixture",
                "tool": "mcp_call",
                "args_sha256": "b".repeat(64),
                "read_roots": [root_b]
            }},
            "arguments": {
                "host": "B",
                "path": root_b.join("b-canary.txt"),
                "start_line": 1,
                "end_line": 1
            }
        }),
    )
    .await;
    let read_value: serde_json::Value = serde_json::from_str(
        read_remote["result"]["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(read_value["host_id"], "A");
    assert_eq!(read_value["target_host_id"], "B");
    assert_eq!(
        read_value["chunks"][0]["lines"][0]["text"],
        "bravo canary from B"
    );

    let locations = rpc(
        &url_a,
        "tools/call",
        serde_json::json!({
            "name": "list_locations",
            "arguments": {"hosts": "*"}
        }),
    )
    .await;
    let locations_value: serde_json::Value =
        serde_json::from_str(locations["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!(locations_value["locations"]
        .as_array()
        .unwrap()
        .iter()
        .any(
            |location| location["host"] == "B" && location["path"] == root_b.display().to_string()
        ));
    assert_eq!(locations_value["host_status"].as_array().unwrap().len(), 2);

    let directory = rpc(
        &url_a,
        "tools/call",
        serde_json::json!({
            "name": "list_directory",
            "arguments": {"host": "B", "path": root_b}
        }),
    )
    .await;
    let directory_value: serde_json::Value =
        serde_json::from_str(directory["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(directory_value["target_host_id"], "B");
    assert!(directory_value["entries"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry["name"] == "child" && entry["kind"] == "directory"));

    fs::remove_file(root_b.join("b-canary.txt")).unwrap();
    let _ = child_b.kill();
    let _ = child_b.wait();

    let search_partial = rpc(
        &url_a,
        "tools/call",
        serde_json::json!({
            "name": "search_text",
            "_meta": {"io.gptadmin/filesystem-acl": {
                "version": 1, "profile_id": "fixture", "profile_version": 1,
                "roots_digest": "a".repeat(64), "job_id": "fixture", "target": "fixture",
                "tool": "mcp_call", "args_sha256": "b".repeat(64), "read_roots": [root_a, root_b]
            }},
            "arguments": {"query": "canary", "hosts": "*", "limit": 10, "wait_ms": 5000}
        }),
    )
    .await;
    let partial_value: serde_json::Value = serde_json::from_str(
        search_partial["result"]["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(partial_value["partial"], true);
    let partial_results = partial_value["results"].as_array().unwrap();
    assert!(partial_results.iter().any(|r| r["path"]
        .as_str()
        .is_some_and(|path| path.ends_with("a-canary.txt"))));
    assert!(!partial_results.iter().any(|r| r["path"]
        .as_str()
        .is_some_and(|path| path.ends_with("b-canary.txt"))));

    let _ = child_a.kill();
    let _ = child_a.wait();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_partial_status_and_local_results_survive_fanout() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().to_path_buf();
    fs::write(root.join("local-canary.txt"), "local partial canary\n").unwrap();
    let fake_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let fake_url = format!(
        "http://127.0.0.1:{}/mcp",
        fake_listener.local_addr().unwrap().port()
    );
    let fake_thread = std::thread::spawn(move || {
        let response_data = serde_json::json!({
            "request_id": "fake-peer-request",
            "origin_host": "A",
            "hop_count": 1,
            "host_id": "B",
            "partial": true,
            "truncated": false,
            "results": [{
                "host_id": "B",
                "path": "/fake/partial-canary.txt",
                "line_number": 1,
                "context": [],
                "text": "fake peer partial",
                "column": 1
            }],
            "host_status": [{
                "host_id": "B",
                "ok": false,
                "error": "peer-local-timeout"
            }]
        });
        let envelope = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "content": [{
                    "type": "text",
                    "text": serde_json::to_string(&response_data).unwrap()
                }],
                "isError": false
            }
        });
        let body = serde_json::to_vec(&envelope).unwrap();
        for _ in 0..2 {
            let (mut stream, _) = fake_listener.accept().unwrap();
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request);
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .unwrap();
            stream.write_all(&body).unwrap();
        }
    });

    let port = free_port();
    let url = format!("http://127.0.0.1:{port}/mcp");
    let cfg = AppConfig {
        host_id: "A".into(),
        bind: format!("127.0.0.1:{port}").parse().unwrap(),
        local_bind: None,
        root: root.clone(),
        roots: std::collections::BTreeMap::new(),
        peers: vec![PeerConfig {
            host_id: "B".into(),
            local_url: "http://127.0.0.1:1/mcp".into(),
            routable_url: fake_url,
            gptadmin_proxy_url: None,
            gptadmin_relay_url: None,
        }],
        limits: grepmesh::config::LimitsConfig {
            peer_timeout_ms: 500,
            overall_timeout_ms: 1000,
            full_rebuild_min_free_percent: 0.0,
            full_rebuild_max_io_pressure_percent: 0.0,
            ..Default::default()
        },
        exclude_globs: vec![],
        topology_cache_path: None,
        search_job_store_root: None,
        index_enabled: true,
        index_path: Some(root.join("index.sqlite")),
        remote_index_store: None,
        remote_index_source: None,
        gptadmin_topology_url: None,
        gptadmin_token_env: None,
        peer_auth_token_env: None,
        remote_index_auth_token_env: None,
        backup_catalog: None,
        stt: Default::default(),
        ocr: Default::default(),
        compute: Default::default(),
        userio: Default::default(),
        redaction: Default::default(),
        topology_ttl_ms: 30_000,
        config_path: None,
    };
    let path = temp.path().join("config.json");
    write_config(&path, &cfg);
    let mut child = spawn_server(&path);
    wait_for_server(&url).await;

    let search = rpc(
        &url,
        "tools/call",
        serde_json::json!({
            "name": "search_text",
            "_meta": {"io.gptadmin/filesystem-acl": {
                "version": 1, "profile_id": "fixture", "profile_version": 1,
                "roots_digest": "a".repeat(64), "job_id": "fixture", "target": "fixture",
                "tool": "mcp_call", "args_sha256": "b".repeat(64), "read_roots": ["/"]
            }},
            "arguments": {"query": "partial", "hosts": "*", "limit": 10, "wait_ms": 5000}
        }),
    )
    .await;
    let search_value: serde_json::Value =
        serde_json::from_str(search["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let search_value = wait_for_terminal_search(&url, search_value).await;
    assert_eq!(search_value["partial"], true);
    assert!(search_value["results"]
        .as_array()
        .unwrap()
        .iter()
        .any(|result| result["path"] == "/fake/partial-canary.txt"));
    assert!(search_value["host_status"]
        .as_array()
        .unwrap()
        .iter()
        .any(|status| status["host_id"] == "B" && status["ok"] == false));
    assert!(search_value["host_status"]
        .as_array()
        .unwrap()
        .iter()
        .any(|status| status["host_id"] == "B" && status["state"] == "partial"));

    let paths = rpc(
        &url,
        "tools/call",
        serde_json::json!({
            "name": "find_paths",
            "arguments": {"pattern": "partial", "hosts": "*", "max_matches": 10}
        }),
    )
    .await;
    let paths_value: serde_json::Value =
        serde_json::from_str(paths["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(paths_value["partial"], true);
    assert!(paths_value["paths"]
        .as_array()
        .unwrap()
        .iter()
        .any(|path| path["host"] == "B"));
    assert!(paths_value["host_status"]
        .as_array()
        .unwrap()
        .iter()
        .any(|status| status["host_id"] == "B" && status["ok"] == false));
    assert!(paths_value["host_status"]
        .as_array()
        .unwrap()
        .iter()
        .any(|status| status["host_id"] == "B" && status["state"] == "partial"));

    let _ = child.kill();
    let _ = child.wait();
    fake_thread.join().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_peer_body_keeps_completed_local_results() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().to_path_buf();
    fs::write(root.join("local-stalled.txt"), "local stalled canary\n").unwrap();
    let fake_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let fake_url = format!(
        "http://127.0.0.1:{}/mcp",
        fake_listener.local_addr().unwrap().port()
    );
    let fake_thread = std::thread::spawn(move || {
        let (mut stream, _) = fake_listener.accept().unwrap();
        let mut request = [0u8; 4096];
        let _ = stream.read(&mut request);
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100000\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        std::thread::sleep(Duration::from_millis(700));
    });

    let port = free_port();
    let url = format!("http://127.0.0.1:{port}/mcp");
    let cfg = AppConfig {
        host_id: "A".into(),
        bind: format!("127.0.0.1:{port}").parse().unwrap(),
        local_bind: None,
        root: root.clone(),
        roots: std::collections::BTreeMap::new(),
        peers: vec![PeerConfig {
            host_id: "B".into(),
            local_url: "http://127.0.0.1:1/mcp".into(),
            routable_url: fake_url,
            gptadmin_proxy_url: None,
            gptadmin_relay_url: None,
        }],
        limits: grepmesh::config::LimitsConfig {
            peer_timeout_ms: 150,
            overall_timeout_ms: 500,
            full_rebuild_min_free_percent: 0.0,
            full_rebuild_max_io_pressure_percent: 0.0,
            ..Default::default()
        },
        exclude_globs: vec![],
        topology_cache_path: None,
        search_job_store_root: None,
        index_enabled: true,
        index_path: Some(root.join("index.sqlite")),
        remote_index_store: None,
        remote_index_source: None,
        gptadmin_topology_url: None,
        gptadmin_token_env: None,
        peer_auth_token_env: None,
        remote_index_auth_token_env: None,
        backup_catalog: None,
        stt: Default::default(),
        ocr: Default::default(),
        compute: Default::default(),
        userio: Default::default(),
        redaction: Default::default(),
        topology_ttl_ms: 30_000,
        config_path: None,
    };
    let path = temp.path().join("config.json");
    write_config(&path, &cfg);
    let mut child = spawn_server(&path);
    wait_for_server(&url).await;

    let search = rpc(
        &url,
        "tools/call",
        serde_json::json!({
            "name": "search_text",
            "_meta": {"io.gptadmin/filesystem-acl": {
                "version": 1, "profile_id": "fixture", "profile_version": 1,
                "roots_digest": "a".repeat(64), "job_id": "fixture", "target": "fixture",
                "tool": "mcp_call", "args_sha256": "b".repeat(64), "read_roots": ["/"]
            }},
            "arguments": {"query": "stalled", "hosts": "*", "limit": 10}
        }),
    )
    .await;
    let value: serde_json::Value =
        serde_json::from_str(search["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let value = wait_for_terminal_search(&url, value).await;
    assert_eq!(value["partial"], true);
    assert!(value["results"]
        .as_array()
        .unwrap()
        .iter()
        .any(|result| result["path"]
            .as_str()
            .is_some_and(|path| path.ends_with("local-stalled.txt"))));
    assert!(value["host_status"]
        .as_array()
        .unwrap()
        .iter()
        .any(|status| status["host_id"] == "B" && status["ok"] == false));

    let _ = child.kill();
    let _ = child.wait();
    fake_thread.join().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn async_search_status_returns_a_bounded_final_page() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().to_path_buf();
    fs::write(
        root.join("many-async-canary.txt"),
        (0..6)
            .map(|number| format!("async canary {number}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let fake_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let fake_url = format!(
        "http://127.0.0.1:{}/mcp",
        fake_listener.local_addr().unwrap().port()
    );
    let fake_thread = std::thread::spawn(move || {
        let (mut stream, _) = fake_listener.accept().unwrap();
        let mut request = [0u8; 4096];
        let _ = stream.read(&mut request);
        std::thread::sleep(Duration::from_millis(1200));
        let result_text = serde_json::to_string(&serde_json::json!({
            "request_id": "peer-async", "origin_host": "B", "hop_count": 1,
            "host_id": "A", "partial": false, "truncated": false,
            "results": [{
                "host_id": "A", "path": "/remote-async.txt", "line_number": 1,
                "column": 1, "text": "async canary remote", "context": []
            }],
            "host_status": [{"host_id": "A", "ok": true, "error": null}]
        }))
        .unwrap();
        let body = serde_json::to_vec(&serde_json::json!({
            "jsonrpc": "2.0", "id": 1,
            "result": {"content": [{"type": "text", "text": result_text}], "isError": false}
        }))
        .unwrap();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .unwrap();
        stream.write_all(&body).unwrap();
    });

    let port = free_port();
    let url = format!("http://127.0.0.1:{port}/mcp");
    let cfg = AppConfig {
        host_id: "B".into(),
        bind: format!("127.0.0.1:{port}").parse().unwrap(),
        local_bind: None,
        root: root.clone(),
        roots: std::collections::BTreeMap::new(),
        peers: vec![PeerConfig {
            host_id: "A".into(),
            local_url: "http://127.0.0.1:1/mcp".into(),
            routable_url: fake_url,
            gptadmin_proxy_url: None,
            gptadmin_relay_url: None,
        }],
        limits: grepmesh::config::LimitsConfig {
            peer_timeout_ms: 3000,
            // This is the ordinary synchronous fan-out ceiling. The job must
            // outlive it and still collect A after the 250ms peer delay.
            overall_timeout_ms: 50,
            max_results: 10,
            full_rebuild_min_free_percent: 0.0,
            full_rebuild_max_io_pressure_percent: 0.0,
            ..Default::default()
        },
        exclude_globs: vec![],
        topology_cache_path: None,
        search_job_store_root: None,
        index_enabled: false,
        index_path: None,
        remote_index_store: None,
        remote_index_source: None,
        gptadmin_topology_url: None,
        gptadmin_token_env: None,
        peer_auth_token_env: None,
        remote_index_auth_token_env: None,
        backup_catalog: None,
        stt: Default::default(),
        ocr: Default::default(),
        compute: Default::default(),
        userio: Default::default(),
        redaction: Default::default(),
        topology_ttl_ms: 30_000,
        config_path: None,
    };
    let path = temp.path().join("config.json");
    write_config(&path, &cfg);
    let mut child = spawn_server(&path);
    for _ in 0..150 {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("test server exited: {status}");
        }
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let search = rpc(
        &url,
        "tools/call",
        serde_json::json!({
            "name": "search_text",
            "_meta": {"io.gptadmin/filesystem-acl": {
                "version":1,"profile_id":"fixture","profile_version":1,
                "roots_digest":"a".repeat(64),"job_id":"fixture","target":"fixture",
                "tool":"mcp_call","args_sha256":"b".repeat(64),"read_roots":["/"]
            }},
            "arguments": {
                "query": "async canary", "hosts": "*", "limit": 10, "wait_ms": 100, "verbose": true
            }
        }),
    )
    .await;
    let running: serde_json::Value =
        serde_json::from_str(search["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(running["state"], "running");
    let job_id = running["job_id"].as_str().unwrap().to_string();
    let mut running = running;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(1300);
    while !running["results"]
        .as_array()
        .unwrap()
        .iter()
        .any(|result| result["host_id"] == "B")
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "local result missed deadline: {running}"
        );
        let next = rpc(
            &url,
            "tools/call",
            serde_json::json!({"name":"search_status",
            "arguments":{"job_id":job_id,"cursor":running["cursor"]}}),
        )
        .await;
        running =
            serde_json::from_str(next["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(running["pending_hosts"]
        .as_array()
        .unwrap()
        .iter()
        .any(|host| host == "A"));
    assert_eq!(running["next_poll_after_ms"], 100);
    assert!(running["message"].as_str().unwrap().contains("shortly"));
    let delivered_cursor = running["cursor"].as_str().unwrap().to_string();

    tokio::time::sleep(Duration::from_millis(1500)).await;
    let complete = rpc(
        &url,
        "tools/call",
        serde_json::json!({
            "name": "search_status",
            "arguments": {"job_id": job_id, "cursor": delivered_cursor, "page_size": 2}
        }),
    )
    .await;
    let mut incremental: serde_json::Value =
        serde_json::from_str(complete["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(incremental["state"], "complete");
    let mut later_hosts = Vec::new();
    loop {
        later_hosts.extend(
            incremental["results"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|row| row["host_id"].as_str().map(str::to_owned)),
        );
        let Some(cursor) = incremental.get("cursor").and_then(|v| v.as_str()) else {
            break;
        };
        let page = rpc(
            &url,
            "tools/call",
            serde_json::json!({"name":"search_status",
            "arguments":{"job_id":job_id,"cursor":cursor,"page_size":2}}),
        )
        .await;
        incremental =
            serde_json::from_str(page["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    }
    assert_eq!(later_hosts.iter().filter(|host| *host == "A").count(), 1);

    let complete = rpc(
        &url,
        "tools/call",
        serde_json::json!({
            "name": "search_status",
            "arguments": {"job_id": job_id, "page_size": 2}
        }),
    )
    .await;
    let first_page: serde_json::Value =
        serde_json::from_str(complete["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(first_page["state"], "complete");
    assert_eq!(first_page["results"].as_array().unwrap().len(), 2);
    let cursor = first_page["cursor"].as_str().unwrap().to_string();

    // The opaque reference is durable: a fresh server process can retrieve
    // the private service-owned artifact without receiving its filesystem path.
    let _ = child.kill();
    let _ = child.wait();
    child = spawn_server(&path);
    wait_for_server(&url).await;
    let restored = rpc(
        &url,
        "tools/call",
        serde_json::json!({
            "name": "search_status",
            "arguments": {"job_id": job_id, "page_size": 2}
        }),
    )
    .await;
    let restored: serde_json::Value =
        serde_json::from_str(restored["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(restored["state"], "complete");
    if let Some(artifact_id) = restored.get("artifact_id") {
        assert_eq!(artifact_id, &serde_json::json!(job_id));
    }
    assert!(restored.get("artifact_path").is_none());

    let next = rpc(
        &url,
        "tools/call",
        serde_json::json!({
            "name": "search_status",
            "arguments": {"job_id": job_id, "cursor": cursor, "page_size": 2}
        }),
    )
    .await;
    let second_page: serde_json::Value =
        serde_json::from_str(next["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(second_page["state"], "complete");
    assert_eq!(second_page["results"].as_array().unwrap().len(), 2);
    assert_ne!(
        first_page["results"][0]["line_number"],
        second_page["results"][0]["line_number"]
    );

    let _ = child.kill();
    let _ = child.wait();
    fake_thread.join().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn search_with_sufficient_wait_returns_the_complete_result_directly() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().to_path_buf();
    fs::write(root.join("direct-canary.txt"), "direct wait canary\n").unwrap();
    let port = free_port();
    let url = format!("http://127.0.0.1:{port}/mcp");
    let cfg = AppConfig {
        host_id: "A".into(),
        bind: format!("127.0.0.1:{port}").parse().unwrap(),
        local_bind: None,
        root: root.clone(),
        roots: std::collections::BTreeMap::new(),
        peers: vec![],
        limits: test_limits(),
        exclude_globs: vec![],
        topology_cache_path: None,
        search_job_store_root: None,
        index_enabled: false,
        index_path: None,
        remote_index_store: None,
        remote_index_source: None,
        gptadmin_topology_url: None,
        gptadmin_token_env: None,
        peer_auth_token_env: None,
        remote_index_auth_token_env: None,
        backup_catalog: None,
        stt: Default::default(),
        ocr: Default::default(),
        compute: Default::default(),
        userio: Default::default(),
        redaction: Default::default(),
        topology_ttl_ms: 30_000,
        config_path: None,
    };
    let path = temp.path().join("config.json");
    write_config(&path, &cfg);
    let mut child = spawn_server(&path);
    wait_for_server(&url).await;

    let search = rpc(
        &url,
        "tools/call",
        serde_json::json!({
            "name": "search_text",
            "arguments": {"query": "direct wait canary", "wait_ms": 5000}
        }),
    )
    .await;
    let value: serde_json::Value =
        serde_json::from_str(search["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!(value.get("state").is_none());
    assert!(value.get("job_id").is_none());
    assert!(value["results"]
        .as_array()
        .unwrap()
        .iter()
        .any(|result| result["path"]
            .as_str()
            .is_some_and(|path| path.ends_with("direct-canary.txt"))));

    let _ = child.kill();
    let _ = child.wait();
}

#[tokio::test]
async fn search_tool_defaults_to_compact_ranges_with_search_text_compat_alias() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().to_path_buf();
    let file = root.join("result.rs");
    fs::write(&file, "before\nneedle one\nneedle two\nafter\n").unwrap();
    let port = free_port();
    let url = format!("http://127.0.0.1:{port}/mcp");
    let config = AppConfig {
        host_id: "A".into(),
        bind: format!("127.0.0.1:{port}").parse().unwrap(),
        local_bind: None,
        root,
        roots: std::collections::BTreeMap::new(),
        peers: vec![],
        limits: test_limits(),
        exclude_globs: vec![],
        topology_cache_path: None,
        search_job_store_root: None,
        index_enabled: true,
        index_path: Some(temp.path().join("index.sqlite")),
        remote_index_store: None,
        remote_index_source: None,
        gptadmin_topology_url: None,
        gptadmin_token_env: None,
        peer_auth_token_env: None,
        remote_index_auth_token_env: None,
        backup_catalog: None,
        stt: Default::default(),
        ocr: Default::default(),
        compute: Default::default(),
        userio: Default::default(),
        redaction: Default::default(),
        topology_ttl_ms: 30_000,
        config_path: None,
    };
    let path = temp.path().join("config.json");
    write_config(&path, &config);
    let mut child = spawn_server(&path);
    wait_for_server(&url).await;

    let tools = rpc(&url, "tools/list", serde_json::json!({})).await;
    let search_schema = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "search")
        .unwrap();
    assert_eq!(
        search_schema["inputSchema"]["properties"]["verbose"]["type"],
        "boolean"
    );
    assert_eq!(
        search_schema["inputSchema"]["properties"]["wait_ms"]["default"],
        500
    );

    let compact = rpc(
        &url,
        "tools/call",
        serde_json::json!({
            "name": "search",
            "arguments": {"query": "needle", "context_lines": 0, "rank": false, "wait_ms": 5000}
        }),
    )
    .await;
    let compact: serde_json::Value =
        serde_json::from_str(compact["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let compact = wait_for_terminal_search(&url, compact).await;
    assert_eq!(
        compact["results"],
        serde_json::json!([{
            "path": file.display().to_string(),
            "data": "needle one\nneedle two",
            "loc": "2-3"
        }])
    );
    assert!(compact.get("matches").is_none());

    let verbose = rpc(
        &url,
        "tools/call",
        serde_json::json!({
            "name": "search_text",
            "arguments": {"query": "needle", "context_lines": 0, "verbose": true}
        }),
    )
    .await;
    let verbose: serde_json::Value =
        serde_json::from_str(verbose["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(verbose["results"][0]["line_number"], 2);
    assert_eq!(verbose["matches"], verbose["results"]);

    let _ = child.kill();
    let _ = child.wait();
}

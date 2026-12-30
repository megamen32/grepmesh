//! The archive as an ordinary host: real MCP dispatch, real signature, real reader.
use crate::{
    backend::LocalBackend, jobs::SearchJobs, mcp::MeshService, server::call_tool,
    topology::Topology,
};
use serde_json::{json, Value};
use std::{
    io::Write,
    process::{Child, Command, Stdio},
    sync::Arc,
    time::Duration,
};

const SECRET_ENV: &str = "GREPMESH_ARCHIVE_TEST_SECRET";
const SECRET: &str = "archive-test-secret-0123456789-0123456789";

struct Reader {
    child: Child,
    port: u16,
    _work: tempfile::TempDir,
}

impl Drop for Reader {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn reader(documents: Value) -> Reader {
    std::env::set_var(SECRET_ENV, SECRET);
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let work = tempfile::tempdir().unwrap();
    let mut child = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/scripts/cloud_index/serve_fixture.py"
        ))
        .args([
            &port.to_string(),
            work.path().to_str().unwrap(),
            "server-88",
        ])
        .env("GREPMESH_CLOUD_HOST_ID", "archive")
        .env("GREPMESH_CLOUD_ACL_SECRET", SECRET)
        .env("GREPMESH_CLOUD_REQUIRE_VERIFIED_ACL", "1")
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(documents.to_string().as_bytes()).unwrap();
    drop(stdin);
    for _ in 0..200 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            return Reader {
                child,
                port,
                _work: work,
            };
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("archive reader did not start");
}

fn service(root: &std::path::Path, port: u16, owner: bool) -> MeshService {
    let local = LocalBackend::new("server-100", root, Default::default());
    let mut service = MeshService::new(local, Topology::new("server-100", vec![]));
    if owner {
        service.native_full_access = true;
        let route = json!({"url": format!("http://127.0.0.1:{port}/mcp"),
            "secret_env": SECRET_ENV, "read_roots": ["/home/u"]});
        service.archives = Arc::new(serde_json::from_value(json!({ "archive": route })).unwrap());
    }
    service
}

async fn call(service: &MeshService, tool: &str, arguments: Value) -> anyhow::Result<Value> {
    let params = json!({"name": tool, "arguments": arguments});
    let result = call_tool(service, &SearchJobs::default(), params).await?;
    Ok(serde_json::from_str(
        result["content"][0]["text"].as_str().unwrap(),
    )?)
}

/// A search answers early and goes on; collect it the way an agent does.
async fn search_to_the_end(service: &MeshService, query: &str) -> Value {
    let jobs = SearchJobs::default();
    let mut params = json!({"name":"search","arguments":{"query":query,"verbose":true}});
    for _ in 0..200 {
        let result = call_tool(service, &jobs, params).await.unwrap();
        let data: Value =
            serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
        if data["state"] != "running" {
            return data;
        }
        params = json!({"name":"search_status","arguments":{"job_id":data["job_id"]}});
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("search did not finish");
}

fn status<'a>(data: &'a Value, host: &str) -> &'a Value {
    data["host_status"]
        .as_array()
        .unwrap()
        .iter()
        .find(|status| status["host_id"] == host)
        .unwrap_or_else(|| panic!("no status for {host}: {data}"))
}

fn found(data: &Value) -> Vec<(&str, &str, &str)> {
    let mut hits: Vec<_> = data["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| {
            (
                hit["host_id"].as_str().unwrap(),
                hit["source_host"].as_str().unwrap_or(""),
                hit["path"].as_str().unwrap().rsplit('/').next().unwrap(),
            )
        })
        .collect();
    hits.sort();
    hits.dedup();
    hits
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ordinary_mcp_search_answers_from_live_files_and_the_archive() {
    let live = tempfile::tempdir().unwrap();
    std::fs::write(live.path().join("live.rs"), "let cedar_needle = 1;\n").unwrap();
    let reader = reader(json!({
        "/home/u/wt/old.rs": "first\nlet cedar_needle = 2;\n",
        "/home/u/wt/fix/old.rs": "first\nlet cedar_needle = 2;\n",
        "/srv/hidden.rs": "let cedar_needle = 3;\n",
        "/srv/old.rs": "first\nlet cedar_needle = 2;\n",
    }))
    .await;
    let owner = service(live.path(), reader.port, true);

    let data = search_to_the_end(&owner, "cedar_needle").await;
    // The archive keeps the original host; folders outside read_roots stay closed.
    assert_eq!(
        found(&data),
        [
            ("archive", "server-88", "old.rs"),
            ("server-100", "", "live.rs")
        ],
        "{data}"
    );
    assert_eq!(status(&data, "archive")["state"], "ok");
    // Identical text is one hit that names its other permitted places.
    let archived: Vec<_> = data["results"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|hit| hit["host_id"] == "archive")
        .collect();
    assert_eq!(archived.len(), 1, "{data}");
    assert_eq!(archived[0]["copies"], 1);
    assert_eq!(archived[0]["copy_paths"], json!(["/home/u/wt/fix/old.rs"]));

    let text = call(
        &owner,
        "read_text",
        json!({"host":"archive","source_host":"server-88","path":"/home/u/wt/old.rs",
            "start_line":2,"end_line":2}),
    )
    .await
    .unwrap();
    assert!(text.to_string().contains("cedar_needle = 2"), "{text}");

    // A named archive gets its own time, however little the live hosts get.
    let mut hurried = owner.clone();
    hurried.local.limits.overall_timeout_ms = 1;
    let paths = call(
        &hurried,
        "find_paths",
        json!({"query":"*old.rs","hosts":["archive"]}),
    )
    .await
    .unwrap();
    assert_eq!(found(&paths), [("archive", "server-88", "old.rs")]);
    // Without a name it is not asked, so ordinary path searches stay quick.
    let paths = call(&owner, "find_paths", json!({"query":"*old.rs"}))
        .await
        .unwrap();
    assert_eq!(found(&paths), []);

    // One short call over every host skips the slow archive unless it is named.
    let short = json!({"query":"cedar_needle","verbose":true,"wait_ms":0});
    assert_eq!(
        found(&call(&owner, "search", short).await.unwrap()).len(),
        1
    );

    // A connection that may not search other hosts does not see the archive.
    let guest = service(live.path(), reader.port, false);
    let error = call(
        &guest,
        "search",
        json!({"query":"cedar_needle","hosts":["archive"]}),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("unknown host"), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_archive_costs_only_its_own_status() {
    std::env::set_var(SECRET_ENV, SECRET);
    let live = tempfile::tempdir().unwrap();
    std::fs::write(live.path().join("live.rs"), "let cedar_needle = 1;\n").unwrap();
    let owner = service(live.path(), 1, true);
    let data = search_to_the_end(&owner, "cedar_needle").await;
    assert_eq!(found(&data), [("server-100", "", "live.rs")]);
    assert_eq!(status(&data, "server-100")["state"], "ok");
    assert_eq!(status(&data, "archive")["state"], "failed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_search_that_finishes_at_once_still_hands_out_every_page() {
    let live = tempfile::tempdir().unwrap();
    for number in 0..50 {
        let file = live.path().join(format!("{number}.txt"));
        std::fs::write(file, "cedar_needle\n").unwrap();
    }
    let service = service(live.path(), 0, false);
    let jobs = SearchJobs::default();
    let query = json!({"query":"cedar_needle","mode":"literal","wait_ms":20_000});
    let mut params = json!({"name":"search","arguments":query});
    let mut places = std::collections::BTreeSet::new();
    for _ in 0..200 {
        let result = call_tool(&service, &jobs, params).await.unwrap();
        let data: Value =
            serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
        for hit in data["results"].as_array().unwrap() {
            places.insert(hit["path"].as_str().unwrap().to_owned());
        }
        if data["cursor"].is_null() {
            break;
        }
        params = json!({"name":"search_status",
            "arguments":{"job_id":data["job_id"],"cursor":data["cursor"]}});
    }
    assert_eq!(places.len(), 50);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn confirmed_old_copy_moves_to_the_archive_and_an_edit_returns_live() {
    use crate::{
        backend::{LocalBackend, SearchMode},
        index::IndexManager,
    };
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };

    let work = tempfile::tempdir().unwrap();
    let root = work.path().canonicalize().unwrap().join("corpus");
    let backups = root.join("backups");
    fs::create_dir_all(&backups).unwrap();
    let confirmed = backups.join("confirmed [1].txt");
    let unconfirmed = backups.join("unconfirmed.txt");
    let old_text = "alderhandover archived version\n";
    for (path, text) in [
        (&confirmed, old_text),
        (&unconfirmed, "alderhandover local version\n"),
    ] {
        fs::write(path, text).unwrap();
        fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(UNIX_EPOCH + Duration::from_secs(86_400))
            .unwrap();
    }
    // A genuine signed reader over a fake in-memory archive. The second path
    // exists there too, but its bytes do not match the live file.
    let reader = reader(json!({
        (confirmed.to_str().unwrap()): old_text,
        (unconfirmed.to_str().unwrap()): "a different archived version\n",
    }))
    .await;
    let mut local = LocalBackend::from_config(
        "server-88",
        root.clone(),
        Default::default(),
        std::collections::BTreeMap::from([("local".into(), vec![root.clone()])]),
        vec![],
        None,
    );
    local.limits.live_or_cloud.archive = Some("archive".into());
    local.index = IndexManager::cached_test_index(&root, work.path().join("live.db"), &[]);
    local.index.apply_test_event(&root, &confirmed);
    local.index.apply_test_event(&root, &unconfirmed);
    let mut owner = MeshService::new(local, Topology::new("server-88", vec![]));
    owner.native_full_access = true;
    owner.archives = Arc::new(
        serde_json::from_value(json!({"archive": {
            "url": format!("http://127.0.0.1:{}/mcp", reader.port),
            "secret_env": SECRET_ENV, "read_roots": [root]
        }}))
        .unwrap(),
    );

    let index = &owner.local.index;
    let count = || {
        index
            .search_text_hits("alderhandover", &root, 10, 0, true)
            .unwrap()
            .len()
    };
    assert_eq!(count(), 2);
    let handover = crate::live_or_cloud::Handover::for_owner(&owner).unwrap();
    handover.page("", SystemTime::now()).await.unwrap();
    assert_eq!(count(), 1);
    assert!(
        confirmed.is_file(),
        "handover must not remove the source file"
    );

    // A regex has no FTS lane, and a positive glob must not override handover.
    let live = owner
        .local
        .search_text(
            "alderhandove[r]",
            10,
            0,
            SearchMode::Regex,
            vec!["*.txt".into()],
            vec![],
        )
        .await
        .unwrap();
    assert!(!live.is_empty());
    assert!(live
        .iter()
        .all(|hit| hit.path == unconfirmed.to_str().unwrap()));

    let data = search_to_the_end(&owner, "alderhandover").await;
    let hits = data["results"].as_array().unwrap();
    assert_eq!(hits.len(), 2, "{data}");
    assert_eq!(hits[0]["path"], unconfirmed.to_str().unwrap());
    assert_eq!(hits[1]["path"], confirmed.to_str().unwrap());
    assert_eq!(hits[1]["archive"], true);
    assert!(hits[1]["archive_age_ms"].is_u64(), "{data}");

    fs::write(&confirmed, "alderhandover refreshed version\n").unwrap();
    index.apply_test_event(&root, &confirmed);
    assert_eq!(count(), 2);
    let data = search_to_the_end(&owner, "alderhandover").await;
    let hits = data["results"].as_array().unwrap();
    assert_eq!(hits.len(), 2, "{data}");
    assert!(hits.iter().all(|hit| hit["archive"] != true));
    assert!(data.to_string().contains("refreshed version"), "{data}");
}

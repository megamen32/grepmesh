//! meshd supplies authenticated machine IDs. Only GrepMesh grants file access.
#[cfg(unix)]
use crate::mesh_routes::{greeting, next_routes, with_routes, Routes};
use crate::{jobs::SearchJobs, mcp::MeshService};
use anyhow::{ensure, Result};
use serde_json::{json, Value};

/// meshd waits this long for the answer to one question.
#[cfg(unix)]
const ANSWER_WITHIN: std::time::Duration = std::time::Duration::from_secs(3);

/// How long a question that is answered in one go may look, in milliseconds. What it
/// has found by then must still be written and sent.
#[cfg(unix)]
fn time_to_look(configured_ms: u64) -> u64 {
    configured_ms.min(ANSWER_WITHIN.as_millis() as u64 * 4 / 5)
}

#[derive(Clone)]
pub(crate) struct Mesh {
    client: reqwest::Client,
}

impl Mesh {
    pub async fn send(&self, id: &str, body: Value) -> Result<Value> {
        let mut nonce = [0u8; 16];
        getrandom::fill(&mut nonce).map_err(|_| anyhow::anyhow!("mesh request id unavailable"))?;
        let request = json!({"peer":id,"service":"grepmesh","task_id":u128::from_le_bytes(nonce).to_string(),"body":body});
        let response: Value = self
            .client
            .post("http://localhost/v1/send")
            .json(&request)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            response.get("error").is_none(),
            "GrepMesh peer: {}",
            response["error"]
        );
        Ok(response)
    }
}

#[cfg(not(unix))]
pub(crate) async fn attach(_: &mut MeshService, _: SearchJobs) -> Result<()> {
    Ok(())
}

#[cfg(unix)]
pub(crate) async fn attach(service: &mut MeshService, jobs: SearchJobs) -> Result<()> {
    use crate::topology::Topology;
    use std::{
        collections::BTreeMap, env, os::unix::fs::MetadataExt, path::PathBuf, sync::Arc,
        time::Duration,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{UnixListener, UnixStream},
    };
    let Some(socket) = env::var_os("GREPMESH_MESHD_SOCKET") else {
        return Ok(());
    };
    let socket = PathBuf::from(socket);
    let dir = socket
        .parent()
        .ok_or_else(|| anyhow::anyhow!("missing meshd directory"))?;
    let meta = dir.metadata()?;
    ensure!(
        dir.is_absolute() && meta.mode() & 0o077 == 0,
        "meshd requires a private socket directory"
    );
    let uid = meta.uid();
    let path = dir.join("grepmesh.sock");
    if path.try_exists()? {
        use std::os::unix::fs::FileTypeExt;
        ensure!(
            path.symlink_metadata()?.file_type().is_socket()
                && matches!(UnixStream::connect(&path).await,Err(e) if e.kind()==std::io::ErrorKind::ConnectionRefused),
            "GrepMesh service socket in use"
        );
        std::fs::remove_file(&path)?;
    }
    let grants: BTreeMap<String, String> =
        serde_json::from_str(&env::var("GREPMESH_TRUSTED_READERS")?)?;
    let listener = UnixListener::bind(path)?;
    let mesh = Mesh {
        client: reqwest::Client::builder()
            .unix_socket(socket)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(4))
            .build()?,
    };
    let host = service.local.host_id.clone();
    let topology = service.topology.clone();
    let pinned = topology.read().unwrap().peers.clone();
    let mut local = service.clone();
    // An inbound request terminates here. It cannot fan out with this node's rights.
    local.topology = Arc::new(std::sync::RwLock::new(Topology::new(host.clone(), vec![])));
    let grants = Arc::new(grants);
    let inbound = grants.clone();
    tokio::spawn(async move {
        let slots = Arc::new(tokio::sync::Semaphore::new(16));
        while let Ok((mut stream, _)) = listener.accept().await {
            if !stream.peer_cred().is_ok_and(|c| c.uid() == uid) {
                continue;
            }
            let Ok(slot) = slots.clone().try_acquire_owned() else {
                continue;
            };
            let (local, jobs, grants) = (local.clone(), jobs.clone(), inbound.clone());
            tokio::spawn(async move {
                let _slot = slot;
                let _ = tokio::time::timeout(ANSWER_WITHIN, async {
                    let mut buf = Vec::new();
                    (&mut stream).take(131073).read_to_end(&mut buf).await?;
                    ensure!(buf.len() <= 131072, "oversized mesh request");
                    let req: Value = serde_json::from_slice(&buf)?;
                    let result = dispatch(&local, &jobs, &grants, req)
                        .await
                        .unwrap_or_else(|e| json!({"error":e.to_string()}));
                    let bytes = serde_json::to_vec(&result)?;
                    if bytes.len() > 131072 {
                        stream
                            .write_all(br#"{"error":"narrow the query or read a smaller range"}"#)
                            .await?;
                    } else {
                        stream.write_all(&bytes).await?;
                    }
                    stream.shutdown().await?;
                    Ok::<_, anyhow::Error>(())
                })
                .await;
            });
        }
    });
    service.mesh = Some(mesh.clone());
    tokio::spawn(async move {
        let mut routes = Routes::default();
        loop {
            if let Ok(next) = greet_all(&mesh, &host, &grants, &routes).await {
                routes = next;
                if let Ok(mut current) = topology.write() {
                    *current = Topology::new(host.clone(), with_routes(&pinned, &routes, &grants));
                }
            }
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    });
    Ok(())
}

/// Greet every granted machine that meshd lists, and say which routes to use now.
#[cfg(unix)]
async fn greet_all(
    mesh: &Mesh,
    host: &str,
    grants: &std::collections::BTreeMap<String, String>,
    routes: &Routes,
) -> Result<Routes> {
    let listed: Value = mesh
        .client
        .get("http://localhost/v1/peers")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut greetings = Vec::new();
    for id in listed["peers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        let Some(name) = grants.get(id).filter(|name| *name != host) else {
            continue;
        };
        let answer = mesh.send(id, json!({"name":"hello"})).await;
        greetings.push((id.to_owned(), greeting(answer.ok().as_ref(), name)));
    }
    Ok(next_routes(routes, greetings))
}

#[cfg(unix)]
async fn dispatch(
    local: &MeshService,
    jobs: &SearchJobs,
    grants: &std::collections::BTreeMap<String, String>,
    req: Value,
) -> Result<Value> {
    let id = req["peer"].as_str().unwrap_or_default();
    ensure!(grants.contains_key(id), "no GrepMesh grant for peer");
    let body = &req["body"];
    match body["name"].as_str().unwrap_or_default() {
        "hello" => Ok(json!({"host":local.local.host_id})),
        "find_paths" => {
            let mut hurried = local.clone();
            let limits = &mut hurried.local.limits;
            limits.overall_timeout_ms = time_to_look(limits.overall_timeout_ms);
            crate::server::call_tool(&hurried, jobs, body.clone()).await
        }
        "search_text" | "search_status" | "read_text" | "list_locations" | "list_directory"
        | "disk_usage" => crate::server::call_tool(local, jobs, body.clone()).await,
        _ => anyhow::bail!("not a peer read operation"),
    }
}

#[cfg(all(test, unix))]
pub(crate) mod tests {
    use super::*;
    use crate::{
        backend::LocalBackend,
        topology::{PeerConfig, Topology},
    };
    use std::{
        collections::BTreeMap,
        os::unix::fs::PermissionsExt,
        path::{Path, PathBuf},
        sync::{
            atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
            Arc,
        },
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{UnixListener, UnixStream},
        sync::Mutex,
    };

    /// `attach` reads the process environment, so the scenarios set it in turn.
    static ENVIRONMENT: Mutex<()> = Mutex::const_new(());

    const BAD_GATEWAY: &[u8] =
        b"HTTP/1.1 502 Bad Gateway\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";

    /// What meshd does with a question about a search.
    pub(crate) enum Fault {
        None,
        BadGateway,
        /// The other machine gets the question, its answer is lost.
        LostAnswer,
        Silence,
    }

    /// The fault for a question: its number (0 starts the search), and whether an
    /// earlier answer already brought places.
    pub(crate) type Faults = fn(usize, bool) -> Fault;

    #[derive(Default)]
    struct Seen {
        questions: AtomicUsize,
        places: AtomicBool,
    }

    /// The part of meshd that carries a request to the other machine's GrepMesh.
    async fn carry(
        mut caller: UnixStream,
        target: PathBuf,
        faults: Faults,
        seen_before: Arc<Seen>,
    ) {
        let (mut seen, mut chunk) = (Vec::new(), [0u8; 8192]);
        // The body is one JSON object, so it is whole as soon as it parses.
        let mut request: Value = loop {
            let read = caller.read(&mut chunk).await.unwrap();
            assert!(read > 0, "request cut short");
            seen.extend_from_slice(&chunk[..read]);
            let text = String::from_utf8_lossy(&seen);
            if let Some((_, body)) = text.split_once("\r\n\r\n") {
                if let Ok(body) = serde_json::from_str(body) {
                    break body;
                }
            }
        };
        let mut lost = false;
        if request["body"]["name"] != "hello" {
            let question = seen_before.questions.fetch_add(1, Relaxed);
            match faults(question, seen_before.places.load(Relaxed)) {
                Fault::None => {}
                Fault::BadGateway => {
                    caller.write_all(BAD_GATEWAY).await.unwrap();
                    return;
                }
                Fault::LostAnswer => lost = true,
                Fault::Silence => return std::future::pending().await,
            }
        }
        request["peer"] = json!("id-a");
        let mut peer = UnixStream::connect(target).await.unwrap();
        peer.write_all(request.to_string().as_bytes())
            .await
            .unwrap();
        peer.shutdown().await.unwrap();
        let mut answer = Vec::new();
        peer.read_to_end(&mut answer).await.unwrap();
        if String::from_utf8_lossy(&answer).contains(".txt") {
            seen_before.places.store(true, Relaxed);
        }
        if lost {
            caller.write_all(BAD_GATEWAY).await.unwrap();
            return;
        }
        let head = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            answer.len()
        );
        caller.write_all(head.as_bytes()).await.unwrap();
        caller.write_all(&answer).await.unwrap();
    }

    /// A meshd that lists machine B and answers its greetings from the script.
    async fn greetings_of_b(answers: &'static [&'static [u8]]) -> (tempfile::TempDir, Mesh) {
        let wire = tempfile::tempdir().unwrap();
        let socket = wire.path().join("meshd.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        tokio::spawn(async move {
            let mut answers = answers.iter();
            while let Ok((mut caller, _)) = listener.accept().await {
                let mut chunk = [0u8; 8192];
                let read = caller.read(&mut chunk).await.unwrap();
                let answer = match chunk[..read].starts_with(b"GET /v1/peers") {
                    true => ok(r#"{"peers":["id-b"]}"#),
                    false => answers.next().unwrap().to_vec(),
                };
                caller.write_all(&answer).await.unwrap();
            }
        });
        let client = reqwest::Client::builder()
            .unix_socket(socket)
            .no_proxy()
            .build()
            .unwrap();
        (wire, Mesh { client })
    }

    fn ok(body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    #[tokio::test]
    async fn one_missed_greeting_does_not_send_the_next_search_to_another_address() {
        const HELLO: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 12\r\nconnection: close\r\n\r\n{\"host\":\"B\"}";
        let (_wire, mesh) = greetings_of_b(&[HELLO, BAD_GATEWAY]).await;
        let grants = BTreeMap::from([("id-b".to_owned(), "B".to_owned())]);
        let plain = |url: &str| PeerConfig {
            host_id: "B".into(),
            local_url: url.into(),
            routable_url: url.into(),
            gptadmin_proxy_url: None,
            gptadmin_relay_url: None,
        };
        let mut routes = Routes::default();
        for _ in 0..2 {
            routes = greet_all(&mesh, "A", &grants, &routes).await.unwrap();
            let peers = with_routes(&[plain("http://b.invalid/mcp")], &routes, &grants);
            let urls: Vec<_> = peers.iter().map(|p| p.local_url.as_str()).collect();
            assert_eq!(urls, ["meshd://id-b"]);
        }
    }

    fn service(host: &str, root: &Path, peers: Vec<PeerConfig>) -> MeshService {
        let local = LocalBackend::new(host, root, Default::default());
        MeshService::new(local, Topology::new(host, peers))
    }

    #[tokio::test]
    async fn dispatches_disk_usage_for_a_granted_mesh_peer() {
        let root = tempfile::tempdir().unwrap();
        let local = service("A", root.path(), vec![]);
        let jobs = SearchJobs::default();
        let grants = BTreeMap::from([("id-b".to_owned(), "B".to_owned())]);
        let request = json!({
            "peer": "id-b",
            "body": {"name": "disk_usage", "arguments": {}}
        });

        let error = dispatch(&local, &jobs, &grants, request)
            .await
            .expect_err("empty test service has no configured disk usage roots");
        assert!(error.to_string().contains("missing field `host`"));
    }

    fn question() -> Value {
        json!({"query":"cedar_needle","hosts":["B"],"mode":"literal","limit":1000})
    }

    /// Search machine B from machine A for a word that 60 files of B hold.
    async fn search_over_mesh(faults: Faults) -> Value {
        search_and_count_jobs(faults).await.0
    }

    /// The same, with the number of searches that ran on B.
    async fn search_and_count_jobs(faults: Faults) -> (Value, usize) {
        let (_files, a, jobs_of_b) = machine_a(faults).await;
        let jobs = SearchJobs::default();
        let job = jobs
            .start(a, serde_json::from_value(question()).unwrap())
            .unwrap();
        for _ in 0..200 {
            if !jobs.is_running(&job) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        (jobs.snapshot(&job).unwrap(), jobs_of_b.count())
    }

    /// Machine A with its mesh to machine B, and the folders both stand on.
    pub(crate) async fn machine_a(
        faults: Faults,
    ) -> ([tempfile::TempDir; 3], MeshService, SearchJobs) {
        machine_a_with(faults, |service, _| service).await
    }

    async fn machine_a_with(
        faults: Faults,
        configure: fn(MeshService, &Path) -> MeshService,
    ) -> ([tempfile::TempDir; 3], MeshService, SearchJobs) {
        let (files_a, files_b, wire) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        for number in 0..60 {
            let long = "x".repeat(3_000);
            let text = format!("{long}\n{long} cedar_needle\n{long}\n");
            std::fs::write(files_b.path().join(format!("{number}.txt")), text).unwrap();
        }
        std::fs::set_permissions(wire.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let meshd = wire.path().join("meshd.sock");
        let target = wire.path().join("grepmesh.sock");
        let listener = UnixListener::bind(&meshd).unwrap();
        let seen = Arc::new(Seen::default());
        tokio::spawn(async move {
            while let Ok((caller, _)) = listener.accept().await {
                tokio::spawn(carry(caller, target.clone(), faults, seen.clone()));
            }
        });

        let environment = ENVIRONMENT.lock().await;
        std::env::set_var("GREPMESH_MESHD_SOCKET", &meshd);
        std::env::set_var("GREPMESH_TRUSTED_READERS", r#"{"id-a":"A"}"#);
        let mut b = configure(service("B", files_b.path(), vec![]), files_b.path());
        let jobs_of_b = SearchJobs::default();
        attach(&mut b, jobs_of_b.clone()).await.unwrap();
        drop(environment);

        let url = "meshd://id-b".to_owned();
        let mut a = configure(
            service(
                "A",
                files_a.path(),
                vec![PeerConfig {
                    host_id: "B".into(),
                    local_url: url.clone(),
                    routable_url: url,
                    gptadmin_proxy_url: None,
                    gptadmin_relay_url: None,
                }],
            ),
            files_a.path(),
        );
        a.native_full_access = true;
        a.mesh = b.mesh.clone();
        ([files_a, files_b, wire], a, jobs_of_b)
    }

    /// A synthetic snapshot, not a real disk scan. Each fixture node gets its own
    /// receipt so a local answer cannot masquerade as the peer's answer.
    fn with_disk_snapshot(service: MeshService, root: &Path) -> MeshService {
        use crate::disk_usage::{snapshot, DiskUsageConfig, Entry, Totals};

        let finished = if service.local.host_id == "A" {
            110
        } else {
            220
        };
        let config = DiskUsageConfig {
            roots: vec![root.to_path_buf()],
            snapshot_dir: root.join("snapshots"),
            ..Default::default()
        };
        let header = snapshot::Header::new(root, 1, finished, &Totals::default(), vec![]);
        let entries = [Entry {
            path: root.to_string_lossy().into_owned(),
            kib: 4096,
            changed: 0,
            dir: true,
            ..Default::default()
        }];
        snapshot::write(
            &snapshot::file_for(&config.snapshot_dir, root),
            &header,
            &entries,
        )
        .unwrap();
        service.with_disk_usage(config)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wildcard_disk_usage_crosses_native_mesh_and_keeps_partial_answers() {
        let cases: [(Faults, bool); 2] = [
            (|_, _| Fault::None, false),
            (|_, _| Fault::BadGateway, true),
        ];
        for (faults, partial) in cases {
            let (_files, a, _jobs_of_b) = machine_a_with(faults, with_disk_snapshot).await;
            let answer = crate::server::call_tool(
                &a,
                &SearchJobs::default(),
                json!({"name":"disk_usage", "arguments":{"host":"*"}}),
            )
            .await
            .unwrap();
            let data: Value = crate::mcp::decode_tool_result(answer).unwrap();
            assert_eq!(data["partial"], partial, "{data}");
            let hosts = data["hosts"].as_array().unwrap();
            let statuses = data["host_status"].as_array().unwrap();
            assert_eq!(hosts.len(), 2, "{data}");
            assert_eq!(statuses.len(), 2, "{data}");
            let host = |id: &str| hosts.iter().find(|row| row["host"] == id).unwrap();
            let status = |id: &str| statuses.iter().find(|row| row["host_id"] == id).unwrap();
            assert_eq!(host("A")["disks"][0]["measured"]["finished"], 110, "{data}");
            assert_eq!(status("A")["state"], "ok");
            if partial {
                assert!(host("B")["error"].is_string(), "{data}");
                assert_eq!(status("B")["state"], "failed");
            } else {
                assert_eq!(host("B")["disks"][0]["measured"]["finished"], 220, "{data}");
                assert_eq!(status("B")["state"], "ok");
            }
        }
    }

    fn assert_whole(data: &Value) {
        let found = data["results"].as_array().unwrap().len();
        assert_eq!(found, 60, "{}", data["host_status"]);
        assert_eq!(data["state"], "complete", "{}", data["host_status"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_page_of_long_lines_from_another_machine_arrives_whole() {
        assert_whole(&search_over_mesh(|_, _| Fault::None).await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_broken_answer_between_pages_does_not_end_the_search() {
        assert_whole(
            &search_over_mesh(|question, _| match question {
                1 => Fault::BadGateway,
                _ => Fault::None,
            })
            .await,
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_machine_that_stops_answering_is_named_as_partial() {
        let data = search_over_mesh(|question, _| match question {
            0 => Fault::None,
            _ => Fault::BadGateway,
        })
        .await;
        let status = &data["host_status"][0];
        assert_eq!(status["host_id"], "B");
        assert_eq!(status["state"], "partial", "{status}");
        assert!(status["error"].as_str().unwrap().contains("polling failed"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn places_that_arrived_stay_when_the_machine_falls_silent() {
        let (_files, a, _) = machine_a(|_, places| match places {
            true => Fault::Silence,
            false => Fault::None,
        })
        .await;
        let found = a
            .call_search(serde_json::from_value(question()).unwrap())
            .await
            .unwrap();
        let places = found.data["results"].as_array().unwrap().len();
        assert!(places > 0, "{:?}", found.host_status);
        assert!(found.partial);
    }

    #[test]
    fn looking_ends_before_the_answer_is_due() {
        assert_eq!(time_to_look(20_000), 2_400);
        assert_eq!(time_to_look(500), 500);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn folders_found_on_a_big_machine_arrive_before_the_mesh_gives_up() {
        let ([_a, files_b, _wire], a, _) = machine_a(|_, _| Fault::None).await;
        std::fs::create_dir(files_b.path().join("cedar-project")).unwrap();
        // More folders than can be read in the time of one mesh answer.
        for number in 0..200 {
            for inner in 0..200 {
                let folder = files_b.path().join(format!("other/{number}/{inner}"));
                std::fs::create_dir_all(folder).unwrap();
            }
        }
        let question = json!({"pattern":"*cedar-project*","hosts":["B"]});
        let found = a
            .call_find_paths(serde_json::from_value(question).unwrap())
            .await
            .unwrap();
        let paths = found.data["results"].to_string();
        assert!(paths.contains("cedar-project/"), "{:?}", found.host_status);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lost_first_answer_neither_loses_the_machine_nor_doubles_its_work() {
        let first_undelivered: Faults = |question, _| match question {
            0 => Fault::BadGateway,
            _ => Fault::None,
        };
        let first_answer_lost: Faults = |question, _| match question {
            0 => Fault::LostAnswer,
            _ => Fault::None,
        };
        for faults in [first_undelivered, first_answer_lost] {
            let (data, searches) = search_and_count_jobs(faults).await;
            assert_whole(&data);
            assert_eq!(searches, 1);
        }
    }
}

use axum::{
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::get,
    Router,
};
use reqwest::Client;
use serde_json::{json, Value};
use std::{
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tempfile::TempDir;

const ORIGIN: &str = "https://grepmesh.test";
const A: &str = "qa_user=a";
const B: &str = "qa_user=b";

struct Harness {
    _temp: TempDir,
    child: Child,
    hub: tokio::task::JoinHandle<()>,
    base: String,
    client: Client,
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.hub.abort();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

impl Harness {
    async fn start(native: bool) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("corpus");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("note.txt"), "authorized fixture\n").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().route(
            "/check",
            get(|headers: HeaderMap| async move {
                match headers.get("cookie").and_then(|v| v.to_str().ok()) {
                    Some(A) => [("x-gptadmin-user", "a")].into_response(),
                    Some(B) => [("x-gptadmin-user", "b")].into_response(),
                    _ => StatusCode::UNAUTHORIZED.into_response(),
                }
            }),
        );
        let hub = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let local_port = free_port();
        let config = json!({"host_id":"local","bind":format!("127.0.0.1:{}",free_port()),
            "local_bind":format!("127.0.0.1:{local_port}"),"root":root,"index_enabled":false});
        let config_path: PathBuf = temp.path().join("config.json");
        std::fs::write(&config_path, config.to_string()).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_grepmesh-mcp"));
        command
            .arg("--config")
            .arg(config_path)
            .env("GREPMESH_BROWSER_REQUIRE_SSO", "1")
            .env("GREPMESH_BROWSER_HUB_URL", &endpoint)
            .env_remove("GREPMESH_BROWSER_OWNER")
            .env("GREPMESH_BROWSER_ORIGIN", ORIGIN)
            .env_remove("GREPMESH_BROWSER_HUB_TOKEN")
            .env_remove("GREPMESH_BROWSER_SSO_URL")
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        if native {
            command
                .env("GREPMESH_BROWSER_OWNER", "a")
                .env("GREPMESH_BROWSER_SSO_URL", format!("{endpoint}/check"))
                .env("GREPMESH_FULL_ACCESS_KEY", "x".repeat(32))
                .env("GREPMESH_OWNER_KEY", "y".repeat(32))
                .env("GREPMESH_ACCESS_FILE", temp.path().join("clients.json"))
                .env("GREPMESH_OWNER_ROOTS", json!([temp.path()]).to_string());
        }
        let mut child = command.spawn().unwrap();
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(6))
            .build()
            .unwrap();
        let base = format!("http://127.0.0.1:{local_port}");
        for _ in 0..600 {
            if client.get(&base).send().await.is_ok() {
                return Self {
                    _temp: temp,
                    child,
                    hub,
                    base,
                    client,
                };
            }
            if child.try_wait().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let _ = child.kill();
        let status = child.wait();
        let mut diagnostic = String::new();
        if let Some(stderr) = child.stderr.take() {
            use std::io::Read;
            let _ = stderr.take(8192).read_to_string(&mut diagnostic);
        }
        panic!("protected console did not start: {status:?}: {diagnostic}");
    }

    async fn post(&self, path: &str, cookie: &str, body: Value) -> reqwest::Response {
        self.client
            .post(format!("{}{path}", self.base))
            .header("Cookie", cookie)
            .header("Origin", ORIGIN)
            .json(&body)
            .send()
            .await
            .unwrap()
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_owner_uses_local_policy_without_hub_profile() {
    let h = Harness::start(true).await;
    let rpc = json!({"jsonrpc":"2.0","id":1,"method":"tools/list"});
    for (key, status) in [("x", StatusCode::UNAUTHORIZED), ("y", StatusCode::OK)] {
        assert_eq!(
            h.client
                .post(format!("{}/mcp", h.base))
                .bearer_auth(key.repeat(32))
                .json(&rpc)
                .send()
                .await
                .unwrap()
                .status(),
            status
        );
    }
    let browse = json!({"host":"local","path":h._temp.path()});
    let call = json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{
        "name":"list_directory","arguments":browse,
        "_meta":{"io.gptadmin/filesystem-acl":{"read_roots":["/"]}}
    }});
    for owner in [false, true] {
        let client = h.client.post(format!("{}/mcp", h.base)).json(&call);
        let response = if owner {
            client.bearer_auth("y".repeat(32))
        } else {
            client
        }
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
        assert_eq!(response.get("result").is_some(), owner, "{response}");
    }
    for path in ["/mcp/full", "/mcp/owner"] {
        assert_eq!(
            h.client
                .post(format!("{}{path}", h.base))
                .json(&rpc)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
    }
    assert_eq!(
        h.post("/api/browse", A, browse.clone()).await.status(),
        StatusCode::OK
    );
    assert_eq!(
        h.post("/api/browse", B, browse.clone()).await.status(),
        StatusCode::FORBIDDEN
    );
    let forged = h
        .client
        .post(format!("{}/api/browse", h.base))
        .header("Origin", ORIGIN)
        .header("X-GPTAdmin-User", "a")
        .json(&browse)
        .send()
        .await
        .unwrap();
    assert_eq!(forged.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn reader_is_confined_and_revocation_applies_on_the_next_request() {
    use sha2::{Digest, Sha256};
    let h = Harness::start(true).await;
    let url = format!("{}/mcp", h.base);
    let rpc = |key: &str, name: &str, arguments: Value| {
        h.client.post(&url).bearer_auth(key.repeat(32)).json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":name,"arguments":arguments}}))
    };
    let grant = json!({"action":"grant","client":"qa","sha256":format!("{:x}",Sha256::digest("z".repeat(32))),"profile":"reader"});
    let response = rpc("y", "access", grant)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert!(response.get("result").is_some(), "{response}");
    for (dir, allowed) in [
        (h._temp.path().join("corpus"), true),
        (h._temp.path().to_owned(), false),
    ] {
        let response = rpc("z", "list_directory", json!({"host":"local","path":dir}))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(response.get("result").is_some(), allowed, "{response}");
    }
    let revoke = json!({"action":"revoke","client":"qa"});
    assert!(rpc("z", "access", revoke.clone())
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()
        .get("error")
        .is_some());
    assert!(h
        .client
        .post(format!("{}/api/access", h.base))
        .bearer_auth("y".repeat(32))
        .json(&revoke)
        .send()
        .await
        .unwrap()
        .status()
        .is_success());
    assert_eq!(
        rpc("z", "list_locations", json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protected_console_without_broker_never_falls_back_to_local_reads() {
    let h = Harness::start(false).await;
    assert_eq!(
        h.post("/api/search", A, json!({"query":"fixture"}))
            .await
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        h.post(
            "/api/browse",
            A,
            json!({"host":"local","path":h._temp.path()})
        )
        .await
        .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}

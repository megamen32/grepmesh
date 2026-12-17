use grepmesh::{
    backend::LocalBackend,
    mcp::{MeshService, SearchArgs},
    topology::{PeerConfig, Topology},
};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    io::{Read, Write},
    net::TcpListener,
    thread,
    time::Duration,
};

// call_search is the trusted boundary after authenticated shell metadata has
// been checked. Model that metadata here; raw MCP arguments cannot grant it.
fn verified_peer_test_acl() -> serde_json::Value {
    serde_json::json!({
        "version": 1,
        "profile_id": "qa-peer-profile",
        "profile_version": 7,
        "roots_digest": "a".repeat(64),
        "job_id": "qa-peer-job",
        "target": "shell:server-100",
        "tool": "mcp_call",
        "args_sha256": "b".repeat(64),
        "read_roots": ["/peer-canary.txt"],
        "write_roots": null
    })
}

struct ProxyEnvironmentGuard {
    previous: Vec<(&'static str, Option<OsString>)>,
}

impl ProxyEnvironmentGuard {
    fn poison(proxy_url: String) -> Self {
        let values = [
            ("HTTP_PROXY", Some(proxy_url)),
            ("http_proxy", None),
            ("HTTPS_PROXY", None),
            ("https_proxy", None),
            ("ALL_PROXY", None),
            ("all_proxy", None),
            ("NO_PROXY", None),
            ("no_proxy", None),
        ];
        let previous = values
            .iter()
            .map(|(key, value)| {
                let old = std::env::var_os(key);
                match value {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
                (*key, old)
            })
            .collect();
        Self { previous }
    }
}

impl Drop for ProxyEnvironmentGuard {
    fn drop(&mut self) {
        for (key, value) in self.previous.drain(..) {
            match value {
                Some(value) => std::env::set_var(key, value),
                None => std::env::remove_var(key),
            }
        }
    }
}

#[tokio::test]
async fn peer_dispatch_bypasses_a_poisoned_proxy_and_keeps_bearer_auth() {
    let peer_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let peer_url = format!(
        "http://127.0.0.1:{}/mcp",
        peer_listener.local_addr().unwrap().port()
    );
    let poison_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let poison_url = format!(
        "http://127.0.0.1:{}",
        poison_listener.local_addr().unwrap().port()
    );
    drop(poison_listener);
    let _proxy_environment = ProxyEnvironmentGuard::poison(poison_url);

    let peer = thread::spawn(move || {
        let (mut stream, _) = peer_listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut request = [0u8; 4096];
        let read = stream.read(&mut request).unwrap();
        let request = String::from_utf8_lossy(&request[..read]).to_ascii_lowercase();
        assert!(request.starts_with("post /mcp "));
        assert!(request.contains("authorization: bearer peer-test-token"));
        assert!(request.contains("mcp-protocol-version: 2026-07-28"));

        let result_text = serde_json::json!({
            "request_id": "peer-proxy", "origin_host": "A", "hop_count": 1,
            "host_id": "B", "partial": false, "truncated": false,
            "results": [{
                "host_id": "B", "path": "/peer-canary.txt", "line_number": 1,
                "column": 1, "text": "peer proxy canary", "context": []
            }],
            "host_status": [{"host_id": "B", "ok": true, "error": null}]
        })
        .to_string();
        let body = serde_json::json!({
            "jsonrpc": "2.0", "id": 1,
            "result": {"content": [{"type": "text", "text": result_text}], "isError": false}
        })
        .to_string();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
        .unwrap();
    });

    let root = tempfile::tempdir().unwrap();
    let backend = LocalBackend::from_config(
        "A",
        root.path(),
        Default::default(),
        BTreeMap::new(),
        vec![],
        None,
    );
    let service = MeshService::new(
        backend,
        Topology::new(
            "A",
            vec![PeerConfig {
                host_id: "B".into(),
                local_url: "http://127.0.0.1:1/mcp".into(),
                routable_url: peer_url,
                gptadmin_proxy_url: None,
                gptadmin_relay_url: None,
            }],
        ),
    )
    .with_peer_auth_token(Some("peer-test-token".into()));

    let result = service
        .call_search(
            serde_json::from_value::<SearchArgs>(serde_json::json!({
                "query": "peer proxy canary",
                "verbose": true,
                "hosts": "B",
                "request_id": "peer-proxy-request",
                "filesystem_acl": verified_peer_test_acl(),
                "origin_host": null,
                "hop_count": null,
                "limit": 10,
                "context_lines": 0,
                "mode": "literal",
                "path_globs": [],
                "roots": []
            }))
            .unwrap(),
        )
        .await
        .unwrap();

    assert!(!result.partial, "{:?}", result.host_status);
    assert_eq!(result.data["results"][0]["host_id"], "B");
    peer.join().unwrap();
}

#[tokio::test]
async fn unreachable_peer_never_calls_a_legacy_proxy() {
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    proxy.set_nonblocking(true).unwrap();
    let root = tempfile::tempdir().unwrap();
    let service = MeshService::new(
        LocalBackend::from_config(
            "A",
            root.path(),
            Default::default(),
            BTreeMap::new(),
            vec![],
            None,
        ),
        Topology::new(
            "A",
            vec![PeerConfig {
                host_id: "B".into(),
                local_url: "http://127.0.0.1:1/mcp".into(),
                routable_url: "http://127.0.0.1:1/mcp".into(),
                gptadmin_proxy_url: Some(format!("http://{}", proxy.local_addr().unwrap())),
                gptadmin_relay_url: None,
            }],
        ),
    );

    let result = service
        .call_search(
            serde_json::from_value::<SearchArgs>(serde_json::json!({
                "query": "unreachable",
                "verbose": false,
                "hosts": "B",
                "request_id": "missing-gptadmin-fallback",
                "filesystem_acl": verified_peer_test_acl(),
                "origin_host": null,
                "hop_count": null,
                "limit": 10,
                "context_lines": 0,
                "mode": "literal",
                "path_globs": [],
                "roots": []
            }))
            .unwrap(),
        )
        .await
        .unwrap();

    assert!(result.partial);
    assert!(result.host_status[0].error.is_some());
    assert_eq!(
        proxy.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn topology_refresh_does_not_resurrect_stale_proxies() {
    let root = tempfile::tempdir().unwrap();
    let service = MeshService::new(
        LocalBackend::from_config(
            "A",
            root.path(),
            Default::default(),
            BTreeMap::new(),
            vec![],
            None,
        ),
        Topology::new(
            "A",
            vec![PeerConfig {
                host_id: "B".into(),
                local_url: "http://127.0.0.1:9419/mcp".into(),
                routable_url: "http://192.0.2.10:9419/mcp".into(),
                gptadmin_proxy_url: Some("http://127.0.0.1:3126".into()),
                gptadmin_relay_url: None,
            }],
        ),
    );

    service.replace_topology(Topology::new(
        "A",
        vec![PeerConfig {
            host_id: "B".into(),
            local_url: "http://127.0.0.1:9419/mcp".into(),
            routable_url: "http://192.0.2.11:9419/mcp".into(),
            gptadmin_proxy_url: None,
            gptadmin_relay_url: None,
        }],
    ));

    let peer = service.topology.read().unwrap().peer("B").unwrap().clone();
    assert_eq!(peer.routable_url, "http://192.0.2.11:9419/mcp");
    assert!(peer.gptadmin_proxy_url.is_none());
}

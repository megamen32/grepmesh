//! One MCP search call over HTTP: places arrive before a slow machine is done.
use futures::StreamExt;
use serde_json::{json, Value};
use std::{
    net::TcpListener,
    process::{Child, Command, Stdio},
    time::Duration,
};

const OWNER: &str = "grepmesh-loopback-stream-test-owner-key";

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

#[tokio::test]
async fn a_streamed_search_tells_places_while_a_slow_machine_is_still_looking() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("files");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("a.txt"), "stream_marker here\n").unwrap();
    // A machine that accepts the question and answers nothing for a while.
    let slow = TcpListener::bind("127.0.0.1:0").unwrap();
    let slow_url = format!("http://{}/mcp", slow.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in slow.incoming() {
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_secs(3));
                drop(stream);
            });
        }
    });
    let port = free_port();
    let config = temp.path().join("config.json");
    let settings = json!({
        "host_id": "fast", "bind": format!("127.0.0.1:{port}"), "root": root,
        "index_enabled": false,
        "peers": [{"host_id": "slow", "local_url": slow_url, "routable_url": slow_url}],
    });
    std::fs::write(&config, settings.to_string()).unwrap();
    let _server = Server(
        Command::new(env!("CARGO_BIN_EXE_grepmesh-mcp"))
            .env("GREPMESH_OWNER_KEY", OWNER)
            .env_remove("GREPMESH_MESHD_SOCKET")
            .env_remove("GREPMESH_OWNER_ROOTS")
            .env_remove("GREPMESH_DIRECT_READERS")
            .arg("--config")
            .arg(&config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let url = format!("http://127.0.0.1:{port}/mcp");
    let call = json!({"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {
        "name": "search", "_meta": {"progressToken": "p"},
        "arguments": {"query": "stream_marker", "hosts": "*"},
    }});
    let client = reqwest::Client::new();
    let mut tries = 0;
    let response = loop {
        let sent = client
            .post(&url)
            .bearer_auth(OWNER)
            .header("Accept", "application/json, text/event-stream")
            .json(&call)
            .send()
            .await;
        match sent {
            Ok(response) => break response,
            Err(_) if tries < 200 => tries += 1,
            Err(error) => panic!("{error}"),
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert!(response.status().is_success(), "{}", response.status());
    let mut body = response.bytes_stream();
    let mut text = String::new();
    let mut events = Vec::<Value>::new();
    let read = async {
        while let Some(chunk) = body.next().await {
            text.push_str(std::str::from_utf8(&chunk.unwrap()).unwrap());
            while let Some(end) = text.find("\n\n") {
                let event: String = text.drain(..end + 2).collect();
                events.extend(
                    event
                        .lines()
                        .filter_map(|line| line.strip_prefix("data: "))
                        .map(|data| serde_json::from_str::<Value>(data).unwrap()),
                );
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(40), read)
        .await
        .unwrap();

    let partial = &events[0]["params"]["_meta"]["grepmesh/partial"];
    assert_eq!(events[0]["method"], "notifications/progress", "{events:?}");
    assert_eq!(
        partial["results"].as_array().unwrap().len(),
        1,
        "{events:?}"
    );
    assert_eq!(
        partial["pending_hosts"].as_array().unwrap().last().unwrap(),
        "slow"
    );
    let last = events.last().unwrap();
    assert_eq!(last["id"], 7);
    let answer: Value =
        serde_json::from_str(last["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(
        answer["results"][0]["data"], "stream_marker here",
        "{answer}"
    );
    assert_eq!(answer["state"], "complete");
    assert_eq!(
        answer["host_status"].as_array().unwrap().len(),
        2,
        "{answer}"
    );
}

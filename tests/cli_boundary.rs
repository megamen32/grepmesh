use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::Command;

use serde_json::{json, Value};

fn run_tool(name: &str, arguments: Value) -> Value {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let mut child = Command::new(env!("CARGO_BIN_EXE_grepmesh"))
        .args(["tool", name, "--args", &arguments.to_string(), "--json"])
        .env("GREPMESH_URL", url)
        .spawn()
        .unwrap();
    let (mut stream, _) = listener.accept().unwrap();
    let mut request = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        let read = stream.read(&mut buffer).unwrap();
        request.extend_from_slice(&buffer[..read]);
        if request.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    let body_start = request
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap()
        + 4;
    let headers = String::from_utf8_lossy(&request[..body_start]);
    let length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.trim()
                .eq_ignore_ascii_case("content-length")
                .then_some(value.trim())
        })
        .unwrap()
        .parse::<usize>()
        .unwrap();
    while request.len() < body_start + length {
        let read = stream.read(&mut buffer).unwrap();
        request.extend_from_slice(&buffer[..read]);
    }
    let captured: Value =
        serde_json::from_slice(&request[body_start..body_start + length]).unwrap();
    let body = json!({"jsonrpc":"2.0","id":captured["id"],"result":{"content":[{"type":"text","text":"{}"}]}}).to_string();
    write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    captured
}

#[test]
fn every_mcp_question_is_reachable_from_the_cli_with_the_same_request() {
    let cases = [
        ("search", json!({"query":"needle","rank":true})),
        ("search_status", json!({"job_id":"job","cursor":"next"})),
        (
            "find_paths",
            json!({"pattern":"needle","hosts":["archive"]}),
        ),
        (
            "read_text",
            json!({"host":"box","path":"/tmp/a","start_line":2}),
        ),
        ("list_locations", json!({})),
        ("list_directory", json!({"host":"box","path":"/tmp"})),
        ("find_duplicates", json!({"roots":["/tmp"]})),
        ("disk_usage", json!({"host":"box","name":"target"})),
        ("federated_sources", json!({})),
        (
            "federated_search",
            json!({"query":"needle","sources":["web"]}),
        ),
        (
            "ocr_extract",
            json!({"content_base64":"YWJj","input_type":"png"}),
        ),
        ("compute_status", json!({})),
    ];
    for (name, arguments) in cases {
        let request = run_tool(name, arguments.clone());
        assert_eq!(request["method"], "tools/call");
        assert_eq!(
            request["params"],
            json!({"name":name,"arguments":arguments})
        );
    }
}

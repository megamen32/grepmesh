use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::thread;

#[test]
fn complete_no_match_exits_one() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0; 8192];
        let _ = stream.read(&mut request).unwrap();
        let data = serde_json::json!({"partial":false,"truncated":false,"results":[]});
        let body = serde_json::json!({"result":{"content":[{"type":"text","text":data.to_string()}],"isError":false}}).to_string();
        write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
    });
    let output = Command::new(env!("CARGO_BIN_EXE_grepmesh"))
        .env("GREPMESH_URL", format!("http://{address}/mcp"))
        .env_remove("GREPMESH_PEER_TOKEN")
        .arg("no-match")
        .output()
        .unwrap();
    server.join().unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(output.stderr.is_empty());
}

#[test]
fn follows_cursors_and_reports_partial_coverage() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        for (page, partial) in [(1, false), (2, true)] {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0; 8192];
            let _ = stream.read(&mut request).unwrap();
            let data = if page == 1 {
                serde_json::json!({"state":"running","partial":true,"job_id":"job","cursor":"next","results":[{"host_id":"a","path":"/x","line_number":1,"text":"first"}]})
            } else {
                serde_json::json!({"state":"complete","partial":partial,"results":[{"host_id":"b","path":"/x","line_number":2,"text":"second"}]})
            };
            let body = serde_json::json!({"result":{"content":[{"type":"text","text":data.to_string()}],"isError":false}}).to_string();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
        }
    });
    let output = Command::new(env!("CARGO_BIN_EXE_grepmesh"))
        .env("GREPMESH_URL", format!("http://{address}/mcp"))
        .env_remove("GREPMESH_PEER_TOKEN")
        .arg("needle")
        .output()
        .unwrap();
    server.join().unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "a:/x:1:first\nb:/x:2:second\n"
    );
    assert!(String::from_utf8(output.stderr)
        .unwrap()
        .contains("partial"));
}

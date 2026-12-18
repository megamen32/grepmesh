use anyhow::{anyhow, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    io::{Read, Write},
    os::unix::net::UnixStream,
    path::Path,
    time::Duration,
};

pub(crate) const CLASS: &str = "ocr:image";
const MAX_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug)]
pub(crate) struct OutcomeUnknown;

impl std::fmt::Display for OutcomeUnknown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "mesh-core OCR outcome unknown")
    }
}

impl std::error::Error for OutcomeUnknown {}

#[derive(Debug)]
pub(crate) struct NotDispatched;

impl std::fmt::Display for NotDispatched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "connect mesh-core OCR socket")
    }
}

impl std::error::Error for NotDispatched {}

#[derive(Debug, PartialEq)]
pub(crate) enum OcrStep<'a> {
    Submit(&'a str),
    Peers,
    Held,
    Reuse(String),
}

pub(crate) fn plan<'a>(
    socket: Option<&'a str>,
    task: &str,
    hold: Option<(String, Option<String>)>,
) -> OcrStep<'a> {
    match hold {
        // A held task without a result is asked again under the same
        // content-hash id: mesh-core deduplicates it, so a lost response
        // never becomes a permanent hold.
        Some((id, None)) if id == task => socket.map_or(OcrStep::Held, OcrStep::Submit),
        Some((id, Some(result))) if id == task => OcrStep::Reuse(result),
        _ => socket
            .filter(|s| !s.is_empty())
            .map_or(OcrStep::Peers, OcrStep::Submit),
    }
}

#[derive(Debug, Deserialize)]
struct Response {
    status: String,
    #[serde(default)]
    result_base64: Option<String>,
}

pub(crate) fn stable_task_id(bytes: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(bytes);
    hash.update(CLASS.as_bytes());
    format!("ocr-{:x}", hash.finalize())
}

pub(crate) fn submit(socket: &Path, bytes: &[u8]) -> Result<String> {
    submit_with_timeout(socket, bytes, Duration::from_secs(31))
}

fn submit_with_timeout(socket: &Path, bytes: &[u8], timeout: Duration) -> Result<String> {
    if bytes.is_empty() || bytes.len() > MAX_BYTES {
        return Err(anyhow!("OCR task input exceeds 32 MiB limit"));
    }
    let body = serde_json::json!({
        "task": {"task_id": stable_task_id(bytes), "class": CLASS, "deadline_s": 30, "max_attempts": 3},
        "input_base64": STANDARD.encode(bytes), "mode": "auto"
    }).to_string();
    let mut stream = UnixStream::connect(socket).context(NotDispatched)?;
    submit_connected(&mut stream, &body, timeout).context(OutcomeUnknown)
}

fn submit_connected(stream: &mut UnixStream, body: &str, timeout: Duration) -> Result<String> {
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    write!(stream, "POST /v1/task/run HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body)?;
    stream.flush()?;
    let mut response = Vec::new();
    let deadline = std::time::Instant::now() + timeout;
    let mut buffer = [0u8; 8192];
    loop {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        anyhow::ensure!(!remaining.is_zero(), "mesh-core OCR request timed out");
        stream.set_read_timeout(Some(remaining))?;
        match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => {
                response.extend_from_slice(&buffer[..count]);
                if response.len() > MAX_BYTES * 2 {
                    return Err(anyhow!("mesh-core OCR response too large"));
                }
            }
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock
                    || error.kind() == std::io::ErrorKind::TimedOut =>
            {
                if std::time::Instant::now() >= deadline {
                    return Err(anyhow!("mesh-core OCR request timed out"));
                }
            }
            Err(error) => return Err(error.into()),
        }
    }
    let separator = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| anyhow!("invalid mesh-core HTTP response"))?;
    let head =
        std::str::from_utf8(&response[..separator]).context("invalid mesh-core HTTP headers")?;
    if !head.starts_with("HTTP/1.1 200 ") && !head.starts_with("HTTP/1.0 200 ") {
        return Err(anyhow!("mesh-core OCR HTTP request failed"));
    }
    let payload = &response[separator + 4..];
    let parsed: Response =
        serde_json::from_slice(payload).context("decode mesh-core OCR response")?;
    if parsed.status != "completed" {
        return Err(anyhow!("mesh-core OCR task did not complete"));
    }
    let encoded = parsed
        .result_base64
        .ok_or_else(|| anyhow!("mesh-core OCR result missing"))?;
    String::from_utf8(STANDARD.decode(encoded).context("decode OCR result")?)
        .context("mesh-core OCR result is not UTF-8")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{os::unix::net::UnixListener, thread};
    #[test]
    fn planner_respects_content_even_without_socket() {
        assert_eq!(plan(Some("socket"), "a", None), OcrStep::Submit("socket"));
        assert_eq!(plan(None, "a", Some(("a".into(), None))), OcrStep::Held);
        assert_eq!(plan(None, "b", Some(("a".into(), None))), OcrStep::Peers);
        assert_eq!(
            plan(Some("socket"), "a", Some(("a".into(), None))),
            OcrStep::Submit("socket")
        );
        assert_eq!(
            plan(Some("socket"), "a", Some(("a".into(), Some("text".into())))),
            OcrStep::Reuse("text".into())
        );
        assert_eq!(
            plan(None, "a", Some(("a".into(), Some("ok".into())))),
            OcrStep::Reuse("ok".into())
        );
    }
    #[test]
    fn task_id_depends_on_image_and_class() {
        assert_eq!(stable_task_id(b"x"), stable_task_id(b"x"));
        assert_ne!(stable_task_id(b"x"), stable_task_id(b"y"));
    }

    fn fake_response(body: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("mesh.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let body = body.to_owned();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut chunk = [0; 256];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let count = stream.read(&mut chunk).unwrap();
                if count == 0 {
                    break;
                }
                request.extend_from_slice(&chunk[..count]);
            }
            let header_end = request
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .unwrap()
                + 4;
            let content_length = String::from_utf8_lossy(&request[..header_end])
                .lines()
                .find_map(|line| line.strip_prefix("Content-Length: "))
                .and_then(|value| value.trim().parse::<usize>().ok())
                .unwrap_or(0);
            while request.len() < header_end + content_length {
                let count = stream.read(&mut chunk).unwrap();
                if count == 0 {
                    break;
                }
                request.extend_from_slice(&chunk[..count]);
            }
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        });
        (dir, socket)
    }

    #[test]
    fn completed_task_decodes_result_and_error_is_returned() {
        let encoded = STANDARD.encode(b"fixture text");
        let (dir, socket) = fake_response(&format!(
            r#"{{"status":"completed","result_base64":"{encoded}"}}"#
        ));
        assert_eq!(submit(&socket, b"image").unwrap(), "fixture text");
        drop(dir);
        let (dir, socket) = fake_response(r#"{"status":"error"}"#);
        assert!(submit(&socket, b"image").is_err());
        drop(dir);
    }

    #[test]
    fn hanging_server_is_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("hang.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        thread::spawn(move || {
            let (_stream, _) = listener.accept().unwrap();
            thread::sleep(Duration::from_millis(250));
        });
        let started = std::time::Instant::now();
        assert!(submit_with_timeout(&socket, b"image", Duration::from_millis(40)).is_err());
        assert!(started.elapsed() < Duration::from_millis(200));
    }
}

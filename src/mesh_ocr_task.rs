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
use crate::media_limits::ByteLimit;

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
        // OCR is side-effect free. A lost response can require recomputation.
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

fn fits_batch(count: usize, total: usize, next: usize) -> bool {
    count < 8 && total.saturating_add(next) <= 8 * 1024 * 1024
}

fn batch_text(rows: &serde_json::Value, id: &str) -> Result<String> {
    let mut matching = rows
        .as_array()
        .context("invalid batch")?
        .iter()
        .filter(|row| row["id"] == id);
    let row = matching.next().context("missing OCR result")?;
    anyhow::ensure!(
        matching.next().is_none() && row.get("error").is_none(),
        "duplicate or failed OCR result"
    );
    Ok(row["text"].as_str().context("invalid OCR text")?.to_owned())
}

struct Input {
    data: Vec<u8>,
    reply: std::sync::mpsc::Sender<Result<String>>,
}

#[derive(Default)]
pub(crate) struct Batch(std::sync::Mutex<Vec<Input>>);

impl Batch {
    pub(crate) fn run(&self, socket: &Path, data: Vec<u8>, limit: ByteLimit) -> Result<String> {
        let (reply, receive) = std::sync::mpsc::channel();
        let leader = {
            let mut queue = self
                .0
                .lock()
                .map_err(|_| anyhow!("OCR batch unavailable"))?;
            if !fits_batch(
                queue.len(),
                queue.iter().map(|x| x.data.len()).sum(),
                data.len(),
            ) {
                drop(queue);
                return submit(socket, &data, limit);
            }
            queue.push(Input { data, reply });
            queue.len() == 1
        };
        if leader {
            std::thread::sleep(Duration::from_millis(25));
            self.flush(socket, limit)?;
        }
        receive
            .recv_timeout(Duration::from_secs(35))
            .context(OutcomeUnknown)?
    }

    fn flush(&self, socket: &Path, limit: ByteLimit) -> Result<()> {
        let inputs = std::mem::take(
            &mut *self
                .0
                .lock()
                .map_err(|_| anyhow!("OCR batch unavailable"))?,
        );
        if inputs.len() == 1 {
            let _ = inputs[0].reply.send(submit(socket, &inputs[0].data, limit));
            return Ok(());
        }
        let unique = inputs
            .iter()
            .map(|x| (stable_task_id(&x.data), &x.data))
            .collect::<std::collections::BTreeMap<_, _>>();
        let items = unique
            .iter()
            .map(|(id, data)| serde_json::json!({"id":id,"data":STANDARD.encode(data)}))
            .collect::<Vec<_>>();
        let payload = format!("GMOCR1\n{}", serde_json::Value::Array(items));
        let result = submit(socket, payload.as_bytes(), limit)
            .and_then(|text| Ok(serde_json::from_str(&text)?));
        for input in inputs {
            let answer = match &result {
                Ok(rows) => batch_text(rows, &stable_task_id(&input.data)),
                Err(e) if e.is::<NotDispatched>() => Err(anyhow!(NotDispatched)),
                Err(e) => Err(anyhow!("{e}").context(OutcomeUnknown)),
            };
            let _ = input.reply.send(answer);
        }
        Ok(())
    }
}

pub(crate) fn submit(socket: &Path, bytes: &[u8], limit: ByteLimit) -> Result<String> {
    submit_with_timeout(socket, bytes, limit, Duration::from_secs(31))
}

fn submit_with_timeout(
    socket: &Path,
    bytes: &[u8],
    limit: ByteLimit,
    timeout: Duration,
) -> Result<String> {
    if bytes.is_empty() {
        return Err(anyhow!("OCR task input is empty"));
    }
    let body = serde_json::json!({
        "task": {"task_id": stable_task_id(bytes), "class": CLASS, "deadline_s": 30, "max_attempts": 3},
        "input_base64": STANDARD.encode(bytes), "mode": "auto"
    }).to_string();
    let mut stream = UnixStream::connect(socket).context(NotDispatched)?;
    submit_connected(&mut stream, &body, limit, timeout).context(OutcomeUnknown)
}

fn submit_connected(
    stream: &mut UnixStream,
    body: &str,
    limit: ByteLimit,
    timeout: Duration,
) -> Result<String> {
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
                ByteLimit::new(limit.key, limit.base64_bytes().saturating_add(4096))
                    .check(response.len() as u64)?;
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
    let decoded = STANDARD.decode(encoded).context("decode OCR result")?;
    limit.check(decoded.len() as u64)?;
    String::from_utf8(decoded).context("mesh-core OCR result is not UTF-8")
}

#[cfg(test)]
mod tests {
    #[test]
    fn batch_matches_by_content_and_rejects_missing_or_duplicate_results() {
        let rows = serde_json::json!([{"id":"b","error":"busy"},{"id":"a","text":"ok"},{"id":"c","text":"1"},{"id":"c","text":"2"}]);
        assert_eq!(batch_text(&rows, "a").unwrap(), "ok");
        for id in ["b", "c", "d"] {
            assert!(batch_text(&rows, id).is_err());
        }
        assert!(!fits_batch(8, 0, 1));
        assert!(!fits_batch(1, 8 * 1024 * 1024, 1));
    }
    use super::*;
    const LIMIT: ByteLimit = ByteLimit::new("ocr.max_response_bytes", 1024);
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
    fn one_task_serves_two_inputs_with_partial_failure() {
        let rows = serde_json::json!([{"id":stable_task_id(b"second"),"error":"busy"},{"id":stable_task_id(b"first"),"text":"ok"}]);
        let encoded = STANDARD.encode(rows.to_string());
        let (_dir, socket) = fake_response(&format!(
            r#"{{"status":"completed","result_base64":"{encoded}"}}"#
        ));
        let (reply, receive) = std::sync::mpsc::channel();
        let batch = Batch::default();
        // Seed the waiting item, then exercise the same flush as a leader.
        let first = Input {
            data: b"first".to_vec(),
            reply,
        };
        let (reply, failed) = std::sync::mpsc::channel();
        let second = Input {
            data: b"second".to_vec(),
            reply,
        };
        batch.0.lock().unwrap().extend([first, second]);
        batch.flush(&socket, LIMIT).unwrap();
        assert_eq!(receive.recv().unwrap().unwrap(), "ok");
        assert!(failed.recv().unwrap().is_err());
    }

    #[test]
    fn completed_task_decodes_result_and_error_is_returned() {
        let encoded = STANDARD.encode(b"fixture text");
        let (dir, socket) = fake_response(&format!(
            r#"{{"status":"completed","result_base64":"{encoded}"}}"#
        ));
        assert_eq!(submit(&socket, b"image", LIMIT).unwrap(), "fixture text");
        drop(dir);
        let (dir, socket) = fake_response(r#"{"status":"error"}"#);
        assert!(submit(&socket, b"image", LIMIT).is_err());
        drop(dir);
    }

    #[test]
    fn response_limit_preserves_unknown_outcome() {
        let (_dir, socket) = fake_response(r#"{"status":"completed","result_base64":"YWJj"}"#);
        let err = submit(&socket, b"image", ByteLimit::new(LIMIT.key, 2)).unwrap_err();
        assert!(err.is::<OutcomeUnknown>());
        assert!(err.is::<crate::media_limits::LimitExceeded>());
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
        assert!(submit_with_timeout(&socket, b"image", LIMIT, Duration::from_millis(40)).is_err());
        assert!(started.elapsed() < Duration::from_millis(200));
    }
}

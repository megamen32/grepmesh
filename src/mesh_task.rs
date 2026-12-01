use anyhow::{anyhow, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use std::{
    io::{Read, Write},
    os::unix::net::UnixStream,
    path::Path,
    time::{Duration, Instant},
};

pub(crate) const MAX_TASK_INPUT: usize = 32 * 1024 * 1024;

#[derive(Debug, Deserialize)]
struct Response {
    status: String,
    result_base64: Option<String>,
    served_by: Option<String>,
}

pub(crate) struct CompletedTask {
    pub(crate) bytes: Vec<u8>,
    pub(crate) served_by: Option<String>,
}

pub(crate) fn envelope(class: &str, task_id: &str, deadline_s: u64, input: &[u8]) -> Vec<u8> {
    serde_json::json!({
        "task": {"task_id": task_id, "class": class, "deadline_s": deadline_s, "max_attempts": 3},
        "input_base64": STANDARD.encode(input), "mode": "auto"
    })
    .to_string()
    .into_bytes()
}

pub(crate) fn submit(socket: &Path, body: &[u8], timeout: Duration) -> Result<CompletedTask> {
    let mut stream = UnixStream::connect(socket).context("connect mesh-core socket")?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    write!(stream, "POST /v1/task/run HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len())?;
    stream.write_all(body)?;

    let mut response = Vec::new();
    let deadline = Instant::now() + timeout;
    let mut buffer = [0u8; 8192];
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(anyhow!("mesh-core request timed out"));
        }
        stream.set_read_timeout(Some(remaining))?;
        let count = stream
            .read(&mut buffer)
            .context("read mesh-core response")?;
        if count == 0 {
            break;
        }
        response.extend_from_slice(&buffer[..count]);
        if response.len() > MAX_TASK_INPUT * 2 {
            return Err(anyhow!("mesh-core response too large"));
        }
    }
    let separator = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| anyhow!("invalid mesh-core HTTP response"))?;
    let head =
        std::str::from_utf8(&response[..separator]).context("invalid mesh-core HTTP headers")?;
    if !head.starts_with("HTTP/1.1 200 ") && !head.starts_with("HTTP/1.0 200 ") {
        return Err(anyhow!("mesh-core HTTP request failed"));
    }
    let payload = &response[separator + 4..];
    let parsed: Response = serde_json::from_slice(payload).context("decode mesh-core response")?;
    if parsed.status != "completed" {
        return Err(anyhow!("mesh-core task did not complete"));
    }
    let encoded = parsed
        .result_base64
        .ok_or_else(|| anyhow!("mesh-core result missing"))?;
    Ok(CompletedTask {
        bytes: STANDARD.decode(encoded).context("decode task result")?,
        served_by: parsed.served_by,
    })
}

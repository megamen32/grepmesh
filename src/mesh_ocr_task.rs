use crate::{media_limits::ByteLimit, mesh_task};
use anyhow::{anyhow, Context, Result};
use sha2::{Digest, Sha256};
use std::{path::Path, time::Duration};

pub(crate) const CLASS: &str = "ocr:image";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OcrStep {
    MeshTask,
    GpuPeers,
    Local,
}

pub(crate) fn plan(socket: Option<&str>, backend: &str) -> Vec<OcrStep> {
    match (socket.filter(|s| !s.is_empty()), backend) {
        (Some(_), "mesh") => vec![OcrStep::MeshTask, OcrStep::GpuPeers, OcrStep::Local],
        (_, "mesh") => vec![OcrStep::GpuPeers, OcrStep::Local],
        _ => vec![OcrStep::Local],
    }
}

pub(crate) fn stable_task_id(bytes: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(bytes);
    hash.update(CLASS.as_bytes());
    format!("ocr-{:x}", hash.finalize())
}

pub(crate) fn submit(
    socket: &Path,
    bytes: &[u8],
    input: ByteLimit,
    response: ByteLimit,
) -> Result<String> {
    submit_with_timeout(socket, bytes, input, response, Duration::from_secs(31))
}

fn submit_with_timeout(
    socket: &Path,
    bytes: &[u8],
    input: ByteLimit,
    response: ByteLimit,
    timeout: Duration,
) -> Result<String> {
    input.check(bytes.len() as u64)?;
    if bytes.is_empty() {
        return Err(anyhow!("OCR task input is empty"));
    }
    let body = mesh_task::envelope(CLASS, &stable_task_id(bytes), 30, bytes);
    String::from_utf8(mesh_task::submit(socket, &body, timeout, response)?.bytes)
        .context("mesh-core OCR result is not UTF-8")
}

#[cfg(test)]
mod tests {
    use super::*;
    const INPUT: ByteLimit = ByteLimit::new("ocr.max_input_bytes", 1024);
    const RESPONSE: ByteLimit = ByteLimit::new("ocr.max_response_bytes", 1024);
    use base64::{engine::general_purpose::STANDARD, Engine};
    use std::io::{Read, Write};
    use std::{os::unix::net::UnixListener, thread};
    #[test]
    fn planner_selects_task_then_existing_fallbacks() {
        assert_eq!(
            plan(Some("/run/mesh.sock"), "mesh"),
            vec![OcrStep::MeshTask, OcrStep::GpuPeers, OcrStep::Local]
        );
        assert_eq!(plan(None, "mesh"), vec![OcrStep::GpuPeers, OcrStep::Local]);
        assert_eq!(plan(Some("/run/mesh.sock"), "local"), vec![OcrStep::Local]);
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
    fn completed_task_decodes_result_and_error_falls_back() {
        let encoded = STANDARD.encode(b"fixture text");
        let (dir, socket) = fake_response(&format!(
            r#"{{"status":"completed","result_base64":"{encoded}"}}"#
        ));
        assert_eq!(
            submit(&socket, b"image", INPUT, RESPONSE).unwrap(),
            "fixture text"
        );
        drop(dir);
        let (dir, socket) = fake_response(r#"{"status":"error"}"#);
        assert!(submit(&socket, b"image", INPUT, RESPONSE).is_err());
        drop(dir);
    }

    #[test]
    fn mesh_ocr_task_size_errors_name_the_setting() {
        let tiny_input = ByteLimit::new(INPUT.key, 3);
        assert_eq!(
            submit(Path::new("unused.sock"), b"image", tiny_input, RESPONSE)
                .unwrap_err()
                .to_string(),
            "ocr.max_input_bytes byte limit exceeded (5 bytes > 3 bytes)"
        );
        let encoded = STANDARD.encode(b"fixture text");
        let (_dir, socket) = fake_response(&format!(
            r#"{{"status":"completed","result_base64":"{encoded}"}}"#
        ));
        assert_eq!(
            submit(&socket, b"image", INPUT, ByteLimit::new(RESPONSE.key, 3))
                .unwrap_err()
                .to_string(),
            "ocr.max_response_bytes byte limit exceeded (12 bytes > 3 bytes)"
        );
    }

    #[test]
    fn hanging_server_is_bounded_and_planner_reaches_local() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("hang.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        thread::spawn(move || {
            let (_stream, _) = listener.accept().unwrap();
            thread::sleep(Duration::from_millis(250));
        });
        let started = std::time::Instant::now();
        assert!(submit_with_timeout(
            &socket,
            b"image",
            INPUT,
            RESPONSE,
            Duration::from_millis(40)
        )
        .is_err());
        assert!(started.elapsed() < Duration::from_millis(200));
        assert_eq!(
            plan(Some("hang.sock"), "mesh").last(),
            Some(&OcrStep::Local)
        );
    }
}

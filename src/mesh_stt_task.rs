use crate::mesh_task;
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{fs::File, io::Read, path::Path, time::Duration};

const CLASS: &str = "stt:whisper-1";
const DEADLINE: Duration = Duration::from_secs(120);
// Leave room for JSON fields in the mesh service's decoded input limit.
const MAX_AUDIO_BYTES: u64 = ((mesh_task::MAX_TASK_INPUT - 4096) / 4 * 3) as u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SttStep<'a> {
    MeshTask(&'a Path),
    ExistingBackend,
}

pub(crate) fn plan(socket: Option<&Path>) -> impl Iterator<Item = SttStep<'_>> {
    socket
        .filter(|path| !path.as_os_str().is_empty())
        .map(SttStep::MeshTask)
        .into_iter()
        .chain(std::iter::once(SttStep::ExistingBackend))
}

fn envelope(filename: &str, audio: &[u8]) -> Vec<u8> {
    let input = serde_json::json!({
        "language": "ru", "vad_filter": true, "filename": filename,
        "audio_base64": STANDARD.encode(audio)
    })
    .to_string();
    let mut hash = Sha256::new();
    hash.update(CLASS.as_bytes());
    hash.update(input.as_bytes());
    let task_id = format!("{:x}", hash.finalize());
    mesh_task::envelope(CLASS, &task_id, DEADLINE.as_secs(), input.as_bytes())
}

#[derive(Deserialize)]
struct Transcript {
    text: String,
}

pub(crate) fn transcribe(
    socket: &Path,
    path: &Path,
    filename: &str,
    max_media_bytes: u64,
    timeout: Duration,
) -> Result<String> {
    let limit = if max_media_bytes == 0 {
        MAX_AUDIO_BYTES
    } else {
        max_media_bytes.min(MAX_AUDIO_BYTES)
    };
    let file = File::open(path)?;
    ensure!(
        file.metadata()?.len() <= limit,
        "STT media exceeds mesh task limit"
    );
    let mut audio = Vec::new();
    file.take(limit + 1).read_to_end(&mut audio)?;
    ensure!(
        !audio.is_empty() && audio.len() as u64 <= limit,
        "invalid STT mesh audio size"
    );
    let body = envelope(filename, &audio);
    let completed = mesh_task::submit(socket, &body, timeout)?;
    let transcript: Transcript =
        serde_json::from_slice(&completed.bytes).context("decode mesh STT transcript")?;
    tracing::debug!(served_by = ?completed.served_by, "mesh STT task completed");
    Ok(transcript.text)
}

pub(crate) const TIMEOUT: Duration = Duration::from_secs(DEADLINE.as_secs() + 1);

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn planner_uses_existing_backend_when_socket_is_unset() {
        for socket in [None, Some(Path::new(""))] {
            assert!(plan(socket).eq([SttStep::ExistingBackend]));
        }
        let socket = Path::new("/run/mesh.sock");
        assert!(plan(Some(socket)).eq([SttStep::MeshTask(socket), SttStep::ExistingBackend]));
    }

    #[test]
    fn envelope_matches_whisper_task_contract() {
        let body = envelope("rec.wav", b"wav fixture");
        let request: Value = serde_json::from_slice(&body).unwrap();
        let input = STANDARD
            .decode(request["input_base64"].as_str().unwrap())
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&input).unwrap(),
            serde_json::json!({
                "language": "ru", "vad_filter": true, "filename": "rec.wav",
                "audio_base64": "d2F2IGZpeHR1cmU="
            })
        );
        let mut hash = Sha256::new();
        hash.update(b"stt:whisper-1");
        hash.update(input);
        assert_eq!(
            request["task"],
            serde_json::json!({
                "task_id": format!("{:x}", hash.finalize()),
                "class": "stt:whisper-1", "deadline_s": 120, "max_attempts": 3
            })
        );
        assert_eq!(request["mode"], "auto");
        assert_eq!(body, envelope("rec.wav", b"wav fixture"));
        assert_ne!(body, envelope("rec.wav", b"different fixture"));
    }
}

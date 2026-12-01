use crate::{
    media_limits::{ByteLimit, Limits},
    mesh_task,
};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{fs::File, path::Path, time::Duration};

const CLASS: &str = "stt:whisper-1";
const DEADLINE: Duration = Duration::from_secs(120);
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

fn task_input(filename: &str, audio: &[u8]) -> String {
    serde_json::json!({
        "language": "ru", "vad_filter": true, "filename": filename,
        "audio_base64": STANDARD.encode(audio)
    })
    .to_string()
}

fn envelope(input: &str) -> Vec<u8> {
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
    limits: Limits,
    timeout: Duration,
) -> Result<String> {
    let overhead = task_input(filename, &[]).len() as u64;
    limits.input.check(overhead)?;
    let audio_budget = ByteLimit::new(limits.input.key, (limits.input.bytes - overhead) / 4 * 3);
    let limit = if limits.media.bytes != 0 && limits.media.bytes < audio_budget.bytes {
        limits.media
    } else {
        audio_budget
    };
    let file = File::open(path)?;
    limit.check(file.metadata()?.len())?;
    let audio = limit.read(file)?;
    ensure!(!audio.is_empty(), "STT mesh audio is empty");
    let input = task_input(filename, &audio);
    limits.input.check(input.len() as u64)?;
    let body = envelope(&input);
    let completed = mesh_task::submit(socket, &body, timeout, limits.response)?;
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
        let body = envelope(&task_input("rec.wav", b"wav fixture"));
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
        assert_eq!(body, envelope(&task_input("rec.wav", b"wav fixture")));
        assert_ne!(body, envelope(&task_input("rec.wav", b"different fixture")));
    }
}

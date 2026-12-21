use crate::config::SttConfig;
#[cfg(unix)]
use crate::media_limits::LimitExceeded;
use crate::media_limits::Limits;
use anyhow::{anyhow, Context, Result};
#[cfg(feature = "local-stt")]
use bzip2::read::BzDecoder;
#[cfg(feature = "local-stt")]
use sherpa_onnx::{OfflineRecognizer, OfflineRecognizerConfig, OfflineTransducerModelConfig, Wave};
#[cfg(feature = "local-stt")]
use std::{fs, io, path::PathBuf, sync::Mutex};
use std::{path::Path, process::Command};
#[cfg(feature = "local-stt")]
use tar::Archive;

#[cfg(feature = "local-stt")]
const PARAKEET_PACKAGE: &str = "sherpa-onnx-nemo-parakeet-tdt-0.6b-v3-int8";
#[cfg(feature = "local-stt")]
const PARAKEET_URL: &str = "https://github.com/k2-fsa/sherpa-onnx/releases/download/asr-models/sherpa-onnx-nemo-parakeet-tdt-0.6b-v3-int8.tar.bz2";
const MEDIA_EXTENSIONS: &[&str] = &[
    "wav", "mp3", "m4a", "aac", "flac", "ogg", "opus", "wma", "mp4", "mkv", "mov", "webm", "avi",
    "m4v",
];

pub struct SttEngine {
    config: SttConfig,
    limits: Limits,
    #[cfg(feature = "local-stt")]
    recognizer: Mutex<Option<OfflineRecognizer>>,
}

impl SttEngine {
    pub fn new(config: SttConfig) -> Option<Self> {
        let limits = Limits::new(&Default::default(), &Default::default(), &config);
        Self::with_limits(config, limits)
    }

    pub(crate) fn with_limits(config: SttConfig, limits: Limits) -> Option<Self> {
        config.enabled.then_some(Self {
            config,
            limits,
            #[cfg(feature = "local-stt")]
            recognizer: Mutex::new(None),
        })
    }

    pub fn is_media(&self, path: &Path) -> bool {
        path.extension()
            .and_then(|value| value.to_str())
            .map(|value| MEDIA_EXTENSIONS.contains(&value.to_ascii_lowercase().as_str()))
            .unwrap_or(false)
    }

    pub fn max_media_bytes(&self) -> u64 {
        self.limits.media.bytes
    }

    pub fn transcribe(&self, path: &Path) -> Result<String> {
        #[cfg(unix)]
        {
            let socket = std::env::var_os("GREPMESH_MESH_CORE_SOCKET");
            return self.transcribe_planned(
                path,
                socket.as_deref().map(Path::new),
                crate::mesh_stt_task::TIMEOUT,
            );
        }
        #[cfg(not(unix))]
        self.transcribe_existing(path)
    }

    #[cfg(unix)]
    fn transcribe_planned(
        &self,
        path: &Path,
        socket: Option<&Path>,
        timeout: std::time::Duration,
    ) -> Result<String> {
        use crate::mesh_stt_task::{self, SttStep};

        for step in mesh_stt_task::plan(socket) {
            match step {
                SttStep::MeshTask(socket) => match self.transcribe_mesh(socket, path, timeout) {
                    Ok(text) => return Ok(text),
                    Err(error) if error.is::<LimitExceeded>() => {
                        tracing::warn!(%error, "mesh STT task skipped; using existing backend");
                    }
                    Err(error) => {
                        tracing::debug!(%error, "mesh STT task failed; using existing backend")
                    }
                },
                SttStep::ExistingBackend => return self.transcribe_existing(path),
            }
        }
        unreachable!("STT plan always ends with the existing backend")
    }

    #[cfg(unix)]
    fn transcribe_mesh(
        &self,
        socket: &Path,
        path: &Path,
        timeout: std::time::Duration,
    ) -> Result<String> {
        if Self::is_video(path) && !Self::video_has_audio(path)? {
            return Ok(String::new());
        }
        let audio = self.prepare_remote_media(path)?;
        let filename = match audio {
            Some(_) => "rec.mp3",
            None => path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("rec.wav"),
        };
        crate::mesh_stt_task::transcribe(
            socket,
            audio.as_deref().unwrap_or(path),
            filename,
            self.limits,
            timeout,
        )
    }

    fn transcribe_existing(&self, path: &Path) -> Result<String> {
        if self.limits.media.bytes != 0 {
            self.limits.media.check(path.metadata()?.len())?;
        }
        if self.config.backend == "remote" {
            return self.transcribe_remote(path);
        }
        #[cfg(feature = "local-stt")]
        {
            return self.transcribe_local(path);
        }
        #[cfg(not(feature = "local-stt"))]
        {
            Err(anyhow!(
                "local STT backend is unavailable in this build; configure backend=remote"
            ))
        }
    }

    #[cfg(feature = "local-stt")]
    fn transcribe_local(&self, path: &Path) -> Result<String> {
        let model_dir = self.ensure_model()?;
        let wav = self.prepare_wav(path, None)?;
        let wave_path = wav.as_deref().unwrap_or(path);
        let wave = Wave::read(&wave_path.to_string_lossy())
            .ok_or_else(|| anyhow!("cannot decode WAV {}", wave_path.display()))?;

        let mut guard = self
            .recognizer
            .lock()
            .map_err(|_| anyhow!("STT recognizer lock is unavailable"))?;
        if guard.is_none() {
            *guard = Some(create_parakeet_recognizer(&model_dir)?);
        }
        let recognizer = guard.as_ref().expect("recognizer initialized");
        let stream = recognizer.create_stream();
        stream.accept_waveform(wave.sample_rate(), wave.samples());
        recognizer.decode(&stream);
        let result = stream
            .get_result()
            .ok_or_else(|| anyhow!("Parakeet returned no result"))?;
        let text = result.text.trim();
        if text.is_empty() {
            return Ok(String::new());
        }

        let mut output = format!("# Transcript\n\n{text}\n");
        if let Some(timestamps) = result.timestamps {
            if timestamps.len() == result.tokens.len() && !timestamps.is_empty() {
                output.push_str("\n# Timestamps\n\n");
                for (timestamp, token) in timestamps.iter().zip(result.tokens.iter()) {
                    output.push_str(&format!("[{}] {}\n", format_timestamp(*timestamp), token));
                }
            }
        }
        Ok(output)
    }

    fn is_video(path: &Path) -> bool {
        path.extension()
            .and_then(|v| v.to_str())
            .is_some_and(|ext| {
                matches!(
                    ext.to_ascii_lowercase().as_str(),
                    "mp4" | "mkv" | "mov" | "webm" | "avi" | "m4v"
                )
            })
    }

    fn video_has_audio(path: &Path) -> Result<bool> {
        let output = Command::new("ffprobe")
            .args([
                "-v",
                "error",
                "-select_streams",
                "a",
                "-show_entries",
                "stream=index",
                "-of",
                "csv=p=0",
            ])
            .arg(path)
            .output()
            .context("ffprobe is required to inspect video audio")?;
        if !output.status.success() {
            return Err(anyhow!(
                "ffprobe failed for {}: {}",
                path.display(),
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        Ok(!output.stdout.iter().all(u8::is_ascii_whitespace))
    }

    fn prepare_remote_media(&self, path: &Path) -> Result<Option<tempfile::TempPath>> {
        if !Self::is_video(path) {
            return Ok(None);
        }
        let limit = self.limits.media;
        if limit.bytes != 0 {
            limit.check(path.metadata()?.len())?;
        }
        self.prepare_audio(path, (limit.bytes != 0).then_some(limit.bytes), true)
            .with_context(|| {
                format!(
                    "prepare audio with {} limit ({} bytes)",
                    limit.key, limit.bytes
                )
            })
    }

    fn transcribe_remote(&self, path: &Path) -> Result<String> {
        if Self::is_video(path) && !Self::video_has_audio(path)? {
            tracing::info!(path = %path.display(), "video has no audio stream; no transcript");
            return Ok(String::new());
        }
        let base_url = self
            .config
            .remote_base_url
            .as_deref()
            .ok_or_else(|| anyhow!("remote STT requires remote_base_url"))?
            .trim_end_matches('/');
        let api_key = std::env::var(&self.config.api_key_env)
            .with_context(|| format!("missing STT API key env {}", self.config.api_key_env))?;
        let model = if self.config.model == "auto" {
            "whisper-1"
        } else {
            self.config.model.as_str()
        };
        let wav = self.prepare_remote_media(path)?;
        let upload_path = wav.as_deref().unwrap_or(path);
        let form = reqwest::blocking::multipart::Form::new()
            .text("model", model.to_string())
            .text("response_format", "json")
            .part(
                "file",
                reqwest::blocking::multipart::Part::file(upload_path)
                    .with_context(|| format!("attach media {}", path.display()))?,
            );
        // Long recordings need more than reqwest's 30-second blocking default.
        // Keep both connection establishment and the complete request bounded.
        let response = reqwest::blocking::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(10))
            .timeout(std::time::Duration::from_secs(120))
            .build()
            .context("build remote STT client")?
            .post(format!("{base_url}/v1/audio/transcriptions"))
            .bearer_auth(api_key)
            .multipart(form)
            .send()
            .context("remote STT request")?;
        let status = response.status();
        let body = self.limits.response.read(response)?;
        let value: serde_json::Value = serde_json::from_slice(&body)
            .with_context(|| format!("decode remote STT response ({status})"))?;
        if !status.is_success() {
            return Err(anyhow!("remote STT returned {status}: {value}"));
        }
        let text = value
            .get("text")
            .and_then(|value| value.as_str())
            .unwrap_or_default()
            .trim();
        if text.is_empty() {
            return Ok(String::new());
        }
        Ok(format!("# Transcript\n\n{text}\n"))
    }

    #[cfg(feature = "local-stt")]
    fn effective_model_dir(&self) -> Result<PathBuf> {
        if !matches!(self.config.backend.as_str(), "auto" | "parakeet") {
            return Err(anyhow!("unsupported STT backend {}", self.config.backend));
        }
        if !matches!(
            self.config.model.as_str(),
            "auto" | "parakeet-tdt-0.6b-v3-int8"
        ) {
            return Err(anyhow!("unsupported STT model {}", self.config.model));
        }
        let base = if let Some(path) = self.config.model_dir.clone() {
            path
        } else {
            let home = std::env::var_os("HOME").ok_or_else(|| anyhow!("HOME is not set"))?;
            PathBuf::from(home).join(".cache/grepmesh/models")
        };
        Ok(base.join(PARAKEET_PACKAGE))
    }

    #[cfg(feature = "local-stt")]
    fn ensure_model(&self) -> Result<PathBuf> {
        let model_dir = self.effective_model_dir()?;
        if model_files_ready(&model_dir) {
            return Ok(model_dir);
        }
        if !self.config.auto_download {
            return Err(anyhow!(
                "Parakeet model is missing at {} and auto_download is disabled",
                model_dir.display()
            ));
        }
        let base = model_dir
            .parent()
            .ok_or_else(|| anyhow!("invalid model directory"))?;
        fs::create_dir_all(base).with_context(|| format!("create {}", base.display()))?;
        let archive_path = base.join(format!("{PARAKEET_PACKAGE}.tar.bz2.part"));
        tracing::info!(url = PARAKEET_URL, path = %model_dir.display(), "downloading STT model");
        let response = ureq::get(PARAKEET_URL)
            .call()
            .map_err(|error| anyhow!("download Parakeet model: {error}"))?;
        let mut reader = response.into_reader();
        let mut file = fs::File::create(&archive_path)
            .with_context(|| format!("create {}", archive_path.display()))?;
        io::copy(&mut reader, &mut file).context("write Parakeet model archive")?;
        drop(file);
        let archive = fs::File::open(&archive_path)?;
        let decoder = BzDecoder::new(archive);
        Archive::new(decoder)
            .unpack(base)
            .with_context(|| format!("extract Parakeet model into {}", base.display()))?;
        let _ = fs::remove_file(&archive_path);
        if !model_files_ready(&model_dir) {
            return Err(anyhow!("downloaded Parakeet package is incomplete"));
        }
        Ok(model_dir)
    }

    fn prepare_wav(
        &self,
        path: &Path,
        max_bytes: Option<u64>,
    ) -> Result<Option<tempfile::TempPath>> {
        self.prepare_audio(path, max_bytes, false)
    }

    fn prepare_audio(
        &self,
        path: &Path,
        max_bytes: Option<u64>,
        compressed: bool,
    ) -> Result<Option<tempfile::TempPath>> {
        let temp = tempfile::Builder::new()
            .suffix(if compressed { ".mp3" } else { ".wav" })
            .tempfile()?;
        let mut command = Command::new("ffmpeg");
        command.arg("-nostdin");
        command
            .arg("-v")
            .arg("error")
            .arg("-y")
            .arg("-i")
            .arg(path)
            .arg("-vn")
            .arg("-ac")
            .arg("1")
            .arg("-ar")
            .arg("16000");
        if compressed {
            command.args(["-c:a", "libmp3lame", "-b:a", "48k"]);
        } else {
            command.args(["-c:a", "pcm_s16le"]);
        }
        if let Some(limit) = max_bytes {
            if limit == 0 {
                return Err(anyhow!("STT temporary audio size limit is zero"));
            }
            command.arg("-fs").arg(limit.to_string());
        }
        let output = command.arg(temp.path()).output();
        match output {
            Ok(output) if output.status.success() => {
                if max_bytes.is_some_and(|limit| {
                    temp.as_file().metadata().map_or(true, |m| m.len() >= limit)
                }) {
                    return Err(anyhow!(
                        "converted audio exceeds STT temporary upload limit: {}",
                        path.display()
                    ));
                }
                Ok(Some(temp.into_temp_path()))
            }
            Ok(output) => Err(anyhow!(
                "ffmpeg failed for {}: {}",
                path.display(),
                String::from_utf8_lossy(&output.stderr).trim()
            )),
            Err(_error)
                if path
                    .extension()
                    .and_then(|value| value.to_str())
                    .is_some_and(|value| value.eq_ignore_ascii_case("wav")) =>
            {
                drop(temp);
                Ok(None)
            }
            Err(error) => Err(anyhow!(
                "ffmpeg is required to transcribe {}: {error}",
                path.display()
            )),
        }
    }
}

#[cfg(feature = "local-stt")]
fn create_parakeet_recognizer(model_dir: &Path) -> Result<OfflineRecognizer> {
    let mut config = OfflineRecognizerConfig::default();
    config.model_config.transducer = OfflineTransducerModelConfig {
        encoder: Some(
            model_dir
                .join("encoder.int8.onnx")
                .to_string_lossy()
                .into_owned(),
        ),
        decoder: Some(
            model_dir
                .join("decoder.int8.onnx")
                .to_string_lossy()
                .into_owned(),
        ),
        joiner: Some(
            model_dir
                .join("joiner.int8.onnx")
                .to_string_lossy()
                .into_owned(),
        ),
    };
    config.model_config.tokens = Some(model_dir.join("tokens.txt").to_string_lossy().into_owned());
    config.model_config.model_type = Some("nemo_transducer".to_string());
    OfflineRecognizer::create(&config)
        .ok_or_else(|| anyhow!("cannot initialize Parakeet recognizer"))
}

#[cfg(feature = "local-stt")]
fn model_files_ready(dir: &Path) -> bool {
    [
        "encoder.int8.onnx",
        "decoder.int8.onnx",
        "joiner.int8.onnx",
        "tokens.txt",
    ]
    .iter()
    .all(|name| dir.join(name).is_file())
}

#[cfg(feature = "local-stt")]
fn format_timestamp(seconds: f32) -> String {
    let millis = (seconds.max(0.0) * 1000.0).round() as u64;
    let hours = millis / 3_600_000;
    let minutes = (millis / 60_000) % 60;
    let seconds = (millis / 1_000) % 60;
    let millis = millis % 1_000;
    format!("{hours:02}:{minutes:02}:{seconds:02}.{millis:03}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn mesh_stt_completed_error_hang_and_missing_socket() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        use std::{
            io::{BufRead, BufReader, Read, Write},
            net::TcpListener,
            os::unix::net::UnixListener,
            thread,
            time::{Duration, Instant},
        };

        // Drain the request before replying so the client sees a normal HTTP close.
        fn read_request(stream: &mut impl Read, route: &str) -> Vec<u8> {
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            assert!(line.starts_with(route), "{line}");
            let mut length = 0;
            loop {
                line.clear();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse().unwrap();
                    }
                }
            }
            let mut request = vec![0; length];
            reader.read_exact(&mut request).unwrap();
            request
        }

        fn reply(stream: &mut impl Write, body: &str) {
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rec.wav");
        std::fs::write(&path, b"wav fixture").unwrap();
        let remote = TcpListener::bind("127.0.0.1:0").unwrap();
        let api_key_env = "GREPMESH_TEST_MESH_STT_FALLBACK_KEY";
        std::env::set_var(api_key_env, "fixture");
        let engine = SttEngine::new(SttConfig {
            enabled: true,
            backend: "remote".into(),
            remote_base_url: Some(format!("http://{}", remote.local_addr().unwrap())),
            api_key_env: api_key_env.into(),
            ..Default::default()
        })
        .unwrap();
        let fallback = thread::spawn(move || {
            for _ in 0..6 {
                let (mut stream, _) = remote.accept().unwrap();
                read_request(&mut stream, "POST /v1/audio/transcriptions ");
                reply(&mut stream, r#"{"text":"existing backend"}"#);
            }
        });

        let result = STANDARD.encode(br#"{"text":"mesh transcript","segments":[]}"#);
        let completed = format!(r#"{{"status":"completed","result_base64":"{result}"}}"#);
        for (index, (response, expected)) in [
            (Some(completed.as_str()), "mesh transcript"),
            (
                Some(r#"{"status":"error"}"#),
                "# Transcript\n\nexisting backend\n",
            ),
            (
                Some(r#"{"status":"unknown"}"#),
                "# Transcript\n\nexisting backend\n",
            ),
            (None, "# Transcript\n\nexisting backend\n"),
        ]
        .into_iter()
        .enumerate()
        {
            let socket = dir.path().join(format!("{index}.sock"));
            let listener = UnixListener::bind(&socket).unwrap();
            let response = response.map(str::to_owned);
            let server = thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let request = read_request(&mut stream, "POST /v1/task/run ");
                let request: serde_json::Value = serde_json::from_slice(&request).unwrap();
                assert_eq!(request["task"]["class"], "stt:whisper-1");
                if let Some(body) = response {
                    reply(&mut stream, &body);
                } else {
                    thread::sleep(Duration::from_secs(2));
                }
            });
            let started = Instant::now();
            let text = engine
                .transcribe_planned(&path, Some(&socket), Duration::from_millis(100))
                .unwrap();
            assert_eq!(text, expected);
            assert!(started.elapsed() < Duration::from_secs(2));
            if index != 3 {
                server.join().unwrap();
            }
        }
        let expected = "# Transcript\n\nexisting backend\n";
        assert_eq!(
            engine
                .transcribe_planned(&path, None, Duration::ZERO)
                .unwrap(),
            expected
        );
        assert_eq!(
            engine
                .transcribe_planned(
                    &path,
                    Some(&dir.path().join("missing.sock")),
                    Duration::ZERO
                )
                .unwrap(),
            expected
        );
        let tiny_mesh = crate::config::OcrConfig {
            max_input_bytes: 1,
            ..Default::default()
        };
        let limits = Limits::new(&tiny_mesh, &Default::default(), &engine.config);
        let limited = SttEngine::with_limits(engine.config.clone(), limits).unwrap();
        let over_limit = limited
            .transcribe_mesh(&dir.path().join("unused.sock"), &path, Duration::ZERO)
            .unwrap_err();
        assert_eq!(
            over_limit.to_string(),
            "ocr.max_input_bytes byte limit exceeded (74 bytes > 1 bytes)"
        );
        assert_eq!(
            limited
                .transcribe_planned(&path, Some(&dir.path().join("unused.sock")), Duration::ZERO)
                .unwrap(),
            expected
        );
        fallback.join().unwrap();
        std::env::remove_var(api_key_env);
    }

    #[test]
    fn remote_video_is_compact_audio_and_temp_is_removed_without_changing_source() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("clip.MOV");
        let output = std::process::Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=440:duration=60",
                "-c:a",
                "aac",
            ])
            .arg(&source)
            .output()
            .unwrap();
        assert!(output.status.success());
        let original = std::fs::read(&source).unwrap();
        let engine = SttEngine::new(SttConfig {
            enabled: true,
            backend: "remote".into(),
            ..Default::default()
        })
        .unwrap();
        let wav = engine
            .prepare_remote_media(&source)
            .unwrap()
            .expect("video must be converted");
        let bytes = std::fs::read(&wav).unwrap();
        assert_eq!(&bytes[..3], b"ID3");
        assert!(
            bytes.len() < 400_000,
            "one minute must fit compact upload budget"
        );
        assert_eq!(std::fs::read(&source).unwrap(), original);
        let temporary = wav.to_path_buf();
        drop(wav);
        assert!(!temporary.exists());
        assert!(engine
            .prepare_wav(&source, Some(128))
            .unwrap_err()
            .to_string()
            .contains("limit"));
        assert_eq!(std::fs::read(&source).unwrap(), original);
        assert!(engine
            .prepare_remote_media(Path::new("voice.mp3"))
            .unwrap()
            .is_none());
    }

    #[test]
    fn remote_silent_video_has_no_transcript_but_invalid_video_is_error() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("silent.mov");
        let output = Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "color=size=16x16:duration=0.1",
                "-c:v",
                "mpeg4",
            ])
            .arg(&source)
            .output()
            .unwrap();
        assert!(output.status.success());
        let engine = SttEngine::new(SttConfig {
            enabled: true,
            backend: "remote".into(),
            ..Default::default()
        })
        .unwrap();
        assert!(!SttEngine::video_has_audio(&source).unwrap());
        assert_eq!(engine.transcribe_remote(&source).unwrap(), "");
        std::fs::write(&source, b"invalid video").unwrap();
        assert!(engine.transcribe_remote(&source).is_err());
    }

    #[cfg(feature = "local-stt")]
    #[test]
    fn auto_selects_parakeet_and_recognizes_media_extensions_without_download() {
        let engine = SttEngine::new(SttConfig {
            enabled: true,
            auto_download: false,
            ..Default::default()
        })
        .unwrap();
        assert!(engine.is_media(Path::new("meeting.mp4")));
        assert!(engine.is_media(Path::new("voice.M4A")));
        assert!(!engine.is_media(Path::new("notes.txt")));
        assert!(engine
            .effective_model_dir()
            .unwrap()
            .ends_with(PARAKEET_PACKAGE));
    }

    #[cfg(feature = "local-stt")]
    #[test]
    fn timestamps_are_search_friendly_and_stable() {
        assert_eq!(format_timestamp(65.432), "00:01:05.432");
    }
}

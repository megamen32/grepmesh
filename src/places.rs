//! "Where is this value written?" for files only root may read, and for Kubernetes objects.
//!
//! GrepMesh runs as an ordinary user. `grepmesh-mcp --places <settings>` is a separate small
//! root service that answers one question over a local socket: it takes a whole value and
//! returns places (path, line, setting name), never file content. It writes nothing.

use crate::{
    backend::{LocalBackend, SearchHit, SearchMode},
    config::LimitsConfig,
    index::IndexManager,
    secret_search::{is_place, only_place},
};
use anyhow::{Context, Result};
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
};

/// A root file answers only about text that is long enough not to be guessed.
const SHORTEST_VALUE: usize = 8;
const MAX_PLACES: usize = 1000;
const MAX_REQUEST_BYTES: u64 = 16 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Question {
    pub query: String,
    #[serde(default)]
    pub ignore_case: bool,
    #[serde(default)]
    pub path_globs: Vec<String>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct Answer {
    pub places: Vec<SearchHit>,
    /// What could not be looked through completely.
    #[serde(default)]
    pub problems: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Settings {
    pub socket: PathBuf,
    /// The user GrepMesh runs as; nobody else can connect.
    pub client_uid: u32,
    pub roots: Vec<PathBuf>,
    /// Command that prints Kubernetes objects as a JSON list, if this host has any.
    #[serde(default)]
    pub kubernetes: Vec<String>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_timeout_ms() -> u64 {
    20_000
}

/// The question to ask for a search, or none if root files must not answer it.
pub(crate) fn question(query: &str, mode: &SearchMode, path_globs: &[String]) -> Option<Question> {
    let query = query.trim();
    let whole = query.chars().count() >= SHORTEST_VALUE && query.lines().count() == 1;
    (whole && !matches!(mode, SearchMode::Regex)).then(|| Question {
        query: query.to_owned(),
        ignore_case: matches!(mode, SearchMode::CaseInsensitiveLiteral),
        path_globs: path_globs.to_vec(),
    })
}

/// Whether a caller limited to `read_roots` may learn about this place. Kubernetes objects
/// need the whole machine.
pub(crate) fn may_see(path: &str, read_roots: &[String]) -> bool {
    read_roots.iter().any(|root| {
        if !path.starts_with('/') {
            return root == "/";
        }
        // Path::starts_with compares components, but treats a string root as a
        // relative path when it is converted through APIs inconsistently. Keep
        // the filesystem-root delegation explicit and require absolute roots
        // for absolute place paths.
        root == "/" || (root.starts_with('/') && Path::new(path).starts_with(root))
    })
}

/// Every place in a `kubectl get ... -o json` list where the value stands.
pub(crate) fn kubernetes_places(list: &Value, value: &str, ignore_case: bool) -> Vec<SearchHit> {
    let text = |at: &Value| at.as_str().unwrap_or_default().to_owned();
    list["items"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|item| {
            let object = format!(
                "k8s://{}/{}/{}",
                text(&item["metadata"]["namespace"]),
                text(&item["kind"]).to_lowercase(),
                text(&item["metadata"]["name"]),
            );
            let encoded = item["kind"] == "Secret";
            strings(item, String::new())
                .into_iter()
                .filter(|(at, _)| !at.starts_with("/metadata/"))
                .flat_map(move |(at, text)| {
                    let body = match encoded && at.starts_with("/data/") {
                        true => decode(&text),
                        false => text,
                    };
                    let path = format!("{object}{at}");
                    let hits: Vec<_> = body
                        .lines()
                        .enumerate()
                        .map(|(index, line)| SearchHit {
                            live_rg: true,
                            path: path.clone(),
                            line_number: index + 1,
                            text: line.to_owned(),
                            ..Default::default()
                        })
                        .collect();
                    hits
                })
                .filter_map(|hit| only_place(hit, value, ignore_case))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn decode(text: &str) -> String {
    base64::engine::general_purpose::STANDARD
        .decode(text)
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .unwrap_or_default()
}

fn strings(value: &Value, at: String) -> Vec<(String, String)> {
    match value {
        Value::String(text) => vec![(at, text.clone())],
        Value::Array(items) => items
            .iter()
            .enumerate()
            .flat_map(|(index, item)| strings(item, format!("{at}/{index}")))
            .collect(),
        Value::Object(fields) => fields
            .iter()
            .flat_map(|(name, item)| strings(item, format!("{at}/{name}")))
            .collect(),
        _ => Vec::new(),
    }
}

async fn file_places(settings: &Settings, question: &Question) -> Answer {
    let backend = LocalBackend {
        host_id: String::new(),
        root: PathBuf::from("/"),
        root_paths: [("places".to_owned(), settings.roots.clone())].into(),
        limits: LimitsConfig {
            max_results: MAX_PLACES,
            search_live_deduplicate_roots: true,
            search_budget_ms: settings.timeout_ms,
            search_live_lane_timeout_ms: settings.timeout_ms,
            overall_timeout_ms: settings.timeout_ms,
            max_response_bytes: 0,
            search_live_output_bytes: 0,
            ..Default::default()
        },
        exclude_globs: crate::config::default_exclude_globs(),
        index: IndexManager::disabled(),
        remote_index: None,
    };
    let mode = match question.ignore_case {
        true => SearchMode::CaseInsensitiveLiteral,
        false => SearchMode::Literal,
    };
    let globs = question.path_globs.clone();
    match backend
        .search_text_bounded(&question.query, MAX_PLACES, 0, mode, globs, vec![])
        .await
    {
        Ok(found) => Answer {
            places: found
                .hits
                .into_iter()
                .filter_map(|hit| {
                    // Lines from credential files arrive masked: they were checked already.
                    match is_place(&hit.text) {
                        true => Some(hit),
                        false => only_place(hit, &question.query, question.ignore_case),
                    }
                })
                .collect(),
            problems: found
                .partial_error
                .into_iter()
                .chain(found.truncated.then(|| "too many places".to_owned()))
                .collect(),
        },
        Err(error) => Answer {
            problems: vec![error.to_string()],
            ..Default::default()
        },
    }
}

async fn kubernetes_answer(settings: &Settings, question: &Question) -> Answer {
    let [program, args @ ..] = settings.kubernetes.as_slice() else {
        return Answer::default();
    };
    if !question.path_globs.is_empty() {
        return Answer::default();
    }
    let run = tokio::process::Command::new(program)
        .args(args)
        .kill_on_drop(true)
        .output();
    let list = async {
        let output = tokio::time::timeout(Duration::from_millis(settings.timeout_ms), run)
            .await
            .context("timed out")??;
        anyhow::ensure!(output.status.success(), "{}", output.status);
        Ok::<Value, anyhow::Error>(serde_json::from_slice(&output.stdout)?)
    };
    match list.await {
        Ok(list) => Answer {
            places: kubernetes_places(&list, &question.query, question.ignore_case),
            ..Default::default()
        },
        Err(error) => Answer {
            problems: vec![format!("Kubernetes objects were not searched: {error}")],
            ..Default::default()
        },
    }
}

async fn answer(settings: &Settings, stream: &mut UnixStream) -> Result<()> {
    let (from_client, mut to_client) = stream.split();
    let mut from_client = BufReader::new(from_client.take(MAX_REQUEST_BYTES));
    let mut line = String::new();
    from_client.read_line(&mut line).await?;
    from_client.get_mut().set_limit(u64::MAX);
    let asked: Question = serde_json::from_str(&line).context("read question")?;
    // The client's word is not enough: the same rule holds on this side.
    let mode = match asked.ignore_case {
        true => SearchMode::CaseInsensitiveLiteral,
        false => SearchMode::Literal,
    };
    let answer = match question(&asked.query, &mode, &asked.path_globs) {
        None => Answer::default(),
        Some(question) => {
            let work = async {
                tokio::join!(
                    file_places(settings, &question),
                    kubernetes_answer(settings, &question)
                )
            };
            // A client says nothing after its question, so the end of its side means
            // that it left: stop reading the disk for it.
            let (files, objects) = tokio::select! {
                found = work => found,
                _ = from_client.read_u8() => anyhow::bail!("nobody waits for the answer"),
            };
            Answer {
                places: [files.places, objects.places].concat(),
                problems: [files.problems, objects.problems].concat(),
            }
        }
    };
    to_client.write_all(&serde_json::to_vec(&answer)?).await?;
    to_client.shutdown().await.context("finish answer")
}

/// Run the root service. Questions are answered one at a time to keep the disk load low.
pub async fn serve(settings: Settings) -> Result<()> {
    use std::os::unix::fs::{chown, PermissionsExt};
    let _ = std::fs::remove_file(&settings.socket);
    let listener = UnixListener::bind(&settings.socket)
        .with_context(|| format!("bind {}", settings.socket.display()))?;
    std::fs::set_permissions(&settings.socket, std::fs::Permissions::from_mode(0o600))?;
    chown(&settings.socket, Some(settings.client_uid), None)?;
    loop {
        let (mut stream, _) = listener.accept().await?;
        let limit = Duration::from_millis(settings.timeout_ms.saturating_mul(2));
        match tokio::time::timeout(limit, answer(&settings, &mut stream)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%error, "question not answered"),
            Err(_) => tracing::warn!("question timed out"),
        }
    }
}

/// Whether the ordinary scan comes to this file: it opens the file, and lists every directory
/// on the way (a directory may let a user open a known name, yet not list the names).
fn scan_reaches(opens: bool, listed: &[bool]) -> bool {
    opens && listed.iter().all(|listed| *listed)
}

/// What this process may do with the file and with each directory above it.
fn look(path: &Path) -> (bool, Vec<bool>) {
    let listed = path.ancestors().skip(1);
    (
        std::fs::File::open(path).is_ok(),
        listed.map(|dir| std::fs::read_dir(dir).is_ok()).collect(),
    )
}

/// Ask the root service. Files the ordinary scan reaches are left to it: it shows whole lines.
pub(crate) async fn ask(socket: &Path, question: &Question) -> Result<Answer> {
    let mut stream = UnixStream::connect(socket).await?;
    let mut line = serde_json::to_vec(question)?;
    line.push(b'\n');
    stream.write_all(&line).await?;
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).await?;
    let answer: Answer = serde_json::from_slice(&bytes)?;
    Ok(Answer {
        places: answer
            .places
            .into_iter()
            .filter(|hit| {
                let (opens, listed) = look(Path::new(&hit.path));
                !hit.path.starts_with('/') || !scan_reaches(opens, &listed)
            })
            .collect(),
        ..answer
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const VALUE: &str = "Xy7$fake/pass+9";

    #[test]
    fn root_files_answer_only_whole_long_values() {
        let asked = |query: &str, mode| question(query, &mode, &[]).map(|q| q.query);
        assert_eq!(
            asked("Xy7$fake/pass+9\n", SearchMode::Ranked).unwrap(),
            VALUE
        );
        assert_eq!(asked("1234567", SearchMode::Literal), None);
        assert_eq!(asked("two long\nlines here", SearchMode::Literal), None);
        assert_eq!(asked("Xy7.*long", SearchMode::Regex), None);
        assert!(
            question(VALUE, &SearchMode::CaseInsensitiveLiteral, &[])
                .unwrap()
                .ignore_case
        );
    }

    #[test]
    fn a_file_in_a_directory_that_cannot_be_listed_is_not_left_to_the_scan() {
        assert!(scan_reaches(true, &[true, true, true]));
        assert!(!scan_reaches(true, &[false, true, true]));
        assert!(!scan_reaches(true, &[true, false, true]));
        assert!(!scan_reaches(false, &[true, true, true]));
    }

    #[test]
    fn a_place_is_shown_only_inside_the_callers_roots() {
        let etc = ["/etc".to_owned()];
        let all = ["/".to_owned()];
        assert!(may_see("/etc/a.env", &etc));
        assert!(!may_see("/root/a.env", &etc));
        assert!(!may_see("/etcetera", &etc));
        assert!(!may_see("k8s://ns/secret/a", &etc));
        assert!(may_see("/root/a.env", &all) && may_see("k8s://ns/secret/a", &all));
    }

    #[test]
    fn kubernetes_objects_are_searched_decoded_and_shown_by_name() {
        let encoded =
            base64::engine::general_purpose::STANDARD.encode(format!("A=1\nDB_PASS={VALUE}\n"));
        let meta = |name: &str| {
            json!({"namespace": "apps", "name": name,
            "annotations": {"last-applied": VALUE}})
        };
        let list = json!({"items": [
            {"kind": "Secret", "metadata": meta("db"), "data": {"env": encoded, "bad": "%"}},
            {"kind": "Deployment", "metadata": meta("web"),
             "spec": {"env": [{"name": "PW", "value": VALUE}, {"value": "Xy7$fake"}]}},
        ]});
        let places: Vec<_> = kubernetes_places(&list, VALUE, false)
            .into_iter()
            .map(|hit| (hit.path, hit.line_number, hit.text))
            .collect();
        let place = |path: &str, line, text: &str| (path.to_owned(), line, text.to_owned());
        assert_eq!(
            places,
            [
                place("k8s://apps/secret/db/data/env", 2, "DB_PASS=[REDACTED]"),
                place(
                    "k8s://apps/deployment/web/spec/env/0/value",
                    1,
                    "[REDACTED]"
                ),
            ]
        );
    }

    #[tokio::test]
    async fn the_service_gives_places_and_never_content() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("files");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(
            root.join("plain.conf"),
            format!("url = http://u:{VALUE}@h\n"),
        )
        .unwrap();
        std::fs::write(root.join("app.env"), format!("PASS={VALUE}\nX=neighbour\n")).unwrap();
        let settings = Settings {
            socket: temp.path().join("s"),
            client_uid: std::fs::metadata(temp.path())
                .map(|m| std::os::unix::fs::MetadataExt::uid(&m))
                .unwrap(),
            roots: vec![root],
            kubernetes: vec!["false".into()],
            timeout_ms: 5000,
        };
        let socket = settings.socket.clone();
        let service = tokio::spawn(serve(settings));
        while !socket.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let mut stream = UnixStream::connect(&socket).await.unwrap();
        let asked = question(VALUE, &SearchMode::Ranked, &[]).unwrap();
        let line = serde_json::to_string(&asked).unwrap() + "\n";
        stream.write_all(line.as_bytes()).await.unwrap();
        let mut raw = String::new();
        stream.read_to_string(&mut raw).await.unwrap();
        assert!(!raw.contains(VALUE) && !raw.contains("neighbour"), "{raw}");
        let answer: Answer = serde_json::from_str(&raw).unwrap();
        let mut texts: Vec<_> = answer.places.iter().map(|hit| hit.text.as_str()).collect();
        texts.sort();
        assert_eq!(texts, ["PASS=[REDACTED]", "url=[REDACTED]"]);
        assert!(
            answer.problems[0].contains("Kubernetes"),
            "{:?}",
            answer.problems
        );
        // This process can read both files, so its own scan shows them.
        assert!(ask(&socket, &asked).await.unwrap().places.is_empty());
        service.abort();
    }

    #[tokio::test]
    async fn a_question_nobody_waits_for_is_dropped() {
        let temp = tempfile::tempdir().unwrap();
        let pid_file = temp.path().join("pid");
        let slow = format!(
            "echo $$ > '{0}.new'; mv '{0}.new' '{0}'; exec sleep 20",
            pid_file.display()
        );
        let settings = Settings {
            socket: temp.path().join("s"),
            client_uid: unsafe { libc::getuid() },
            roots: vec![],
            kubernetes: vec!["sh".into(), "-c".into(), slow],
            timeout_ms: 20_000,
        };
        let socket = settings.socket.clone();
        let service = tokio::spawn(serve(settings));
        let soon = |what: &'static str, holds: Box<dyn Fn() -> bool>| async move {
            for _ in 0..200 {
                if holds() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            panic!("not in time: {what}");
        };
        let bound = socket.clone();
        soon("the service listens", Box::new(move || bound.exists())).await;
        let mut stream = UnixStream::connect(&socket).await.unwrap();
        let asked = question(VALUE, &SearchMode::Ranked, &[]).unwrap();
        let line = serde_json::to_string(&asked).unwrap() + "\n";
        stream.write_all(line.as_bytes()).await.unwrap();
        let started = pid_file.clone();
        soon("the work starts", Box::new(move || started.exists())).await;
        let pid: i32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        drop(stream);
        soon(
            "the work ends",
            Box::new(move || unsafe { libc::kill(pid, 0) != 0 }),
        )
        .await;
        service.abort();
    }

    #[tokio::test]
    async fn the_longest_question_is_not_taken_for_a_client_that_left() {
        let settings = Settings {
            socket: PathBuf::new(),
            client_uid: 0,
            roots: vec![],
            kubernetes: ["sh", "-c", "sleep 0.2; echo '{}'"]
                .map(str::to_owned)
                .into(),
            timeout_ms: 5000,
        };
        let asked = question(VALUE, &SearchMode::Ranked, &[]).unwrap();
        let line = serde_json::to_string(&asked).unwrap();
        let line = format!("{line:<0$}\n", MAX_REQUEST_BYTES as usize - 1);
        let (mut client, mut service) = UnixStream::pair().unwrap();
        client.write_all(line.as_bytes()).await.unwrap();
        answer(&settings, &mut service).await.unwrap();
    }

    async fn searched(
        backend: &LocalBackend,
        read_roots: Option<Vec<String>>,
    ) -> (Vec<String>, String) {
        let found = backend
            .search_text_parallel(
                VALUE,
                20,
                20,
                0,
                SearchMode::Ranked,
                vec![],
                vec![],
                Duration::from_millis(backend.limits.search_budget_ms),
                read_roots,
            )
            .await
            .unwrap();
        let mut paths: Vec<_> = found.hits.into_iter().map(|hit| hit.path).collect();
        paths.sort();
        (paths, found.partial_error.unwrap_or_default())
    }

    #[tokio::test]
    async fn an_ordinary_search_includes_root_only_places_for_a_verified_caller() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let socket = root.join("s");
        let files = root.join("files");
        std::fs::create_dir(&files).unwrap();
        let notes = files.join("notes.txt");
        std::fs::write(&notes, format!("{VALUE}\n")).unwrap();
        let notes = notes.to_str().unwrap().to_owned();
        let root_only = root.join("unreadable/app.env").to_str().unwrap().to_owned();
        let place = SearchHit {
            path: root_only.clone(),
            line_number: 2,
            text: "PASS=[REDACTED]".into(),
            live_rg: true,
            ..Default::default()
        };
        let bytes = serde_json::to_vec(&Answer {
            places: vec![place],
            problems: vec![],
        })
        .unwrap();
        let listener = UnixListener::bind(&socket).unwrap();
        let service = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut line = String::new();
                BufReader::new(&mut stream)
                    .read_line(&mut line)
                    .await
                    .unwrap();
                stream.write_all(&bytes).await.unwrap();
            }
        });
        // Construct a live-only backend without starting an index or watcher.
        let mut backend = LocalBackend::from_config(
            "test",
            files,
            LimitsConfig {
                search_places_socket: Some(socket),
                // This tests authorization and result merging, not latency.
                // The full suite can contend for CPU while ripgrep starts,
                // so use a watchdog rather than the production search budget.
                search_budget_ms: 30_000,
                // The fixture only has one file; avoid extra ripgrep workers.
                search_live_threads: 1,
                ..Default::default()
            },
            Default::default(),
            vec![],
            None,
        );
        let all = Some(vec!["/".to_owned()]);
        let (paths, problem) = searched(&backend, all.clone()).await;
        assert_eq!(paths, [notes.clone(), root_only], "{problem}");
        assert_eq!(problem, "");
        // An unverified caller still finds the ordinary file but no root-only place.
        let (paths, problem) = searched(&backend, None).await;
        assert_eq!(paths, [notes.clone()], "{problem}");
        assert_eq!(problem, "");
        service.abort();
        // An unavailable service must not suppress the ordinary live results.
        backend.limits.search_places_socket = Some(root.join("not-listening"));
        let (paths, problem) = searched(&backend, all).await;
        assert_eq!(paths, [notes], "{problem}");
        assert_eq!(problem, "root-only files were not searched");
    }
}

use super::*;
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
};

/// Spacedrive's local MCP server is intentionally opt-in: running `sd` as the
/// GrepMesh service user is a trust decision, not a filesystem capability
/// check. Set this to the installed nightly/beta CLI path.
const BIN_ENV: &str = "GREPMESH_SPACEDRIVE_BIN";
const BUDGET_MS: u64 = 4000;
const MAX_RESPONSE_BYTES: u64 = 4 * 1024 * 1024;
const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

pub(super) const SOURCE: Source = Source {
    id: "spacedrive",
    label: "Spacedrive",
    description: "Files in the configured Spacedrive library via its local MCP server.",
    default_on: false,
    budget_ms: BUDGET_MS,
    setup: "Set GREPMESH_SPACEDRIVE_BIN to the absolute path to the nightly or beta sd CLI and run sd start.",
    connect: |_| Box::new(Spacedrive::from_env()),
};

#[derive(Clone, Debug)]
struct Config {
    program: PathBuf,
}

impl Config {
    fn from_env() -> Option<Self> {
        Self::from_program(std::env::var_os(BIN_ENV).map(PathBuf::from))
    }

    fn from_program(program: Option<PathBuf>) -> Option<Self> {
        program
            .filter(|path| path.is_absolute())
            .map(|program| Self { program })
    }
}

pub(super) struct Spacedrive {
    config: Option<Config>,
}

impl Spacedrive {
    pub(super) fn from_env() -> Self {
        Self {
            config: Config::from_env(),
        }
    }
}

impl SourceAdapter for Spacedrive {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            search: true,
            private: true,
            ..Capabilities::NONE
        }
    }

    fn configured(&self) -> bool {
        self.config.is_some()
    }

    fn default_on(&self, _declared: bool, available: bool) -> bool {
        available
    }

    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            let config = self
                .config
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("{BIN_ENV} needs an absolute path to sd"))?;
            let budget = budget.min(Duration::from_millis(BUDGET_MS));
            tokio::time::timeout(budget, run_mcp(config, &request.query, request.limit()))
                .await
                .map_err(|_| anyhow::anyhow!("Spacedrive search exceeded {budget:?}"))?
        })
    }
}

async fn run_mcp(config: &Config, query: &str, limit: usize) -> Result<Page> {
    let mut child = Command::new(&config.program)
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| anyhow::anyhow!("start Spacedrive MCP: {error}"))?;
    let page = mcp_search(&mut child, search_request(query, limit)).await?;
    // The answer is in hand; a server slow to exit must not cost it the budget.
    // On errors or cancellation kill_on_drop hands cleanup to Tokio.
    let _ = child.kill().await;
    Ok(page)
}

async fn mcp_search(child: &mut Child, request: Value) -> Result<Page> {
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| anyhow::anyhow!("Spacedrive MCP stdin unavailable"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow::anyhow!("Spacedrive MCP stdout unavailable"))?;
    let mut io = McpIo {
        stdin,
        stdout: BufReader::new(stdout),
    };

    io.send(initialize_request()).await?;
    mcp_result(&io.response(1).await?)?;
    io.send(initialized_notification()).await?;
    io.send(request).await?;
    map_mcp_response(&io.response(2).await?)
}

struct McpIo {
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl McpIo {
    async fn send(&mut self, message: Value) -> Result<()> {
        let mut line = serde_json::to_vec(&message)?;
        line.push(b'\n');
        self.stdin.write_all(&line).await?;
        self.stdin.flush().await?;
        Ok(())
    }

    async fn response(&mut self, id: u64) -> Result<Value> {
        let mut line = Vec::new();
        loop {
            line.clear();
            let bytes = (&mut self.stdout)
                .take(MAX_RESPONSE_BYTES + 1)
                .read_until(b'\n', &mut line)
                .await?;
            anyhow::ensure!(
                bytes > 0,
                "Spacedrive MCP closed stdout before response {id}"
            );
            anyhow::ensure!(
                bytes as u64 <= MAX_RESPONSE_BYTES,
                "Spacedrive MCP reply exceeds {MAX_RESPONSE_BYTES} bytes"
            );
            if let Some(message) = answer_to(&line, id)? {
                return Ok(message);
            }
        }
    }
}

/// The message on this line when it answers request `id`; notifications and
/// answers to other requests are `None`.
fn answer_to(line: &[u8], id: u64) -> Result<Option<Value>> {
    let message: Value = serde_json::from_slice(line)?;
    Ok((message.get("id") == Some(&json!(id))).then_some(message))
}

fn initialize_request() -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": {"name": "grepmesh", "version": env!("CARGO_PKG_VERSION")}
        }
    })
}

fn initialized_notification() -> Value {
    json!({"jsonrpc":"2.0","method":"notifications/initialized","params":{}})
}

fn search_request(query: &str, limit: usize) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "search.files",
            "arguments": {"input": {
                "query": query,
                "scope": "Library",
                "mode": "Normal",
                "filters": {},
                "sort": {"field": "Relevance", "direction": "Desc"},
                "pagination": {"limit": limit, "offset": 0}
            }}
        }
    })
}

fn mcp_result(response: &Value) -> Result<&Value> {
    if let Some(error) = response.get("error") {
        anyhow::bail!("Spacedrive MCP error: {}", error);
    }
    response
        .get("result")
        .ok_or_else(|| anyhow::anyhow!("Spacedrive MCP response has no result"))
}

/// Convert the actual `search.files` MCP answer into the source-neutral
/// federation page. This is deliberately independent of a process or clock.
fn map_mcp_response(response: &Value) -> Result<Page> {
    let result = mcp_result(response)?;
    if result.get("isError") == Some(&Value::Bool(true)) {
        anyhow::bail!("Spacedrive search failed: {}", result);
    }

    let output = result
        .get("structuredContent")
        .cloned()
        .or_else(|| {
            result
                .get("content")?
                .as_array()?
                .iter()
                .find_map(|item| (item["type"] == "text").then(|| item["text"].clone()))
        })
        .ok_or_else(|| anyhow::anyhow!("Spacedrive search response has no output"))?;
    let output = match output {
        Value::String(text) => serde_json::from_str(&text)?,
        value => value,
    };
    page_from_output(&output)
}

fn page_from_output(output: &Value) -> Result<Page> {
    let rows = output["results"]
        .as_array()
        .map(|results| {
            results
                .iter()
                .filter_map(|result| result.get("file").map(|file| (file, Some(result))))
                .collect::<Vec<_>>()
        })
        .filter(|rows| !rows.is_empty())
        .unwrap_or_else(|| {
            output["files"]
                .as_array()
                .map(|files| files.iter().map(|file| (file, None)).collect())
                .unwrap_or_default()
        });

    let hits = rows
        .into_iter()
        .map(|(file, result)| file_hit(file, result))
        .collect::<Result<Vec<_>>>()?;
    Ok(Page {
        hits,
        partial: output["total_is_exact"] == false,
        truncated: output["pagination"]["has_next"] == true,
        timed_out: false,
        ..Page::default()
    })
}

fn file_hit(file: &Value, result: Option<&Value>) -> Result<Hit> {
    let id = file["id"]
        .as_str()
        .map(str::to_owned)
        .or_else(|| {
            file.get("sd_path")
                .and_then(path_string)
                .map(|path| format!("path:{path}"))
        })
        .ok_or_else(|| anyhow::anyhow!("Spacedrive file has no id or path"))?;
    let path = file
        .get("sd_path")
        .and_then(path_string)
        .unwrap_or_else(|| file["name"].as_str().unwrap_or(&id).to_owned());
    let title = file_title(file, &path);
    let snippet = excerpt(
        result
            .and_then(|row| row["matched_content"].as_str())
            .unwrap_or(&title),
    );
    Ok(Hit {
        source: "spacedrive",
        id: format!("spacedrive:{id}"),
        title,
        snippet,
        score: result.and_then(|row| row["score"].as_f64()).unwrap_or(0.0),
        timestamp: file.get("modified_at").cloned(),
        key: None,
        revision: file["id"].as_str().map(str::to_owned),
        locator: json!({
            "tool": "search.files",
            "file_id": file.get("id"),
            "sd_path": file.get("sd_path"),
            "path": path,
        }),
    })
}

fn file_title(file: &Value, fallback: &str) -> String {
    let Some(name) = file["name"].as_str() else {
        return fallback.to_owned();
    };
    let Some(extension) = file["extension"].as_str().filter(|ext| !ext.is_empty()) else {
        return name.to_owned();
    };
    let suffix = format!(".{extension}");
    if name.ends_with(&suffix) {
        name.to_owned()
    } else {
        format!("{name}{suffix}")
    }
}

fn path_string(value: &Value) -> Option<String> {
    match value {
        Value::String(path) => Some(path.clone()),
        Value::Object(object) => {
            if let Some(path) = object.get("path").and_then(Value::as_str) {
                return Some(path.to_owned());
            }
            object.values().find_map(path_string)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Captured from `sd mcp` on Linux, nightly 628114d17c17 (2.0.0-beta.1),
    // with an isolated, single-file library. Only the device slug and temp root
    // are normalized; both MCP output representations are retained.
    const RECORDED_REAL_ANSWER: &str =
        include_str!("../../../tests/fixtures/spacedrive-search.json");

    #[test]
    fn only_a_configured_absolute_program_is_default_for_the_owner() {
        let absolute = if cfg!(windows) {
            r"C:\bin\sd.exe"
        } else {
            "/bin/sd"
        };
        for (program, configured) in [
            (None, false),
            (Some(""), false),
            (Some("sd"), false),
            (Some(absolute), true),
        ] {
            let adapter = Spacedrive {
                config: Config::from_program(program.map(PathBuf::from)),
            };
            assert_eq!(adapter.configured(), configured);
            for owner in [false, true] {
                let available = adapter.configured() && owner;
                assert_eq!(
                    adapter.default_on(SOURCE.default_on, available),
                    owner && configured
                );
            }
        }
    }

    #[test]
    fn builds_the_stdio_handshake_and_beta_search_call() {
        assert_eq!(
            initialize_request(),
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
                "protocolVersion":"2024-11-05","capabilities":{},
                "clientInfo":{"name":"grepmesh","version":env!("CARGO_PKG_VERSION")}
            }})
        );
        assert_eq!(
            initialized_notification(),
            json!({"jsonrpc":"2.0","method":"notifications/initialized","params":{}})
        );
        assert_eq!(
            search_request("quarterly notes", 7),
            json!({
                "jsonrpc":"2.0","id":2,"method":"tools/call",
                "params":{"name":"search.files","arguments":{"input":{
                    "query":"quarterly notes","scope":"Library","mode":"Normal","filters":{},
                    "sort":{"field":"Relevance","direction":"Desc"},"pagination":{"limit":7,"offset":0}
                }}}
            })
        );
    }

    #[test]
    fn only_the_answer_with_our_id_ends_the_wait() {
        let ours = br#"{"id":2,"result":{}}"#;
        assert_eq!(
            answer_to(ours, 2).unwrap(),
            Some(json!({"id":2,"result":{}}))
        );
        assert_eq!(answer_to(ours, 1).unwrap(), None);
        assert_eq!(
            answer_to(br#"{"method":"notifications/message"}"#, 2).unwrap(),
            None
        );
        assert!(answer_to(b"not json", 2).is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_answer_is_returned_even_when_the_server_lingers() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let program = temp.path().join("sd");
        let answer: Value = serde_json::from_str(RECORDED_REAL_ANSWER).unwrap();
        let script = format!(
            "#!/bin/sh\nread a\necho '{{\"id\":1,\"result\":{{}}}}'\nread b\nread c\ncat <<'END'\n{answer}\nEND\nexec sleep 30\n"
        );
        std::fs::write(&program, script).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let config = Config { program };
        let search = run_mcp(&config, "canary", 5);
        let page = tokio::time::timeout(Duration::from_secs(5), search)
            .await
            .expect("must not wait for the server to exit")
            .unwrap();
        assert_eq!(page.hits.len(), 1);
    }

    #[test]
    fn maps_recorded_real_answer_to_a_routable_file_hit() {
        for structured in [true, false] {
            let mut response: Value = serde_json::from_str(RECORDED_REAL_ANSWER).unwrap();
            if !structured {
                response["result"]
                    .as_object_mut()
                    .unwrap()
                    .remove("structuredContent");
            }
            let page = map_mcp_response(&response).unwrap();
            assert_eq!(page.hits.len(), 1);
            let hit = &page.hits[0];
            assert_eq!(hit.source, "spacedrive");
            assert_eq!(hit.title, "grepmesh-spacedrive-canary.txt");
            assert_eq!(hit.snippet, hit.title);
            assert_eq!(hit.id, "spacedrive:01a2c54b-bd77-7a30-a861-db9b93f3884e");
            assert_eq!(hit.score, 1.0);
            assert_eq!(hit.timestamp, Some(json!("2026-12-30T04:50:44Z")));
            assert_eq!(
                hit.locator["path"],
                "/tmp/spacedrive-canary/files/grepmesh-spacedrive-canary.txt"
            );
            assert_eq!(hit.locator["tool"], "search.files");
            assert!(!page.partial && !page.truncated);
        }
    }

    #[test]
    fn reports_protocol_tool_and_missing_result_errors() {
        for (response, expected) in [
            (
                json!({"error":{"message":"method not found"}}),
                "method not found",
            ),
            (
                json!({"result":{"isError":true,"content":[{"type":"text","text":"missing field `scope`"}]}}),
                "missing field `scope`",
            ),
            (json!({}), "no result"),
        ] {
            assert!(map_mcp_response(&response)
                .err()
                .unwrap()
                .to_string()
                .contains(expected));
        }
    }

    #[test]
    fn maps_structured_search_result_before_files_fallback() {
        let output = json!({
            "results":[{
                "file":{"id":"id-1","sd_path":{"Physical":{"path":"/tmp/a.txt"}},"name":"a.txt"},
                "score":0.75,
                "matched_content":"a line from the file"
            }],
            "files":[{"id":"wrong","name":"wrong.txt"}]
        });
        let page = page_from_output(&output).unwrap();
        assert_eq!(page.hits[0].id, "spacedrive:id-1");
        assert_eq!(page.hits[0].snippet, "a line from the file");
        assert_eq!(page.hits[0].score, 0.75);
    }
}

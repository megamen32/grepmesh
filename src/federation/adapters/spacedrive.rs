use super::*;
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
};

/// Spacedrive's local MCP server is intentionally opt-in: running `sd` as the
/// GrepMesh service user is a trust decision, not a filesystem capability
/// check. Set this to the installed nightly/beta CLI path.
const BIN_ENV: &str = "GREPMESH_SPACEDRIVE_BIN";
const MAX_BUDGET: Duration = Duration::from_secs(4);
const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

pub(super) const SOURCE: Source = Source {
    id: "spacedrive",
    label: "Spacedrive",
    description: "Files in the configured Spacedrive library via its local MCP server.",
    default_on: false,
    budget_ms: 4000,
    setup: "Set GREPMESH_SPACEDRIVE_BIN to the installed nightly or beta sd CLI and run sd start.",
    connect: |_| Box::new(Spacedrive::from_env()),
};

#[derive(Clone, Debug)]
struct Config {
    program: PathBuf,
}

impl Config {
    fn from_env() -> Option<Self> {
        let program = std::env::var_os(BIN_ENV)?;
        (!program.is_empty()).then(|| Self {
            program: PathBuf::from(program),
        })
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

    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            let config = self
                .config
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("{BIN_ENV} is not configured"))?;
            let budget = budget.min(MAX_BUDGET);
            let mut child = Command::new(&config.program)
                .arg("mcp")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()
                .map_err(|error| anyhow::anyhow!("start Spacedrive MCP: {error}"))?;

            let result = tokio::time::timeout(budget, mcp_search(&mut child, &request.query)).await;
            let result = match result {
                Ok(result) => result,
                Err(_) => Err(anyhow::anyhow!("Spacedrive search exceeded {budget:?}")),
            };
            // `kill_on_drop` covers normal future cancellation; explicitly
            // reap this child too so a timed-out source cannot accumulate.
            if result.is_err() {
                let _ = child.kill().await;
            }
            let _ = child.wait().await;
            result
        })
    }
}

async fn mcp_search(child: &mut Child, query: &str) -> Result<Page> {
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
    io.response(1).await?;
    io.send(initialized_notification()).await?;
    io.send(search_request(query)).await?;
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
        let mut line = String::new();
        loop {
            line.clear();
            let bytes = self.stdout.read_line(&mut line).await?;
            if bytes == 0 {
                anyhow::bail!("Spacedrive MCP closed stdout before response {id}");
            }
            let message: Value = serde_json::from_str(line.trim_end())?;
            if message.get("id") == Some(&json!(id)) {
                return Ok(message);
            }
        }
    }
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

fn search_request(query: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "search.files",
            "arguments": {"input": {"query": query}}
        }
    })
}

/// Convert the actual `search.files` MCP answer into the source-neutral
/// federation page. This is deliberately independent of a process or clock.
fn map_mcp_response(response: &Value) -> Result<Page> {
    if let Some(error) = response.get("error") {
        anyhow::bail!("Spacedrive MCP error: {}", error);
    }
    let result = response
        .get("result")
        .ok_or_else(|| anyhow::anyhow!("Spacedrive MCP response has no result"))?;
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
        partial: output["total_is_exact"] == Some(&Value::Bool(false)),
        truncated: output["pagination"]["has_next"] == Some(&Value::Bool(true)),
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
    let title = file["name"].as_str().unwrap_or(&path).to_owned();
    let snippet = result
        .and_then(|row| row["matched_content"].as_str())
        .or_else(|| file["name"].as_str())
        .unwrap_or(&path);
    Ok(Hit {
        source: "spacedrive",
        id: format!("spacedrive:{id}"),
        title,
        snippet: excerpt(snippet),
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

    const RECORDED_REAL_ANSWER: &str = r#"{
        "jsonrpc":"2.0","id":2,"result":{
            "content":[{"type":"text","text":"{\"files\":[{\"id\":\"4f7c7e2b-2b6b-4d1e-a9de-3e43d4f9ad4f\",\"sd_path\":{\"Physical\":{\"device_slug\":\"linux\",\"path\":\"/home/demo/library/notes.md\"}},\"name\":\"notes.md\",\"modified_at\":\"2026-10-12T09:15:00Z\"}],\"results\":[],\"total_found\":1,\"total_is_exact\":true,\"pagination\":{\"has_next\":false}}"}],
            "structuredContent":{"files":[{"id":"4f7c7e2b-2b6b-4d1e-a9de-3e43d4f9ad4f","sd_path":{"Physical":{"device_slug":"linux","path":"/home/demo/library/notes.md"}},"name":"notes.md","modified_at":"2026-10-12T09:15:00Z"}],"results":[],"total_found":1,"total_is_exact":true,"pagination":{"has_next":false}}
        }
    }"#;

    #[test]
    fn builds_the_documented_search_files_call() {
        assert_eq!(
            search_request("quarterly notes"),
            json!({
                "jsonrpc":"2.0","id":2,"method":"tools/call",
                "params":{"name":"search.files","arguments":{"input":{"query":"quarterly notes"}}}
            })
        );
    }

    #[test]
    fn maps_recorded_real_answer_to_a_routable_file_hit() {
        let response: Value = serde_json::from_str(RECORDED_REAL_ANSWER).unwrap();
        let page = map_mcp_response(&response).unwrap();
        assert_eq!(page.hits.len(), 1);
        let hit = &page.hits[0];
        assert_eq!(hit.source, "spacedrive");
        assert_eq!(hit.title, "notes.md");
        assert_eq!(hit.snippet, "notes.md");
        assert_eq!(hit.id, "spacedrive:4f7c7e2b-2b6b-4d1e-a9de-3e43d4f9ad4f");
        assert_eq!(hit.locator["path"], "/home/demo/library/notes.md");
        assert_eq!(hit.locator["tool"], "search.files");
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

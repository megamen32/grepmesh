use super::*;
use std::{path::PathBuf, process::Stdio};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
};

pub(super) struct Transcripts(pub Vec<PathBuf>);

impl Transcripts {
    pub(super) fn from_env() -> Self {
        let paths = std::env::var_os("GREPMESH_TRANSCRIPT_ROOTS")
            .map(|value| std::env::split_paths(&value).collect())
            .unwrap_or_else(|| {
                std::env::var_os("HOME")
                    .map(PathBuf::from)
                    .map(|home| {
                        vec![
                            home.join(".codex/sessions"),
                            home.join(".claude/projects"),
                            home.join(".agent-herder/transcripts"),
                        ]
                    })
                    .unwrap_or_default()
            });
        Self(paths)
    }
}

impl SourceAdapter for Transcripts {
    fn id(&self) -> &'static str {
        "transcripts"
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities::SEARCH_READ
    }

    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            let deadline =
                tokio::time::Instant::now() + budget.saturating_sub(Duration::from_millis(10));
            let mut roots = Vec::new();
            for root in &self.0 {
                if tokio::fs::metadata(root).await.is_ok() {
                    roots.push(root);
                }
            }
            anyhow::ensure!(!roots.is_empty(), "no transcript roots available");
            // Herder exports retain the original harness JSONL. Ripgrep prefilters
            // encoded phrases; only decoded message text contributes a hit.
            let escaped = serde_json::to_string(&request.query)?;
            let mut child = Command::new("rg")
                .args([
                    "--no-config",
                    "--json",
                    "--hidden",
                    "--no-ignore",
                    "--sortr",
                    "path",
                    "--glob",
                    "*.jsonl",
                    "-i",
                    "-F",
                    "-e",
                ])
                .arg(&escaped[1..escaped.len() - 1])
                .arg("--")
                .args(roots)
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()?;
            let mut lines = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
            let mut page = Page::default();
            let query = request.query.to_lowercase();
            let mut seen = BTreeSet::new();
            loop {
                let line = match tokio::time::timeout_at(deadline, lines.next_line()).await {
                    Ok(Ok(Some(line))) => line,
                    Ok(Ok(None)) => break,
                    Ok(Err(err)) => return Err(err.into()),
                    Err(_) => {
                        page.partial = true;
                        page.timed_out = true;
                        return Ok(page);
                    }
                };
                if let Some(hit) = parse_match(&line, &query) {
                    if !seen.insert(hit.id.clone()) {
                        continue;
                    }
                    if page.hits.len() == request.limit() {
                        page.truncated = true;
                        return Ok(page);
                    }
                    page.hits.push(hit);
                }
            }
            let status = child.wait().await?;
            if !matches!(status.code(), Some(0 | 1)) {
                anyhow::ensure!(!page.hits.is_empty(), "transcript scan failed");
                page.partial = true;
            }
            Ok(page)
        })
    }
}

fn parse_match(line: &str, query: &str) -> Option<Hit> {
    let event: Value = serde_json::from_str(line).ok()?;
    if event["type"] != "match" {
        return None;
    }
    let path = event.pointer("/data/path/text")?.as_str()?;
    let line_number = event.pointer("/data/line_number")?.as_u64()?;
    let record: Value = serde_json::from_str(event.pointer("/data/lines/text")?.as_str()?).ok()?;
    let message = match record["type"].as_str()? {
        "response_item" if record.pointer("/payload/type")?.as_str()? == "message" => {
            &record["payload"]
        }
        "user" | "assistant" => &record["message"],
        _ => return None,
    };
    let role = message["role"].as_str()?;
    if !matches!(role, "user" | "assistant") {
        return None;
    }
    let content = &message["content"];
    let text = if let Some(text) = content.as_str() {
        text.to_owned()
    } else {
        content
            .as_array()?
            .iter()
            .filter_map(|item| item["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n")
    };
    let offset = text.to_lowercase().find(query)?;
    // Lowercasing may change UTF-8 byte lengths. Use the original text when
    // possible and otherwise keep the excerpt on a valid character boundary.
    let start = text
        .char_indices()
        .map(|(i, _)| i)
        .take_while(|i| *i <= offset.saturating_sub(80))
        .last()
        .unwrap_or(0);
    let title = PathBuf::from(path)
        .file_name()?
        .to_string_lossy()
        .into_owned();
    let session = record["sessionId"].as_str().or_else(|| {
        title
            .strip_suffix(".jsonl")
            .and_then(|name| name.get(name.len().saturating_sub(36)..))
    })?;
    let message_id = record["uuid"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| line_number.to_string());
    Some(Hit {
        source: "transcripts",
        id: format!("session:{session}:{message_id}"),
        title: title.clone(),
        snippet: excerpt(&text[start..]),
        score: 0.0,
        timestamp: record.get("timestamp").cloned(),
        key: Some(session.to_owned()),
        revision: None,
        locator: json!({"path":path,"line":line_number,"session_id":session,"role":role}),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reads_codex_claude_and_export_messages_without_tool_outputs() {
        let dir = tempfile::tempdir().unwrap();
        let codex = json!({"type":"response_item","timestamp":"2026-11-30T01:00:00Z",
            "payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"cedar canary"}]}});
        let tool = json!({"type":"response_item","payload":{"type":"function_call_output","output":"cedar canary"}});
        let claude = json!({"type":"user","sessionId":"claude-fixture","uuid":"message-id",
            "message":{"role":"user","content":"Cedar canary"}});
        std::fs::write(
            dir.path()
                .join("rollout-2026-11-30T01-00-00-11111111-2222-3333-4444-555555555555.jsonl"),
            format!("{codex}\n{tool}\n"),
        )
        .unwrap();
        std::fs::create_dir(dir.path().join("exports")).unwrap();
        std::fs::write(
            dir.path().join("exports/claude.jsonl"),
            format!("{claude}\n"),
        )
        .unwrap();
        let request = serde_json::from_value(json!({"query":"cedar canary"})).unwrap();
        let page = Transcripts(vec![dir.path().into()])
            .search(&request, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(page.hits.len(), 2);
        assert!(page
            .hits
            .iter()
            .any(|hit| hit.id == "session:claude-fixture:message-id"));
        assert!(page
            .hits
            .iter()
            .any(|hit| hit.locator["role"] == "assistant"));
    }
}

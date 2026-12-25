//! Shared edge for sources that are themselves MCP servers.
use super::{send, Result};
use reqwest::Client;
use serde_json::{json, Value};
use std::time::Duration;

/// Address and credential of a remote MCP server, read from the environment.
pub(super) struct Endpoint {
    pub url: String,
    pub header: Option<(&'static str, String)>,
}

pub(super) fn env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// A trimmed setting; blank counts as absent.
pub(super) fn non_empty(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

pub(super) async fn call_tool(
    client: &Client,
    endpoint: &Endpoint,
    tool: &str,
    arguments: Value,
    budget: Duration,
) -> Result<Value> {
    let mut request = client
        .post(&endpoint.url)
        .header("Accept", "application/json, text/event-stream")
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
            "params":{"name":tool,"arguments":arguments}}));
    if let Some((name, value)) = &endpoint.header {
        request = request.header(*name, value);
    }
    let body = send(request, budget)
        .await?
        .error_for_status()
        .map_err(reqwest::Error::without_url)?
        .text()
        .await
        .map_err(reqwest::Error::without_url)?;
    tool_payload(&body)
}

/// The tool's own JSON out of a plain or event-stream MCP response.
fn tool_payload(body: &str) -> Result<Value> {
    let message = if body.trim_start().starts_with('{') {
        serde_json::from_str::<Value>(body)?
    } else {
        body.lines()
            .filter_map(|line| line.strip_prefix("data:"))
            .filter_map(|data| serde_json::from_str::<Value>(data.trim()).ok())
            .find(|message| message.get("result").is_some() || message.get("error").is_some())
            .ok_or_else(|| anyhow::anyhow!("MCP response has no result"))?
    };
    if let Some(error) = message.get("error") {
        anyhow::bail!("{}", failure(error["message"].as_str()));
    }
    let result = &message["result"];
    let text = result["content"][0]["text"].as_str();
    if result["isError"] == true {
        anyhow::bail!("{}", failure(text));
    }
    if let Some(value) = result.get("structuredContent").filter(|v| v.is_object()) {
        return Ok(value.clone());
    }
    let text = text.ok_or_else(|| anyhow::anyhow!("MCP tool returned no JSON"))?;
    serde_json::from_str(text).map_err(|_| anyhow::anyhow!("MCP tool returned no JSON"))
}

fn failure(message: Option<&str>) -> String {
    super::excerpt(message.unwrap_or("MCP tool failed"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_every_response_shape() {
        let text = r#"{"result":{"content":[{"type":"text","text":"{\"a\":1}"}]}}"#;
        let structured = r#"{"result":{"structuredContent":{"a":1},"content":[]}}"#;
        let stream = format!("event: message\ndata: {{\"method\":\"ping\"}}\n\ndata: {text}\n\n");
        for body in [text, structured, &stream] {
            assert_eq!(tool_payload(body).unwrap(), json!({"a":1}));
        }
    }

    #[test]
    fn blank_settings_count_as_absent() {
        assert_eq!(non_empty(Some(" a ".into())), Some("a".to_owned()));
        assert_eq!(non_empty(Some("  ".into())), None);
        assert_eq!(non_empty(None), None);
    }

    #[test]
    fn failures_keep_the_reason() {
        let cases = [
            (r#"{"error":{"message":"bad token"}}"#, "bad token"),
            (
                r#"{"result":{"isError":true,"content":[{"text":"Retry after: 9s"}]}}"#,
                "Retry after: 9s",
            ),
            (r#"{"result":{"content":[{"text":"plain"}]}}"#, "no JSON"),
            ("", "no result"),
        ];
        for (body, expected) in cases {
            let error = tool_payload(body).unwrap_err().to_string();
            assert!(error.contains(expected), "{error}");
        }
    }
}

use anyhow::{anyhow, Context, Result};
use serde_json::{json, Value};
use std::io::{self, Write};
use std::time::Duration;

fn format_hit(hit: &Value) -> Result<String> {
    let host = hit
        .get("source_host")
        .and_then(Value::as_str)
        .or_else(|| hit.get("host_id").and_then(Value::as_str))
        .ok_or_else(|| anyhow!("result has no host"))?;
    let path = hit
        .get("path")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("result has no path"))?;
    let text = hit
        .get("text")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("result has no text"))?;
    let line = hit
        .get("line_number")
        .and_then(Value::as_u64)
        .filter(|n| *n > 0)
        .map(|n| format!(":{n}"))
        .unwrap_or_default();
    Ok(format!(
        "{}:{}{}:{}",
        host.replace(['\n', '\r'], " "),
        path.replace(['\n', '\r'], " "),
        line,
        text.replace(['\n', '\r'], " ")
    ))
}

fn incomplete(data: &Value, running: bool) -> bool {
    data.get("truncated").and_then(Value::as_bool) == Some(true)
        || (!running && data.get("partial").and_then(Value::as_bool) == Some(true))
}

fn call(
    client: &reqwest::blocking::Client,
    url: &str,
    token: Option<&str>,
    name: &str,
    arguments: Value,
) -> Result<Value> {
    let mut request = client.post(url).json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":name,"arguments":arguments}}));
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response: Value = request.send()?.error_for_status()?.json()?;
    if let Some(error) = response.get("error") {
        return Err(anyhow!("search request failed: {error}"));
    }
    let result = &response["result"];
    if result["isError"].as_bool() == Some(true) {
        return Err(anyhow!("search request was rejected"));
    }
    let text = result["content"][0]["text"]
        .as_str()
        .ok_or_else(|| anyhow!("invalid search response"))?;
    serde_json::from_str(text).context("invalid search response data")
}

fn run() -> Result<i32> {
    let mut args = std::env::args().skip(1);
    let query = match (args.next(), args.next()) {
        (Some(query), None) if query == "--help" || query == "-h" => {
            println!("Usage: grepmesh QUERY\n\nSearch the authorized GrepMesh endpoint. GREPMESH_URL defaults to http://127.0.0.1:9419/mcp; GREPMESH_PEER_TOKEN supplies an optional bearer token.");
            return Ok(0);
        }
        (Some(query), None) if !query.trim().is_empty() => query,
        _ => return Err(anyhow!("usage: grepmesh QUERY")),
    };
    let url = std::env::var("GREPMESH_URL").unwrap_or_else(|_| "http://127.0.0.1:9419/mcp".into());
    let token = std::env::var("GREPMESH_PEER_TOKEN").ok();
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(120))
        .build()?;
    let mut data = call(
        &client,
        &url,
        token.as_deref(),
        "search",
        json!({"query":query,"hosts":"*","mode":"literal","verbose":true,"wait_ms":1}),
    )?;
    let mut count = 0usize;
    let mut partial = false;
    let mut out = io::BufWriter::new(io::stdout().lock());
    loop {
        let hits = data
            .get("results")
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow!("search response has no results"))?;
        for hit in hits {
            writeln!(out, "{}", format_hit(hit)?)?;
            count += 1;
        }
        let state = data.get("state").and_then(Value::as_str);
        let running = state == Some("running");
        partial |= incomplete(&data, running);
        if matches!(state, Some("failed" | "lost" | "expired")) {
            partial = true;
        }
        let cursor = data.get("cursor").and_then(Value::as_str);
        if let Some(cursor) = cursor {
            let job = data
                .get("job_id")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow!("search cursor has no job"))?;
            if running && hits.is_empty() {
                std::thread::sleep(Duration::from_millis(
                    data.get("next_poll_after_ms")
                        .and_then(Value::as_u64)
                        .unwrap_or(200)
                        .min(1000),
                ));
            }
            data = call(
                &client,
                &url,
                token.as_deref(),
                "search_status",
                json!({"job_id":job,"cursor":cursor,"page_size":64}),
            )?;
        } else {
            // Foreground MCP responses can discard a cursor on early completion.
            if running || (state.is_none() && hits.len() >= 32) {
                partial = true;
            }
            break;
        }
    }
    out.flush()?;
    if partial {
        eprintln!("grepmesh: search coverage is partial or results may be truncated");
        return Ok(2);
    }
    Ok(if count == 0 { 1 } else { 0 })
}

fn main() {
    match run() {
        Ok(code) => std::process::exit(code),
        Err(error) => {
            eprintln!("grepmesh: {error:#}");
            std::process::exit(2);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn formats_hosts_and_omits_invented_lines() {
        assert_eq!(
            format_hit(&json!({"host_id":"a","path":"/x","line_number":4,"text":"hello"})).unwrap(),
            "a:/x:4:hello"
        );
        assert_eq!(
            format_hit(&json!({"host_id":"b","path":"/x","text":"hello"})).unwrap(),
            "b:/x:hello"
        );
    }

    #[test]
    fn detects_final_incomplete_coverage() {
        assert!(incomplete(&json!({"partial":true}), false));
        assert!(incomplete(&json!({"truncated":true}), false));
        assert!(!incomplete(
            &json!({"partial":true,"state":"running"}),
            true
        ));
    }
}

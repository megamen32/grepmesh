use anyhow::{anyhow, Context, Result};
use clap::{Parser, Subcommand};
use serde_json::{json, Value};
use std::io::{self, Write};
use std::time::Duration;

/// Search the authorized GrepMesh endpoint. GREPMESH_URL defaults to
/// http://127.0.0.1:9419/mcp; GREPMESH_PEER_TOKEN supplies an optional bearer token.
/// Exit code: 0 found, 1 nothing found, 2 the answer is incomplete.
#[derive(Debug, Parser)]
#[command(name = "grepmesh")]
struct Args {
    #[command(subcommand)]
    command: Option<Command>,
    /// The query is a regular expression.
    #[arg(long, conflicts_with = "ignore_case")]
    regex: bool,
    /// Upper and lower case are the same.
    #[arg(short, long)]
    ignore_case: bool,
    /// Search only in this folder, on a machine or on a cloud disk (yadisk:/documents).
    #[arg(long = "in", value_name = "FOLDER")]
    folders: Vec<String>,
    /// Search only this machine or cloud disk.
    #[arg(long = "host", value_name = "NAME")]
    hosts: Vec<String>,
    /// One JSON object per place.
    #[arg(long)]
    json: bool,
    #[arg(allow_hyphen_values = true)]
    query: Option<String>,
}

/// Invoke any read-only MCP question with the same JSON arguments.
#[derive(Debug, Subcommand)]
enum Command {
    /// Invoke an MCP tool directly. The argument object is passed unchanged.
    Tool {
        /// MCP tool name, such as find_paths or disk_usage.
        name: String,
        /// JSON object accepted by that MCP tool.
        #[arg(long, default_value = "{}")]
        args: String,
        /// Print one JSON answer.
        #[arg(long)]
        json: bool,
    },
}

fn question(args: &Args) -> Value {
    let mode = match (args.regex, args.ignore_case) {
        (true, _) => "regex",
        (_, true) => "case_insensitive_literal",
        _ => "literal",
    };
    let hosts = match args.hosts.as_slice() {
        [] => json!("*"),
        hosts => json!(hosts),
    };
    json!({"query": args.query.as_deref().unwrap_or_default(), "hosts": hosts, "roots": args.folders, "mode": mode,
        "verbose": true, "wait_ms": 1})
}

fn tool_question(command: &Command) -> Result<(&str, Value, bool)> {
    match command {
        Command::Tool { name, args, json } => Ok((
            name.as_str(),
            serde_json::from_str(args).context("--args must be a JSON object")?,
            *json,
        )),
    }
}

fn print_tool_answer(data: &Value, _json_output: bool) -> Result<()> {
    let mut out = io::BufWriter::new(io::stdout().lock());
    writeln!(out, "{}", data)?;
    out.flush()?;
    Ok(())
}

/// What each machine says about the limits of its answer.
fn remarks(data: &Value) -> Vec<String> {
    let statuses = data["host_status"].as_array().into_iter().flatten();
    statuses
        .flat_map(|status| {
            let host = status["host_id"].as_str().unwrap_or("unknown host");
            ["error", "note"]
                .into_iter()
                .filter_map(|field| status[field].as_str())
                .map(move |text| format!("{host}: {text}"))
        })
        .collect()
}

fn json_hit(hit: &Value) -> Value {
    let host = match &hit["source_host"] {
        Value::Null => &hit["host_id"],
        source => source,
    };
    let mut line =
        json!({"host": host, "path": hit["path"], "line": hit["line_number"], "text": hit["text"]});
    if hit["archive"] == true {
        line["archive"] = json!(true);
        line["archive_age_ms"] = hit["archive_age_ms"].clone();
    }
    line
}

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
    let archive = if hit["archive"] == true {
        match hit["archive_age_ms"].as_u64() {
            Some(age) => format!(" [archive, {}s old]", age / 1000),
            None => " [archive, age unknown]".into(),
        }
    } else {
        String::new()
    };
    Ok(format!(
        "{}{}:{}{}:{}",
        host.replace(['\n', '\r'], " "),
        archive,
        path.replace(['\n', '\r'], " "),
        line,
        text.replace(['\n', '\r'], " ")
    ))
}

fn incomplete(data: &Value, running: bool) -> bool {
    data.get("truncated").and_then(Value::as_bool) == Some(true)
        || (!running && data.get("partial").and_then(Value::as_bool) == Some(true))
}

fn terminal_cursor_stalled(requested_cursor: &str, data: &Value) -> bool {
    matches!(
        data.get("state").and_then(Value::as_str),
        Some("complete" | "failed" | "lost" | "expired" | "cancelled")
    ) && data
        .get("results")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty)
        && data.get("cursor").and_then(Value::as_str) == Some(requested_cursor)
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
    let args = Args::parse();
    if let Some(command) = &args.command {
        let (name, arguments, json_output) = tool_question(command)?;
        let url =
            std::env::var("GREPMESH_URL").unwrap_or_else(|_| "http://127.0.0.1:9419/mcp".into());
        let token = std::env::var("GREPMESH_PEER_TOKEN").ok();
        let client = reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(120))
            .build()?;
        let mut data = call(&client, &url, token.as_deref(), name, arguments)?;
        let mut results = data
            .get("results")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        loop {
            let state = data.get("state").and_then(Value::as_str);
            let running = state == Some("running");
            let cursor = data.get("cursor").and_then(Value::as_str);
            let Some(cursor) = cursor else {
                break;
            };
            let requested_cursor = cursor.to_owned();
            let job = data
                .get("job_id")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow!("tool cursor has no job"))?;
            if running
                && data
                    .get("results")
                    .and_then(Value::as_array)
                    .map_or(true, |results| results.is_empty())
            {
                std::thread::sleep(Duration::from_millis(
                    data.get("next_poll_after_ms")
                        .and_then(Value::as_u64)
                        .unwrap_or(200)
                        .min(1000),
                ));
            }
            let next = match call(
                &client,
                &url,
                token.as_deref(),
                "search_status",
                json!({"job_id":job,"cursor":cursor,"page_size":64}),
            ) {
                Ok(next) => next,
                Err(error) => {
                    data["partial"] = Value::Bool(true);
                    data["error"] = Value::String(error.to_string());
                    eprintln!("grepmesh: search_status failed: {error:#}");
                    break;
                }
            };
            if terminal_cursor_stalled(&requested_cursor, &next) {
                data = next;
                data["partial"] = Value::Bool(true);
                break;
            }
            data = next;
            if let Some(page) = data.get("results").and_then(Value::as_array) {
                results.extend(page.iter().cloned());
            }
        }
        if !results.is_empty() {
            data["results"] = Value::Array(results.clone());
            if data.get("matches").is_some() {
                data["matches"] = Value::Array(results);
            }
        }
        print_tool_answer(&data, json_output)?;
        return Ok(
            if matches!(
                data.get("state").and_then(Value::as_str),
                Some("running" | "failed" | "lost" | "expired" | "cancelled")
            ) || data.get("partial").and_then(Value::as_bool) == Some(true)
                || data.get("truncated").and_then(Value::as_bool) == Some(true)
            {
                2
            } else {
                0
            },
        );
    }
    if args.query.as_deref().unwrap_or_default().trim().is_empty() {
        return Err(anyhow!("the query is empty"));
    }
    let url = std::env::var("GREPMESH_URL").unwrap_or_else(|_| "http://127.0.0.1:9419/mcp".into());
    let token = std::env::var("GREPMESH_PEER_TOKEN").ok();
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(120))
        .build()?;
    let mut data = call(&client, &url, token.as_deref(), "search", question(&args))?;
    let mut count = 0usize;
    let mut partial = false;
    let mut out = io::BufWriter::new(io::stdout().lock());
    loop {
        let hits = data
            .get("results")
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow!("search response has no results"))?;
        for hit in hits {
            match args.json {
                true => writeln!(out, "{}", json_hit(hit))?,
                false => writeln!(out, "{}", format_hit(hit)?)?,
            }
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
    for remark in remarks(&data) {
        eprintln!("grepmesh: {remark}");
    }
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
    fn arguments_become_one_question_for_the_mesh() {
        let ask = |args: &[&str]| {
            let args = ["grepmesh"].into_iter().chain(args.iter().copied());
            question(&Args::try_parse_from(args).unwrap())
        };
        let plain = ask(&["two words"]);
        assert_eq!(plain["query"], "two words");
        assert_eq!(
            (&plain["mode"], &plain["hosts"]),
            (&json!("literal"), &json!("*"))
        );
        assert_eq!(ask(&["--dashes"])["query"], "--dashes");
        let narrow = ask(&["--regex", "--in", "box:/a b", "--host", "box", "x.*y"]);
        assert_eq!(narrow["mode"], "regex");
        assert_eq!(narrow["roots"], json!(["box:/a b"]));
        assert_eq!(narrow["hosts"], json!(["box"]));
        assert_eq!(ask(&["-i", "x"])["mode"], "case_insensitive_literal");
    }

    #[test]
    fn a_json_line_names_the_machine_that_holds_the_file() {
        let hit = |source: Value| json!({"host_id": "a", "source_host": source, "path": "/x", "line_number": 3, "text": "t"});
        let line = |host| json!({"host": host, "path": "/x", "line": 3, "text": "t"});
        assert_eq!(json_hit(&hit(json!("b"))), line("b"));
        assert_eq!(json_hit(&hit(Value::Null)), line("a"));
        let mut without = hit(Value::Null);
        without.as_object_mut().unwrap().remove("source_host");
        assert_eq!(json_hit(&without), line("a"));
    }

    #[test]
    fn archive_provenance_survives_cli_rendering() {
        let hit = json!({"host_id":"reader","source_host":"machine","path":"/old",
            "line_number":1,"text":"match","archive":true,"archive_age_ms":4000});
        assert_eq!(json_hit(&hit)["archive_age_ms"], 4000);
        assert_eq!(
            format_hit(&hit).unwrap(),
            "machine [archive, 4s old]:/old:1:match"
        );
    }

    #[test]
    fn errors_and_notes_name_their_host() {
        let data = json!({"host_status": [
            {"host_id": "a", "ok": true, "error": null},
            {"host_id": "box", "ok": false, "error": "slow", "note": "as of today"}
        ]});
        assert_eq!(remarks(&data), ["box: slow", "box: as of today"]);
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

    #[test]
    fn tool_question_preserves_the_mcp_request_object() {
        let command = Command::Tool {
            name: "find_paths".into(),
            args: r#"{"pattern":"needle","hosts":["archive"],"max_matches":7}"#.into(),
            json: true,
        };
        let (name, args, json) = tool_question(&command).unwrap();
        assert_eq!(name, "find_paths");
        assert_eq!(
            args,
            serde_json::json!({"pattern":"needle","hosts":["archive"],"max_matches":7})
        );
        assert!(json);
    }

    #[test]
    fn terminal_empty_page_with_the_same_cursor_is_stalled() {
        let page = json!({"state":"lost", "cursor":"same", "results":[]});
        assert!(terminal_cursor_stalled("same", &page));
        assert!(!terminal_cursor_stalled(
            "same",
            &json!({"state":"running", "cursor":"same", "results":[]})
        ));
        assert!(!terminal_cursor_stalled(
            "same",
            &json!({"state":"lost", "cursor":"next", "results":[]})
        ));
    }
}

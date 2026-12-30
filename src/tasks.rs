//! MCP Tasks extension (`io.modelcontextprotocol/tasks`) for long searches.
//!
//! Pure mapping between a search job snapshot and the task wire shapes. A task
//! id is the existing search job id, so no second job store exists. All I/O
//! (starting the job, reading its snapshot) stays at the edge in `server.rs`.

use serde_json::{json, Value};

pub const EXTENSION: &str = "io.modelcontextprotocol/tasks";
const CLIENT_CAPS: &str = "io.modelcontextprotocol/clientCapabilities";
pub const POLL_INTERVAL_MS: u64 = 1_000;
pub const TTL_MS: u64 = 3_600_000;
/// JSON-RPC code for a missing required client capability.
pub const MISSING_CLIENT_CAPABILITY: i64 = -32021;

/// The client declared the Tasks extension in this request's capabilities.
pub fn client_supports_tasks(params: &Value) -> bool {
    params
        .pointer("/_meta")
        .and_then(|meta| meta.get(CLIENT_CAPS))
        .and_then(|caps| caps.get("extensions"))
        .and_then(|ext| ext.get(EXTENSION))
        .is_some_and(Value::is_object)
}

/// Only the long fan-out search becomes a task; everything else answers inline.
pub fn is_task_tool(name: &str) -> bool {
    matches!(name, "search" | "search_text")
}

/// Civil date from days since the Unix epoch (Howard Hinnant's algorithm).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

pub fn iso8601(ms: u64) -> String {
    let secs = (ms / 1_000) as i64;
    let (y, mo, d) = civil_from_days(secs.div_euclid(86_400));
    let rem = secs.rem_euclid(86_400);
    format!(
        "{y:04}-{mo:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3_600,
        rem % 3_600 / 60,
        rem % 60
    )
}

fn progress_message(snapshot: &Value) -> String {
    let hits = snapshot
        .get("results")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let pending: Vec<&str> = snapshot
        .get("pending_hosts")
        .and_then(Value::as_array)
        .map(|hosts| hosts.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    if pending.is_empty() {
        format!("{hits} hits")
    } else {
        format!("{hits} hits so far; waiting for {}", pending.join(", "))
    }
}

fn status_of(state: &str) -> &'static str {
    match state {
        "running" => "working",
        "cancelled" => "cancelled",
        "failed" | "lost" | "expired" => "failed",
        _ => "completed",
    }
}

/// Task fields shared by `CreateTaskResult` and `tasks/get`.
pub fn task_view(job_id: &str, snapshot: &Value, now_ms: u64) -> Value {
    let state = snapshot
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("running");
    let created = snapshot
        .get("created_ms")
        .and_then(Value::as_u64)
        .unwrap_or(now_ms);
    json!({
        "taskId": job_id,
        "status": status_of(state),
        "statusMessage": progress_message(snapshot),
        "createdAt": iso8601(created),
        "lastUpdatedAt": iso8601(now_ms),
        "ttlMs": TTL_MS,
        "pollIntervalMs": POLL_INTERVAL_MS,
    })
}

pub fn create_task_result(job_id: &str, snapshot: &Value, now_ms: u64) -> Value {
    let mut task = task_view(job_id, snapshot, now_ms);
    task["resultType"] = json!("task");
    task
}

/// `tasks/get` result. `final_content` is the redacted, bounded tool result
/// prepared at the edge; it is attached only when the task is terminal.
pub fn get_task_result(
    job_id: &str,
    snapshot: &Value,
    now_ms: u64,
    final_content: Option<Value>,
) -> Value {
    let mut task = task_view(job_id, snapshot, now_ms);
    task["resultType"] = json!("complete");
    match task["status"].as_str() {
        Some("completed") => {
            if let Some(content) = final_content {
                task["result"] = content;
            }
        }
        Some("failed") => {
            let message = snapshot
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("search failed or was lost");
            task["error"] = json!({"code": -32000, "message": message});
        }
        _ => {}
    }
    task
}

pub fn missing_capability_error() -> Value {
    json!({
        "code": MISSING_CLIENT_CAPABILITY,
        "message": "Missing required client capability",
        "data": {"requiredCapabilities": {"extensions": {EXTENSION: {}}}}
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caps() -> Value {
        json!({"_meta": {CLIENT_CAPS: {"extensions": {EXTENSION: {}}}}})
    }

    #[test]
    fn detects_declared_extension_only() {
        assert!(client_supports_tasks(&caps()));
        assert!(!client_supports_tasks(&json!({})));
        assert!(!client_supports_tasks(
            &json!({"_meta": {CLIENT_CAPS: {"extensions": {}}}})
        ));
    }

    #[test]
    fn formats_epoch_dates() {
        assert_eq!(iso8601(0), "1970-01-01T00:00:00Z");
        assert_eq!(iso8601(1_797_608_158_000), "2026-12-18T15:35:58Z");
        assert_eq!(iso8601(951_782_400_000), "2000-02-29T00:00:00Z");
    }

    #[test]
    fn running_job_is_working_with_progress() {
        let snap = json!({"state":"running","created_ms":1000,"results":[{}, {}],"pending_hosts":["server-44","server-88"]});
        let task = create_task_result("job-1", &snap, 5000);
        assert_eq!(task["resultType"], "task");
        assert_eq!(task["taskId"], "job-1");
        assert_eq!(task["status"], "working");
        assert_eq!(
            task["statusMessage"],
            "2 hits so far; waiting for server-44, server-88"
        );
        assert_eq!(task["createdAt"], "1970-01-01T00:00:01Z");
    }

    #[test]
    fn completed_job_inlines_result_only_when_terminal() {
        let done = json!({"state":"complete","results":[{}],"pending_hosts":[]});
        let content = json!({"content":[{"type":"text","text":"x"}],"isError":false});
        let task = get_task_result("j", &done, 1, Some(content.clone()));
        assert_eq!(task["status"], "completed");
        assert_eq!(task["resultType"], "complete");
        assert_eq!(task["result"], content);
        let cancelled = json!({"state":"cancelled","pending_hosts":[]});
        let task = get_task_result("job-1", &cancelled, 6000, None);
        assert_eq!(task["status"], "cancelled");
        assert!(task.get("result").is_none() && task.get("error").is_none());
        let running = json!({"state":"running"});
        let task = get_task_result("j", &running, 1, Some(content));
        assert!(task.get("result").is_none());
    }

    #[test]
    fn lost_and_expired_jobs_fail_with_jsonrpc_error() {
        for state in ["lost", "expired", "failed"] {
            let snap = json!({"state": state, "error": "gone"});
            let task = get_task_result("j", &snap, 1, None);
            assert_eq!(task["status"], "failed");
            assert_eq!(task["error"]["message"], "gone");
        }
    }

    #[test]
    fn only_search_tools_become_tasks() {
        assert!(is_task_tool("search"));
        assert!(!is_task_tool("read_text"));
    }
}

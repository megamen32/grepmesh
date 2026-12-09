//! Isolated child OAuth task endpoint. It is not mounted until the issuer gate is accepted.
use crate::{
    backend::{PerHostStatus, ReadResponse},
    child_task_auth::{ChildTaskVerifier, TaskGrant, TaskReceipt},
    jobs::SearchJobs,
    mcp::{normalize_request, HostsInput, MeshService, ReadTextArgs, SearchArgs},
    server::{
        compact_job_search_data, tool_content, tool_meta, validate_origin,
        validate_transport_headers,
    },
};
use anyhow::{anyhow, Result};
use axum::{
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

#[derive(Clone)]
pub(crate) struct ChildTasks {
    service: Arc<MeshService>,
    jobs: SearchJobs,
    verifier: Arc<ChildTaskVerifier>,
    subscriptions: Arc<tokio::sync::Semaphore>,
}

impl ChildTasks {
    pub(crate) fn router(
        service: Arc<MeshService>,
        jobs: SearchJobs,
        verifier: ChildTaskVerifier,
    ) -> Router {
        Router::new()
            .route("/mcp/child", post(handle))
            .with_state(Self {
                service,
                jobs,
                verifier: Arc::new(verifier),
                subscriptions: Arc::new(tokio::sync::Semaphore::new(32)),
            })
    }
}

fn task_capable(params: &Value) -> bool {
    params.pointer("/_meta/io.modelcontextprotocol~1clientCapabilities/extensions/io.modelcontextprotocol~1tasks")
        .and_then(Value::as_object).is_some()
}

fn rpc_error(id: &Value, code: i64, message: &str) -> Response {
    (
        StatusCode::OK,
        Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{backend::LocalBackend, child_task_auth::TaskIdentity, topology::Topology};
    use std::{collections::BTreeMap, fs};

    #[test]
    fn child_read_is_confined_to_current_grant_roots() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a");
        let b = dir.path().join("b");
        fs::create_dir_all(&a).unwrap();
        fs::create_dir_all(&b).unwrap();
        fs::write(a.join("file.txt"), "allowed-child-read-marker").unwrap();
        fs::write(b.join("file.txt"), "other-child-read-marker").unwrap();
        let local = LocalBackend::from_config_with_ingestion(
            "local",
            dir.path(),
            Default::default(),
            BTreeMap::from([("a".into(), vec![a.clone()]), ("b".into(), vec![b.clone()])]),
            Vec::new(),
            None,
            Default::default(),
            Default::default(),
        );
        let service = MeshService::new(local, Topology::new("local", vec![]));
        let grant = TaskGrant {
            identity: TaskIdentity {
                issuer: "issuer".into(),
                subject: "user".into(),
                client_id: "client".into(),
                audience: "aud".into(),
                grant_id: "grant".into(),
            },
            revision: 1,
            root_ids: vec!["a".into()],
            expires_at: u64::MAX,
        };
        let request = |path| json!({"host":"local", "path":path});
        let allowed = child_read_text(&service, &grant, &request(a.join("file.txt"))).unwrap();
        assert!(allowed.to_string().contains("allowed-child-read-marker"));
        assert!(child_read_text(&service, &grant, &request(b.join("file.txt"))).is_err());
        assert!(child_read_text(
            &service,
            &grant,
            &json!({"host":"remote", "path":a.join("file.txt")})
        )
        .is_err());
    }
}

fn child_tool_content(data: Value, service: &MeshService) -> Result<Value> {
    let mut result = tool_content(data, service)?;
    result["resultType"] = json!("complete");
    Ok(result)
}

fn child_read_text(service: &MeshService, grant: &TaskGrant, arguments: &Value) -> Result<Value> {
    anyhow::ensure!(
        arguments.get("filesystem_acl").is_none_or(Value::is_null),
        "client ACL is forbidden"
    );
    let args: ReadTextArgs = serde_json::from_value(arguments.clone())?;
    anyhow::ensure!(
        (args.host == "local" || args.host == service.local.host_id)
            && args
                .source_host
                .as_ref()
                .is_none_or(|source| source == &service.local.host_id)
            && args.origin_host.is_none()
            && args.hop_count.is_none(),
        "only local reads are permitted"
    );
    anyhow::ensure!(
        !grant.root_ids.is_empty()
            && grant
                .root_ids
                .iter()
                .all(|id| service.local.has_named_root(id)),
        "invalid grant roots"
    );
    let roots = service
        .local
        .selected_ranked_roots(&grant.root_ids)?
        .into_iter()
        .map(|path| {
            path.into_os_string()
                .into_string()
                .map_err(|_| anyhow!("invalid root path"))
        })
        .collect::<Result<Vec<_>>>()?;
    let policy = service.redaction_policy_snapshot();
    let redaction = policy.mcp_masks().then_some(&policy);
    let chunks = service.local.read_text_with_acl_roots(
        &args.path,
        args.start_line,
        args.end_line,
        Some(&roots),
        redaction,
    )?;
    let normalized = normalize_request(
        &service.local.host_id,
        vec![service.local.host_id.clone()],
        Some(HostsInput::One("local".into())),
        args.request_id,
        None,
        None,
    )?;
    let data = ReadResponse {
        source_host: args.source_host,
        request_id: normalized.request_id,
        origin_host: normalized.origin_host,
        hop_count: normalized.hop_count,
        host_id: service.local.host_id.clone(),
        target_host_id: service.local.host_id.clone(),
        partial: false,
        truncated: false,
        path: args.path.display().to_string(),
        start_line: args.start_line.unwrap_or(1),
        end_line: args.end_line.unwrap_or(usize::MAX),
        chunks,
        host_status: vec![PerHostStatus::complete(service.local.host_id.clone())],
    };
    child_tool_content(serde_json::to_value(data)?, service)
}

async fn handle(
    State(state): State<ChildTasks>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let id = payload.get("id").cloned().unwrap_or(Value::Null);
    if validate_origin(&headers).is_err() || validate_transport_headers(&headers, &payload).is_err()
    {
        return rpc_error(&id, -32020, "invalid MCP transport headers");
    }
    let Some(token) = headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .filter(|t| !t.is_empty())
    else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let is_read = payload.get("method").and_then(Value::as_str) == Some("tools/call")
        && payload.pointer("/params/name").and_then(Value::as_str) == Some("read_text");
    let scope = if is_read {
        "grepmesh.read"
    } else {
        "grepmesh.search"
    };
    let Ok(grant) = state.verifier.authenticate(token, scope).await else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let method = payload
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let params = payload.get("params").cloned().unwrap_or(Value::Null);
    if method == "subscriptions/listen" {
        return listen(state, id, params, token.to_owned(), &headers).await;
    }
    let result: Result<Value> = async {
        Ok(match method {
            "server/discover" => json!({"resultType":"complete","supportedVersions":["2026-07-28"],
                "capabilities":{"tools":{"listChanged":false},"extensions":{"io.modelcontextprotocol/tasks":{}}},
                "ttlMs":30000,"cacheScope":"private","_meta":{"io.modelcontextprotocol/serverInfo":{"name":"grepmesh","version":env!("CARGO_PKG_VERSION")}}}),
            "tools/list" => json!({"resultType":"complete","tools":[tool_meta("search", "Search authorized local roots"),
                tool_meta("read_text", "Read text inside currently authorized local roots"),
                tool_meta("search_status", "Read a page of an authorized search task")]}),
            "tools/call" if params.get("name").and_then(Value::as_str) == Some("search") => {
                let mut arguments = params.get("arguments").cloned().ok_or_else(|| anyhow!("missing search arguments"))?;
                anyhow::ensure!(arguments.get("filesystem_acl").is_none_or(Value::is_null), "client ACL is forbidden");
                let local_host = |name: &str| name == "local" || name == state.service.local.host_id;
                let local_only = match arguments.get("hosts") {
                    None | Some(Value::Null) => true,
                    Some(Value::String(name)) => local_host(name),
                    Some(Value::Array(names)) => names.len() == 1 && names[0].as_str().is_some_and(local_host),
                    _ => false,
                };
                anyhow::ensure!(local_only, "only local search is permitted");
                let wait = arguments.get("wait_ms").and_then(Value::as_u64).unwrap_or(500);
                if let Some(obj) = arguments.as_object_mut() { obj.remove("wait_ms"); }
                let mut args: SearchArgs = serde_json::from_value(arguments)?;
                anyhow::ensure!(args.origin_host.is_none() && args.hop_count.is_none(), "forwarded search is forbidden");
                args.hosts = Some(HostsInput::One("local".into()));
                args.request_id = None;
                if args.roots.is_empty() { args.roots = grant.root_ids.clone(); }
                anyhow::ensure!(args.roots.iter().all(|root| grant.root_ids.contains(root) && state.service.local.has_named_root(root)), "search roots are outside the current grant");
                if wait == 0 || !task_capable(&params) {
                    child_tool_content(state.service.call_search(args).await?.data, &state.service)?
                } else {
                    let receipt = TaskReceipt::new(&grant, &args.roots)?;
                    let task_id = state.jobs.start_task(state.service.as_ref().clone(), args, receipt)?;
                    let mut view = task_view(&state, &grant, &task_id)?;
                    view.as_object_mut().unwrap().remove("result");
                    view.as_object_mut().unwrap().remove("error");
                    view["resultType"] = json!("task");
                    view
                }
            }
            "tools/call" if params.get("name").and_then(Value::as_str) == Some("search_status") => {
                let args = params.get("arguments").ok_or_else(|| anyhow!("missing arguments"))?;
                let task_id = args.get("job_id").and_then(Value::as_str).ok_or_else(|| anyhow!("missing task"))?;
                let _ = state.jobs.task_details(task_id, &grant)?;
                let data = state.jobs.status(task_id, args.get("cursor").and_then(Value::as_str), args.get("page_size").and_then(Value::as_u64).map(|n| n as usize))?;
                let data = if state.jobs.is_verbose(task_id)? { data } else { compact_job_search_data(data)? };
                child_tool_content(data, &state.service)?
            }
            "tools/call" if params.get("name").and_then(Value::as_str) == Some("read_text") => {
                child_read_text(&state.service, &grant, params.get("arguments").ok_or_else(|| anyhow!("missing arguments"))?)?
            }
            "tasks/get" => {
                let task_id = params.get("taskId").and_then(Value::as_str).ok_or_else(|| anyhow!("missing task"))?;
                let mut task = task_view(&state, &grant, task_id)?;
                task["resultType"] = json!("complete"); task
            }
            "tasks/cancel" => {
                let task_id = params.get("taskId").and_then(Value::as_str).ok_or_else(|| anyhow!("missing task"))?;
                state.jobs.cancel_task(task_id, &grant)?;
                json!({"resultType":"complete"})
            }
            "tasks/update" => {
                let task_id = params.get("taskId").and_then(Value::as_str).ok_or_else(|| anyhow!("missing task"))?;
                let _ = state.jobs.task_details(task_id, &grant)?;
                json!({"resultType":"complete"})
            }
            _ => return Err(anyhow!("method not found")),
        })
    }.await;
    match result {
        Ok(value) => (
            StatusCode::OK,
            Json(json!({"jsonrpc":"2.0","id":id,"result":value})),
        )
            .into_response(),
        Err(_) => rpc_error(&id, -32602, "request not permitted or invalid"),
    }
}

fn task_view(state: &ChildTasks, grant: &TaskGrant, id: &str) -> Result<Value> {
    let details = state.jobs.task_details(id, grant)?;
    let timestamp = |ms| {
        chrono::DateTime::from_timestamp_millis(ms as i64)
            .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
            .ok_or_else(|| anyhow!("invalid task timestamp"))
    };
    let data = state.jobs.status(id, None, None)?;
    let job_state = data
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("expired");
    anyhow::ensure!(job_state != "expired", "task expired");
    let status = if details.cancelled {
        "cancelled"
    } else if job_state == "running" {
        "working"
    } else if job_state == "lost" || data.get("error").is_some() {
        "failed"
    } else {
        "completed"
    };
    let mut task = json!({"taskId":id,"status":status,"createdAt":timestamp(details.created_ms)?,
        "lastUpdatedAt":timestamp(details.updated_ms)?,"ttlMs":details.ttl_ms,"pollIntervalMs":100});
    if status == "completed" {
        let data = if state.jobs.is_verbose(id)? {
            data
        } else {
            compact_job_search_data(data)?
        };
        task["result"] = child_tool_content(data, &state.service)?;
    } else if status == "failed" {
        task["error"] = json!({"code":-32000,"message":"search interrupted or job storage failed"});
    }
    Ok(task)
}

async fn listen(
    state: ChildTasks,
    id: Value,
    params: Value,
    token: String,
    headers: &HeaderMap,
) -> Response {
    if !task_capable(&params) {
        return (StatusCode::OK, Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32021,
            "message":"Missing required client capability","data":{"requiredCapabilities":{"extensions":{"io.modelcontextprotocol/tasks":{}}}}}}))).into_response();
    }
    if !headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| s.contains("text/event-stream"))
    {
        return rpc_error(&id, -32602, "subscription requires text/event-stream");
    }
    let Some(ids) = params
        .pointer("/notifications/taskIds")
        .and_then(Value::as_array)
    else {
        return rpc_error(&id, -32602, "taskIds required");
    };
    if ids.is_empty() || ids.len() > 32 {
        return rpc_error(&id, -32602, "invalid taskIds");
    }
    let Some(ids) = ids
        .iter()
        .map(|v| v.as_str().map(str::to_owned))
        .collect::<Option<Vec<_>>>()
    else {
        return rpc_error(&id, -32602, "invalid taskIds");
    };
    let Ok(grant) = state.verifier.authenticate(&token, "grepmesh.search").await else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    if ids
        .iter()
        .any(|task_id| state.jobs.task_details(task_id, &grant).is_err())
    {
        return rpc_error(&id, -32602, "task expired or not found");
    }
    let Ok(permit) = state.subscriptions.clone().try_acquire_owned() else {
        return rpc_error(&id, -32000, "too many subscriptions");
    };
    let mut changes = state.jobs.subscribe();
    let (tx, rx) = tokio::sync::mpsc::channel::<String>(1);
    tokio::spawn(async move {
        let _permit = permit;
        let Ok(current) = state.verifier.authenticate(&token, "grepmesh.search").await else {
            return;
        };
        if ids
            .iter()
            .any(|task_id| state.jobs.task_details(task_id, &current).is_err())
        {
            return;
        }
        let ack = json!({"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged","params":{
            "_meta":{"io.modelcontextprotocol/subscriptionId":id},"notifications":{"taskIds":ids}}});
        if tx
            .send(format!("event: message\ndata: {ack}\n\n"))
            .await
            .is_err()
        {
            return;
        }
        let mut previous = std::collections::BTreeMap::new();
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        'observe: loop {
            let Ok(current) = state.verifier.authenticate(&token, "grepmesh.search").await else {
                return;
            };
            for task_id in &ids {
                let Ok(task) = task_view(&state, &current, task_id) else {
                    return;
                };
                if previous.get(task_id) == Some(&task) {
                    continue;
                }
                let slot = tokio::select! {
                    result = tx.reserve() => match result { Ok(slot) => slot, Err(_) => return },
                    _ = interval.tick() => continue 'observe,
                };
                let Ok(current) = state.verifier.authenticate(&token, "grepmesh.search").await
                else {
                    return;
                };
                let Ok(mut task) = task_view(&state, &current, task_id) else {
                    return;
                };
                previous.insert(task_id.clone(), task.clone());
                task["_meta"] = json!({"io.modelcontextprotocol/subscriptionId":id});
                let event = json!({"jsonrpc":"2.0","method":"notifications/tasks","params":task});
                slot.send(format!("event: message\ndata: {event}\n\n"));
            }
            tokio::select! { _ = tx.closed() => return, result = changes.changed() => if result.is_err() { return; }, _ = interval.tick() => {} }
        }
    });
    let stream = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv()
            .await
            .map(|frame| (Ok::<_, std::convert::Infallible>(frame), rx))
    });
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        axum::body::Body::from_stream(stream),
    )
        .into_response()
}

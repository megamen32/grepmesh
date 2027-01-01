use crate::{
    backend::LocalBackend,
    compute::{ComputeWorker, OcrExtractRequest},
    config::AppConfig,
    jobs::SearchJobs,
    mcp::{compact_search_response_data, MeshService, SearchArgs},
    search_wait::DEFAULT_SEARCH_WAIT_MS,
    topology::{PeerConfig, Topology},
};
use anyhow::{anyhow, Result};
use axum::{
    extract::{rejection::JsonRejection, DefaultBodyLimit, Request, State},
    http::{header, HeaderMap, StatusCode, Uri},
    middleware::{self, Next},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};
use std::{env, fs, sync::Arc, time::Duration};

const DEFAULT_PROTOCOL_VERSION: &str = "2025-06-18";
const CURRENT_PROTOCOL_VERSION: &str = "2026-07-28";

#[derive(Clone)]
struct AppState {
    service: Arc<MeshService>,
    compute: Arc<ComputeWorker>,
    jobs: SearchJobs,
    peer_auth_token: Option<String>,
    remote_index_auth_token: Option<String>,
    require_peer_auth: bool,
}

pub async fn run_server(mut config: AppConfig) -> Result<()> {
    let redaction_policy = Arc::new(std::sync::RwLock::new(
        crate::redact::load_policy(&config.redaction)
            .map_err(|error| anyhow!("invalid redaction policy: {error}"))?,
    ));
    crate::known_secrets::spawn_refresh(Arc::clone(&redaction_policy));
    let peer_auth_token = config
        .peer_auth_token_env
        .as_deref()
        .map(env::var)
        .transpose()?
        .filter(|token| !token.trim().is_empty());
    let remote_index_auth_token = config
        .remote_index_auth_token_env
        .as_deref()
        .map(env::var)
        .transpose()?
        .filter(|token| !token.trim().is_empty());
    let remote_index_configured =
        config.remote_index_source.is_some() || config.remote_index_store.is_some();
    if remote_index_configured && remote_index_auth_token.is_none() {
        return Err(anyhow!(
            "remote index is configured but its bearer token is unavailable"
        ));
    }
    if remote_index_configured && !config.bind.ip().is_loopback() && peer_auth_token.is_none() {
        return Err(anyhow!(
            "network-bound remote index MCP requires a configured peer bearer token"
        ));
    }
    // Reserve both sockets before starting index writers or filesystem watches.
    let remote_bind = config.bind;
    let local_bind = config.local_bind;
    if local_bind.is_some_and(|bind| !bind.ip().is_loopback()) {
        return Err(anyhow!("local_bind must be a loopback address"));
    }
    let listener = tokio::net::TcpListener::bind(remote_bind).await?;
    let local_listener = match local_bind.filter(|bind| *bind != remote_bind) {
        Some(bind) => Some(tokio::net::TcpListener::bind(bind).await?),
        None => None,
    };
    let topology = Topology::new(config.host_id.clone(), config.peers.clone());
    config.ocr.mesh_peers =
        crate::compute_client::merge_compute_peers(topology.clone(), &config.ocr.mesh_peers);
    if config.compute.enabled {
        let local_compute_address = config.local_bind.unwrap_or_else(|| {
            if config.bind.ip().is_unspecified() {
                std::net::SocketAddr::from(([127, 0, 0, 1], config.bind.port()))
            } else {
                config.bind
            }
        });
        let local_compute_url = format!("http://{local_compute_address}/mcp");
        config.ocr.mesh_peers.push(PeerConfig {
            host_id: config.host_id.clone(),
            local_url: local_compute_url.clone(),
            routable_url: local_compute_url,
            gptadmin_proxy_url: None,
            gptadmin_relay_url: None,
        });
    }
    config.ocr.mesh_peer_token_env = config.peer_auth_token_env.clone();
    let compute = Arc::new(ComputeWorker::new(
        config.host_id.clone(),
        config.compute.clone(),
        config.ocr.clone(),
    ));
    if config.userio.enabled {
        // The cache root must exist before the index watcher registers its
        // roots: notify refuses to watch a missing directory and the adapter
        // would then populate an unindexed cache until the next full rebuild.
        for dir in ["conversations", "attachments"] {
            if let Err(error) = fs::create_dir_all(config.userio.cache_dir.join(dir)) {
                tracing::warn!(
                    dir = %config.userio.cache_dir.join(dir).display(),
                    error = %error,
                    "cannot prepare userio cache directory"
                );
            }
        }
    }
    let mut index_limits = config.limits.clone();
    if let Some(source) = config.remote_index_source.as_ref() {
        index_limits
            .index_activity
            .activity_bucket_roots
            .extend(source.roots.values().flatten().cloned());
    }
    let mut local = LocalBackend::from_config_with_ingestion_and_index_secret_files(
        config.host_id.clone(),
        config.root.clone(),
        index_limits,
        config.roots.clone(),
        config.exclude_globs.clone(),
        if config.index_enabled {
            config.index_path.clone()
        } else {
            None
        },
        config.stt.clone(),
        config.ocr.clone(),
        config.redaction.index_secret_files,
    );
    let remote_index_store = config
        .remote_index_store
        .clone()
        .map(crate::remote_index::RemoteIndexStore::open)
        .transpose()?;
    if let Some(store) = remote_index_store.clone() {
        local = local.with_remote_index_store(store);
    }
    let backup_catalog = config.backup_catalog.clone();
    // A network-bound remote-index source/store requires peer auth above so
    // MCP search cannot bypass the separately authenticated source-sync API.
    // Other deployments retain the existing opt-in peer-auth behavior.
    let require_peer_auth = peer_auth_token.is_some();
    if let (Some(sync), Some(index_path)) = (
        config.remote_index_source.clone(),
        config.index_path.clone(),
    ) {
        crate::remote_index::spawn_source_sync(sync, index_path, remote_index_auth_token.clone());
    }
    // A cloud disk is as private as the archive: with an owner key only the owner searches it.
    let has_owner = env::var_os("GREPMESH_OWNER_KEY").is_some();
    let open_clouds = match has_owner {
        true => Default::default(),
        false => config.cloud_contents.clone(),
    };
    let service = Arc::new(
        MeshService::new(local, topology)
            .with_redaction_policy(Arc::clone(&redaction_policy))
            .with_disk_usage(config.disk_usage.clone())
            .with_cloud_contents(open_clouds)
            .with_peer_auth_token(peer_auth_token.clone()),
    );
    let jobs = SearchJobs::persistent(config.job_store_root(), &service.local.limits)?;

    let mut console_service = Arc::clone(&service);
    let mut console_jobs = jobs.clone();
    let browser_owner = crate::console::OwnerLogin::from_env()?;
    let console_config = config.clone();
    if config.userio.enabled {
        if !config
            .roots
            .values()
            .flatten()
            .any(|root| root == &config.userio.cache_dir)
        {
            tracing::warn!(
                cache = %config.userio.cache_dir.display(),
                "userio cache_dir is not listed in roots; rendered messages will not be indexed"
            );
        }
        crate::userio::spawn_poller(config.userio.clone());
    }
    let owner = match env::var("GREPMESH_OWNER_KEY") {
        Ok(key) => {
            anyhow::ensure!(
                key.len() >= 32 && key.trim() == key && peer_auth_token.as_ref() != Some(&key),
                "invalid independent owner key"
            );
            let roots = env::var_os("GREPMESH_OWNER_ROOTS")
                .map(|v| serde_json::from_str(&v.to_string_lossy()))
                .transpose()?
                .unwrap_or_default();
            let mut personal = service
                .for_native_owner(roots)?
                .with_cloud_contents(config.cloud_contents.clone());
            let topology = personal
                .topology
                .read()
                .map_err(|_| anyhow!("topology lock"))?
                .clone();
            personal.topology = Arc::new(std::sync::RwLock::new(topology));
            let private_jobs = SearchJobs::persistent(
                config.job_store_root().join(".grepmesh-jobs-personal"),
                &service.local.limits,
            )?;
            crate::native_mesh::attach(&mut personal, private_jobs.clone()).await?;
            let personal = Arc::new(personal);
            if browser_owner.is_some() {
                console_service = personal.clone();
                console_jobs = private_jobs.clone();
            }
            Some(AppState {
                service: personal,
                compute: compute.clone(),
                jobs: private_jobs,
                peer_auth_token: Some(key),
                remote_index_auth_token: None,
                require_peer_auth: true,
            })
        }
        Err(env::VarError::NotPresent) if browser_owner.is_none() => None,
        Err(e) => return Err(e.into()),
    };
    let handover = owner
        .as_ref()
        .and_then(|owner| crate::live_or_cloud::Handover::for_owner(&owner.service));
    if let Err(error) = crate::live_or_cloud::start(service.local.index.clone(), handover).await {
        tracing::warn!(%error, "could not initialize archive handover");
    }
    let mut remote_app = build_with_owner(
        AppState {
            service: Arc::clone(&service),
            compute: Arc::clone(&compute),
            jobs: jobs.clone(),
            peer_auth_token: peer_auth_token.clone(),
            remote_index_auth_token: remote_index_auth_token.clone(),
            require_peer_auth,
        },
        if remote_bind.ip().is_loopback() {
            owner.clone()
        } else {
            None
        },
    );
    if let Some(local_listener) = local_listener {
        let local_app = build_with_owner(
            AppState {
                service,
                compute,
                jobs,
                peer_auth_token,
                remote_index_auth_token,
                require_peer_auth: false,
            },
            owner,
        )
        .merge(crate::console::router(
            console_service,
            browser_owner,
            console_jobs,
            backup_catalog,
            console_config,
            Arc::clone(&redaction_policy),
        ));
        tokio::try_join!(
            axum::serve(listener, remote_app),
            axum::serve(local_listener, local_app)
        )?;
    } else {
        if remote_bind.ip().is_loopback() {
            remote_app = remote_app.merge(crate::console::router(
                console_service,
                browser_owner,
                console_jobs,
                backup_catalog,
                console_config,
                Arc::clone(&redaction_policy),
            ));
        }
        axum::serve(listener, remote_app).await?;
    }
    Ok(())
}

#[cfg(test)]
fn build_app(state: AppState) -> Router {
    build_with_owner(state, None)
}
fn build_with_owner(state: AppState, owner: Option<AppState>) -> Router {
    let max_request_bytes = state.compute.max_request_bytes().max(2 * 1024 * 1024);
    let admin = owner.as_ref().and_then(|s| s.peer_auth_token.clone());
    let choose = move |State(base): State<AppState>,
                       headers: HeaderMap,
                       body: std::result::Result<Json<Value>, JsonRejection>| {
        let owner = owner.clone();
        async move {
            if let Some(personal) = owner {
                if headers.contains_key(header::AUTHORIZATION) {
                    if headers.get_all(header::AUTHORIZATION).iter().count() != 1 {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    if validate_peer_auth(&headers, personal.peer_auth_token.as_deref()).is_ok() {
                        return handle_rpc(State(personal), headers, body).await;
                    }
                    if let Some(profile) = crate::access::resolve(&headers) {
                        if matches!(profile, crate::access::Profile::Searcher)
                            && !body
                                .as_ref()
                                .is_ok_and(|json| crate::access::searcher_allows(&json.0))
                        {
                            return StatusCode::FORBIDDEN.into_response();
                        }
                        if body.as_ref().is_ok_and(|json| {
                            !crate::access::folder_cursor_allowed(
                                &json.0,
                                matches!(profile, crate::access::Profile::Owner),
                            )
                        }) {
                            return StatusCode::FORBIDDEN.into_response();
                        }
                        let mut selected = match profile {
                            crate::access::Profile::Reader => base,
                            crate::access::Profile::Owner | crate::access::Profile::Searcher => {
                                personal
                            }
                        };
                        selected.require_peer_auth = false;
                        return handle_rpc(State(selected), headers, body).await;
                    }
                    if validate_peer_auth(&headers, base.peer_auth_token.as_deref()).is_err() {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                }
            }
            let trusted_peer =
                validate_peer_auth(&headers, base.peer_auth_token.as_deref()).is_ok();
            if body
                .as_ref()
                .is_ok_and(|json| !crate::access::folder_cursor_allowed(&json.0, trusted_peer))
            {
                return StatusCode::FORBIDDEN.into_response();
            }
            handle_rpc(State(base), headers, body).await
        }
    };
    Router::new()
        .route("/", post(choose.clone()))
        .route("/health", get(health))
        .route("/mcp", post(choose))
        .route(
            "/api/access",
            post(
                move |headers: HeaderMap, Json(args): Json<Value>| async move {
                    if headers.get_all(header::AUTHORIZATION).iter().count() != 1
                        || validate_peer_auth(&headers, admin.as_deref()).is_err()
                        || validate_origin(&headers).is_err()
                    {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    match crate::access::manage(args) {
                        Ok(data) => Json(data).into_response(),
                        Err(e) => (
                            StatusCode::BAD_REQUEST,
                            Json(json!({"error":e.to_string()})),
                        )
                            .into_response(),
                    }
                },
            ),
        )
        .route("/compute/status", get(compute_status))
        .route("/compute/ocr", post(compute_extract))
        .route("/index/v1/status", get(remote_index_status))
        .route("/index/v1/upsert", post(remote_index_upsert))
        .route("/index/v1/delete", post(remote_index_delete))
        .layer(DefaultBodyLimit::max(max_request_bytes))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            guard_request_intake,
        ))
        .with_state(state)
}

fn authorize_remote_index(state: &AppState, headers: &HeaderMap) -> Result<()> {
    // Remote index writes/status use their own bearer token. Do not couple this
    // ACL to the optional general mesh peer token, which would break peers that
    // do not participate in the remote-index source relationship.
    validate_remote_index_auth(headers, state.remote_index_auth_token.as_deref())
}

fn validate_remote_index_auth(headers: &HeaderMap, token: Option<&str>) -> Result<()> {
    let token = token
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| anyhow!("remote index bearer auth is not configured"))?;
    validate_peer_auth(headers, Some(token))
}

async fn remote_index_status(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(error) = authorize_remote_index(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": error.to_string()})),
        )
            .into_response();
    }
    match state
        .service
        .local
        .remote_index
        .as_ref()
        .map(crate::remote_index::RemoteIndexStore::status)
        .transpose()
    {
        Ok(Some(status)) => (StatusCode::OK, Json(status)).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"remote index store is disabled"})),
        )
            .into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":error.to_string()})),
        )
            .into_response(),
    }
}

async fn remote_index_upsert(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(document): Json<crate::remote_index::RemoteDocument>,
) -> Response {
    if let Err(error) = authorize_remote_index(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": error.to_string()})),
        )
            .into_response();
    }
    match state
        .service
        .local
        .remote_index
        .as_ref()
        .ok_or_else(|| anyhow!("remote index store is disabled"))
        .and_then(|store| store.upsert(document))
    {
        Ok(()) => (StatusCode::OK, Json(json!({"accepted":true}))).into_response(),
        Err(error) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":error.to_string()})),
        )
            .into_response(),
    }
}

async fn remote_index_delete(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(deletion): Json<crate::remote_index::RemoteDelete>,
) -> Response {
    if let Err(error) = authorize_remote_index(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": error.to_string()})),
        )
            .into_response();
    }
    match state
        .service
        .local
        .remote_index
        .as_ref()
        .ok_or_else(|| anyhow!("remote index store is disabled"))
        .and_then(|store| store.delete(deletion))
    {
        Ok(()) => (StatusCode::OK, Json(json!({"accepted":true}))).into_response(),
        Err(error) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":error.to_string()})),
        )
            .into_response(),
    }
}

fn requires_bounded_intake(path: &str, headers: &HeaderMap) -> bool {
    path == "/compute/ocr"
        || matches!(path, "/" | "/mcp")
            && headers
                .get(header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                .map_or(true, |length| length > 2 * 1024 * 1024)
}

async fn guard_request_intake(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    // Authenticate remote MCP search before buffering its body. Remote-index
    // write routes use their separate token; compute routes validate in-handler;
    // /health intentionally remains public for deployment liveness probes.
    if state.require_peer_auth
        && matches!(request.uri().path(), "/" | "/mcp")
        && validate_peer_auth(request.headers(), state.peer_auth_token.as_deref()).is_err()
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "peer authentication failed"})),
        )
            .into_response();
    }
    let _intake = if requires_bounded_intake(request.uri().path(), request.headers()) {
        match state.compute.try_acquire_intake() {
            Ok(permit) => Some(permit),
            Err(_) => {
                return (
                    StatusCode::TOO_MANY_REQUESTS,
                    Json(json!({"error": "GPU worker request intake is busy"})),
                )
                    .into_response()
            }
        }
    } else {
        None
    };
    // Holding the permit through the handler bounds both parsing and waiting
    // memory; the separate native slot still survives OCR response deadlines.
    next.run(request).await
}

fn validate_private_compute(state: &AppState, headers: &HeaderMap) -> Result<()> {
    if state.require_peer_auth {
        validate_peer_auth(headers, state.peer_auth_token.as_deref())?;
    }
    validate_origin(headers)
}

async fn compute_status(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(error) = validate_private_compute(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": error.to_string()})),
        )
            .into_response();
    }
    (StatusCode::OK, Json(state.compute.status().await)).into_response()
}

fn ocr_json_rejection(worker: &ComputeWorker, error: JsonRejection) -> Response {
    if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
        return (
            error.status(),
            Json(json!({"error": worker.request_limit_message()})),
        )
            .into_response();
    }
    error.into_response()
}

async fn compute_extract(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: std::result::Result<Json<OcrExtractRequest>, JsonRejection>,
) -> Response {
    let Json(request) = match request {
        Ok(request) => request,
        Err(error) => return ocr_json_rejection(&state.compute, error),
    };
    if let Err(error) = validate_private_compute(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": error.to_string()})),
        )
            .into_response();
    }
    match state.compute.extract(request).await {
        Ok(result) => (StatusCode::OK, Json(result)).into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error": error.to_string()})),
        )
            .into_response(),
    }
}

async fn health() -> Response {
    (StatusCode::OK, Json(json!({"ok": true}))).into_response()
}

async fn handle_rpc(
    State(state): State<AppState>,
    headers: HeaderMap,
    payload: std::result::Result<Json<Value>, JsonRejection>,
) -> Response {
    let Json(payload) = match payload {
        Ok(payload) => payload,
        Err(error) if requires_bounded_intake("/mcp", &headers) => {
            return ocr_json_rejection(&state.compute, error);
        }
        Err(error) => return error.into_response(),
    };
    let id = payload.get("id").cloned().unwrap_or(Value::Null);
    let progress_token = payload.pointer("/params/_meta/progressToken").cloned();
    let accepts_events = headers
        .get(header::ACCEPT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("text/event-stream"));
    // Only byte-carrying OCR calls need the raised transport limit. Preserve
    // the former Axum 2 MiB request ceiling for every existing mesh operation.
    let is_ocr = payload.get("method").and_then(Value::as_str) == Some("tools/call")
        && payload.pointer("/params/name").and_then(Value::as_str) == Some("ocr_extract");
    if !is_ocr && serde_json::to_vec(&payload).map_or(true, |bytes| bytes.len() > 2 * 1024 * 1024) {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(json!({"error": "request exceeds mesh request limit"})),
        )
            .into_response();
    }
    if state.require_peer_auth
        && validate_peer_auth(&headers, state.peer_auth_token.as_deref()).is_err()
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "jsonrpc": "2.0",
                "error": {"code": -32003, "message": "peer authentication failed"},
                "id": id,
            })),
        )
            .into_response();
    }
    if let Err(err) = validate_origin(&headers) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "jsonrpc": "2.0",
                "error": {"code": -32001, "message": err.to_string()},
                "id": id,
            })),
        )
            .into_response();
    }
    if let Err(err) = validate_transport_headers(&headers, &payload) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "jsonrpc": "2.0",
                "error": {"code": -32020, "message": err.to_string()},
                "id": id,
            })),
        )
            .into_response();
    }
    if let (true, Some(token), Some(wait)) = (
        accepts_events,
        &progress_token,
        crate::search_stream::stream_wait(&payload),
    ) {
        return stream_search(state, payload, token.clone(), wait);
    }
    let is_notification = payload.get("id").is_none();
    let response = match handle_rpc_inner(state, payload).await {
        Ok(v) => v,
        Err(err) if err.is::<crate::media_limits::LimitExceeded>() => {
            let error = err
                .downcast_ref::<crate::media_limits::LimitExceeded>()
                .unwrap();
            json!({"jsonrpc":"2.0","error":{"code":-32044,"message":error.to_string(),
                "data":{"key":error.limit.key,"limit":error.limit.bytes,"actual":error.actual}},"id":id})
        }
        Err(err) if err.is::<crate::compute_client::InvalidOcrInput>() => {
            json!({"jsonrpc":"2.0","error":{"code":-32042,"message":"OCR input cannot be decoded"},"id":id})
        }
        Err(err) if err.is::<crate::compute_client::OcrRecognitionFailure>() => {
            json!({"jsonrpc":"2.0","error":{"code":-32043,"message":"OCR processing failed"},"id":id})
        }
        Err(err) => {
            json!({"jsonrpc":"2.0","error":{"code":-32000,"message":err.to_string()},"id":id})
        }
    };
    if is_notification {
        StatusCode::ACCEPTED.into_response()
    } else if accepts_events && progress_token.is_some() {
        let data = response
            .pointer("/result/content/0/text")
            .and_then(Value::as_str)
            .and_then(|text| serde_json::from_str::<Value>(text).ok())
            .unwrap_or(Value::Null);
        let hits = data
            .get("results")
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
        let pending = data
            .get("pending_hosts")
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
        let notification = json!({"jsonrpc":"2.0","method":"notifications/progress","params":{"progressToken":progress_token,"progress":hits,"message":format!("{hits} hits, {pending} hosts pending")}});
        let body =
            format!("event: message\ndata: {notification}\n\nevent: message\ndata: {response}\n\n");
        ([(header::CONTENT_TYPE, "text/event-stream")], body).into_response()
    } else {
        (StatusCode::OK, Json(response)).into_response()
    }
}

fn validate_peer_auth(headers: &HeaderMap, expected: Option<&str>) -> anyhow::Result<()> {
    let expected = expected
        .filter(|token| !token.trim().is_empty())
        .ok_or_else(|| anyhow!("peer authentication is not configured"))?;
    let provided = headers
        .get(header::AUTHORIZATION)
        .ok_or_else(|| anyhow!("missing Authorization header"))?
        .to_str()
        .map_err(|_| anyhow!("invalid Authorization header"))?;
    let expected_header = format!("Bearer {expected}");
    if provided != expected_header {
        return Err(anyhow!("invalid peer bearer token"));
    }
    Ok(())
}

/// One request to a service with these searches, without the HTTP around it.
#[cfg(test)]
pub(crate) async fn ask(service: &MeshService, jobs: &SearchJobs, payload: Value) -> Value {
    let state = AppState {
        service: Arc::new(service.clone()),
        compute: Arc::new(ComputeWorker::new(
            service.local.host_id.clone(),
            Default::default(),
            Default::default(),
        )),
        jobs: jobs.clone(),
        peer_auth_token: None,
        remote_index_auth_token: None,
        require_peer_auth: false,
    };
    handle_rpc_inner(state, payload).await.unwrap()
}

async fn handle_rpc_inner(state: AppState, payload: Value) -> Result<Value> {
    let id = payload.get("id").cloned().unwrap_or(Value::Null);
    let method = payload
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let params = payload.get("params").cloned().unwrap_or(Value::Null);
    let result = match method {
        "server/discover" => json!({
            "resultType": "complete",
            "supportedVersions": [CURRENT_PROTOCOL_VERSION],
            "capabilities": {"tools": {"listChanged": false}, "extensions": {crate::tasks::EXTENSION: {}}},
            "ttlMs": 30000,
            "cacheScope": "public",
            "_meta": {"io.modelcontextprotocol/serverInfo": {
                "name": "grepmesh", "version": env!("CARGO_PKG_VERSION")
            }}
        }),
        "initialize" => {
            let protocol_version = negotiate_protocol_version(&params);
            json!({
                "protocolVersion": protocol_version,
                "serverInfo": {"name": "grepmesh", "version": env!("CARGO_PKG_VERSION")},
                "capabilities": {"tools": {"listChanged": false}},
                "instructions": "Use GrepMesh when the location is unknown, the search may span multiple mesh hosts, or its configured cross-host scopes are needed. For a known local checkout or explicitly named local path, prefer bounded shell rg/find; it is faster and avoids unnecessary mesh fan-out. Search returns indexed passages first and scans authorized roots with live ripgrep in parallel. Set mode=literal or mode=regex for exact matching. Set rank=false for host/path/line order within the indexed and live groups. For multi-host search, set a small wait_ms and use read_text only for an exact result path and host. If a search returns state=running, it is not finished, even with empty results: call search_status with its job_id until state changes. Any answer with a cursor has more places: go on with search_status until no cursor is returned. Hits marked archive come after live hits. archive_age_ms is the age of that archive snapshot; an absent age means it is unknown. A connected cloud disk is a host too: its paths look like yadisk:/folder, a root of that form is enough to search only there, and its host_status note says what was not searched. Surface partial host_status failures rather than treating partial results as complete.",
            })
        }
        "tools/list" => {
            let mut tools = vec![
                tool_meta("search", "Search file names and indexed content across hosts, ranked by relevance by default; set rank=false to disable ranking. Several words are looked up separately: files with every word come first, files with fewer only when those do not fill the answer. A word that names a project shows that project's files first; settings, logs, program state and old copies come last. Use mode=literal for an exact phrase."),
                tool_meta("find_paths", "Find files and folders by name across one or more hosts, for example a project by its name (*name*). Folders end with a slash and stand before what lies inside them. An archive of old copies is searched only when hosts names it."),
                tool_meta("find_duplicates", "Hash a bounded sample from configured roots or validated subpaths and report duplicate paths and reclaimable bytes without deleting files."),
                tool_meta("read_text", "Read a text file from a specific host."),
                tool_meta("list_locations", "List configured browse locations across hosts."),
                tool_meta("list_directory", "List immediate safe directory entries for one host."),
                tool_meta("disk_usage", "Find what fills a disk or a connected cloud disk: biggest children of a folder, files by name, or rubbish candidates grouped by kind (build output, installed packages, caches, old copies, archives, logs, git worktrees with merge state). Reads a saved scan that also covers folders the search index skips. Deletes nothing."),
                tool_meta("search_status", "Report search/status metadata for one or more hosts."),
                tool_meta("compute_status", "Report OCR performance, fresh host/GPU load and bounded worker admission without inference."),
                tool_meta("ocr_extract", "Extract bounded image/PDF bytes with this host's explicit CPU, CUDA or Apple CoreML worker."),
            ];
            tools.extend([
                tool_meta("federated_sources", "List searchable sources with their capabilities (indexed, live, semantic, external and others), whether each is configured, and what each capability means."),
                tool_meta("federated_search", "Search selected sources in parallel and merge by reciprocal rank. Use federated_sources to discover capabilities. A failed source does not discard other hits."),
            ]);
            if state.service.native_full_access && state.require_peer_auth {
                tools.push(tool_meta("access","Manage GrepMesh client grants by SHA-256 digest. Never supply the raw credential."));
            }
            json!({"resultType":"complete", "tools":tools})
        }

        "tools/call" => match params.get("name").and_then(Value::as_str) {
            Some("access") if state.service.native_full_access && state.require_peer_auth => {
                tool_content(
                    crate::access::manage(params["arguments"].clone())?,
                    &state.service,
                )?
            }
            Some("compute_status") => {
                tool_content(state.compute.status().await, state.service.as_ref())?
            }
            Some("ocr_extract") => {
                let request = serde_json::from_value(
                    params.get("arguments").cloned().unwrap_or(Value::Null),
                )?;
                let result = state.compute.extract(request).await?;
                let content = json!({
                    "resultType": "complete",
                    "content": [{"type": "text", "text": serde_json::to_string(&result)?}],
                    "isError": false,
                });
                state
                    .compute
                    .check_response(serde_json::to_vec(&content)?.len())?;
                content
            }
            Some(name)
                if crate::tasks::is_task_tool(name)
                    && crate::tasks::client_supports_tasks(&params) =>
            {
                start_search_task(&state, params).await?
            }
            _ => call_tool(state.service.as_ref(), &state.jobs, params).await?,
        },
        "tasks/get" | "tasks/update" | "tasks/cancel" => {
            if !crate::tasks::client_supports_tasks(&params) {
                return Ok(
                    json!({"jsonrpc":"2.0","error":crate::tasks::missing_capability_error(),"id":id}),
                );
            }
            handle_task_method(&state, method, &params)?
        }
        _ => {
            return Ok(
                json!({"jsonrpc":"2.0","error":{"code":-32601,"message":"method not found"},"id":id}),
            )
        }
    };
    Ok(json!({"jsonrpc":"2.0","result": result, "id": id}))
}

fn negotiate_protocol_version(params: &Value) -> String {
    match params.get("protocolVersion").and_then(Value::as_str) {
        Some(CURRENT_PROTOCOL_VERSION) => CURRENT_PROTOCOL_VERSION.to_string(),
        Some("2025-11-25") => "2025-11-25".to_string(),
        Some("2025-06-18") => "2025-06-18".to_string(),
        Some("2025-03-26") => "2025-03-26".to_string(),
        Some("2024-11-05") => "2024-11-05".to_string(),
        _ => DEFAULT_PROTOCOL_VERSION.to_string(),
    }
}

fn tool_meta(name: &str, description: &str) -> Value {
    let hosts = json!({
        "anyOf": [
            {"type": "string", "enum": ["local", "*"]},
            {"type": "array", "items": {"type": "string"}}
        ]
    });
    let schema = match name {
        "access" => {
            json!({"type":"object","required":["action"],"additionalProperties":false,"properties":{"action":{"enum":["list","grant","revoke"]},"client":{"type":"string"},"profile":{"enum":["reader","owner"]},"sha256":{"type":"string","pattern":"^[0-9a-f]{64}$"}}})
        }
        "federated_search" => crate::federation::search_schema(),
        "federated_sources" | "compute_status" => json!({"type": "object", "properties": {}}),
        "ocr_extract" => json!({
            "type": "object", "required": ["content_base64", "input_type"], "additionalProperties": false,
            "properties": {
                "content_base64": {"type": "string", "description": "Base64 file bytes; decoded size at most 32 MiB."},
                "input_type": {"type": "string", "enum": ["png", "jpg", "jpeg", "webp", "tif", "tiff", "bmp", "gif", "avif", "pdf"]},
                "filename": {"type": "string", "description": "Optional basename with matching allowed extension; never a path to read."},
                "execution_provider": {"type": "string", "enum": ["cpu", "cuda", "coreml"], "description": "Only this host's available CPU or configured accelerator; never a remote override."},
                "task_class": {"type": "string", "maxLength": 80, "description": "Optional shared TaskDescriptor class; verified against actual input before inference."}
                ,"task_id": {"type": "string", "maxLength": 128, "description": "Stable OCR delivery identity used for worker idempotency."}
            }
        }),
        "search" | "search_text" => json!({
            "type": "object",
            "required": ["query"],
            "properties": {
                "query": {"type": "string"}, "hosts": hosts,
                "budget_ms": {"type": "integer", "minimum": 0, "description": "Optional shorter search deadline, capped by limits.search_budget_ms (default 1500)."},
                "rank": {"type": "boolean", "default": true, "description": "Rank matches within the indexed and live groups. False uses host/path/line order within each group."},
                "verbose": {"type": "boolean", "description": "Return legacy per-line search hits instead of compact ranges."},
                "roots": {"type": "array", "items": {"type": "string"}, "description": "Folders or configured root names to search in; yadisk:/folder is a folder of a connected cloud disk."},
                "mode": {"type": "string", "default": "ranked", "enum": ["ranked", "literal", "regex", "case_insensitive_literal"]},
                "path_globs": {"type": "array", "items": {"type": "string"}},
                "context_lines": {"type": "integer", "minimum": 0},
                "max_matches": {"type": "integer", "minimum": 1, "maximum": 1000, "description": "Ask for up to 1000 when every place matters. Without it a typed key or password gets 1000, other text 64."},
                "wait_ms": {"type": "integer", "minimum": 0, "default": DEFAULT_SEARCH_WAIT_MS,
                    "description": "How long to wait when nothing is found yet; the first indexed hit returns at once. While state=running, call search_status with the returned job_id."}
            }
        }),
        "find_paths" => json!({
            "type": "object",
            "required": ["pattern"],
            "properties": {
                "pattern": {"type": "string"}, "hosts": hosts,
                "roots": {"type": "array", "items": {"type": "string"}},
                "max_matches": {"type": "integer", "minimum": 1}
            }
        }),
        "find_duplicates" => json!({
            "type": "object",
            "required": ["roots"],
            "properties": {
                "hosts": hosts,
                "roots": {"type": "array", "minItems": 1, "items": {"type": "string"}, "description": "Explicit configured root names only."},
                "paths": {"type": "array", "maxItems": 16, "items": {"type": "string"}, "description": "Optional narrower directory paths; each is canonicalized and must remain inside a selected configured root."},
                "max_files": {"type": "integer", "minimum": 2, "maximum": 250, "default": 100, "description": "Maximum files per host. Files over 64 MiB or beyond a 512 MiB total hash budget are skipped; physical reclaimable bytes are null where allocated-block metadata is unavailable."}
            }
        }),
        "read_text" => json!({
            "type": "object",
            "required": ["host", "path"],
            "properties": {
                "host": {"type": "string"}, "path": {"type": "string"},
                "source_host": {"type": "string", "description": "Original source host returned by a federated cloud search."},
                "start_line": {"type": "integer", "minimum": 1},
                "end_line": {"type": "integer", "minimum": 1}
            }
        }),
        "list_locations" => json!({
            "type": "object",
            "properties": {"hosts": hosts}
        }),
        "list_directory" => json!({
            "type": "object",
            "required": ["host", "path"],
            "properties": {
                "host": {"type": "string"}, "path": {"type": "string"}
            }
        }),
        "disk_usage" => crate::disk_usage::tool::schema(),
        "search_status" => json!({
            "type": "object",
            "properties": {
                "hosts": hosts, "job_id": {"type": "string"},
                "cursor": {"type": "string"}, "page_size": {"type": "integer", "minimum": 1},
                "cancel": {"type": "boolean", "description": "Stop this search on every machine and keep what it has found."}
            }
        }),
        _ => json!({"type": "object", "properties": {"hosts": hosts}}),
    };
    let mut metadata = json!({
        "name": name,
        "description": description,
        "inputSchema": schema
    });
    if matches!(
        name,
        "federated_search"
            | "federated_sources"
            | "search"
            | "search_text"
            | "read_text"
            | "find_paths"
            | "list_locations"
            | "list_directory"
            | "search_status"
    ) {
        metadata["annotations"] = json!({"readOnlyHint": true, "destructiveHint": false});
    }
    metadata
}

pub(crate) async fn call_tool(
    service: &MeshService,
    jobs: &SearchJobs,
    params: Value,
) -> Result<Value> {
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("missing tool name"))?;
    let mut arguments = params.get("arguments").cloned().unwrap_or(Value::Null);
    // Transport metadata is never a GrepMesh grant.
    if let Some(object) = arguments.as_object_mut() {
        object.remove("filesystem_acl");
    }
    match name {
        "federated_sources" => return tool_content(crate::federation::list(service), service),
        "federated_search" => {
            let result = crate::federation::call(service, arguments).await?;
            return tool_content(result, service);
        }
        _ => {}
    }
    let tool_result = match name {
        "search" | "search_text" => {
            let mut arguments = arguments;
            let explicit_wait_ms = arguments.get("wait_ms").and_then(Value::as_u64);
            let wait_ms = explicit_wait_ms.unwrap_or(DEFAULT_SEARCH_WAIT_MS);
            if let Some(object) = arguments.as_object_mut() {
                object.remove("wait_ms");
            }
            let args = serde_json::from_value(arguments)?;
            if wait_ms == 0 {
                service.call_search(args).await?
            } else {
                let verbose = args.verbose;
                let job_id = jobs.start(service.clone(), args)?;
                jobs.wait(&job_id, Duration::from_millis(wait_ms)).await;
                let mut data = jobs.status(&job_id, None, None)?;
                let running = jobs.is_running(&job_id);
                if !running && data.get("cursor").is_none() {
                    // Explicit wait callers historically receive a normal
                    // final search response, not a job envelope. With more
                    // pages to come they need the job to go on.
                    for field in [
                        "state",
                        "job_id",
                        "cursor",
                        "pending_hosts",
                        "next_poll_after_ms",
                        "message",
                    ] {
                        data.as_object_mut()
                            .expect("job status object")
                            .remove(field);
                    }
                }
                if !verbose {
                    data = compact_job_search_data(data)?;
                }
                return Ok(tool_content(data, service)?);
            }
        }
        "find_paths" => {
            let acl = arguments
                .get("filesystem_acl")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?;
            service
                .call_find_paths_scoped(serde_json::from_value(arguments)?, acl)
                .await?
        }
        "find_duplicates" => {
            service
                .call_find_duplicates(serde_json::from_value(arguments)?)
                .await?
        }
        "read_text" => {
            service
                .call_read_text(serde_json::from_value(arguments)?)
                .await?
        }
        "list_locations" => {
            service
                .call_list_locations(serde_json::from_value(arguments)?)
                .await?
        }
        "list_directory" => {
            service
                .call_list_directory(serde_json::from_value(arguments)?)
                .await?
        }
        "disk_usage" => {
            let args = serde_json::from_value(arguments.clone())?;
            let result = service.call_disk_usage(args, arguments).await?;
            return tool_content_with(result.data, service, bound_disk_usage_data);
        }
        "search_status" => {
            if let Some(job_id) = arguments.get("job_id").and_then(Value::as_str) {
                let cursor = arguments.get("cursor").and_then(Value::as_str);
                let page_size = arguments
                    .get("page_size")
                    .and_then(Value::as_u64)
                    .map(|value| value as usize);
                if arguments.get("cancel").and_then(Value::as_bool) == Some(true) {
                    jobs.cancel(job_id)?;
                }
                let data = jobs.status(job_id, cursor, page_size)?;
                let data = if data.get("state").and_then(Value::as_str) == Some("expired")
                    || jobs.is_verbose(job_id)?
                {
                    data
                } else {
                    compact_job_search_data(data)?
                };
                return Ok(tool_content(data, service)?);
            }
            service
                .call_status(serde_json::from_value(arguments)?)
                .await?
        }
        other => return Err(anyhow::anyhow!("unknown tool {}", other)),
    };
    Ok(tool_content(tool_result.data, service)?)
}

fn compact_job_search_data(data: Value) -> Result<Value> {
    let envelope = data.clone();
    let mut compact = compact_search_response_data(data)?;
    for field in [
        "state",
        "job_id",
        "artifact_id",
        "cursor",
        "pending_hosts",
        "index_complete",
        "index_results_pending",
        "next_poll_after_ms",
        "message",
        "lost",
        "error",
    ] {
        if let Some(value) = envelope.get(field) {
            compact[field] = value.clone();
        }
    }
    Ok(compact)
}

fn tool_content(data: Value, service: &MeshService) -> Result<Value> {
    tool_content_with(data, service, bound_tool_data)
}

fn tool_content_with(
    data: Value,
    service: &MeshService,
    bound: fn(Value, usize) -> Result<Value>,
) -> Result<Value> {
    // Indexed homes contain credential files; never return secrets in clear.
    let policy = service.redaction_policy_snapshot();
    let data = crate::redact::redact_mcp_value(data, &policy);
    let bounded = bound(data, service.local.limits.max_response_bytes)?;
    Ok(json!({
        "resultType": "complete",
        "content": [{"type": "text", "text": serde_json::to_string(&bounded)?}],
        "isError": false
    }))
}

/// Answer one search call as an event stream: news while it runs, then the full response.
fn stream_search(state: AppState, payload: Value, token: Value, wait: Duration) -> Response {
    enum Step {
        Start(Value),
        Run(String, crate::search_stream::Told),
        End,
    }
    type News = std::result::Result<Event, std::convert::Infallible>;
    let id = payload.get("id").cloned().unwrap_or(Value::Null);
    let deadline = tokio::time::Instant::now() + wait;
    let receiver = state.jobs.subscribe();
    let start = Step::Start(payload["params"]["arguments"].clone());
    let stream = futures::stream::unfold((start, receiver), move |(step, mut receiver)| {
        let (state, token, id) = (state.clone(), token.clone(), id.clone());
        async move {
            let answer = |result: Result<Value>| {
                let body = match result {
                    Ok(result) => json!({"jsonrpc":"2.0","result":result,"id":id}),
                    Err(error) => {
                        json!({"jsonrpc":"2.0","error":{"code":-32000,"message":error.to_string()},"id":id})
                    }
                };
                News::Ok(Event::default().event("message").data(body.to_string()))
            };
            let (job_id, mut told) = match step {
                Step::End => return None,
                Step::Run(job_id, told) => (job_id, told),
                Step::Start(arguments) => match start_search(&state, arguments) {
                    Ok(job_id) => (job_id, Default::default()),
                    Err(error) => return Some((answer(Err(error)), (Step::End, receiver))),
                },
            };
            loop {
                let _ = receiver.borrow_and_update();
                let snapshot = match state.jobs.snapshot(&job_id) {
                    Ok(snapshot) => snapshot,
                    Err(error) => return Some((answer(Err(error)), (Step::End, receiver))),
                };
                let over = tokio::time::Instant::now() >= deadline;
                if over || snapshot["state"] != "running" {
                    let result = finished_task_content(&state, &job_id, snapshot);
                    return Some((answer(result), (Step::End, receiver)));
                }
                let policy = state.service.redaction_policy_snapshot();
                let shown = crate::redact::redact_mcp_value(snapshot, &policy);
                let (news, now_told) = crate::search_stream::news(&token, &shown, told);
                told = now_told;
                if let Some(news) = news {
                    // Hits come in bursts; one notification for a burst is enough.
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    let event = Event::default().event("message").data(news.to_string());
                    return Some((News::Ok(event), (Step::Run(job_id, told), receiver)));
                }
                let _ = tokio::time::timeout_at(deadline, receiver.changed()).await;
            }
        }
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

fn start_search(state: &AppState, mut arguments: Value) -> Result<String> {
    if let Some(object) = arguments.as_object_mut() {
        object.remove("filesystem_acl");
        object.remove("wait_ms");
    }
    let args: SearchArgs = serde_json::from_value(arguments)?;
    state.jobs.start(state.service.as_ref().clone(), args)
}

/// Start the search job and, if it is still running, hand back a task handle.
/// A search that already finished answers inline: the server decides per request.
async fn start_search_task(state: &AppState, params: Value) -> Result<Value> {
    let job_id = start_search(state, params["arguments"].clone())?;
    state.jobs.wait(&job_id, Duration::from_millis(1)).await;
    let snapshot = state.jobs.snapshot(&job_id)?;
    if !state.jobs.is_running(&job_id) {
        return finished_task_content(state, &job_id, snapshot);
    }
    Ok(crate::tasks::create_task_result(
        &job_id,
        &snapshot,
        unix_now_ms(),
    ))
}

fn finished_task_content(state: &AppState, job_id: &str, snapshot: Value) -> Result<Value> {
    let data = if state.jobs.is_verbose(job_id)? {
        snapshot
    } else {
        compact_job_search_data(snapshot)?
    };
    tool_content(data, state.service.as_ref())
}

fn handle_task_method(state: &AppState, method: &str, params: &Value) -> Result<Value> {
    let task_id = params
        .get("taskId")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("taskId is required"))?;
    match method {
        "tasks/get" => {
            let snapshot = state.jobs.snapshot(task_id)?;
            let finished = !state.jobs.is_running(task_id)
                && snapshot.get("state").and_then(Value::as_str) == Some("complete");
            let content = if finished {
                Some(finished_task_content(state, task_id, snapshot.clone())?)
            } else {
                None
            };
            Ok(crate::tasks::get_task_result(
                task_id,
                &snapshot,
                unix_now_ms(),
                content,
            ))
        }
        "tasks/cancel" => {
            state.jobs.cancel(task_id)?;
            Ok(json!({"resultType": "complete"}))
        }
        // Searches never request client input, so there is nothing to answer.
        _ => Ok(json!({"resultType": "complete"})),
    }
}

fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn validate_transport_headers(headers: &HeaderMap, payload: &Value) -> anyhow::Result<()> {
    let Some(version) = headers.get("mcp-protocol-version") else {
        return Ok(());
    };
    let version = version
        .to_str()
        .map_err(|_| anyhow::anyhow!("invalid MCP-Protocol-Version header"))?;
    match version {
        "2024-11-05" | "2025-03-26" | "2025-06-18" | "2025-11-25" | "2026-07-28" => {}
        _ => {
            return Err(anyhow::anyhow!(
                "unsupported MCP protocol version {version}"
            ))
        }
    }
    if let Some(accept) = headers.get("accept") {
        let accept = accept
            .to_str()
            .map_err(|_| anyhow::anyhow!("invalid Accept header"))?;
        if !accept.contains("application/json") && !accept.contains("text/event-stream") {
            return Err(anyhow::anyhow!(
                "Accept must include application/json or text/event-stream"
            ));
        }
    }
    if version == "2026-07-28" {
        let method = payload
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let mirrored_method = headers
            .get("mcp-method")
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| anyhow::anyhow!("Mcp-Method header is required"))?;
        if mirrored_method != method {
            return Err(anyhow::anyhow!(
                "Mcp-Method header does not match request method"
            ));
        }
        if matches!(method, "tasks/get" | "tasks/update" | "tasks/cancel") {
            let task_id = payload
                .pointer("/params/taskId")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let mirrored = headers
                .get("mcp-name")
                .and_then(|value| value.to_str().ok());
            if mirrored != Some(task_id) {
                return Err(anyhow::anyhow!("Mcp-Name header must equal params.taskId"));
            }
        }
        if method == "tools/call" {
            let name = payload
                .get("params")
                .and_then(|params| params.get("name"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let mirrored_name = headers
                .get("mcp-name")
                .and_then(|value| value.to_str().ok())
                .ok_or_else(|| anyhow::anyhow!("Mcp-Name header is required for tools/call"))?;
            if mirrored_name != name {
                return Err(anyhow::anyhow!("Mcp-Name header does not match tool name"));
            }
        }
    }
    Ok(())
}

fn validate_origin(headers: &HeaderMap) -> anyhow::Result<()> {
    let Some(origin) = headers.get("origin") else {
        return Ok(());
    };
    let origin = origin
        .to_str()
        .map_err(|_| anyhow::anyhow!("invalid Origin header"))?;
    let uri: Uri = origin
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid Origin header"))?;
    match uri.host() {
        Some("localhost") | Some("127.0.0.1") | Some("[::1]") | Some("::1") => Ok(()),
        _ => Err(anyhow::anyhow!("Origin is not an allowed local origin")),
    }
}

/// Keep the entire host roster and status states. Under pressure, prefer
/// retaining more complete host answers over filling the budget with one.
fn bound_disk_usage_data(mut data: Value, max_bytes: usize) -> Result<Value> {
    if !data["hosts"].is_array() {
        return bound_tool_data(data, max_bytes);
    }
    if max_bytes == 0 || serde_json::to_vec(&data)?.len() <= max_bytes {
        return Ok(data);
    }

    data["partial"] = json!(true);
    data["truncated"] = json!(true);
    let mut hosts = data["hosts"].take();
    let mut statuses = data["host_status"].take();
    let mut details = Vec::new();
    if let (Some(hosts), Some(statuses)) = (hosts.as_array_mut(), statuses.as_array_mut()) {
        for (index, (host, status)) in hosts.iter_mut().zip(statuses).enumerate() {
            let placeholder = json!({"host": host["host"], "truncated": true});
            let host_base = serde_json::to_vec(&placeholder)?.len();
            let original = std::mem::replace(host, placeholder);
            let error = status["error"].take();
            let original_size =
                serde_json::to_vec(&original)?.len() + serde_json::to_vec(&error)?.len();
            let compact_size = host_base + b"null".len();
            if original_size <= compact_size {
                *host = original;
                status["error"] = error;
            } else {
                details.push((original_size - compact_size, index, original, error));
            }
        }
    }

    data["hosts"] = hosts;
    data["host_status"] = statuses;
    let mut used = serde_json::to_vec(&data)?.len();
    anyhow::ensure!(
        used <= max_bytes,
        "disk_usage host roster exceeds max_response_bytes ({max_bytes})"
    );
    details.sort_unstable_by_key(|(extra, index, _, _)| (*extra, *index));
    for (extra, index, answer, error) in details {
        if extra > max_bytes - used {
            break;
        }
        used += extra;
        data["hosts"][index] = answer;
        data["host_status"][index]["error"] = error;
    }
    Ok(data)
}

fn bound_tool_data(mut data: Value, max_bytes: usize) -> anyhow::Result<Value> {
    if max_bytes == 0 || serde_json::to_vec(&data)?.len() <= max_bytes {
        return Ok(data);
    }
    if let Some(object) = data.as_object_mut() {
        object.insert("truncated".into(), Value::Bool(true));
    }
    loop {
        if serde_json::to_vec(&data)?.len() <= max_bytes {
            return Ok(data);
        }
        let mut removed = false;
        if let Some(object) = data.as_object_mut() {
            for key in ["matches", "results", "paths", "hits"] {
                if let Some(items) = object.get_mut(key).and_then(Value::as_array_mut) {
                    removed |= items.pop().is_some();
                }
            }
            if !removed {
                if let Some(chunks) = object.get_mut("chunks").and_then(Value::as_array_mut) {
                    if let Some(last) = chunks.last_mut() {
                        if let Some(lines) = last.get_mut("lines").and_then(Value::as_array_mut) {
                            removed |= lines.pop().is_some();
                        }
                        if !removed {
                            removed |= chunks.pop().is_some();
                        }
                    }
                }
            }
        }
        if !removed {
            return Err(anyhow::anyhow!(
                "tool response exceeds max_response_bytes ({max_bytes})"
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn disk_usage_budget_preserves_statuses_and_some_payload() {
        use super::{bound_disk_usage_data, json};

        let large = "x".repeat(70 * 1024);
        let full = json!({
            "partial": true,
            "hosts": [
                {"host": "a", "folder": large},
                {"host": "b", "folder": large},
                {"host": "c", "error": "snapshot missing"}
            ],
            "host_status": [
                {"host_id": "a", "ok": true, "state": "ok", "error": null},
                {"host_id": "b", "ok": true, "state": "ok", "error": null},
                {"host_id": "c", "ok": false, "state": "failed", "error": "snapshot missing"}
            ]
        });
        let (unlimited, limit) = (0, 128 * 1024);
        assert_eq!(
            bound_disk_usage_data(full.clone(), unlimited).unwrap(),
            full
        );
        assert!(bound_disk_usage_data(full.clone(), 32).is_err());
        let bounded = bound_disk_usage_data(full.clone(), limit).unwrap();
        assert!(serde_json::to_vec(&bounded).unwrap().len() <= limit);
        assert_eq!(bounded["partial"], true);
        assert_eq!(bounded["truncated"], true);
        assert_eq!(bounded["hosts"][0], full["hosts"][0]);
        assert_eq!(bounded["hosts"][1], json!({"host": "b", "truncated": true}));
        assert_eq!(bounded["hosts"][2], full["hosts"][2]);
        assert_eq!(bounded["host_status"], full["host_status"]);
    }

    #[test]
    fn disk_usage_budget_flags_truncation_even_when_every_host_replied() {
        use super::{bound_disk_usage_data, json};

        let full = json!({
            "partial": false,
            "hosts": [{"host": "a", "folder": "x".repeat(1024)}],
            "host_status": [{"host_id": "a", "ok": true, "state": "ok", "error": null}]
        });
        let exact = serde_json::to_vec(&full).unwrap().len();
        assert_eq!(bound_disk_usage_data(full.clone(), exact).unwrap(), full);
        let bounded = bound_disk_usage_data(full.clone(), 200).unwrap();
        assert_eq!(bounded["partial"], true);
        assert_eq!(bounded["truncated"], true);
        assert_eq!(bounded["hosts"][0], json!({"host": "a", "truncated": true}));
        assert_eq!(bounded["host_status"], full["host_status"]);

        let named = json!({"host": "a", "folder": "x".repeat(1024)});
        assert!(bound_disk_usage_data(named.clone(), 200).is_err());
        assert_eq!(bound_disk_usage_data(named.clone(), 2048).unwrap(), named);
    }

    #[test]
    fn retrieval_tools_declare_read_only_annotations() {
        for name in [
            "search",
            "search_text",
            "read_text",
            "find_paths",
            "list_locations",
            "list_directory",
            "search_status",
        ] {
            let meta = super::tool_meta(name, "test");
            assert_eq!(meta["annotations"]["readOnlyHint"], true, "{name}");
            assert_eq!(meta["annotations"]["destructiveHint"], false, "{name}");
        }
        assert!(super::tool_meta("ocr_extract", "test")["annotations"].is_null());
    }
    use super::*;
    use serde_json::json;
    use std::collections::BTreeMap;

    #[test]
    fn body_intake_covers_unknown_and_large_rpc_without_blocking_small_search() {
        let mut headers = HeaderMap::new();
        assert!(requires_bounded_intake("/mcp", &headers));
        headers.insert(header::CONTENT_LENGTH, "1024".parse().unwrap());
        assert!(!requires_bounded_intake("/mcp", &headers));
        assert!(requires_bounded_intake("/compute/ocr", &headers));
        assert!(!requires_bounded_intake("/compute/status", &headers));
        headers.insert(header::CONTENT_LENGTH, "2097153".parse().unwrap());
        assert!(requires_bounded_intake("/", &headers));
        assert!(requires_bounded_intake("/mcp", &headers));
    }

    #[tokio::test]
    async fn mcp_search_authorization_denies_missing_bearer_and_allows_authorized_search() {
        let root = tempfile::tempdir().unwrap();
        let marker = "acl-authorized-fixture-marker";
        fs::write(root.path().join("authorized.md"), marker).unwrap();
        let local = LocalBackend::from_config_with_ingestion(
            "local",
            root.path(),
            Default::default(),
            BTreeMap::from([("local".to_string(), vec![root.path().to_path_buf()])]),
            Vec::new(),
            None,
            Default::default(),
            Default::default(),
        );
        let state = AppState {
            service: Arc::new(MeshService::new(local, Topology::new("local", vec![]))),
            compute: Arc::new(ComputeWorker::new(
                "local".into(),
                Default::default(),
                Default::default(),
            )),
            jobs: SearchJobs::default(),
            peer_auth_token: Some("fixture-peer-token".into()),
            remote_index_auth_token: None,
            require_peer_auth: true,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = build_app(state);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = stop_rx.await;
                })
                .await
                .unwrap();
        });
        let payload = json!({
            "jsonrpc":"2.0", "id":1, "method":"tools/call",
            "params":{"name":"search","arguments":{
                "query":marker,"hosts":["local"],"roots":["local"],
                "max_matches":2,"wait_ms":5000
            }}
        });
        let client = reqwest::Client::new();
        let discover: Value = client
            .post(format!("http://{address}/mcp"))
            .bearer_auth("fixture-peer-token")
            .header("MCP-Protocol-Version", "2026-07-28")
            .header("Mcp-Method", "server/discover")
            .header("Accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0", "id":2, "method":"server/discover", "params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28"}}}))
            .send().await.unwrap().json().await.unwrap();
        assert_eq!(discover["result"]["resultType"], "complete");
        let listed: Value = client
            .post(format!("http://{address}/mcp"))
            .bearer_auth("fixture-peer-token")
            .header("Accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0","id":3,"method":"tools/list","params":{}}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(listed["result"]["resultType"], "complete");
        assert!(discover["result"]["supportedVersions"]
            .as_array()
            .unwrap()
            .contains(&json!("2026-07-28")));
        let denied = client
            .post(format!("http://{address}/mcp"))
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
        let denied_body = denied.text().await.unwrap();
        assert!(!denied_body.contains(marker));

        let allowed = client
            .post(format!("http://{address}/mcp"))
            .bearer_auth("fixture-peer-token")
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(allowed.status(), StatusCode::OK);
        let allowed_body = allowed.text().await.unwrap();
        let reply: Value = serde_json::from_str(&allowed_body).unwrap();
        assert_eq!(reply["result"]["resultType"], "complete");
        assert!(
            allowed_body.contains(marker),
            "authorized MCP search did not return its fixture hit"
        );
        let _ = stop_tx.send(());
        server.await.unwrap();
    }

    #[test]
    fn protocol_negotiation_prefers_client_supported_version() {
        assert_eq!(
            negotiate_protocol_version(&json!({"protocolVersion": "2025-06-18"})),
            "2025-06-18"
        );
        assert_eq!(
            negotiate_protocol_version(&json!({"protocolVersion": "2025-03-26"})),
            "2025-03-26"
        );
    }

    #[test]
    fn protocol_negotiation_keeps_current_version_when_explicit() {
        assert_eq!(
            negotiate_protocol_version(&json!({"protocolVersion": "2026-07-28"})),
            "2026-07-28"
        );
        assert_eq!(
            negotiate_protocol_version(&json!({})),
            DEFAULT_PROTOCOL_VERSION
        );
    }

    #[test]
    fn compact_job_response_keeps_only_the_opaque_artifact_reference() {
        let compact = compact_job_search_data(json!({
            "state": "running", "job_id": "job-deadbeef-1", "artifact_id": "job-deadbeef-1",
            "request_id": "job-deadbeef-1", "origin_host": "A", "hop_count": 0, "host_id": "A",
            "partial": true, "truncated": false, "results": [{
                "host_id": "A", "path": "/private/result.txt", "line_number": 1,
                "column": 1, "text": "needle", "context": []
            }], "host_status": [], "pending_hosts": ["B"], "next_poll_after_ms": 30_000
        }))
        .unwrap();
        assert_eq!(compact["artifact_id"], "job-deadbeef-1");
        assert!(compact.get("artifact_path").is_none());
        assert_eq!(compact["results"][0]["data"], "needle");
    }

    #[test]
    fn places_name_their_machine_while_other_machines_still_search() {
        let host_shown = |finished: &[&str], pending: &[&str]| {
            let finished: Vec<_> = finished
                .iter()
                .map(|host| json!({"host_id": host, "ok": true, "partial": false, "timed_out": false}))
                .collect();
            let compact = compact_job_search_data(json!({
                "state": "running", "job_id": "j", "request_id": "j", "origin_host": "A",
                "hop_count": 0, "host_id": "A", "partial": true, "truncated": false,
                "results": [{"host_id": "B", "path": "/etc/b.env", "line_number": 1,
                    "column": 1, "text": "needle", "context": []}],
                "host_status": finished, "pending_hosts": pending
            }))
            .unwrap();
            compact["results"][0]["host"].as_str().map(str::to_owned)
        };
        let named = Some("B".to_owned());
        assert_eq!(host_shown(&[], &["A", "B"]), named);
        assert_eq!(host_shown(&["B"], &["A"]), named);
        assert_eq!(host_shown(&["A", "B"], &[]), named);
        assert_eq!(host_shown(&[], &["B"]), None);
        assert_eq!(host_shown(&["B"], &["B"]), None);
        assert_eq!(host_shown(&["B"], &[]), None);
    }

    #[tokio::test]
    async fn initialize_routes_known_local_searches_to_rg() {
        let temp = tempfile::tempdir().unwrap();
        let local = LocalBackend::new("local", temp.path(), Default::default());
        let service = Arc::new(MeshService::new(local, Topology::new("local", vec![])));
        let state = AppState {
            service,
            compute: Arc::new(ComputeWorker::new(
                "local".into(),
                Default::default(),
                Default::default(),
            )),
            jobs: SearchJobs::default(),
            peer_auth_token: None,
            remote_index_auth_token: None,
            require_peer_auth: false,
        };
        let response = handle_rpc_inner(
            state,
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
        )
        .await
        .unwrap();
        let instructions = response["result"]["instructions"].as_str().unwrap();
        assert!(instructions.contains("location is unknown"));
        assert!(instructions.contains("known local checkout"));
        assert!(instructions.contains("rg/find"));
        assert!(instructions.contains("search"));
        assert!(instructions.contains("read_text"));
        assert!(instructions.contains("host_status"));
    }

    #[tokio::test]
    async fn compute_tools_use_disabled_cpu_worker_state() {
        let temp = tempfile::tempdir().unwrap();
        let local = LocalBackend::new("cpu-host", temp.path(), Default::default());
        let state = AppState {
            service: Arc::new(MeshService::new(local, Topology::new("cpu-host", vec![]))),
            compute: Arc::new(ComputeWorker::new(
                "cpu-host".into(),
                Default::default(),
                Default::default(),
            )),
            jobs: SearchJobs::default(),
            peer_auth_token: None,
            remote_index_auth_token: None,
            require_peer_auth: false,
        };
        let response = handle_rpc_inner(state.clone(), json!({"id": 1, "method": "tools/call", "params": {"name": "compute_status", "arguments": {}}})).await.unwrap();
        let status: Value =
            serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())
                .unwrap();
        assert_eq!(status["host_id"], "cpu-host");
        assert_eq!(status["admission"], "ineligible");
        let extraction = handle_rpc_inner(state, json!({"id": 2, "method": "tools/call", "params": {"name": "ocr_extract", "arguments": {"content_base64": "YWJj", "input_type": "png"}}})).await;
        assert!(extraction.is_err());
    }

    fn task_test_state(dir: &std::path::Path) -> AppState {
        let local = LocalBackend::new("task-host", dir, Default::default());
        AppState {
            service: Arc::new(MeshService::new(local, Topology::new("task-host", vec![]))),
            compute: Arc::new(ComputeWorker::new(
                "task-host".into(),
                Default::default(),
                Default::default(),
            )),
            jobs: SearchJobs::default(),
            peer_auth_token: None,
            remote_index_auth_token: None,
            require_peer_auth: false,
        }
    }

    fn task_caps() -> Value {
        json!({"io.modelcontextprotocol/clientCapabilities": {"extensions": {"io.modelcontextprotocol/tasks": {}}}})
    }

    #[tokio::test]
    async fn search_task_lifecycle_reaches_completed_with_inline_result() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(temp.path().join("a.txt"), "needle in a haystack\n").unwrap();
        let state = task_test_state(temp.path());
        let call = json!({"id": 1, "method": "tools/call", "params": {
            "name": "search", "arguments": {"query": "needle", "mode": "literal", "hosts": "*"},
            "_meta": task_caps()}});
        let first = handle_rpc_inner(state.clone(), call).await.unwrap();
        let result = &first["result"];
        // Either still working (a task) or already finished (inline): both are valid.
        let Some(task_id) = result["taskId"].as_str().map(str::to_owned) else {
            assert!(result["content"][0]["text"].is_string());
            return;
        };
        assert_eq!(result["resultType"], "task");
        let mut done = Value::Null;
        for _ in 0..100 {
            let get = handle_rpc_inner(state.clone(), json!({"id": 2, "method": "tasks/get", "params": {"taskId": task_id, "_meta": task_caps()}})).await.unwrap();
            if get["result"]["status"] != "working" {
                done = get["result"].clone();
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(done["status"], "completed");
        assert_eq!(done["resultType"], "complete");
        assert!(done["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("needle"));
    }

    #[tokio::test]
    async fn task_methods_require_the_client_extension() {
        let temp = tempfile::tempdir().unwrap();
        let state = task_test_state(temp.path());
        let response = handle_rpc_inner(
            state,
            json!({"id": 3, "method": "tasks/get", "params": {"taskId": "job-x"}}),
        )
        .await
        .unwrap();
        assert_eq!(response["error"]["code"], -32021);
    }

    #[tokio::test]
    async fn clients_without_the_extension_keep_the_legacy_search_envelope() {
        let temp = tempfile::tempdir().unwrap();
        let state = task_test_state(temp.path());
        let call = json!({"id": 4, "method": "tools/call", "params": {
            "name": "search", "arguments": {"query": "zzz", "mode": "literal", "wait_ms": 1000}}});
        let response = handle_rpc_inner(state, call).await.unwrap();
        assert!(response["result"].get("taskId").is_none());
        assert!(response["result"]["content"][0]["text"].is_string());
    }

    #[tokio::test]
    async fn explicit_file_root_search_is_complete_and_does_not_read_siblings() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let selected = root.join("one.txt");
        let other = root.join("other.txt");
        fs::write(&selected, "file-root-marker in selected\n").unwrap();
        fs::write(&other, "file-root-marker in sibling\n").unwrap();
        let state = task_test_state(&root);
        for (id, globs, expected) in [
            (10, vec![], 1),
            (11, vec!["one.txt"], 1),
            (12, vec!["other.txt"], 0),
            (13, vec!["!one.txt"], 0),
        ] {
            let response = handle_rpc_inner(
                state.clone(),
                json!({"id": id, "method": "tools/call", "params": {
                    "name": "search", "arguments": {
                        "query": "file-root-marker", "mode": "literal",
                        "roots": [selected.to_str().unwrap()], "hosts": "local",
                        "path_globs": globs, "wait_ms": 5000
                    }
                }}),
            )
            .await
            .unwrap();
            let data: Value =
                serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())
                    .unwrap();
            // Completed legacy search replies omit the job envelope.
            assert_eq!(data["partial"], false, "{data}");
            let hits = data["results"].as_array().unwrap();
            assert_eq!(hits.len(), expected, "{data}");
            assert!(hits
                .iter()
                .all(|hit| hit["path"] == selected.to_str().unwrap()));
        }
    }

    #[test]
    fn task_methods_mirror_task_id_in_mcp_name() {
        let mut headers = HeaderMap::new();
        headers.insert("mcp-protocol-version", "2026-07-28".parse().unwrap());
        headers.insert("mcp-method", "tasks/get".parse().unwrap());
        let payload = json!({"method": "tasks/get", "params": {"taskId": "job-1"}});
        assert!(validate_transport_headers(&headers, &payload).is_err());
        headers.insert("mcp-name", "job-1".parse().unwrap());
        assert!(validate_transport_headers(&headers, &payload).is_ok());
    }

    #[test]
    fn peer_auth_requires_exact_bearer_token() {
        let mut headers = HeaderMap::new();
        assert!(validate_peer_auth(&headers, Some("secret")).is_err());
        headers.insert(header::AUTHORIZATION, "Bearer wrong".parse().unwrap());
        assert!(validate_peer_auth(&headers, Some("secret")).is_err());
        headers.insert(header::AUTHORIZATION, "Bearer secret".parse().unwrap());
        assert!(validate_peer_auth(&headers, Some("secret")).is_ok());
    }

    #[test]
    fn remote_index_requires_its_dedicated_bearer_token() {
        let mut headers = HeaderMap::new();
        assert!(validate_remote_index_auth(&headers, None).is_err());
        assert!(validate_remote_index_auth(&headers, Some("remote-secret")).is_err());
        headers.insert(header::AUTHORIZATION, "Bearer wrong".parse().unwrap());
        assert!(validate_remote_index_auth(&headers, Some("remote-secret")).is_err());
        headers.insert(
            header::AUTHORIZATION,
            "Bearer remote-secret".parse().unwrap(),
        );
        assert!(validate_remote_index_auth(&headers, Some("remote-secret")).is_ok());
    }
}

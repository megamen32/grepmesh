use crate::{
    backend::{HostSearchState, PerHostStatus, SearchHit},
    child_task_auth::{TaskGrant, TaskReceipt},
    config::LimitsConfig,
    mcp::{HostsInput, MeshService, SearchArgs},
};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const MAX_JOBS: usize = 256;
const MAX_CURSORS_PER_JOB: usize = 256;
const DEFAULT_PAGE_SIZE: usize = 32;
const MAX_PAGE_SIZE: usize = 64;
const NEXT_POLL_AFTER_MS: u64 = 100;
const MAX_TELEMETRY_RECORDS: usize = 500;
const MAX_TELEMETRY_BYTES: usize = 2 * 1024 * 1024;
const TELEMETRY_MAX_AGE_MS: u64 = 30 * 24 * 60 * 60 * 1000;

#[derive(Clone, Serialize, Deserialize)]
struct HostTiming {
    host_id: String,
    duration_ms: u64,
    status: String,
    result_count: usize,
}

#[derive(Clone, Serialize, Deserialize)]
struct SearchTelemetry {
    job_id: String,
    query: String,
    started_ms: u64,
    finished_ms: u64,
    duration_ms: u64,
    status: String,
    result_count: usize,
    host_timings: Vec<HostTiming>,
}

struct PendingTelemetry {
    started: Instant,
    record: SearchTelemetry,
}

#[derive(Default)]
struct TelemetryStore {
    records: Vec<SearchTelemetry>,
    pending: BTreeMap<String, PendingTelemetry>,
}

#[derive(Clone)]
pub struct SearchJobs {
    inner: Arc<Mutex<BTreeMap<String, SearchJob>>>,
    persistence: Option<Arc<JobPersistence>>,
    telemetry: Arc<Mutex<TelemetryStore>>,
    changes: Arc<tokio::sync::watch::Sender<u64>>,
}

struct JobPersistence {
    dir: PathBuf,
    ttl_ms: u64,
    max_bytes: u64,
    store_max_bytes: u64,
}

pub(crate) struct TaskDetails {
    pub created_ms: u64,
    pub updated_ms: u64,
    pub ttl_ms: u64,
    pub cancelled: bool,
}

struct SearchJob {
    created_ms: u64,
    updated_ms: u64,
    task_receipt: Option<TaskReceipt>,
    cancelled: bool,
    workers: Vec<tokio::task::AbortHandle>,
    host_id: String,
    verbose: bool,
    limit: usize,
    pending_hosts: BTreeSet<String>,
    pending_index_hosts: BTreeSet<String>,
    index_window_closed: bool,
    host_status: BTreeMap<String, PerHostStatus>,
    results: Vec<SearchHit>,
    seen_results: BTreeSet<(String, String, usize)>,
    truncated: bool,
    cursors: BTreeMap<String, usize>,
    lost: bool,
    durability_error: Option<String>,
    hub_jobs: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
struct PersistedSearchJob {
    created_ms: u64,
    #[serde(default)]
    updated_ms: u64,
    #[serde(default)]
    task_receipt: Option<TaskReceipt>,
    #[serde(default)]
    cancelled: bool,
    host_id: String,
    verbose: bool,
    limit: usize,
    pending_hosts: BTreeSet<String>,
    #[serde(default)]
    pending_index_hosts: BTreeSet<String>,
    #[serde(default)]
    index_window_closed: bool,
    host_status: BTreeMap<String, PerHostStatus>,
    results: Vec<SearchHit>,
    truncated: bool,
    cursors: BTreeMap<String, usize>,
    lost: bool,
    durability_error: Option<String>,
    #[serde(default)]
    hub_jobs: BTreeMap<String, String>,
}

impl Default for SearchJobs {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(BTreeMap::new())),
            persistence: None,
            telemetry: Arc::new(Mutex::new(TelemetryStore::default())),
            changes: Arc::new(tokio::sync::watch::channel(0).0),
        }
    }
}

impl SearchJobs {
    pub fn persistent(root: PathBuf, limits: &LimitsConfig) -> Result<Self> {
        let dir = root.join(".grepmesh-jobs");
        fs::create_dir_all(&dir).map_err(|error| {
            anyhow::anyhow!("create private search job store {}: {error}", dir.display())
        })?;
        set_private_dir_permissions(&dir)?;
        let history_path = dir.join("telemetry.json");
        let read_history = || -> Result<Vec<SearchTelemetry>> {
            if !history_path.exists() {
                return Ok(Vec::new());
            }
            anyhow::ensure!(
                fs::metadata(&history_path)?.len() <= MAX_TELEMETRY_BYTES as u64,
                "search telemetry exceeds maximum size"
            );
            Ok(serde_json::from_slice::<Vec<SearchTelemetry>>(&fs::read(
                &history_path,
            )?)?)
        };
        let records = read_history().unwrap_or_else(|_| {
            eprintln!("Ignoring unavailable or invalid optional search telemetry history");
            Vec::new()
        });
        let mut telemetry = TelemetryStore {
            records,
            pending: BTreeMap::new(),
        };
        trim_telemetry(&mut telemetry.records)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(BTreeMap::new())),
            telemetry: Arc::new(Mutex::new(telemetry)),
            changes: Arc::new(tokio::sync::watch::channel(0).0),
            persistence: Some(Arc::new(JobPersistence {
                dir,
                ttl_ms: limits.search_job_ttl_ms.max(1_000),
                max_bytes: limits.search_job_max_bytes.max(4 * 1024),
                store_max_bytes: limits.search_job_store_max_bytes.max(4 * 1024),
            })),
        })
    }

    pub fn start(&self, service: MeshService, args: SearchArgs) -> Result<String> {
        self.start_internal(service, args, None, None)
    }

    pub(crate) fn start_task(
        &self,
        service: MeshService,
        args: SearchArgs,
        receipt: TaskReceipt,
    ) -> Result<String> {
        self.start_internal(service, args, None, Some(receipt))
    }

    pub(crate) fn start_browser(
        &self,
        service: MeshService,
        args: SearchArgs,
        hub: crate::gptadmin::BrowserTaskClient,
    ) -> Result<String> {
        self.start_internal(service, args, Some(hub), None)
    }

    fn start_internal(
        &self,
        service: MeshService,
        args: SearchArgs,
        hub: Option<crate::gptadmin::BrowserTaskClient>,
        task_receipt: Option<TaskReceipt>,
    ) -> Result<String> {
        let started = Instant::now();
        let started_ms = now_ms();
        let job_id = fresh_handle("job")?;
        let targets = service.resolve_search_hosts(&args)?;
        let limit = args
            .limit
            .unwrap_or(service.local.limits.max_results)
            .min(service.local.limits.max_results);
        {
            let mut jobs = self
                .inner
                .lock()
                .map_err(|_| anyhow::anyhow!("search job lock poisoned"))?;
            self.prune(&mut jobs)?;
            jobs.insert(
                job_id.clone(),
                SearchJob {
                    created_ms: now_ms(),
                    updated_ms: now_ms(),
                    task_receipt,
                    cancelled: false,
                    workers: Vec::new(),
                    host_id: service.local.host_id.clone(),
                    verbose: args.verbose,
                    limit,
                    pending_hosts: targets.iter().cloned().collect(),
                    pending_index_hosts: targets.iter().cloned().collect(),
                    index_window_closed: false,
                    host_status: BTreeMap::new(),
                    results: Vec::new(),
                    seen_results: BTreeSet::new(),
                    truncated: false,
                    cursors: BTreeMap::new(),
                    lost: false,
                    durability_error: None,
                    hub_jobs: if hub.is_some() {
                        targets
                            .iter()
                            .map(|host| (host.clone(), String::new()))
                            .collect()
                    } else {
                        BTreeMap::new()
                    },
                },
            );
            self.persist(&job_id, jobs.get_mut(&job_id).expect("inserted job"))?;
        }

        {
            let mut history = self
                .telemetry
                .lock()
                .map_err(|_| anyhow::anyhow!("telemetry lock poisoned"))?;
            history.pending.retain(|_, pending| {
                pending.started.elapsed().as_millis() < TELEMETRY_MAX_AGE_MS as u128
            });
            while history.pending.len() >= MAX_JOBS {
                let oldest = history
                    .pending
                    .iter()
                    .min_by_key(|(_, p)| p.started)
                    .map(|(id, _)| id.clone())
                    .expect("nonempty pending history");
                history.pending.remove(&oldest);
            }
            history.pending.insert(
                job_id.clone(),
                PendingTelemetry {
                    started,
                    record: SearchTelemetry {
                        job_id: job_id.clone(),
                        query: args.query.chars().take(512).collect(),
                        started_ms,
                        finished_ms: 0,
                        duration_ms: 0,
                        status: "running".into(),
                        result_count: 0,
                        host_timings: Vec::new(),
                    },
                },
            );
        }
        if targets.is_empty() {
            self.complete_telemetry(&job_id, None, true, 0, "complete")?;
        }
        for target in targets {
            // A stalled optional source cannot hold fresh results indefinitely.
            // Late pages remain append-only once a live result has been read.
            let timer_jobs = self.clone();
            let timer_job_id = job_id.clone();
            let timer_host = target.clone();
            let index_wait = Duration::from_millis(service.local.limits.search_budget_ms);
            tokio::spawn(async move {
                tokio::time::sleep(index_wait).await;
                if let Ok(mut entries) = timer_jobs.inner.lock() {
                    if let Some(job) = entries.get_mut(&timer_job_id) {
                        if job.pending_index_hosts.remove(&timer_host) {
                            job.updated_ms = now_ms();
                            let _ = timer_jobs.persist(&timer_job_id, job);
                            timer_jobs
                                .changes
                                .send_modify(|revision| *revision = revision.wrapping_add(1));
                        }
                    }
                }
            });
            let jobs = self.clone();
            let completed_job_id = job_id.clone();
            let service = service.clone();
            let hub = hub.clone();
            let mut host_args = args.clone();
            host_args.hosts = Some(HostsInput::One(target.clone()));
            // Each host call must have its own mesh request id. A shared id is
            // rejected by the existing request-loop guard.
            host_args.request_id = None;
            host_args.origin_host = None;
            host_args.hop_count = None;
            host_args.verbose = true;
            let worker = tokio::spawn(async move {
                let host_started = Instant::now();
                let timeout = Duration::from_millis(service.local.limits.search_job_timeout_ms);
                let operation = async {
                    if let Some(hub) = hub {
                        let route = hub.route(&target)?.clone();
                        let arguments = json!({"query":host_args.query,"rank":host_args.rank,
                            "budget_ms":host_args.budget_ms,
                            "verbose":true,"hosts":route.execution_host,"wait_ms":0,"limit":host_args.limit,
                            "context_lines":host_args.context_lines,"mode":host_args.mode,
                            "path_globs":host_args.path_globs,"roots":host_args.roots});
                        let recorder = jobs.clone();
                        let record_job = completed_job_id.clone();
                        let record_host = target.clone();
                        let on_admitted = Box::new(move |hub_id: &str| -> Result<()> {
                            let mut entries = recorder
                                .inner
                                .lock()
                                .map_err(|_| anyhow::anyhow!("search job lock poisoned"))?;
                            let job = entries
                                .get_mut(&record_job)
                                .ok_or_else(|| anyhow::anyhow!("search job disappeared"))?;
                            job.hub_jobs.insert(record_host.clone(), hub_id.to_owned());
                            recorder.persist(&record_job, job)
                        });
                        let child = hub
                            .call(
                                &target,
                                "search_text",
                                arguments,
                                &format!("{completed_job_id}:{target}:search"),
                                timeout.saturating_sub(Duration::from_secs(2)),
                                Some(on_admitted),
                            )
                            .await?;
                        let data: Value = crate::mcp::decode_tool_result(child)?;
                        let response: crate::backend::SearchResponse<SearchHit> =
                            serde_json::from_value(data.clone())?;
                        anyhow::ensure!(
                            response.host_id == route.executor_host
                                && response.results.iter().all(|hit| hit.host_id == target)
                                && response
                                    .host_status
                                    .iter()
                                    .all(|status| status.host_id == target),
                            "GPTAdmin executor returned results for a different host"
                        );
                        Ok(crate::mcp::ToolResult {
                            request_id: response.request_id,
                            origin_host: response.origin_host,
                            hop_count: response.hop_count,
                            host_id: response.host_id,
                            partial: response.partial,
                            truncated: response.truncated,
                            host_status: response.host_status,
                            data,
                        })
                    } else {
                        let recorder = jobs.clone();
                        let record_job = completed_job_id.clone();
                        let record_host = target.clone();
                        let publish = Arc::new(move |hits: Vec<SearchHit>, index_done: bool| {
                            if let Ok(mut entries) = recorder.inner.lock() {
                                if let Some(job) = entries.get_mut(&record_job) {
                                    if job.cancelled {
                                        return;
                                    }
                                    job.updated_ms = now_ms();
                                    Self::merge_result(job, json!({"results": hits}));
                                    if index_done {
                                        job.pending_index_hosts.remove(&record_host);
                                    }
                                    if let Err(error) = recorder.persist(&record_job, job) {
                                        job.durability_error =
                                            Some(format!("search job durability failure: {error}"));
                                    }
                                    recorder.changes.send_modify(|revision| {
                                        *revision = revision.wrapping_add(1)
                                    });
                                }
                            }
                        });
                        service
                            .call_search_streaming(host_args, timeout, Some(publish))
                            .await
                    }
                };
                let outcome = tokio::time::timeout(timeout, operation)
                    .await
                    .map_err(|_| anyhow::anyhow!("search job deadline exceeded"))
                    .and_then(|result| result);
                let timing = HostTiming {
                    host_id: target.clone(),
                    duration_ms: host_started.elapsed().as_millis() as u64,
                    status: match &outcome {
                        Ok(result)
                            if result
                                .data
                                .get("host_status")
                                .and_then(Value::as_array)
                                .is_some_and(|statuses| {
                                    !statuses.is_empty()
                                        && statuses.iter().all(|s| {
                                            s.get("state").and_then(Value::as_str) == Some("failed")
                                        })
                                }) =>
                        {
                            "failed"
                        }
                        Ok(result)
                            if result.data.get("partial").and_then(Value::as_bool)
                                == Some(true) =>
                        {
                            "partial"
                        }
                        Ok(_) => "ok",
                        Err(_) => "failed",
                    }
                    .into(),
                    result_count: outcome
                        .as_ref()
                        .ok()
                        .and_then(|r| r.data.get("results"))
                        .and_then(Value::as_array)
                        .map_or(0, Vec::len),
                };
                let job_store = jobs.clone();
                if let Ok(mut entries) = job_store.inner.lock() {
                    let Some(job) = entries.get_mut(&completed_job_id) else {
                        return;
                    };
                    if job.cancelled {
                        return;
                    }
                    job.updated_ms = now_ms();
                    job.pending_hosts.remove(&target);
                    job.pending_index_hosts.remove(&target);
                    match outcome {
                        Ok(result) => Self::merge_result(job, result.data),
                        Err(error) => {
                            job.host_status.insert(
                                target.clone(),
                                PerHostStatus::failed(target, error.to_string()),
                            );
                        }
                    }
                    if let Err(error) = job_store.persist(&completed_job_id, job) {
                        job.durability_error =
                            Some(format!("search job durability failure: {error}"));
                        job.pending_hosts.clear();
                    }
                    let failed = job.durability_error.is_some()
                        || (!job.host_status.is_empty()
                            && job
                                .host_status
                                .values()
                                .all(|s| s.state == Some(HostSearchState::Failed)));
                    let partial = job
                        .host_status
                        .values()
                        .any(|s| s.state != Some(HostSearchState::Ok));
                    if let Err(error) = job_store.complete_telemetry(
                        &completed_job_id,
                        Some(timing),
                        job.pending_hosts.is_empty(),
                        job.results.len(),
                        if failed {
                            "failed"
                        } else if partial {
                            "partial"
                        } else {
                            "complete"
                        },
                    ) {
                        eprintln!("search telemetry persistence failed: {error}");
                    }
                    job_store
                        .changes
                        .send_modify(|revision| *revision = revision.wrapping_add(1));
                };
            });
            if let Ok(mut entries) = self.inner.lock() {
                if let Some(job) = entries.get_mut(&job_id) {
                    if job.cancelled {
                        worker.abort();
                    } else {
                        job.workers.push(worker.abort_handle());
                    }
                } else {
                    worker.abort();
                }
            }
        }
        Ok(job_id)
    }

    pub async fn wait(&self, job_id: &str, budget: Duration) {
        let deadline = Instant::now() + budget;
        while Instant::now() < deadline {
            if self
                .inner
                .lock()
                .ok()
                .and_then(|jobs| {
                    jobs.get(job_id).map(|job| {
                        job.pending_hosts.is_empty()
                            || job.results.first().is_some_and(|hit| !hit.live_rg)
                    })
                })
                .unwrap_or(true)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// Bounded private history, written only when a search completes, never on polling.
    pub fn telemetry(&self) -> Result<Value> {
        let history = self
            .telemetry
            .lock()
            .map_err(|_| anyhow::anyhow!("telemetry lock poisoned"))?;
        let records = history
            .records
            .iter()
            .rev()
            .filter(|record| now_ms().saturating_sub(record.finished_ms) < TELEMETRY_MAX_AGE_MS)
            .collect::<Vec<_>>();
        Ok(
            json!({"records": records, "retention": {"max_records": MAX_TELEMETRY_RECORDS, "max_age_days": 30}}),
        )
    }

    fn complete_telemetry(
        &self,
        job_id: &str,
        timing: Option<HostTiming>,
        complete: bool,
        result_count: usize,
        status: &str,
    ) -> Result<()> {
        let mut history = self
            .telemetry
            .lock()
            .map_err(|_| anyhow::anyhow!("telemetry lock poisoned"))?;
        let Some(pending) = history.pending.get_mut(job_id) else {
            return Ok(());
        };
        if let Some(timing) = timing {
            pending.record.host_timings.push(timing);
        }
        if !complete {
            return Ok(());
        }
        let mut pending = history.pending.remove(job_id).expect("pending telemetry");
        pending.record.duration_ms = pending.started.elapsed().as_millis() as u64;
        pending.record.finished_ms = now_ms();
        pending.record.result_count = result_count;
        pending.record.status = status.into();
        history.records.push(pending.record);
        trim_telemetry(&mut history.records)?;
        if let Some(store) = &self.persistence {
            let path = store.dir.join("telemetry.json");
            let temp = store
                .dir
                .join(format!(".telemetry-{}.tmp", fresh_handle("write")?));
            write_private_file(&temp, &serde_json::to_vec(&history.records)?)?;
            fs::rename(temp, path)?;
        }
        Ok(())
    }

    pub fn is_verbose(&self, job_id: &str) -> Result<bool> {
        let mut jobs = self
            .inner
            .lock()
            .map_err(|_| anyhow::anyhow!("search job lock poisoned"))?;
        self.prune(&mut jobs)?;
        Ok(jobs.get(job_id).map(|job| job.verbose).unwrap_or(false))
    }

    pub fn status(
        &self,
        job_id: &str,
        cursor: Option<&str>,
        page_size: Option<usize>,
    ) -> Result<Value> {
        self.status_inner(job_id, cursor, page_size, false)
    }

    pub(crate) fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.changes.subscribe()
    }

    pub(crate) fn snapshot(&self, job_id: &str) -> Result<Value> {
        self.status_inner(job_id, None, None, true)
    }

    pub(crate) fn task_details(&self, job_id: &str, grant: &TaskGrant) -> Result<TaskDetails> {
        let _ = self.snapshot(job_id)?;
        let jobs = self
            .inner
            .lock()
            .map_err(|_| anyhow::anyhow!("search job lock poisoned"))?;
        let job = jobs
            .get(job_id)
            .filter(|job| {
                job.task_receipt
                    .as_ref()
                    .is_some_and(|receipt| receipt.authorized_by(grant))
            })
            .ok_or_else(|| anyhow::anyhow!("task expired or not found"))?;
        Ok(TaskDetails {
            created_ms: job.created_ms,
            updated_ms: job.updated_ms.max(job.created_ms),
            ttl_ms: self
                .persistence
                .as_ref()
                .map(|p| p.ttl_ms)
                .unwrap_or(300_000),
            cancelled: job.cancelled,
        })
    }

    pub(crate) fn cancel_task(&self, job_id: &str, grant: &TaskGrant) -> Result<()> {
        let _ = self.snapshot(job_id)?;
        let mut jobs = self
            .inner
            .lock()
            .map_err(|_| anyhow::anyhow!("search job lock poisoned"))?;
        let job = jobs
            .get_mut(job_id)
            .filter(|job| {
                job.task_receipt
                    .as_ref()
                    .is_some_and(|receipt| receipt.authorized_by(grant))
            })
            .ok_or_else(|| anyhow::anyhow!("task expired or not found"))?;
        if !job.pending_hosts.is_empty() {
            job.cancelled = true;
            job.pending_hosts.clear();
            job.pending_index_hosts.clear();
            job.updated_ms = now_ms();
            for worker in job.workers.drain(..) {
                worker.abort();
            }
            self.persist(job_id, job)?;
            self.changes
                .send_modify(|revision| *revision = revision.wrapping_add(1));
        }
        Ok(())
    }

    fn status_inner(
        &self,
        job_id: &str,
        cursor: Option<&str>,
        page_size: Option<usize>,
        all: bool,
    ) -> Result<Value> {
        let mut jobs = self
            .inner
            .lock()
            .map_err(|_| anyhow::anyhow!("search job lock poisoned"))?;
        self.prune(&mut jobs)?;
        if !jobs.contains_key(job_id) {
            if let Some(mut restored) = self.load(job_id)? {
                // A process restart cannot resume an in-flight task. Preserve
                // completed data and make the loss explicit rather than lying.
                if !restored.pending_hosts.is_empty() {
                    restored.lost = true;
                    for host_id in std::mem::take(&mut restored.pending_hosts) {
                        restored.host_status.insert(
                            host_id.clone(),
                            PerHostStatus::failed(host_id, "search interrupted by service restart"),
                        );
                    }
                }
                jobs.insert(job_id.to_string(), restored);
            }
        }
        let Some(job) = jobs.get_mut(job_id) else {
            return Ok(json!({
                "state": "expired", "lost": true, "job_id": job_id,
                "error": "search job expired or was lost; start the search again"
            }));
        };
        let start = match cursor {
            Some(cursor) => *job
                .cursors
                .get(cursor)
                .ok_or_else(|| anyhow::anyhow!("invalid cursor for search job {job_id}"))?,
            None => 0,
        };
        let page_size = if all {
            usize::MAX
        } else {
            page_size
                .unwrap_or(DEFAULT_PAGE_SIZE)
                .clamp(1, MAX_PAGE_SIZE)
        };
        let running = !job.pending_hosts.is_empty();
        // Once a live page is visible, later pages remain append-only.
        let ready_live = job
            .results
            .iter()
            .any(|hit| hit.live_rg && !job.pending_index_hosts.contains(&hit.host_id));
        let visible = if !job.index_window_closed && !ready_live {
            job.results.partition_point(|hit| !hit.live_rg)
        } else {
            job.results.len()
        };
        let mut end = start.min(visible);
        let mut page = Vec::new();
        while end < visible && page.len() < page_size {
            let hit = &job.results[end];
            end += 1;
            page.push(hit.clone());
        }
        if page.iter().any(|hit| hit.live_rg) {
            job.index_window_closed = true;
        }
        // Polls at the same offset must not burn through the cursor budget.
        let next_cursor = if !all && (running || end < job.results.len()) {
            let existing = job
                .cursors
                .iter()
                .find_map(|(handle, offset)| (*offset == end).then(|| handle.clone()));
            Some(match existing {
                Some(handle) => handle,
                None => {
                    let handle = fresh_handle("page")?;
                    while job.cursors.len() >= MAX_CURSORS_PER_JOB {
                        job.cursors.pop_first();
                    }
                    job.cursors.insert(handle.clone(), end);
                    handle
                }
            })
        } else {
            None
        };
        let host_status = job
            .host_status
            .values()
            .cloned()
            .map(|status| {
                let host_has_results = job.results.iter().any(|hit| hit.host_id == status.host_id);
                status.normalize_legacy(host_has_results)
            })
            .collect::<Vec<_>>();
        let partial = running
            || host_status
                .iter()
                .any(|status| status.state != Some(HostSearchState::Ok));
        let failed = job.durability_error.is_some()
            || !running
                && !host_status.is_empty()
                && host_status
                    .iter()
                    .all(|status| status.state == Some(HostSearchState::Failed));
        let mut data = json!({
            "state": if running { "running" } else if job.lost { "lost" } else if failed { "failed" } else { "complete" },
            "job_id": job_id,
            "request_id": job_id,
            "origin_host": job.host_id,
            "hop_count": 0,
            "host_id": job.host_id,
            "partial": partial,
            "truncated": job.truncated,
            "results": page,
            "matches": page,
            "host_status": host_status,
            "pending_hosts": job.pending_hosts.iter().cloned().collect::<Vec<_>>(),
            "index_complete": job.pending_index_hosts.is_empty(),
            "index_results_pending": end < job.results.partition_point(|hit| !hit.live_rg),
            "hub_task_ids": job.hub_jobs,
        });
        if running || partial {
            data["artifact_id"] = Value::String(job_id.into());
        }
        if let Some(error) = &job.durability_error {
            data["error"] = Value::String(error.clone());
        }
        if running && !all {
            data["next_poll_after_ms"] = Value::from(NEXT_POLL_AFTER_MS);
            data["message"] = Value::String(
                "Search continues; poll again shortly. Поиск продолжается; повторите запрос немного позже.".into(),
            );
        }
        if let Some(next_cursor) = next_cursor {
            data["cursor"] = Value::String(next_cursor);
        }
        if let Err(error) = self.persist(job_id, job) {
            job.durability_error = Some(format!("search job durability failure: {error}"));
            job.pending_hosts.clear();
            data["state"] = Value::String("failed".into());
            data["partial"] = Value::Bool(true);
            data["artifact_id"] = Value::String(job_id.into());
            data["error"] = Value::String(job.durability_error.clone().unwrap_or_default());
        }
        Ok(data)
    }

    fn merge_result(job: &mut SearchJob, data: Value) {
        job.truncated |= data
            .get("truncated")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if let Some(statuses) = data.get("host_status").and_then(Value::as_array) {
            for status in statuses {
                if let Ok(status) = serde_json::from_value::<PerHostStatus>(status.clone()) {
                    job.host_status.insert(status.host_id.clone(), status);
                }
            }
        }
        if let Some(results) = data.get("results").and_then(Value::as_array) {
            for result in results {
                let Ok(hit) = serde_json::from_value::<SearchHit>(result.clone()) else {
                    continue;
                };
                let key = hit.location();
                if job.index_window_closed {
                    if !job.seen_results.contains(&key) {
                        if job.results.len() < job.limit {
                            job.seen_results.insert(key);
                            job.results.push(hit);
                        } else {
                            job.truncated = true;
                        }
                    }
                    continue;
                }
                let first_live = job.results.partition_point(|entry| !entry.live_rg);
                if job.seen_results.contains(&key) {
                    if hit.live_rg {
                        continue;
                    }
                    let Some(offset) = job.results[first_live..]
                        .iter()
                        .position(|entry| entry.location() == key)
                    else {
                        continue;
                    };
                    job.results.remove(first_live + offset);
                } else if job.results.len() == job.limit {
                    job.truncated = true;
                    if hit.live_rg || first_live == job.limit {
                        continue;
                    }
                    let evicted = job.results.pop().unwrap();
                    job.seen_results.remove(&evicted.location());
                }
                job.seen_results.insert(key);
                if hit.live_rg {
                    job.results.push(hit);
                } else {
                    job.results.insert(first_live, hit);
                }
            }
        }
    }

    pub fn is_running(&self, job_id: &str) -> bool {
        self.inner
            .lock()
            .ok()
            .and_then(|jobs| jobs.get(job_id).map(|job| !job.pending_hosts.is_empty()))
            .unwrap_or(false)
    }

    fn prune(&self, jobs: &mut BTreeMap<String, SearchJob>) -> Result<()> {
        let now = now_ms();
        let ttl_ms = self
            .persistence
            .as_ref()
            .map(|store| store.ttl_ms)
            .unwrap_or(300_000);
        let expired = jobs
            .iter()
            .filter(|(_, job)| now.saturating_sub(job.created_ms) >= ttl_ms)
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        for id in expired {
            if let Some(job) = jobs.remove(&id) {
                for worker in job.workers {
                    worker.abort();
                }
            }
            self.delete_artifact(&id)?;
        }
        while jobs.len() > MAX_JOBS {
            let oldest = jobs
                .iter()
                .min_by_key(|(_, job)| job.created_ms)
                .map(|(id, _)| id.clone());
            if let Some(id) = oldest {
                if let Some(job) = jobs.remove(&id) {
                    for worker in job.workers {
                        worker.abort();
                    }
                }
                self.delete_artifact(&id)?;
            } else {
                break;
            }
        }
        self.cleanup_artifacts(now, ttl_ms)?;
        Ok(())
    }

    fn persist(&self, job_id: &str, job: &mut SearchJob) -> Result<()> {
        let Some(store) = self.persistence.as_ref() else {
            return Ok(());
        };
        loop {
            let record = PersistedSearchJob::from_job(job);
            let bytes = serde_json::to_vec(&record)?;
            if bytes.len() as u64 <= store.max_bytes || job.results.is_empty() {
                if bytes.len() as u64 > store.max_bytes {
                    return Err(anyhow::anyhow!(
                        "search job artifact exceeds configured maximum"
                    ));
                }
                let final_path = artifact_path(store, job_id)?;
                let tmp_path = store
                    .dir
                    .join(format!(".{job_id}.{}.tmp", fresh_handle("write")?));
                write_private_file(&tmp_path, &bytes)?;
                fs::rename(tmp_path, final_path)?;
                self.enforce_store_budget()?;
                return Ok(());
            }
            if let Some(evicted) = job.results.pop() {
                job.seen_results.remove(&evicted.location());
            }
            job.truncated = true;
        }
    }

    fn load(&self, job_id: &str) -> Result<Option<SearchJob>> {
        let Some(store) = self.persistence.as_ref() else {
            return Ok(None);
        };
        let path = artifact_path(store, job_id)?;
        if !path.exists() {
            return Ok(None);
        }
        let record: PersistedSearchJob = serde_json::from_slice(&fs::read(path)?)?;
        if now_ms().saturating_sub(record.created_ms) >= store.ttl_ms {
            self.delete_artifact(job_id)?;
            return Ok(None);
        }
        Ok(Some(record.into_job()))
    }

    fn delete_artifact(&self, job_id: &str) -> Result<()> {
        let Some(store) = self.persistence.as_ref() else {
            return Ok(());
        };
        let path = artifact_path(store, job_id)?;
        if path.exists() {
            fs::remove_file(path)?;
        }
        Ok(())
    }

    fn cleanup_artifacts(&self, now: u64, ttl_ms: u64) -> Result<()> {
        let Some(store) = self.persistence.as_ref() else {
            return Ok(());
        };
        for entry in fs::read_dir(&store.dir)? {
            let path = entry?.path();
            if !is_job_artifact(&path) {
                continue;
            }
            if path.extension().and_then(|part| part.to_str()) != Some("json") {
                continue;
            }
            let expired = fs::read(&path)
                .ok()
                .and_then(|bytes| serde_json::from_slice::<PersistedSearchJob>(&bytes).ok())
                .is_some_and(|job| now.saturating_sub(job.created_ms) >= ttl_ms);
            if expired {
                let _ = fs::remove_file(path);
            }
        }
        Ok(())
    }

    fn enforce_store_budget(&self) -> Result<()> {
        let Some(store) = self.persistence.as_ref() else {
            return Ok(());
        };
        let mut artifacts = fs::read_dir(&store.dir)?
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| {
                let path = entry.path();
                if !is_job_artifact(&path) {
                    return None;
                }
                let bytes = fs::read(&path).ok()?;
                let record = serde_json::from_slice::<PersistedSearchJob>(&bytes).ok()?;
                Some((record.created_ms, path, bytes.len() as u64))
            })
            .collect::<Vec<_>>();
        artifacts.sort_by_key(|(created_ms, path, _)| (*created_ms, path.clone()));
        let mut total = artifacts.iter().map(|(_, _, bytes)| *bytes).sum::<u64>();
        while artifacts.len() > MAX_JOBS || total > store.store_max_bytes {
            let (_, path, bytes) = artifacts.remove(0);
            fs::remove_file(path)?;
            total = total.saturating_sub(bytes);
        }
        Ok(())
    }
}

impl PersistedSearchJob {
    fn from_job(job: &SearchJob) -> Self {
        Self {
            created_ms: job.created_ms,
            updated_ms: job.updated_ms,
            task_receipt: job.task_receipt.clone(),
            cancelled: job.cancelled,
            host_id: job.host_id.clone(),
            verbose: job.verbose,
            limit: job.limit,
            pending_hosts: job.pending_hosts.clone(),
            pending_index_hosts: job.pending_index_hosts.clone(),
            index_window_closed: job.index_window_closed,
            host_status: job.host_status.clone(),
            results: job.results.clone(),
            truncated: job.truncated,
            cursors: job.cursors.clone(),
            lost: job.lost,
            durability_error: job.durability_error.clone(),
            hub_jobs: job.hub_jobs.clone(),
        }
    }
    fn into_job(self) -> SearchJob {
        let seen_results = self.results.iter().map(SearchHit::location).collect();
        SearchJob {
            created_ms: self.created_ms,
            updated_ms: self.updated_ms.max(self.created_ms),
            task_receipt: self.task_receipt,
            cancelled: self.cancelled,
            workers: Vec::new(),
            host_id: self.host_id,
            verbose: self.verbose,
            limit: self.limit,
            pending_hosts: self.pending_hosts,
            pending_index_hosts: self.pending_index_hosts,
            index_window_closed: self.index_window_closed,
            host_status: self.host_status,
            results: self.results,
            seen_results,
            truncated: self.truncated,
            cursors: self.cursors,
            lost: self.lost,
            durability_error: self.durability_error,
            hub_jobs: self.hub_jobs,
        }
    }
}

fn artifact_path(store: &JobPersistence, job_id: &str) -> Result<PathBuf> {
    if !job_id.starts_with("job-")
        || !job_id
            .chars()
            .all(|char| char.is_ascii_alphanumeric() || char == '-')
    {
        return Err(anyhow::anyhow!("invalid search job id"));
    }
    Ok(store.dir.join(format!("{job_id}.json")))
}

fn trim_telemetry(records: &mut Vec<SearchTelemetry>) -> Result<()> {
    let now = now_ms();
    records.retain(|r| now.saturating_sub(r.finished_ms) < TELEMETRY_MAX_AGE_MS);
    if records.len() > MAX_TELEMETRY_RECORDS {
        records.drain(..records.len() - MAX_TELEMETRY_RECORDS);
    }
    while serde_json::to_vec(records)?.len() > MAX_TELEMETRY_BYTES {
        records.remove(0);
    }
    Ok(())
}

fn is_job_artifact(path: &std::path::Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with("job-") && name.ends_with(".json"))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_results_are_released_after_index_lanes_without_waiting_for_hosts() {
        let jobs = SearchJobs::default();
        let id = "job-deadbeef-77";
        let mut job = SearchJob {
            created_ms: now_ms(),
            updated_ms: now_ms(),
            task_receipt: None,
            cancelled: false,
            workers: Vec::new(),
            host_id: "A".into(),
            verbose: true,
            limit: 10,
            pending_hosts: BTreeSet::from(["A".into(), "B".into()]),
            pending_index_hosts: BTreeSet::from(["B".into()]),
            index_window_closed: false,
            host_status: BTreeMap::new(),
            results: Vec::new(),
            seen_results: BTreeSet::new(),
            truncated: false,
            cursors: BTreeMap::new(),
            lost: false,
            durability_error: None,
            hub_jobs: BTreeMap::new(),
        };
        SearchJobs::merge_result(
            &mut job,
            json!({"results":[
                {"host_id":"A","path":"/indexed","line_number":1,"context":[]},
                {"host_id":"A","path":"/fresh","line_number":1,"context":[],"live_rg":true}
            ]}),
        );
        jobs.inner.lock().unwrap().insert(id.into(), job);
        let first = jobs.status(id, None, None).unwrap();
        assert_eq!(first["state"], "running");
        assert_eq!(first["results"][0]["path"], "/indexed");
        assert_eq!(first["results"][1]["path"], "/fresh");
        assert_eq!(first["partial"], true);
        let next = first["cursor"].as_str().unwrap();
        {
            let mut entries = jobs.inner.lock().unwrap();
            let job = entries.get_mut(id).unwrap();
            SearchJobs::merge_result(
                job,
                json!({"results":[
                    {"host_id":"B","path":"/late-index","line_number":1,"context":[]}
                ]}),
            );
        }
        let second = jobs.status(id, Some(next), None).unwrap();
        assert_eq!(second["results"][0]["path"], "/late-index");
    }

    #[test]
    fn broken_optional_history_cannot_prevent_search_startup() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join(".grepmesh-jobs");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("telemetry.json");
        for bytes in [
            b"invalid JSON".to_vec(),
            vec![b' '; MAX_TELEMETRY_BYTES + 1],
        ] {
            fs::write(&path, &bytes).unwrap();
            let jobs =
                SearchJobs::persistent(temp.path().into(), &LimitsConfig::default()).unwrap();
            assert!(jobs.telemetry().unwrap()["records"]
                .as_array()
                .unwrap()
                .is_empty());
            assert_eq!(fs::read(&path).unwrap(), bytes);
            jobs.cleanup_artifacts(now_ms(), 1).unwrap();
            jobs.enforce_store_budget().unwrap();
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
    }

    #[test]
    fn completed_telemetry_survives_restart_and_polling_does_not_rewrite() {
        let temp = tempfile::tempdir().unwrap();
        let jobs = SearchJobs::persistent(temp.path().into(), &LimitsConfig::default()).unwrap();
        jobs.telemetry.lock().unwrap().pending.insert(
            "job-telemetry".into(),
            PendingTelemetry {
                started: Instant::now() - Duration::from_millis(30),
                record: SearchTelemetry {
                    job_id: "job-telemetry".into(),
                    query: "needle".into(),
                    started_ms: now_ms() - 30,
                    finished_ms: 0,
                    duration_ms: 0,
                    status: "running".into(),
                    result_count: 0,
                    host_timings: Vec::new(),
                },
            },
        );
        jobs.complete_telemetry(
            "job-telemetry",
            Some(HostTiming {
                host_id: "first".into(),
                duration_ms: 10,
                status: "ok".into(),
                result_count: 2,
            }),
            false,
            2,
            "complete",
        )
        .unwrap();
        let path = temp.path().join(".grepmesh-jobs/telemetry.json");
        assert!(
            !path.exists(),
            "partial host completion must not write history"
        );
        jobs.complete_telemetry(
            "job-telemetry",
            Some(HostTiming {
                host_id: "second".into(),
                duration_ms: 25,
                status: "failed".into(),
                result_count: 0,
            }),
            true,
            2,
            "partial",
        )
        .unwrap();
        let modified = fs::metadata(&path).unwrap().modified().unwrap();
        let restored =
            SearchJobs::persistent(temp.path().into(), &LimitsConfig::default()).unwrap();
        for _ in 0..4 {
            assert_eq!(
                restored.telemetry().unwrap()["records"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
        }
        assert_eq!(modified, fs::metadata(&path).unwrap().modified().unwrap());
        let data = restored.telemetry().unwrap();
        let record = &data["records"][0];
        assert_eq!(record["query"], "needle");
        assert_eq!(record["status"], "partial");
        assert_eq!(record["result_count"], 2);
        assert!(record["duration_ms"].as_u64().unwrap() >= 30);
        assert_eq!(record["host_timings"][1]["duration_ms"], 25);
        assert_eq!(record["host_timings"][1]["status"], "failed");
    }

    #[test]
    fn telemetry_retention_bounds_age_count_and_bytes() {
        let make = |finished_ms| SearchTelemetry {
            job_id: "job-retention".into(),
            query: "q".repeat(4096),
            started_ms: finished_ms,
            finished_ms,
            duration_ms: 1,
            status: "failed".into(),
            result_count: 0,
            host_timings: Vec::new(),
        };
        let mut records = vec![make(now_ms() - TELEMETRY_MAX_AGE_MS - 1)];
        records.extend((0..510).map(|_| make(now_ms())));
        trim_telemetry(&mut records).unwrap();
        assert!(records.len() <= MAX_TELEMETRY_RECORDS);
        assert!(serde_json::to_vec(&records).unwrap().len() <= MAX_TELEMETRY_BYTES);
        assert!(records
            .iter()
            .all(|r| now_ms() - r.finished_ms < TELEMETRY_MAX_AGE_MS));
    }

    #[test]
    fn merge_preserves_same_path_from_different_cloud_sources() {
        let mut job = SearchJob {
            created_ms: now_ms(),
            updated_ms: now_ms(),
            task_receipt: None,
            cancelled: false,
            workers: Vec::new(),
            host_id: "cloud".into(),
            verbose: true,
            limit: 10,
            pending_hosts: BTreeSet::new(),
            pending_index_hosts: BTreeSet::new(),
            index_window_closed: false,
            host_status: BTreeMap::new(),
            results: Vec::new(),
            seen_results: BTreeSet::new(),
            truncated: false,
            cursors: BTreeMap::new(),
            lost: false,
            durability_error: None,
            hub_jobs: BTreeMap::new(),
        };
        // A native host completes first and fills the limit with live matches.
        job.limit = 2;
        SearchJobs::merge_result(
            &mut job,
            json!({"results": [
                {"host_id":"server-100","path":"/shared/a","line_number":1,"context":[],"live_rg":true},
                {"host_id":"server-100","path":"/fresh","line_number":1,"context":[],"live_rg":true}
            ]}),
        );
        SearchJobs::merge_result(
            &mut job,
            json!({"results": [
                {"host_id":"cloud", "source_host":"server-100", "path":"/shared/a", "line_number":1, "context":[]},
                {"host_id":"cloud", "source_host":"server-88", "path":"/shared/a", "line_number":1, "context":[]}
            ]}),
        );
        assert_eq!(job.results.len(), 2);
        assert!(job.results.iter().all(|hit| !hit.live_rg));
        let restored = PersistedSearchJob::from_job(&job).into_job();
        assert_eq!(restored.seen_results.len(), 2);
    }

    #[test]
    fn cursor_bookkeeping_is_bounded_and_artifacts_expire() {
        let temp = tempfile::tempdir().unwrap();
        let limits = LimitsConfig {
            search_job_ttl_ms: 1,
            ..Default::default()
        };
        let jobs = SearchJobs::persistent(temp.path().to_path_buf(), &limits).unwrap();
        let job_id = "job-deadbeef-1";
        let mut entries = jobs.inner.lock().unwrap();
        entries.insert(
            job_id.into(),
            SearchJob {
                created_ms: now_ms().saturating_sub(1_001),
                updated_ms: now_ms(),
                task_receipt: None,
                cancelled: false,
                workers: Vec::new(),
                host_id: "A".into(),
                verbose: true,
                limit: 10,
                pending_hosts: BTreeSet::from(["A".into()]),
                pending_index_hosts: BTreeSet::new(),
                index_window_closed: false,
                host_status: BTreeMap::new(),
                results: Vec::new(),
                seen_results: BTreeSet::new(),
                truncated: false,
                cursors: (0..(MAX_CURSORS_PER_JOB + 8))
                    .map(|index| (format!("page-{index:04}"), index))
                    .collect(),
                lost: false,
                durability_error: None,
                hub_jobs: BTreeMap::new(),
            },
        );
        let job = entries.get_mut(job_id).unwrap();
        jobs.persist(job_id, job).unwrap();
        drop(entries);

        let expired = jobs.status(job_id, None, None).unwrap();
        assert_eq!(expired["state"], "expired");
        let artifact = temp
            .path()
            .join(".grepmesh-jobs")
            .join(format!("{job_id}.json"));
        assert!(!artifact.exists());
    }

    #[tokio::test]
    async fn persisted_task_cancellation_requires_current_receipt_owner() {
        use crate::child_task_auth::{TaskGrant, TaskIdentity, TaskReceipt};
        let temp = tempfile::tempdir().unwrap();
        let jobs =
            SearchJobs::persistent(temp.path().to_path_buf(), &LimitsConfig::default()).unwrap();
        let grant = TaskGrant {
            identity: TaskIdentity {
                issuer: "https://issuer.example".into(),
                subject: "a".into(),
                client_id: "app".into(),
                audience: "https://child.example/mcp".into(),
                grant_id: "grant-a".into(),
            },
            revision: 1,
            root_ids: vec!["docs".into()],
            expires_at: u64::MAX,
        };
        let task = TaskReceipt::new(&grant, &["docs".into()]).unwrap();
        let worker = tokio::spawn(async { tokio::time::sleep(Duration::from_secs(60)).await });
        let id = "job-deadbeef-4";
        let mut job = SearchJob {
            created_ms: now_ms(),
            updated_ms: now_ms(),
            task_receipt: Some(task),
            cancelled: false,
            workers: vec![worker.abort_handle()],
            host_id: "A".into(),
            verbose: true,
            limit: 10,
            pending_hosts: BTreeSet::from(["A".into()]),
            pending_index_hosts: BTreeSet::new(),
            index_window_closed: false,
            host_status: BTreeMap::new(),
            results: Vec::new(),
            seen_results: BTreeSet::new(),
            truncated: false,
            cursors: BTreeMap::new(),
            lost: false,
            durability_error: None,
            hub_jobs: BTreeMap::new(),
        };
        jobs.persist(id, &mut job).unwrap();
        jobs.inner.lock().unwrap().insert(id.into(), job);
        let mut other = grant.clone();
        other.identity.subject = "b".into();
        assert!(jobs.cancel_task(id, &other).is_err());
        assert!(jobs.is_running(id));
        jobs.cancel_task(id, &grant).unwrap();
        assert!(worker.await.unwrap_err().is_cancelled());
        let restored =
            SearchJobs::persistent(temp.path().to_path_buf(), &LimitsConfig::default()).unwrap();
        assert!(restored.task_details(id, &grant).unwrap().cancelled);
        let mut reduced = grant.clone();
        reduced.root_ids = vec!["other".into()];
        assert!(restored.task_details(id, &reduced).is_err());
    }

    #[test]
    fn polling_flood_keeps_only_the_cursor_cap() {
        let jobs = SearchJobs::default();
        let job_id = "job-deadbeef-2";
        let mut entries = jobs.inner.lock().unwrap();
        entries.insert(
            job_id.into(),
            SearchJob {
                created_ms: now_ms(),
                updated_ms: now_ms(),
                task_receipt: None,
                cancelled: false,
                workers: Vec::new(),
                host_id: "A".into(),
                verbose: true,
                limit: 10,
                pending_hosts: BTreeSet::from(["A".into()]),
                pending_index_hosts: BTreeSet::new(),
                index_window_closed: false,
                host_status: BTreeMap::new(),
                results: Vec::new(),
                seen_results: BTreeSet::new(),
                truncated: false,
                cursors: (1..=MAX_CURSORS_PER_JOB)
                    .map(|offset| (format!("z-old-{offset:04}"), offset))
                    .collect(),
                lost: false,
                durability_error: None,
                hub_jobs: BTreeMap::new(),
            },
        );
        drop(entries);
        let mut cursor = None;
        for _ in 0..(MAX_CURSORS_PER_JOB + 32) {
            let status = jobs.status(job_id, cursor.as_deref(), None).unwrap();
            assert_eq!(status["state"], "running");
            let next = status["cursor"].as_str().unwrap();
            if let Some(previous) = &cursor {
                assert_eq!(next, previous, "an idle poll must reuse its cursor");
            }
            cursor = Some(next.to_owned());
        }
        assert!(jobs.inner.lock().unwrap()[job_id].cursors.len() <= MAX_CURSORS_PER_JOB);
    }

    #[test]
    fn limit_is_stable_arrival_first_across_running_and_final_deltas() {
        let jobs = SearchJobs::default();
        let job_id = "job-deadbeef-3";
        let mut job = SearchJob {
            created_ms: now_ms(),
            updated_ms: now_ms(),
            task_receipt: None,
            cancelled: false,
            workers: Vec::new(),
            host_id: "B".into(),
            verbose: true,
            limit: 1,
            pending_hosts: BTreeSet::from(["B".into(), "A".into()]),
            pending_index_hosts: BTreeSet::new(),
            index_window_closed: false,
            host_status: BTreeMap::new(),
            results: Vec::new(),
            seen_results: BTreeSet::new(),
            truncated: false,
            cursors: BTreeMap::new(),
            lost: false,
            durability_error: None,
            hub_jobs: BTreeMap::new(),
        };
        SearchJobs::merge_result(
            &mut job,
            json!({"results": [{"host_id":"B","path":"/z","line_number":1,"column":1,"text":"early","context":[]}]}),
        );
        jobs.inner.lock().unwrap().insert(job_id.into(), job);
        let first = jobs.status(job_id, None, None).unwrap();
        assert_eq!(first["results"][0]["host_id"], "B");
        let cursor = first["cursor"].as_str().unwrap().to_string();
        let mut entries = jobs.inner.lock().unwrap();
        let job = entries.get_mut(job_id).unwrap();
        job.pending_hosts.clear();
        SearchJobs::merge_result(
            job,
            json!({"results": [{"host_id":"A","path":"/a","line_number":1,"column":1,"text":"late","context":[]}]}),
        );
        drop(entries);
        let final_delta = jobs.status(job_id, Some(&cursor), None).unwrap();
        assert_eq!(final_delta["state"], "complete");
        assert!(final_delta["results"].as_array().unwrap().is_empty());
        assert_eq!(jobs.inner.lock().unwrap()[job_id].results.len(), 1);
    }

    #[test]
    fn terminal_partial_host_completes_job_with_partial_results() {
        let jobs = SearchJobs::default();
        let job_id = "job-partial-state";
        jobs.inner.lock().unwrap().insert(
            job_id.into(),
            SearchJob {
                created_ms: now_ms(),
                updated_ms: now_ms(),
                task_receipt: None,
                cancelled: false,
                workers: Vec::new(),
                host_id: "A".into(),
                verbose: true,
                limit: 10,
                pending_hosts: BTreeSet::new(),
                pending_index_hosts: BTreeSet::new(),
                index_window_closed: false,
                host_status: BTreeMap::from([(
                    "A".into(),
                    PerHostStatus::partial("A", "one root failed"),
                )]),
                results: vec![SearchHit {
                    score: None,
                    host_id: "A".into(),
                    path: "/readable/result.txt".into(),
                    line_number: 1,
                    context: Vec::new(),
                    text: "partial result".into(),
                    column: 1,
                    ..Default::default()
                }],
                seen_results: BTreeSet::from([("A".into(), "/readable/result.txt".into(), 1)]),
                truncated: false,
                cursors: BTreeMap::new(),
                lost: false,
                durability_error: None,
                hub_jobs: BTreeMap::new(),
            },
        );

        let status = jobs.status(job_id, None, None).unwrap();
        assert_eq!(status["state"], "complete");
        assert_eq!(status["partial"], true);
        assert_eq!(status["host_status"][0]["state"], "partial");
        assert_eq!(status["results"].as_array().unwrap().len(), 1);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn owned_private_directory_does_not_repeat_metadata_writes() {
        // Fast unit expected <1s/max2s. Real filesystem ctime distinguishes a
        // redundant chmod from preserving existing same-owner private mode.
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let temp = tempfile::tempdir().unwrap();
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let before = fs::metadata(temp.path()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        set_private_dir_permissions(temp.path()).unwrap();
        let after = fs::metadata(temp.path()).unwrap();
        assert_eq!(
            (after.ctime(), after.ctime_nsec()),
            (before.ctime(), before.ctime_nsec())
        );
        assert!(has_owned_private_mode(&after, 0o700));
        // Group access must still be removed; the shortcut only accepts exact
        // private permissions, not merely a readable directory.
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o750)).unwrap();
        set_private_dir_permissions(temp.path()).unwrap();
        assert!(has_owned_private_mode(
            &fs::metadata(temp.path()).unwrap(),
            0o700
        ));
    }

    #[cfg(unix)]
    #[test]
    fn private_store_and_artifact_modes_ignore_umask() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let jobs =
            SearchJobs::persistent(temp.path().to_path_buf(), &LimitsConfig::default()).unwrap();
        let job_id = "job-deadbeef-4";
        let mut entries = jobs.inner.lock().unwrap();
        entries.insert(
            job_id.into(),
            SearchJob {
                created_ms: now_ms(),
                updated_ms: now_ms(),
                task_receipt: None,
                cancelled: false,
                workers: Vec::new(),
                host_id: "A".into(),
                verbose: true,
                limit: 1,
                pending_hosts: BTreeSet::new(),
                pending_index_hosts: BTreeSet::new(),
                index_window_closed: false,
                host_status: BTreeMap::new(),
                results: Vec::new(),
                seen_results: BTreeSet::new(),
                truncated: false,
                cursors: BTreeMap::new(),
                lost: false,
                durability_error: None,
                hub_jobs: BTreeMap::new(),
            },
        );
        jobs.persist(job_id, entries.get_mut(job_id).unwrap())
            .unwrap();
        drop(entries);
        let dir = temp.path().join(".grepmesh-jobs");
        let file = dir.join(format!("{job_id}.json"));
        assert_eq!(
            fs::metadata(dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(file).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

fn fresh_handle(prefix: &str) -> Result<String> {
    let mut bytes = [0u8; 24];
    getrandom::fill(&mut bytes)?;
    Ok(format!(
        "{prefix}-{}",
        bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    ))
}

#[cfg(unix)]
fn set_private_dir_permissions(path: &std::path::Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    #[cfg(target_os = "macos")]
    if has_owned_private_mode(&fs::metadata(path)?, 0o700) {
        // A redundant chmod on a FileProvider-backed directory can block
        // startup indefinitely. Keep the already enforced owner/private mode.
        return Ok(());
    }
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

#[cfg(target_os = "macos")]
fn has_owned_private_mode(metadata: &fs::Metadata, mode: u32) -> bool {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    metadata.uid() == unsafe { libc::geteuid() } && metadata.permissions().mode() & 0o7777 == mode
}

#[cfg(not(unix))]
fn set_private_dir_permissions(_path: &std::path::Path) -> Result<()> {
    Ok(())
}

fn write_private_file(path: &std::path::Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        #[cfg(target_os = "macos")]
        if has_owned_private_mode(&file.metadata()?, 0o600) {
            return Ok(());
        }
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

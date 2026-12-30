use crate::standing::{Standing, Taste};
use crate::{
    backend::{HostSearchState, PerHostStatus, SearchHit},
    config::LimitsConfig,
    long_lines::page_length,
    mcp::{MeshService, SearchArgs},
    search_wait::{any_host_answered, expired_stragglers, more_pages_message, running_message},
};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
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
    /// Never the text itself: people search for passwords. Older records held it as
    /// `query`, which is dropped on load.
    #[serde(default)]
    query_shape: String,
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
    recent: Arc<Mutex<crate::repeated_start::RecentStarts>>,
}

struct JobPersistence {
    dir: PathBuf,
    ttl_ms: u64,
    max_bytes: u64,
    store_max_bytes: u64,
}

struct SearchJob {
    created_ms: u64,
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
    cancelled: bool,
    durability_error: Option<String>,
    /// The searches of the single hosts; dropping one ends its scans.
    tasks: Vec<tokio::task::AbortHandle>,
    /// How many results the client has been given; those keep their place.
    shown: usize,
    order: Order,
}

/// How the results not shown yet are ordered. Lives only as long as the search runs.
#[derive(Default)]
struct Order {
    /// By relevance; without it by host, path and line.
    ranked: bool,
    taste: Taste,
    /// Remembered, because every new result sorts the others again.
    standings: BTreeMap<String, Standing>,
}

#[derive(Default, Serialize, Deserialize)]
struct PersistedSearchJob {
    created_ms: u64,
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
    #[serde(default)]
    cancelled: bool,
    durability_error: Option<String>,
}

impl Default for SearchJobs {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(BTreeMap::new())),
            persistence: None,
            telemetry: Arc::new(Mutex::new(TelemetryStore::default())),
            changes: Arc::new(tokio::sync::watch::channel(0).0),
            recent: Default::default(),
        }
    }
}

fn holds_typed_text(history: &Value) -> bool {
    let mut records = history.as_array().into_iter().flatten();
    records.any(|record| record.get("query").is_some())
}

fn write_history(dir: &Path, records: &impl Serialize) -> Result<()> {
    let temp = dir.join(format!(".telemetry-{}.tmp", fresh_handle("write")?));
    write_private_file(&temp, &serde_json::to_vec(records)?)?;
    Ok(fs::rename(temp, dir.join("telemetry.json"))?)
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
            let bytes = fs::read(&history_path)?;
            let records = serde_json::from_slice::<Vec<SearchTelemetry>>(&bytes)?;
            // Older versions kept the typed text, which may be a password.
            if holds_typed_text(&serde_json::from_slice(&bytes)?) {
                write_history(&dir, &records)?;
            }
            Ok(records)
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
            recent: Default::default(),
            persistence: Some(Arc::new(JobPersistence {
                dir,
                ttl_ms: limits.search_job_ttl_ms.max(1_000),
                max_bytes: limits.search_job_max_bytes.max(4 * 1024),
                store_max_bytes: limits.search_job_store_max_bytes.max(4 * 1024),
            })),
        })
    }

    #[cfg(test)]
    pub(crate) fn count(&self) -> usize {
        self.inner.lock().unwrap().len()
    }

    pub fn start(&self, service: MeshService, args: SearchArgs) -> Result<String> {
        let started = Instant::now();
        let started_ms = now_ms();
        let job_id = fresh_handle("job")?;
        let targets = service.resolve_search_hosts(&args)?;
        let limit = service
            .local
            .limits
            .result_limit(crate::secret_search::asked_results(&args.query, args.limit));
        {
            let mut jobs = self
                .inner
                .lock()
                .map_err(|_| anyhow::anyhow!("search job lock poisoned"))?;
            self.prune(&mut jobs)?;
            let mut recent = self
                .recent
                .lock()
                .map_err(|_| anyhow::anyhow!("recent searches lock poisoned"))?;
            if let Some(running) = recent.find(&args, started, |job| jobs.contains_key(job)) {
                return Ok(running);
            }
            jobs.insert(
                job_id.clone(),
                SearchJob {
                    created_ms: now_ms(),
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
                    cancelled: false,
                    durability_error: None,
                    tasks: Vec::new(),
                    shown: 0,
                    order: Order {
                        ranked: args.rank,
                        taste: Taste::of(&args.query, &args.mode),
                        standings: BTreeMap::new(),
                    },
                },
            );
            let saved = self.persist(&job_id, jobs.get_mut(&job_id).expect("inserted job"));
            if saved.is_err() {
                jobs.remove(&job_id);
            }
            saved?;
            recent.remember(&args, &job_id, started);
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
                        query_shape: crate::secret_search::query_shape(&args.query),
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
        let total_hosts = targets.len();
        // An archive has its own deadline, longer than the wait for a slow host.
        let patient = targets
            .iter()
            .filter(|host| service.is_archive(host))
            .cloned()
            .collect();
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
            let host_args = crate::host_search::host_search_args(&args, &target, limit);
            let task = tokio::spawn(async move {
                let host_started = Instant::now();
                let timeout = Duration::from_millis(service.local.limits.search_job_timeout_ms);
                let operation = async {
                    let recorder = jobs.clone();
                    let record_job = completed_job_id.clone();
                    let record_host = target.clone();
                    let publisher = service.clone();
                    let publish = Arc::new(move |hits: Vec<SearchHit>, index_done: bool| {
                        let found = short_lines(json!({"results": hits}), &publisher);
                        if let Ok(mut entries) = recorder.inner.lock() {
                            if let Some(job) = entries.get_mut(&record_job) {
                                Self::merge_result(job, found);
                                if index_done {
                                    job.pending_index_hosts.remove(&record_host);
                                }
                                if let Err(error) = recorder.persist(&record_job, job) {
                                    job.durability_error =
                                        Some(format!("search job durability failure: {error}"));
                                }
                                recorder
                                    .changes
                                    .send_modify(|revision| *revision = revision.wrapping_add(1));
                            }
                        }
                    });
                    service
                        .call_search_streaming(host_args, timeout, Some(publish))
                        .await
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
                let outcome = outcome.map(|result| short_lines(result.data, &service));
                let job_store = jobs.clone();
                if let Ok(mut entries) = job_store.inner.lock() {
                    let Some(job) = entries.get_mut(&completed_job_id) else {
                        return;
                    };
                    job.pending_hosts.remove(&target);
                    job.pending_index_hosts.remove(&target);
                    match outcome {
                        Ok(data) => Self::merge_result(job, data),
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
            self.keep_for_cancel(&job_id, task.abort_handle());
        }
        self.watch_stragglers(
            job_id.clone(),
            total_hosts,
            patient,
            service.local.limits.search_straggler_grace_ms,
        );
        Ok(job_id)
    }

    fn keep_for_cancel(&self, job_id: &str, task: tokio::task::AbortHandle) {
        if let Ok(mut jobs) = self.inner.lock() {
            match jobs.get_mut(job_id) {
                // A repeated start knows the id already and may have cancelled it.
                Some(job) if job.cancelled => task.abort(),
                Some(job) => job.tasks.push(task),
                None => {}
            }
        }
    }

    /// End a search and its scans on every machine. What it has found stays; a finished
    /// or unknown search is left as it is.
    pub fn cancel(&self, job_id: &str) -> Result<()> {
        let mut jobs = self
            .inner
            .lock()
            .map_err(|_| anyhow::anyhow!("search job lock poisoned"))?;
        let Some(job) = jobs.get_mut(job_id) else {
            return Ok(());
        };
        // Hosts reported as late are not pending any more, yet still search.
        job.tasks.drain(..).for_each(|task| task.abort());
        if !Self::mark_cancelled(job) {
            return Ok(());
        }
        // The search has ended either way, so its readers hear of it before a full disk does.
        self.changes
            .send_modify(|revision| *revision = revision.wrapping_add(1));
        let saved = self.persist(job_id, job);
        self.complete_telemetry(job_id, None, true, job.results.len(), "cancelled")?;
        saved
    }

    /// Whether there was anything left to cancel.
    fn mark_cancelled(job: &mut SearchJob) -> bool {
        if job.pending_hosts.is_empty() {
            return false;
        }
        job.cancelled = true;
        job.pending_index_hosts.clear();
        for host in std::mem::take(&mut job.pending_hosts) {
            let status = PerHostStatus::partial(host.clone(), "search cancelled");
            job.host_status.insert(host, status);
        }
        true
    }

    /// Fail open on a slow host: once a faster host has finished, report the
    /// remaining ones partial after the grace period. Their late hits still merge.
    fn watch_stragglers(
        &self,
        job_id: String,
        total_hosts: usize,
        patient: BTreeSet<String>,
        grace_ms: u64,
    ) {
        if grace_ms == 0 || total_hosts < 2 {
            return;
        }
        let jobs = self.clone();
        tokio::spawn(async move {
            let mut first_done_ms: Option<u64> = None;
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let Ok(mut entries) = jobs.inner.lock() else {
                    return;
                };
                let Some(job) = entries.get_mut(&job_id) else {
                    return;
                };
                if job.pending_hosts.is_empty() {
                    return;
                }
                if first_done_ms.is_none()
                    && any_host_answered(&job.host_status, &job.pending_hosts)
                {
                    first_done_ms = Some(now_ms());
                }
                let hurried = &job.pending_hosts - &patient;
                let late = expired_stragglers(&hurried, first_done_ms, now_ms(), grace_ms);
                if late.is_empty() {
                    continue;
                }
                for host in late {
                    job.pending_hosts.remove(&host);
                    job.pending_index_hosts.remove(&host);
                    job.host_status.insert(
                        host.clone(),
                        PerHostStatus::partial(
                            host,
                            format!(
                                "still searching {}s after faster hosts finished; results may be incomplete",
                                grace_ms / 1_000
                            ),
                        ),
                    );
                }
                let _ = jobs.persist(&job_id, job);
                jobs.changes
                    .send_modify(|revision| *revision = revision.wrapping_add(1));
                return;
            }
        });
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
            write_history(&store.dir, &history.records)?;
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
                if restored.lost || !restored.pending_hosts.is_empty() {
                    restored.lost = true;
                    restored.pending_index_hosts.clear();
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
            job.results
                .partition_point(|hit| !hit.live_rg && !hit.archive)
        } else {
            job.results.len()
        };
        // Do not put an archive page in front of live hits still in flight.
        let visible = if running {
            visible.min(job.results.partition_point(|hit| !hit.archive))
        } else {
            job.results.len()
        };
        let start = start.min(visible);
        let ready = &job.results[start..visible];
        let count = if all {
            ready.len()
        } else {
            // What does not fit an answer waits for the next page instead of being dropped.
            page_length(ready.iter().map(SearchHit::weight), page_size)
        };
        let end = start + count;
        let page = ready[..count].to_vec();
        if !all {
            job.shown = job.shown.max(end);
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
            "state": if running { "running" } else if job.lost { "lost" } else if job.cancelled { "cancelled" } else if failed { "failed" } else { "complete" },
            "job_id": job_id,
            "request_id": job_id,
            "created_ms": job.created_ms,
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
            "index_results_pending": end < job.results.partition_point(|hit| !hit.live_rg && !hit.archive),
        });
        if running || partial {
            data["artifact_id"] = Value::String(job_id.into());
        }
        if let Some(error) = &job.durability_error {
            data["error"] = Value::String(error.clone());
        }
        if running && !all {
            data["next_poll_after_ms"] = Value::from(NEXT_POLL_AFTER_MS);
            data["message"] = Value::String(running_message(job_id, job.results.len()));
        }
        if let (false, Some(cursor)) = (running, &next_cursor) {
            data["message"] = Value::String(more_pages_message(job_id, cursor));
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
                if job.seen_results.insert(key.clone()) {
                    job.results.push(hit);
                    continue;
                }
                // The index says more about a place than the scan that found it first.
                let known = job.results[job.shown..]
                    .iter_mut()
                    .find(|entry| entry.location() == key);
                if let Some(known) = known {
                    if (known.archive && !hit.archive)
                        || (known.archive == hit.archive
                            && ((known.live_rg && !hit.live_rg)
                                || (known.live_rg == hit.live_rg && known.score.is_none())))
                    {
                        *known = hit;
                    }
                }
            }
            Self::arrange(job);
        }
    }

    /// Puts the best results first, except for those already shown, and drops what is over the
    /// limit from the end.
    fn arrange(job: &mut SearchJob) {
        let Order {
            ranked,
            taste,
            standings,
        } = &mut job.order;
        let shown = job.shown.min(job.results.len());
        if *ranked {
            for hit in &job.results[shown..] {
                if !standings.contains_key(&hit.path) {
                    standings.insert(hit.path.clone(), taste.standing(&hit.path));
                }
            }
            job.results[shown..].sort_by(|a, b| {
                let standing = |hit: &SearchHit| standings.get(&hit.path);
                let score = |hit: &SearchHit| hit.score.unwrap_or(0.0);
                a.archive
                    .cmp(&b.archive)
                    .then(a.live_rg.cmp(&b.live_rg))
                    .then(standing(a).cmp(&standing(b)))
                    .then(score(b).total_cmp(&score(a)))
            });
        } else {
            job.results[shown..].sort_by(|a, b| {
                (a.archive, a.live_rg, &a.host_id, &a.path, a.line_number).cmp(&(
                    b.archive,
                    b.live_rg,
                    &b.host_id,
                    &b.path,
                    b.line_number,
                ))
            });
        }
        while job.results.len() > job.limit.max(shown) {
            job.truncated = true;
            if let Some(dropped) = job.results.pop() {
                job.seen_results.remove(&dropped.location());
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
            jobs.remove(&id);
            self.delete_artifact(&id)?;
        }
        while jobs.len() > MAX_JOBS {
            let oldest = jobs
                .iter()
                .min_by_key(|(_, job)| job.created_ms)
                .map(|(id, _)| id.clone());
            if let Some(id) = oldest {
                jobs.remove(&id);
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
            job.shown = job.shown.min(job.results.len());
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
            cancelled: job.cancelled,
            durability_error: job.durability_error.clone(),
        }
    }
    fn into_job(self) -> SearchJob {
        let seen_results = self.results.iter().map(SearchHit::location).collect();
        SearchJob {
            created_ms: self.created_ms,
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
            cancelled: self.cancelled,
            durability_error: self.durability_error,
            tasks: Vec::new(),
            shown: 0,
            order: Order::default(),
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

/// Hits are kept with short lines; a line that is cut has its secrets masked before.
/// That takes a while for a line of megabytes, and other questions are answered meanwhile.
fn short_lines(data: Value, service: &MeshService) -> Value {
    let policy = service.redaction_policy_snapshot();
    beside_the_answers(|| {
        crate::long_lines::shorten(data, |value| {
            crate::redact::redact_value_with_policy(value, &policy)
        })
    })
}

/// Do long work while another thread takes over the waiting questions.
fn beside_the_answers<T>(work: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor::MultiThread};
    match Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == MultiThread => tokio::task::block_in_place(work),
        _ => work(),
    }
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
    use crate::{backend::LocalBackend, topology::Topology};

    #[test]
    fn cancelling_ends_what_runs_and_leaves_a_finished_search_alone() {
        let job = |pending: &[&str]| {
            let kept = json!({"created_ms": 1, "host_id": "A", "verbose": true, "limit": 10,
                "pending_hosts": pending, "pending_index_hosts": pending,
                "host_status": {"A": PerHostStatus::complete("A")}, "results": [],
                "truncated": false, "cursors": {}, "lost": false, "durability_error": null});
            serde_json::from_value::<PersistedSearchJob>(kept)
                .unwrap()
                .into_job()
        };
        let mut running = job(&["B"]);
        assert!(SearchJobs::mark_cancelled(&mut running));
        assert!(running.cancelled && running.pending_hosts.is_empty());
        assert!(running.pending_index_hosts.is_empty() && running.host_status["A"].ok);
        assert_eq!(
            running.host_status["B"].error.as_deref(),
            Some("search cancelled")
        );
        let mut finished = job(&[]);
        assert!(!SearchJobs::mark_cancelled(&mut finished));
        assert!(!finished.cancelled);
    }

    #[test]
    fn fresh_results_are_released_after_index_lanes_without_waiting_for_hosts() {
        let jobs = SearchJobs::default();
        let id = "job-deadbeef-77";
        let mut job = SearchJob {
            created_ms: now_ms(),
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
            cancelled: false,
            durability_error: None,
            tasks: Vec::new(),
            shown: 0,
            order: Order::default(),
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
    fn typed_text_kept_by_an_older_version_leaves_the_disk_at_start() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join(".grepmesh-jobs");
        fs::create_dir(&dir).unwrap();
        let path = dir.join("telemetry.json");
        let old = json!([{"job_id": "j", "query": "typed-password", "started_ms": 1,
            "finished_ms": now_ms(), "duration_ms": 1, "status": "complete",
            "result_count": 2, "host_timings": []}]);
        fs::write(&path, old.to_string()).unwrap();
        SearchJobs::persistent(temp.path().into(), &LimitsConfig::default()).unwrap();
        let kept: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert!(!kept.to_string().contains("typed-password"));
        assert_eq!(kept[0]["result_count"], 2);
    }

    /// The thread that answers other questions must not be the one that masks.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn masking_a_long_line_does_not_hold_up_other_answers() {
        let files = tempfile::tempdir().unwrap();
        let line = format!("cedar_needle {}", "let a=b.c(d,1);".repeat(70_000));
        fs::write(files.path().join("bundle.js"), line).unwrap();
        let local = LocalBackend::new("A", files.path(), Default::default());
        let service = MeshService::new(local, Topology::new("A", vec![]));
        service.redaction_policy.write().unwrap().known =
            Arc::new(crate::known_secrets::tests::many());
        let slowest = Arc::new(Mutex::new(Duration::ZERO));
        let answers = slowest.clone();
        tokio::spawn(async move {
            loop {
                let asked = Instant::now();
                tokio::time::sleep(Duration::from_millis(5)).await;
                let mut slowest = answers.lock().unwrap();
                *slowest = asked.elapsed().max(*slowest);
            }
        });
        let jobs = SearchJobs::default();
        let question = json!({"query":"cedar_needle","mode":"literal"});
        let job = jobs
            .start(service, serde_json::from_value(question).unwrap())
            .unwrap();
        while jobs.is_running(&job) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let found = jobs.snapshot(&job).unwrap();
        assert_eq!(found["results"].as_array().unwrap().len(), 1, "{found}");
        let slowest = *slowest.lock().unwrap();
        assert!(slowest < Duration::from_secs(2), "{slowest:?}");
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
                    query_shape: "1 words, 6 characters".into(),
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
        assert_eq!(record["query_shape"], "1 words, 6 characters");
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
            query_shape: "q".repeat(4096),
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
            cancelled: false,
            durability_error: None,
            tasks: Vec::new(),
            shown: 0,
            order: Order::default(),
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
                cancelled: false,
                durability_error: None,
                tasks: Vec::new(),
                shown: 0,
                order: Order::default(),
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

    #[test]
    fn polling_flood_keeps_only_the_cursor_cap() {
        let jobs = SearchJobs::default();
        let job_id = "job-deadbeef-2";
        let mut entries = jobs.inner.lock().unwrap();
        entries.insert(
            job_id.into(),
            SearchJob {
                created_ms: now_ms(),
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
                cancelled: false,
                durability_error: None,
                tasks: Vec::new(),
                shown: 0,
                order: Order::default(),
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
            cancelled: false,
            durability_error: None,
            tasks: Vec::new(),
            shown: 0,
            order: Order::default(),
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
                cancelled: false,
                durability_error: None,
                tasks: Vec::new(),
                shown: 0,
                order: Order::default(),
            },
        );

        let status = jobs.status(job_id, None, None).unwrap();
        assert_eq!(status["state"], "complete");
        assert_eq!(status["partial"], true);
        assert_eq!(status["host_status"][0]["state"], "partial");
        assert_eq!(status["results"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn a_repeated_result_survives_that_the_store_dropped_shown_ones() {
        let temp = tempfile::tempdir().unwrap();
        let limits = LimitsConfig {
            search_job_max_bytes: 4096,
            ..Default::default()
        };
        let jobs = SearchJobs::persistent(temp.path().to_path_buf(), &limits).unwrap();
        let hits = json!({"results": [
            {"host_id":"A","path":"/a","line_number":1,"context":[],"text":"x".repeat(1790)},
            {"host_id":"A","path":"/b","line_number":1,"context":[],"text":"x".repeat(1790)}
        ]});
        let mut job = PersistedSearchJob {
            created_ms: now_ms(),
            host_id: "A".into(),
            limit: 10,
            ..Default::default()
        }
        .into_job();
        SearchJobs::merge_result(&mut job, hits.clone());
        job.shown = 2;
        job.host_id = "A".repeat(1000);
        jobs.persist("job-deadbeef-5", &mut job).unwrap();
        assert_eq!(job.results.len(), 1, "one result had to go");
        SearchJobs::merge_result(&mut job, hits);
        assert_eq!(job.results.len(), 2);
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
                cancelled: false,
                durability_error: None,
                tasks: Vec::new(),
                shown: 0,
                order: Order::default(),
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

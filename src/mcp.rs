#[path = "mcp_disk_usage.rs"]
mod disk_usage;
pub use disk_usage::DiskUsageArgs;

use crate::{
    backend::{
        dedup_hits, DirectoryEntry, DuplicateFileHash, DuplicateScan, LocalBackend, Location,
        PerHostStatus, ReadResponse, SearchHit, SearchMode, SearchResponse, StatusResponse,
    },
    ranked::rank_search_hits,
    topology::Topology,
};
use anyhow::{anyhow, Result};
use futures::{stream::FuturesUnordered, StreamExt};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};
use tokio::time::timeout;

pub use crate::request_id::normalize_request;
pub use mesh_core::request::{HostsInput, NormalizedRequest};
#[cfg(test)]
use mesh_core::transport::validated_loopback_proxy_url;
use mesh_core::transport::PeerTransport;

fn default_rank() -> bool {
    true
}

fn peer_page_needs_poll(data: &Value) -> bool {
    data.get("state").and_then(Value::as_str) == Some("running")
        || data.get("cursor").and_then(Value::as_str).is_some()
}

#[derive(Debug, Clone, Deserialize)]
pub struct SearchArgs {
    pub query: String,
    #[serde(default)]
    pub budget_ms: Option<u64>,
    /// Ranking only changes ordering, never matching rules or source coverage.
    #[serde(default = "default_rank")]
    pub rank: bool,
    #[serde(default)]
    pub verbose: bool,
    #[serde(default)]
    pub hosts: Option<HostsInput>,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub origin_host: Option<String>,
    #[serde(default)]
    pub hop_count: Option<u8>,
    #[serde(default, alias = "max_matches")]
    pub limit: Option<usize>,
    #[serde(default)]
    pub context_lines: Option<usize>,
    #[serde(default)]
    pub mode: SearchMode,
    #[serde(default)]
    pub path_globs: Vec<String>,
    #[serde(default)]
    pub roots: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) filesystem_acl: Option<FilesystemAcl>,
}

/// Internal scope for signed archive requests. Never accepted from an MCP client.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FilesystemAcl {
    version: u8,
    profile_id: String,
    profile_version: i64,
    roots_digest: String,
    job_id: String,
    target: String,
    tool: String,
    args_sha256: String,
    read_roots: Option<Vec<String>>,
    #[serde(default)]
    write_roots: Option<Vec<String>>,
}

impl FilesystemAcl {
    fn validate_read(&self) -> Result<&[String]> {
        let roots = self.read_roots.as_deref().unwrap_or_default();
        if self.version != 1
            || self.profile_id.trim().is_empty()
            || self.profile_version < 1
            || self.job_id.trim().is_empty()
            || self.target.trim().is_empty()
            || self.tool != "mcp_call"
            || !valid_sha256_hex(&self.roots_digest)
            || !valid_sha256_hex(&self.args_sha256)
            || roots.is_empty()
            || roots
                .iter()
                .any(|root| !std::path::Path::new(root).is_absolute())
        {
            anyhow::bail!("invalid or empty filesystem read ACL")
        }
        Ok(roots)
    }

    fn allows_path(&self, path: &std::path::Path) -> bool {
        let Ok(roots) = self.validate_read() else {
            return false;
        };
        path.is_absolute()
            && !path
                .components()
                .any(|part| matches!(part, std::path::Component::ParentDir))
            && roots.iter().any(|root| path.starts_with(root))
    }
}

pub(crate) fn validate_filesystem_acl_value(value: &Value) -> Result<()> {
    serde_json::from_value::<FilesystemAcl>(value.clone())?.validate_read()?;
    Ok(())
}

fn valid_sha256_hex(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

#[derive(Debug, Clone, Deserialize)]
pub struct FindPathsArgs {
    #[serde(alias = "pattern")]
    pub query: String,
    #[serde(default)]
    pub hosts: Option<HostsInput>,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub origin_host: Option<String>,
    #[serde(default)]
    pub hop_count: Option<u8>,
    #[serde(default)]
    #[serde(alias = "max_matches")]
    pub limit: Option<usize>,
    #[serde(default)]
    pub roots: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FindDuplicatesArgs {
    #[serde(default)]
    pub hosts: Option<HostsInput>,
    pub roots: Vec<String>,
    #[serde(default)]
    pub paths: Vec<PathBuf>,
    #[serde(default)]
    pub max_files: Option<usize>,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub origin_host: Option<String>,
    #[serde(default)]
    pub hop_count: Option<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DuplicateGroup {
    sha256: String,
    files: Vec<DuplicateFileHash>,
    logical_duplicate_bytes: u64,
    physical_reclaimable_bytes: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DuplicateResult {
    groups: Vec<DuplicateGroup>,
    files: Vec<DuplicateFileHash>,
    scanned_files: usize,
    bytes_hashed: u64,
    skipped_oversized: usize,
    skipped_unsafe_paths: usize,
    partial: bool,
    truncated: bool,
    host_status: Vec<PerHostStatus>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ReadTextArgs {
    pub host: String,
    #[serde(default)]
    pub source_host: Option<String>,
    pub path: PathBuf,
    #[serde(default)]
    pub start_line: Option<usize>,
    #[serde(default)]
    pub end_line: Option<usize>,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub origin_host: Option<String>,
    #[serde(default)]
    pub hop_count: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) filesystem_acl: Option<FilesystemAcl>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StatusArgs {
    #[serde(default)]
    pub hosts: Option<HostsInput>,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub origin_host: Option<String>,
    #[serde(default)]
    pub hop_count: Option<u8>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ListLocationsArgs {
    #[serde(default)]
    pub hosts: Option<HostsInput>,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub origin_host: Option<String>,
    #[serde(default)]
    pub hop_count: Option<u8>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ListDirectoryArgs {
    pub host: String,
    pub path: PathBuf,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub origin_host: Option<String>,
    #[serde(default)]
    pub hop_count: Option<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BrowseResponse<T> {
    request_id: String,
    origin_host: String,
    hop_count: u8,
    host_id: String,
    target_host_id: String,
    partial: bool,
    truncated: bool,
    host_status: Vec<PerHostStatus>,
    #[serde(skip_serializing, alias = "locations", alias = "entries")]
    items: Vec<T>,
}

fn browse_data<T: Serialize>(response: BrowseResponse<T>, field: &str) -> Result<Value> {
    let items = serde_json::to_value(&response.items)?;
    let mut value = serde_json::to_value(response)?;
    value[field] = items;
    Ok(value)
}

#[derive(Debug, Clone, Serialize)]
pub struct ToolResult {
    pub request_id: String,
    pub origin_host: String,
    pub hop_count: u8,
    pub host_id: String,
    pub partial: bool,
    pub truncated: bool,
    pub data: Value,
    pub host_status: Vec<PerHostStatus>,
}

fn with_search_matches_alias<T: Serialize>(response: SearchResponse<T>) -> Result<Value> {
    let mut value = serde_json::to_value(response)?;
    if let Some(results) = value.get("results").cloned() {
        value["matches"] = results;
    }
    Ok(value)
}

#[derive(Debug, Clone, Serialize)]
struct CompactSearchResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    host: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_host: Option<String>,
    path: String,
    data: String,
    loc: String,
    /// The path looks like a kept old copy, not the file in use.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    old_copy: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    archive: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    archive_age_ms: Option<u64>,
    /// How many other files hold the same text, and some of them.
    #[serde(skip_serializing_if = "Option::is_none")]
    copies: Option<u64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    copy_paths: Vec<String>,
}

#[derive(Debug)]
struct CompactSearchRange {
    archive: bool,
    archive_age_ms: Option<u64>,
    live_rg: bool,
    score: Option<f64>,
    host_id: String,
    source_host: Option<String>,
    path: String,
    start_line: usize,
    end_line: usize,
    lines: BTreeMap<usize, String>,
    copies: Option<u64>,
    copy_paths: Vec<String>,
}

/// `several_hosts`: more than one machine was searched, so each place names its own,
/// also when only one of them found something.
fn compact_search_results(
    mut hits: Vec<SearchHit>,
    several_hosts: bool,
) -> Vec<CompactSearchResult> {
    let show_host = several_hosts || hits.iter().any(|hit| hit.host_id != hits[0].host_id);
    // The hits come in the order they are to be read. Lines of one file are joined, and the
    // file stands where its first line stood.
    let mut order = BTreeMap::new();
    for hit in &hits {
        let next = order.len();
        order
            .entry((
                hit.live_rg,
                hit.host_id.clone(),
                hit.source_host.clone(),
                hit.path.clone(),
            ))
            .or_insert(next);
    }
    hits.sort_by(|a, b| {
        a.live_rg
            .cmp(&b.live_rg)
            .then(a.host_id.cmp(&b.host_id))
            .then(a.source_host.cmp(&b.source_host))
            .then(a.path.cmp(&b.path))
            .then(a.line_number.cmp(&b.line_number))
    });

    let mut ranges = Vec::<CompactSearchRange>::new();
    for hit in hits {
        let mut lines = hit.context;
        if lines.is_empty() {
            lines.push(crate::backend::MatchLine {
                line_number: hit.line_number,
                text: hit.text,
            });
        }
        lines.sort_by_key(|line| line.line_number);
        let Some(start_line) = lines.first().map(|line| line.line_number) else {
            continue;
        };
        let end_line = lines
            .last()
            .map(|line| line.line_number)
            .unwrap_or(start_line);

        if let Some(previous) = ranges.last_mut().filter(|range| {
            range.live_rg == hit.live_rg
                && range.host_id == hit.host_id
                && range.source_host == hit.source_host
                && range.path == hit.path
                && (range.start_line == 0) == (start_line == 0)
                && start_line <= range.end_line.saturating_add(1)
        }) {
            previous.score = match (previous.score, hit.score) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            };
            previous.end_line = previous.end_line.max(end_line);
            for line in lines {
                previous.lines.entry(line.line_number).or_insert(line.text);
            }
        } else {
            let mut range_lines = BTreeMap::new();
            for line in lines {
                range_lines.entry(line.line_number).or_insert(line.text);
            }
            ranges.push(CompactSearchRange {
                live_rg: hit.live_rg,
                archive: hit.archive,
                archive_age_ms: hit.archive_age_ms,
                score: hit.score,
                host_id: hit.host_id,
                source_host: hit.source_host,
                path: hit.path,
                start_line,
                end_line,
                lines: range_lines,
                copies: hit.copies.filter(|copies| *copies > 0),
                copy_paths: hit.copy_paths,
            });
        }
    }

    ranges.sort_by_cached_key(|range| {
        let file = (
            range.live_rg,
            range.host_id.clone(),
            range.source_host.clone(),
            range.path.clone(),
        );
        (range.live_rg, order.get(&file).copied(), range.start_line)
    });
    // Files in use first; the sort is stable, so the order above stays within each part.
    ranges.sort_by_key(|range| (range.archive, crate::old_copy::is_old_copy(&range.path)));
    ranges
        .into_iter()
        .map(|range| CompactSearchResult {
            old_copy: crate::old_copy::is_old_copy(&range.path),
            archive: range.archive,
            archive_age_ms: range.archive_age_ms,
            host: (show_host || range.source_host.is_some()).then_some(range.host_id),
            source_host: range.source_host,
            path: range.path,
            copies: range.copies,
            copy_paths: range.copy_paths,
            data: range.lines.into_values().collect::<Vec<_>>().join("\n"),
            loc: if range.start_line == range.end_line {
                range.start_line.to_string()
            } else {
                format!("{}-{}", range.start_line, range.end_line)
            },
        })
        .collect()
}

/// Machines still searching count too: their absence so far does not make it a search of one.
fn searches_several_hosts(finished: &[PerHostStatus], pending: &[String]) -> bool {
    let hosts: BTreeSet<&str> = finished
        .iter()
        .map(|status| status.host_id.as_str())
        .chain(pending.iter().map(String::as_str))
        .collect();
    hosts.len() > 1
}

fn render_search_response(
    response: SearchResponse<SearchHit>,
    pending_hosts: &[String],
    verbose: bool,
) -> Result<Value> {
    if verbose {
        return with_search_matches_alias(response);
    }
    let SearchResponse {
        request_id,
        origin_host,
        hop_count,
        host_id,
        partial,
        truncated,
        results,
        host_status,
    } = response;
    Ok(serde_json::to_value(SearchResponse {
        request_id,
        origin_host,
        hop_count,
        host_id,
        partial,
        truncated,
        results: compact_search_results(
            results,
            searches_several_hosts(&host_status, pending_hosts),
        ),
        host_status,
    })?)
}

pub fn compact_search_response_data(data: Value) -> Result<Value> {
    let pending_hosts = data
        .get("pending_hosts")
        .map(Vec::<String>::deserialize)
        .transpose()?
        .unwrap_or_default();
    render_search_response(serde_json::from_value(data)?, &pending_hosts, false)
}

fn with_search_paths_alias<T: Serialize>(
    response: SearchResponse<T>,
    paths: Vec<Value>,
) -> Result<Value> {
    let mut value = serde_json::to_value(response)?;
    value["paths"] = Value::Array(paths);
    Ok(value)
}

/// No host, or a lone "*": the caller did not choose hosts.
/// How long a path search waits: a named archive may first load its lists from
/// the cloud, live hosts answer from memory.
fn paths_deadline(limits: &crate::config::LimitsConfig, archive: bool) -> Duration {
    Duration::from_millis(if archive {
        limits.overall_timeout_ms.max(limits.cloud_timeout_ms)
    } else {
        limits.overall_timeout_ms
    })
}

fn means_every_host(hosts: &Option<HostsInput>) -> bool {
    match hosts {
        None => true,
        Some(HostsInput::One(host)) => host == "*",
        Some(HostsInput::Many(hosts)) => matches!(hosts.as_slice(), [host] if host == "*"),
    }
}

/// Read roots for a search that carries no filesystem ACL. Only the
/// authenticated owner connection gets a default; its search stays inside the
/// owner's configured roots, falling back to "/" only when none are configured.
fn default_read_roots(
    native_full_access: bool,
    owner_roots: Option<&[PathBuf]>,
) -> Option<Vec<String>> {
    if !native_full_access {
        return None;
    }
    match owner_roots.filter(|roots| !roots.is_empty()) {
        Some(roots) => Some(
            roots
                .iter()
                .map(|root| root.display().to_string())
                .collect(),
        ),
        None => Some(vec!["/".to_owned()]),
    }
}

#[derive(Clone)]
pub struct MeshService {
    pub local: LocalBackend,
    pub(crate) disk_usage: Arc<crate::disk_usage::DiskUsageConfig>,
    /// Cloud disks with an index of their contents, searched like hosts.
    pub(crate) clouds: Arc<crate::cloud_contents::CloudContentsConfig>,
    pub topology: Arc<RwLock<Topology>>,
    pub(crate) redaction_policy: crate::redact::SharedRedactionPolicy,
    pub client: Client,
    pub(crate) native_full_access: bool,
    pub(crate) mesh: Option<crate::native_mesh::Mesh>,
    direct_keys: Arc<BTreeMap<String, String>>,
    /// Archives of old copies, searched like hosts by whoever may search peers.
    pub(crate) archives: Arc<crate::cloud_transport::Routes>,
    peer_auth_token: Option<String>,
    seen_requests: Arc<std::sync::Mutex<BTreeMap<String, Instant>>>,
}

impl MeshService {
    pub fn new(local: LocalBackend, topology: Topology) -> Self {
        Self {
            local,
            disk_usage: Arc::default(),
            clouds: Arc::default(),
            topology: Arc::new(RwLock::new(topology)),
            redaction_policy: Arc::new(RwLock::new(crate::redact::default_policy())),
            // Peer URLs are private mesh routes. They must not inherit a
            // desktop or launchd HTTP proxy that cannot reach the peer LAN.
            client: Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .build()
                .expect("build direct peer HTTP client"),
            native_full_access: false,
            mesh: None,
            direct_keys: Arc::default(),
            archives: Arc::default(),
            peer_auth_token: None,
            seen_requests: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
        }
    }

    pub(crate) fn with_redaction_policy(
        mut self,
        policy: crate::redact::SharedRedactionPolicy,
    ) -> Self {
        self.redaction_policy = policy;
        self
    }

    pub(crate) fn redaction_policy_snapshot(&self) -> crate::redact::CompiledRedactionPolicy {
        self.redaction_policy
            .read()
            .map(|policy| policy.clone())
            .unwrap_or_else(|_| crate::redact::default_policy())
    }

    /// This service instance is mounted only behind the full-access key.
    pub(crate) fn for_native_owner(&self, extra_roots: Vec<PathBuf>) -> Result<Self> {
        let mut service = self.clone();
        service.native_full_access = true;
        service.archives = Arc::new(crate::cloud_transport::routes_from_env());
        if !extra_roots.is_empty() {
            anyhow::ensure!(
                extra_roots.iter().all(|p| p.is_absolute() && p.is_dir()),
                "invalid GrepMesh owner root"
            );
            // Only the authenticated clone sees these paths. Keep the shared index and watches narrow.
            service.local.root_paths.insert("owner".into(), extra_roots);
            service.local.exclude_globs.extend(
                ["proc/**", "sys/**", "dev/**", "run/**", "var/cache/**"].map(str::to_owned),
            );
        }
        // Existing direct peers can use mesh-core HTTP until they advertise via meshd.
        if let Some(raw) = std::env::var_os("GREPMESH_DIRECT_READERS") {
            let routes: BTreeMap<String, [String; 2]> =
                serde_json::from_str(&raw.to_string_lossy())?;
            let mut topology = self
                .topology
                .read()
                .map_err(|_| anyhow!("topology lock"))?
                .clone();
            for (host_id, [url, variable]) in routes {
                let endpoint = reqwest::Url::parse(&url)?;
                anyhow::ensure!(
                    endpoint.scheme() == "http"
                        && endpoint.host_str() == Some("127.0.0.1")
                        && endpoint.port().is_some()
                        && endpoint.username().is_empty()
                        && endpoint.password().is_none()
                        && endpoint.query().is_none()
                        && endpoint.fragment().is_none()
                        && endpoint.path().starts_with("/mcp")
                        && variable.starts_with("GREPMESH_OWNER_"),
                    "invalid pinned peer"
                );
                let key = std::env::var(variable)?;
                anyhow::ensure!(key.len() >= 32, "invalid pinned peer key");
                Arc::make_mut(&mut service.direct_keys).insert(url.clone(), key);
                topology.peers.retain(|p| p.host_id != host_id);
                topology.peers.push(crate::topology::PeerConfig {
                    host_id,
                    local_url: url.clone(),
                    routable_url: url,
                    gptadmin_proxy_url: None,
                    gptadmin_relay_url: None,
                });
            }
            service.topology = Arc::new(RwLock::new(topology));
        }
        Ok(service)
    }

    pub fn with_cloud_contents(
        mut self,
        config: crate::cloud_contents::CloudContentsConfig,
    ) -> Self {
        let mut taken = self.live_host_ids();
        taken.extend(self.archives.keys().cloned());
        self.clouds =
            Arc::new(config.without_names(|name| taken.iter().any(|machine| machine == name)));
        self
    }

    pub fn with_peer_auth_token(mut self, token: Option<String>) -> Self {
        self.peer_auth_token = token.filter(|value| !value.trim().is_empty());
        self
    }

    pub fn replace_topology(&self, topology: Topology) {
        if let Ok(mut current) = self.topology.write() {
            *current = topology;
        }
    }

    fn known_host_ids(&self) -> Vec<String> {
        let mut hosts = self.live_host_ids();
        hosts.extend(self.archives.keys().cloned());
        hosts.extend(self.clouds.hosts());
        hosts
    }

    fn is_cloud(&self, host: &str) -> bool {
        self.clouds.disks_of(host).next().is_some()
    }

    /// Roots such as `yadisk:/documents` name their host themselves.
    fn hosts_or_clouds(&self, hosts: Option<HostsInput>, roots: &[String]) -> Option<HostsInput> {
        let clouds = crate::cloud_contents::peer::hosts_of_roots(&self.clouds, roots);
        match means_every_host(&hosts) && !clouds.is_empty() {
            true => Some(HostsInput::Many(clouds)),
            false => hosts,
        }
    }

    /// Hosts with their own files. A call too short or too specific for an
    /// archive of old copies reaches one only when the caller names it.
    fn live_host_ids(&self) -> Vec<String> {
        self.topology
            .read()
            .map(|topology| topology.known_host_ids().collect())
            .unwrap_or_else(|_| vec![self.local.host_id.clone()])
    }

    fn hosts_for_short_call(&self, hosts: &Option<HostsInput>) -> Vec<String> {
        if means_every_host(hosts) {
            self.live_host_ids()
        } else {
            self.known_host_ids()
        }
    }

    /// Answers from cloud storage and may take up to a minute.
    pub(crate) fn is_archive(&self, host: &str) -> bool {
        self.archives.contains_key(host) || self.is_cloud(host)
    }

    /// Resolve a user-facing search target once, before `SearchJobs` fans it
    /// out. This deliberately does not claim a request id: every background
    /// host call receives its own id and still uses the normal peer path.
    pub fn resolve_search_hosts(&self, args: &SearchArgs) -> Result<Vec<String>> {
        let normalized = normalize_request(
            &self.local.host_id,
            self.known_host_ids(),
            self.hosts_or_clouds(args.hosts.clone(), &args.roots),
            None,
            None,
            None,
        )?;
        Ok(unique_hosts(&normalized.hosts))
    }

    fn peer_config(&self, host_id: &str) -> Option<crate::topology::PeerConfig> {
        if let Some(route) = self.archives.get(host_id) {
            return Some(route.as_peer(host_id));
        }
        if self.is_cloud(host_id) {
            return Some(crate::cloud_contents::peer::as_peer(host_id));
        }
        self.topology
            .read()
            .ok()
            .and_then(|topology| topology.peer(host_id).cloned())
    }

    fn claim_request(&self, request_id: &str) -> Result<()> {
        let mut seen = self
            .seen_requests
            .lock()
            .map_err(|_| anyhow!("request deduplication lock poisoned"))?;
        let now = Instant::now();
        seen.retain(|_, first_seen| now.duration_since(*first_seen) < Duration::from_secs(60));
        if seen.contains_key(request_id) {
            return Err(anyhow!("duplicate request_id {}", request_id));
        }
        if seen.len() >= 4096 {
            if let Some(oldest) = seen
                .iter()
                .min_by_key(|(_, first_seen)| *first_seen)
                .map(|(id, _)| id.clone())
            {
                seen.remove(&oldest);
            }
        }
        seen.insert(request_id.to_string(), now);
        Ok(())
    }

    pub async fn call_search(&self, args: SearchArgs) -> Result<ToolResult> {
        self.call_search_with_overall_timeout(
            args,
            Duration::from_millis(self.local.limits.overall_timeout_ms),
        )
        .await
    }

    /// Background jobs deliberately use their own bounded deadline. The
    /// interactive mesh timeout remains unchanged for ordinary callers.
    pub async fn call_search_with_overall_timeout(
        &self,
        args: SearchArgs,
        overall_timeout: Duration,
    ) -> Result<ToolResult> {
        self.call_search_streaming(args, overall_timeout, None)
            .await
    }

    pub(crate) async fn call_search_streaming(
        &self,
        args: SearchArgs,
        overall_timeout: Duration,
        publish: Option<std::sync::Arc<dyn Fn(Vec<SearchHit>, bool) + Send + Sync>>,
    ) -> Result<ToolResult> {
        let maximum_budget = if publish.is_some() {
            self.local
                .limits
                .search_live_lane_timeout_ms
                .max(self.local.limits.search_index_lane_timeout_ms)
                .max(self.local.limits.search_budget_ms)
        } else {
            self.local.limits.search_budget_ms
        };
        let budget_ms = args.budget_ms.unwrap_or(maximum_budget).min(maximum_budget);
        let explicit_budget = args.budget_ms.is_some();
        let SearchArgs {
            budget_ms: _,
            query,
            rank,
            verbose,
            hosts,
            request_id,
            origin_host,
            hop_count,
            limit,
            context_lines,
            mode,
            path_globs,
            roots,
            filesystem_acl,
        } = args;
        let read_roots = filesystem_acl
            .as_ref()
            .map(|acl| acl.validate_read().map(|roots| roots.to_vec()))
            .transpose()?
            // The owner connection is already authenticated by its bearer
            // key; the remote index still needs explicit read roots.
            // Owner roots bound the default search; "/" is only the fail-open fallback.
            .or_else(|| {
                default_read_roots(
                    self.native_full_access,
                    self.local.root_paths.get("owner").map(Vec::as_slice),
                )
            });
        let hosts = self.hosts_or_clouds(hosts, &roots);
        // Background jobs call each host on its own and wait for the archive;
        // one short call over all hosts would only ever time out on it.
        let normalized = normalize_request(
            &self.local.host_id,
            self.hosts_for_short_call(&hosts),
            hosts,
            request_id,
            origin_host,
            hop_count,
        )?;
        // A single archived host reports completed shards at its reader deadline.
        // Explicit caller budgets and ordinary live searches stay bounded.
        let budget_ms = if !explicit_budget
            && normalized.hosts.len() == 1
            && normalized.hosts.iter().all(|host| self.is_archive(host))
        {
            self.local.limits.cloud_timeout_ms
        } else {
            budget_ms
        };
        let overall_timeout = overall_timeout.min(Duration::from_millis(budget_ms));
        self.claim_request(&normalized.request_id)?;
        let limit = self
            .local
            .limits
            .result_limit(crate::secret_search::asked_results(&query, limit));
        let context_lines = context_lines.unwrap_or(self.local.limits.context_lines);
        // Rank a bounded candidate pool before taking the requested top-k.
        // Exhausted source/deadline budgets remain explicitly truncated/partial.
        let mode = if !rank && matches!(mode, SearchMode::Ranked) {
            SearchMode::Literal
        } else {
            mode
        };
        let candidate_limit = if rank && limit > 0 {
            self.local.limits.max_results.max(limit)
        } else {
            limit
        };
        let (mut results, host_status, partial, mut truncated) = self
            .search_across(
                &normalized,
                &query,
                candidate_limit,
                limit,
                context_lines,
                mode.clone(),
                rank,
                path_globs,
                roots,
                filesystem_acl,
                read_roots,
                overall_timeout,
                publish,
            )
            .await?;
        if rank {
            rank_search_hits(&query, &mode, &mut results);
        } else {
            // Do not accidentally inherit a peer's scores when ranking is disabled.
            for hit in &mut results {
                hit.score = None;
            }
            results.sort_by(|a, b| {
                a.host_id
                    .cmp(&b.host_id)
                    .then(a.path.cmp(&b.path))
                    .then(a.line_number.cmp(&b.line_number))
            });
        }
        results.sort_by_key(|hit| (hit.archive, hit.live_rg));
        results = dedup_hits(results, SearchHit::location);
        truncated |= results.len() > limit;
        results.truncate(limit);
        let request_id = normalized.request_id.clone();
        let origin_host = normalized.origin_host.clone();
        let hop_count = normalized.hop_count;
        let data = render_search_response(
            SearchResponse {
                request_id: request_id.clone(),
                origin_host: origin_host.clone(),
                hop_count,
                host_id: self.local.host_id.clone(),
                partial,
                truncated,
                results,
                host_status: host_status.clone(),
            },
            &[],
            verbose,
        )?;
        Ok(self.wrap_result(
            request_id.clone(),
            origin_host.clone(),
            hop_count,
            partial,
            truncated,
            host_status.clone(),
            data,
        ))
    }

    pub async fn call_find_paths(&self, args: FindPathsArgs) -> Result<ToolResult> {
        self.call_find_paths_scoped(args, None).await
    }

    pub(crate) async fn call_find_paths_scoped(
        &self,
        args: FindPathsArgs,
        filesystem_acl: Option<FilesystemAcl>,
    ) -> Result<ToolResult> {
        let FindPathsArgs {
            query,
            hosts,
            request_id,
            origin_host,
            hop_count,
            limit,
            roots,
        } = args;
        let hosts = self.hosts_or_clouds(hosts, &roots);
        let normalized = normalize_request(
            &self.local.host_id,
            self.hosts_for_short_call(&hosts),
            hosts,
            request_id,
            origin_host,
            hop_count,
        )?;
        self.claim_request(&normalized.request_id)?;
        let limit = self.local.limits.result_limit(limit);
        let (mut results, host_status, partial, mut truncated) = self
            .find_paths_across(&normalized, &query, limit, roots, filesystem_acl)
            .await?;
        let wanted = crate::path_walk::Wanted::new(&query);
        results.sort_by_cached_key(|hit| {
            (
                wanted.place(&hit.path),
                hit.host_id.clone(),
                hit.path.clone(),
            )
        });
        results = dedup_hits(results, |item| {
            (
                item.host_id.clone(),
                item.source_host.clone(),
                item.path.clone(),
                item.line_number,
            )
        });
        truncated |= results.len() > limit;
        results.truncate(limit);
        let request_id = normalized.request_id.clone();
        let origin_host = normalized.origin_host.clone();
        let hop_count = normalized.hop_count;
        let paths = results
            .iter()
            .map(|item| {
                let mut path = json!({
                    "host": item.host_id,
                    "path": item.path,
                    "kind": if item.path.ends_with('/') { "folder" } else { "file" },
                });
                if let Some(source) = &item.source_host {
                    path["source_host"] = json!(source);
                }
                path
            })
            .collect::<Vec<_>>();
        let data = with_search_paths_alias(
            SearchResponse {
                request_id: request_id.clone(),
                origin_host: origin_host.clone(),
                hop_count,
                host_id: self.local.host_id.clone(),
                partial,
                truncated,
                results,
                host_status: host_status.clone(),
            },
            paths,
        )?;
        Ok(self.wrap_result(
            request_id.clone(),
            origin_host.clone(),
            hop_count,
            partial,
            truncated,
            host_status.clone(),
            data,
        ))
    }

    pub async fn call_find_duplicates(&self, args: FindDuplicatesArgs) -> Result<ToolResult> {
        let FindDuplicatesArgs {
            hosts,
            roots,
            paths,
            max_files,
            request_id,
            origin_host,
            hop_count,
        } = args;
        anyhow::ensure!(!roots.is_empty(), "find_duplicates requires explicit roots");
        let normalized = normalize_request(
            &self.local.host_id,
            self.hosts_for_short_call(&hosts),
            hosts,
            request_id,
            origin_host,
            hop_count,
        )?;
        self.claim_request(&normalized.request_id)?;
        let max_files = max_files
            .unwrap_or(100)
            .clamp(2, 250)
            .min(self.local.limits.max_results.max(2));
        let mut files = Vec::new();
        let mut statuses = Vec::new();
        let mut scanned_files = 0usize;
        let mut bytes_hashed = 0u64;
        let mut skipped_oversized = 0usize;
        let mut skipped_unsafe_paths = 0usize;
        let mut partial = false;
        let mut truncated = false;
        for target in unique_hosts(&normalized.hosts) {
            let scan: Result<DuplicateScan> = if target == self.local.host_id {
                self.local
                    .find_duplicates_bounded(max_files, roots.clone(), paths.clone())
                    .await
            } else {
                async {
                    let peer = self
                        .peer_config(&target)
                        .ok_or_else(|| anyhow!("unknown peer {target}"))?;
                    let value = self
                        .call_remote(
                            &peer,
                            "find_duplicates",
                            json!({
                                "hosts": ["local"],
                                "roots": roots.clone(),
                                "paths": paths.clone(),
                                "max_files": max_files,
                                "request_id": normalized.request_id.clone(),
                                "origin_host": normalized.origin_host.clone(),
                                "hop_count": hop_count_for(&self.local.host_id, &target, normalized.hop_count)?,
                            }),
                        )
                        .await
                        .map_err(|error| anyhow!("remote duplicate scan failed: {error}"))?;
                    decode_tool_result::<DuplicateResult>(value).map(|response| DuplicateScan {
                        files: response.files,
                        scanned_files: response.scanned_files,
                        bytes_hashed: response.bytes_hashed,
                        skipped_oversized: response.skipped_oversized,
                        skipped_unsafe_paths: response.skipped_unsafe_paths,
                        partial: response.partial,
                        truncated: response.truncated,
                    })
                }
                .await
            };
            match scan {
                Ok(scan) => {
                    scanned_files += scan.scanned_files;
                    bytes_hashed = bytes_hashed.saturating_add(scan.bytes_hashed);
                    skipped_oversized += scan.skipped_oversized;
                    skipped_unsafe_paths += scan.skipped_unsafe_paths;
                    partial |= scan.partial;
                    truncated |= scan.truncated;
                    files.extend(scan.files);
                    statuses.push(if scan.partial {
                        PerHostStatus::partial(target, "duplicate scan was partial")
                    } else {
                        PerHostStatus::complete(target)
                    });
                }
                Err(error) => {
                    partial = true;
                    statuses.push(PerHostStatus::failed(target, error.to_string()));
                }
            }
        }
        let all_files = files.clone();
        let mut by_hash = BTreeMap::<String, Vec<DuplicateFileHash>>::new();
        for file in files {
            by_hash.entry(file.sha256.clone()).or_default().push(file);
        }
        let mut groups = Vec::new();
        for (sha256, mut files) in by_hash {
            if files.len() < 2 {
                continue;
            }
            files.sort_by(|a, b| a.host_id.cmp(&b.host_id).then(a.path.cmp(&b.path)));
            let total_bytes = files.iter().map(|file| file.size).sum::<u64>();
            let largest = files.iter().map(|file| file.size).max().unwrap_or_default();
            let mut physical = BTreeMap::<String, (u64, u64, usize)>::new();
            let mut physical_known = true;
            for file in &files {
                let (Some(allocated_bytes), Some(physical_file_id), Some(hard_link_count)) = (
                    file.allocated_bytes,
                    file.physical_file_id.as_ref(),
                    file.hard_link_count,
                ) else {
                    physical_known = false;
                    continue;
                };
                let key = format!("{}:{}", file.host_id, physical_file_id);
                let entry = physical
                    .entry(key)
                    .or_insert((allocated_bytes, hard_link_count, 0));
                entry.2 += 1;
            }
            let external_link_bytes = physical
                .values()
                .filter(|(_, links, paths)| *links > *paths as u64)
                .map(|(bytes, _, _)| *bytes)
                .sum::<u64>();
            let physical_reclaimable_bytes = if physical_known {
                let allocated = physical.values().map(|(bytes, _, _)| *bytes).sum::<u64>();
                let retained = if external_link_bytes > 0 {
                    external_link_bytes
                } else {
                    physical
                        .values()
                        .map(|(bytes, _, _)| *bytes)
                        .max()
                        .unwrap_or_default()
                };
                Some(allocated.saturating_sub(retained))
            } else {
                None
            };
            groups.push(DuplicateGroup {
                sha256,
                files,
                logical_duplicate_bytes: total_bytes.saturating_sub(largest),
                physical_reclaimable_bytes,
            });
        }
        groups.sort_by(|a, b| {
            b.physical_reclaimable_bytes
                .unwrap_or_default()
                .cmp(&a.physical_reclaimable_bytes.unwrap_or_default())
                .then(a.sha256.cmp(&b.sha256))
        });
        let data = serde_json::to_value(DuplicateResult {
            groups,
            files: all_files,
            scanned_files,
            bytes_hashed,
            skipped_oversized,
            skipped_unsafe_paths,
            partial,
            truncated,
            host_status: statuses.clone(),
        })?;
        Ok(self.wrap_result(
            normalized.request_id.clone(),
            normalized.origin_host.clone(),
            normalized.hop_count,
            partial,
            truncated,
            statuses,
            data,
        ))
    }

    pub async fn call_read_text(&self, args: ReadTextArgs) -> Result<ToolResult> {
        let policy = self.redaction_policy_snapshot();
        let redaction = policy.mcp_masks().then_some(&policy);
        self.call_read_text_with_redaction(args, redaction).await
    }

    pub(crate) async fn call_read_text_with_redaction(
        &self,
        args: ReadTextArgs,
        redaction: Option<&crate::redact::CompiledRedactionPolicy>,
    ) -> Result<ToolResult> {
        let ReadTextArgs {
            host,
            source_host,
            path,
            start_line,
            end_line,
            request_id,
            origin_host,
            hop_count,
            filesystem_acl,
        } = args;
        if let Some(acl) = filesystem_acl.as_ref() {
            acl.validate_read()?;
            if !acl.allows_path(&path) {
                anyhow::bail!("filesystem ACL denies this document path")
            }
        }
        let normalized = normalize_request(
            &self.local.host_id,
            self.known_host_ids(),
            Some(HostsInput::One(host.clone())),
            request_id,
            origin_host,
            hop_count,
        )?;
        self.claim_request(&normalized.request_id)?;
        let target = normalized
            .hosts
            .first()
            .cloned()
            .unwrap_or_else(|| self.local.host_id.clone());
        if target != self.local.host_id
            && filesystem_acl.is_none()
            && !self.native_full_access
            && !self.is_cloud(&target)
        {
            anyhow::bail!("remote read requires GrepMesh permission")
        }
        let response = if target == self.local.host_id {
            anyhow::ensure!(
                source_host
                    .as_deref()
                    .is_none_or(|source| source == self.local.host_id),
                "local read source host mismatch"
            );
            let read_roots = filesystem_acl
                .as_ref()
                .map(FilesystemAcl::validate_read)
                .transpose()?;
            let chunks = self
                .local
                .read_text_with_acl_roots(&path, start_line, end_line, read_roots, redaction)?;
            ReadResponse {
                source_host: source_host.clone(),
                request_id: normalized.request_id.clone(),
                origin_host: normalized.origin_host.clone(),
                hop_count: normalized.hop_count,
                host_id: self.local.host_id.clone(),
                target_host_id: self.local.host_id.clone(),
                partial: false,
                truncated: false,
                path: path.display().to_string(),
                start_line: start_line.unwrap_or(1),
                end_line: end_line.unwrap_or(usize::MAX),
                chunks,
                host_status: vec![PerHostStatus::complete(self.local.host_id.clone())],
            }
        } else {
            let peer = self
                .peer_config(&target)
                .ok_or_else(|| anyhow!("unknown peer {}", target))?;
            let value = self
                .call_remote(
                    &peer,
                    "read_text",
                    json!({
                        "host": "local",
                        "path": path,
                        "source_host": source_host,
                        "start_line": start_line,
                        "end_line": end_line,
                        "request_id": normalized.request_id.clone(),
                        "origin_host": normalized.origin_host.clone(),
                        "hop_count": 1u8,
                        "filesystem_acl": filesystem_acl,
                    }),
                )
                .await?;
            let mut response = decode_tool_result::<ReadResponse>(value)?;
            anyhow::ensure!(
                response.host_id == target
                    && response.target_host_id == target
                    && response
                        .host_status
                        .iter()
                        .all(|status| status.host_id == target),
                "remote reader identity mismatch"
            );
            anyhow::ensure!(
                response.path == path.to_string_lossy()
                    && source_host
                        .as_deref()
                        .is_none_or(|source| response.source_host.as_deref() == Some(source)),
                "remote reader returned a different source document"
            );
            normalize_host_statuses(&mut response.host_status, response.partial);
            response.host_id = self.local.host_id.clone();
            response.target_host_id = target.clone();
            response
        };
        let host_status = response.host_status.clone();
        let request_id = normalized.request_id.clone();
        let origin_host = normalized.origin_host.clone();
        let hop_count = normalized.hop_count;
        Ok(self.wrap_result(
            request_id,
            origin_host,
            hop_count,
            response.partial,
            response.truncated,
            host_status,
            json!(response),
        ))
    }

    pub async fn call_list_locations(&self, args: ListLocationsArgs) -> Result<ToolResult> {
        let normalized = normalize_request(
            &self.local.host_id,
            self.known_host_ids(),
            args.hosts,
            args.request_id,
            args.origin_host,
            args.hop_count,
        )?;
        self.claim_request(&normalized.request_id)?;
        let mut locations = Vec::new();
        let mut host_status = Vec::new();
        let mut partial = false;
        for target in unique_hosts(&normalized.hosts) {
            if target == self.local.host_id {
                locations.extend(self.local.list_locations());
                host_status.push(PerHostStatus::complete(target));
                continue;
            }
            let result = async {
                let peer = self
                    .peer_config(&target)
                    .ok_or_else(|| anyhow!("unknown peer {}", target))?;
                let value = self
                    .call_remote(
                        &peer,
                        "list_locations",
                        json!({
                            "hosts": ["local"],
                            "request_id": normalized.request_id,
                            "origin_host": normalized.origin_host,
                            "hop_count": 1u8,
                        }),
                    )
                    .await?;
                let mut response = decode_tool_result::<BrowseResponse<Location>>(value)?;
                normalize_host_statuses(&mut response.host_status, response.partial);
                Ok::<_, anyhow::Error>(response)
            }
            .await;
            match result {
                Ok(response) => {
                    locations.extend(response.items);
                    if response.host_status.is_empty() {
                        host_status.push(if response.partial {
                            PerHostStatus::partial(target, "remote response was partial")
                        } else {
                            PerHostStatus::complete(target)
                        });
                    } else {
                        host_status.extend(
                            response
                                .host_status
                                .into_iter()
                                .map(|status| status.normalize_legacy(response.partial)),
                        );
                    }
                    partial |= response.partial;
                }
                Err(err) => {
                    partial = true;
                    host_status.push(PerHostStatus::failed(target, err.to_string()));
                }
            }
        }
        locations.sort_by(|a, b| a.host.cmp(&b.host).then(a.path.cmp(&b.path)));
        let response = BrowseResponse {
            request_id: normalized.request_id.clone(),
            origin_host: normalized.origin_host.clone(),
            hop_count: normalized.hop_count,
            host_id: self.local.host_id.clone(),
            target_host_id: self.local.host_id.clone(),
            partial,
            truncated: false,
            host_status: host_status.clone(),
            items: locations,
        };
        Ok(self.wrap_result(
            normalized.request_id,
            normalized.origin_host,
            normalized.hop_count,
            partial,
            false,
            host_status,
            browse_data(response, "locations")?,
        ))
    }

    pub async fn call_list_directory(&self, args: ListDirectoryArgs) -> Result<ToolResult> {
        let normalized = normalize_request(
            &self.local.host_id,
            self.known_host_ids(),
            Some(HostsInput::One(args.host.clone())),
            args.request_id,
            args.origin_host,
            args.hop_count,
        )?;
        self.claim_request(&normalized.request_id)?;
        let target = normalized
            .hosts
            .first()
            .cloned()
            .unwrap_or_else(|| self.local.host_id.clone());
        let response = if target == self.local.host_id {
            BrowseResponse {
                request_id: normalized.request_id.clone(),
                origin_host: normalized.origin_host.clone(),
                hop_count: normalized.hop_count,
                host_id: self.local.host_id.clone(),
                target_host_id: self.local.host_id.clone(),
                partial: false,
                truncated: false,
                host_status: vec![PerHostStatus::complete(self.local.host_id.clone())],
                items: self.local.list_directory(&args.path)?,
            }
        } else {
            let peer = self
                .peer_config(&target)
                .ok_or_else(|| anyhow!("unknown peer {}", target))?;
            let value = self
                .call_remote(
                    &peer,
                    "list_directory",
                    json!({
                        "host": "local",
                        "path": args.path,
                        "request_id": normalized.request_id,
                        "origin_host": normalized.origin_host,
                        "hop_count": 1u8,
                    }),
                )
                .await?;
            let mut response = decode_tool_result::<BrowseResponse<DirectoryEntry>>(value)?;
            normalize_host_statuses(&mut response.host_status, response.partial);
            response.host_id = self.local.host_id.clone();
            response.target_host_id = target;
            response
        };
        let host_status = response.host_status.clone();
        Ok(self.wrap_result(
            normalized.request_id,
            normalized.origin_host,
            normalized.hop_count,
            response.partial,
            response.truncated,
            host_status,
            browse_data(response, "entries")?,
        ))
    }

    pub async fn call_status(&self, args: StatusArgs) -> Result<ToolResult> {
        let StatusArgs {
            hosts,
            request_id,
            origin_host,
            hop_count,
        } = args;
        let normalized = normalize_request(
            &self.local.host_id,
            self.known_host_ids(),
            hosts,
            request_id,
            origin_host,
            hop_count,
        )?;
        self.claim_request(&normalized.request_id)?;
        let local = self.local.status()?;
        let mut nodes = vec![local.clone()];
        let mut host_status = vec![PerHostStatus::complete(self.local.host_id.clone())];
        let mut partial = false;

        if normalized.hop_count == 0 {
            for target in normalized
                .hosts
                .iter()
                .filter(|host| *host != &self.local.host_id)
            {
                match self.remote_status(target, &normalized).await {
                    Ok(response) => {
                        host_status.extend(response.host_status);
                        if response.nodes.is_empty() {
                            nodes.push(response.local);
                        } else {
                            nodes.extend(response.nodes);
                        }
                    }
                    Err(err) => {
                        partial = true;
                        host_status.push(PerHostStatus::failed(target.clone(), err.to_string()));
                    }
                }
            }
        }
        nodes.sort_by(|a, b| a.host_id.cmp(&b.host_id));
        nodes.dedup_by(|a, b| a.host_id == b.host_id);

        let request_id = normalized.request_id.clone();
        let origin_host = normalized.origin_host.clone();
        let hop_count = normalized.hop_count;
        Ok(self.wrap_result(
            request_id.clone(),
            origin_host.clone(),
            hop_count,
            partial,
            false,
            host_status.clone(),
            json!(StatusResponse {
                request_id,
                origin_host,
                hop_count,
                host_id: self.local.host_id.clone(),
                partial,
                host_status,
                local,
                nodes,
                topology: self
                    .topology
                    .read()
                    .map(|topology| topology.status())
                    .unwrap_or_default(),
            }),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn search_across(
        &self,
        normalized: &NormalizedRequest,
        query: &str,
        candidate_limit: usize,
        limit: usize,
        context_lines: usize,
        mode: SearchMode,
        rank: bool,
        path_globs: Vec<String>,
        roots: Vec<String>,
        filesystem_acl: Option<FilesystemAcl>,
        read_roots: Option<Vec<String>>,
        overall_timeout: Duration,
        publish: Option<std::sync::Arc<dyn Fn(Vec<SearchHit>, bool) + Send + Sync>>,
    ) -> Result<(Vec<SearchHit>, Vec<PerHostStatus>, bool, bool)> {
        // Every machine hands over what it has before the whole search ends.
        let deadline =
            tokio::time::Instant::now() + crate::peer_poll::hand_over_after(overall_timeout);
        let mut futures = Vec::new();
        for target in unique_hosts(&normalized.hosts) {
            let service = self.clone();
            let target_for_error = target.clone();
            let request_id = normalized.request_id.clone();
            let origin_host = normalized.origin_host.clone();
            let query = query.to_string();
            let mode = mode.clone();
            let path_globs = path_globs.clone();
            let roots = roots.clone();
            let filesystem_acl = filesystem_acl.clone();
            let read_roots = read_roots.clone();
            let publish = publish.clone();
            let hop_count = hop_count_for(&service.local.host_id, &target, normalized.hop_count)?;
            futures.push((target.clone(), async move {
                let result: Result<(Vec<SearchHit>, Vec<PerHostStatus>, bool, bool)> = if target
                    == service.local.host_id
                {
                    let outcome = service
                        .local
                        .search_text_parallel_streaming(
                            &query,
                            candidate_limit,
                            limit,
                            context_lines,
                            mode.clone(),
                            path_globs.clone(),
                            roots.clone(),
                            // Leave time to serialize the host page and return it to the coordinator.
                            overall_timeout - overall_timeout / 10,
                            read_roots.clone(),
                            publish,
                        )
                        .await?;
                    let truncated = outcome.truncated;
                    let partial = outcome.partial;
                    let failed = outcome.failed && outcome.hits.is_empty();
                    Ok((
                        outcome.hits,
                        vec![if failed {
                            PerHostStatus::failed(
                                target.clone(),
                                outcome
                                    .partial_error
                                    .unwrap_or_else(|| "host search failed".to_string()),
                            )
                        } else if partial {
                            PerHostStatus::partial(
                                target.clone(),
                                outcome.partial_error.unwrap_or_else(|| {
                                    "host returned a partial result".to_string()
                                }),
                            )
                        } else {
                            PerHostStatus::complete(target.clone())
                        }],
                        partial,
                        truncated,
                    ))
                } else {
                    if filesystem_acl.is_none()
                        && !service.native_full_access
                        && !service.is_cloud(&target)
                    {
                        return Ok((
                            Vec::new(),
                            vec![PerHostStatus::partial(
                                target.clone(),
                                "remote search requires GrepMesh permission",
                            )],
                            true,
                            false,
                        ));
                    }
                    let peer = service
                        .peer_config(&target)
                        .ok_or_else(|| anyhow!("unknown peer {}", target))?;
                    let question = json!({
                        "query": query,
                        "budget_ms": overall_timeout.as_millis() as u64,
                        "verbose": true,
                        "rank": rank,
                        "hosts": ["local"],
                        "request_id": request_id,
                        "origin_host": origin_host,
                        "hop_count": hop_count,
                        "limit": limit,
                        "context_lines": context_lines,
                        "mode": mode,
                        "path_globs": path_globs,
                        "roots": roots,
                        "filesystem_acl": filesystem_acl,
                        "wait_ms": 1,
                    });
                    let start = {
                        let (service, peer) = (service.clone(), peer.clone());
                        async move {
                            crate::peer_poll::ask_until_answered(
                                deadline,
                                crate::peer_poll::lost_on_the_way,
                                || service.call_remote(&peer, "search_text", question.clone()),
                            )
                            .await
                        }
                    };
                    let mut there =
                        crate::peer_cancel::PeerSearch::begin(service.clone(), peer.clone(), start);
                    let mut data = there.first_page().await?;
                    let from_archive = service.archives.contains_key(&target);
                    let now_ms = crate::index::unix_time_ms();
                    let mut collected = Vec::new();
                    let mut cursor: Option<String> = None;
                    let mut index_done = false;
                    loop {
                        if let Some(rows) = data.get("results").and_then(Value::as_array) {
                            let hits = rows
                                .iter()
                                .filter_map(|row| {
                                    let mut row = row.clone();
                                    if from_archive {
                                        crate::live_or_cloud::annotate_hit(&mut row, now_ms);
                                    }
                                    serde_json::from_value::<SearchHit>(row).ok()
                                })
                                .collect::<Vec<_>>();
                            if let Some(publish) = &publish {
                                publish(hits.clone(), false);
                            }
                            collected.extend(hits);
                        }
                        if !index_done
                            && data.get("index_complete").and_then(Value::as_bool) == Some(true)
                            && data.get("index_results_pending").and_then(Value::as_bool)
                                != Some(true)
                        {
                            index_done = true;
                            if let Some(publish) = &publish {
                                publish(Vec::new(), true);
                            }
                        }
                        if !peer_page_needs_poll(&data) {
                            break;
                        }
                        let job_id = data
                            .get("job_id")
                            .and_then(Value::as_str)
                            .ok_or_else(|| anyhow!("peer search omitted job_id"))?
                            .to_owned();
                        cursor = data
                            .get("cursor")
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                            .or(cursor);
                        if tokio::time::Instant::now() >= deadline {
                            return Ok((
                                collected,
                                vec![PerHostStatus::partial(
                                    target.clone(),
                                    "peer search deadline reached",
                                )],
                                true,
                                false,
                            ));
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        let question = json!({"job_id":job_id,"cursor":cursor});
                        let page = crate::peer_poll::ask_until_answered(
                            deadline,
                            |_| true,
                            || async {
                                service
                                    .call_remote(&peer, "search_status", question.clone())
                                    .await
                                    .and_then(decode_tool_result::<Value>)
                            },
                        )
                        .await;
                        data = match page {
                            Ok(page) => {
                                there.saw(&page);
                                page
                            }
                            Err(error) => {
                                return Ok((
                                    collected,
                                    vec![PerHostStatus::partial(
                                        target.clone(),
                                        format!("peer search polling failed: {error}"),
                                    )],
                                    true,
                                    false,
                                ))
                            }
                        };
                    }
                    let mut response = serde_json::from_value::<SearchResponse<SearchHit>>(data)?;
                    response.results = collected;
                    let remote_status = if response.host_status.is_empty() {
                        vec![if response.partial {
                            PerHostStatus::partial(target.clone(), "remote response was partial")
                        } else {
                            PerHostStatus::complete(target.clone())
                        }]
                    } else {
                        response
                            .host_status
                            .into_iter()
                            .map(|status| status.normalize_legacy(response.partial))
                            .collect()
                    };
                    Ok((
                        response.results,
                        remote_status,
                        response.partial,
                        response.truncated,
                    ))
                };
                match result {
                    Ok(value) => Ok(value),
                    Err(err) => Ok((
                        Vec::new(),
                        vec![PerHostStatus::failed(target_for_error, err.to_string())],
                        true,
                        false,
                    )),
                }
            }));
        }
        self.join_hosts_with_timeout(futures, overall_timeout).await
    }

    async fn find_paths_across(
        &self,
        normalized: &NormalizedRequest,
        query: &str,
        limit: usize,
        roots: Vec<String>,
        filesystem_acl: Option<FilesystemAcl>,
    ) -> Result<(Vec<SearchHit>, Vec<PerHostStatus>, bool, bool)> {
        let mut futures = Vec::new();
        for target in unique_hosts(&normalized.hosts) {
            let service = self.clone();
            let target_for_error = target.clone();
            let request_id = normalized.request_id.clone();
            let origin_host = normalized.origin_host.clone();
            let query = query.to_string();
            let roots = roots.clone();
            let filesystem_acl = filesystem_acl.clone();
            let hop_count = hop_count_for(&service.local.host_id, &target, normalized.hop_count)?;
            futures.push((target.clone(), async move {
                let result: Result<(Vec<SearchHit>, Vec<PerHostStatus>, bool, bool)> = if target
                    == service.local.host_id
                {
                    let roots = if let Some(acl) = &filesystem_acl {
                        let allowed = acl.validate_read()?;
                        let mut narrowed = BTreeSet::new();
                        for root in service.local.selected_ranked_roots(&roots)? {
                            for path in allowed.iter().map(PathBuf::from) {
                                let selected = if root.starts_with(&path) {
                                    &root
                                } else if path.starts_with(&root) {
                                    &path
                                } else {
                                    continue;
                                };
                                if let Ok(canonical) = std::fs::canonicalize(selected) {
                                    if crate::backend::resolves_within(
                                        &canonical,
                                        std::slice::from_ref(&root),
                                    ) && crate::backend::resolves_within(
                                        &canonical,
                                        std::slice::from_ref(&path),
                                    ) {
                                        narrowed.insert(canonical.to_string_lossy().into_owned());
                                    }
                                }
                            }
                        }
                        anyhow::ensure!(
                            !narrowed.is_empty(),
                            "requested directories are outside the delegated read roots"
                        );
                        narrowed.into_iter().collect()
                    } else {
                        roots
                    };
                    let outcome = service
                        .local
                        .find_paths_bounded(&query, limit, roots.clone())
                        .await?;
                    let mut status = if outcome.partial {
                        PerHostStatus::partial(
                            target.clone(),
                            outcome
                                .partial_error
                                .unwrap_or_else(|| "host returned a partial result".to_string()),
                        )
                    } else {
                        PerHostStatus::complete(target.clone())
                    };
                    status.note = outcome
                        .truncated
                        .then(|| crate::path_walk::CUT_NOTE.to_owned());
                    Ok((
                        outcome.hits,
                        vec![status],
                        outcome.partial,
                        outcome.truncated,
                    ))
                } else {
                    let peer = service
                        .peer_config(&target)
                        .ok_or_else(|| anyhow!("unknown peer {}", target))?;
                    let value = service
                        .call_remote(
                            &peer,
                            "find_paths",
                            json!({
                                "query": query,
                                "hosts": ["local"],
                                "request_id": request_id,
                                "origin_host": origin_host,
                                "hop_count": hop_count,
                                "limit": limit,
                                "roots": roots,
                                "filesystem_acl": filesystem_acl,
                            }),
                        )
                        .await?;
                    let response = decode_tool_result::<SearchResponse<SearchHit>>(value)?;
                    let remote_status = if response.host_status.is_empty() {
                        vec![if response.partial {
                            PerHostStatus::partial(target.clone(), "remote response was partial")
                        } else {
                            PerHostStatus::complete(target.clone())
                        }]
                    } else {
                        response
                            .host_status
                            .into_iter()
                            .map(|status| status.normalize_legacy(response.partial))
                            .collect()
                    };
                    Ok((
                        response.results,
                        remote_status,
                        response.partial,
                        response.truncated,
                    ))
                };
                match result {
                    Ok(value) => Ok(value),
                    Err(err) => Ok((
                        Vec::new(),
                        vec![PerHostStatus::failed(target_for_error, err.to_string())],
                        true,
                        false,
                    )),
                }
            }));
        }
        let archive = normalized.hosts.iter().any(|host| self.is_archive(host));
        self.join_hosts_with_timeout(futures, paths_deadline(&self.local.limits, archive))
            .await
    }

    async fn remote_status(
        &self,
        target: &str,
        normalized: &NormalizedRequest,
    ) -> Result<StatusResponse> {
        let peer = self
            .peer_config(target)
            .ok_or_else(|| anyhow!("unknown peer {}", target))?;
        let value = self
            .call_remote(
                &peer,
                "search_status",
                json!({
                    "hosts": ["local"],
                    "request_id": normalized.request_id,
                    "origin_host": normalized.origin_host,
                    "hop_count": 1u8,
                }),
            )
            .await?;
        let mut response = decode_tool_result::<StatusResponse>(value)?;
        normalize_host_statuses(&mut response.host_status, response.partial);
        Ok(response)
    }

    async fn join_hosts_with_timeout<F>(
        &self,
        futures: Vec<(String, F)>,
        overall_timeout: Duration,
    ) -> Result<(Vec<SearchHit>, Vec<PerHostStatus>, bool, bool)>
    where
        F: std::future::Future<Output = Result<(Vec<SearchHit>, Vec<PerHostStatus>, bool, bool)>>
            + Send,
    {
        let mut pending = FuturesUnordered::new();
        let mut pending_hosts = BTreeSet::new();
        for (host_id, future) in futures {
            pending_hosts.insert(host_id.clone());
            pending.push(async move { (host_id, future.await) });
        }
        let mut merged = Vec::new();
        let mut statuses = Vec::new();
        let mut partial = false;
        let mut truncated = false;
        let deadline = Instant::now() + overall_timeout;
        while !pending_hosts.is_empty() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                partial = true;
                for host_id in pending_hosts {
                    statuses.push(PerHostStatus::partial(
                        host_id,
                        "overall timeout; remaining host was not searched",
                    ));
                }
                break;
            }
            match timeout(remaining, pending.next()).await {
                Ok(Some((host_id, result))) => {
                    pending_hosts.remove(&host_id);
                    match result {
                        Ok((mut items, mut host_status, host_partial, host_truncated)) => {
                            partial |= host_partial || host_status.iter().any(|status| !status.ok);
                            truncated |= host_truncated;
                            merged.append(&mut items);
                            if host_status.is_empty() {
                                host_status.push(if host_partial {
                                    PerHostStatus::partial(
                                        host_id,
                                        "host returned a partial result",
                                    )
                                } else {
                                    PerHostStatus::complete(host_id)
                                });
                            }
                            statuses.append(&mut host_status);
                        }
                        Err(err) => {
                            partial = true;
                            statuses.push(PerHostStatus::failed(host_id, err.to_string()));
                        }
                    }
                }
                Ok(None) => break,
                Err(_) => {
                    partial = true;
                    for host_id in pending_hosts {
                        statuses.push(PerHostStatus::partial(
                            host_id,
                            "overall timeout; remaining host was not searched",
                        ));
                    }
                    break;
                }
            }
        }
        Ok((merged, statuses, partial, truncated))
    }

    pub(crate) async fn call_remote(
        &self,
        peer: &crate::topology::PeerConfig,
        tool: &str,
        arguments: Value,
    ) -> Result<Value> {
        let mut arguments = arguments;
        // Older and metadata-only peers negotiate their own default matching mode.
        if arguments.get("mode").and_then(Value::as_str) == Some("ranked") {
            if let Some(fields) = arguments.as_object_mut() {
                fields.remove("mode");
            }
        }
        if self.is_cloud(&peer.host_id) {
            return crate::cloud_contents::peer::call(
                Arc::clone(&self.clouds),
                &peer.host_id,
                tool,
                arguments,
                self.local.limits.max_response_bytes,
            )
            .await;
        }
        if let Some(id) = peer.routable_url.strip_prefix("meshd://") {
            anyhow::ensure!(self.native_full_access, "remote access denied by GrepMesh");
            return self
                .mesh
                .as_ref()
                .ok_or_else(|| anyhow!("mesh unavailable"))?
                .send(id, json!({"name":tool,"arguments":arguments}))
                .await;
        }
        if let Some(key) = self.direct_keys.get(&peer.routable_url) {
            return PeerTransport {
                peer_auth_token: Some(key),
                ..self.peer_transport()
            }
            .call_remote_direct(&peer.routable_url, tool, arguments)
            .await;
        }
        if let Some(route) = self.archives.get(&peer.host_id) {
            return crate::cloud_transport::call(
                &peer.host_id,
                route,
                tool,
                arguments,
                self.local.limits.max_response_bytes,
                self.local.limits.cloud_timeout_ms,
            )
            .await;
        }
        self.call_remote_direct(&peer.routable_url, tool, arguments)
            .await
    }

    fn peer_transport(&self) -> PeerTransport<'_> {
        PeerTransport {
            client: &self.client,
            peer_auth_token: self.peer_auth_token.as_deref(),
            max_response_bytes: self.local.limits.max_response_bytes,
            peer_timeout_ms: self.local.limits.peer_timeout_ms,
        }
    }
    async fn call_remote_direct(&self, url: &str, tool: &str, arguments: Value) -> Result<Value> {
        self.peer_transport()
            .call_remote_direct(url, tool, arguments)
            .await
    }
    #[cfg(test)]
    fn redacted_outbound_error(error: &reqwest::Error) -> String {
        PeerTransport::redacted_outbound_error(error)
    }

    #[allow(clippy::too_many_arguments)]
    fn wrap_result(
        &self,
        request_id: String,
        origin_host: String,
        hop_count: u8,
        partial: bool,
        truncated: bool,
        host_status: Vec<PerHostStatus>,
        data: Value,
    ) -> ToolResult {
        ToolResult {
            request_id,
            origin_host,
            hop_count,
            host_id: self.local.host_id.clone(),
            partial,
            truncated,
            data,
            host_status,
        }
    }
}

fn unique_hosts(hosts: &[String]) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for host in hosts {
        if seen.insert(host.clone()) {
            out.push(host.clone());
        }
    }
    out
}

fn hop_count_for(local: &str, target: &str, base: u8) -> Result<u8> {
    let hop = if target == local { base } else { base + 1 };
    if hop > 1 {
        Err(anyhow!("hop_count above one is rejected"))
    } else {
        Ok(hop)
    }
}

pub fn decode_tool_result<T: for<'de> Deserialize<'de>>(value: Value) -> Result<T> {
    if value.get("isError").and_then(Value::as_bool) == Some(true) {
        let message = value
            .pointer("/content/0/text")
            .and_then(Value::as_str)
            .unwrap_or("remote tool failed");
        return Err(anyhow!(
            "remote tool error: {}",
            truncate_utf8(message, 500)
        ));
    }
    if let Some(content) = value.get("content").and_then(Value::as_array) {
        if let Some(first) = content.first() {
            if let Some(text) = first.get("text").and_then(Value::as_str) {
                return Ok(serde_json::from_str(text)?);
            }
        }
    }
    Ok(serde_json::from_value(value)?)
}

fn normalize_host_statuses(statuses: &mut [PerHostStatus], response_partial: bool) {
    for status in statuses {
        *status = status.clone().normalize_legacy(response_partial);
    }
}

fn truncate_utf8(value: &str, max_bytes: usize) -> String {
    if value.len() <= max_bytes {
        return value.to_string();
    }
    let mut end = max_bytes.saturating_sub(3).min(value.len());
    while !value.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
    format!("{}...", &value[..end])
}

#[cfg(test)]
mod tests {
    #[test]
    fn default_read_roots_table() {
        use super::*;
        let owner = [PathBuf::from("/Users"), PathBuf::from("/Volumes/data")];
        assert_eq!(default_read_roots(false, Some(&owner)), None);
        assert_eq!(default_read_roots(false, None), None);
        assert_eq!(default_read_roots(true, None), Some(vec!["/".to_owned()]));
        assert_eq!(
            default_read_roots(true, Some(&[])),
            Some(vec!["/".to_owned()])
        );
        assert_eq!(
            default_read_roots(true, Some(&owner)),
            Some(vec!["/Users".to_owned(), "/Volumes/data".to_owned()])
        );
    }

    #[test]
    fn default_read_roots_keeps_single_owner_root_and_never_widens_to_filesystem_root() {
        use super::*;
        let owner = [PathBuf::from("/Users/owner")];
        assert_eq!(
            default_read_roots(true, Some(&owner)),
            Some(vec!["/Users/owner".to_owned()])
        );
        assert_ne!(
            default_read_roots(true, Some(&owner)),
            Some(vec!["/".to_owned()])
        );
    }

    #[test]
    fn native_owner_can_select_unindexed_directories_but_not_build_caches() {
        use super::*;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("project");
        let other = temp.path().join("documents");
        let cache = other.join("target/debug");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir_all(&cache).unwrap();
        let service = MeshService::new(
            LocalBackend::new("test", &root, Default::default()),
            Topology::new("test", vec![]),
        );
        let owner = service
            .for_native_owner(vec![temp.path().to_owned()])
            .unwrap();
        let select = |s: &MeshService, p: &std::path::Path| {
            s.local.selected_ranked_roots(&[p.display().to_string()])
        };
        assert!(select(&service, &other).is_err());
        assert!(select(&owner, &other).is_ok());
        assert!(select(&owner, &cache).is_err());
        assert!(select(&owner, cache.parent().unwrap()).is_err());
        assert!(!owner
            .local
            .selected_ranked_roots(&[])
            .unwrap()
            .contains(&temp.path().to_owned()));
        for dir in [&other, &cache] {
            let file = dir.join("test.txt");
            std::fs::write(&file, "test").unwrap();
            assert_eq!(
                owner
                    .local
                    .read_text_with_acl_roots(&file, None, None, None, None)
                    .is_ok(),
                dir == &other
            );
        }
    }

    #[tokio::test]
    async fn native_owner_search_without_roots_finds_file_under_owner_roots() {
        use super::*;
        let temp = tempfile::tempdir().unwrap();
        let owner_root = temp.path().join("owner");
        let project = owner_root.join("project");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::write(project.join("marker.txt"), "owner-roots-needle-7f3a91").unwrap();
        let local = LocalBackend::new("test", &project, Default::default());
        let service = MeshService::new(local, Topology::new("test", vec![]));
        let mut owner = service.for_native_owner(vec![owner_root.clone()]).unwrap();
        owner.local.limits.search_budget_ms = 10_000;
        let args = serde_json::from_value(
            json!({"query":"owner-roots-needle-7f3a91", "hosts":"test", "verbose":true}),
        )
        .unwrap();
        let result = owner.call_search(args).await.unwrap();
        assert!(
            result.data["results"]
                .as_array()
                .unwrap()
                .iter()
                .any(|hit| hit["text"]
                    .as_str()
                    .is_some_and(|text| text.contains("owner-roots-needle-7f3a91"))),
            "{:?}",
            result.host_status
        );
    }

    #[tokio::test]
    async fn authenticated_owner_can_search_configured_remote_index() {
        use super::*;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("local");
        std::fs::create_dir(&root).unwrap();
        let source_root = temp.path().join("remote");
        let source_path = source_root.join("marker.txt");
        let store =
            crate::remote_index::RemoteIndexStore::open(crate::config::RemoteIndexStoreConfig {
                index_host: "server-44".into(),
                path: temp.path().join("remote.sqlite3"),
                allowed_source_hosts: vec!["server-100".into()],
                allowed_roots: BTreeMap::from([(
                    "server-100".into(),
                    BTreeMap::from([("docs".into(), source_root)]),
                )]),
            })
            .unwrap();
        store
            .upsert(crate::remote_index::RemoteDocument {
                source_host: "server-100".into(),
                root_name: "docs".into(),
                path: source_path,
                size: 12,
                mtime_ns: 1,
                source_read_authorized: true,
                body: "owner needle".into(),
            })
            .unwrap();
        let mut local = LocalBackend::new("server-44", &root, Default::default());
        local.remote_index = Some(store);
        let mut service = MeshService::new(local, Topology::new("server-44", vec![]));
        service.native_full_access = true;
        let args = serde_json::from_value(
            json!({"query":"owner needle", "hosts":"local", "verbose":true}),
        )
        .unwrap();
        let result = service.call_search(args).await.unwrap();
        assert!(
            result.data["results"]
                .as_array()
                .unwrap()
                .iter()
                .any(|hit| hit["text"]
                    .as_str()
                    .is_some_and(|text| text.contains("owner needle"))),
            "{:?}",
            result.host_status
        );
    }

    #[test]
    fn only_a_missing_or_lone_star_means_every_host() {
        use super::{means_every_host, HostsInput};
        let many = |hosts: &[&str]| {
            Some(HostsInput::Many(
                hosts.iter().map(|host| host.to_string()).collect(),
            ))
        };
        for (hosts, every) in [
            (None, true),
            (Some(HostsInput::One("*".into())), true),
            (many(&["*"]), true),
            (Some(HostsInput::One("local".into())), false),
            (many(&["archive"]), false),
            (many(&[]), false),
        ] {
            assert_eq!(means_every_host(&hosts), every, "{hosts:?}");
        }
    }

    #[test]
    fn peer_poll_continues_until_terminal_page_is_drained() {
        use serde_json::json;
        assert!(super::peer_page_needs_poll(&json!({"state":"running"})));
        assert!(super::peer_page_needs_poll(
            &json!({"state":"complete","cursor":"next"})
        ));
        assert!(!super::peer_page_needs_poll(&json!({"state":"complete"})));
    }

    #[test]
    fn remote_tool_error_is_not_decoded_as_json() {
        let error = super::decode_tool_result::<serde_json::Value>(serde_json::json!({
            "isError": true, "content": [{"type": "text", "text": "signed filesystem ACL required"}]
        }))
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "remote tool error: signed filesystem ACL required"
        );
    }

    use super::*;
    use crate::backend::HostSearchState;

    #[tokio::test]
    async fn lossless_body_copy_find_duplicates_returns_hashes_and_measured_reclaimable_bytes_without_deleting(
    ) {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("docs");
        std::fs::create_dir_all(&root).unwrap();
        let first = root.join("first.md");
        let second = root.join("second.md");
        std::fs::write(&first, b"same content").unwrap();
        std::fs::write(&second, b"same content").unwrap();
        let local = LocalBackend {
            host_id: "test".into(),
            root: root.clone(),
            root_paths: BTreeMap::from([("docs".into(), vec![root.clone()])]),
            limits: Default::default(),
            exclude_globs: Vec::new(),
            index: crate::index::IndexManager::disabled(),
            remote_index: None,
        };
        let service = MeshService::new(local, Topology::new("test", vec![]));
        let response = service
            .call_find_duplicates(FindDuplicatesArgs {
                hosts: Some(HostsInput::One("test".into())),
                roots: vec!["docs".into()],
                paths: vec![root],
                max_files: Some(10),
                request_id: None,
                origin_host: None,
                hop_count: None,
            })
            .await
            .unwrap();
        assert_eq!(response.data["groups"].as_array().unwrap().len(), 1);
        assert_eq!(response.data["scanned_files"], 2);
        assert_eq!(response.data["groups"][0]["logical_duplicate_bytes"], 12);
        let physical = response.data["groups"][0]["physical_reclaimable_bytes"].as_u64();
        let allocated = response.data["files"]
            .as_array()
            .unwrap()
            .iter()
            .map(|file| file["allocated_bytes"].as_u64())
            .collect::<Option<Vec<_>>>();
        if let (Some(physical), Some(allocated)) = (physical, allocated) {
            let allocated = allocated.into_iter().sum::<u64>();
            assert!(physical <= allocated);
        } else {
            assert!(cfg!(not(unix)));
        }
        assert!(first.exists() && second.exists());

        let outside = temp.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        let outside_file = outside.join("not-authorized.txt");
        std::fs::write(&outside_file, b"must not be hashed").unwrap();
        let denied = service
            .call_find_duplicates(FindDuplicatesArgs {
                hosts: Some(HostsInput::One("test".into())),
                roots: vec!["docs".into()],
                paths: vec![outside],
                max_files: Some(10),
                request_id: None,
                origin_host: None,
                hop_count: None,
            })
            .await
            .unwrap();
        assert_eq!(denied.partial, true);
        assert_eq!(denied.data["files"].as_array().unwrap().len(), 0);
        assert_eq!(denied.host_status[0].ok, false);
        assert!(outside_file.exists());
    }

    #[tokio::test]
    async fn parallel_search_returns_fresh_file_after_ranked_index_match() {
        let temp = tempfile::tempdir().unwrap();
        let docs = temp.path().join("docs");
        std::fs::create_dir(&docs).unwrap();
        let indexed = docs.join("z-indexed.txt");
        let fresh = docs.join("a-fresh.txt");
        std::fs::write(&indexed, "needle").unwrap();
        let mut local = LocalBackend::new("test", &docs, Default::default());
        local.index = crate::index::IndexManager::cached_test_index(
            &docs,
            temp.path().join("index.sqlite"),
            &[(&indexed, "needle")],
        );
        std::fs::write(&fresh, "needle").unwrap();
        let service = MeshService::new(local, Topology::new("test", vec![]));
        let args = serde_json::from_value(json!({"query":"needle","verbose":true})).unwrap();
        let response = service.call_search(args).await.unwrap();
        let rows = response.data["results"].as_array().unwrap();
        assert_eq!(rows.len(), 2, "{response:?}");
        assert_eq!(rows[0]["path"], indexed.display().to_string());
        assert_eq!(rows[1]["path"], fresh.display().to_string());
        assert_eq!(rows[1]["live_rg"], true);
    }

    #[tokio::test]
    async fn background_deadline_reaches_local_scan_without_extending_interactive_calls() {
        // Focused integration, expected <1s/max5s. Real rg and local files;
        // zero interactive time makes the incorrect deadline reset deterministic.
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(temp.path().join("needle.txt"), "deadline needle\n").unwrap();
        let limits = crate::config::LimitsConfig {
            overall_timeout_ms: 0,
            ..Default::default()
        };
        let local = LocalBackend {
            host_id: "test".into(),
            root: temp.path().into(),
            root_paths: BTreeMap::from([("local".into(), vec![temp.path().into()])]),
            limits,
            exclude_globs: vec![],
            index: crate::index::IndexManager::disabled(),
            remote_index: None,
        };
        let service = MeshService::new(local, Topology::new("test", vec![]));
        let args = || {
            serde_json::from_value::<SearchArgs>(json!({
                "query":"deadline needle", "hosts":["test"], "mode":"literal",
                "max_matches":5, "context_lines":0
            }))
            .unwrap()
        };
        let result = service
            .call_search_with_overall_timeout(args(), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(result.data["partial"], false);
        assert_eq!(result.data["results"].as_array().unwrap().len(), 1);
        let interactive = service.call_search(args()).await.unwrap();
        assert_eq!(interactive.data["partial"], true);
        assert!(interactive.data["results"].as_array().unwrap().is_empty());
    }

    fn hit(host: &str, path: &str, lines: &[(usize, &str)]) -> SearchHit {
        SearchHit {
            score: None,
            host_id: host.into(),
            path: path.into(),
            line_number: lines[0].0,
            context: lines
                .iter()
                .map(|(line_number, text)| crate::backend::MatchLine {
                    line_number: *line_number,
                    text: (*text).into(),
                })
                .collect(),
            text: lines[0].1.into(),
            column: 1,
            ..Default::default()
        }
    }

    fn response(results: Vec<SearchHit>) -> SearchResponse<SearchHit> {
        SearchResponse {
            request_id: "request".into(),
            origin_host: "A".into(),
            hop_count: 0,
            host_id: "A".into(),
            partial: false,
            truncated: false,
            results,
            host_status: vec![],
        }
    }

    #[test]
    fn legacy_peer_status_is_normalized_for_read_browse_and_status_responses() {
        let legacy_status = serde_json::json!({
            "host_id": "B",
            "ok": false,
            "error": "legacy partial response"
        });
        let mut read: ReadResponse = serde_json::from_value(serde_json::json!({
            "request_id": "request",
            "origin_host": "A",
            "hop_count": 1,
            "host_id": "B",
            "target_host_id": "B",
            "partial": true,
            "truncated": false,
            "path": "/tmp/example",
            "start_line": 1,
            "end_line": 1,
            "chunks": [],
            "host_status": [legacy_status.clone()]
        }))
        .unwrap();
        let mut browse: BrowseResponse<DirectoryEntry> =
            serde_json::from_value(serde_json::json!({
                "request_id": "request",
                "origin_host": "A",
                "hop_count": 1,
                "host_id": "B",
                "target_host_id": "B",
                "partial": true,
                "truncated": false,
                "entries": [],
                "host_status": [legacy_status.clone()]
            }))
            .unwrap();
        let mut status: StatusResponse = serde_json::from_value(serde_json::json!({
            "request_id": "request",
            "origin_host": "A",
            "hop_count": 1,
            "host_id": "B",
            "partial": true,
            "host_status": [legacy_status],
            "local": {
                "host_id": "B",
                "root": "/tmp",
                "backend": "rg",
                "file_count": 0
            },
            "nodes": [],
            "topology": {
                "freshness": null,
                "generation": 0,
                "last_refresh_error": null
            }
        }))
        .unwrap();

        normalize_host_statuses(&mut read.host_status, read.partial);
        normalize_host_statuses(&mut browse.host_status, browse.partial);
        normalize_host_statuses(&mut status.host_status, status.partial);

        for statuses in [&read.host_status, &browse.host_status, &status.host_status] {
            assert_eq!(statuses[0].state, Some(HostSearchState::Partial));
        }
    }

    #[test]
    fn compact_results_tell_about_identical_files_only_when_there_are_some() {
        let mut shared = hit("archive", "/main/a.rs", &[(3, "needle")]);
        shared.copies = Some(29);
        shared.copy_paths = vec!["/wt/a.rs".into()];
        let mut single = hit("archive", "/main/b.rs", &[(1, "needle")]);
        single.copies = Some(0);
        let shown = serde_json::to_value(compact_search_results(vec![shared, single], false));
        let shown = shown.unwrap();
        assert_eq!(shown[0]["copies"], 29);
        assert_eq!(shown[0]["copy_paths"], serde_json::json!(["/wt/a.rs"]));
        assert!(shown[1].get("copies").is_none() && shown[1].get("copy_paths").is_none());
    }

    #[test]
    fn search_text_defaults_to_compact_host_path_ranges() {
        let rendered = render_search_response(
            response(vec![
                hit(
                    "B",
                    "/same.rs",
                    &[
                        (204, "line 204"),
                        (205, "line 205"),
                        (206, "line 206"),
                        (207, "line 207"),
                    ],
                ),
                hit("A", "/other.rs", &[(9, "only line")]),
                hit("A", "/same.rs", &[(17, "line 17")]),
                hit("A", "/same.rs", &[(16, "line 16")]),
            ]),
            &[],
            false,
        )
        .unwrap();

        assert_eq!(
            rendered["results"],
            serde_json::json!([
                {"host": "B", "path": "/same.rs", "data": "line 204\nline 205\nline 206\nline 207", "loc": "204-207"},
                {"host": "A", "path": "/other.rs", "data": "only line", "loc": "9"},
                {"host": "A", "path": "/same.rs", "data": "line 16\nline 17", "loc": "16-17"}
            ])
        );
        assert!(rendered.get("matches").is_none());
    }

    #[test]
    fn verbose_search_text_keeps_legacy_raw_results_and_matches_alias() {
        let rendered = render_search_response(
            response(vec![hit("A", "/same.rs", &[(16, "line 16")])]),
            &[],
            true,
        )
        .unwrap();

        assert_eq!(rendered["results"][0]["line_number"], 16);
        assert_eq!(rendered["matches"], rendered["results"]);
        assert!(rendered["results"][0].get("data").is_none());
    }

    #[tokio::test]
    async fn outbound_reqwest_error_summary_is_classified_and_redacted() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "http://127.0.0.1:{}/private-token-must-not-leak",
            listener.local_addr().unwrap().port()
        );
        drop(listener);
        let error = Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(&url)
            .send()
            .await
            .unwrap_err();

        let summary = MeshService::redacted_outbound_error(&error);
        assert!(
            summary.starts_with("send remote request: connect"),
            "{summary}"
        );
        assert!(summary.contains("io_kind=ConnectionRefused"), "{summary}");
        assert!(summary.contains("errno="), "{summary}");
        assert!(!summary.contains("127.0.0.1"), "{summary}");
        assert!(
            !summary.contains("private-token-must-not-leak"),
            "{summary}"
        );
    }

    #[test]
    fn gptadmin_proxy_url_rejects_non_root_path() {
        assert!(validated_loopback_proxy_url("http://127.0.0.1:3126/tunnel").is_err());
        assert!(validated_loopback_proxy_url("http://127.0.0.1:3126/").is_ok());
    }
}

#[cfg(test)]
mod rank_optout_tests {
    use super::*;
    #[test]
    fn rank_is_boolean_opt_out() {
        let defaults: SearchArgs = serde_json::from_value(json!({"query":"needle"})).unwrap();
        assert!(defaults.rank);
        let disabled: SearchArgs =
            serde_json::from_value(json!({"query":"needle","rank":false})).unwrap();
        assert!(!disabled.rank);
        assert!(
            serde_json::from_value::<SearchArgs>(json!({"query":"needle","rank":"false"})).is_err()
        );
    }
    fn fixture(path: &str, score: Option<f64>) -> SearchHit {
        SearchHit {
            score,
            host_id: "test".into(),
            path: path.into(),
            line_number: 1,
            text: "needle".into(),
            ..Default::default()
        }
    }

    #[test]
    fn compact_path_only_match_is_distinct_from_line_one() {
        for score in [None, Some(1.0)] {
            let mut path = fixture("/deleted.txt", score);
            path.line_number = 0;
            path.text = "[path match]".into();
            let rows = compact_search_results(vec![fixture("/deleted.txt", score), path], false);
            assert_eq!(rows.len(), 2);
            assert_eq!((&*rows[0].loc, &*rows[0].data), ("0", "[path match]"));
            assert_eq!(rows[1].loc, "1");
        }
    }

    #[test]
    fn a_path_search_waits_longer_only_for_a_named_archive() {
        let mut limits = crate::config::LimitsConfig {
            overall_timeout_ms: 5_000,
            cloud_timeout_ms: 75_000,
            ..Default::default()
        };
        assert_eq!(paths_deadline(&limits, false).as_millis(), 5_000);
        assert_eq!(paths_deadline(&limits, true).as_millis(), 75_000);
        limits.overall_timeout_ms = 90_000;
        assert_eq!(paths_deadline(&limits, true).as_millis(), 90_000);
    }

    #[test]
    fn compact_results_do_not_merge_distinct_cloud_sources() {
        let first = SearchHit {
            host_id: "cloud".into(),
            source_host: Some("server-100".into()),
            path: "/shared/a".into(),
            line_number: 1,
            text: "first".into(),
            ..Default::default()
        };
        let second = SearchHit {
            source_host: Some("server-88".into()),
            text: "second".into(),
            ..first.clone()
        };
        let result =
            serde_json::to_value(compact_search_results(vec![first, second], false)).unwrap();
        assert_eq!(result.as_array().unwrap().len(), 2);
        assert_eq!(result[0]["source_host"], "server-100");
        assert_eq!(result[0]["host"], "cloud");
        assert_eq!(result[1]["source_host"], "server-88");
        assert_eq!(result[0]["data"], "first");
        assert_eq!(result[1]["data"], "second");
    }
    #[test]
    fn compact_results_keep_index_before_high_scoring_live_hit() {
        let mut live = fixture("/a-fresh", Some(99.0));
        live.live_rg = true;
        let rows = compact_search_results(vec![live, fixture("/z-indexed", Some(1.0))], false);
        assert_eq!(rows[0].path, "/z-indexed");
        assert_eq!(rows[1].path, "/a-fresh");
    }

    #[test]
    fn compact_results_of_several_machines_name_each_and_put_old_copies_last() {
        let other = SearchHit {
            host_id: "other".into(),
            ..fixture("/etc/b.env", None)
        };
        let hits = vec![
            fixture("/etc/a.env.bak-1", None),
            other,
            fixture("/etc/c", None),
        ];
        let rows = serde_json::to_value(compact_search_results(hits, true)).unwrap();
        let shown: Vec<_> = (0..3)
            .map(|at| (rows[at]["host"].as_str(), rows[at]["path"].as_str()))
            .collect();
        assert_eq!(
            shown,
            [
                (Some("other"), Some("/etc/b.env")),
                (Some("test"), Some("/etc/c")),
                (Some("test"), Some("/etc/a.env.bak-1")),
            ]
        );
        assert_eq!(rows[2]["old_copy"], true);
        assert!(rows[0].get("old_copy").is_none());
        let one = compact_search_results(vec![fixture("/etc/c", None)], false);
        assert_eq!(one[0].host, None);
    }

    #[test]
    fn compact_output_keeps_the_order_it_gets() {
        let ranked = compact_search_results(
            vec![fixture("/z.txt", Some(9.0)), fixture("/a.txt", Some(1.0))],
            false,
        );
        assert_eq!(ranked[0].path, "/z.txt");
        let exact = compact_search_results(
            vec![fixture("/a.txt", None), fixture("/z.txt", None)],
            false,
        );
        assert_eq!(exact[0].path, "/a.txt");
        assert!(serde_json::to_value(&exact[0])
            .unwrap()
            .get("score")
            .is_none());
    }
    #[test]
    fn rank_does_not_drop_missing_files_ocr_regex_or_short_queries() {
        for (query, mode) in [
            ("needle", SearchMode::Literal),
            ("needle.*", SearchMode::Regex),
            ("x", SearchMode::Literal),
        ] {
            let mut hits = vec![
                fixture("/not-mounted/deleted-history.txt", None),
                fixture("/not-mounted/scan.pdf", None),
            ];
            rank_search_hits(query, &mode, &mut hits);
            assert_eq!(hits.len(), 2);
            assert!(hits
                .iter()
                .all(|hit| hit.score.is_some_and(|score| score.is_finite())));
        }
    }
}

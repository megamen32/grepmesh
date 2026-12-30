//! A cloud copy is a replacement for one observed version, never for a path
//! forever. The archive is the existing signed, searchable reader.
use crate::{
    cloud_transport,
    index::IndexManager,
    mcp::MeshService,
    standing::{standing, Standing},
};
use anyhow::{Context, Result};
use globset::{Glob, GlobSet, GlobSetBuilder};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    path::Path,
    time::{Duration, SystemTime},
};

const DAY: Duration = Duration::from_secs(86_400);
pub(crate) const MAX_BODY: u64 = 1 << 20;
const PAGE: usize = 128;
const PROBES_PER_PAGE: usize = 8;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct LiveOrCloudConfig {
    /// Name in GREPMESH_CLOUD_SIGNED_ROUTES; no route means no handover.
    pub archive: Option<String>,
    pub recent_days: u32,
    pub cold_days: u32,
    /// Absolute, slash-separated glob patterns. These win over cloud hints.
    pub live_folders: Vec<String>,
    pub cloud_folders: Vec<String>,
}

impl Default for LiveOrCloudConfig {
    fn default() -> Self {
        let strs = |xs: &[&str]| xs.iter().map(|x| (*x).to_owned()).collect();
        Self {
            archive: None,
            recent_days: 7,
            cold_days: 180,
            live_folders: strs(&["**/{notes,settings,.config}/**"]),
            cloud_folders: strs(&[
                "**/{backup,backups,copies,releases,toolchains,target,build,dist,node_modules}/**",
                "**/{.rustup,.cargo,.gradle}/**",
            ]),
        }
    }
}

pub(crate) struct Rule {
    recent: Duration,
    cold: Duration,
    live: GlobSet,
    cloud: GlobSet,
}

fn globs(patterns: &[String]) -> Result<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for pattern in patterns {
        builder.add(Glob::new(pattern)?);
    }
    Ok(builder.build()?)
}

impl Rule {
    pub(crate) fn new(config: &LiveOrCloudConfig) -> Result<Self> {
        anyhow::ensure!(
            config.recent_days <= config.cold_days,
            "live_or_cloud: recent_days exceeds cold_days"
        );
        Ok(Self {
            recent: DAY * config.recent_days,
            cold: DAY * config.cold_days,
            live: globs(&config.live_folders)?,
            cloud: globs(&config.cloud_folders)?,
        })
    }

    fn eligible(&self, file: &File<'_>, now: SystemTime) -> bool {
        let Some(age) = file
            .modified
            .and_then(|mtime| now.duration_since(mtime).ok())
        else {
            return false;
        };
        if age < self.recent || self.live.is_match(file.path) {
            return false;
        }
        if self.cloud.is_match(file.path) || crate::old_copy::is_old_copy(file.path) {
            return true;
        }
        let path = Path::new(file.path);
        let settings = matches!(
            path.extension().and_then(|ext| ext.to_str()),
            Some("ini" | "cfg" | "conf" | "toml" | "yaml" | "yml")
        ) || matches!(
            path.file_stem().and_then(|name| name.to_str()),
            Some("config" | "settings" | "notes")
        );
        !file.checkout
            && !settings
            && standing(file.path, None) != Standing::Service
            && age >= self.cold
    }

    /// The one placement rule: path hints and age only make a version eligible;
    /// searchable evidence must prove the original host, path and bytes.
    fn placement(&self, file: &File<'_>, now: SystemTime, proof: Option<&Proof>) -> Placement {
        if self.eligible(file, now)
            && proof.is_some_and(|p| {
                (
                    p.source_host.as_str(),
                    p.path.as_str(),
                    p.body_sha256.as_str(),
                ) == (file.source_host, file.path, file.hash)
            })
        {
            Placement::CloudOnly
        } else {
            Placement::Live
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Placement {
    Live,
    CloudOnly,
}

struct File<'a> {
    source_host: &'a str,
    path: &'a str,
    hash: &'a str,
    modified: Option<SystemTime>,
    checkout: bool,
}

#[derive(Deserialize)]
struct Proof {
    source_host: String,
    path: String,
    body_sha256: String,
}

pub(crate) struct Handover {
    index: IndexManager,
    host: String,
    archive: String,
    route: cloud_transport::Route,
    rule: Rule,
    scope: String,
}

impl Handover {
    pub(crate) fn for_owner(service: &MeshService) -> Option<Self> {
        let config = &service.local.limits.live_or_cloud;
        let archive = config.archive.as_ref()?;
        let route = service.archives.get(archive)?;
        if !cfg!(unix) || !service.native_full_access || !service.local.index.has_search_index() {
            return None;
        }
        Some(Self {
            index: service.local.index.clone(),
            host: service.local.host_id.clone(),
            archive: archive.clone(),
            route: route.clone(),
            rule: Rule::new(config).ok()?,
            scope: serde_json::to_string(&(1, &service.local.host_id, config, route)).ok()?,
        })
    }

    // One bounded keyset page; deliberately not part of a search or rebuild.
    pub(crate) async fn page(&self, after: &str, now: SystemTime) -> Result<String> {
        let index = self.index.clone();
        let after = after.to_owned();
        let candidates =
            tokio::task::spawn_blocking(move || index.handover_candidates(&after, PAGE)).await??;
        let next = if candidates.len() == PAGE {
            candidates
                .last()
                .context("missing handover cursor")?
                .path
                .clone()
        } else {
            String::new()
        };
        let mut probes = 0;
        for candidate in candidates {
            let path = Path::new(&candidate.path);
            if !self.route.covers(path)
                || candidate.path.contains(['\n', '\r'])
                || candidate.hash.is_empty()
                || candidate.size() > MAX_BODY
            {
                continue;
            }
            let mut file = File {
                source_host: &self.host,
                path: &candidate.path,
                hash: &candidate.hash,
                modified: candidate.modified(),
                checkout: false,
            };
            if !self.rule.eligible(&file, now) {
                continue;
            }
            // The archive stores extracted text for some files. Verify the
            // original bytes too; a matching extracted/truncated body is not enough.
            let check = candidate.clone();
            let (checkout, matching) = tokio::task::spawn_blocking(move || {
                (checkout(Path::new(&check.path)), check.matches_bytes())
            })
            .await?;
            file.checkout = checkout;
            if !matching || !self.rule.eligible(&file, now) {
                continue;
            }
            let cursor = candidate.path.clone();
            let response = cloud_transport::call(
                &self.archive,
                &self.route,
                "read_text",
                json!({
                    // Use the same forwarded read envelope as a normal archive read.
                    "host": "local",
                    "origin_host": self.host,
                    "hop_count": 1,
                    "path": candidate.path,
                    "source_host": self.host,
                    // Metadata after the reader verifies the body; transfer no file text.
                    "start_line": 100_000_000,
                    "end_line": 100_000_000,
                }),
                4096,
                30_000,
            )
            .await;
            let proof = response
                .and_then(crate::mcp::decode_tool_result::<Proof>)
                .ok();
            if self.rule.placement(&file, now, proof.as_ref()) == Placement::CloudOnly {
                let index = self.index.clone();
                let scope = self.scope.clone();
                tokio::task::spawn_blocking(move || index.retire_to_archive(&candidate, &scope))
                    .await??;
            }
            probes += 1;
            if probes == PROBES_PER_PAGE {
                return Ok(cursor);
            }
        }
        Ok(next)
    }
}

// Checkout discovery is an observation, not an age/placement decision. A
// checkout with a .git file (worktree) gets the same protection as a .git dir.
fn checkout(path: &Path) -> bool {
    path.ancestors()
        .skip(1)
        .any(|p| p.join(".git").try_exists().unwrap_or(true))
}

pub(crate) async fn start(index: IndexManager, handover: Option<Handover>) -> Result<()> {
    let scope = handover.as_ref().map(|worker| worker.scope.clone());
    tokio::task::spawn_blocking(move || index.reset_handover(scope.as_deref())).await??;
    if let Some(worker) = handover {
        tokio::spawn(async move {
            let mut cursor = String::new();
            loop {
                // Yield to ordinary search, events and rebuilds. Only one
                // reader request can be outstanding, with no pending queue.
                tokio::time::sleep(Duration::from_secs(30)).await;
                match worker.page(&cursor, SystemTime::now()).await {
                    Ok(next) => cursor = next,
                    Err(error) => tracing::warn!(%error, "archive handover page deferred"),
                }
            }
        });
    }
    Ok(())
}

/// Attach provenance at the trusted archive transport, not from a host name
/// convention or from the remote hit's own claim to be an archive.
pub(crate) fn annotate_hit(hit: &mut Value, now_ms: u64) {
    if let Some(fields) = hit.as_object_mut() {
        fields.insert("archive".into(), json!(true));
        let age = fields
            .get("snapshot_at")
            .and_then(Value::as_f64)
            .filter(|seconds| (0.0..=(now_ms as f64 / 1000.0)).contains(seconds))
            .map(|seconds| now_ms.saturating_sub((seconds * 1000.0) as u64));
        fields.insert("archive_age_ms".into(), json!(age));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::UNIX_EPOCH;

    #[test]
    fn only_a_quiet_unprotected_file_with_exact_proof_leaves_live() {
        let mut config = LiveOrCloudConfig::default();
        config.live_folders.push("**/backups/keep/**".into());
        let rule = Rule::new(&config).unwrap();
        let now = UNIX_EPOCH + DAY * 300;
        for (path, days, checkout, proof_path, proof_hash, proof_host, expected) in [
            (
                "/a/backups/x.txt",
                Some(8),
                false,
                None,
                "sha",
                "host",
                Placement::CloudOnly,
            ),
            (
                "/a/backups/x.txt",
                Some(3),
                false,
                None,
                "sha",
                "host",
                Placement::Live,
            ),
            (
                "/a/backups/x.txt",
                None,
                false,
                None,
                "sha",
                "host",
                Placement::Live,
            ),
            (
                "/a/backups/keep/x.txt",
                Some(220),
                false,
                None,
                "sha",
                "host",
                Placement::Live,
            ),
            (
                "/a/backups/x.txt",
                Some(8),
                false,
                Some("/other/x.txt"),
                "sha",
                "host",
                Placement::Live,
            ),
            (
                "/a/backups/x.txt",
                Some(8),
                false,
                None,
                "different",
                "host",
                Placement::Live,
            ),
            (
                "/a/backups/x.txt",
                Some(8),
                false,
                None,
                "sha",
                "other-host",
                Placement::Live,
            ),
            (
                "/a/work/x.rs",
                Some(220),
                true,
                None,
                "sha",
                "host",
                Placement::Live,
            ),
            (
                "/a/notes/x.md",
                Some(220),
                false,
                None,
                "sha",
                "host",
                Placement::Live,
            ),
            (
                "/a/state.jsonl",
                Some(220),
                false,
                None,
                "sha",
                "host",
                Placement::Live,
            ),
            (
                "/a/app/settings.json",
                Some(220),
                false,
                None,
                "sha",
                "host",
                Placement::Live,
            ),
            (
                "/a/misc/x.txt",
                Some(220),
                false,
                None,
                "sha",
                "host",
                Placement::CloudOnly,
            ),
            (
                "/a/misc/x.txt",
                Some(100),
                false,
                None,
                "sha",
                "host",
                Placement::Live,
            ),
        ] {
            let file = File {
                source_host: "host",
                path,
                hash: "sha",
                modified: days.map(|days| now - DAY * days),
                checkout,
            };
            let proof = Proof {
                source_host: proof_host.into(),
                path: proof_path.unwrap_or(path).into(),
                body_sha256: proof_hash.into(),
            };
            assert_eq!(rule.placement(&file, now, Some(&proof)), expected, "{path}");
            assert_eq!(rule.placement(&file, now, None), Placement::Live, "{path}");
        }
    }

    #[test]
    fn archive_age_is_snapshot_age_or_unknown() {
        for (mtime, age) in [
            (json!(0.004), json!(6)),
            (json!(0.011), Value::Null),
            (Value::Null, Value::Null),
        ] {
            let mut hit = json!({"snapshot_at": mtime});
            annotate_hit(&mut hit, 10);
            assert_eq!(hit["archive"], true);
            assert_eq!(hit["archive_age_ms"], age);
        }
    }
}

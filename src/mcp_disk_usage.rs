use super::*;
use crate::disk_usage::{
    copies::{self, Probe},
    tool::{answer, Question},
};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Deserialize)]
pub struct DiskUsageArgs {
    pub host: String,
    #[serde(flatten)]
    pub question: Question,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub origin_host: Option<String>,
    #[serde(default)]
    pub hop_count: Option<u8>,
}

#[derive(Debug, PartialEq, Eq)]
enum DiskUsageRoute<'a> {
    Local { now: i64 },
    Peer(&'a str),
}

fn disk_usage_route<'a>(local: &str, target: &'a str, now: i64) -> DiskUsageRoute<'a> {
    if target == local {
        DiskUsageRoute::Local { now }
    } else {
        DiskUsageRoute::Peer(target)
    }
}

#[derive(Debug, PartialEq, Eq)]
enum CopyRoute {
    Compare,
    LocalProbe,
    Invalid,
}

fn copy_route(has_stage: bool, hop: u8) -> CopyRoute {
    match (has_stage, hop) {
        (false, 0) => CopyRoute::Compare,
        (true, 1) => CopyRoute::LocalProbe,
        _ => CopyRoute::Invalid,
    }
}

fn copy_stage_request_id(request: &str, stage: &copies::Stage) -> String {
    let name = match stage {
        copies::Stage::Sizes => "sizes",
        copies::Stage::Ends { .. } => "ends",
        copies::Stage::Full { .. } => "full",
    };
    format!("{request}/copies/{name}")
}

#[derive(Debug, PartialEq, Eq)]
enum DiskUsagePlan {
    Wildcard(Vec<String>),
    Named {
        known_hosts: Vec<String>,
        target: String,
    },
}

fn disk_usage_plan(host: &str, live_hosts: Vec<String>, known_hosts: Vec<String>) -> DiskUsagePlan {
    if host == "*" {
        DiskUsagePlan::Wildcard(live_hosts)
    } else {
        DiskUsagePlan::Named {
            known_hosts,
            target: host.to_owned(),
        }
    }
}

impl MeshService {
    pub fn with_disk_usage(mut self, config: crate::disk_usage::DiskUsageConfig) -> Self {
        self.disk_usage = Arc::new(config);
        self
    }

    async fn disk_usage_for_target(
        &self,
        target: &str,
        question: &Question,
        original: &Value,
        request_id: &str,
        origin_host: &str,
    ) -> Result<Value> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_secs() as i64);
        match disk_usage_route(&self.local.host_id, target, now) {
            DiskUsageRoute::Local { now } => {
                let config = self.disk_usage.clone();
                let question = question.clone();
                tokio::task::spawn_blocking(move || answer(&config, &question, now)).await?
            }
            DiskUsageRoute::Peer(target) => {
                let peer = self
                    .peer_config(target)
                    .ok_or_else(|| anyhow!("unknown peer {target}"))?;
                let mut forwarded = original.clone();
                forwarded["host"] = json!("local");
                forwarded["request_id"] = json!(request_id);
                forwarded["origin_host"] = json!(origin_host);
                forwarded["hop_count"] = json!(1);
                decode_tool_result(self.call_remote(&peer, "disk_usage", forwarded).await?)
                    .map(Value::Object)
            }
        }
    }

    async fn compare_copies(
        &self,
        targets: Vec<String>,
        question: &Question,
        original: &Value,
        request_id: &str,
        origin_host: &str,
    ) -> copies::Comparison {
        let limit = question.limit.unwrap_or(15).clamp(1, 500);
        copies::compare(limit, 64 * 1024, |stage| {
            let targets = targets.clone();
            let original = original.clone();
            let question = question.clone();
            let request_id = copy_stage_request_id(request_id, &stage);
            let origin_host = origin_host.to_owned();
            async move {
                let mut answers = Vec::with_capacity(targets.len());
                for target in targets {
                    let mut staged = question.clone();
                    staged.copy_stage = Some(stage.clone());
                    let mut forwarded = original.clone();
                    forwarded["copy_stage"] = serde_json::to_value(&stage)
                        .unwrap_or_else(|_| serde_json::json!({"stage": "sizes"}));
                    let result = self
                        .disk_usage_for_target(
                            &target,
                            &staged,
                            &forwarded,
                            &request_id,
                            &origin_host,
                        )
                        .await
                        .and_then(|value| {
                            serde_json::from_value::<Probe>(
                                value
                                    .get("copy_probe")
                                    .cloned()
                                    .ok_or_else(|| anyhow!("peer returned no copy probe"))?,
                            )
                            .map_err(Into::into)
                        });
                    answers.push((target, result));
                }
                answers
            }
        })
        .await
    }

    pub async fn call_disk_usage(
        &self,
        args: DiskUsageArgs,
        original: Value,
    ) -> Result<ToolResult> {
        let plan = disk_usage_plan(&args.host, self.live_host_ids(), self.known_host_ids());
        let observed_hosts = match &plan {
            DiskUsagePlan::Wildcard(hosts) => hosts.clone(),
            DiskUsagePlan::Named { known_hosts, .. } => known_hosts.clone(),
        };
        let normalized = normalize_request(
            &self.local.host_id,
            observed_hosts,
            Some(HostsInput::One(args.host.clone())),
            args.request_id,
            args.origin_host,
            args.hop_count,
        )?;
        self.claim_request(&normalized.request_id)?;

        if args.question.copies {
            match copy_route(args.question.copy_stage.is_some(), normalized.hop_count) {
                CopyRoute::Compare => {}
                CopyRoute::LocalProbe => {
                    let data = self
                        .disk_usage_for_target(
                            &self.local.host_id,
                            &args.question,
                            &original,
                            &normalized.request_id,
                            &normalized.origin_host,
                        )
                        .await?;
                    return Ok(self.wrap_result(
                        normalized.request_id,
                        normalized.origin_host,
                        normalized.hop_count,
                        data["copy_probe"]["partial"].as_bool().unwrap_or(false),
                        false,
                        vec![],
                        data,
                    ));
                }
                CopyRoute::Invalid => anyhow::bail!("copy stages are local-only peer calls"),
            }
            let targets = normalized.hosts.clone();
            let comparison = self
                .compare_copies(
                    targets,
                    &args.question,
                    &original,
                    &normalized.request_id,
                    &normalized.origin_host,
                )
                .await;
            let statuses: Vec<_> = comparison
                .statuses
                .iter()
                .map(|(host, error)| match error {
                    Some(error) => PerHostStatus::failed(host.clone(), error.clone()),
                    None => PerHostStatus::complete(host.clone()),
                })
                .collect();
            let data = json!({
                "copies": {
                    "groups": comparison.groups,
                    "partial": comparison.partial,
                    "truncated": comparison.truncated,
                },
                "host_status": statuses,
            });
            return Ok(self.wrap_result(
                normalized.request_id,
                normalized.origin_host,
                normalized.hop_count,
                comparison.partial,
                comparison.truncated,
                statuses,
                data,
            ));
        }

        if matches!(plan, DiskUsagePlan::Wildcard(_)) {
            let question = &args.question;
            let original = &original;
            let request_id = &normalized.request_id;
            let origin_host = &normalized.origin_host;
            let futures = normalized.hosts.iter().map(|target| async move {
                let result = self
                    .disk_usage_for_target(target, question, original, request_id, origin_host)
                    .await;
                (target.clone(), result)
            });
            let answers = futures::future::join_all(futures).await;
            let (data, statuses, partial) = aggregate_answers(answers);
            return Ok(self.wrap_result(
                normalized.request_id,
                normalized.origin_host,
                normalized.hop_count,
                partial,
                false,
                statuses,
                data,
            ));
        }

        let target = normalized
            .hosts
            .first()
            .cloned()
            .unwrap_or_else(|| self.local.host_id.clone());
        let mut data = self
            .disk_usage_for_target(
                &target,
                &args.question,
                &original,
                &normalized.request_id,
                &normalized.origin_host,
            )
            .await?;
        data["host"] = json!(target.clone());
        Ok(self.wrap_result(
            normalized.request_id,
            normalized.origin_host,
            normalized.hop_count,
            false,
            false,
            vec![PerHostStatus::complete(target)],
            data,
        ))
    }
}

fn aggregate_answers(results: Vec<(String, Result<Value>)>) -> (Value, Vec<PerHostStatus>, bool) {
    let mut hosts = Vec::with_capacity(results.len());
    let mut statuses = Vec::with_capacity(results.len());
    let mut partial = false;

    for (host, result) in results {
        match result {
            Ok(mut data) => {
                let status = match data["disks"].as_array() {
                    Some(disks)
                        if !disks.is_empty()
                            && disks.iter().all(|disk| disk["error"].is_string()) =>
                    {
                        PerHostStatus::failed(host.clone(), "all disk snapshots failed")
                    }
                    Some(disks) if disks.iter().any(|disk| disk["error"].is_string()) => {
                        PerHostStatus::partial(host.clone(), "some disk snapshots failed")
                    }
                    _ => PerHostStatus::complete(host.clone()),
                };
                partial |= !status.ok;
                data["host"] = json!(host);
                hosts.push(data);
                statuses.push(status);
            }
            Err(error) => {
                partial = true;
                let error = error.to_string();
                hosts.push(json!({"host": host, "error": error}));
                statuses.push(PerHostStatus::failed(host, error));
            }
        }
    }

    (
        json!({
            "hosts": hosts,
            "partial": partial,
            "host_status": statuses,
        }),
        statuses,
        partial,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copies_route_uses_one_hop_and_distinct_stage_ids() {
        for (has_stage, hop, expected) in [
            (false, 0, CopyRoute::Compare),
            (false, 1, CopyRoute::Invalid),
            (true, 0, CopyRoute::Invalid),
            (true, 1, CopyRoute::LocalProbe),
        ] {
            assert_eq!(copy_route(has_stage, hop), expected);
        }
        for (stage, id) in [
            (copies::Stage::Sizes, "fixture/copies/sizes"),
            (
                copies::Stage::Ends {
                    shapes: Default::default(),
                },
                "fixture/copies/ends",
            ),
            (
                copies::Stage::Full {
                    samples: Default::default(),
                },
                "fixture/copies/full",
            ),
        ] {
            assert_eq!(copy_stage_request_id("fixture", &stage), id);
        }
    }

    #[test]
    fn plans_wildcard_and_named_requests_from_host_observations() {
        let cases = [
            (
                "*",
                vec!["live".to_owned()],
                vec!["live".to_owned(), "offline".to_owned()],
                DiskUsagePlan::Wildcard(vec!["live".to_owned()]),
            ),
            (
                "offline",
                vec!["live".to_owned()],
                vec!["live".to_owned(), "offline".to_owned()],
                DiskUsagePlan::Named {
                    known_hosts: vec!["live".to_owned(), "offline".to_owned()],
                    target: "offline".to_owned(),
                },
            ),
        ];
        for (host, live, known, expected) in cases {
            assert_eq!(disk_usage_plan(host, live, known), expected);
        }
    }

    #[test]
    fn disk_usage_routes_without_effects() {
        for (target, now, expected) in [
            ("mac", 42, DiskUsageRoute::Local { now: 42 }),
            ("server", 7, DiskUsageRoute::Peer("server")),
        ] {
            assert_eq!(disk_usage_route("mac", target, now), expected);
        }
    }

    #[test]
    fn wildcard_reports_snapshot_errors_in_successful_rpc_responses() {
        for (disks, state, partial) in [
            (json!([{"measured": {}}]), "ok", false),
            (
                json!([{"measured": {}}, {"error": "missing"}]),
                "partial",
                true,
            ),
            (json!([{"error": "missing"}]), "failed", true),
        ] {
            let (data, _, is_partial) =
                aggregate_answers(vec![("mac".into(), Ok(json!({"disks": disks})))]);
            assert_eq!(is_partial, partial);
            assert_eq!(data["partial"], partial);
            assert_eq!(data["host_status"][0]["state"], state);
            assert_eq!(data["hosts"][0]["disks"], disks);
        }
    }

    #[test]
    fn wildcard_aggregates_each_host_and_reports_failures() {
        let (data, statuses, partial) = aggregate_answers(vec![
            (
                "server-44".to_owned(),
                Ok(json!({"measured": {"hours_ago": 1}})),
            ),
            ("server-88".to_owned(), Err(anyhow!("snapshot missing"))),
        ]);

        assert!(partial);
        assert_eq!(data["hosts"][0]["host"], "server-44");
        assert_eq!(data["hosts"][0]["measured"]["hours_ago"], 1);
        assert_eq!(data["hosts"][1]["error"], "snapshot missing");
        assert!(statuses
            .iter()
            .any(|status| status.host_id == "server-44" && status.ok));
        assert!(statuses
            .iter()
            .any(|status| status.host_id == "server-88" && !status.ok));
    }
}

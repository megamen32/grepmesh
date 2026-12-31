use super::*;
use crate::disk_usage::{
    copies::{self, Probe, Stage},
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
        if target == self.local.host_id {
            let config = self.disk_usage.clone();
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_secs() as i64);
            return tokio::task::spawn_blocking({
                let question = question.clone();
                move || answer(&config, &question, now)
            })
            .await?;
        }

        let peer = self
            .peer_config(target)
            .ok_or_else(|| anyhow!("unknown peer {target}"))?;
        let mut forwarded = original.clone();
        forwarded["host"] = json!("local");
        forwarded["request_id"] = json!(request_id);
        forwarded["origin_host"] = json!(origin_host);
        forwarded["hop_count"] = json!(1);
        decode_tool_result::<Value>(self.call_remote(&peer, "disk_usage", forwarded).await?)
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
            let request_id = request_id.to_owned();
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
        let normalized = normalize_request(
            &self.local.host_id,
            if args.host == "*" {
                self.live_host_ids()
            } else {
                self.known_host_ids()
            },
            Some(HostsInput::One(args.host.clone())),
            args.request_id,
            args.origin_host,
            args.hop_count,
        )?;
        self.claim_request(&normalized.request_id)?;

        if args.question.copies {
            let targets = if args.host == "*" || normalized.hosts.len() > 1 {
                normalized.hosts.clone()
            } else {
                vec![normalized
                    .hosts
                    .first()
                    .cloned()
                    .unwrap_or_else(|| self.local.host_id.clone())]
            };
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

        if args.host == "*" || normalized.hosts.len() > 1 {
            let futures = normalized.hosts.iter().map(|target| {
                let target = target.clone();
                async move {
                    let result = self
                        .disk_usage_for_target(
                            &target,
                            &args.question,
                            &original,
                            &normalized.request_id,
                            &normalized.origin_host,
                        )
                        .await;
                    (target, result)
                }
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
                data["host"] = json!(host.clone());
                hosts.push(data);
                statuses.push(PerHostStatus::complete(host));
            }
            Err(error) => {
                partial = true;
                hosts.push(json!({"host": host, "error": error.to_string()}));
                statuses.push(PerHostStatus::failed(host, error.to_string()));
            }
        }
    }

    (
        json!({
            "hosts": hosts,
            "partial": partial,
            "host_status": statuses.clone(),
        }),
        statuses,
        partial,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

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

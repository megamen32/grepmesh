use super::*;
use crate::disk_usage::tool::{answer, Question};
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

    pub async fn call_disk_usage(
        &self,
        args: DiskUsageArgs,
        original: Value,
    ) -> Result<ToolResult> {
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
        let mut data = if target == self.local.host_id {
            let config = self.disk_usage.clone();
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_secs() as i64);
            tokio::task::spawn_blocking(move || answer(&config, &args.question, now)).await??
        } else {
            let peer = self
                .peer_config(&target)
                .ok_or_else(|| anyhow!("unknown peer {target}"))?;
            let mut forwarded = original;
            forwarded["host"] = json!("local");
            forwarded["request_id"] = json!(normalized.request_id);
            forwarded["origin_host"] = json!(normalized.origin_host);
            forwarded["hop_count"] = json!(1);
            let answer = self.call_remote(&peer, "disk_usage", forwarded).await?;
            decode_tool_result::<Value>(answer)?
        };
        data["host"] = json!(target);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_aggregates_each_host_and_reports_failures() {
        let (data, statuses, partial) = aggregate_answers(vec![
            ("server-44".to_owned(), Ok(json!({"measured": {"hours_ago": 1}}))),
            ("server-88".to_owned(), Err(anyhow!("snapshot missing"))),
        ]);

        assert!(partial);
        assert_eq!(data["hosts"][0]["host"], "server-44");
        assert_eq!(data["hosts"][0]["measured"]["hours_ago"], 1);
        assert_eq!(data["hosts"][1]["error"], "snapshot missing");
        assert!(statuses.iter().any(|status| status.host_id == "server-44" && status.ok));
        assert!(statuses.iter().any(|status| status.host_id == "server-88" && !status.ok));
    }
}

use super::*;

pub(super) const SOURCE: Source = Source {
    id: "hindsight",
    label: "Hindsight",
    description: "Long-term memories saved by agents.",
    default_on: true,
    budget_ms: 4000,
    setup: "Set GREPMESH_HINDSIGHT_API_URL and, if needed, GREPMESH_HINDSIGHT_TOKEN.",
    connect: |service| Box::new(Hindsight(&service.client)),
};

pub(super) struct Hindsight<'a>(pub &'a Client);

impl SourceAdapter for Hindsight<'_> {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            search: true,
            indexed: true,
            ..Capabilities::NONE
        }
    }
    fn configured(&self) -> bool {
        std::env::var_os("GREPMESH_HINDSIGHT_API_URL").is_some()
            || std::env::var_os("GREPMESH_HINDSIGHT_BANK_URL").is_some()
    }

    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            let api = std::env::var("GREPMESH_HINDSIGHT_API_URL")
                .or_else(|_| std::env::var("GREPMESH_HINDSIGHT_BANK_URL"))
                .map_err(|_| anyhow::anyhow!("GREPMESH_HINDSIGHT_API_URL is not configured"))?;
            let api = api.trim_end_matches('/');
            let token = std::env::var("GREPMESH_HINDSIGHT_TOKEN").ok();
            let banks_url = if api.ends_with("/banks") {
                api.to_owned()
            } else if api.contains("/banks/") {
                api[..api.find("/banks/").unwrap()].to_owned() + "/banks"
            } else {
                format!("{api}/banks")
            };
            let mut banks = self.0.get(banks_url);
            if let Some(token) = &token {
                banks = banks.bearer_auth(token);
            }
            let banks: Value = send(banks, budget)
                .await?
                .error_for_status()?
                .json()
                .await?;
            let bank_ids = banks["banks"]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("Hindsight response has no banks array"))?;
            let mut items = Vec::new();
            for bank in bank_ids {
                let Some(bank_id) = bank["bank_id"].as_str() else {
                    continue;
                };
                let encoded = bank_id.replace("%", "%25").replace(":", "%3A");
                let mut http = self
                    .0
                    .get(format!("{api}/banks/{encoded}/memories/list"))
                    .query(&[
                        ("q", request.query.as_str()),
                        ("limit", &request.limit().to_string()),
                    ]);
                if let Some(token) = &token {
                    http = http.bearer_auth(token);
                }
                let value: Value = match send(http, budget).await?.error_for_status()?.json().await
                {
                    Ok(v) => v,
                    Err(_) => continue,
                };
                if let Some(rows) = value["items"].as_array() {
                    items.extend(rows.iter().cloned());
                }
                if items.len() >= request.limit() {
                    break;
                }
            }
            return memory_page(json!({"items":items,"total":items.len()}), request.limit());
            /*
            let mut http = self.0.get(format!("{api}/memories/list"));
            if let Ok(token) = std::env::var("GREPMESH_HINDSIGHT_TOKEN") {
                http = http.bearer_auth(token);
            }
            let response = send(http, budget)
                .await?
                .error_for_status()
                .map_err(reqwest::Error::without_url)?;
            memory_page(
                response.json().await.map_err(reqwest::Error::without_url)?,
                request.limit(),
            )*/
        })
    }
}

fn memory_page(value: Value, limit: usize) -> Result<Page> {
    let results = value["items"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("Hindsight response has no items array"))?;
    let hits = results
        .iter()
        .take(limit)
        .map(|row| {
            let id = row["id"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("Hindsight result has no id"))?;
            let text = row["text"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("Hindsight result has no text"))?;
            let document = row["document_id"].as_str();
            Ok(Hit {
                source: "hindsight",
                id: format!("hindsight:{id}"),
                title: document.unwrap_or(id).to_owned(),
                snippet: excerpt(text),
                score: 0.0,
                timestamp: row
                    .get("occurred_start")
                    .or_else(|| row.get("mentioned_at"))
                    .cloned(),
                key: document.map(str::to_owned),
                revision: None,
                locator: json!({"memory_id":id,"document_id":document}),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Page {
        truncated: value["total"].as_u64().unwrap_or(results.len() as u64) > hits.len() as u64,
        hits,
        partial: false,
        timed_out: false,
        ..Page::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_filtered_memory_list_and_rejects_invalid_payload() {
        let row = json!({"id":"memory-1","text":"cedar canary","document_id":"receipt",
            "occurred_start":"2026-11-30T00:00:00Z"});
        let page = memory_page(json!({"items":[row],"total":2}), 1).unwrap();
        assert!(page.truncated);
        assert_eq!(page.hits[0].id, "hindsight:memory-1");
        assert_eq!(page.hits[0].locator["document_id"], "receipt");
        assert_eq!(page.hits[0].snippet, "cedar canary");
        assert!(memory_page(json!({"error":"unavailable"}), 5).is_err());
    }
}

use super::*;
use reqwest::Client;

pub(super) struct Hindsight<'a>(pub &'a Client);

impl SourceAdapter for Hindsight<'_> {
    fn id(&self) -> &'static str {
        "hindsight"
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities::SEARCH
    }

    fn search<'a>(&'a self, request: &'a Search, _: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            let bank = std::env::var("GREPMESH_HINDSIGHT_BANK_URL")
                .map_err(|_| anyhow::anyhow!("GREPMESH_HINDSIGHT_BANK_URL is not configured"))?;
            let mut http = self
                .0
                .post(format!("{}/memories/recall", bank.trim_end_matches('/')))
                .json(&json!({"query":request.query,"max_tokens":2048}));
            if let Ok(token) = std::env::var("GREPMESH_HINDSIGHT_TOKEN") {
                http = http.bearer_auth(token);
            }
            let response = send(http)
                .await?
                .error_for_status()
                .map_err(reqwest::Error::without_url)?;
            recall_page(
                response.json().await.map_err(reqwest::Error::without_url)?,
                request.limit(),
            )
        })
    }
}

fn recall_page(value: Value, limit: usize) -> Result<Page> {
    let results = value["results"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("Hindsight response has no results array"))?;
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
        hits,
        truncated: results.len() > limit,
        partial: false,
        timed_out: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_recall_response_and_rejects_invalid_payload() {
        let row = json!({"id":"memory-1","text":"cedar canary","document_id":"receipt",
            "occurred_start":"2026-11-30T00:00:00Z"});
        let page = recall_page(json!({"results":[row, row]}), 1).unwrap();
        assert!(page.truncated);
        assert_eq!(page.hits[0].id, "hindsight:memory-1");
        assert_eq!(page.hits[0].locator["document_id"], "receipt");
        assert_eq!(page.hits[0].snippet, "cedar canary");
        assert!(recall_page(json!({"error":"unavailable"}), 5).is_err());
    }
}

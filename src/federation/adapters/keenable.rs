use super::super::mcp_client::{call_tool, env, non_empty, Endpoint};
use super::*;

pub(super) const SOURCE: Source = Source {
    id: "keenable",
    label: "Web (Keenable)",
    description:
        "Public web pages. The query goes to an outside service, so it is searched only when named.",
    default_on: false,
    budget_ms: 8000,
    setup: "",
    connect: |service| Box::new(Keenable(&service.client)),
};

struct Keenable<'a>(&'a Client);

impl SourceAdapter for Keenable<'_> {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            search: true,
            indexed: true,
            semantic: true,
            external: true,
            read: true,
            ..Capabilities::NONE
        }
    }

    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            let endpoint = endpoint(env("GREPMESH_KEENABLE_API_KEY"));
            let value = call_tool(
                self.0,
                &endpoint,
                "search_web_pages",
                arguments(request),
                budget,
            )
            .await?;
            page(value, request.limit())
        })
    }
}

/// Anonymous endpoint unless a non-empty key is set.
fn endpoint(key: Option<String>) -> Endpoint {
    match non_empty(key) {
        Some(key) => Endpoint {
            url: "https://api.keenable.ai/mcp".into(),
            header: Some(("X-API-Key", key)),
        },
        None => Endpoint {
            url: "https://api.keenable.ai/mcp-public".into(),
            header: None,
        },
    }
}

fn arguments(request: &Search) -> Value {
    json!({
        "query": request.query,
        "max_results": request.limit().clamp(1, 50),
        "snippet_max_length": 300,
        "output_format": "json"
    })
}

fn page(value: Value, limit: usize) -> Result<Page> {
    let rows = value["results"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("Keenable response has no results array"))?;
    let all: Vec<Hit> = rows.iter().filter_map(hit_of).collect();
    Ok(Page {
        truncated: all.len() > limit,
        hits: all.into_iter().take(limit).collect(),
        ..Page::default()
    })
}

fn hit_of(row: &Value) -> Option<Hit> {
    let url = row["url"].as_str()?;
    Some(Hit {
        source: "keenable",
        id: url.to_owned(),
        title: row["title"].as_str().unwrap_or(url).to_owned(),
        snippet: excerpt(row["snippet"].as_str().unwrap_or_default()),
        score: 0.0,
        timestamp: row
            .get("published_at")
            .filter(|value| !value.is_null())
            .or_else(|| row.get("acquired_at"))
            .cloned(),
        key: None,
        revision: None,
        locator: json!({"url": url}),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(value: Value) -> Search {
        serde_json::from_value(value).unwrap()
    }

    fn sample() -> Value {
        json!({"session_id":"ks_x","id":"srh_a","query":"rust tantivy","mode":"pro",
            "results":[{"id":"srh_a.1","title":"tantivy - Rust","url":"https://docs.rs/tantivy",
                "snippet":"At the heart of...","acquired_at":"2026-12-17T16:00:48Z"}]})
    }

    #[test]
    fn arguments_clamp_the_result_count() {
        let args = arguments(&request(json!({"query":"rust tantivy","limit":100})));
        assert_eq!(args["max_results"], 50);
        assert_eq!(args["query"], "rust tantivy");
        assert_eq!(args["snippet_max_length"], 300);
        assert_eq!(args["output_format"], "json");
        assert_eq!(arguments(&request(json!({"query":"x"})))["max_results"], 20);
        assert_eq!(
            arguments(&request(json!({"query":"x","limit":3})))["max_results"],
            3
        );
    }

    #[test]
    fn anonymous_endpoint_without_a_key() {
        let public = endpoint(None);
        assert_eq!(public.url, "https://api.keenable.ai/mcp-public");
        assert!(public.header.is_none());
        let blank = endpoint(Some("  ".into()));
        assert_eq!(blank.url, "https://api.keenable.ai/mcp-public");
        assert!(blank.header.is_none());
    }

    #[test]
    fn keyed_endpoint_trims_the_key() {
        let keyed = endpoint(Some(" key-1 \n".into()));
        assert_eq!(keyed.url, "https://api.keenable.ai/mcp");
        assert_eq!(keyed.header, Some(("X-API-Key", "key-1".to_owned())));
    }

    #[test]
    fn maps_web_results_to_hits() {
        let page = page(sample(), 5).unwrap();
        assert!(!page.truncated);
        let first = &page.hits[0];
        assert_eq!(first.id, "https://docs.rs/tantivy");
        assert_eq!(first.title, "tantivy - Rust");
        assert_eq!(first.snippet, "At the heart of...");
        assert_eq!(first.timestamp, Some(json!("2026-12-17T16:00:48Z")));
        assert_eq!(first.locator, json!({"url":"https://docs.rs/tantivy"}));
    }

    #[test]
    fn published_date_wins_over_acquired_date() {
        let mut value = sample();
        value["results"][0]["published_at"] = json!("2026-01-02T00:00:00Z");
        let page = page(value, 5).unwrap();
        assert_eq!(page.hits[0].timestamp, Some(json!("2026-01-02T00:00:00Z")));
    }

    #[test]
    fn rows_without_a_url_are_skipped_and_limit_marks_truncation() {
        let value = json!({"results":[
            {"title":"no url"},
            {"url":"https://a.example","title":"a"},
            {"url":"https://b.example","title":"b"}
        ]});
        let page = page(value, 1).unwrap();
        assert!(page.truncated);
        assert_eq!(page.hits.len(), 1);
        assert_eq!(page.hits[0].id, "https://a.example");
    }

    #[test]
    fn missing_results_array_is_an_error() {
        let error = page(json!({"session_id":"ks_x"}), 5).err().unwrap();
        assert_eq!(error.to_string(), "Keenable response has no results array");
    }
}

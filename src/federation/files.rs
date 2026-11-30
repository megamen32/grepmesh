use super::*;
use crate::{
    backend::{SearchHit, SearchResponse},
    mcp::{MeshService, SearchArgs},
};

pub(super) struct Files<'a>(pub &'a MeshService);

impl SourceAdapter for Files<'_> {
    fn id(&self) -> &'static str {
        "files"
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities::SEARCH_READ
    }

    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            let args: SearchArgs = serde_json::from_value(json!({
                "query":request.query, "hosts":request.file_hosts, "roots":request.file_roots,
                "limit":request.limit(), "verbose":true, "context_lines":0
            }))?;
            let result = self
                .0
                .call_search_with_overall_timeout(
                    args,
                    budget.saturating_sub(Duration::from_millis(10)),
                )
                .await?;
            let response: SearchResponse<SearchHit> = serde_json::from_value(result.data)?;
            Ok(Page {
                hits: response.results.into_iter().map(file_hit).collect(),
                partial: response.partial,
                truncated: response.truncated,
            })
        })
    }
}

fn file_hit(hit: SearchHit) -> Hit {
    let (source_host, path, line) = hit.location();
    Hit {
        source: "files",
        id: format!("file:{}", json!([source_host, path, line])),
        title: path.clone(),
        snippet: excerpt(&hit.text),
        score: 0.0,
        timestamp: hit.modified_ms.map(Value::from),
        key: None,
        revision: None,
        locator: json!({"tool":"read_text","host":hit.host_id,"source_host":source_host,
            "path":path,"start_line":line,"end_line":line}),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_original_file_identity_and_read_route() {
        let hit = file_hit(SearchHit {
            host_id: "reader".into(),
            source_host: Some("origin".into()),
            path: "/project/a.txt".into(),
            line_number: 7,
            text: "cedar canary".into(),
            modified_ms: Some(12),
            ..SearchHit::default()
        });
        assert_eq!(hit.locator["source_host"], "origin");
        assert_eq!(hit.locator["host"], "reader");
        assert_eq!(hit.locator["start_line"], 7);
        assert_eq!(hit.timestamp, Some(json!(12)));
        assert_eq!(hit.snippet, "cedar canary");
    }
}

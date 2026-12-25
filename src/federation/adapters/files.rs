use super::*;
use crate::{
    backend::{SearchHit, SearchMode, SearchResponse},
    mcp::{MeshService, SearchArgs},
};

pub(super) const SOURCE: Source = Source {
    id: "files",
    label: "Files",
    description:
        "Files on every GrepMesh host, by text; file_hosts and file_roots narrow the scope.",
    default_on: true,
    budget_ms: 4000,
    setup: "",
    connect: |service| Box::new(Files(service)),
};

pub(super) struct Files<'a>(pub &'a MeshService);

impl SourceAdapter for Files<'_> {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            search: true,
            indexed: true,
            live: true,
            hosts: true,
            preview: true,
            read: true,
            ..Capabilities::NONE
        }
    }

    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            let args = SearchArgs {
                query: request.query.clone(),
                budget_ms: None,
                // A peer without a local index must still serve fresh files.
                // Federation applies reciprocal-rank merging at the source
                // layer, while the search pipeline keeps indexed hits first.
                rank: false,
                verbose: true,
                hosts: request.file_hosts.clone(),
                request_id: None,
                // Federation is an authenticated GrepMesh-to-GrepMesh call.
                // Mark the coordinator so its peer fan-out can use the
                // existing bearer-authenticated route without a GPTAdmin
                // profile ACL being reintroduced at this internal boundary.
                origin_host: Some(self.0.local.host_id.clone()),
                hop_count: None,
                limit: Some(request.limit()),
                context_lines: Some(0),
                mode: SearchMode::default(),
                path_globs: Vec::new(),
                roots: request.file_roots.clone(),
                filesystem_acl: None,
            };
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
                timed_out: false,
                truncated: response.truncated,
                ..Page::default()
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

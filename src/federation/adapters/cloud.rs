use super::*;
use crate::cloud_index::CloudIndex;

pub(super) const SOURCE: Source = Source {
    id: "cloud",
    label: "Cloud files",
    description: "Text inside files on configured rclone remotes; updates are incremental.",
    default_on: true,
    budget_ms: 60_000,
    setup: "Configure cloud_index.remotes with rclone paths.",
    connect: |service| {
        Box::new(Cloud {
            index: service.cloud_index.clone(),
        })
    },
};

pub(super) struct Cloud {
    index: std::sync::Arc<CloudIndex>,
}

impl SourceAdapter for Cloud {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            search: true,
            indexed: true,
            ..Capabilities::NONE
        }
    }

    fn configured(&self) -> bool {
        self.index.configured()
    }

    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            let _ = budget;
            let index = self.index.clone();
            let query = request.query.clone();
            let root = request.cloud_roots.first().cloned();
            let regex = request.regex;
            let limit = request.limit();
            let page = tokio::task::spawn_blocking(move || {
                index.sync(false)?;
                let (hits, partial) = index.search(&query, root.as_deref(), regex, limit + 1)?;
                let not_searched = index.has_unsearched()?;
                Ok::<_, anyhow::Error>((hits, partial, not_searched))
            })
            .await??;
            let (hits, partial, not_searched) = page;
            let truncated = hits.len() > limit;
            Ok(Page {
                hits: hits
                    .into_iter()
                    .take(limit)
                    .map(|hit| Hit {
                        source: "cloud",
                        id: format!("cloud:{}:{}", hit.remote, hit.path),
                        title: format!("{}{}", crate::cloud_index::cloud_root_for_hit(&hit.remote), hit.path),
                        snippet: excerpt(&hit.text),
                        score: 0.0,
                        timestamp: None,
                        key: None,
                        revision: None,
                        locator: json!({"remote":hit.remote,"path":hit.path,"line":hit.line_number}),
                    })
                    .collect(),
                partial,
                truncated,
                degraded: not_searched.then_some(vec!["not_searched"]).unwrap_or_default(),
                ..Page::default()
            })
        })
    }
}

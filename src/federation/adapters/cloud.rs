use super::*;
use anyhow::Context;
use serde::Deserialize;
use std::{fs, path::PathBuf};

pub(super) const SOURCE: Source = Source {
    id: "cloud",
    label: "Cloud disks",
    description: "Text inside configured rclone remotes; content is cached locally.",
    default_on: false,
    budget_ms: 55_000,
    setup: "set GREPMESH_CLOUD_REMOTES and GREPMESH_CLOUD_CACHE",
    connect: |_| Box::new(Cloud),
};

struct Cloud;

#[derive(Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Listed {
    path: String,
    size: i64,
    mod_time: String,
}

fn configured() -> Option<(PathBuf, Vec<String>)> {
    let remotes = std::env::var("GREPMESH_CLOUD_REMOTES").ok()?;
    let remotes = remotes
        .split(',')
        .map(str::trim)
        .filter(|remote| !remote.is_empty())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let cache = PathBuf::from(std::env::var("GREPMESH_CLOUD_CACHE").ok()?);
    (!remotes.is_empty()).then_some((cache, remotes))
}

fn terms(query: &str) -> Vec<String> {
    query
        .split_whitespace()
        .map(|word| word.to_lowercase())
        .collect()
}

fn matches(text: &str, words: &[String]) -> bool {
    let text = text.to_lowercase();
    !words.is_empty() && words.iter().all(|word| text.contains(word))
}

impl SourceAdapter for Cloud {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            search: true,
            indexed: true,
            read: true,
            external: true,
            hosts: true,
            ..Capabilities::NONE
        }
    }

    fn configured(&self) -> bool {
        configured().is_some()
    }

    fn search<'a>(&'a self, request: &'a Search, _budget: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            let (cache, remotes) = configured().context("cloud source is not configured")?;
            let query = request.query.clone();
            let limit = request.limit();
            Ok(
                tokio::task::spawn_blocking(move || search_cached(&cache, &remotes, &query, limit))
                    .await??,
            )
        })
    }
}

fn search_cached(cache: &PathBuf, remotes: &[String], query: &str, limit: usize) -> Result<Page> {
    let words = terms(query);
    let mut hits = Vec::new();
    for remote in remotes {
        let root = remote.replace(':', "_").replace('/', "_");
        let index = cache.join(format!("{root}.json"));
        let files: Vec<Listed> = fs::read_to_string(&index)
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok())
            .unwrap_or_default();
        for file in files {
            if hits.len() >= limit {
                break;
            }
            let body = cache.join(&root).join(format!("{}.text", file.path));
            if let Ok(text) = fs::read_to_string(&body) {
                if matches(&text, &words) {
                    hits.push(Hit {
                        source: "cloud",
                        id: format!("cloud:{remote}:{}", file.path),
                        title: format!("{remote}/{}", file.path),
                        snippet: excerpt(&text),
                        score: 0.0,
                        timestamp: Some(Value::String(file.mod_time)),
                        key: None,
                        revision: None,
                        locator: json!({"remote":remote,"path":file.path}),
                    });
                }
            }
        }
    }
    Ok(Page {
        hits,
        partial: false,
        ..Page::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn query_requires_all_words() {
        let words = terms("cedar blue");
        assert!(matches("A blue cedar tree", &words));
        assert!(!matches("A blue tree", &words));
    }
}

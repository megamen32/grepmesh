mod files;
mod github;
mod hindsight;
mod spacedrive;
mod transcripts;

use crate::mcp::MeshService;
use anyhow::Result;
use futures::{future::BoxFuture, stream::FuturesUnordered, StreamExt};
use reqwest::{RequestBuilder, Response};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

#[derive(Clone, Copy, Serialize)]
pub(super) struct Capabilities {
    search: bool,
    read: bool,
    write: bool,
    history: bool,
    supersede: bool,
}

impl Capabilities {
    const SEARCH: Self = Self {
        search: true,
        read: false,
        write: false,
        history: false,
        supersede: false,
    };
    const SEARCH_READ: Self = Self {
        read: true,
        ..Self::SEARCH
    };
}

#[derive(Clone, Debug, Serialize)]
struct Hit {
    source: &'static str,
    /// Internal identity for de-duplication; the locator already routes reads.
    #[serde(skip)]
    id: String,
    title: String,
    snippet: String,
    #[serde(serialize_with = "round_score")]
    score: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    timestamp: Option<Value>,
    /// Session or repository key; transcripts repeat it in the locator.
    #[serde(skip)]
    key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
    locator: Value,
}

fn round_score<S: serde::Serializer>(score: &f64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_f64((score * 10_000.0).round() / 10_000.0)
}

#[derive(Clone, Default)]
struct Page {
    hits: Vec<Hit>,
    partial: bool,
    truncated: bool,
    timed_out: bool,
}

trait SourceAdapter: Sync {
    fn id(&self) -> &'static str;
    fn capabilities(&self) -> Capabilities;
    /// An unconfigured optional source is skipped without marking the result partial.
    fn configured(&self) -> bool {
        true
    }
    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>>;
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Search {
    query: String,
    sources: Option<BTreeSet<String>>,
    limit: Option<usize>,
    budget_ms: Option<u64>,
    #[serde(default)]
    source_budget_ms: BTreeMap<String, u64>,
    #[serde(default)]
    file_roots: Vec<String>,
    file_hosts: Option<crate::mcp::HostsInput>,
}

impl Search {
    fn limit(&self) -> usize {
        self.limit.unwrap_or(20).clamp(1, 100)
    }
}

const SOURCE_IDS: [&str; 5] = ["transcripts", "hindsight", "github", "files", "spacedrive"];

fn adapters(
    service: &MeshService,
) -> (
    transcripts::Transcripts,
    hindsight::Hindsight<'_>,
    github::Github<'_>,
    files::Files<'_>,
    spacedrive::Spacedrive,
) {
    (
        transcripts::Transcripts::from_env(),
        hindsight::Hindsight(&service.client),
        github::Github(&service.client),
        files::Files(service),
        spacedrive::Spacedrive::from_env(),
    )
}

pub(super) fn list(service: &MeshService) -> Value {
    let (transcripts, hindsight, github, files, spacedrive) = adapters(service);
    let sources: [&dyn SourceAdapter; 5] = [&transcripts, &hindsight, &github, &files, &spacedrive];
    json!({"sources":sources.iter().map(|source| json!({
        "id":source.id(),"capabilities":source.capabilities()
    })).collect::<Vec<_>>()})
}

pub(super) fn search_schema() -> Value {
    json!({
        "type":"object","required":["query"],"additionalProperties":false,
        "properties":{
            "query":{"type":"string","description":"Words to find. Transcripts match messages containing every word of two or more characters (shorter words are ignored), ranked, one hit per session (locator.session_id restores the session). Hindsight uses the phrase; other backends interpret it."},
            "sources":{"type":"array","uniqueItems":true,"items":{"type":"string","enum":SOURCE_IDS},
                "description":"Defaults to all sources. Select local sources for an offline query."},
            "limit":{"type":"integer","minimum":1,"maximum":100,"default":20},
            "budget_ms":{"type":"integer","minimum":1,"maximum":10000,"default":DEFAULT_BUDGET_MS},
            "source_budget_ms":{"type":"object","additionalProperties":{"type":"integer","minimum":1},
                "description":"Shorter per-source deadlines in milliseconds keyed by source ID."},
            "file_roots":{"type":"array","items":{"type":"string"}},
            "file_hosts":{"anyOf":[{"type":"string","enum":["local","*"]},{"type":"array","items":{"type":"string"}}]}
        }
    })
}

pub(super) async fn call(service: &MeshService, arguments: Value) -> Result<Value> {
    let request = serde_json::from_value(arguments)?;
    let (transcripts, hindsight, github, files, spacedrive) = adapters(service);
    search(
        &[&transcripts, &hindsight, &github, &files, &spacedrive],
        &request,
    )
    .await
}

/// A short single-line excerpt: whitespace collapsed, at most 240 characters.
fn excerpt(text: &str) -> String {
    let text = crate::redact::redact_text(text);
    let mut out = String::new();
    for word in text.split_whitespace() {
        if out.chars().count() + word.chars().count() + 1 > EXCERPT_CHARS {
            let room = EXCERPT_CHARS.saturating_sub(out.chars().count() + 1);
            if !out.is_empty() && room > 0 {
                out.push(' ');
            }
            out.extend(word.chars().take(room));
            out.push('…');
            break;
        }
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(word);
    }
    out
}

const EXCERPT_CHARS: usize = 240;
const DEFAULT_BUDGET_MS: u64 = 4000;

async fn send(request: RequestBuilder, budget: Duration) -> Result<Response> {
    let retry = request.try_clone();
    // Reserve a short retry window without resetting the outer source deadline.
    let retry_window = (budget / 4).min(Duration::from_millis(250));
    let result = request
        .timeout(budget.saturating_sub(retry_window))
        .send()
        .await;
    let transient = match &result {
        Ok(response) => response.status().is_server_error(),
        Err(error) => error.is_connect() || error.is_timeout() || error.is_request(),
    };
    if let Some(retry) = retry.filter(|_| transient) {
        return Ok(retry.send().await.map_err(reqwest::Error::without_url)?);
    }
    Ok(result.map_err(reqwest::Error::without_url)?)
}

async fn search(sources: &[&dyn SourceAdapter], request: &Search) -> Result<Value> {
    anyhow::ensure!(!request.query.trim().is_empty(), "query must not be empty");
    let budget = request
        .budget_ms
        .unwrap_or(DEFAULT_BUDGET_MS)
        .clamp(1, 10_000);
    let mut pending = FuturesUnordered::new();
    let mut status = BTreeMap::new();
    if let Some(selected) = &request.sources {
        for id in selected {
            if !sources.iter().any(|source| source.id() == id) {
                status.insert(id.clone(), json!({"state":"unknown"}));
            }
        }
    }

    for &source in sources {
        let id = source.id();
        if request
            .sources
            .as_ref()
            .is_some_and(|ids| !ids.contains(id))
        {
            continue;
        }
        if !source.capabilities().search {
            status.insert(id.to_owned(), json!({"state":"unsupported"}));
            continue;
        }
        if !source.configured() {
            status.insert(id.to_owned(), json!({"state":"unconfigured"}));
            continue;
        }
        let timeout_ms = request
            .source_budget_ms
            .get(id)
            .copied()
            .unwrap_or(budget)
            .min(budget);
        pending.push(async move {
            let result = tokio::time::timeout(
                Duration::from_millis(timeout_ms),
                source.search(request, Duration::from_millis(timeout_ms)),
            )
            .await;
            (id, result)
        });
    }

    let mut pages = BTreeMap::new();
    while let Some((id, result)) = pending.next().await {
        let entry = match result {
            Ok(Ok(page)) => {
                let entry = json!({
                    "state": if page.timed_out { "timeout" } else { "ok" }, "hits": page.hits.len(),
                    "partial": page.partial, "truncated": page.truncated
                });
                pages.insert(id, page.hits);
                entry
            }
            Ok(Err(err)) => json!({"state":"error","message":err.to_string()}),
            Err(_) => json!({"state":"timeout"}),
        };
        status.insert(id.to_owned(), entry);
    }

    let partial = status.values().any(|entry| {
        !matches!(entry["state"].as_str(), Some("ok" | "unconfigured")) || entry["partial"] == true
    });
    let (hits, truncated) = merge(pages, request.limit());
    let truncated = truncated || status.values().any(|entry| entry["truncated"] == true);
    Ok(json!({"hits":hits,"source_status":status,"partial":partial,"truncated":truncated}))
}

fn merge(pages: BTreeMap<&'static str, Vec<Hit>>, limit: usize) -> (Vec<Hit>, bool) {
    let mut merged = BTreeMap::new();
    for (source, hits) in pages {
        let mut seen = BTreeSet::new();
        for (rank, mut hit) in hits.into_iter().enumerate() {
            if !seen.insert(hit.id.clone()) {
                continue;
            }
            hit.source = source;
            let contribution = 1.0 / (60.0 + (rank + 1) as f64);
            let entry = merged.entry(hit.id.clone()).or_insert_with(|| {
                hit.score = 0.0;
                hit
            });
            entry.score += contribution;
        }
    }
    let mut hits: Vec<_> = merged.into_values().collect();
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
    let truncated = hits.len() > limit;
    hits.truncate(limit);
    (hits, truncated)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hit(id: &str) -> Hit {
        Hit {
            id: id.into(),
            source: "",
            title: id.into(),
            snippet: String::new(),
            score: 0.0,
            timestamp: None,
            key: None,
            revision: None,
            locator: Value::Null,
        }
    }

    #[test]
    fn rrf_combines_sources_without_counting_duplicates_twice() {
        let (hits, truncated) = merge(
            BTreeMap::from([
                ("a", vec![hit("first"), hit("shared"), hit("shared")]),
                ("b", vec![hit("second"), hit("shared")]),
            ]),
            2,
        );
        assert!(truncated);
        assert_eq!(hits[0].id, "shared");
        assert_eq!(hits[0].source, "a");
        assert_eq!(hits[0].score, 2.0 / 62.0);
        assert_eq!(hits[1].id, "first");
    }

    struct Stub(&'static str);

    impl SourceAdapter for Stub {
        fn id(&self) -> &'static str {
            self.0
        }
        fn capabilities(&self) -> Capabilities {
            Capabilities {
                search: self.0 != "disabled",
                ..Capabilities::SEARCH
            }
        }
        fn search<'a>(&'a self, _: &'a Search, _: Duration) -> BoxFuture<'a, Result<Page>> {
            Box::pin(async move {
                match self.0 {
                    "disabled" => panic!("disabled adapter dispatched"),
                    "slow" => std::future::pending().await,
                    "error" => anyhow::bail!("offline"),
                    _ => Ok(Page {
                        hits: vec![hit("fast")],
                        ..Page::default()
                    }),
                }
            })
        }
    }

    #[tokio::test]
    async fn deadline_and_errors_preserve_hits_and_capability_gate() {
        let request = serde_json::from_value(json!({
            "query":"test", "sources":["ok","disabled","slow","error","missing"], "budget_ms":30
        }))
        .unwrap();
        let result = search(
            &[
                &Stub("slow"),
                &Stub("ok"),
                &Stub("error"),
                &Stub("disabled"),
            ],
            &request,
        )
        .await
        .unwrap();
        assert_eq!(result["hits"][0]["source"], "ok");
        assert_eq!(result["source_status"]["slow"]["state"], "timeout");
        assert_eq!(result["source_status"]["error"]["state"], "error");
        assert_eq!(result["source_status"]["disabled"]["state"], "unsupported");
        assert_eq!(result["source_status"]["missing"]["state"], "unknown");
        assert_eq!(result["partial"], true);
    }

    #[test]
    fn excerpt_is_one_bounded_line() {
        let text = format!("a\n\n  b {}", "word ".repeat(100));
        let short = excerpt(&text);
        assert!(short.starts_with("a b word"));
        assert!(short.chars().count() <= EXCERPT_CHARS + 1);
        assert!(!short.contains('\n'));
    }
}

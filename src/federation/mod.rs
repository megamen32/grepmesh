//! One search over many sources.
//!
//! The core knows sources only by what they declare: identity, capabilities
//! and time budget. It never branches on a source id. A new source is one
//! file in `adapters/` that exports `SOURCE`; `build.rs` finds it.
mod adapters {
    use super::*;
    include!(concat!(env!("OUT_DIR"), "/federation_adapters.rs"));
}
mod capabilities;
mod mcp_client;
mod plan;

use crate::mcp::MeshService;
use anyhow::Result;
use capabilities::Capabilities;
use futures::{future::BoxFuture, stream::FuturesUnordered, StreamExt};
use plan::{Candidate, Outcome, Selection, Step};
use reqwest::{Client, RequestBuilder, Response};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

/// What one adapter file exports.
struct Source {
    id: &'static str,
    label: &'static str,
    description: &'static str,
    /// Searched when the caller names no sources.
    default_on: bool,
    /// Deadline when the caller sets none.
    budget_ms: u64,
    /// How to switch the source on, shown while it is unconfigured.
    setup: &'static str,
    connect: for<'a> fn(&'a MeshService) -> Box<dyn SourceAdapter + 'a>,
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
    /// Declared capabilities that did not work for this query.
    degraded: Vec<&'static str>,
    /// Answer written by the source itself, when it was asked for one.
    summary: Option<String>,
}

trait SourceAdapter: Send + Sync {
    fn capabilities(&self) -> Capabilities;
    /// An unconfigured optional source is skipped without marking the result partial.
    fn configured(&self) -> bool {
        true
    }
    /// An adapter may opt into implicit searches only when usable by this caller.
    fn default_on(&self, declared: bool, _available: bool) -> bool {
        declared
    }
    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>>;
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Search {
    query: String,
    sources: Option<BTreeSet<String>>,
    /// Search only sources that declare all of these capabilities.
    #[serde(default)]
    require: BTreeSet<String>,
    /// Ask for an answer, not only hits. Read by adapters that declare the
    /// summary capability; none does yet.
    #[allow(dead_code)]
    #[serde(default)]
    summarize: bool,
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

type Connected<'a> = (&'static Source, Box<dyn SourceAdapter + 'a>);

fn connect(service: &MeshService) -> Vec<Connected<'_>> {
    adapters::ALL
        .iter()
        .map(|source| (*source, (source.connect)(service)))
        .collect()
}

pub(super) fn list(service: &MeshService) -> Value {
    let sources: Vec<_> = connect(service)
        .iter()
        .map(|(source, adapter)| {
            let capabilities = adapter.capabilities();
            let setup = if !plan::may_search(capabilities, service.native_full_access) {
                Some("Needs the owner's own access.")
            } else {
                (!adapter.configured()).then_some(source.setup)
            };
            describe(
                source,
                capabilities,
                setup,
                adapter.default_on(source.default_on, setup.is_none()),
            )
        })
        .collect();
    json!({"sources":sources,"capabilities":Capabilities::catalog()})
}

/// `setup` says what is missing; `None` means the source is ready.
fn describe(
    source: &Source,
    capabilities: Capabilities,
    setup: Option<&str>,
    default_on: bool,
) -> Value {
    let mut entry = json!({
        "id":source.id,"label":source.label,"description":source.description,
        "capabilities":capabilities,"configured":setup.is_none(),"default":default_on,
        "budget_ms":source.budget_ms
    });
    if let Some(setup) = setup {
        entry["setup"] = setup.into();
    }
    entry
}

pub(super) fn search_schema() -> Value {
    let ids: Vec<_> = adapters::ALL.iter().map(|source| source.id).collect();
    let known: Vec<_> = adapters::ALL
        .iter()
        .map(|source| format!("{}: {}", source.id, source.description))
        .collect();
    json!({
        "type":"object","required":["query"],"additionalProperties":false,
        "properties":{
            "query":{"type":"string","description":"Words to find. Each source interprets them its own way."},
            "sources":{"type":"array","uniqueItems":true,"items":{"type":"string","enum":ids},
                "description":format!("Where to search. If omitted, uses the defaults shown by federated_sources. {}", known.join(" "))},
            "require":{"type":"array","uniqueItems":true,"items":{"type":"string","enum":Capabilities::names()},
                "description":"Search only sources that declare all these capabilities; federated_sources lists them."},
            "summarize":{"type":"boolean","default":false,
                "description":"Ask sources with the summary capability for a written answer too."},
            "limit":{"type":"integer","minimum":1,"maximum":100,"default":20},
            "budget_ms":{"type":"integer","minimum":1,"maximum":plan::MAX_BUDGET_MS,
                "description":"Deadline for every source. By default each source has its own."},
            "source_budget_ms":{"type":"object","additionalProperties":{"type":"integer","minimum":1},
                "description":"Shorter per-source deadlines in milliseconds keyed by source ID."},
            "file_roots":{"type":"array","items":{"type":"string"}},
            "file_hosts":{"anyOf":[{"type":"string","enum":["local","*"]},{"type":"array","items":{"type":"string"}}]}
        }
    })
}

pub(super) async fn call(service: &MeshService, arguments: Value) -> Result<Value> {
    let request = serde_json::from_value(arguments)?;
    search(&connect(service), service.native_full_access, &request).await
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

async fn search(sources: &[Connected<'_>], owner: bool, request: &Search) -> Result<Value> {
    anyhow::ensure!(!request.query.trim().is_empty(), "query must not be empty");
    let candidates: Vec<_> = sources
        .iter()
        .map(|(source, adapter)| {
            let configured = adapter.configured();
            let capabilities = adapter.capabilities();
            let available = configured && plan::may_search(capabilities, owner);
            Candidate {
                id: source.id,
                default_on: adapter.default_on(source.default_on, available),
                budget_ms: source.budget_ms,
                configured,
                owner,
                capabilities,
            }
        })
        .collect();
    let steps = plan::plan(
        &candidates,
        &Selection {
            sources: request.sources.as_ref(),
            require: &request.require,
            budget_ms: request.budget_ms,
            source_budget_ms: &request.source_budget_ms,
        },
    )?;

    let mut pending = FuturesUnordered::new();
    let mut status = BTreeMap::new();
    let mut pages = BTreeMap::new();
    let mut summaries = BTreeMap::new();
    for step in steps {
        match step {
            Step::Skip { id, outcome } => {
                status.insert(id, outcome);
            }
            Step::Run { index, timeout_ms } => {
                let (source, adapter) = &sources[index];
                let budget = Duration::from_millis(timeout_ms);
                pending.push(async move {
                    let result =
                        tokio::time::timeout(budget, adapter.search(request, budget)).await;
                    (source.id, result)
                });
            }
        }
    }
    while let Some((id, result)) = pending.next().await {
        let outcome = match result {
            Ok(Ok(page)) => {
                let outcome = Outcome::of_page(&page);
                pages.insert(id, page.hits);
                if let Some(summary) = page.summary {
                    summaries.insert(id, crate::redact::redact_text(&summary).into_owned());
                }
                outcome
            }
            Ok(Err(error)) => Outcome::Error {
                message: error.to_string(),
            },
            Err(_) => Outcome::Timeout,
        };
        status.insert(id.to_owned(), outcome);
    }

    let partial = status.values().any(Outcome::is_partial);
    let (hits, truncated) = merge(pages, request.limit());
    let truncated = truncated || status.values().any(Outcome::is_truncated);
    let mut result =
        json!({"hits":hits,"source_status":status,"partial":partial,"truncated":truncated});
    if !summaries.is_empty() {
        result["summaries"] = json!(summaries);
    }
    Ok(result)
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
        fn capabilities(&self) -> Capabilities {
            Capabilities {
                search: self.0 != "disabled",
                ..Capabilities::NONE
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
                        summary: Some("short answer".into()),
                        degraded: vec!["semantic"],
                        ..Page::default()
                    }),
                }
            })
        }
    }

    const fn stub(id: &'static str) -> Source {
        Source {
            id,
            label: "",
            description: "",
            default_on: true,
            budget_ms: 30,
            setup: "set STUB_URL",
            connect: |_| unreachable!(),
        }
    }
    static OK: Source = stub("ok");
    static SLOW: Source = stub("slow");
    static ERROR: Source = stub("error");
    static DISABLED: Source = stub("disabled");

    #[tokio::test]
    async fn one_source_never_takes_the_others_down() {
        let request = serde_json::from_value(
            json!({"query":"test","sources":["ok","disabled","slow","error","missing"]}),
        )
        .unwrap();
        let sources: Vec<Connected<'_>> = [&SLOW, &OK, &ERROR, &DISABLED]
            .into_iter()
            .map(|source| (source, Box::new(Stub(source.id)) as Box<dyn SourceAdapter>))
            .collect();
        let result = search(&sources, true, &request).await.unwrap();
        assert_eq!(result["hits"][0]["source"], "ok");
        assert_eq!(result["summaries"], json!({"ok":"short answer"}));
        let status = &result["source_status"];
        assert_eq!(status["ok"]["degraded"], json!(["semantic"]));
        assert_eq!(status["slow"]["state"], "timeout");
        assert_eq!(
            status["error"],
            json!({"state":"error","message":"offline"})
        );
        assert_eq!(status["disabled"]["state"], "unsupported");
        assert_eq!(status["missing"]["state"], "unknown");
        assert_eq!(result["partial"], true);
    }

    #[test]
    fn every_adapter_file_is_registered_once() {
        let ids: Vec<_> = adapters::ALL.iter().map(|source| source.id).collect();
        let unique: BTreeSet<_> = ids.iter().collect();
        assert_eq!(unique.len(), ids.len());
        let files = std::fs::read_dir(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/federation/adapters"
        ))
        .unwrap()
        .count();
        assert_eq!(ids.len(), files);
        for source in adapters::ALL {
            assert!(!source.label.is_empty() && !source.description.is_empty());
        }
    }

    #[test]
    fn unconfigured_source_says_how_to_switch_it_on() {
        let off = describe(&OK, Capabilities::NONE, Some(OK.setup), false);
        assert_eq!(off["setup"], "set STUB_URL");
        assert!(describe(&OK, Capabilities::NONE, None, true)
            .get("setup")
            .is_none());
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

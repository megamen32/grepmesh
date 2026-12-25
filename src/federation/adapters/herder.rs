use super::super::mcp_client::{call_tool, env, non_empty, Endpoint};
use super::*;

pub(super) const SOURCE: Source = Source {
    id: "herder",
    label: "Agent sessions (herder)",
    description: "What agents and people said in every agent-herder session, all harnesses.",
    default_on: true,
    budget_ms: 10000,
    setup: "Set GREPMESH_HERDER_MCP_URL and GREPMESH_HERDER_TOKEN.",
    connect: |service| Box::new(Herder(&service.client)),
};

struct Herder<'a>(&'a Client);

impl SourceAdapter for Herder<'_> {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            search: true,
            indexed: true,
            semantic: true,
            read: true,
            private: true,
            ..Capabilities::NONE
        }
    }

    fn configured(&self) -> bool {
        endpoint(env("GREPMESH_HERDER_MCP_URL"), env("GREPMESH_HERDER_TOKEN")).is_some()
    }

    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            let endpoint =
                endpoint(env("GREPMESH_HERDER_MCP_URL"), env("GREPMESH_HERDER_TOKEN"))
                    .ok_or_else(|| anyhow::anyhow!("GREPMESH_HERDER_MCP_URL is not configured"))?;
            let value = call_tool(
                self.0,
                &endpoint,
                "search_transcripts",
                arguments(request),
                budget,
            )
            .await?;
            page(value, request.limit())
        })
    }
}

/// Configured by a non-empty URL; the bearer token is optional.
fn endpoint(url: Option<String>, token: Option<String>) -> Option<Endpoint> {
    Some(Endpoint {
        url: non_empty(url)?,
        header: non_empty(token).map(|token| ("Authorization", format!("Bearer {token}"))),
    })
}

fn arguments(request: &Search) -> Value {
    json!({"query": request.query, "mode": "hybrid", "limit": request.limit()})
}

fn page(value: Value, limit: usize) -> Result<Page> {
    let rows = value["results"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("Herder response has no results array"))?;
    let hits: Vec<Hit> = rows.iter().filter_map(hit_of).take(limit).collect();
    Ok(Page {
        partial: hits.is_empty() && value["complete"] == false,
        truncated: value["has_more"] == true,
        degraded: degraded(&value),
        hits,
        ..Page::default()
    })
}

fn degraded(value: &Value) -> Vec<&'static str> {
    match value.get("semantic") {
        None | Some(Value::Null) => vec![],
        Some(state) if matches!(state.as_str(), Some("available" | "ok")) => vec![],
        Some(_) => vec!["semantic"],
    }
}

fn hit_of(row: &Value) -> Option<Hit> {
    let session_ref = row["session_ref"].as_str()?;
    let text = row["excerpt"].as_str().unwrap_or_default();
    let session = row["session_id"].as_str().unwrap_or(session_ref);
    let title = match row["harness"].as_str() {
        Some(harness) => format!("{harness} · {session}"),
        None => session.to_owned(),
    };
    Some(Hit {
        source: "herder",
        id: format!("herder:{session_ref}:{text}"),
        title,
        snippet: excerpt(&text.replace(['‹', '›'], "")),
        score: 0.0,
        timestamp: None,
        key: Some(session_ref.to_owned()),
        revision: None,
        locator: json!({
            "tool": "session_messages",
            "session_ref": session_ref,
            "session_id": row["session_id"],
            "harness": row["harness"]
        }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Value {
        json!({"complete":false,"coverage":"partial","has_more":false,"mode":"hybrid",
            "semantic":"unavailable","total_hits":3,"results":[{
                "excerpt":"…r METHOD_INVALID) via ‹Keenable›.","harness":"opencode","score":1,
                "session_id":"ses_d9","session_ref":"session:0141","source":"exact","text":"…"}]})
    }

    #[test]
    fn endpoint_needs_a_url_and_takes_an_optional_token() {
        assert!(endpoint(None, Some("t".into())).is_none());
        assert!(endpoint(Some("  ".into()), None).is_none());
        let open = endpoint(Some(" http://herder/mcp ".into()), None).unwrap();
        assert_eq!(open.url, "http://herder/mcp");
        assert!(open.header.is_none());
        let bearer = endpoint(Some("http://herder/mcp".into()), Some(" tok ".into())).unwrap();
        assert_eq!(
            bearer.header,
            Some(("Authorization", "Bearer tok".to_owned()))
        );
    }

    #[test]
    fn arguments_ask_for_hybrid_search_with_the_limit() {
        let request: Search =
            serde_json::from_value(json!({"query":"Keenable","limit":7})).unwrap();
        assert_eq!(
            arguments(&request),
            json!({"query":"Keenable","mode":"hybrid","limit":7})
        );
    }

    #[test]
    fn maps_excerpts_and_keeps_rank_order() {
        let page = page(sample(), 5).unwrap();
        let hit = &page.hits[0];
        assert_eq!(
            hit.id,
            "herder:session:0141:…r METHOD_INVALID) via ‹Keenable›."
        );
        assert_eq!(hit.title, "opencode · ses_d9");
        assert_eq!(hit.snippet, "…r METHOD_INVALID) via Keenable.");
        assert_eq!(hit.key.as_deref(), Some("session:0141"));
        assert_eq!(hit.locator["tool"], "session_messages");
        assert_eq!(hit.locator["session_ref"], "session:0141");
        assert_eq!(hit.locator["session_id"], "ses_d9");
        assert_eq!(hit.locator["harness"], "opencode");
    }

    #[test]
    fn title_falls_back_to_the_session_ref() {
        let value = json!({"results":[{"excerpt":"x","session_ref":"session:0141"}]});
        let page = page(value, 5).unwrap();
        assert_eq!(page.hits[0].title, "session:0141");
        assert!(page.hits[0].locator["harness"].is_null());
    }

    #[test]
    fn rows_without_a_session_ref_are_skipped() {
        let value = json!({"results":[{"excerpt":"lost"}]});
        assert!(page(value, 5).unwrap().hits.is_empty());
    }

    #[test]
    fn partial_only_when_incomplete_and_empty() {
        let empty = json!({"complete":false,"results":[]});
        assert!(page(empty, 5).unwrap().partial);
        assert!(!page(sample(), 5).unwrap().partial);
        let done = json!({"complete":true,"results":[]});
        assert!(!page(done, 5).unwrap().partial);
    }

    #[test]
    fn truncated_follows_has_more() {
        let mut value = sample();
        value["has_more"] = json!(true);
        assert!(page(value, 5).unwrap().truncated);
        assert!(!page(sample(), 5).unwrap().truncated);
    }

    #[test]
    fn semantic_state_other_than_available_degrades() {
        assert_eq!(degraded(&sample()), vec!["semantic"]);
        assert!(degraded(&json!({"semantic":"available"})).is_empty());
        assert!(degraded(&json!({"semantic":"ok"})).is_empty());
        assert!(degraded(&json!({"results":[]})).is_empty());
    }

    #[test]
    fn missing_results_array_is_an_error() {
        let error = page(json!({"total_hits":0}), 5).err().unwrap();
        assert_eq!(error.to_string(), "Herder response has no results array");
    }
}

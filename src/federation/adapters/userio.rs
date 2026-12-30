use super::super::mcp_client::{call_tool, env, non_empty, Endpoint};
use super::*;

pub(super) const SOURCE: Source = Source {
    id: "userio",
    label: "Messages (UserIO)",
    description: "The owner's chats and mail: Telegram, VK, WhatsApp, Matrix, e-mail and others.",
    default_on: true,
    budget_ms: 6000,
    setup: "Set GREPMESH_USERIO_MCP_URL and GREPMESH_USERIO_TOKEN.",
    connect: |service| Box::new(UserIo(&service.client)),
};

struct UserIo<'a>(&'a Client);

impl SourceAdapter for UserIo<'_> {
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
        endpoint(env("GREPMESH_USERIO_MCP_URL"), env("GREPMESH_USERIO_TOKEN")).is_some()
    }

    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            let endpoint =
                endpoint(env("GREPMESH_USERIO_MCP_URL"), env("GREPMESH_USERIO_TOKEN"))
                    .ok_or_else(|| anyhow::anyhow!("GREPMESH_USERIO_MCP_URL is not configured"))?;
            let value = call_tool(
                self.0,
                &endpoint,
                "userio.channels.search",
                arguments(request),
                budget,
            )
            .await?;
            page(value, request.limit())
        })
    }
}

/// Both the URL and the bearer token are required.
fn endpoint(url: Option<String>, token: Option<String>) -> Option<Endpoint> {
    Some(Endpoint {
        url: non_empty(url)?,
        header: Some(("Authorization", format!("Bearer {}", non_empty(token)?))),
    })
}

fn arguments(request: &Search) -> Value {
    let query: String = request.query.chars().take(256).collect();
    json!({"query": query, "scope": "message", "mode": "hybrid", "limit": request.limit()})
}

fn page(value: Value, limit: usize) -> Result<Page> {
    if value["ok"] == false {
        anyhow::bail!(
            "{}",
            value["error"].as_str().unwrap_or("UserIO search failed")
        );
    }
    let rows = value["results"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("UserIO response has no results array"))?;
    Ok(Page {
        truncated: rows.len() >= limit,
        hits: rows.iter().filter_map(hit_of).take(limit).collect(),
        degraded: if value["semantic"]["available"] == false {
            vec!["semantic"]
        } else {
            vec![]
        },
        ..Page::default()
    })
}

fn hit_of(row: &Value) -> Option<Hit> {
    let conversation = row["conversation_id"].as_str()?;
    let message = row["message_id"].as_str()?;
    Some(Hit {
        source: "userio",
        id: format!("userio:{conversation}:{message}"),
        title: title(row).unwrap_or_else(|| conversation.to_owned()),
        snippet: excerpt(row["snippet"].as_str().unwrap_or_default()),
        score: 0.0,
        timestamp: timestamp(row.get("received_at")),
        key: Some(conversation.to_owned()),
        revision: None,
        locator: json!({
            "tool": "userio.channels.read",
            "conversation_id": conversation,
            "message_id": message,
            "url": row["deep_link"]
        }),
    })
}

fn title(row: &Value) -> Option<String> {
    let channel = row["channel"].as_str();
    let name = row["display_name"]
        .as_str()
        .or_else(|| row["sender"].as_str());
    match (channel, name) {
        (Some(channel), Some(name)) => Some(format!("{channel} · {name}")),
        (Some(only), None) | (None, Some(only)) => Some(only.to_owned()),
        (None, None) => None,
    }
}

/// Seconds become integer milliseconds; anything else passes through.
fn timestamp(received: Option<&Value>) -> Option<Value> {
    received.map(|value| match value.as_f64() {
        Some(seconds) => json!((seconds * 1000.0).round() as i64),
        None => value.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Value {
        json!({"ok":true,"scope":"message","results":[{"conversation_id":"c1","message_id":"m1",
            "source":"telegram","channel":"telegram","display_name":"Demo chat","sender":"Demo",
            "author":"Demo","received_at":1766600000.5,"snippet":"cedar canary",
            "match_type":"exact","score":0.9,"deep_link":"https://msg.example/app/chat/c1?m=m1"}],
            "semantic":{"available":false},"mode_used":"text","limit":50})
    }

    #[test]
    fn endpoint_needs_both_url_and_token() {
        assert!(endpoint(None, Some("t".into())).is_none());
        assert!(endpoint(Some("https://u/mcp".into()), Some(" ".into())).is_none());
        let ready = endpoint(Some(" https://u/mcp ".into()), Some(" tok ".into())).unwrap();
        assert_eq!(ready.url, "https://u/mcp");
        assert_eq!(
            ready.header,
            Some(("Authorization", "Bearer tok".to_owned()))
        );
    }

    #[test]
    fn arguments_cut_the_query_to_256_characters() {
        let long: String = "é".repeat(300);
        let request: Search = serde_json::from_value(json!({"query":long,"limit":9})).unwrap();
        let args = arguments(&request);
        assert_eq!(args["query"].as_str().unwrap().chars().count(), 256);
        assert_eq!(args["scope"], "message");
        assert_eq!(args["mode"], "hybrid");
        assert_eq!(args["limit"], 9);
    }

    #[test]
    fn maps_messages_to_hits() {
        let page = page(sample(), 50).unwrap();
        let hit = &page.hits[0];
        assert_eq!(hit.id, "userio:c1:m1");
        assert_eq!(hit.title, "telegram · Demo chat");
        assert_eq!(hit.snippet, "cedar canary");
        assert_eq!(hit.timestamp, Some(json!(1766600000500i64)));
        assert_eq!(hit.key.as_deref(), Some("c1"));
        assert_eq!(hit.locator["tool"], "userio.channels.read");
        assert_eq!(hit.locator["conversation_id"], "c1");
        assert_eq!(hit.locator["message_id"], "m1");
        assert_eq!(hit.locator["url"], "https://msg.example/app/chat/c1?m=m1");
        assert_eq!(page.degraded, vec!["semantic"]);
        assert!(!page.partial);
    }

    #[test]
    fn title_falls_back_to_sender_then_conversation() {
        let row = json!({"conversation_id":"c2","message_id":"m2","channel":"vk","sender":"Ann"});
        assert_eq!(hit_of(&row).unwrap().title, "vk · Ann");
        let bare = json!({"conversation_id":"c3","message_id":"m3"});
        assert_eq!(hit_of(&bare).unwrap().title, "c3");
    }

    #[test]
    fn non_numeric_timestamp_passes_through() {
        let row =
            json!({"conversation_id":"c","message_id":"m","received_at":"2026-12-24T10:00:00Z"});
        assert_eq!(
            hit_of(&row).unwrap().timestamp,
            Some(json!("2026-12-24T10:00:00Z"))
        );
    }

    #[test]
    fn semantic_available_is_not_degraded_and_limit_marks_truncation() {
        let mut value = sample();
        value["semantic"] = json!({"available":true});
        let page = page(value, 1).unwrap();
        assert!(page.degraded.is_empty());
        assert!(page.truncated);
    }

    #[test]
    fn disabled_capability_becomes_an_error_with_its_text() {
        let error = page(json!({"ok":false,"error":"search_capability_disabled"}), 5)
            .err()
            .unwrap();
        assert_eq!(error.to_string(), "search_capability_disabled");
    }

    #[test]
    fn missing_results_array_is_an_error() {
        let error = page(json!({"ok":true}), 5).err().unwrap();
        assert_eq!(error.to_string(), "UserIO response has no results array");
    }
}

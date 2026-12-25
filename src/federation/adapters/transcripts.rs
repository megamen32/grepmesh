use super::*;
use std::{path::PathBuf, process::Stdio};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
};

pub(super) const SOURCE: Source = Source {
    id: "transcripts",
    label: "Local transcripts",
    description: "Agent session logs on this host: messages with every word, one hit per session.",
    default_on: true,
    budget_ms: 4000,
    setup: "No agent session logs here. Set GREPMESH_TRANSCRIPT_ROOTS.",
    connect: |_| Box::new(Transcripts::from_env()),
};

pub(super) struct Transcripts(pub Vec<PathBuf>);

impl Transcripts {
    pub(super) fn from_env() -> Self {
        let paths = std::env::var_os("GREPMESH_TRANSCRIPT_ROOTS")
            .map(|value| std::env::split_paths(&value).collect())
            .unwrap_or_else(|| {
                std::env::var_os("HOME")
                    .map(PathBuf::from)
                    .map(|home| {
                        vec![
                            home.join(".codex/sessions"),
                            home.join(".claude/projects"),
                            home.join(".agent-herder/transcripts"),
                        ]
                    })
                    .unwrap_or_default()
            });
        Self(paths)
    }
}

impl SourceAdapter for Transcripts {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            search: true,
            live: true,
            read: true,
            ..Capabilities::NONE
        }
    }

    fn configured(&self) -> bool {
        self.0.iter().any(|root| root.exists())
    }

    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            let deadline =
                tokio::time::Instant::now() + budget.saturating_sub(Duration::from_millis(10));
            let mut roots = Vec::new();
            for root in &self.0 {
                if tokio::fs::metadata(root).await.is_ok() {
                    roots.push(root);
                }
            }
            anyhow::ensure!(!roots.is_empty(), "no transcript roots available");
            // Herder exports retain the original harness JSONL. Ripgrep prefilters
            // on the most selective term; decoded message text must contain
            // every term. Hits are ranked and collapsed to one per session so a
            // single query returns the sessions worth restoring.
            let terms = query_terms(&request.query);
            anyhow::ensure!(!terms.is_empty(), "query has no searchable terms");
            let anchor = anchor_term(&terms);
            let escaped = serde_json::to_string(anchor)?;
            let mut child = Command::new("rg")
                .args([
                    "--no-config",
                    "--json",
                    "--hidden",
                    "--no-ignore",
                    // No --sort: sorting forces one thread and timed out on
                    // 1.3 GB of Codex logs. Recency is applied when ranking.
                    "--glob",
                    "*.jsonl",
                    "-i",
                    "-F",
                    "-e",
                ])
                .arg(&escaped[1..escaped.len() - 1])
                .arg("--")
                .args(roots)
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()?;
            let mut lines = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
            let phrase = request.query.trim().to_lowercase();
            let mut candidates: Vec<Hit> = Vec::new();
            let mut seen = BTreeSet::new();
            let mut timed_out = false;
            let mut capped = false;
            loop {
                let line = match tokio::time::timeout_at(deadline, lines.next_line()).await {
                    Ok(Ok(Some(line))) => line,
                    Ok(Ok(None)) => break,
                    Ok(Err(err)) => return Err(err.into()),
                    Err(_) => {
                        timed_out = true;
                        break;
                    }
                };
                if let Some(hit) = parse_match(&line, &terms, &phrase) {
                    // A Herder export repeats the native JSONL message.
                    if !seen.insert(hit.id.clone()) {
                        continue;
                    }
                    candidates.push(hit);
                    if candidates.len() >= MAX_CANDIDATES {
                        // Enough candidates: partial, but not a timeout.
                        capped = true;
                        break;
                    }
                }
            }
            let mut incomplete = timed_out || capped;
            if !incomplete {
                match child.wait().await?.code() {
                    Some(0 | 1) => {}
                    _ if !candidates.is_empty() => incomplete = true,
                    _ => anyhow::bail!("transcript scan failed"),
                }
            }
            let sessions = best_per_session(drop_boilerplate(candidates));
            Ok(rank_sessions(
                sessions,
                request.limit(),
                incomplete,
                timed_out,
            ))
        })
    }
}

/// Stop collecting after this many matching messages.
const MAX_CANDIDATES: usize = 4000;
/// Text repeated in this many sessions is injected boilerplate, not memory.
const BOILERPLATE_SESSIONS: usize = 3;
/// Longer messages are pasted instructions or logs, not conversation.
const MAX_MESSAGE_CHARS: usize = 12_000;

/// Remove messages whose exact text recurs across sessions (system prompts,
/// AGENTS.md dumps, standing instructions pasted into every session).
fn drop_boilerplate(candidates: Vec<Hit>) -> Vec<Hit> {
    let mut sessions_by_text: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for hit in &candidates {
        if let (Some(digest), Some(session)) = (hit.revision.as_deref(), hit.key.as_deref()) {
            sessions_by_text.entry(digest).or_default().insert(session);
        }
    }
    let boilerplate: BTreeSet<String> = sessions_by_text
        .into_iter()
        .filter(|(_, sessions)| sessions.len() >= BOILERPLATE_SESSIONS)
        .map(|(digest, _)| digest.to_owned())
        .collect();
    candidates
        .into_iter()
        .filter(|hit| {
            hit.revision
                .as_ref()
                .is_none_or(|digest| !boilerplate.contains(digest))
        })
        .map(|hit| Hit {
            revision: None,
            ..hit
        })
        .collect()
}

/// Keep the best message of each session and count its matching messages.
fn best_per_session(candidates: Vec<Hit>) -> Vec<(Hit, usize)> {
    let mut sessions: BTreeMap<String, (Hit, usize)> = BTreeMap::new();
    for hit in candidates {
        let session = hit.key.clone().unwrap_or_else(|| hit.id.clone());
        match sessions.get_mut(&session) {
            Some((best, count)) => {
                *count += 1;
                let newer = timestamp_key(&hit.timestamp) > timestamp_key(&best.timestamp);
                if hit.score > best.score || (hit.score == best.score && newer) {
                    *best = hit;
                }
            }
            None => {
                sessions.insert(session, (hit, 1));
            }
        }
    }
    sessions.into_values().collect()
}

fn text_digest(text: &str) -> String {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    text.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

/// Lowercased, de-duplicated query terms; quotes are ignored.
fn query_terms(query: &str) -> Vec<String> {
    let mut seen = BTreeSet::new();
    query
        .split_whitespace()
        .map(|term| {
            term.trim_matches(|c: char| c == '"' || c == '\'')
                .to_lowercase()
        })
        .filter(|term| term.chars().count() >= 2 && seen.insert(term.clone()))
        .collect()
}

/// The longest term is usually the most selective ripgrep prefilter.
fn anchor_term(terms: &[String]) -> &str {
    terms
        .iter()
        .max_by_key(|term| term.chars().count())
        .map(String::as_str)
        .unwrap_or_default()
}

/// Term coverage, capped frequency and an exact-phrase bonus.
fn score_text(text: &str, terms: &[String], phrase: &str) -> Option<f64> {
    let counts: Vec<usize> = terms
        .iter()
        .map(|term| text.matches(term.as_str()).count())
        .collect();
    if counts.contains(&0) {
        return None;
    }
    let frequency: f64 = counts.iter().map(|count| (*count).min(4) as f64).sum();
    let bonus = if terms.len() > 1 && text.contains(phrase) {
        4.0
    } else {
        0.0
    };
    Some(frequency / terms.len() as f64 + bonus)
}

/// Sessions with more matching messages rank higher; newer wins ties.
fn rank_sessions(
    sessions: Vec<(Hit, usize)>,
    limit: usize,
    partial: bool,
    timed_out: bool,
) -> Page {
    let mut hits: Vec<Hit> = sessions
        .into_iter()
        .map(|(mut hit, count)| {
            hit.score += (count as f64).ln_1p();
            hit.locator["matches"] = json!(count);
            hit
        })
        .collect();
    hits.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| timestamp_key(&b.timestamp).cmp(&timestamp_key(&a.timestamp)))
    });
    let truncated = hits.len() > limit;
    hits.truncate(limit);
    Page {
        hits,
        partial,
        truncated,
        timed_out,
        ..Page::default()
    }
}

fn timestamp_key(value: &Option<Value>) -> String {
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
        None => String::new(),
    }
}

fn parse_match(line: &str, terms: &[String], phrase: &str) -> Option<Hit> {
    let event: Value = serde_json::from_str(line).ok()?;
    if event["type"] != "match" {
        return None;
    }
    let path = event.pointer("/data/path/text")?.as_str()?;
    let line_number = event.pointer("/data/line_number")?.as_u64()?;
    let record: Value = serde_json::from_str(event.pointer("/data/lines/text")?.as_str()?).ok()?;
    let message = match record["type"].as_str()? {
        "response_item" if record.pointer("/payload/type")?.as_str()? == "message" => {
            &record["payload"]
        }
        "user" | "assistant" => &record["message"],
        _ => return None,
    };
    let role = message["role"].as_str()?;
    if !matches!(role, "user" | "assistant") {
        return None;
    }
    let content = &message["content"];
    let text = if let Some(text) = content.as_str() {
        text.to_owned()
    } else {
        content
            .as_array()?
            .iter()
            .filter_map(|item| item["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n")
    };
    // Redact the whole message before excerpting so a cut cannot leave a
    // partial credential below the detector's length threshold.
    let text = crate::redact::redact_text(&text).into_owned();
    let trimmed = text.trim_start();
    if trimmed.starts_with('<')
        || trimmed.starts_with("# AGENTS.md instructions")
        || text.chars().count() > MAX_MESSAGE_CHARS
    {
        return None;
    }
    let lower = text.to_lowercase();
    let score = score_text(&lower, terms, phrase)?;
    let focus = if lower.contains(phrase) {
        phrase
    } else {
        anchor_term(terms)
    };
    let offset = lower.find(focus).unwrap_or(0);
    // Lowercasing may change UTF-8 byte lengths. Use the original text when
    // possible and otherwise keep the excerpt on a valid character boundary.
    let start = text
        .char_indices()
        .map(|(i, _)| i)
        .take_while(|i| *i <= offset.saturating_sub(80))
        .last()
        .unwrap_or(0);
    let title = PathBuf::from(path)
        .file_name()?
        .to_string_lossy()
        .into_owned();
    let session = record["sessionId"].as_str().or_else(|| {
        title
            .strip_suffix(".jsonl")
            .and_then(|name| name.get(name.len().saturating_sub(36)..))
    })?;
    let message_id = record["uuid"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| line_number.to_string());
    Some(Hit {
        source: "transcripts",
        id: format!("session:{session}:{message_id}"),
        title: title.clone(),
        snippet: excerpt(&text[start..]),
        score,
        timestamp: record.get("timestamp").cloned(),
        key: Some(session.to_owned()),
        // Carries the text digest until boilerplate filtering clears it.
        revision: Some(text_digest(&text)),
        locator: json!({"path":path,"line":line_number,"session_id":session,"role":role}),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reads_codex_claude_and_export_messages_without_tool_outputs() {
        let dir = tempfile::tempdir().unwrap();
        let codex = json!({"type":"response_item","timestamp":"2026-11-30T01:00:00Z",
            "payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"cedar canary"}]}});
        let tool = json!({"type":"response_item","payload":{"type":"function_call_output","output":"cedar canary"}});
        let claude = json!({"type":"user","sessionId":"claude-fixture","uuid":"message-id",
            "message":{"role":"user","content":"Cedar canary"}});
        std::fs::write(
            dir.path()
                .join("rollout-2026-11-30T01-00-00-11111111-2222-3333-4444-555555555555.jsonl"),
            format!("{codex}\n{tool}\n"),
        )
        .unwrap();
        std::fs::create_dir(dir.path().join("exports")).unwrap();
        std::fs::write(
            dir.path().join("exports/claude.jsonl"),
            format!("{claude}\n"),
        )
        .unwrap();
        let request = serde_json::from_value(json!({"query":"cedar canary"})).unwrap();
        let page = Transcripts(vec![dir.path().into()])
            .search(&request, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(page.hits.len(), 2);
        assert!(page
            .hits
            .iter()
            .any(|hit| hit.id == "session:claude-fixture:message-id"));
        assert!(page
            .hits
            .iter()
            .any(|hit| hit.locator["role"] == "assistant"));
    }

    #[tokio::test]
    async fn matches_all_terms_in_any_order_and_collapses_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let line = |uuid: &str, text: &str| {
            json!({"type":"user","sessionId":"s1","uuid":uuid,"timestamp":"2026-12-01T00:00:00Z",
                "message":{"role":"user","content":text}})
        };
        let other = json!({"type":"assistant","sessionId":"s2","uuid":"x",
            "message":{"role":"assistant","content":"OAuth only, nothing else"}});
        std::fs::write(
            dir.path().join("a.jsonl"),
            format!(
                "{}\n{}\n{other}\n",
                line("m1", "fix the claude.ai OAuth flow in agent-herder"),
                line(
                    "m2",
                    "agent-herder OAuth claude.ai agent-herder OAuth claude.ai"
                ),
            ),
        )
        .unwrap();
        let request =
            serde_json::from_value(json!({"query":"OAuth agent-herder claude.ai"})).unwrap();
        let page = Transcripts(vec![dir.path().into()])
            .search(&request, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(
            page.hits.len(),
            1,
            "s2 lacks two terms; s1 collapses to one hit"
        );
        assert_eq!(page.hits[0].locator["session_id"], "s1");
        assert_eq!(page.hits[0].locator["matches"], 2);
        assert!(
            page.hits[0].id.ends_with(":m2"),
            "denser message is the best excerpt"
        );
    }

    #[test]
    fn terms_are_lowercased_deduplicated_and_anchor_is_longest() {
        let terms = query_terms("OAuth \"oauth\" claude.ai a");
        assert_eq!(terms, vec!["oauth", "claude.ai"]);
        assert_eq!(anchor_term(&terms), "claude.ai");
        assert!(score_text("x claude.ai", &terms, "oauth claude.ai").is_none());
        let phrase = score_text("oauth claude.ai", &terms, "oauth claude.ai").unwrap();
        let loose = score_text("claude.ai then oauth", &terms, "oauth claude.ai").unwrap();
        assert!(phrase > loose);
    }

    #[tokio::test]
    async fn text_repeated_across_sessions_is_dropped_as_boilerplate() {
        let dir = tempfile::tempdir().unwrap();
        let message = |session: &str, text: &str| {
            json!({"type":"user","sessionId":session,"uuid":format!("{session}-m"),
                "message":{"role":"user","content":text}})
            .to_string()
        };
        let mut lines: Vec<String> = ["a", "b", "c"]
            .iter()
            .map(|session| message(session, "standing rule: retry with fallback"))
            .collect();
        lines.push(message("d", "design the retry and fallback chain"));
        lines.push(message(
            "e",
            "<environment_context>retry fallback</environment_context>",
        ));
        std::fs::write(dir.path().join("x.jsonl"), lines.join("\n") + "\n").unwrap();
        let request = serde_json::from_value(json!({"query":"retry fallback"})).unwrap();
        let page = Transcripts(vec![dir.path().into()])
            .search(&request, Duration::from_secs(2))
            .await
            .unwrap();
        let sessions: Vec<_> = page
            .hits
            .iter()
            .map(|hit| hit.locator["session_id"].clone())
            .collect();
        assert_eq!(sessions, vec![json!("d")]);
        assert!(page.hits[0].revision.is_none());
    }

    #[tokio::test]
    async fn the_same_message_in_two_files_counts_once() {
        let dir = tempfile::tempdir().unwrap();
        let message = |uuid: &str| {
            json!({"type":"user","sessionId":"s","uuid":uuid,
                "message":{"role":"user","content":"retry fallback"}})
            .to_string()
        };
        std::fs::write(
            dir.path().join("a.jsonl"),
            format!("{}\n{}\n", message("m1"), message("m2")),
        )
        .unwrap();
        std::fs::write(dir.path().join("b.jsonl"), format!("{}\n", message("m1"))).unwrap();
        let request = serde_json::from_value(json!({"query":"retry fallback"})).unwrap();
        let page = Transcripts(vec![dir.path().into()])
            .search(&request, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(page.hits[0].locator["matches"], 2);
    }
}

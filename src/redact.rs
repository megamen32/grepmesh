//! Secret redaction for every tool response.
//!
//! GrepMesh indexes whole home directories, so credential files and logs can
//! match a query. Results go to AI callers and their transcripts; secrets must
//! never leave in clear text. The functions here are pure: they rewrite string
//! values and leave structure, paths and line numbers intact so the caller can
//! still see *where* a credential lives.

use regex::Regex;
use serde_json::Value;
use std::sync::LazyLock;

pub(crate) const MASK: &str = "[REDACTED]";

/// Standalone token shapes: JWTs and well-known provider key prefixes.
static TOKEN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}",
        r"|\b(?:sk-(?:ant-|proj-)?|gh[pousr]_|github_pat_|glpat-|xox[abposr]-|AKIA|AIza|ya29\.)[A-Za-z0-9_\-.]{16,}",
        r"|-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?(?:-----END [A-Z ]*PRIVATE KEY-----|$)",
    ))
    .expect("valid token regex")
});

/// `name: value`, `name=value` and JSON `"name":"value"` where the name says
/// it holds a secret. Group 1 keeps the name and separator.
static ASSIGNMENT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r#"(?i)((?:access|refresh|id|auth|bearer|session|api|client|private)?[_-]?"#,
        r#"(?:token|secret|password|passwd|api[_-]?key|private[_-]?key|authorization|cookie)"#,
        r#"[A-Za-z0-9_-]*["']?\s*[:=]\s*(?:Bearer\s+|Basic\s+)?)"#,
        // A quoted value is a secret whatever its length or spaces; an
        // unquoted one needs 8+ characters to spare ordinary code.
        // An unclosed quote masks to the end of the line (multi-line values).
        r#"("[^"\n]+"?|'[^'\n]+'?|[^\s"',;&]{8,})"#,
    ))
    .expect("valid assignment regex")
});

/// Mask secrets in one string; returns the input unchanged when clean.
pub(crate) fn redact_text(text: &str) -> std::borrow::Cow<'_, str> {
    let pass = TOKEN.replace_all(text, MASK);
    match ASSIGNMENT.replace_all(&pass, |caps: &regex::Captures| {
        let value = &caps[2];
        let open = value
            .chars()
            .next()
            .filter(|c| matches!(c, '"' | '\''))
            .map(String::from)
            .unwrap_or_default();
        let close = if !open.is_empty() && value.len() > 1 && value.ends_with(open.as_str()) {
            open.clone()
        } else {
            String::new()
        };
        if value.trim_matches(|c| c == '"' || c == '\'') == MASK {
            caps[0].to_owned()
        } else {
            format!("{}{open}{MASK}{close}", &caps[1])
        }
    }) {
        std::borrow::Cow::Borrowed(_) => pass,
        std::borrow::Cow::Owned(owned) => std::borrow::Cow::Owned(owned),
    }
}

/// Mask secrets in every string of a JSON value.
pub(crate) fn redact_value(value: Value) -> Value {
    match value {
        Value::String(text) => match redact_text(&text) {
            std::borrow::Cow::Borrowed(_) => Value::String(text),
            std::borrow::Cow::Owned(clean) => Value::String(clean),
        },
        Value::Array(items) => Value::Array(redact_lines(items)),
        Value::Object(map) => {
            Value::Object(map.into_iter().map(|(k, v)| (k, redact_value(v))).collect())
        }
        other => other,
    }
}

const PEM_BEGIN: &str = "PRIVATE KEY-----";
const PEM_END: &str = "-----END ";

/// Search results return a file one line per array element, so a private key
/// body spans elements. Mask every string of an element while a PEM block is
/// open; paths stay so the caller can still see where the key lives.
fn redact_lines(items: Vec<Value>) -> Vec<Value> {
    let mut open = false;
    let mut document: Option<String> = None;
    items
        .into_iter()
        .map(|item| {
            // Containers recurse; only line-like elements carry PEM state.
            if has_array(&item) {
                return redact_value(item);
            }
            // State never crosses from one file's result into another's.
            let path = item.get("path").and_then(Value::as_str).map(str::to_owned);
            if path.is_some() && path != document {
                open = false;
            }
            document = path.or(document.take());
            let text = strings(&item).join("\n");
            let begins = text.contains("-----BEGIN") && text.contains(PEM_BEGIN);
            let inside = open || begins;
            open = inside && !text.contains(PEM_END);
            if inside {
                mask_all(item)
            } else {
                redact_value(item)
            }
        })
        .collect()
}

fn has_array(value: &Value) -> bool {
    match value {
        Value::Array(_) => true,
        Value::Object(map) => map.values().any(has_array),
        _ => false,
    }
}

fn strings(value: &Value) -> Vec<&str> {
    match value {
        Value::String(text) => vec![text.as_str()],
        Value::Array(items) => items.iter().flat_map(strings).collect(),
        Value::Object(map) => map.values().flat_map(strings).collect(),
        _ => Vec::new(),
    }
}

fn mask_all(value: Value) -> Value {
    match value {
        Value::String(_) => Value::String(MASK.to_owned()),
        Value::Array(items) => Value::Array(items.into_iter().map(mask_all).collect()),
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(k, v)| {
                    let keep = matches!(k.as_str(), "path" | "host_id" | "source_host" | "loc");
                    (k, if keep { v } else { mask_all(v) })
                })
                .collect(),
        ),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn masks_jwts_provider_keys_and_named_secrets() {
        let jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhZG1pbiJ9.c2lnbmF0dXJlc2ln";
        let line = format!(
            r#"{{"accessToken":"{jwt}","refreshToken":"abcdefgh12345678","scopes":["user:mcp_servers"]}}"#
        );
        let clean = redact_text(&line);
        assert!(!clean.contains(jwt), "{clean}");
        assert!(!clean.contains("abcdefgh12345678"), "{clean}");
        assert!(clean.contains("user:mcp_servers"));
        for secret in [
            "GREPMESH_PEER_TOKEN=0123456789abcdef",
            "Authorization: Bearer 0123456789abcdefXYZ",
            "key ghp_0123456789abcdefghijABCDEF",
            "use sk-ant-api03-0123456789abcdefghij",
            "password = hunter2hunter2",
        ] {
            let clean = redact_text(secret);
            assert!(clean.contains(MASK), "{secret} -> {clean}");
        }
    }

    #[test]
    fn leaves_ordinary_text_and_paths_alone() {
        for text in [
            "agent-herder OAuth claude.ai retry fallback",
            "/home/roomhacker/.claude/.credentials.json",
            "token budget is 1500 ms",
            "fn tokenize(query: &str)",
        ] {
            assert_eq!(redact_text(text), text);
        }
    }

    #[test]
    fn walks_nested_json_without_changing_structure() {
        let value =
            json!({"results":[{"path":"/x/.env","line":3,"data":"API_KEY=abcdefgh12345678"}]});
        let clean = redact_value(value);
        assert_eq!(clean["results"][0]["path"], "/x/.env");
        assert_eq!(clean["results"][0]["line"], 3);
        assert_eq!(clean["results"][0]["data"], format!("API_KEY={MASK}"));
    }

    #[test]
    fn quoted_values_are_masked_whole_and_keep_quotes() {
        assert_eq!(
            redact_text(r#"PASSWORD="two words here""#),
            format!(r#"PASSWORD="{MASK}""#)
        );
        assert_eq!(redact_text("secret = 'abc'"), format!("secret = '{MASK}'"));
    }

    #[test]
    fn private_key_split_across_line_objects_is_masked() {
        let value = json!({"chunks":[{"path":"/k","lines":[
            {"line":1,"text":"before"},
            {"line":2,"text":"-----BEGIN OPENSSH PRIVATE KEY-----"},
            {"line":3,"text":"b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAE"},
            {"line":4,"text":"-----END OPENSSH PRIVATE KEY-----"},
            {"line":5,"text":"after"}]}]});
        let clean = redact_value(value);
        let lines = &clean["chunks"][0]["lines"];
        assert_eq!(lines[0]["text"], "before");
        assert_eq!(lines[2]["text"], MASK);
        assert_eq!(lines[2]["line"], 3);
        assert_eq!(lines[4]["text"], "after");
        assert!(!clean.to_string().contains("b3BlbnNzaC1"));
    }

    #[test]
    fn unclosed_quote_masks_to_end_of_line() {
        assert_eq!(
            redact_text(r#"PASSWORD="first line of value"#),
            format!(r#"PASSWORD="{MASK}"#)
        );
    }

    #[test]
    fn pem_state_does_not_cross_into_another_file() {
        let value = json!({"results":[
            {"path":"/a.md","data":"-----BEGIN OPENSSH PRIVATE KEY-----"},
            {"path":"/b.md","data":"PRIVATE KEY handling notes"}]});
        let clean = redact_value(value);
        assert_eq!(clean["results"][1]["data"], "PRIVATE KEY handling notes");
    }
}

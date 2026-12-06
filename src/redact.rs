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
        r#"[A-Za-z0-9_-]*["']?\s*[:=]\s*["']?(?:Bearer\s+|Basic\s+)?)"#,
        r#"([^\s"',;&]{8,})"#,
    ))
    .expect("valid assignment regex")
});

/// Mask secrets in one string; returns the input unchanged when clean.
pub(crate) fn redact_text(text: &str) -> std::borrow::Cow<'_, str> {
    let pass = TOKEN.replace_all(text, MASK);
    match ASSIGNMENT.replace_all(&pass, |caps: &regex::Captures| {
        if &caps[2] == MASK {
            caps[0].to_owned()
        } else {
            format!("{}{MASK}", &caps[1])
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
        Value::Array(items) => Value::Array(items.into_iter().map(redact_value).collect()),
        Value::Object(map) => {
            Value::Object(map.into_iter().map(|(k, v)| (k, redact_value(v))).collect())
        }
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
}

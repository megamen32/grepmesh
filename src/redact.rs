//! Secret redaction for every tool response.
//!
//! GrepMesh indexes whole home directories, so credential files and logs can
//! match a query. Results go to AI callers and their transcripts; secrets must
//! never leave in clear text. The functions here are pure: they rewrite string
//! values and leave structure, paths and line numbers intact so the caller can
//! still see *where* a credential lives.

use crate::config::{ConsoleRedactionMode, McpRedactionMode, RedactionConfig};
use regex::Regex;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock, RwLock},
};

pub(crate) const MASK: &str = "[REDACTED]";

#[derive(Clone, Debug)]
pub(crate) struct CompiledRedactionPolicy {
    pub(crate) mcp: McpRedactionMode,
    pub(crate) console: ConsoleRedactionMode,
    pub(crate) extra_patterns: Vec<Regex>,
}

pub(crate) type SharedRedactionPolicy = Arc<RwLock<CompiledRedactionPolicy>>;

pub(crate) fn compile_policy(
    config: &RedactionConfig,
) -> Result<CompiledRedactionPolicy, regex::Error> {
    Ok(CompiledRedactionPolicy {
        mcp: config.mcp.clone(),
        console: config.console.clone(),
        extra_patterns: config
            .extra_patterns
            .iter()
            .map(|pattern| Regex::new(pattern))
            .collect::<Result<_, _>>()?,
    })
}

pub(crate) fn default_policy() -> CompiledRedactionPolicy {
    compile_policy(&RedactionConfig::default()).expect("default redaction policy is valid")
}

impl CompiledRedactionPolicy {
    pub(crate) fn mcp_masks(&self) -> bool {
        matches!(self.mcp, McpRedactionMode::Mask)
    }

    pub(crate) fn console_masks(&self, reveal: bool) -> bool {
        match self.console {
            ConsoleRedactionMode::Mask => true,
            ConsoleRedactionMode::RevealOnRequest => !reveal,
            ConsoleRedactionMode::Off => false,
        }
    }
}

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
        // A bare opening quote at the end of the line starts a multi-line value.
        r#"("(?:(?:[^"\\\n]|\\.)+"?|$)|'(?:(?:[^'\\\n]|\\.)+'?|$)|[^\s"',;&]{8,})"#,
    ))
    .expect("valid assignment regex")
});

/// Mask secrets in one string; returns the input unchanged when clean.
/// A multi-line string carries PEM and open-quote state from line to line.
pub(crate) fn redact_text(text: &str) -> std::borrow::Cow<'_, str> {
    redact_text_with_patterns(text, &[])
}

pub(crate) fn redact_text_with_policy<'a>(
    text: &'a str,
    policy: &CompiledRedactionPolicy,
) -> std::borrow::Cow<'a, str> {
    redact_text_with_patterns(text, &policy.extra_patterns)
}

fn redact_text_with_patterns<'a>(
    text: &'a str,
    extra_patterns: &[Regex],
) -> std::borrow::Cow<'a, str> {
    if !text.contains('\n') {
        return redact_line_with_patterns(text, extra_patterns);
    }
    let mut state = Open::default();
    let mut changed = false;
    let lines: Vec<String> = text
        .split('\n')
        .map(|line| {
            let (next, mask) = step(state, line);
            state = next;
            let out = if mask {
                MASK.to_owned()
            } else {
                redact_line_with_patterns(line, extra_patterns).into_owned()
            };
            changed |= out != line;
            out
        })
        .collect();
    if changed {
        std::borrow::Cow::Owned(lines.join("\n"))
    } else {
        std::borrow::Cow::Borrowed(text)
    }
}

pub(crate) fn redact_line(text: &str) -> std::borrow::Cow<'_, str> {
    redact_line_with_patterns(text, &[])
}

fn redact_line_with_patterns<'a>(
    text: &'a str,
    extra_patterns: &[Regex],
) -> std::borrow::Cow<'a, str> {
    let pass = TOKEN.replace_all(text, MASK);
    let assignment = ASSIGNMENT.replace_all(&pass, |caps: &regex::Captures| {
        let value = &caps[2];
        let open = value
            .chars()
            .next()
            .filter(|c| matches!(c, '"' | '\''))
            .map(String::from)
            .unwrap_or_default();
        // Always emit a closed value, even when a token inside was already
        // masked: a dangling quote would make a second pass treat the
        // following lines as still inside the secret. Re-masking a masked
        // value yields the same text, so this stays idempotent.
        format!("{}{open}{MASK}{open}", &caps[1])
    });
    let mut value = assignment.into_owned();
    let mut changed = value != text;
    for pattern in extra_patterns {
        let replaced = pattern.replace_all(&value, MASK);
        if replaced.as_ref() != value {
            changed = true;
            value = replaced.into_owned();
        }
    }
    if changed {
        std::borrow::Cow::Owned(value)
    } else {
        std::borrow::Cow::Borrowed(text)
    }
}

/// Fields that identify a document or host: never rewritten, so callers and
/// peers can still route and validate the response.
const IDENTITY_KEYS: &[&str] = &[
    "path",
    "host_id",
    "source_host",
    "host",
    "loc",
    "origin_host",
    "target_host_id",
];

/// Mask secrets in every string of a JSON value.
pub(crate) fn redact_value(value: Value) -> Value {
    redact_value_with_patterns(value, &[])
}

pub(crate) fn redact_value_with_policy(value: Value, policy: &CompiledRedactionPolicy) -> Value {
    redact_value_with_patterns(value, &policy.extra_patterns)
}

pub(crate) fn redact_mcp_value(value: Value, policy: &CompiledRedactionPolicy) -> Value {
    if policy.mcp_masks() {
        redact_value_with_policy(value, policy)
    } else {
        value
    }
}

fn redact_value_with_patterns(value: Value, extra_patterns: &[Regex]) -> Value {
    match value {
        Value::String(text) => match redact_text_with_patterns(&text, extra_patterns) {
            std::borrow::Cow::Borrowed(_) => Value::String(text),
            std::borrow::Cow::Owned(clean) => Value::String(clean),
        },
        Value::Array(items) => Value::Array(redact_lines(items, extra_patterns)),
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(k, v)| {
                    let v = if IDENTITY_KEYS.contains(&k.as_str()) {
                        v
                    } else {
                        redact_value_with_patterns(v, extra_patterns)
                    };
                    (k, v)
                })
                .collect(),
        ),
        other => other,
    }
}

const PEM_BEGIN: &str = "PRIVATE KEY-----";
const PEM_END: &str = "-----END ";

/// A line made only of base64 characters and long enough to be a key body
/// line (PEM lines are 64, OpenSSH 70). Masked even without a visible BEGIN,
/// because a ranged read or a ranked result can start inside the block.
static KEY_BODY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^\s*[A-Za-z0-9+/]{60,}={0,2}\s*$").expect("valid key body regex")
});

/// A secret assignment whose quoted value does not close on this line.
static OPEN_QUOTE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r#"(?i)(?:token|secret|password|passwd|api[_-]?key|private[_-]?key|authorization|cookie)"#,
        // The value stays open only if its own quote does not close it; the
        // other kind of quote may appear inside (`"can't`).
        r#"[A-Za-z0-9_-]*["']?\s*[:=]\s*(?:(")(?:[^"\\\n]|\\.)*|(')(?:[^'\\\n]|\\.)*)\\?$"#,
    ))
    .expect("valid open quote regex")
});

/// A secret name with its separator and no value: YAML puts the value on the
/// next line (`password:` then `  hunter2`).
static DANGLING: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r#"(?i)(?:token|secret|password|passwd|api[_-]?key|private[_-]?key|authorization|cookie)"#,
        // YAML block header: `|` or `>` with optional indent and chomping
        // indicators in either order, then an optional comment.
        r#"[A-Za-z0-9_-]*["']?\s*[:=]\s*(?:[|>](?:[1-9][-+]?|[-+][1-9]?)?)?\s*(?:#.*)?$"#,
    ))
    .expect("valid dangling assignment regex")
});

/// What is still open in one document across its result lines.
#[derive(Clone, Copy, Default)]
pub(crate) struct Open {
    pem: bool,
    quote: Option<char>,
    /// A line named a secret and left its value for the lines after it.
    value: Option<Pending>,
}

/// A secret value that continues after its name's line.
#[derive(Clone, Copy)]
pub(crate) struct Pending {
    /// Indentation of the line holding the name.
    indent: usize,
    /// A more-indented line already continued it, so it is a block (YAML
    /// `|`, `>` or a plain multi-line scalar) that ends at a dedent.
    block: bool,
}

fn indent_of(text: &str) -> usize {
    text.len() - text.trim_start().len()
}

/// Advance a pending value over one line: `(still pending, line is value)`.
fn continue_value(pending: Option<Pending>, text: &str) -> (Option<Pending>, bool) {
    match pending {
        None => (None, false),
        Some(p) if text.trim().is_empty() => (Some(p), false),
        Some(p) if indent_of(text) > p.indent => (Some(Pending { block: true, ..p }), true),
        // First value line at the same indent: a one-line value.
        Some(Pending { block: false, .. }) => (None, true),
        // A dedent ends the block; this line is ordinary text.
        Some(Pending { block: true, .. }) => (None, false),
    }
}

/// Search results return a file one line per array element, so a private key
/// or a multi-line quoted secret spans elements. State is kept per document
/// (path) so interleaved results from other files neither leak nor hide it;
/// identity fields stay so the caller can still see where the secret lives.
fn redact_lines(items: Vec<Value>, extra_patterns: &[Regex]) -> Vec<Value> {
    let mut open: BTreeMap<[Option<String>; 3], Open> = BTreeMap::new();
    items
        .into_iter()
        .map(|item| {
            // Containers recurse; only line-like elements carry state.
            if has_array(&item) {
                return redact_value_with_patterns(item, extra_patterns);
            }
            let field = |key: &str| item.get(key).and_then(Value::as_str).map(str::to_owned);
            // One document is a path on one host; the same path elsewhere is another.
            let document = [
                field("path"),
                field("source_host").or_else(|| field("host_id")),
                field("host"),
            ];
            let state = open.get(&document).copied().unwrap_or_default();
            let text = strings_except_identity(&item).join("\n");
            let (next, mask) = step(state, &text);
            open.insert(document, next);
            if mask {
                mask_all(item)
            } else {
                redact_value_with_patterns(item, extra_patterns)
            }
        })
        .collect()
}

/// Pure transition: given what was open before this line, decide whether to
/// mask it and what stays open after it.
pub(crate) fn step(state: Open, text: &str) -> (Open, bool) {
    let begins = text.contains("-----BEGIN") && text.contains(PEM_BEGIN);
    let pem_inside = state.pem || begins;
    let pem = pem_inside && !text.contains(PEM_END);
    let quote_inside = state.quote.is_some();
    let quote = match state.quote {
        Some(q) if closes(text, q) => None,
        Some(q) => Some(q),
        None => OPEN_QUOTE
            .captures(text)
            .and_then(|caps| caps.get(1).or_else(|| caps.get(2)))
            .and_then(|quote| quote.as_str().chars().next()),
    };
    // Mixed case keeps hex digests (sha256 is 64 lowercase hex) visible.
    let body = text.lines().any(|line| {
        KEY_BODY.is_match(line)
            && line.chars().any(|c| c.is_ascii_uppercase())
            && line.chars().any(|c| c.is_ascii_lowercase())
    });
    let (pending, value_inside) = continue_value(state.value, text);
    let value = if DANGLING.is_match(text) && !value_inside {
        Some(Pending {
            indent: indent_of(text),
            block: false,
        })
    } else {
        pending
    };
    (
        Open { pem, quote, value },
        pem_inside || quote_inside || value_inside || body,
    )
}

/// Whether `text` holds an unescaped `quote` (not preceded by an odd run of
/// backslashes).
fn closes(text: &str, quote: char) -> bool {
    let mut escaped = false;
    text.chars().any(|c| {
        let hit = c == quote && !escaped;
        escaped = c == '\\' && !escaped;
        hit
    })
}

fn has_array(value: &Value) -> bool {
    match value {
        Value::Array(_) => true,
        Value::Object(map) => map.values().any(has_array),
        _ => false,
    }
}

fn strings_except_identity(value: &Value) -> Vec<&str> {
    match value {
        Value::String(text) => vec![text.as_str()],
        Value::Array(items) => items.iter().flat_map(strings_except_identity).collect(),
        Value::Object(map) => map
            .iter()
            .filter(|(k, _)| !IDENTITY_KEYS.contains(&k.as_str()))
            .flat_map(|(_, v)| strings_except_identity(v))
            .collect(),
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
                    let keep = IDENTITY_KEYS.contains(&k.as_str()) || k == "line";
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

    #[test]
    fn policy_defaults_match_current_behavior() {
        let config: RedactionConfig = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(config.mcp, McpRedactionMode::Mask);
        assert_eq!(config.console, ConsoleRedactionMode::RevealOnRequest);
        assert!(config.extra_patterns.is_empty());
        assert!(!config.index_secret_files);
        let policy = compile_policy(&config).unwrap();
        assert!(policy.mcp_masks());
        assert!(policy.console_masks(false));
        assert!(!policy.console_masks(true));
    }

    #[test]
    fn extra_patterns_are_applied_to_masked_values() {
        let policy = compile_policy(&RedactionConfig {
            extra_patterns: vec!["customer-[0-9]+".to_owned()],
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            redact_text_with_policy("customer-123 and PASSWORD=abcdefgh", &policy),
            "[REDACTED] and PASSWORD=[REDACTED]"
        );
    }

    #[test]
    fn invalid_extra_pattern_is_rejected() {
        let error = compile_policy(&RedactionConfig {
            extra_patterns: vec!["[".to_owned()],
            ..Default::default()
        })
        .unwrap_err();
        assert!(error.to_string().contains("unclosed"));
    }

    #[test]
    fn reveal_is_honoured_only_for_console_reveal_mode() {
        let reveal = compile_policy(&RedactionConfig::default()).unwrap();
        assert!(!reveal.console_masks(true));
        let mask = compile_policy(&RedactionConfig {
            console: ConsoleRedactionMode::Mask,
            ..Default::default()
        })
        .unwrap();
        assert!(mask.console_masks(true));
        let off = compile_policy(&RedactionConfig {
            console: ConsoleRedactionMode::Off,
            ..Default::default()
        })
        .unwrap();
        assert!(!off.console_masks(false));
    }

    #[test]
    fn mcp_off_does_not_mask_values() {
        let policy = compile_policy(&RedactionConfig {
            mcp: McpRedactionMode::Off,
            ..Default::default()
        })
        .unwrap();
        let value = serde_json::json!({"text":"PASSWORD=abcdefgh"});
        assert_eq!(redact_mcp_value(value.clone(), &policy), value);
    }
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
            format!(r#"PASSWORD="{MASK}""#)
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

    #[test]
    fn pem_state_survives_interleaving_with_another_file() {
        let body = "b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZW";
        let value = json!({"results":[
            {"path":"/a.md","data":"-----BEGIN OPENSSH PRIVATE KEY-----"},
            {"path":"/b.md","data":"notes"},
            {"path":"/a.md","data":"short body line"}]});
        let clean = redact_value(value);
        assert_eq!(clean["results"][1]["data"], "notes");
        assert_eq!(clean["results"][2]["data"], MASK);
        // A ranged read that starts inside the block has no BEGIN line.
        let ranged = redact_value(json!({"lines":[{"line":2,"text":body}]}));
        assert_eq!(ranged["lines"][0]["text"], MASK);
    }

    #[test]
    fn multi_line_quoted_secret_is_masked_until_it_closes() {
        let value = json!({"lines":[
            {"line":1,"text":"PASSWORD=\"first part"},
            {"line":2,"text":"second part\""},
            {"line":3,"text":"visible"}]});
        let clean = redact_value(value);
        assert_eq!(clean["lines"][0]["text"], format!("PASSWORD=\"{MASK}\""));
        assert_eq!(clean["lines"][1]["text"], MASK);
        assert_eq!(clean["lines"][2]["text"], "visible");
        // Peers redact too: a second pass must not hide visible lines.
        let twice = redact_value(clean.clone());
        assert_eq!(twice, clean);
    }

    #[test]
    fn identity_fields_are_never_rewritten() {
        let path = "/srv/token=abcdefgh12345678/notes.md";
        let clean =
            redact_value(json!({"path":path,"target_host_id":"api_key=abcdefgh1234","data":"ok"}));
        assert_eq!(clean["path"], path);
        assert_eq!(clean["target_host_id"], "api_key=abcdefgh1234");
    }

    #[test]
    fn value_on_the_next_line_is_masked() {
        let clean = redact_value(json!({"data":"password:\n  hunter2hunter2\nvisible"}));
        assert_eq!(clean["data"], format!("password:\n{MASK}\nvisible"));
        let lines = redact_value(json!({"lines":[
            {"line":1,"text":"api_key ="},
            {"line":2,"text":""},
            {"line":3,"text":"abc"},
            {"line":4,"text":"visible"}]}));
        assert_eq!(lines["lines"][2]["text"], MASK);
        assert_eq!(lines["lines"][3]["text"], "visible");
    }

    #[test]
    fn other_quote_inside_an_open_value_keeps_it_open() {
        for (open, inner) in [('"', "can't"), ('\'', "say \"hi")] {
            let value = json!({"lines":[
                {"line":1,"text":format!("PASSWORD={open}{inner}")},
                {"line":2,"text":format!("second part{open}")},
                {"line":3,"text":"visible"}]});
            let clean = redact_value(value);
            assert_eq!(clean["lines"][1]["text"], MASK);
            assert_eq!(clean["lines"][2]["text"], "visible");
        }
    }

    #[test]
    fn escaped_quote_does_not_close_an_open_value() {
        for q in ['"', '\''] {
            let value = json!({"lines":[
                {"line":1,"text":format!("PASSWORD={q}first")},
                {"line":2,"text":format!("second\\{q}third")},
                {"line":3,"text":format!("fourth{q}")},
                {"line":4,"text":"visible"}]});
            let clean = redact_value(value);
            assert_eq!(clean["lines"][1]["text"], MASK);
            assert_eq!(clean["lines"][2]["text"], MASK);
            assert_eq!(clean["lines"][3]["text"], "visible");
            assert_eq!(redact_value(clean.clone()), clean);
            // An escaped quote on the opening line keeps it open too.
            let value = json!({"lines":[
                {"line":1,"text":format!("PASSWORD={q}a\\{q}b")},
                {"line":2,"text":format!("tail{q}")},
                {"line":3,"text":"visible"}]});
            let clean = redact_value(value);
            assert_eq!(clean["lines"][0]["text"], format!("PASSWORD={q}{MASK}{q}"));
            assert_eq!(clean["lines"][1]["text"], MASK);
            assert_eq!(clean["lines"][2]["text"], "visible");
        }
    }

    #[test]
    fn bare_opening_quote_starts_a_value() {
        for q in ['"', '\''] {
            let value = json!({"lines":[
                {"line":1,"text":format!("PASSWORD={q}")},
                {"line":2,"text":format!("secret{q}")},
                {"line":3,"text":"visible"}]});
            let clean = redact_value(value);
            assert_eq!(clean["lines"][0]["text"], format!("PASSWORD={q}{MASK}{q}"));
            assert_eq!(clean["lines"][1]["text"], MASK);
            assert_eq!(clean["lines"][2]["text"], "visible");
            assert_eq!(redact_value(clean.clone()), clean);
        }
        assert_eq!(redact_text(r#"password = """#), r#"password = """#);
    }

    #[test]
    fn second_pass_is_a_no_op_for_mixed_line_shapes() {
        let shapes = [
            "PASSWORD=\"",
            "PASSWORD='",
            "PASSWORD=\"a\\\"b",
            "token: 'can\"t",
            "secret\"",
            "x'",
            "password:",
            "  token: >-",
            "secret: |2 # note",
            "    folded",
            "api_key = abcdefgh1234",
            "PASSWORD=\"ghp_abcdefghijklmnopqrst",
            "token='ghp_abcdefghijklmnopqrst",
            "-----BEGIN OPENSSH PRIVATE KEY-----",
            "-----END OPENSSH PRIVATE KEY-----",
            "",
            "visible",
        ];
        for a in shapes {
            for b in shapes {
                for c in shapes {
                    let lines = json!({"lines":[
                        {"line":1,"text":a},{"line":2,"text":b},
                        {"line":3,"text":c},{"line":4,"text":"visible"}]});
                    let once = redact_value(lines);
                    assert_eq!(redact_value(once.clone()), once, "{a:?} {b:?} {c:?}");
                    let text = format!("{a}\n{b}\n{c}\nvisible");
                    let once = redact_text(&text).into_owned();
                    assert_eq!(redact_text(&once), once, "{a:?} {b:?} {c:?}");
                }
            }
        }
    }

    #[test]
    fn yaml_block_value_is_masked_until_dedent() {
        let text = "db:\n  password: |\n    firstsecret\n\n    secondsecret\n  user: bob\nvisible";
        assert_eq!(
            redact_text(text),
            format!("db:\n  password: |\n{MASK}\n\n{MASK}\n  user: bob\nvisible")
        );
        let lines: Vec<Value> = text
            .split('\n')
            .enumerate()
            .map(|(i, t)| json!({"line": i + 1, "text": t}))
            .collect();
        let clean = redact_value(json!({ "lines": lines }));
        assert_eq!(clean["lines"][4]["text"], MASK);
        assert_eq!(clean["lines"][5]["text"], "  user: bob");
        assert_eq!(redact_value(clean.clone()), clean);
    }

    #[test]
    fn yaml_block_header_with_indicators_or_comment_starts_a_value() {
        for header in ["| # note", "|2", ">-", ">+1 # folded", "|2-"] {
            let text = format!("password: {header}\n  firstsecret\n  secondsecret\nvisible");
            assert_eq!(
                redact_text(&text),
                format!("password: {header}\n{MASK}\n{MASK}\nvisible"),
                "{header}"
            );
            let lines: Vec<Value> = text
                .split('\n')
                .enumerate()
                .map(|(i, t)| json!({"line": i + 1, "text": t}))
                .collect();
            let clean = redact_value(json!({ "lines": lines }));
            assert_eq!(clean["lines"][2]["text"], MASK, "{header}");
            assert_eq!(clean["lines"][3]["text"], "visible", "{header}");
            assert_eq!(redact_value(clean.clone()), clean, "{header}");
        }
    }

    #[test]
    fn hex_digests_stay_visible() {
        let sha = "dff15bcbd05193b664563eab3fb94b27921111ca0a14f3bb6ee30be7650646f1";
        let clean = redact_value(json!({"lines":[{"line":1,"text":sha}]}));
        assert_eq!(clean["lines"][0]["text"], sha);
    }

    #[test]
    fn multi_line_string_masks_quote_continuation_and_pem_body() {
        let text = "PASSWORD=\"first\nsecond\"\nok\n-----BEGIN RSA PRIVATE KEY-----\nshort\n-----END RSA PRIVATE KEY-----\nafter";
        let clean = redact_text(text);
        assert!(!clean.contains("second"), "{clean}");
        assert!(!clean.contains("short"), "{clean}");
        assert!(
            clean.contains("\nok\n") && clean.ends_with("after"),
            "{clean}"
        );
    }

    #[test]
    fn same_path_on_another_host_is_another_document() {
        let value = json!({"results":[
            {"path":"/k","host_id":"a","data":"-----BEGIN OPENSSH PRIVATE KEY-----"},
            {"path":"/k","host_id":"b","data":"-----END CERTIFICATE-----"},
            {"path":"/k","host_id":"a","data":"short"}]});
        let clean = redact_value(value);
        assert_eq!(clean["results"][2]["data"], MASK);
    }
}

//! Secret redaction for every tool response.
//!
//! GrepMesh indexes whole home directories, so credential files and logs can
//! match a query. Results go to AI callers and their transcripts; secrets must
//! never leave in clear text. The functions here are pure: they rewrite string
//! values and leave structure, paths and line numbers intact so the caller can
//! still see *where* a credential lives.

use crate::config::{ConsoleRedactionMode, McpRedactionMode, RedactionConfig};
use crate::{
    hidden_spans::{joined, Hidden},
    known_secrets::{is_mark, mark, written, KnownSecrets, Written},
};
use regex::Regex;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, LazyLock, RwLock},
};

pub(crate) const MASK: &str = "[REDACTED]";

#[derive(Clone, Debug)]
pub(crate) struct CompiledRedactionPolicy {
    pub(crate) mcp: McpRedactionMode,
    pub(crate) console: ConsoleRedactionMode,
    pub(crate) extra_patterns: Vec<Regex>,
    /// Optional list of fingerprints, filled in by `known_secrets_file`.
    pub(crate) known: Arc<KnownSecrets>,
    pub(crate) known_file: Option<PathBuf>,
    /// When the file behind `known` was written.
    pub(crate) known_written: Written,
}

/// What to mask besides the built-in shapes.
#[derive(Clone, Copy)]
struct Rules<'a> {
    extra: &'a [Regex],
    known: &'a KnownSecrets,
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
        known: Arc::default(),
        known_file: config.known_secrets_file.clone(),
        known_written: None,
    })
}

/// Compile the settings and read the optional list of known secrets.
pub(crate) fn load_policy(
    config: &RedactionConfig,
) -> Result<CompiledRedactionPolicy, regex::Error> {
    compile_policy(config).map(|policy| CompiledRedactionPolicy {
        // Noted before reading: a write in between is then seen as a change later.
        known_written: written(policy.known_file.as_deref()),
        known: Arc::new(crate::known_secrets::load(policy.known_file.as_deref())),
        ..policy
    })
}

/// Built-in shapes only.
static NO_RULES: LazyLock<CompiledRedactionPolicy> = LazyLock::new(default_policy);

pub(crate) fn default_policy() -> CompiledRedactionPolicy {
    compile_policy(&RedactionConfig::default()).expect("default redaction policy is valid")
}

impl CompiledRedactionPolicy {
    fn rules(&self) -> Rules<'_> {
        Rules {
            extra: &self.extra_patterns,
            known: &self.known,
        }
    }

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
        r"|\b(?:sk-(?:ant-|proj-)?|gptk_|gh[pousr]_|github_pat_|glpat-|xox[abposr]-|AKIA|AIza|ya29\.)[A-Za-z0-9_\-.]{16,}",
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
    redact_text_with_patterns(text, NO_RULES.rules())
}

pub(crate) fn redact_text_with_policy<'a>(
    text: &'a str,
    policy: &CompiledRedactionPolicy,
) -> std::borrow::Cow<'a, str> {
    redact_text_with_patterns(text, policy.rules())
}

fn redact_text_with_patterns<'a>(text: &'a str, rules: Rules<'_>) -> std::borrow::Cow<'a, str> {
    if !text.contains('\n') {
        return redact_line_with_patterns(text, rules);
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
                redact_line_with_patterns(line, rules).into_owned()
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
    redact_line_with_patterns(text, NO_RULES.rules())
}

fn redact_line_with_patterns<'a>(text: &'a str, rules: Rules<'_>) -> std::borrow::Cow<'a, str> {
    let known = rules
        .known
        .find(text)
        .into_iter()
        .map(|(range, name)| Hidden {
            range,
            quote: None,
            name: Some(name),
        });
    let whole = |found: regex::Match| Hidden {
        range: found.range(),
        quote: None,
        name: None,
    };
    let assigned = ASSIGNMENT.captures_iter(text).filter_map(|caps| {
        let value = caps.get(2).expect("value group");
        let marked = is_mark(value.as_str().trim_matches(['"', '\'']));
        (!marked).then(|| Hidden {
            range: value.range(),
            quote: value
                .as_str()
                .chars()
                .next()
                .filter(|c| matches!(c, '"' | '\'')),
            name: None,
        })
    });
    let extra = rules
        .extra
        .iter()
        .flat_map(|pattern| pattern.find_iter(text));
    let hidden = joined(
        known
            .chain(TOKEN.find_iter(text).map(whole))
            .chain(assigned)
            .chain(extra.map(whole))
            .filter(|part| !part.range.is_empty())
            .collect(),
    );
    let mut out = String::with_capacity(text.len());
    let mut end = 0;
    for part in &hidden {
        // Always a closed value: a dangling quote would make a second pass treat the
        // following lines as still inside the secret.
        let quote = part.quote.map(String::from).unwrap_or_default();
        let shown = part.name.map_or_else(|| MASK.to_owned(), mark);
        out.push_str(&text[end..part.range.start]);
        out.push_str(&format!("{quote}{shown}{quote}"));
        end = part.range.end;
    }
    out.push_str(&text[end..]);
    if out == text {
        std::borrow::Cow::Borrowed(text)
    } else {
        std::borrow::Cow::Owned(out)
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
    redact_value_with_patterns(value, NO_RULES.rules())
}

pub(crate) fn redact_value_with_policy(value: Value, policy: &CompiledRedactionPolicy) -> Value {
    redact_value_with_patterns(value, policy.rules())
}

pub(crate) fn redact_mcp_value(value: Value, policy: &CompiledRedactionPolicy) -> Value {
    if policy.mcp_masks() {
        redact_value_with_policy(value, policy)
    } else {
        value
    }
}

fn redact_value_with_patterns(value: Value, rules: Rules<'_>) -> Value {
    match value {
        Value::String(text) => match redact_text_with_patterns(&text, rules) {
            std::borrow::Cow::Borrowed(_) => Value::String(text),
            std::borrow::Cow::Owned(clean) => Value::String(clean),
        },
        Value::Array(items) => Value::Array(redact_lines(items, rules)),
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(k, v)| {
                    let v = if IDENTITY_KEYS.contains(&k.as_str()) {
                        v
                    } else {
                        redact_value_with_patterns(v, rules)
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
fn redact_lines(items: Vec<Value>, rules: Rules<'_>) -> Vec<Value> {
    let mut open: BTreeMap<[Option<String>; 3], Open> = BTreeMap::new();
    items
        .into_iter()
        .map(|item| {
            // Containers recurse; only line-like elements carry state.
            if has_array(&item) {
                return redact_value_with_patterns(item, rules);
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
                redact_value_with_patterns(item, rules)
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
#[path = "redact_tests.rs"]
mod tests;

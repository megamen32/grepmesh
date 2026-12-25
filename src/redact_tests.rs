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
    let value = json!({"results":[{"path":"/x/.env","line":3,"data":"API_KEY=abcdefgh12345678"}]});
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

#[test]
fn a_known_secret_is_shown_by_name_and_stays_so() {
    use crate::known_secrets::{
        tests::{file, VALUE},
        KnownSecrets,
    };
    let policy = CompiledRedactionPolicy {
        known: Arc::new(KnownSecrets::parse(&file(&[("db", VALUE)])).unwrap()),
        ..default_policy()
    };
    let show = |text: &str| redact_text_with_policy(text, &policy).into_owned();
    for (text, shown) in [
        (format!("PASSWORD={VALUE}"), "PASSWORD=[REDACTED:db]"),
        (format!("password: '{VALUE}'"), "password: '[REDACTED:db]'"),
        (format!("see {VALUE} here"), "see [REDACTED:db] here"),
        ("PASSWORD=unknown-value".into(), "PASSWORD=[REDACTED]"),
        (format!("PASSWORD=x{VALUE}"), "PASSWORD=[REDACTED]"),
    ] {
        assert_eq!(show(&text), shown);
        assert_eq!(show(shown), shown);
    }
    // A known value in the setting's name does not switch off hiding its other value.
    let odd = show(&format!("password_{VALUE}=other-private-12345"));
    assert!(
        !odd.contains("other-private") && !odd.contains(VALUE),
        "{odd}"
    );
    let value = redact_value_with_policy(serde_json::json!({"text": VALUE, "path": "/a"}), &policy);
    assert_eq!(
        value,
        serde_json::json!({"text": "[REDACTED:db]", "path": "/a"})
    );
}

#[test]
fn a_hub_key_is_hidden_wherever_it_stands() {
    let shown = redact_text("run it with gptk_Ab3dE6gH9jK2mN5pQ8 on the server");
    assert!(shown.starts_with("run it with [REDACTED") && shown.ends_with("on the server"));
    assert!(!shown.contains("gptk_Ab3"), "{shown}");
}

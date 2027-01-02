use super::*;

/// Same live rg result boundary as ordinary search, with one small synthetic
/// file. The child itself fits the allowance; repeated full-file context
/// reads do not. A context-free search must not stop at the same budget.
#[tokio::test]
async fn live_match_context_uses_the_shared_read_allowance() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("matches.txt");
    let mut body = "plain line\n".repeat(48_000);
    for _ in 0..12 {
        body.push_str("before\nfixture-needle\nafter\n");
    }
    fs::write(&file, body).unwrap();
    for (context_lines, allowance, limited) in [
        (0, 4 << 20, false),
        (2, 4 << 20, true),
        (2, 16 << 20, false),
    ] {
        let budget = live_read_budget::Budget::new(allowance);
        let (sender, mut receiver) = tokio::sync::mpsc::channel(32);
        let (page, _) = run_live_rg_counted(
            &budget,
            "fixture",
            dir.path(),
            "fixture-needle",
            context_lines,
            &SearchMode::Literal,
            &[],
            &[],
            Target::ExactFile(file.to_string_lossy().into_owned()),
            &Default::default(),
            1,
            1 << 20,
            1 << 20,
            Instant::now() + Duration::from_secs(10),
            sender,
            &[],
        )
        .await
        .unwrap();
        let mut hits = Vec::new();
        while let Ok(hit) = receiver.try_recv() {
            hits.push(hit);
        }
        assert!(
            !hits.is_empty(),
            "the read allowance must not lose known matches"
        );
        assert!(hits.iter().all(|hit| hit.text == "fixture-needle"));
        assert!(!page.failed);
        assert_eq!(page.partial, limited, "{context_lines} context lines");
        assert_eq!(page.truncated, limited, "{context_lines} context lines");
        if limited {
            assert!(page
                .partial_error
                .as_deref()
                .unwrap()
                .contains("live rg read budget reached"));
            assert!(hits.len() < 12 || hits.iter().any(|hit| hit.context.len() == 1));
        } else {
            assert_eq!(hits.len(), 12);
            if context_lines != 0 {
                assert!(hits
                    .iter()
                    .all(|hit| hit.context.iter().any(|line| line.text == "before")));
            }
        }
    }
}

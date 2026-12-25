//! "Where is this password written?" through the ordinary search.
use grepmesh::{
    backend::{LocalBackend, SearchMode, SearchOutcome},
    config::LimitsConfig,
};
use std::path::Path;

const VALUE: &str = "Xy7$fake/pa(ss+9";

async fn search(root: &Path, query: &str, mode: SearchMode) -> SearchOutcome {
    LocalBackend::new("test", root, LimitsConfig::default())
        .search_text_bounded(query, 20, 1, mode, vec![], vec![])
        .await
        .unwrap()
}

#[tokio::test]
async fn a_typed_password_is_found_in_credential_files_without_showing_it() {
    let temp = tempfile::tempdir().unwrap();
    let write = |name: &str, text: String| {
        let path = temp.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    };
    write(
        "app.env",
        format!("USER=me\nDB_PASS={VALUE}\nTOKEN=other-secret\n"),
    );
    write("app.env.bak-1", format!("DB_PASS={VALUE}\n"));
    write(".ssh/pw", format!("{VALUE}\n"));
    write("notes.txt", format!("old password {VALUE}\n"));

    for mode in [SearchMode::Ranked, SearchMode::Literal] {
        let mut hits = search(temp.path(), VALUE, mode).await.hits;
        hits.sort_by(|a, b| a.path.cmp(&b.path));
        let places: Vec<_> = hits
            .iter()
            .map(|hit| {
                (
                    hit.path.rsplit('/').next().unwrap(),
                    hit.line_number,
                    hit.text.as_str(),
                )
            })
            .collect();
        let plain = format!("old password {VALUE}");
        assert_eq!(
            places,
            [
                ("pw", 1, "[REDACTED]"),
                ("app.env", 2, "DB_PASS=[REDACTED]"),
                ("app.env.bak-1", 1, "DB_PASS=[REDACTED]"),
                ("notes.txt", 1, plain.as_str()),
            ]
        );
        assert!(!serde_json::to_string(&hits)
            .unwrap()
            .contains("other-secret"));
    }
}

#[tokio::test]
async fn a_credential_cannot_be_guessed_piece_by_piece() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("app.env"), "TOKEN=abcdef123456\n").unwrap();
    for (query, mode) in [
        ("TOKEN=a", SearchMode::Literal),
        ("abcdef", SearchMode::Ranked),
        ("TOKEN=abc.*", SearchMode::Regex),
    ] {
        assert!(
            search(temp.path(), query, mode).await.hits.is_empty(),
            "{query}"
        );
    }
}

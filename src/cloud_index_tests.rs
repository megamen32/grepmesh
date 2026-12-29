use super::*;

#[test]
fn cloud_paths_keep_the_remote_name_and_one_separator() {
    assert_eq!(remote_path("yadisk:", "notes/a.txt"), "yadisk:/notes/a.txt");
    assert_eq!(
        remote_path("gdrive:photos", "2026/a.txt"),
        "gdrive:/photos/2026/a.txt"
    );
    let remotes = vec!["yadisk:".to_owned(), "gdrive:photos".to_owned()];
    assert_eq!(
        cloud_path_parts(&remotes, "yadisk:/notes/a.txt"),
        Some(("yadisk:", "notes/a.txt"))
    );
    assert_eq!(
        cloud_path_parts(&remotes, "gdrive:/photos/2026/a.txt"),
        Some(("gdrive:photos", "2026/a.txt"))
    );
    assert!(cloud_path_parts(&remotes, "yadisk2:/notes/a.txt").is_none());
}

#[test]
fn unchanged_objects_are_reused_and_renames_reuse_their_checksum() {
    assert!(!needs_download(Some("hash:abc"), "hash:abc", 12, 7, 12, 7));
    assert!(needs_download(Some("hash:old"), "hash:new", 12, 7, 12, 7));
    assert!(can_reuse_checksum(Some("hash:abc"), "hash:abc"));
    assert!(!can_reuse_checksum(None, "meta:12:7"));
}

#[test]
fn regex_search_uses_the_longest_literal_piece_as_an_index_anchor() {
    assert_eq!(
        regex_anchor(r"miguseq562_10[02]=on"),
        Some("miguseq562_10".into())
    );
    assert_eq!(regex_anchor(r"a|b"), None);
    assert_eq!(regex_anchor(r"[a-z]+"), None);
}

#[test]
fn no_path_glob_means_all_cloud_paths() {
    let globs = GlobSetBuilder::new().build().unwrap();
    assert!(matches_path_globs(&globs, &[], "yadisk:/notes.md"));
    assert!(!matches_path_globs(
        &GlobSetBuilder::new()
            .add(Glob::new("**/*.md").unwrap())
            .build()
            .unwrap(),
        &["**/*.md".to_owned()],
        "yadisk:/notes.txt"
    ));
}

#[cfg(unix)]
#[test]
fn refresh_updates_renames_and_additions_without_redownloading_renames() {
    use std::os::unix::fs::PermissionsExt;

    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source.txt");
    let new_source = temp.path().join("new.txt");
    let listing = temp.path().join("listing.json");
    let script = temp.path().join("rclone");
    let state = temp.path().join("state");
    std::fs::write(&source, "first cloud line\n").unwrap();
    std::fs::write(&new_source, "new cloud line\n").unwrap();
    std::fs::write(&listing, "[\n{\"Path\":\"hello.txt\",\"Size\":17,\"ModTime\":\"2026-12-29T00:00:00Z\",\"Hashes\":{\"MD5\":\"same\"}}\n]\n").unwrap();
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\nif [ \"$1\" = \"lsjson\" ]; then cat '{}'\nelse\ncase \"$5\" in\n*new.txt) cp '{}' \"$6\" ;;\n*broken.docx) printf '\\000broken' > \"$6\" ;;\n*) cp '{}' \"$6\" ;;\nesac\nfi\n",
            listing.display(), new_source.display(), source.display()
        ),
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&script).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script, permissions).unwrap();
    let config_path = temp.path().join("config.json");
    std::fs::write(
        &config_path,
        serde_json::json!({
            "host_id": "test", "root": temp.path(),
            "disk_usage": {
                "remotes": ["fake:"], "rclone": script, "snapshot_dir": state,
                "content_index": {"enabled": true, "state_dir": temp.path().join("cloud-state"), "refresh_interval_ms": 60_000, "max_file_bytes": 1_000_000}
            }
        }).to_string(),
    ).unwrap();
    let app = AppConfig::from_path(&config_path).unwrap();
    let index = CloudIndex::open(&app.disk_usage, &app).unwrap().unwrap();
    let first = index.refresh_now(Duration::from_secs(5)).unwrap();
    assert_eq!(first.files_read, 1);
    assert_eq!(first.bytes_read, 17);
    let hits = index
        .search(
            "cloud",
            10,
            0,
            &SearchMode::Literal,
            &[],
            &[],
            Instant::now() + Duration::from_secs(5),
        )
        .unwrap();
    assert_eq!(hits.hits.len(), 1);
    let read = index
        .read_text(Path::new("fake:/hello.txt"), None, None, None)
        .unwrap();
    assert_eq!(read[0].lines[0].text, "first cloud line");

    std::fs::write(&listing, "[\n{\"Path\":\"renamed.txt\",\"Size\":17,\"ModTime\":\"2026-12-29T00:00:00Z\",\"Hashes\":{\"MD5\":\"same\"}},\n{\"Path\":\"new.txt\",\"Size\":15,\"ModTime\":\"2026-12-29T00:00:00Z\",\"Hashes\":{\"MD5\":\"new\"}}\n]\n").unwrap();
    let second = index.refresh_now(Duration::from_secs(5)).unwrap();
    assert_eq!(second.files_read, 1);
    assert_eq!(second.bytes_read, 15);
    assert!(index
        .read_text(Path::new("fake:/hello.txt"), None, None, None)
        .is_err());
    assert!(index
        .read_text(Path::new("fake:/renamed.txt"), None, None, None)
        .is_ok());

    std::fs::write(&listing, "[\n{\"Path\":\"renamed.txt\",\"Size\":17,\"ModTime\":\"2026-12-29T00:00:00Z\",\"Hashes\":{\"MD5\":\"same\"}},\n{\"Path\":\"broken.docx\",\"Size\":7,\"ModTime\":\"2026-12-29T00:00:00Z\",\"Hashes\":{\"MD5\":\"broken\"}}\n]\n").unwrap();
    let third = index.refresh_now(Duration::from_secs(5)).unwrap();
    assert!(!third.complete);
    assert!(third.skipped >= 1);
    assert!(third.warning.is_some());
}

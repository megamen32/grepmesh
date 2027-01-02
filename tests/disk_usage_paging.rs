#![cfg(unix)]

// One real scan-to-answer path: small files count, allocated blocks are retained,
// and pages never repeat or silently stop at the first page.
use globset::GlobSet;
use grepmesh::disk_usage::{snapshot, tool, walk, DiskUsageConfig};
use serde_json::Value;
use std::{
    collections::BTreeSet,
    fs,
    os::unix::fs::{symlink, MetadataExt},
};

#[test]
fn folders_report_allocated_space_file_counts_and_bounded_pages() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("tree");
    let snapshots = temp.path().join("snapshots");
    fs::create_dir_all(root.join("alpha")).unwrap();
    fs::create_dir_all(root.join("beta")).unwrap();
    fs::write(root.join("alpha/data"), vec![1; 2 * 1024 * 1024]).unwrap();
    fs::write(root.join("beta/data"), vec![2; 1024 * 1024]).unwrap();
    fs::write(root.join("tiny"), b"x").unwrap();
    fs::write(root.join("tiny2"), b"y").unwrap();
    symlink("alpha", root.join("shortcut")).unwrap();

    let (entries, totals) = walk::walk(&root, &GlobSet::empty(), 0, &mut || true).unwrap();
    let own = entries
        .iter()
        .find(|entry| entry.path == root.to_string_lossy())
        .unwrap();
    assert_eq!(own.files, Some(4));
    let alpha = entries
        .iter()
        .find(|entry| entry.path == root.join("alpha").to_string_lossy())
        .unwrap();
    let blocks = fs::symlink_metadata(root.join("alpha")).unwrap().blocks()
        + fs::symlink_metadata(root.join("alpha/data"))
            .unwrap()
            .blocks();
    assert_eq!(alpha.allocated_bytes, Some(blocks * 512));
    assert_eq!(alpha.files, Some(1));

    let config = DiskUsageConfig {
        roots: vec![root.clone()],
        snapshot_dir: snapshots,
        min_kib: 0,
        ..Default::default()
    };
    let header = snapshot::Header::new(&root, 10, 20, &totals, vec![]);
    snapshot::write(
        &snapshot::file_for(&config.snapshot_dir, &root),
        &header,
        &entries,
    )
    .unwrap();

    let legacy_rows =
        snapshot::read_entries(&snapshot::file_for(&config.snapshot_dir, &root), |_| true).unwrap();
    assert_eq!(legacy_rows.len(), entries.len()); // old readers still accept these rows

    let mut cursor: Option<Value> = None;
    let mut first_cursor: Option<Value> = None;
    let mut names = BTreeSet::new();
    loop {
        let reply = tool::answer(
            &config,
            &tool::Question {
                path: Some(root.to_string_lossy().into_owned()),
                limit: Some(1),
                cursor,
                ..Default::default()
            },
            30,
        )
        .unwrap();
        assert_eq!(reply["measured"]["finished"], 20);
        assert_eq!(reply["folder"]["files"], 4);
        let children = reply["folder"]["children"].as_array().unwrap();
        assert!(children.len() <= 1);
        for child in children {
            assert!(child["allocated_bytes"].is_u64());
            assert!(child["files"].is_u64());
            assert!(child["changed"].is_i64());
            assert!(child["kind"].is_string());
            if child["path"].as_str().unwrap().ends_with("/shortcut") {
                assert_eq!(child["kind"], "symlink");
                assert_eq!(child["files"], 0);
            }
            assert!(names.insert(child["path"].as_str().unwrap().to_owned()));
        }
        cursor = reply["folder"]["next_cursor"]
            .as_str()
            .map(|cursor| Value::String(cursor.to_owned()));
        if first_cursor.is_none() {
            first_cursor = cursor.clone();
        }
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(
        names,
        BTreeSet::from([
            root.join("alpha").to_string_lossy().into_owned(),
            root.join("beta").to_string_lossy().into_owned(),
            root.join("tiny").to_string_lossy().into_owned(),
            root.join("tiny2").to_string_lossy().into_owned(),
            root.join("shortcut").to_string_lossy().into_owned(),
        ])
    );

    // Failed index publication leaves the previous generation readable.
    let snapshot_file = snapshot::file_for(&config.snapshot_dir, &root);
    let old_generation = snapshot::read_header(&snapshot_file).unwrap().generation;
    let mut duplicates = entries.clone();
    duplicates.push(entries[0].clone());
    assert!(snapshot::write(&snapshot_file, &header, &duplicates).is_err());
    assert_eq!(
        snapshot::read_header(&snapshot_file).unwrap().generation,
        old_generation
    );

    // Interrupted writers' private temporary files are removed by the next writer.
    let name = snapshot_file.file_name().unwrap().to_str().unwrap();
    let abandoned = config
        .snapshot_dir
        .join(format!(".{name}.index-123456abcdef"));
    fs::write(&abandoned, b"partial").unwrap();

    // A cursor never silently crosses to a newer snapshot.
    snapshot::write(
        &snapshot::file_for(&config.snapshot_dir, &root),
        &header,
        &entries,
    )
    .unwrap();
    assert!(!abandoned.exists());
    let stale = tool::Question {
        path: Some(root.to_string_lossy().into_owned()),
        cursor: first_cursor,
        ..Default::default()
    };
    assert!(tool::answer(&config, &stale, 30)
        .unwrap_err()
        .to_string()
        .contains("changed"));
}

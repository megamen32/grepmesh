use super::{inventory, tool, DiskUsageConfig};
use globset::{Glob, GlobSetBuilder};
use std::fs;

#[test]
fn an_interrupted_inventory_resumes_and_pages_allocated_sizes() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("tree");
    fs::create_dir_all(root.join("cache"))?;
    fs::write(root.join("large"), vec![1; 32768])?;
    fs::write(root.join("small"), b"x")?;
    let sparse = fs::File::create(root.join("sparse"))?;
    sparse.set_len(1 << 30)?;
    fs::hard_link(root.join("large"), root.join("alias"))?;
    fs::write(root.join("cache/secret"), b"x")?;
    let config = DiskUsageConfig {
        roots: vec![root.clone()],
        snapshot_dir: temp.path().join("snapshots"),
        exclude_globs: vec!["**/cache".into()],
        ..Default::default()
    };
    let exclude = GlobSetBuilder::new().add(Glob::new("**/cache")?).build()?;
    let _lock = inventory::lock(&config.snapshot_dir)?;
    let mut turns = 0;
    let interrupted = inventory::build(&config, &root, &exclude, 100, 1, &mut || {
        turns += 1;
        turns == 1
    });
    assert!(interrupted.is_err());
    let path = root.to_str().unwrap();
    let question = tool::Question {
        path: Some(path.into()),
        limit: Some(1),
        ..Default::default()
    };
    let absent = tool::answer(&config, &question, 105)?;
    assert_eq!(absent["measured"]["age_seconds"], serde_json::Value::Null);
    assert_eq!(absent["measured"]["missing"]["snapshot"], true);

    // All four leaves were committed by the first directory step. Resume from
    // that commit rather than enumerating the directory again.
    fs::remove_file(root.join("sparse"))?;
    let completed = inventory::build(&config, &root, &exclude, 106, 1, &mut || true)?;
    completed.publish(110)?;
    let first = tool::answer(&config, &question, 112)?;
    assert_eq!(first["measured"]["started_at"], 100);
    assert_eq!(first["measured"]["age_seconds"], 2);
    assert_eq!(first["measured"]["missing"]["excluded"], 1);
    assert_eq!(first["folder"]["file_count"], 4);
    let mut page = first;
    let mut rows = Vec::new();
    loop {
        let row = &page["folder"]["children"][0];
        rows.push((
            row["path"].as_str().unwrap().to_owned(),
            row["allocated_bytes"].as_u64().unwrap(),
        ));
        assert_eq!(row["kind"], "file");
        assert!(row["changed_at"].is_i64());
        let Some(cursor) = page["folder"]["next_cursor"].as_str() else {
            break;
        };
        page = tool::answer(
            &config,
            &tool::Question {
                cursor: Some(cursor.into()),
                ..question.clone()
            },
            112,
        )?;
    }
    assert_eq!(rows.len(), 4);
    assert!(rows.windows(2).all(|pair| pair[0].1 >= pair[1].1));
    assert_eq!(
        rows.iter()
            .filter(|(p, b)| (p.ends_with("/large") || p.ends_with("/alias")) && *b > 0)
            .count(),
        1
    );
    assert!(rows.iter().any(|(p, b)| p.ends_with("/sparse") && *b == 0));
    Ok(())
}

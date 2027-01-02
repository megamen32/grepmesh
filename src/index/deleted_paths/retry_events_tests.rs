use super::*;

/// A running extraction has already selected its events. Older failed
/// unindexed events that arrive in the durable queue during it must not wait
/// for that page or for a full scan to finish.
#[test]
fn confirmed_missing_retry_retires_while_event_extraction_is_held() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let root = base.join("files");
    let worktree = root.join("worktree");
    let empty = root.join("empty_mount");
    let detached = root.join("detached_mount");
    let skipped = root.join("skipped_mount");
    let renamed = root.join("rename_source");
    for path in [&worktree, &empty, &detached, &skipped, &renamed] {
        fs::create_dir_all(path).unwrap();
    }
    fs::write(root.join("neighbor.txt"), "present").unwrap();
    fs::write(skipped.join("neighbor.txt"), "present").unwrap();
    let gone = worktree.join("expired.lock");
    let indexed = worktree.join("indexed.lock");
    fs::write(&gone, "temporary").unwrap();
    fs::write(&indexed, "temporary").unwrap();
    let empty_event = empty.join("expired.lock");
    let detached_event = detached.join("expired.lock");
    let skipped_event = skipped.join("expired.lock");
    let rename_event = renamed.join("expired.lock");
    let db = base.join("index.sqlite");
    let persistent = PersistentIndex::open(db.clone()).unwrap();
    let mut c = persistent.connection().unwrap();
    scan_journal::begin(&mut c, "unfinished", 1).unwrap();
    scan_journal::seed(&mut c, &root, std::slice::from_ref(&root)).unwrap();
    for path in [&root, &empty, &detached] {
        let device = device_id(&fs::symlink_metadata(path).unwrap()).unwrap();
        assert!(scan_journal::same_mount(&c, path, Some(device)).unwrap());
    }
    // A file-version row alone is real index evidence; the retry sweep may
    // not discard its event even after the file disappears.
    scan_journal::remember(
        &c,
        &indexed,
        &scan_journal::fingerprint(&fs::symlink_metadata(&indexed).unwrap()),
        false,
    )
    .unwrap();
    scan_journal::skip(&persistent, &c, &root, &skipped, "mount unavailable").unwrap();
    fs::remove_dir_all(&worktree).unwrap();
    fs::remove_dir(&detached).unwrap();
    fs::remove_dir(&renamed).unwrap();

    // A local fake audio converter accepts a request and never answers.
    let converter = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = converter.local_addr().unwrap();
    let recording = root.join("recording.wav");
    fs::write(&recording, b"RIFF").unwrap();
    event_queue::init(&c).unwrap();
    event_queue::enqueue(
        &mut c,
        &BTreeMap::from([(
            recording,
            PendingIndexEvent {
                count: 1,
                renamed: true,
                ..Default::default()
            },
        )]),
        1,
    )
    .unwrap();
    let manager = IndexManager::start_with_guard(
        BTreeMap::from([(
            "docs".into(),
            vec![root.clone(), empty.clone(), detached.clone()],
        )]),
        vec![],
        1 << 20,
        86_400_000,
        RebuildGuardConfig {
            min_free_percent: 100.,
        },
        Default::default(),
        Some(db),
        crate::config::SttConfig {
            enabled: true,
            backend: "remote".into(),
            remote_base_url: Some(format!("http://{address}")),
            api_key_env: "PATH".into(),
            ..Default::default()
        },
        Default::default(),
    );
    let (accepted, connection) = std::sync::mpsc::channel();
    thread::spawn(move || accepted.send(converter.accept()));
    let (held, _) = connection
        .recv_timeout(Duration::from_secs(20))
        .expect("the event never reached the converter")
        .unwrap();

    // Now the event page is definitely in flight. Insert the old retries and a
    // large synthetic durable backlog without scanning or touching real files.
    // Their backoff is in the future: normal event consumption must not
    // obscure the independent retirement behavior.
    let paths = [
        &gone,
        &empty_event,
        &detached_event,
        &skipped_event,
        &rename_event,
        &indexed,
    ];
    {
        let tx = c.transaction().unwrap();
        tx.execute(
            "INSERT INTO grepmesh_renames VALUES(?1,?2)",
            params![root.join("rename_target").to_str(), renamed.to_str()],
        )
        .unwrap();
        for path in paths {
            tx.execute(
                "INSERT INTO grepmesh_events(path,count,subtree,renamed,priority,created,attempts,due)
                 VALUES(?1,1,0,0,1,1,26,9223372036854775806)",
                [path.to_str()],
            )
            .unwrap();
        }
        tx.execute(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<300500)
             INSERT INTO grepmesh_events(path,count,subtree,renamed,priority,created,attempts,due)
             SELECT ?1||i,1,0,0,1,2,26,9223372036854775806 FROM n",
            [empty.join("old-lock-").to_str()],
        )
        .unwrap();
        tx.commit().unwrap();
    }

    let queued = |path: &Path| -> Option<i64> {
        c.query_row(
            "SELECT attempts FROM grepmesh_events WHERE path=?1",
            [path.to_str()],
            |row| row.get(0),
        )
        .optional()
        .ok()
        .flatten()
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    let retired = loop {
        if matches!(
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM grepmesh_events WHERE path=?1)",
                [gone.to_str()],
                |row| row.get::<_, bool>(0)
            ),
            Ok(false)
        ) {
            break true;
        }
        if Instant::now() >= deadline {
            break false;
        }
        thread::park_timeout(Duration::from_millis(50));
    };
    let protected: Vec<_> = paths[1..].iter().map(|path| queued(path)).collect();
    let full_scan_finished = manager.status().maintenance.last_full_rebuild_ms.is_some();
    let backlog = event_queue::backlog(&c).unwrap().0;
    // Shut down the synthetic backlog before reporting a failing assertion.
    c.execute("DELETE FROM grepmesh_events", []).unwrap();
    drop(held);
    assert!(
        retired,
        "an old proved-missing retry waited for the held event page"
    );
    assert_eq!(
        protected,
        vec![Some(26); 5],
        "ambiguous mount, rename and stored evidence must remain"
    );
    assert!(!full_scan_finished);
    assert!(backlog >= 300_000);
}

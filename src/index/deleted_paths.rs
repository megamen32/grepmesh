#[cfg(all(test, unix))]
mod tests {
    use crate::index::*;

    #[test]
    fn deleted_worktree_rows_go_before_queue_or_full_scan_finishes() {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let root = base.join("files");
        let worktree = root.join("worktree");
        let nested = worktree.join("nested");
        let skipped = root.join("skipped_mount");
        let detached = root.join("detached_mount");
        for directory in [&nested, &skipped, &detached] {
            fs::create_dir_all(directory).unwrap();
        }
        let db = base.join("index.sqlite");
        let index = PersistentIndex::open(db.clone()).unwrap();
        let mut c = index.connection().unwrap();
        let generation = scan_journal::begin(&mut c, "unfinished", 1).unwrap();
        scan_journal::seed(&mut c, &root, std::slice::from_ref(&root)).unwrap();
        let device = device_id(&fs::symlink_metadata(&root).unwrap()).unwrap();
        assert!(scan_journal::same_mount(&c, &root, Some(device)).unwrap());

        let seed = |path: PathBuf, body: &str| {
            fs::write(&path, body).unwrap();
            let metadata = fs::symlink_metadata(&path).unwrap();
            index
                .replace_indexed_document(&IndexedDocument {
                    path,
                    body: body.into(),
                    size: metadata.len(),
                    mtime_ns: metadata_mtime_ns(&metadata),
                    stamp: Some(scan_journal::fingerprint(&metadata)),
                })
                .unwrap();
        };
        for i in 0..192 {
            seed(nested.join(format!("{i:03}.txt")), "deletedworktreetoken");
        }
        let neighbor = root.join("worktree-neighbor.txt");
        let skipped_file = skipped.join("note.txt");
        let detached_file = detached.join("note.txt");
        seed(neighbor.clone(), "neighbortoken");
        seed(skipped_file.clone(), "skippedmounttoken");
        seed(detached_file.clone(), "detachedmounttoken");
        assert_eq!(index.candidates("deletedworktreetoken").unwrap().len(), 192);
        // Model a previously indexed device whose now-empty mountpoint is on
        // the root device. A skipped mount may also reappear empty.
        scan_journal::remember(&c, &detached_file, &format!("{}:1:0:0:0:0", device ^ 1)).unwrap();
        scan_journal::skip(&index, &c, &root, &skipped, "mount unavailable").unwrap();
        fs::remove_file(&skipped_file).unwrap();
        fs::remove_file(&detached_file).unwrap();
        // Removal happens during downtime: there is no event for this subtree.
        fs::remove_dir_all(&worktree).unwrap();

        event_queue::init(&c).unwrap();
        c.execute(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<300001)
             INSERT INTO grepmesh_events(path,count,subtree,renamed,priority,created,attempts,due)
             SELECT ?1||i,1,0,0,1,1,26,1 FROM n",
            [root.join("old-locks").join("lock-").to_str().unwrap()],
        )
        .unwrap();
        // A real indexed event is a barrier: observe the service draining a
        // page, without relying on elapsed time to guess that it has run.
        let barrier = root.join("barrier.txt");
        fs::write(&barrier, "eventbarriertoken").unwrap();
        event_queue::enqueue(
            &mut c,
            &BTreeMap::from([(
                barrier.clone(),
                PendingIndexEvent {
                    count: 1,
                    renamed: true,
                    ..Default::default()
                },
            )]),
            2,
        )
        .unwrap();
        let index = IndexManager::start_with_guard(
            BTreeMap::from([("docs".into(), vec![root.clone()])]),
            vec![],
            1 << 20,
            86_400_000,
            RebuildGuardConfig {
                min_free_percent: 100.,
                max_io_pressure_percent: 0.,
            },
            Default::default(),
            Some(db),
            Default::default(),
            Default::default(),
        );
        let candidates = |token| index.candidate_paths(token, &root).unwrap_or_default();
        let deadline = Instant::now() + Duration::from_secs(30);
        while candidates("eventbarriertoken") != [barrier.clone()] {
            assert!(Instant::now() < deadline, "event barrier was not indexed");
            thread::park_timeout(Duration::from_millis(10));
        }
        assert!(event_queue::backlog(&c).unwrap().0 >= 300_000);
        assert!(index.status().maintenance.last_full_rebuild_ms.is_none());
        assert_eq!(
            c.query_row("SELECT generation FROM grepmesh_scan WHERE id=1", [], |r| r
                .get::<_, u64>(0))
                .unwrap(),
            generation
        );
        assert_eq!(candidates("neighbortoken"), [neighbor]);
        assert_eq!(candidates("skippedmounttoken"), [skipped_file]);
        assert_eq!(candidates("detachedmounttoken"), [detached_file]);
        assert!(
            candidates("deletedworktreetoken").is_empty(),
            "a deleted worktree still has indexed rows after an event page"
        );
    }
}

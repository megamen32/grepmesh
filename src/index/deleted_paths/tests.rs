use super::*;

#[test]
fn a_row_without_a_stamp_needs_a_folder_that_still_holds_something() {
    let own = |device, company| Some(Evidence { device, company });
    for (stamped, mount, current, needed) in [
        (Some(7), Some(1), Some(2), own(7, false)),
        (None, Some(1), Some(2), own(1, true)),
        (None, None, Some(2), own(2, true)),
        (None, None, None, None),
    ] {
        assert_eq!(evidence_needed(stamped, mount, current), needed);
    }
}

#[test]
fn skipped_or_renaming_rows_are_kept() {
    for (skipped, renaming, missing, expected) in [
        (false, false, true, true),
        (true, false, true, false),
        (false, true, true, false),
        (false, false, false, false),
    ] {
        assert_eq!(should_delete(skipped, renaming, missing), expected);
    }
}

#[test]
fn only_a_missing_entry_below_verified_directories_is_deletion() {
    use Entry::*;
    use Step::*;
    for (entry, below_root, expected) in [
        (Directory(Some(3)), false, Descend),
        (Directory(Some(3)), true, Descend),
        (Directory(Some(4)), false, Keep),
        (Directory(Some(4)), true, Keep),
        (Directory(None), true, Keep),
        (Missing, false, Keep),
        (Missing, true, Delete),
        (Other, true, Keep),
    ] {
        assert_eq!(deletion_step(3, entry, below_root), expected);
    }
}

#[test]
fn scheduler_preserves_due_and_retry_transitions() {
    let now = Instant::now();
    let future = now + Duration::from_secs(10);
    for (previous, at, outcome, run, next) in [
        (Some(future), now, None, false, Some(future)),
        (None, now, None, true, None),
        (
            None,
            now,
            Some(PageOutcome::Failed),
            true,
            Some(now + PAGE_INTERVAL),
        ),
        (
            None,
            now,
            Some(PageOutcome::Progress(Progress::More)),
            true,
            Some(now + PAGE_INTERVAL),
        ),
        (
            None,
            now,
            Some(PageOutcome::Progress(Progress::Done)),
            true,
            Some(now + PASS_INTERVAL),
        ),
    ] {
        let decision = schedule(previous, at, outcome);
        assert_eq!(decision.run, run);
        assert_eq!(decision.next, next);
    }
}

#[test]
fn pages_resume_at_the_last_path_until_the_end() {
    for (len, tail, expected) in [
        (0, None, None),
        (PAGE_SIZE - 1, Some("/x"), None),
        (PAGE_SIZE, Some("/x"), Some("/x")),
    ] {
        assert_eq!(next_cursor(len, tail), expected);
    }
    for (progress, delay) in [(Progress::More, 2), (Progress::Done, 300)] {
        assert_eq!(page_interval(progress), Duration::from_secs(delay));
    }
}

#[test]
fn deepest_root_controls_deletion() {
    let roots = [PathBuf::from("/files"), PathBuf::from("/files/mount")];
    for (path, expected) in [
        ("/files/mount/x", Some("/files/mount")),
        ("/files/mount-neighbor/x", Some("/files")),
        ("/files-neighbor/x", None),
    ] {
        assert_eq!(
            containing_root(&roots, Path::new(path)),
            expected.map(Path::new)
        );
    }
}

#[test]
fn only_stamped_unix_paths_supply_a_device() {
    for (stamp, device) in [
        ("12:1:0:0:0:0", Some(12)),
        ("bad:1:0:0:0:0", None),
        ("12:a:b", None),
        ("", None),
    ] {
        assert_eq!(stamp_device(stamp), device);
    }
}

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

    let seed_as = |path: PathBuf, body: &str, stamped: bool| {
        fs::write(&path, body).unwrap();
        let metadata = fs::symlink_metadata(&path).unwrap();
        index
            .replace_indexed_document(&IndexedDocument {
                path,
                body: body.into(),
                size: metadata.len(),
                mtime_ns: metadata_mtime_ns(&metadata),
                stamp: stamped.then(|| scan_journal::fingerprint(&metadata)),
            })
            .unwrap();
    };
    let seed = |path: PathBuf, body: &str| seed_as(path, body, true);
    for i in 0..192 {
        seed_as(
            nested.join(format!("{i:03}.txt")),
            "deletedworktreetoken",
            i % 8 == 0,
        );
    }
    // An unstamped row below an empty folder may be a disk that is not mounted.
    let unplugged = root.join("unplugged_mount");
    fs::create_dir_all(&unplugged).unwrap();
    let unplugged_file = unplugged.join("note.txt");
    seed_as(unplugged_file.clone(), "unpluggedtoken", false);
    fs::remove_file(&unplugged_file).unwrap();
    let neighbor = root.join("worktree-neighbor.txt");
    let skipped_file = skipped.join("note.txt");
    let detached_file = detached.join("note.txt");
    seed(neighbor.clone(), "neighbortoken");
    seed(skipped_file.clone(), "skippedmounttoken");
    seed(detached_file.clone(), "detachedmounttoken");
    assert_eq!(index.candidates("deletedworktreetoken").unwrap().len(), 192);
    // Model a previously indexed device whose now-empty mountpoint is on
    // the root device. A skipped mount may also reappear empty.
    scan_journal::remember(
        &c,
        &detached_file,
        &format!("{}:1:0:0:0:0", device ^ 1),
        false,
    )
    .unwrap();
    scan_journal::skip(&index, &c, &root, &skipped, "mount unavailable").unwrap();
    fs::remove_file(&skipped_file).unwrap();
    fs::remove_file(&detached_file).unwrap();
    // Removal happens during downtime: there is no event for this subtree.
    fs::remove_dir_all(&worktree).unwrap();

    event_queue::init(&c).unwrap();
    c.execute(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<300100)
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
    // The sweep has its own thread, so its page may land after the barrier.
    while !candidates("deletedworktreetoken").is_empty() {
        assert!(
            Instant::now() < deadline,
            "a deleted worktree still has indexed rows"
        );
        thread::park_timeout(Duration::from_millis(10));
    }
    assert_eq!(candidates("neighbortoken"), [neighbor]);
    assert_eq!(candidates("skippedmounttoken"), [skipped_file]);
    assert_eq!(candidates("detachedmounttoken"), [detached_file]);
    assert_eq!(candidates("unpluggedtoken"), [unplugged_file]);
    // The manager outlives the test; left with the backlog it takes a core
    // from the tests that run beside it.
    c.execute("DELETE FROM grepmesh_events", []).unwrap();
}

#[test]
fn a_sweep_leaves_rows_that_a_queued_rename_or_a_linked_root_still_needs() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let root = base.join("real/files");
    fs::create_dir_all(root.join("old")).unwrap();
    fs::write(root.join("other.txt"), "other").unwrap();
    let index = PersistentIndex::open(base.join("index.sqlite")).unwrap();
    let mut c = index.connection().unwrap();
    scan_journal::begin(&mut c, "unfinished", 1).unwrap();
    event_queue::init(&c).unwrap();
    let file = root.join("old/note.txt");
    fs::write(&file, "movedtoken").unwrap();
    let metadata = fs::symlink_metadata(&file).unwrap();
    index
        .replace_indexed_document(&IndexedDocument {
            path: file,
            body: "movedtoken".into(),
            size: metadata.len(),
            mtime_ns: metadata_mtime_ns(&metadata),
            stamp: None,
        })
        .unwrap();
    fs::rename(root.join("old"), root.join("new")).unwrap();
    c.execute(
        "INSERT INTO grepmesh_renames VALUES(?1,?2)",
        params![root.join("new").to_str(), root.join("old").to_str()],
    )
    .unwrap();
    let mut sweep = |root: &Path| {
        Sweeper::new(vec![root.to_path_buf()])
            .page(&index, &mut c)
            .unwrap();
        index.candidates("movedtoken").unwrap().len()
    };
    assert_eq!(sweep(&root), 1, "the rename has yet to carry the row away");
    c.execute("DELETE FROM grepmesh_renames", []).unwrap();
    std::os::unix::fs::symlink(base.join("real"), base.join("link")).unwrap();
    let mut sweep = |root: &Path| {
        Sweeper::new(vec![root.to_path_buf()])
            .page(&index, &mut c)
            .unwrap();
        index.candidates("movedtoken").unwrap().len()
    };
    assert_eq!(
        sweep(&base.join("link/files")),
        1,
        "a linked root proves nothing"
    );
    assert_eq!(sweep(&root), 0);
}

#[test]
fn the_sweep_goes_on_while_one_event_page_is_still_being_extracted() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let root = base.join("files");
    fs::create_dir_all(&root).unwrap();
    let db = base.join("index.sqlite");
    let index = PersistentIndex::open(db.clone()).unwrap();
    let mut c = index.connection().unwrap();
    scan_journal::begin(&mut c, "unfinished", 1).unwrap();
    scan_journal::seed(&mut c, &root, std::slice::from_ref(&root)).unwrap();
    let seed = |path: &Path, body: &str| {
        fs::write(path, body).unwrap();
        let metadata = fs::symlink_metadata(path).unwrap();
        index
            .replace_indexed_document(&IndexedDocument {
                path: path.into(),
                body: body.into(),
                size: metadata.len(),
                mtime_ns: metadata_mtime_ns(&metadata),
                stamp: Some(scan_journal::fingerprint(&metadata)),
            })
            .unwrap();
    };
    // More than two pages of rows sort before the one that will be deleted.
    for i in 0..600 {
        seed(&root.join(format!("{i:04}.txt")), "keptfiletoken");
    }
    let doomed = root.join("zz-doomed.txt");
    seed(&doomed, "doomedfiletoken");

    // A converter that accepts and never answers holds the event loop.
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
    fs::remove_file(&doomed).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    // A lookup that fails proves nothing about the row.
    while index.candidate_paths("doomedfiletoken", &root) != Some(Vec::new()) {
        assert!(
            Instant::now() < deadline,
            "a deleted file keeps its row while an event is being extracted"
        );
        thread::park_timeout(Duration::from_millis(50));
    }
    drop(held);
}

// One transaction per row made the trigram index write about 2 MB for each on
// the live disk; the sweep then needed weeks under its 1 MB/s pace.
#[test]
fn a_page_of_deleted_files_is_forgotten_in_few_transactions() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap().join("files");
    fs::create_dir_all(&root).unwrap();
    let index = PersistentIndex::open(root.with_file_name("index.sqlite")).unwrap();
    let mut c = index.connection().unwrap();
    scan_journal::begin(&mut c, "unfinished", 1).unwrap();
    scan_journal::seed(&mut c, &root, std::slice::from_ref(&root)).unwrap();
    for i in 0..100 {
        let path = root.join(format!("{i:03}.txt"));
        fs::write(&path, "batchedfiletoken").unwrap();
        let metadata = fs::symlink_metadata(&path).unwrap();
        index
            .replace_indexed_document(&IndexedDocument {
                path: path.clone(),
                body: "batchedfiletoken".into(),
                size: metadata.len(),
                mtime_ns: metadata_mtime_ns(&metadata),
                stamp: Some(scan_journal::fingerprint(&metadata)),
            })
            .unwrap();
        fs::remove_file(&path).unwrap();
    }
    let commits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&commits);
    c.commit_hook(Some(move || {
        counted.fetch_add(1, Ordering::Relaxed);
        false
    }));
    Sweeper::new(vec![root]).page(&index, &mut c).unwrap();
    assert!(index.candidates("batchedfiletoken").unwrap().is_empty());
    let commits = commits.load(Ordering::Relaxed);
    assert!(commits <= 5, "{commits} transactions for one page");
}

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn restart_drain_advances_through_ineligible_rows_without_interrupting() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("queue.db");
    {
        let index = PersistentIndex::open(db.clone()).unwrap();
        let writer = index.connection().unwrap();
        init(&writer).unwrap();
        writer
            .execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<60000)
                 INSERT INTO grepmesh_events
                 SELECT i,'fixture/'||i,1,i=1027,0,0,i,
                   CASE WHEN i IN (1025,1026,1027) THEN 0 ELSE 1 END,
                   CASE WHEN i=1026 THEN 90000 ELSE i END FROM n",
            )
            .unwrap();
    }
    // Simulate the durable queue surviving a restart, including an interrupted read.
    {
        let index = PersistentIndex::open(db.clone()).unwrap();
        let queue = Mutex::new(None);
        let mut pending = BTreeMap::new();
        let read = stage(&index, &queue, &mut pending, 70000).unwrap();
        read.progress_handler(1, Some(|| true));
        let error = read_drain_page(&read, 70000, 15000, true, 0)
            .err()
            .expect("interruption must not be hidden");
        assert!(error.to_string().contains("interrupted"), "{error}");
    }

    let index = PersistentIndex::open(db).unwrap();
    let queue = Mutex::new(None);
    let mut pending = BTreeMap::new();
    let mut cursor = 0;
    let mut found = false;
    for _ in 0..64 {
        let read = stage(&index, &queue, &mut pending, 70000).unwrap();
        let steps = Arc::new(AtomicUsize::new(0));
        let counter = steps.clone();
        // Deterministic budget, independent of the speed of the test machine.
        read.progress_handler(
            1000,
            Some(move || counter.fetch_add(1, Ordering::Relaxed) > 250),
        );
        let page = read_drain_page(&read, 70000, 15000, true, cursor)
            .expect("a retry-heavy backlog must not interrupt a bounded drain page");
        assert!(
            !page.candidates.is_empty(),
            "due retries must remain served"
        );
        assert!(
            page.next_sweep_cursor > cursor,
            "the cursor must advance over ineligible rows"
        );
        cursor = page.next_sweep_cursor;
        for version in page.sweep.keys() {
            assert_eq!(*version, 1025, "future and subtree rows are not eligible");
        }
        if page.sweep.contains_key(&1025) {
            found = true;
            break;
        }
    }
    assert!(
        found,
        "eligible event behind retained retries must be reached"
    );
    let writer = index.connection().unwrap();
    assert_eq!(
        backlog(&writer).unwrap().0,
        60000,
        "reading is not an acknowledgement"
    );
}

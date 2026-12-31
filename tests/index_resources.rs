#![cfg(target_os = "linux")]

use grepmesh::{backend::IndexState, index::IndexManager, rebuild_guard::RebuildGuardConfig};
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};

fn io() -> [u64; 4] {
    let data = fs::read_to_string("/proc/self/io").unwrap();
    ["rchar: ", "wchar: ", "read_bytes: ", "write_bytes: "].map(|key| {
        data.lines()
            .find_map(|line| line.strip_prefix(key))
            .unwrap()
            .parse()
            .unwrap()
    })
}

fn report(stage: &str, before: [u64; 4]) -> u64 {
    let after = io();
    let delta: [u64; 4] = std::array::from_fn(|i| after[i] - before[i]);
    eprintln!("{stage}: rchar/wchar/read_bytes/write_bytes={delta:?}");
    delta[0]
}

fn wait_for(mut ready: impl FnMut() -> bool) {
    let start = Instant::now();
    while !ready() {
        assert!(start.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn seed(dir: &Path) {
    let root = dir.join("files");
    fs::create_dir(&root).unwrap();
    let db = dir.join("index.sqlite3");
    let store = grepmesh::index::PersistentIndex::open(db.clone()).unwrap();
    let path = root.join("test.txt");
    fs::write(&path, "needle").unwrap();
    store.replace_document(&path, "needle").unwrap();
    for i in 0..8 {
        let file = root.join(format!("other{i}.txt"));
        let body = "unrelated data\n".repeat(16384);
        fs::write(&file, &body).unwrap();
        store.replace_document(&file, &body).unwrap();
    }
    drop(store);
    rusqlite::Connection::open(&db).unwrap().execute("INSERT OR REPLACE INTO grepmesh_metadata(key,value) VALUES('last_full_rebuild_ms','1')", []).unwrap();
    seed_quiet_guard(&db);
}

fn seed_quiet_guard(db: &Path) {
    fs::write(
        db.with_extension("activity-guard.json"),
        r#"{"version":1,"captured_at_ms":0,"buckets":{},"isolated_roots":[]}"#,
    )
    .unwrap();
}

#[test]
fn overdue_guarded_index_stays_idle() {
    let dir = tempfile::tempdir().unwrap();
    let child = std::env::var_os("GREPMESH_TEST_REOPEN");
    let base = child.as_deref().map(Path::new).unwrap_or(dir.path());
    if child.is_none() {
        seed(base);
        assert!(Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "overdue_guarded_index_stays_idle", "--nocapture"])
            .env("GREPMESH_TEST_REOPEN", base)
            .status()
            .unwrap()
            .success());
    }
    let db = base.join("index.sqlite3");
    let root = base.join("files");
    let path = root.join("test.txt");
    let before = io();
    let index = IndexManager::start_with_guard(
        BTreeMap::from([("docs".into(), vec![root.clone()])]),
        vec![],
        1 << 20,
        60000,
        RebuildGuardConfig {
            min_free_percent: 100.,
        },
        grepmesh::config::IndexActivityConfig {
            background_io_pressure_path: base.join("test-io.pressure"),
            ..Default::default()
        },
        Some(db.clone()),
        Default::default(),
        Default::default(),
    );
    wait_for(|| index.status().state == IndexState::Ready && index.status().last_error.is_some());
    assert!(report("startup", before) < 1 << 20);
    let hits = |term: &str| {
        index
            .search_text_hits(term, &root, 10, 0, true)
            .unwrap()
            .into_iter()
            .map(|h| h.path)
            .collect::<Vec<_>>()
    };
    let compare = |term: &str| {
        let expected = Command::new("rg")
            .args(["-Fl", "--no-config", term])
            .arg(&root)
            .output()
            .unwrap();
        assert!(matches!(expected.status.code(), Some(0 | 1)));
        let before = io();
        assert_eq!(
            hits(term),
            String::from_utf8(expected.stdout)
                .unwrap()
                .lines()
                .map(std::path::PathBuf::from)
                .collect::<Vec<_>>()
        );
        assert!(report(term, before) < 1 << 20);
    };
    compare("needle");
    if child.is_none() {
        compare("changedtoken");
        assert_eq!(index.status().indexed_files, 8);
        return;
    }
    let cpu = || {
        let mut usage = std::mem::MaybeUninit::uninit();
        unsafe {
            assert_eq!(
                libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, usage.as_mut_ptr()),
                0
            );
            let ts = usage.assume_init();
            ts.tv_sec * 1_000_000 + ts.tv_nsec / 1000
        }
    };
    let start = cpu();
    let before = io();
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        report("idle", before) < 65536,
        "blocked rebuild busy-looped"
    );
    eprintln!("idle CPU us={}", cpu() - start);
    for delete in [false, true] {
        let guard = db.with_extension("activity-guard.json");
        let old = fs::metadata(&guard).unwrap().modified().unwrap();
        let before = io();
        if delete {
            fs::remove_file(&path).unwrap();
        } else {
            fs::write(&path, "changedtoken\n").unwrap();
        }
        wait_for(|| {
            fs::metadata(&guard).unwrap().modified().unwrap() != old
                && hits("changedtoken").is_empty() == delete
        });
        assert!(report(if delete { "delete" } else { "edit" }, before) < 1 << 20);
        compare("needle");
        compare("changedtoken");
        assert_eq!(index.status().generation, 0);
    }
}
#[test]
fn due_cycle_recovers_offline_files_after_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("files");
    fs::create_dir(&root).unwrap();
    let db = temp.path().join("index.sqlite3");
    let seed = root.join("seed.txt");
    fs::write(&seed, "seedproof").unwrap();
    let store = grepmesh::index::PersistentIndex::open(db.clone()).unwrap();
    store.replace_document(&seed, "seedproof").unwrap();
    drop(store);
    seed_quiet_guard(&db);
    let c = rusqlite::Connection::open(&db).unwrap();
    c.execute_batch("INSERT OR REPLACE INTO grepmesh_metadata(key,value) VALUES ('last_full_rebuild_ms','1'),('last_scan_start_ms','1')").unwrap();
    let offline = root.join("offline.txt");
    fs::write(&offline, "offlineproof").unwrap();
    let index = IndexManager::start_with_guard(
        BTreeMap::from([("docs".into(), vec![root.clone()])]),
        vec![],
        1 << 20,
        604_800_000,
        RebuildGuardConfig::default(),
        grepmesh::config::IndexActivityConfig {
            background_io_pressure_path: temp.path().join("test-io.pressure"),
            ..Default::default()
        },
        Some(db),
        Default::default(),
        Default::default(),
    );
    wait_for(|| {
        assert!(index.status().search_ready);
        c.query_row(
            "SELECT count(*) FROM grepmesh_document_paths WHERE path=?1",
            [offline.to_str().unwrap()],
            |r| r.get::<_, usize>(0),
        )
        .unwrap()
            == 1
    });
    assert_eq!(
        index
            .search_text_hits("offlineproof", &root, 10, 0, true)
            .unwrap()[0]
            .path,
        offline
    );
}

use super::*;
use std::io::{Seek, SeekFrom, Write};
use std::time::{Duration, Instant};

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn copies_across_hosts_with_real_folders() {
    let fixture = tempfile::tempdir().unwrap();
    let left = fixture.path().join("left");
    let right = fixture.path().join("right");
    let data = vec![0x5a; 12_000_000];
    for root in [&left, &right] {
        let copy = root.join("copy");
        std::fs::create_dir_all(copy.join("empty")).unwrap();
        let mut file = std::fs::File::create(copy.join("data")).unwrap();
        file.write_all(&data).unwrap();
        file.sync_all().unwrap();
        std::fs::write(copy.join("small"), b"also check small members").unwrap();
    }
    std::fs::hard_link(left.join("copy/data"), left.join("hard-link")).unwrap();
    std::fs::create_dir(right.join("not-a-copy")).unwrap();
    let altered = right.join("not-a-copy/data");
    std::fs::write(&altered, &data).unwrap();
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(altered)
        .unwrap();
    file.seek(SeekFrom::Start((data.len() / 2) as u64)).unwrap();
    file.write_all(b"!").unwrap();

    let ask = || {
        compare(15, 64 * 1024, |stage| {
            std::future::ready(
                [("left", &left), ("right", &right)]
                    .into_iter()
                    .map(|(host, root)| {
                        let config = super::super::DiskUsageConfig {
                            roots: vec![root.clone()],
                            copy_roots: vec![root.clone()],
                            snapshot_dir: fixture.path().join(format!("{host}-cache")),
                            pause_io_pressure: 101,
                            stop_io_pressure: 102,
                            ..Default::default()
                        };
                        let report = scan::probe(
                            &config,
                            std::slice::from_ref(root),
                            &[],
                            None,
                            &stage,
                            Instant::now() + Duration::from_secs(30),
                        );
                        (host.to_owned(), report)
                    })
                    .collect(),
            )
        })
    };
    let result = ask().await;
    assert!(!result.partial, "{result:?}");
    let folders: Vec<_> = result
        .groups
        .iter()
        .filter(|g| g.kind == Kind::Folder)
        .collect();
    let files: Vec<_> = result
        .groups
        .iter()
        .filter(|g| g.kind == Kind::File)
        .collect();
    assert_eq!(folders.len(), 1, "{result:?}");
    assert_eq!(files.len(), 1, "{result:?}");
    for group in [folders[0], files[0]] {
        assert_eq!(group.members.len(), 2, "{group:?}");
        assert_eq!(group.members[0].host, "left");
        assert_eq!(group.members[1].host, "right");
        assert!(group
            .members
            .iter()
            .all(|member| member.path.contains("/copy")));
        assert!(group.reclaimable_bytes >= data.len() as u64, "{group:?}");
    }
    assert_eq!(
        files[0].reclaimable_bytes,
        files[0].members[1].private_bytes.unwrap()
    );
    assert_eq!(
        folders[0].reclaimable_bytes,
        folders[0].members[1].private_bytes.unwrap()
    );

    // A same-size edit in a small member invalidates the folder, not the large file.
    std::fs::write(right.join("copy/small"), b"also Check small members").unwrap();
    let after = ask().await;
    assert!(!after.partial, "{after:?}");
    assert_eq!(after.groups.len(), 1, "{after:?}");
    assert_eq!(after.groups[0].kind, Kind::File);
}

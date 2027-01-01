use crate::{
    backend::LocalBackend,
    disk_usage::DiskUsageConfig,
    jobs::SearchJobs,
    mcp::{DiskUsageArgs, MeshService},
    topology::{PeerConfig, Topology},
};
use serde_json::{json, Value};
use std::fs::{File, FileTimes, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use std::time::{Duration, SystemTime};

#[tokio::test]
async fn copies_across_hosts_with_real_folders() {
    let fixture = tempfile::tempdir().unwrap();
    let left = fixture.path().join("left");
    let right = fixture.path().join("right");
    let left_copy = left.join("copy");
    let right_copy = right.join("renamed-copy");
    // Fully written, block-aligned payloads let us check data bytes without
    // including blocks the filesystem may allocate for extent-tree metadata.
    let data = vec![0x5a; 12 * 1024 * 1024];
    let small = vec![0x35; 64 * 1024];
    for copy in [&left_copy, &right_copy] {
        std::fs::create_dir_all(copy.join("empty/nested")).unwrap();
        for (name, contents) in [("data", data.as_slice()), ("small", small.as_slice())] {
            let mut file = File::create(copy.join(name)).unwrap();
            file.write_all(contents).unwrap();
            file.sync_all().unwrap();
        }
    }
    std::fs::hard_link(left_copy.join("data"), left.join("hard-link")).unwrap();
    std::fs::write(right.join("not-a-copy"), &data).unwrap();
    edit_middle(&right.join("not-a-copy"), data.len(), b'?');

    let service = |id, root: &Path, peers| {
        MeshService::new(
            LocalBackend::new(
                id,
                root,
                crate::config::LimitsConfig {
                    peer_timeout_ms: 30_000,
                    ..Default::default()
                },
            ),
            Topology::new(id, peers),
        )
        .with_disk_usage(DiskUsageConfig {
            roots: vec![root.to_owned()],
            copy_roots: vec![root.to_owned()],
            exclude_globs: vec![root.join("excluded").to_str().unwrap().into()],
            snapshot_dir: fixture.path().join(format!("{id}-cache")),
            ..Default::default()
        })
    };
    let peer = service("right", &right, vec![]);
    let jobs = SearchJobs::default();
    let app = axum::Router::new().route(
        "/mcp",
        axum::routing::post(move |axum::Json(payload): axum::Json<Value>| {
            let peer = peer.clone();
            let jobs = jobs.clone();
            async move { axum::Json(crate::server::ask(&peer, &jobs, payload).await) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let (shutdown, stop) = tokio::sync::oneshot::channel::<()>();
    let peer_task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stop.await;
            })
            .await
    });
    let local = service(
        "left",
        &left,
        vec![PeerConfig {
            host_id: "right".into(),
            local_url: url.clone(),
            routable_url: url,
            gptadmin_proxy_url: None,
            gptadmin_relay_url: None,
        }],
    );

    let ask = |id| {
        let local = local.clone();
        async move {
            let request = json!({"host":"*", "copies":true, "request_id":id});
            let args: DiskUsageArgs = serde_json::from_value(request.clone()).unwrap();
            local.call_disk_usage(args, request).await.unwrap()
        }
    };
    let found = ask("initial-copies").await;
    edit_middle(&right_copy.join("data"), data.len(), b'!');
    let after = ask("after-middle-edit").await;

    // An identical folder outside the caller-visible view must not appear
    // even when a peer returns a partial answer.
    std::fs::create_dir_all(right.join("excluded")).unwrap();
    std::fs::rename(&right_copy, right.join("excluded/private-copy")).unwrap();
    edit_middle(
        &right.join("excluded/private-copy/data"),
        data.len(),
        data[data.len() / 2],
    );
    let excluded = ask("after-excluding-private-copy").await;
    shutdown.send(()).unwrap();
    peer_task.await.unwrap().unwrap();

    assert!(!found.partial, "{:?}", found.data);
    let groups = found.data["copies"]["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 2, "{groups:?}");
    for (kind, suffix, bytes) in [
        ("file", "/data", data.len() as u64),
        ("folder", "", (data.len() + small.len()) as u64),
    ] {
        let group = groups.iter().find(|group| group["kind"] == kind).unwrap();
        let members = group["members"].as_array().unwrap();
        assert_eq!(members.len(), 2, "{group:?}");
        for (member, (host, copy)) in members
            .iter()
            .zip([("left", &left_copy), ("right", &right_copy)])
        {
            assert_eq!(member["host"], host);
            assert_eq!(member["path"], format!("{}{suffix}", copy.display()));
        }
        assert_eq!(group["reclaimable_bytes"], bytes, "{group:?}");
    }
    assert!(!after.partial, "{:?}", after.data);
    assert_eq!(after.data["copies"]["groups"], json!([]));
    assert!(excluded.partial, "{:?}", excluded.data);
    assert_eq!(excluded.data["copies"]["groups"], json!([]));
    assert!(!excluded.data.to_string().contains("private-copy"));
}

fn edit_middle(path: &Path, size: usize, byte: u8) {
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start((size / 2) as u64)).unwrap();
    file.write_all(&[byte]).unwrap();
    // Force cache invalidation independently of the filesystem's timestamp resolution.
    file.set_times(
        FileTimes::new().set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000)),
    )
    .unwrap();
    file.sync_all().unwrap();
}

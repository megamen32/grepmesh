//! A cancelled search stops reading disks, on this machine and on the others.
use crate::{
    jobs::SearchJobs,
    native_mesh::tests::{machine_a, Fault},
    server::ask,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

const LOG: &str = "GREPMESH_TEST_CANCEL_LOG";

/// The scans started so far: process id and the folder each one reads.
fn scans(log: &Path) -> BTreeMap<i32, PathBuf> {
    let text = std::fs::read_to_string(log).unwrap_or_default();
    text.lines()
        .filter_map(|line| line.split_once(' '))
        .map(|(pid, folder)| (pid.parse().unwrap(), folder.into()))
        .collect()
}

fn runs(pid: &i32) -> bool {
    unsafe { libc::kill(*pid, 0) == 0 }
}

async fn until(what: &str, mut holds: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !holds() {
        assert!(Instant::now() < deadline, "not in time: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn task(method: &str, params: Value) -> Value {
    let mut params = params;
    params["_meta"] = json!({"io.modelcontextprotocol/clientCapabilities":
        {"extensions": {"io.modelcontextprotocol/tasks": {}}}});
    json!({"id": 1, "method": method, "params": params})
}

async fn cancel_while_both_machines_scan(log: &Path) {
    let ([files_a, files_b, _wire], a, jobs_of_b) = machine_a(|_, _| Fault::None).await;
    let jobs = SearchJobs::default();
    let question = json!({"query": "cedar_needle", "hosts": ["A", "B"], "mode": "literal"});
    let start = task(
        "tools/call",
        json!({"name": "search", "arguments": question}),
    );
    let started = ask(&a, &jobs, start).await;
    let id = started["result"]["taskId"].as_str().unwrap().to_owned();
    for folder in [&files_a, &files_b] {
        let folder = folder.path().canonicalize().unwrap();
        until("both machines scan", || {
            scans(log).values().any(|seen| *seen == folder)
        })
        .await;
    }

    ask(&a, &jobs, task("tasks/cancel", json!({"taskId": id}))).await;
    until("the scans end", || !scans(log).keys().any(runs)).await;
    let told = ask(&a, &jobs, task("tasks/get", json!({"taskId": id}))).await;
    assert_eq!(told["result"]["status"], "cancelled", "{told}");
    assert_eq!(jobs_of_b.count(), 1);
    // Nothing starts again behind the back of the one who cancelled.
    let count = scans(log).len();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(scans(log).len(), count);
}

#[test]
fn a_cancelled_search_stops_its_scans_on_every_machine() {
    if let Some(log) = std::env::var_os(LOG) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        return runtime.block_on(cancel_while_both_machines_scan(Path::new(&log)));
    }
    // The fake ripgrep comes through the environment, so the scenario has its own process.
    let temp = tempfile::tempdir().unwrap();
    let (rg, log) = (temp.path().join("rg"), temp.path().join("scans"));
    std::fs::write(
        &rg,
        format!(
            "#!/bin/sh\necho \"$$ $(pwd -P)\" >> '{}'\nexec /bin/sleep 20\n",
            log.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&rg, std::fs::Permissions::from_mode(0o700)).unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "cancel_tests::a_cancelled_search_stops_its_scans_on_every_machine",
            "--nocapture",
        ])
        .env(LOG, &log)
        .env("GREPMESH_TEST_RG_PATH", &rg)
        .output()
        .unwrap();
    let told = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{told}");
}

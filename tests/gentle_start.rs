#![cfg(target_os = "linux")]

use serde_json::{json, Value};
use std::{
    ffi::CString,
    fs,
    net::TcpListener,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::ffi::OsStrExt,
    },
    path::{Path, PathBuf},
    process::{Child, Command},
    time::{Duration, Instant},
};

struct Server(Child, String);

impl Server {
    fn launch(config: &Path) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let mut settings: Value = serde_json::from_slice(&fs::read(config).unwrap()).unwrap();
        settings["bind"] = json!(addr.to_string());
        fs::write(config, settings.to_string()).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_grepmesh-mcp"))
            .arg("--config")
            .arg(config)
            .spawn()
            .unwrap();
        let server = Self(child, format!("http://{addr}"));
        wait(|| {
            client()
                .get(format!("{}/health", server.1))
                .send()
                .is_ok_and(|r| r.status().is_success())
        });
        server
    }

    fn call(&self, name: &str, arguments: Value) -> Value {
        let response: Value = client().post(format!("{}/mcp", self.1))
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":name,"arguments":arguments}}))
            .send().unwrap().error_for_status().unwrap().json().unwrap();
        assert_ne!(response["result"]["isError"], true, "{response}");
        serde_json::from_str(
            response["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or_else(|| panic!("{response}")),
        )
        .unwrap()
    }

    fn status(&self) -> Value {
        self.call("search_status", json!({}))["local"].clone()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn client() -> reqwest::blocking::Client {
    reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap()
}

fn wait(mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(25);
    while !ready() {
        assert!(
            Instant::now() < deadline,
            "GrepMesh did not reach the expected state"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn fixture(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let root = dir.join("files");
    let config = dir.join("config.json");
    let pressure = dir.join("io.pressure");
    fs::create_dir(&root).unwrap();
    set_pressure(&pressure, 0);
    fs::write(
        config.as_path(),
        json!({
            "root":root,"host_id":"fixture","index_path":dir.join("index.sqlite"),
            "limits":{"index_activity":{"background_io_pressure_path":pressure}}
        })
        .to_string(),
    )
    .unwrap();
    (root, config, pressure)
}

fn set_pressure(path: &Path, full: u8) {
    let temporary = path.with_extension("tmp");
    fs::write(&temporary, format!("some avg10=98.00 avg60=98.00 avg300=98.00 total=1\nfull avg10=0.00 avg60={full}.00 avg300=0.00 total=1\n")).unwrap();
    fs::rename(temporary, path).unwrap();
}

struct Opens(OwnedFd);

impl Opens {
    fn at(path: &Path) -> Self {
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        assert!(fd >= 0);
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        let path = CString::new(path.as_os_str().as_bytes()).unwrap();
        assert!(
            unsafe { libc::inotify_add_watch(fd.as_raw_fd(), path.as_ptr(), libc::IN_OPEN) } >= 0
        );
        Self(fd)
    }

    fn observed(&self) -> bool {
        let mut bytes = [0u8; 4096];
        let count =
            unsafe { libc::read(self.0.as_raw_fd(), bytes.as_mut_ptr().cast(), bytes.len()) };
        if count < 0 {
            assert_eq!(
                std::io::Error::last_os_error().kind(),
                std::io::ErrorKind::WouldBlock
            );
        }
        count > 0
    }
}

#[test]
fn completed_index_reopens_without_enumerating_unchanged_directories() {
    let dir = tempfile::tempdir().unwrap();
    let (root, config, pressure) = fixture(dir.path());
    let nested = root.join("nested");
    fs::create_dir(&nested).unwrap();
    fs::write(nested.join("proof.txt"), "gentleproof").unwrap();
    let first = Server::launch(&config);
    wait(|| {
        let local = first.status();
        local["last_full_rebuild_ms"].is_u64() && local["watch_coverage"] == "complete"
    });
    drop(first);
    fs::remove_file(pressure).unwrap();
    let opens = Opens::at(&nested);
    let second = Server::launch(&config);
    wait(|| {
        let local = second.status();
        local["search_ready"] == true && local["watch_coverage"] == "complete"
    });
    assert!(
        !opens.observed(),
        "restart opened an unchanged source directory/tree"
    );
}

#[test]
fn edit_before_watch_attachment_requests_recovery_on_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (root, config, pressure) = fixture(dir.path());
    let source = root.join("proof.txt");
    fs::write(&source, "oldproof").unwrap();
    let first = Server::launch(&config);
    wait(|| {
        let local = first.status();
        local["last_full_rebuild_ms"].is_u64() && local["watch_coverage"] == "complete"
    });
    drop(first);

    // Keep recovery pending even on a runner with plenty of free disk, so the
    // test can inspect the durable request without racing a completed pass.
    let mut settings: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    settings["limits"]["full_rebuild_min_free_percent"] = json!(100);
    fs::write(&config, settings.to_string()).unwrap();
    set_pressure(&pressure, 73);
    let restarted = Server::launch(&config);
    wait(|| {
        let local = restarted.status();
        local["search_ready"] == true && local["background_io_paused"] == true
    });
    assert!(restarted.status()["watch_coverage"].is_null());
    // An in-place write does not invalidate the directory's cached listing.
    fs::write(&source, "newproof").unwrap();
    set_pressure(&pressure, 0);
    wait(|| restarted.status()["watch_coverage"] == "complete");
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite")).unwrap();
    let latched: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM grepmesh_metadata WHERE key='watch_recovery')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        latched,
        "the edit preceded watch attachment but did not schedule recovery"
    );
}

#[test]
fn high_full_pressure_pauses_only_background_and_default_rate_limits_resume() {
    let dir = tempfile::tempdir().unwrap();
    let (root, config, pressure) = fixture(dir.path());
    // An inert 3 MB input exercises the content budget without expensive extraction or SQLite writes.
    let large = root.join("binary.dat");
    fs::write(&large, vec![0; 3_000_000]).unwrap();
    fs::write(root.join("proof.txt"), "gentleproof").unwrap();
    let opens = Opens::at(&large);
    set_pressure(&pressure, 73);
    let server = Server::launch(&config);
    wait(|| {
        let local = server.status();
        local["background_io_paused"] == true || local["last_full_rebuild_ms"].is_u64()
    });
    assert_eq!(server.status()["background_io_paused"], true);
    assert!(
        !opens.observed(),
        "background opened a source file while paused"
    );
    let response = server.call(
        "search",
        json!({"query":"gentleproof","mode":"literal","wait_ms":3000,"verbose":true}),
    );
    assert!(
        response["results"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["path"]
                .as_str()
                .is_some_and(|p| p.ends_with("/proof.txt"))),
        "{response}"
    );
    assert!(server.status()["last_full_rebuild_ms"].is_null());
    let began = Instant::now();
    set_pressure(&pressure, 0);
    wait(|| server.status()["last_full_rebuild_ms"].is_u64());
    assert!(
        began.elapsed() >= Duration::from_secs(3),
        "3 MB read in less than three seconds"
    );
}

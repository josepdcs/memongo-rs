//! Stopping and cleaning up with a real mongod, on every platform: these run
//! only with `MEMONGO_MONGOD_BIN` set.

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use memongo::Options;

const CHILD_DIR: &str = "MEMONGO_ORPHAN_TEST_DIR";

/// Run in a child process by the test below: starts a server and waits to be
/// killed.
#[test]
fn child_starts_a_server_and_waits() {
    let Some(dir) = std::env::var_os(CHILD_DIR) else {
        return;
    };
    let _server = Options::default().replica_set(true).start().unwrap();
    std::fs::write(Path::new(&dir).join("ready"), "").unwrap();
    std::thread::sleep(Duration::from_secs(120));
}

#[test]
fn killing_the_process_removes_the_data_of_its_mongod() {
    if std::env::var_os("MEMONGO_MONGOD_BIN").is_none() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    // The data directory is created here, as the child's temporary directory.
    let tmp = dir.path().join("tmp");
    std::fs::create_dir(&tmp).unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_starts_a_server_and_waits"])
        .env(CHILD_DIR, dir.path())
        .env("TMPDIR", &tmp)
        .env("TMP", &tmp)
        .env("TEMP", &tmp)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while !dir.path().join("ready").exists() {
        assert!(child.try_wait().unwrap().is_none(), "the child failed");
        assert!(Instant::now() < deadline, "the child did not start mongod");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(data_dirs(&tmp) > 0);

    // No destructors run.
    child.kill().unwrap();
    child.wait().unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while data_dirs(&tmp) > 0 {
        assert!(Instant::now() < deadline, "the data was not removed");
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn data_dirs(tmp: &Path) -> usize {
    std::fs::read_dir(tmp)
        .unwrap()
        .filter(|e| {
            let name = e.as_ref().unwrap().file_name();
            name.to_string_lossy().starts_with("memongo-")
        })
        .count()
}

/// mongod is asked to shut down (with `SIGTERM`, or its event on Windows)
/// rather than killed after the whole grace period.
#[test]
fn stop_does_not_wait_out_the_shutdown_timeout() {
    if std::env::var_os("MEMONGO_MONGOD_BIN").is_none() {
        return;
    }
    let mut server = Options::default()
        .shutdown_timeout(Duration::from_secs(60))
        .start()
        .unwrap();
    let start = Instant::now();
    server.stop();
    assert!(
        start.elapsed() < Duration::from_secs(30),
        "{:?}",
        start.elapsed()
    );
}

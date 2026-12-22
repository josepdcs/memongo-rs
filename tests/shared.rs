#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use memongo::{Error, LogLevel, Options};

/// A fake mongod that appends `<pid> <dbpath>` to `<dir>/started` every time
/// it is launched, then runs `script`.
fn fake_mongod(dir: &Path, script: &str) -> PathBuf {
    let p = dir.join("mongod");
    std::fs::write(
        &p,
        format!(
            "#!/bin/sh\n[ \"$1\" = --version ] && {{ echo 'db version v6.0.4'; exit 0; }}\n\
             echo \"$$ $2\" >> {started}\n{script}\n",
            started = dir.join("started").display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    p
}

fn ready_on(port: u16) -> String {
    format!("echo 'waiting for connections on port {port}'; exec sleep 30")
}

fn opts(bin: PathBuf) -> Options {
    Options::default()
        .mongod_bin(bin)
        .log_level(LogLevel::Silent)
        .startup_timeout(Duration::from_secs(5))
}

/// `(pid, dbpath)` of every launch of the fake mongod in `dir`.
fn launches(dir: &Path) -> Vec<(u32, PathBuf)> {
    std::fs::read_to_string(dir.join("started"))
        .unwrap_or_default()
        .lines()
        .map(|l| {
            let (pid, db) = l.split_once(' ').unwrap();
            (pid.parse().unwrap(), db.into())
        })
        .collect()
}

fn alive(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap()
        .success()
}

#[test]
fn concurrent_callers_share_one_server() {
    let dir = tempfile::tempdir().unwrap();
    let bin = fake_mongod(dir.path(), &format!("sleep 0.3; {}", ready_on(5101)));
    let servers: Vec<usize> = (0..8)
        .map(|_| {
            let o = opts(bin.clone());
            std::thread::spawn(move || o.start_shared().unwrap() as *const _ as usize)
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|h| h.join().unwrap())
        .collect();
    assert!(servers.windows(2).all(|w| w[0] == w[1]));
    assert_eq!(launches(dir.path()).len(), 1);
    assert_eq!(
        memongo::shared_with_options(opts(bin)).unwrap().port(),
        5101
    );
}

#[test]
fn different_configurations_get_different_servers() {
    let dir = tempfile::tempdir().unwrap();
    let bin = fake_mongod(dir.path(), &ready_on(5102));
    let a = opts(bin.clone()).start_shared().unwrap();
    // Logging and timeouts do not matter...
    let same = opts(bin.clone())
        .log_level(LogLevel::Debug)
        .startup_timeout(Duration::from_secs(9))
        .start_shared()
        .unwrap();
    // ...but the version does.
    let other = opts(bin).mongo_version("6.0.5").start_shared().unwrap();
    assert!(std::ptr::eq(a, same));
    assert!(!std::ptr::eq(a, other));
    assert_eq!(launches(dir.path()).len(), 2);
}

#[test]
fn failed_start_is_retried() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("failed-once");
    let bin = fake_mongod(
        dir.path(),
        &format!(
            "if [ ! -e {m} ]; then touch {m}; echo 'shutting down with code:1'; exit 1; fi\n{}",
            ready_on(5103),
            m = marker.display()
        ),
    );
    let err = opts(bin.clone()).start_shared().unwrap_err();
    assert!(matches!(err, Error::Startup(_)), "{err}");
    assert_eq!(opts(bin).start_shared().unwrap().port(), 5103);
}

const CHILD_ENV: &str = "MEMONGO_SHARED_TEST_BIN";

/// Runs in a child process (see `cleaned_up_when_the_process_exits`): starts
/// a shared server and lets the process exit without dropping it.
#[test]
fn child_process_starts_shared_server() {
    let Some(bin) = std::env::var_os(CHILD_ENV) else {
        return;
    };
    opts(bin.into()).start_shared().unwrap();
}

#[test]
fn cleaned_up_when_the_process_exits() {
    let dir = tempfile::tempdir().unwrap();
    let bin = fake_mongod(dir.path(), &ready_on(5104));
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_process_starts_shared_server", "--quiet"])
        .env(CHILD_ENV, &bin)
        .stdout(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(status.success());

    let Ok([(pid, db_dir)]) = <[_; 1]>::try_from(launches(dir.path())) else {
        panic!("expected exactly one launch: {:?}", launches(dir.path()));
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while (alive(pid) || db_dir.exists()) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(!alive(pid), "mongod {pid} outlived its test process");
    assert!(!db_dir.exists(), "{} was left behind", db_dir.display());
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "current_thread")]
async fn shared_async_returns_the_same_server() {
    let dir = tempfile::tempdir().unwrap();
    let bin = fake_mongod(dir.path(), &format!("sleep 0.3; {}", ready_on(5105)));
    let (a, b) = tokio::join!(
        opts(bin.clone()).start_shared_async(),
        memongo::shared_with_options_async(opts(bin.clone())),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    let sync = opts(bin).start_shared().unwrap();
    assert!(std::ptr::eq(a, b) && std::ptr::eq(a, sync));
    assert_eq!(launches(dir.path()).len(), 1);
}

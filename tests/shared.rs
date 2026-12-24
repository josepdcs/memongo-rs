#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use std::sync::{Arc, LazyLock, Mutex};

use memongo::{Error, Options};

/// A subscriber passing every warning to `sink`.
fn warnings(sink: impl Fn(&str) + Send + Sync + 'static) -> tracing::Dispatch {
    struct Writer(Arc<dyn Fn(&str) + Send + Sync>);
    impl std::io::Write for Writer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            (self.0)(&String::from_utf8_lossy(buf));
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    // With a single subscriber alive, `tracing` may cache an event as disabled
    // when a thread without one (other tests here) hits it first.
    static SECOND: LazyLock<tracing::Dispatch> =
        LazyLock::new(|| tracing::Dispatch::new(tracing_subscriber::registry()));
    LazyLock::force(&SECOND);
    let sink: Arc<dyn Fn(&str) + Send + Sync> = Arc::new(sink);
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || Writer(sink.clone()))
        .finish()
        .into()
}

/// A fake mongod that appends `<pid> <dbpath>` to `<dir>/started` every time
/// it is launched, then runs `script`. `$DIR` holds `<dir>`; paths are never
/// interpolated into the script, so any `TMPDIR` works.
fn fake_mongod(dir: &Path, script: &str) -> PathBuf {
    let p = dir.join("mongod");
    std::fs::write(
        &p,
        format!(
            "#!/bin/sh\n[ \"$1\" = --version ] && {{ echo 'db version v6.0.4'; exit 0; }}\n\
             DIR=\"$(dirname \"$0\")\"\necho \"$$ $2\" >> \"$DIR/started\"\n{script}\n"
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

/// Whether `pid` is running. A zombie (exited but not yet reaped, e.g. in a
/// container whose PID 1 does not reap orphans) counts as not running.
fn alive(pid: u32) -> bool {
    let out = Command::new("ps")
        .args(["-o", "stat=", "-p", &pid.to_string()])
        .output()
        .unwrap();
    let stat = String::from_utf8_lossy(&out.stdout);
    let stat = stat.trim();
    !stat.is_empty() && !stat.starts_with('Z')
}

fn wait_until(mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cond() {
        if Instant::now() > deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    true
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
    // Timeouts do not matter...
    let same = opts(bin.clone())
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
    let bin = fake_mongod(
        dir.path(),
        &format!(
            "if [ ! -e \"$DIR/failed-once\" ]; then touch \"$DIR/failed-once\"; \
             echo 'shutting down with code:1'; exit 1; fi\n{}",
            ready_on(5103)
        ),
    );
    let err = opts(bin.clone()).start_shared().unwrap_err();
    assert!(matches!(err, Error::Startup(_)), "{err}");
    assert_eq!(opts(bin).start_shared().unwrap().port(), 5103);
}

#[test]
fn concurrent_callers_get_the_failure() {
    let dir = tempfile::tempdir().unwrap();
    let bin = fake_mongod(
        dir.path(),
        "sleep 0.5; echo 'shutting down with code:1'; exit 1",
    );
    let results: Vec<_> = (0..8)
        .map(|_| {
            let o = opts(bin.clone());
            std::thread::spawn(move || o.start_shared().map(|_| ()))
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|h| h.join().unwrap())
        .collect();
    for r in &results {
        assert!(
            matches!(r, Err(Error::Startup(m)) if m.contains("server shut down")),
            "{r:?}"
        );
    }
    // Whether a caller joins the in-flight attempt depends on scheduling;
    // that callers share one attempt is tested deterministically in
    // `shared::tests::concurrent_waiters_share_one_failed_attempt`.
    let before = launches(dir.path()).len();
    assert!((1..=8).contains(&before), "{before}");
    // A later call tries again.
    assert!(opts(bin).start_shared().is_err());
    assert_eq!(launches(dir.path()).len(), before + 1);
}

#[test]
fn a_crashed_server_is_replaced() {
    let dir = tempfile::tempdir().unwrap();
    // The first mongod crashes shortly after becoming ready.
    let bin = fake_mongod(
        dir.path(),
        &format!(
            "if [ ! -e \"$DIR/crashed\" ]; then touch \"$DIR/crashed\"; \
             echo 'waiting for connections on port 5106'; sleep 0.3; exit 1; fi\n{}",
            ready_on(5107)
        ),
    );
    let first = opts(bin.clone()).start_shared().unwrap();
    assert_eq!(first.port(), 5106);
    assert!(wait_until(|| !first.is_running()));

    let second = opts(bin.clone()).start_shared().unwrap();
    assert!(!std::ptr::eq(first, second));
    assert_eq!(second.port(), 5107);
    assert!(second.is_running());
    assert!(std::ptr::eq(second, opts(bin).start_shared().unwrap()));
    assert_eq!(launches(dir.path()).len(), 2);

    // The crashed instance was reaped and its files removed right away,
    // not at process exit.
    let (old_pid, old_db) = launches(dir.path())[0].clone();
    assert!(!alive(old_pid), "crashed mongod {old_pid} was not reaped");
    assert!(!old_db.exists(), "{} was left behind", old_db.display());
    assert_eq!(first.pid(), None);
}

/// A fake mongod whose first launch crashes right after becoming ready and
/// whose later launches run `then`.
fn crashing_once(dir: &Path, then: &str) -> PathBuf {
    fake_mongod(
        dir,
        &format!(
            "if [ ! -e \"$DIR/crashed\" ]; then touch \"$DIR/crashed\"; \
             echo 'waiting for connections on port 5109'; sleep 0.3; exit 1; fi\n{then}"
        ),
    )
}

#[test]
fn a_failed_replacement_is_reported_as_such() {
    let dir = tempfile::tempdir().unwrap();
    let bin = crashing_once(dir.path(), "echo 'shutting down with code:1'; exit 1");
    let lines = Arc::new(Mutex::new(String::new()));
    let sink = lines.clone();
    let warnings = warnings(move |line| sink.lock().unwrap().push_str(line));
    tracing::dispatcher::with_default(&warnings, || {
        let first = opts(bin.clone()).start_shared().unwrap();
        assert!(wait_until(|| !first.is_running()));
        assert!(opts(bin).start_shared().is_err());
    });

    let lines = lines.lock().unwrap();
    assert!(lines.contains("starting a replacement failed"), "{lines}");
    assert!(!lines.contains("was replaced"), "{lines}");
}

#[test]
fn a_panicking_subscriber_does_not_undo_a_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let bin = crashing_once(dir.path(), &ready_on(5110));
    let panics = warnings(|line| assert!(!line.contains("was replaced"), "subscriber panics"));
    let first = opts(bin.clone()).start_shared().unwrap();
    assert!(wait_until(|| !first.is_running()));

    // The replacement starts, then the subscriber panics while reporting it.
    let o = opts(bin.clone());
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            tracing::dispatcher::with_default(&panics, || o.start_shared())
        }))
        .is_err()
    );

    // The published replacement is still the shared server.
    let second = opts(bin).start_shared().unwrap();
    assert_eq!(second.port(), 5110);
    assert!(second.is_running());
    assert_eq!(launches(dir.path()).len(), 2);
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
    wait_until(|| !alive(pid) && !db_dir.exists());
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

#[cfg(all(feature = "tokio", target_os = "linux"))]
const THREADS_CHILD_ENV: &str = "MEMONGO_SHARED_THREADS_TEST_BIN";

/// Async callers waiting for a cold start must not each get an OS thread:
/// only one thread starts mongod. Runs in its own process (see
/// `async_waiters_do_not_spawn_threads`) so no other test's threads count.
#[cfg(all(feature = "tokio", target_os = "linux"))]
#[tokio::test(flavor = "current_thread")]
async fn child_process_counts_startup_threads() {
    fn startup_threads() -> usize {
        std::fs::read_dir("/proc/self/task")
            .unwrap()
            .filter_map(|t| std::fs::read_to_string(t.ok()?.path().join("comm")).ok())
            // `memongo-start` would be a second, redundant startup thread.
            .filter(|name| matches!(name.trim(), "memongo-shared" | "memongo-start"))
            .count()
    }

    let Some(bin) = std::env::var_os(THREADS_CHILD_ENV) else {
        return;
    };
    let bin = PathBuf::from(bin);
    let gate = bin.parent().unwrap().join("gate");

    let mut waiters = tokio::task::JoinSet::new();
    for _ in 0..50 {
        waiters.spawn(opts(bin.clone()).start_shared_async());
    }
    // mongod cannot become ready before the gate opens, so the startup
    // thread is still running when it is counted.
    // Let the tasks run (this runtime has a single thread) until mongod
    // has been launched.
    let deadline = Instant::now() + Duration::from_secs(10);
    while launches(bin.parent().unwrap()).is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(launches(bin.parent().unwrap()).len(), 1);
    assert_eq!(startup_threads(), 1);
    std::fs::write(&gate, "").unwrap();

    let servers: Vec<_> = waiters.join_all().await;
    let first = *servers[0].as_ref().unwrap();
    assert!(
        servers
            .iter()
            .all(|s| std::ptr::eq(*s.as_ref().unwrap(), first))
    );
    assert_eq!(launches(bin.parent().unwrap()).len(), 1);

    // A cached server is returned without spawning anything.
    assert!(wait_until(|| startup_threads() == 0));
    for _ in 0..50 {
        opts(bin.clone()).start_shared_async().await.unwrap();
    }
    assert_eq!(startup_threads(), 0);
}

#[cfg(all(feature = "tokio", target_os = "linux"))]
#[test]
fn async_waiters_do_not_spawn_threads() {
    let dir = tempfile::tempdir().unwrap();
    let bin = fake_mongod(
        dir.path(),
        &format!(
            "while [ ! -e \"$DIR/gate\" ]; do sleep 0.05; done\n{}",
            ready_on(5108)
        ),
    );
    let out = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "child_process_counts_startup_threads",
            "--nocapture",
        ])
        .env(THREADS_CHILD_ENV, &bin)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

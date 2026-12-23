//! The `tracing` events reach the caller's subscriber from every thread
//! memongo starts. Every test here uses a scoped (thread-local) subscriber.
#![cfg(unix)]

use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use memongo::Options;

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Logs {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }

    /// Waits for a line containing all of `parts`: mongod's output is read
    /// concurrently.
    fn assert_line(&self, parts: &[&str]) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !self
            .text()
            .lines()
            .any(|l| parts.iter().all(|p| l.contains(p)))
        {
            assert!(
                Instant::now() < deadline,
                "no line with {parts:?} in:\n{}",
                self.text()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

fn subscriber(filter: &str, logs: &Logs) -> impl tracing::Subscriber + Send + Sync {
    let logs = logs.clone();
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_thread_names(true)
        .with_ansi(false)
        .with_writer(move || logs.clone())
        .finish()
}

fn fake_mongod() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("mongod");
    std::fs::write(
        &p,
        "#!/bin/sh\n[ \"$1\" = --version ] && { echo 'db version v6.0.4'; exit 0; }\n\
         echo hello-stderr >&2\necho hello-stdout\n\
         echo 'waiting for connections on port 4545'\nexec sleep 30\n",
    )
    .unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    (dir, p)
}

fn opts(bin: PathBuf) -> Options {
    Options::default()
        .mongod_bin(bin)
        .startup_timeout(Duration::from_secs(5))
}

fn assert_startup_and_output(logs: &Logs, startup_thread: &str) {
    logs.assert_line(&[
        startup_thread,
        "memongo_start{",
        "replica_set=false",
        "version=\"6.0.4\"",
        " memongo: Detected mongod version",
    ]);
    for stream in ["stdout", "stderr"] {
        logs.assert_line(&[
            &format!("memongo-{stream}"),
            "mongod{port=",
            &format!(" memongo::mongod: hello-{stream}"),
        ]);
    }
}

#[test]
fn a_thread_local_subscriber_receives_events_from_memongo_threads() {
    let (_d, bin) = fake_mongod();
    let logs = Logs::default();
    let _server = tracing::subscriber::with_default(subscriber("memongo=debug", &logs), || {
        opts(bin).start().unwrap()
    });
    assert_startup_and_output(&logs, "memongo-start");
}

#[test]
fn targets_can_be_filtered_independently() {
    let (_d, bin) = fake_mongod();
    let own = Logs::default();
    let _server = tracing::subscriber::with_default(
        subscriber("memongo=debug,memongo::mongod=off", &own),
        || opts(bin.clone()).start().unwrap(),
    );
    let mongod = Logs::default();
    let _server =
        tracing::subscriber::with_default(subscriber("memongo::mongod=debug", &mongod), || {
            opts(bin).start().unwrap()
        });

    own.assert_line(&[" memongo: Starting MongoDB"]);
    mongod.assert_line(&["hello-stdout"]);
    assert!(!own.text().contains("hello-"), "{}", own.text());
    assert!(!mongod.text().contains(" memongo: "), "{}", mongod.text());
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "current_thread")]
async fn async_starts_keep_the_subscriber() {
    for (shared, thread) in [(false, "memongo-start"), (true, "memongo-shared")] {
        let (_d, bin) = fake_mongod();
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(subscriber("memongo=debug", &logs));
        let _server = if shared {
            opts(bin).start_shared_async().await.unwrap();
            None
        } else {
            Some(opts(bin).start_async().await.unwrap())
        };
        assert_startup_and_output(&logs, thread);
    }
}

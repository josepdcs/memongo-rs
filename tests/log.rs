//! Without a `tracing` subscriber, the events reach the `log` crate. It has
//! its own test binary: any subscriber in the process would turn that off.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// `(thread, target)` of every record.
static RECORDS: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());

struct Recorder;

impl log::Log for Recorder {
    fn enabled(&self, _: &log::Metadata) -> bool {
        true
    }

    fn log(&self, record: &log::Record) {
        let thread = std::thread::current().name().unwrap_or("?").to_string();
        RECORDS
            .lock()
            .unwrap()
            .push((thread, record.target().to_string()));
    }

    fn flush(&self) {}
}

#[test]
fn log_users_receive_events_from_memongo_threads() {
    log::set_logger(&Recorder).unwrap();
    log::set_max_level(log::LevelFilter::Debug);
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join("mongod");
    std::fs::write(
        &bin,
        "#!/bin/sh\n[ \"$1\" = --version ] && { echo 'db version v6.0.4'; exit 0; }\n\
         echo 'waiting for connections on port 4546'\nexec sleep 30\n",
    )
    .unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();

    let _server = memongo::Options::default().mongod_bin(bin).start().unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    for (thread, target) in [
        ("memongo-start", "memongo"),
        ("memongo-stdout", "memongo::mongod"),
    ] {
        while !RECORDS
            .lock()
            .unwrap()
            .iter()
            .any(|(th, ta)| th == thread && ta == target)
        {
            assert!(Instant::now() < deadline, "nothing from {thread}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

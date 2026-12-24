//! A scoped `NoSubscriber` silences memongo's threads too, even with a global
//! subscriber. It has its own test binary because of that global one.
#![cfg(unix)]

use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::sync::Mutex;

use tracing::subscriber::NoSubscriber;

static LOGS: Mutex<Vec<u8>> = Mutex::new(Vec::new());

struct Logs;

impl Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        LOGS.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_scoped_no_subscriber_silences_memongo_threads() {
    tracing_subscriber::fmt()
        .with_env_filter("memongo=debug")
        .with_writer(|| Logs)
        .init();
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join("mongod");
    std::fs::write(
        &bin,
        "#!/bin/sh\n[ \"$1\" = --version ] && { echo 'db version v6.0.4'; exit 0; }\n\
         echo 'waiting for connections on port 4547'\nexec sleep 30\n",
    )
    .unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();

    tracing::subscriber::with_default(NoSubscriber::default(), || {
        let server = memongo::Options::default().mongod_bin(bin).start().unwrap();
        drop(server);
    });

    let logs = String::from_utf8_lossy(&LOGS.lock().unwrap()).into_owned();
    assert!(logs.is_empty(), "{logs}");
}

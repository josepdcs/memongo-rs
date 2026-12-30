//! The cache as servers use it, downloading a fake mongod from a local server.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::time::{Duration, SystemTime};

use flate2::{Compression, write::GzEncoder};
use memongo::Options;
use memongo::mongobin::cache::{self, Keep};

/// Serves a tarball holding a fake mongod to every request, but 404s for
/// checksums. Returns the server's base URL.
fn serve_mongod() -> String {
    let script = b"#!/bin/sh\n[ \"$1\" = --version ] && { echo 'db version v6.0.4'; exit 0; }\n\
                   echo 'waiting for connections on port 4548'\nexec sleep 30\n";
    let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
    let mut header = tar::Header::new_gnu();
    header.set_size(script.len() as u64);
    header.set_cksum();
    tar.append_data(&mut header, "mongodb/bin/mongod", &script[..])
        .unwrap();
    let tarball = tar.into_inner().unwrap().finish().unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut lines = BufReader::new(stream.try_clone().unwrap()).lines();
            let request = lines.next().unwrap().unwrap();
            while lines.next().is_some_and(|l| !l.unwrap().is_empty()) {}
            let (status, body) = if request.contains(".sha256") {
                ("404 Not Found", &[][..])
            } else {
                ("200 OK", &tarball[..])
            };
            let head = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).unwrap();
            stream.write_all(body).unwrap();
        }
    });
    url
}

#[test]
fn a_running_server_keeps_its_binary() {
    if std::env::var_os("MEMONGO_MONGOD_BIN").is_some() {
        return; // nothing would be downloaded
    }
    let base = serve_mongod();
    let dir = tempfile::tempdir().unwrap();
    let start = |file: &str| {
        Options::default()
            .download_url(format!("{base}/{file}"))
            .cache_path(dir.path())
    };
    let nothing = Keep::UsedWithin(Duration::ZERO);

    let mut server = start("mongodb-linux-x86_64-6.0.4.tgz").start().unwrap();
    let entries = cache::list(dir.path()).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].version.as_deref(), Some("6.0.4"));
    assert_eq!(cache::prune(dir.path(), nothing).unwrap(), []);
    server.stop();
    assert_eq!(cache::prune(dir.path(), nothing).unwrap().len(), 1);

    // Pruned binaries are downloaded again; unused ones are pruned on start
    // when asked to.
    drop(start("mongodb-linux-x86_64-6.0.4.tgz").start().unwrap());
    let old = cache::list(dir.path()).unwrap().remove(0).path;
    std::fs::File::options()
        .append(true)
        .open(old.join(".last-used"))
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(3600))
        .unwrap();
    let _server = start("mongodb-linux-x86_64-7.0.14.tgz")
        .prune_unused_after(Duration::from_secs(60))
        .start()
        .unwrap();
    let left: Vec<_> = cache::list(dir.path())
        .unwrap()
        .into_iter()
        .map(|e| e.version.unwrap())
        .collect();
    assert_eq!(left, ["7.0.14"]);
}

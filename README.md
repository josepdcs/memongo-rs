# memongo (Rust)

[![CI](https://github.com/josepdcs/memongo-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/josepdcs/memongo-rs/actions/workflows/ci.yml)

Spin up a **real, ephemeral MongoDB server** for your tests, straight from Rust.

`memongo` downloads (and caches) the `mongod` binary for your platform, starts it on a free port with a throwaway data directory, waits until it is ready, and shuts it down and deletes its data when the handle is dropped. No Docker, no manually installed MongoDB, no shared state between test runs.

This crate is a Rust port of [tryvium-travels/memongo](https://github.com/tryvium-travels/memongo) (Go). See [Acknowledgements](#acknowledgements).

## Why use it?

- **Real MongoDB, not a mock.** Your tests exercise the actual server behaviour: queries, indexes, aggregations, transactions (with a replica set), authentication.
- **Zero setup.** The right `mongod` build for your OS/arch/distro is downloaded on first use and reused afterwards.
- **Isolated and clean.** Random free port, temporary data directory, automatic cleanup on drop — even if the test process is killed, a watcher process kills `mongod`.
- **Fast.** Uses the in-memory `ephemeralForTest` engine on MongoDB < 7.0 (and `wiredTiger` on 7.0+ or replica sets).
- **Works in CI.** Cache the download directory or point it at a pre-installed binary.

## Installation

The crate is not published to crates.io yet. Use it from Git:

```toml
[dev-dependencies]
memongo = { git = "https://github.com/josepdcs/memongo-rs" }
mongodb = { version = "3", features = ["sync"] }
```

(Once published: `memongo = "0.1"`.) The API is **synchronous**; the Rust edition is 2024, so a recent stable toolchain is required.

## Quick start

```rust
use mongodb::{bson::doc, sync::Client};

#[test]
fn inserts_and_reads_a_document() -> Result<(), Box<dyn std::error::Error>> {
    // Downloads mongod on first run, then starts it on a free port.
    let server = memongo::start("7.0.14")?;

    let client = Client::with_uri_str(server.uri())?;
    let coll = client
        .database(&memongo::random_database())
        .collection("greetings");

    coll.insert_one(doc! { "msg": "hello memongo" }).run()?;
    assert!(coll.find_one(doc! {}).run()?.is_some());

    Ok(())
    // `server` is dropped here: mongod is stopped and its data removed.
}
```

Runnable versions live in [`examples/`](examples):

```sh
cargo run --example basic     # start, insert, read back
cargo run --example options   # replica set + custom logger
```

## Usage

### Starting a server

| Function | Description |
| --- | --- |
| `memongo::start(version)` | Starts MongoDB `version` (e.g. `"8.0.4"`) with default options. |
| `memongo::start_with_options(Options)` | Starts with full control over the configuration. |

The returned `Server` exposes:

| Method | Description |
| --- | --- |
| `port()` | The port mongod listens on. |
| `uri()` | `mongodb://localhost:PORT` |
| `uri_with_random_db()` | `mongodb://localhost:PORT/<random name>` — handy to isolate each test in its own database on a shared server. |
| `stop()` | Stops mongod and removes its data now. Safe to call repeatedly; also called on drop. |

### Isolating tests

Start one server per test, or share one server and give every test its own database:

```rust
let uri = server.uri_with_random_db();
let client = mongodb::sync::Client::with_uri_str(&uri)?;
let db = client.default_database().expect("uri contains a database");
```

`memongo::random_database()` returns just a random, valid database name.

### Options

```rust
use std::time::Duration;
use memongo::{LogLevel, Options};

let server = memongo::start_with_options(Options {
    mongo_version: "8.0.4".into(),
    should_use_replica: true,               // single-node replica set (needed for transactions)
    auth: false,                            // pass --auth to mongod
    port: 0,                                // 0 = free port chosen by the OS
    cache_path: Some("/tmp/memongo-cache".into()),
    log_level: LogLevel::Warn,
    startup_timeout: Duration::from_secs(30),
    ..Default::default()
})?;
```

| Option | Meaning |
| --- | --- |
| `mongo_version` | Version to download if neither `download_url` nor `mongod_bin` is set. Also used to pick the storage engine, so set it even with `mongod_bin`/`download_url`: when empty, the removed `ephemeralForTest` engine is used and mongod 7.0+ fails to start. |
| `download_url` | Download `mongod` from this URL instead of the auto-detected one. |
| `mongod_bin` | Use this local binary; nothing is downloaded. |
| `cache_path` | Where downloaded binaries are cached. |
| `should_use_replica` | Run as a single-node replica set (`rs0`). |
| `port` | Port to listen on; `0` picks a free one. |
| `auth` | Start with `--auth` (a keyfile is generated automatically when combined with a replica set). |
| `logger` / `log_level` | Custom [`Logger`] sink and verbosity (`Debug`, `Info`, `Warn`, `Silent`). |
| `startup_timeout` | How long to wait for mongod to become ready (download time excluded). Default 10 s. |

### Custom logging

```rust
use std::sync::{Arc, Mutex};
use memongo::{LogLevel, Logger, Options};

let lines = Arc::new(Mutex::new(Vec::<String>::new()));
let sink = lines.clone();

let server = memongo::start_with_options(Options {
    mongo_version: "7.0.14".into(),
    logger: Some(Logger::with_sink(LogLevel::Debug, move |l| {
        sink.lock().unwrap().push(l.to_string())
    })),
    ..Default::default()
})?;
```

### Using a pre-installed or pre-downloaded mongod

```rust
let server = memongo::start_with_options(Options {
    mongod_bin: Some("/usr/bin/mongod".into()),
    // Version of that binary: selects a compatible storage engine (7.0+ needs wiredTiger).
    mongo_version: "7.0.14".into(),
    ..Default::default()
})?;
```

### Error handling

All fallible functions return `memongo::Result<T>` with `memongo::Error`, e.g. `MissingVersion`, `UnsupportedSystem`, `UnsupportedMongoVersion`, `Download`, `Startup`, `StartupTimeout`, `Replica` and `Io`.

## Environment variables

| Variable | Effect |
| --- | --- |
| `MEMONGO_MONGOD_BIN` | Use this `mongod` binary instead of downloading one. |
| `MEMONGO_DOWNLOAD_URL` | Download `mongod` from this URL. |
| `MEMONGO_CACHE_PATH` | Cache directory for downloaded binaries. |
| `MEMONGO_MONGOD_PORT` | Port to run on (when `Options::port` is `0`). |
| `XDG_CACHE_HOME` | Fallback cache location (`$XDG_CACHE_HOME/memongo`); otherwise `~/.cache/memongo` (`~/Library/Caches/memongo` on macOS). |

The `mongod` source is resolved in this order: (1) `Options::mongod_bin`, (2) `MEMONGO_MONGOD_BIN`, (3) `Options::download_url`, (4) `MEMONGO_DOWNLOAD_URL`, (5) a URL derived from `Options::mongo_version`. Note that `MEMONGO_MONGOD_BIN`, when set, wins over an explicit `download_url` or `mongo_version`. Likewise, `Options::port` and `Options::cache_path` take precedence over `MEMONGO_MONGOD_PORT` and `MEMONGO_CACHE_PATH`.

## Supported platforms and versions

- **MongoDB:** 3.2 and newer, including the 8.x series.
- **OS:** Linux (Ubuntu incl. 24.04, Debian, RHEL/CentOS/Rocky/AlmaLinux incl. 9, Amazon Linux incl. 2023, SUSE) and macOS (Intel and Apple Silicon from 6.0).
- **Architectures:** x86_64 and aarch64/arm64 (where MongoDB ships builds).
- The right download is chosen automatically from `/etc/os-release`; for unsupported distros pass `download_url` or `mongod_bin`.
- Unix only (the cleanup watcher relies on Unix process semantics).

## Using it in CI

Downloads are cached in `MEMONGO_CACHE_PATH`; persist that directory between runs to avoid re-downloading. This repository's own [workflow](.github/workflows/ci.yml) runs unit tests, integration tests and then the examples against a real downloaded `mongod`.

## Development

```sh
cargo test --lib              # unit tests
cargo test --test public_api  # integration tests (fake mongod, no network)
cargo run --example basic     # real mongod download
```

## Acknowledgements

Huge thanks to the authors and contributors of the original [memongo](https://github.com/tryvium-travels/memongo) by Tryvium Travels, which is itself built on ideas from [benweissmann/memongo](https://github.com/benweissmann/memongo). This crate is a port of that project's design and behaviour to Rust, and would not exist without their work.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

This project is a port of MIT-licensed work by Tryvium Travels LTD and Ben Weissmann; their copyright notice and license text are kept in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

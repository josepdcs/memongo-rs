# memongo (Rust)

[![CI](https://github.com/josepdcs/memongo-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/josepdcs/memongo-rs/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/memongo.svg)](https://crates.io/crates/memongo)
[![docs.rs](https://docs.rs/memongo/badge.svg)](https://docs.rs/memongo)
[![MSRV](https://img.shields.io/badge/MSRV-1.94.1-blue.svg)](Cargo.toml)

Spin up a **real, ephemeral MongoDB server** for your tests, straight from Rust.

`memongo` downloads (and caches) the `mongod` binary for your platform, starts it on a free port with a throwaway data directory, waits until it is ready, and shuts it down and deletes its data when the handle is dropped. No Docker, no manually installed MongoDB, no shared state between test runs.

This crate is a Rust port of [tryvium-travels/memongo](https://github.com/tryvium-travels/memongo) (Go). See [Acknowledgements](#acknowledgements).

## Why use it?

- **Real MongoDB, not a mock.** Your tests exercise the actual server behaviour: queries, indexes, aggregations, transactions (with a replica set), authentication.
- **Zero setup.** The right `mongod` build for your OS/arch/distro is downloaded on first use, verified against MongoDB's SHA-256 checksum and reused afterwards. Parallel tests share a single download.
- **Isolated and clean.** Random free port, temporary data directory, automatic cleanup on drop — even if the test process is killed, a watcher process kills `mongod`.
- **Fast.** Uses the in-memory `ephemeralForTest` engine on MongoDB < 7.0 (and `wiredTiger` on 7.0+ or replica sets).
- **Works in CI.** Cache the download directory or point it at a pre-installed binary.

## Installation

```toml
[dev-dependencies]
memongo = "0.2"
mongodb = { version = "3", features = ["sync"] }
```

The API is **synchronous**, but it can be called from async tests too (e.g. `#[tokio::test]`): the blocking work runs on a dedicated thread. The minimum supported Rust version is **1.94.1** (required by the `mongodb` driver).

## Quick start

```rust
use mongodb::{bson::doc, sync::Client};

#[test]
fn inserts_and_reads_a_document() -> Result<(), Box<dyn std::error::Error>> {
    // Downloads mongod on first run, then starts it on a free port.
    let server = memongo::start("8.0.4")?;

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
| `Options::new(version)…start()` | Starts with full control over the configuration (builder). |
| `memongo::start_with_options(Options)` | Same as `Options::start`. |

The returned `Server` exposes:

| Method | Description |
| --- | --- |
| `port()` | The port mongod listens on. |
| `uri()` | `mongodb://localhost:PORT` |
| `uri_with_random_db()` | `mongodb://localhost:PORT/<random name>` — handy to isolate each test in its own database on a shared server. |
| `replica_set()` | `Some("rs0")` when started with `Options::replica_set(true)`. |
| `pid()` | Process id of `mongod` (`None` once stopped). |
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

`Options` is configured with a builder: start from `Options::new(version)` (or `Options::default()`), chain the setters you need and call `.start()`.

```rust
use std::time::Duration;
use memongo::{LogLevel, Options};

let server = Options::new("8.0.4")
    .replica_set(true)                      // single-node replica set (needed for transactions)
    .auth(false)                            // pass --auth to mongod
    .port(0)                                // 0 = free port chosen by the OS
    .cache_path("/tmp/memongo-cache")
    .log_level(LogLevel::Warn)
    .startup_timeout(Duration::from_secs(30))
    .download_timeout(Duration::from_secs(300))
    .start()?;
```

`Options` is `#[non_exhaustive]`, so new options can be added in minor releases without breaking your code. Its fields stay public, so you can still read them or assign them (`opts.port = 27017`), but you cannot build it with a struct literal.

| Builder method | Meaning |
| --- | --- |
| `new(version)` / `mongo_version(version)` | Version to download if neither `download_url` nor `mongod_bin` is set. Also used to pick the storage engine; when empty it is detected by running `mongod --version`. |
| `download_url(url)` | Download `mongod` from this URL instead of the auto-detected one. |
| `mongod_bin(path)` | Use this local binary; nothing is downloaded. |
| `cache_path(path)` | Where downloaded binaries are cached. |
| `replica_set(bool)` | Run as a single-node replica set (`rs0`); startup waits until it is a writable primary. Needed for transactions and change streams. |
| `port(u16)` | Port to listen on; `0` picks a free one (retried if another process grabs it first). |
| `auth(bool)` | Start with `--auth` (a keyfile is generated automatically when combined with a replica set). |
| `logger(Logger)` / `log_level(LogLevel)` | Custom [`Logger`] sink and verbosity (`Debug`, `Info`, `Warn`, `Silent`). |
| `startup_timeout(Duration)` | How long to wait for mongod to become ready: version detection, startup and replica set initiation (download time excluded). Default 10 s. |
| `download_timeout(Duration)` | Maximum time to download the mongod tarball; it also fails after 60 s without receiving data. Default 10 min. |

### Custom logging

```rust
use std::sync::{Arc, Mutex};
use memongo::{LogLevel, Logger, Options};

let lines = Arc::new(Mutex::new(Vec::<String>::new()));
let sink = lines.clone();

let server = Options::new("7.0.14")
    .logger(Logger::with_sink(LogLevel::Debug, move |l| {
        sink.lock().unwrap().push(l.to_string())
    }))
    .start()?;
```

### Async tests

```rust
#[tokio::test]
async fn works_in_async_tests() -> Result<(), Box<dyn std::error::Error>> {
    let server = memongo::start("8.0.4")?;
    let client = mongodb::Client::with_uri_str(server.uri()).await?;
    // ...
    Ok(())
}
```

### Using a pre-installed or pre-downloaded mongod

```rust
// The version is detected with `mongod --version`; `Options::new("7.0.14")`
// would skip the detection.
let server = Options::default()
    .mongod_bin("/usr/bin/mongod")
    .start()?;
```

### Error handling

All fallible functions return `memongo::Result<T>` with `memongo::Error`, e.g. `MissingVersion`, `UnsupportedSystem`, `UnsupportedMongoVersion`, `Download`, `Startup`, `StartupTimeout`, `Replica` and `Io`. `Startup` errors include mongod's last output lines. The enum is `#[non_exhaustive]`.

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

- **MongoDB:** 3.2 and newer, including 8.0, 8.2, 8.3 and 9.0.
- **OS:** Linux (Ubuntu up to 26.04, Debian up to 13, RHEL/CentOS/Rocky/AlmaLinux/Oracle Linux up to 10, Amazon Linux up to 2023, SLES/openSUSE Leap up to 16) and macOS (Intel and Apple Silicon from 6.0).
- For each distro release the newest compatible MongoDB build is chosen (e.g. MongoDB 7.0 on Ubuntu 24.04 uses the 22.04 build). Combinations MongoDB no longer ships (e.g. 9.0 on Ubuntu 20.04) fail with `UnsupportedSystem`. Derivatives such as Linux Mint, Pop!_OS, KDE neon or LMDE are mapped to their upstream release through `ID_LIKE`/`UBUNTU_CODENAME`/`DEBIAN_CODENAME`.
- **Architectures:** x86_64 and aarch64/arm64 (where MongoDB ships builds).
- The right download is chosen automatically from `/etc/os-release`; for unsupported distros pass `download_url` or `mongod_bin`.
- Unix only (the cleanup watcher relies on Unix process semantics).

### Version matrix

MongoDB versions that can be downloaded automatically on each system. On a
given release, the newest compatible build is used, falling back to older
builds of the same distro for older MongoDB versions.

| System | MongoDB (x86_64) | MongoDB (aarch64) |
| --- | --- | --- |
| Ubuntu 26.04 | 9.0.4+ (older: 24.04 build) | 9.0.4+ (older: 24.04 build) |
| Ubuntu 24.04 | 8.0+ (older: 22.04 build) | 8.0+ (older: 22.04 build) |
| Ubuntu 22.04 | 6.0.4+ | 6.0.4+ |
| Ubuntu 20.04 | 4.4 – 8.3 | 4.4 – 8.3 |
| Ubuntu 18.04 | 4.0.1 – 6.x | 4.2 – 6.x |
| Ubuntu 16.04 | 3.2.7 – 4.4 | 3.4 – 4.0.26 |
| Debian 13 | 9.0.2+ (older: Debian 12 build) | — |
| Debian 12 | 7.0.3+ | — |
| Debian 11 | 5.0.8 – 7.x | — |
| Debian 10 | 4.2.1 – 6.x | — |
| Debian 9 | 3.6.5 – 5.x | — |
| RHEL 10 and clones | 9.0+, 8.3.7+, 8.0.28+, 7.0.41+ (others: RHEL 9 builds) | same as x86_64 |
| RHEL 9.3+ and clones | 8.0+ | 8.0+ |
| RHEL 9.0 – 9.2 and clones | 6.0.3 – 7.x, 8.0+ (RHEL 8 build) | 6.0.7 – 7.x, 8.0+ |
| RHEL 8 and clones | 4.0.14+ | 4.4.4+ |
| RHEL 7 and clones | 3.2 – 7.x | — |
| Amazon Linux 2023 | 7.0+ | 7.0+ |
| Amazon Linux 2 | 4.0 – 8.x | 4.2.13 – 8.x |
| SLES / openSUSE Leap 16 | 9.0.2+ (older: SUSE 15 build) | — |
| SLES / openSUSE Leap 15 | 4.2.1+ | — |
| SLES 12 | 3.2 – 7.x | — |
| macOS | 3.2+ | 6.0+ (Apple Silicon) |
| Other Linux distros | 3.2 – 4.1 (generic tarball) | — |

"RHEL clones" are CentOS, Rocky Linux, AlmaLinux and Oracle Linux, or any
distro whose `ID_LIKE` contains `rhel`/`centos`. For anything not listed, use
`download_url` or `mongod_bin`.

## Using it in CI

Downloads are cached in `MEMONGO_CACHE_PATH`; persist that directory between runs (e.g. with `actions/cache`) to avoid re-downloading. This repository's own [workflow](.github/workflows/ci.yml) runs unit tests, integration tests and then the examples against a real downloaded `mongod`.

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

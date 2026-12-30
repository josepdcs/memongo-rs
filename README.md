# memongo (Rust)

[![CI](https://github.com/josepdcs/memongo-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/josepdcs/memongo-rs/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/memongo.svg)](https://crates.io/crates/memongo)
[![docs.rs](https://docs.rs/memongo/badge.svg)](https://docs.rs/memongo)
[![MSRV](https://img.shields.io/badge/MSRV-1.94.1-blue.svg)](Cargo.toml)

Spin up a **real, ephemeral MongoDB server** for your tests, straight from Rust.

`memongo` downloads (and caches) the `mongod` binary for your platform, starts it on a free port with a throwaway data directory, waits until it is ready, and shuts it down and deletes its data when the handle is dropped. No Docker, no manually installed MongoDB, no shared state between test runs.

This crate is a Rust port of [tryvium-travels/memongo](https://github.com/tryvium-travels/memongo) (Go). See [Acknowledgements](#acknowledgements).

## Why use it?

- **Real MongoDB, not a mock.** Your tests exercise the actual server behaviour: queries, indexes, aggregations, transactions, authentication, and even failover and sharding.
- **Zero setup.** The right `mongod` build for your OS/arch/distro is downloaded on first use, verified against MongoDB's SHA-256 checksum and reused afterwards. Parallel tests share a single download. Ask for an exact version (`"8.0.4"`) or just a series (`"8.0"`, `"latest"`).
- **Isolated and clean.** Random free port, temporary data directory, automatic cleanup on drop — even if the test process is killed, a watcher process kills `mongod` and removes its data.
- **Fast suites.** Share one server per test process with `memongo::shared` and give each test its own database.
- **Fast.** Uses the in-memory `ephemeralForTest` engine on MongoDB < 7.0 (and `wiredTiger` on 7.0+ or replica sets).
- **Works in CI.** Cache the download directory or point it at a pre-installed binary.

## Installation

```toml
[dev-dependencies]
memongo = "0.6"
mongodb = { version = "3", features = ["sync"] }
```

The API is **synchronous**, but it can be called from async tests too (e.g. `#[tokio::test]`): the blocking work runs on a dedicated thread. Enable the `tokio` feature for an `.await`-able API that does not block the runtime (see [Async tests](#async-tests)). The minimum supported Rust version is **1.94.1**. memongo does not depend on the `mongodb` driver: add it, as above, to talk to the server from your tests.

| Feature | Default | Adds |
| --- | --- | --- |
| `tokio` | no | `start_async`, `start_with_options_async`, `shared_async`, `shared_with_options_async`, `Options::start_async` and `Options::start_shared_async`. |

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
cargo run --example basic                    # start, insert, read back
cargo run --example options                  # replica set + tracing logs
cargo run --example shared                   # one server shared by several tests
cargo run --example async --features tokio   # async API + async driver
cargo run --example fixtures                 # load test data from JSON files
cargo run --example auth                     # root user + extra mongod arguments
cargo run --example mirror                   # download through a mirror
cargo run --example shutdown                 # explicit graceful stop
cargo run --example cluster                  # 3-member replica set + sharded cluster
cargo run --example cache                    # list and prune cached binaries
```

## Usage

### Starting a server

| Function | Description |
| --- | --- |
| `memongo::start(version)` | Starts MongoDB `version` (e.g. `"8.0.4"`, `"8.0"` or `"latest"`, see [Versions](#versions)) with default options. |
| `Options::new(version)…start()` | Starts with full control over the configuration (builder). |
| `memongo::start_with_options(Options)` | Same as `Options::start`. |
| `memongo::shared(version)` / `Options::start_shared()` | Returns a `&'static Server` shared by every test in the process, started on first use (see [Sharing a server](#sharing-a-server-between-tests)). |

With the `tokio` feature, each of them has an `_async` variant.

The returned `Server` exposes:

| Method | Description |
| --- | --- |
| `port()` | The port clients connect to: mongod's, the first replica set member's or `mongos`'. |
| `uri()` | `mongodb://localhost:PORT`; with several replica set members, all of them and `?replicaSet=rs0`. |
| `uri_with_random_db()` | `mongodb://localhost:PORT/<random name>` — handy to isolate each test in its own database on a shared server. |
| `credentials()` | `(username, password)` of the root user created with `Options::root_user`, if any. |
| `uri_with_credentials()` | `uri()` with the root user's credentials and `authSource=admin` (same as `uri()` without one). |
| `version()` | The exact MongoDB version running (e.g. `Some("8.0.40")` when `"8.0"` was requested). |
| `load_fixtures(database, dir)` | Inserts the test data of a directory into `database` (see [Fixtures](#fixtures)). |
| `replica_set()` | `Some("rs0")` when started with `Options::replica_set(true)` (`None` if sharded). |
| `is_running()` | Whether the server is still running: `false` after `stop()`, or if mongod or `mongos` exited or a replica set lost its majority. |
| `pid()` | Process id of `mongod` (the first member's, or `mongos`'; `None` once stopped). |
| `pids()` | Process ids of every process of the server. |
| `stop()` | Stops the server and removes its data now: `SIGTERM`, then `SIGKILL` after `shutdown_timeout`. Safe to call repeatedly; also done on drop, waiting 500 ms at most. |

### Versions

| Version | Meaning |
| --- | --- |
| `"8.0.4"` | Exactly that release. No network access other than the download. |
| `"8.0"` | The newest 8.0.x release with a build for your OS, distro and architecture. |
| `"8"` | The newest 8.x.y release with a build for your system. |
| `"latest"` | The newest release with a build for your system. |

Partial versions are resolved with [MongoDB's download catalog](https://downloads.mongodb.org/current.json). The small `current.json` (latest patch of every maintained series) is tried first, then `full.json` (every release) for older series. Catalogs are cached in the cache directory as compact indexes and revalidated once a day. When offline, the last cached catalog is used, or else the newest matching binary already in the cache. A resolution is done once per process, so every test sees the same version; `Server::version()` tells which one it is.

Pin an exact version for fully reproducible test runs, and use a series to stay on the latest patch releases.

### Isolating tests

Start one server per test, or share one server and give every test its own database:

```rust
let uri = server.uri_with_random_db();
let client = mongodb::sync::Client::with_uri_str(&uri)?;
let db = client.default_database().expect("uri contains a database");
```

`memongo::random_database()` returns just a random, valid database name.

### Sharing a server between tests

Starting mongod once per test is the safest option but slow for large suites. `memongo::shared` starts **one server per test process** on first use and returns it to every caller:

```rust
#[test]
fn a_test() -> Result<(), Box<dyn std::error::Error>> {
    let server = memongo::shared("8.0")?; // same server for every test
    let client = mongodb::sync::Client::with_uri_str(server.uri_with_random_db())?;
    let db = client.default_database().expect("uri contains a database");
    // ...
    Ok(())
}
```

- Callers with the same configuration (version, topology, auth, root user, extra arguments, storage engine, port, binary source, cache and fixtures, including the environment variables they default to) share a server; a different configuration gets its own. Timeouts are not part of it, except `election_timeout` with several members.
- Concurrent callers wait for the first start and all get its result, error included; a later call retries. If mongod crashes, the next call starts a new one.
- The server is never dropped: when the test process exits, a watcher process stops mongod (`SIGTERM`, then `SIGKILL` after the `shutdown_timeout` of the caller that started it) and removes its data.
- With `cargo test`, the tests of each test binary share a server; with `cargo nextest`, every test runs in its own process and gets its own.

### Replica sets and sharded clusters

```rust
use memongo::Options;

// A single-node replica set, enough for transactions and change streams.
let server = Options::new("8.0").replica_set(true).start()?;

// Three members, for failover, read preferences and `w: 2` or more.
let server = Options::new("8.0").replica_set_members(3).start()?;

// A config server, two shards and a `mongos`, which `uri()` points at.
let server = Options::new("8.0").sharded(2).start()?;
```

- Startup returns once there is a primary and every other member is a secondary. Up to 7 members.
- Stepping down the primary (`replSetStepDown`) fails over to another member. `election_timeout` (default 2 s) sets how long members wait for a lost primary.
- The server keeps running while every replica set has a majority of its members.
- With `sharded`, each shard is a replica set of `replica_set_members` (one by default). `auth` needs `root_user`, and `extra_args` and `storage_engine` apply to the shards only.
- `mongos` comes in the same tarball as `mongod`. With `mongod_bin`, it must be next to it.
- Every process takes memory and startup time: the default `startup_timeout` is 60 s here.

### Fixtures

Load test data from files instead of inserting it by hand: one file per collection, named after it.

```text
tests/fixtures/
└── shop/                 # database
    ├── items.json        # collection
    └── customers.bson
```

```rust
// Every database directory, as part of startup:
let server = memongo::Options::new("8.0")
    .fixtures("tests/fixtures")
    .start()?;

// Or one directory into any database, e.g. per test on a shared server:
let server = memongo::shared("8.0")?;
let database = memongo::random_database();
server.load_fixtures(&database, "tests/fixtures/shop")?;
```

- `.json` files hold [Extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/) (`{"$oid": "..."}`, `{"$date": "..."}`, ...): an array of documents, or one document after another, as `mongoexport` writes them.
- `.bson` files are those of a `mongodump` directory, loaded into the collection their metadata file names. Indexes are not restored and `--oplog` is not replayed; archives (`--archive`) and gzip are not supported.
- Other files and `system.*` collections are ignored.
- Errors (`Error::Fixture`) name the file and the line or document.
- With authentication, fixtures need `root_user`.
- Relative paths are resolved against the current directory, the package root under `cargo test`.

### Options

`Options` is configured with a builder: start from `Options::new(version)` (or `Options::default()`), chain the setters you need and call `.start()`.

```rust
use std::time::Duration;
use memongo::Options;

let server = Options::new("8.0.4")
    .replica_set(true)                      // single-node replica set (needed for transactions)
    .auth(false)                            // pass --auth to mongod
    .port(0)                                // 0 = free port chosen by the OS
    .cache_path("/tmp/memongo-cache")
    .extra_args(["--notablescan"])          // appended to mongod's arguments
    .startup_timeout(Duration::from_secs(30))
    .download_timeout(Duration::from_secs(300))
    .shutdown_timeout(Duration::from_secs(5))
    .start()?;
```

`Options` is `#[non_exhaustive]`, so new options can be added in minor releases without breaking your code. Its fields stay public, so you can still read them or assign them (`opts.port = 27017`), but you cannot build it with a struct literal.

| Builder method | Meaning |
| --- | --- |
| `new(version)` / `mongo_version(version)` | Version to download if neither `download_url` nor `mongod_bin` is set: exact (`"8.0.4"`), a series (`"8.0"`, `"8"`) or `"latest"` (see [Versions](#versions)). Also used to pick the storage engine; when empty or partial with a local binary, it is detected by running `mongod --version`. |
| `download_url(url)` | Download `mongod` from this URL instead of the auto-detected one. |
| `download_mirror(base_url)` | Replace `https://fastdl.mongodb.org` in the auto-detected URL (see [Download mirrors and proxies](#download-mirrors-and-proxies)). |
| `fixtures(dir)` | Load `<database>/<collection>.json` or `.bson` files on startup (see [Fixtures](#fixtures)). |
| `mongod_bin(path)` | Use this local binary; nothing is downloaded. |
| `cache_path(path)` | Where downloaded binaries are cached. |
| `replica_set(bool)` | Run as a replica set (`rs0`); startup waits until it has a primary. Needed for transactions and change streams. |
| `replica_set_members(n)` | A replica set of `n` members, up to 7 (see [Replica sets and sharded clusters](#replica-sets-and-sharded-clusters)). |
| `sharded(shards)` | A sharded cluster: config server, shards and `mongos`. |
| `election_timeout(Duration)` | How long members wait for a lost primary before electing another. Default 2 s. |
| `prune_unused_after(Duration)` | On startup, remove cached binaries unused for this long (see [Cache](#cache)). Off by default. |
| `port(u16)` | Port to listen on; `0` picks a free one (retried if another process grabs it first). |
| `auth(bool)` | Start with `--auth` (a keyfile is generated automatically when combined with a replica set). |
| `root_user(username, password)` | Create a root user right after startup; implies `auth(true)`. |
| `extra_args(args)` | Extra command-line arguments for mongod. Don't repeat the ones memongo manages (`--dbpath`, `--port`, `--storageEngine`, `--bind_ip`, `--replSet`, `--auth`, `--keyFile`). |
| `storage_engine(name)` | Force a storage engine instead of choosing it from the version and `replica_set`. |
| `startup_timeout(Duration)` | How long to wait for mongod to become ready: version detection, startup and replica set initiation (download time excluded). Default 10 s, or 60 s with several members or shards. |
| `download_timeout(Duration)` | Maximum time to download the mongod tarball; it also fails after 60 s without receiving data. Default 10 min. |
| `shutdown_timeout(Duration)` | How long `stop()` waits after `SIGTERM` before `SIGKILL`; drop waits 500 ms at most. Default 5 s. |

### Authentication

```rust
let server = memongo::Options::new("8.0.4")
    .root_user("root", "secret")
    .start()?;
let client = mongodb::sync::Client::with_uri_str(server.uri_with_credentials())?;
```

## Logging

memongo emits [`tracing`](https://docs.rs/tracing) events and prints **nothing** unless you install a subscriber.

| Target | Events |
| --- | --- |
| `memongo` | memongo's own messages: download, startup, shutdown and warnings. |
| `memongo::mongod` | Every line mongod writes to stdout and stderr, at `debug` level. |

Startup events are inside a `memongo_start` span (`port`, `version`, `replica_set`), and mongod's lines inside a `mongod` span (`port`).

With [`tracing-subscriber`](https://docs.rs/tracing-subscriber) (feature `env-filter`):

```rust
tracing_subscriber::fmt()
    .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
    .init();
```

```sh
RUST_LOG=memongo=info cargo run                          # memongo and, at this level, no mongod output
RUST_LOG=memongo=debug,memongo::mongod=off cargo run     # memongo's details only
RUST_LOG=memongo::mongod=debug cargo run                 # mongod's output only
```

In tests, [`test-log`](https://docs.rs/test-log) installs the subscriber for you:

```toml
[dev-dependencies]
test-log = { version = "0.2", default-features = false, features = ["trace"] }
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
```

```rust
#[test_log::test]
fn a_test() {
    let server = memongo::start("8.0.4").unwrap();
}
```

```sh
RUST_LOG=memongo=info cargo test -- --nocapture
```

- A server's events, including those of memongo's internal threads, go to the subscriber of the thread that starts it, so scoped subscribers (`tracing::subscriber::with_default`) work too. A shared server's mongod output goes to the subscriber of the caller that started it.
- Without any `tracing` subscriber, the events are forwarded to the [`log`](https://docs.rs/log) crate, so `env_logger` and friends work as well.

### Async tests

The synchronous API works in async tests, but blocks the calling thread while mongod is downloaded and started. With the `tokio` feature, use the `_async` variants instead:

```toml
[dev-dependencies]
memongo = { version = "0.6", features = ["tokio"] }
```

```rust
#[tokio::test]
async fn works_in_async_tests() -> Result<(), Box<dyn std::error::Error>> {
    let server = memongo::start_async("8.0").await?;
    // or: memongo::Options::new("8.0").replica_set(true).start_async().await?
    // or: memongo::shared_async("8.0").await?
    let client = mongodb::Client::with_uri_str(server.uri()).await?;
    // ...
    Ok(())
}
```

The blocking work runs on a dedicated thread, so it works on `current_thread` and multi-threaded runtimes alike. If the future is dropped before it completes, startup finishes in the background and the server is then stopped and cleaned up.

### Using a pre-installed or pre-downloaded mongod

```rust
// The version is detected with `mongod --version`; `Options::new("7.0.14")`
// would skip the detection.
let server = Options::default()
    .mongod_bin("/usr/bin/mongod")
    .start()?;
```

### Cache

Downloaded binaries take 100–200 MB per version. `memongo::mongobin::cache` lists and prunes them:

```rust
use std::time::Duration;
use memongo::mongobin::cache::{self, Keep};

let dir = cache::default_path();
for entry in cache::list(&dir)? {
    println!("{:?}: {} bytes, last used {:?}", entry.version, entry.size, entry.last_used);
}
// Remove what has not been used in 30 days...
cache::prune(&dir, Keep::UsedWithin(Duration::from_secs(30 * 24 * 60 * 60)))?;
// ...or keep only the two newest versions.
cache::prune(&dir, Keep::NewestVersions(2))?;
```

- Binaries being downloaded, or used by a running server of any process, are never removed. A binary run through `mongod_bin`, or obtained with `get_or_download_mongod`, is not protected.
- To prune automatically when a server starts, set `Options::prune_unused_after` or `MEMONGO_CACHE_MAX_AGE_DAYS`.
- Binaries cached by earlier memongo versions count as last used when downloaded.

### Download mirrors and proxies

Where `fastdl.mongodb.org` is blocked, point memongo at a mirror (Artifactory, Nexus, ...). The platform is still auto-detected: its path (`/linux/mongodb-linux-...tgz`) is appended to the mirror's URL, and the `.sha256` checksum is looked up there too.

```sh
export MEMONGO_DOWNLOAD_MIRROR=https://repo.example.com/mongodb
```

- `download_url` and `MEMONGO_DOWNLOAD_URL` are used as they are.
- Partial versions pick the newest release that is cached or that the mirror serves, but still need the catalog at `downloads.mongodb.org`; use an exact version where that is blocked.
- A missing checksum is reported with a warning. Credentials written in the URL show up in logs.
- `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` are honoured.

### Error handling

All fallible functions return `memongo::Result<T>` with `memongo::Error`, e.g. `MissingVersion`, `UnsupportedSystem`, `UnsupportedMongoVersion`, `Download`, `Cache`, `Startup`, `StartupTimeout`, `Replica`, `Sharding`, `CreateUser`, `Fixture` and `Io`. `Startup` errors include mongod's last output lines. The enum is `#[non_exhaustive]`.

## Environment variables

| Variable | Effect |
| --- | --- |
| `MEMONGO_MONGOD_BIN` | Use this `mongod` binary instead of downloading one. |
| `MEMONGO_DOWNLOAD_URL` | Download `mongod` from this URL. |
| `MEMONGO_DOWNLOAD_MIRROR` | Base URL replacing `https://fastdl.mongodb.org` (when `Options::download_mirror` is not set). |
| `HTTPS_PROXY`, `HTTP_PROXY`, `NO_PROXY` | Standard proxy settings, honoured by downloads. |
| `MEMONGO_CACHE_PATH` | Cache directory for downloaded binaries. |
| `MEMONGO_CACHE_MAX_AGE_DAYS` | Remove cached binaries unused for this many days when a server starts (when `Options::prune_unused_after` is not set). |
| `MEMONGO_MONGOD_PORT` | Port to run on (when `Options::port` is `0`). |
| `XDG_CACHE_HOME` | Fallback cache location (`$XDG_CACHE_HOME/memongo`); otherwise `~/.cache/memongo` (`~/Library/Caches/memongo` on macOS). The cache also holds the catalog indexes used to resolve partial versions. |

The `mongod` source is resolved in this order: (1) `Options::mongod_bin`, (2) `MEMONGO_MONGOD_BIN`, (3) `Options::download_url`, (4) `MEMONGO_DOWNLOAD_URL`, (5) a URL derived from `Options::mongo_version`. Note that `MEMONGO_MONGOD_BIN`, when set, wins over an explicit `download_url` or `mongo_version`. Likewise, `Options::port` and `Options::cache_path` take precedence over `MEMONGO_MONGOD_PORT` and `MEMONGO_CACHE_PATH`.

## Supported platforms and versions

- **MongoDB:** 3.2 and newer, including 8.0, 8.2, 8.3 and 9.0. Exact versions, series (`"8.0"`, `"9"`) and `"latest"` (see [Versions](#versions)).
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
cargo test                    # unit and integration tests (fake mongod, no network)
cargo test --all-features     # same, including the async API (`tokio` feature)
cargo run --example basic     # real mongod download
```

## Acknowledgements

Huge thanks to the authors and contributors of the original [memongo](https://github.com/tryvium-travels/memongo) by Tryvium Travels, which is itself built on ideas from [benweissmann/memongo](https://github.com/benweissmann/memongo). This crate is a port of that project's design and behaviour to Rust, and would not exist without their work.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

This project is a port of MIT-licensed work by Tryvium Travels LTD and Ben Weissmann; their copyright notice and license text are kept in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

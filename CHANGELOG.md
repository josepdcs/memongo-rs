# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project
adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.6.0] - 2026-12-30

### Added

- **Replica sets of several members**: `Options::replica_set_members` (up to
  7) and `Options::election_timeout`
  ([#13](https://github.com/josepdcs/memongo-rs/issues/13)).
- **Sharded clusters**: `Options::sharded` starts a config server, shards and
  `mongos`, and `Error::Sharding`
  ([#13](https://github.com/josepdcs/memongo-rs/issues/13)).
- `Server::pids`: the process ids of every process of a server.
- **Cache management**: `mongobin::cache::list` and `prune`, automatic
  pruning with `Options::prune_unused_after` or
  `MEMONGO_CACHE_MAX_AGE_DAYS`, and `Error::Cache`. Binaries used by a running
  server are never removed
  ([#10](https://github.com/josepdcs/memongo-rs/issues/10)).
- New examples: `cluster` and `cache`.

### Changed

- With several replica set members, `Server::uri` and the other URIs list all
  of them, and `is_running` stays `true` while each replica set keeps a
  majority. The default `startup_timeout` is 60 s with several processes.

## [0.5.0] - 2026-12-28

### Added

- **Fixtures**: `Options::fixtures` loads `<database>/<collection>.json`
  (Extended JSON) or `.bson` (`mongodump`) files on startup, and
  `Server::load_fixtures` loads one directory into any database. Errors are
  reported as `Error::Fixture`, with the file and line or document
  ([#15](https://github.com/josepdcs/memongo-rs/issues/15)).
- **Download mirrors**: `Options::download_mirror` and
  `MEMONGO_DOWNLOAD_MIRROR` replace `https://fastdl.mongodb.org`, keeping the
  auto-detected path. With partial versions, the newest release that is
  cached or served by the mirror is picked
  ([#8](https://github.com/josepdcs/memongo-rs/issues/8)).
- New examples: `fixtures`, `auth`, `mirror` and `shutdown`.

### Changed

- **memongo no longer depends on the `mongodb` driver** (nor enables its
  `sync` feature): replica sets and the root user are set up with a minimal
  wire protocol client, so clean builds take about half as long. If your tests
  use the driver, depend on it directly
  ([#12](https://github.com/josepdcs/memongo-rs/issues/12)).
- A missing SHA-256 checksum is now logged as a warning, not at `debug`.

## [0.4.0] - 2026-12-23

### Added

- **Extra mongod arguments**: `Options::extra_args` and
  `Options::storage_engine`
  ([#7](https://github.com/josepdcs/memongo-rs/issues/7)).
- **Root user**: `Options::root_user` creates a root user after startup;
  `Server::credentials`, `Server::uri_with_credentials` and
  `Error::CreateUser`
  ([#7](https://github.com/josepdcs/memongo-rs/issues/7)).
- `Options::shutdown_timeout`
  ([#9](https://github.com/josepdcs/memongo-rs/issues/9)).

### Changed

- **Graceful shutdown**: `Server::stop`, drop and the watcher process send
  `SIGTERM` and only use `SIGKILL` if mongod is still running after
  `shutdown_timeout` (default 5 s), capped at 500 ms on drop
  ([#9](https://github.com/josepdcs/memongo-rs/issues/9)).

### Changed (breaking)

- **Logging uses [`tracing`](https://docs.rs/tracing)**, with targets
  `memongo` and `memongo::mongod`. Without a subscriber (or a `log` logger)
  memongo now prints nothing, not even the download messages
  ([#11](https://github.com/josepdcs/memongo-rs/issues/11)).
- Removed `Logger`, `LogLevel`, `Options::logger` and `Options::log_level`.
- `mongobin::get_or_download_mongod` no longer takes a logger.

### Migrating from 0.3

Remove `.logger(...)` and `.log_level(...)`, and install a `tracing`
subscriber:

```rust
// 0.3
let server = Options::new("8.0.4").log_level(LogLevel::Debug).start()?;

// 0.4, with tracing-subscriber's `env-filter` feature
tracing_subscriber::fmt()
    .with_env_filter("memongo=debug")
    .init();
let server = Options::new("8.0.4").start()?;
```

- `LogLevel::Debug`, `Info` and `Warn` become the filters `memongo=debug`,
  `memongo=info` and `memongo=warn`; `Silent` is the default (no subscriber)
  or `memongo=off`.
- Instead of `Logger::with_sink`, use your subscriber's writer or layers.

## [0.3.0] - 2026-12-22

### Added

- **Partial versions**: `"8.0"`, `"8"` and `"latest"` resolve to the newest
  release with a build for the current OS, distro and architecture, using
  MongoDB's download catalog. `current.json` is tried first, then `full.json`.
  Catalogs are cached as compact indexes in the cache directory and revalidated
  daily with their ETag. When offline, the last cached catalog or the newest
  matching cached binary is used. Exact versions need no catalog
  ([#6](https://github.com/josepdcs/memongo-rs/issues/6)).
- **Shared servers**: `memongo::shared`, `shared_with_options` and
  `Options::start_shared` return a `&'static Server` started once per test
  process. There is one shared server per configuration. Concurrent callers
  share the in-flight start, including its error, and a crashed server is
  replaced on the next call
  ([#5](https://github.com/josepdcs/memongo-rs/issues/5)).
- **Async API** behind the optional `tokio` feature: `start_async`,
  `start_with_options_async`, `shared_async`, `shared_with_options_async`,
  `Options::start_async` and `Options::start_shared_async`. They do not block
  the runtime, work on any runtime flavor and clean up if the future is
  dropped ([#4](https://github.com/josepdcs/memongo-rs/issues/4)).
- `Server::version()`: the exact MongoDB version running.
- `Server::is_running()`: whether mongod is still running; it detects crashes.
- New examples: `shared` and `async`.

### Changed

- The watcher process now also removes the data directory and keyfile when
  the test process exits, even if it is killed. It waits for EOF on a pipe
  instead of polling the parent PID, and runs in its own process group, so
  Ctrl-C or a test runner timeout cannot stop it before cleanup.
- A partial version used with `mongod_bin` or `download_url` is replaced by
  the version detected with `mongod --version`.
- All internal threads are named (`memongo-start`, `memongo-stdout`, ...).
- mongod output with invalid UTF-8 is still relayed to the logger.

## [0.2.0] - 2026-12-21

### Added

- `Options` builder: `Options::new(version)`, one chainable setter per option
  and `Options::start()`
  ([#3](https://github.com/josepdcs/memongo-rs/issues/3)).
- `#[must_use]` on `Options` and `Server`, so a server that is dropped right
  away (and therefore stopped) is reported.

### Changed (breaking)

- `Options` is now `#[non_exhaustive]`: it can no longer be built with a struct
  literal. Fields stay public and can still be read and assigned.
- `Options::download_url` is now `Option<String>` (was `String`, empty meaning
  unset).
- `Options::should_use_replica` was renamed to `Options::replica_set`.

### Migrating from 0.1

```rust
// 0.1
let server = memongo::start_with_options(Options {
    mongo_version: "8.0.4".into(),
    should_use_replica: true,
    download_url: "https://mirror/m.tgz".into(),
    ..Default::default()
})?;

// 0.2
let server = Options::new("8.0.4")
    .replica_set(true)
    .download_url("https://mirror/m.tgz")
    .start()?;
```

## [0.1.0] - 2026-12-21

Initial release: a Rust port of
[tryvium-travels/memongo](https://github.com/tryvium-travels/memongo).

- `start` / `start_with_options` download, cache, start and clean up `mongod`.
- Single-node replica sets (waits for a writable primary), `--auth` with an
  auto-generated keyfile, custom loggers, startup timeouts.
- Automatic download URL detection for Linux distributions (including
  Ubuntu/Debian/RHEL derivatives via `ID_LIKE`) and macOS, x86_64 and arm64,
  covering MongoDB 3.2 through 9.0 (Ubuntu 26.04, Debian 13, RHEL 10, SUSE 16).
- Downloads are verified against MongoDB's published SHA-256 checksums and
  serialized across threads and processes sharing a cache directory.
- The `mongod` version is detected automatically when using `mongod_bin`.
- Safe to call from async tests (e.g. `#[tokio::test]`).
- Automatic retry when a randomly chosen port is taken before mongod binds it.
- Configurable `download_timeout` (default 10 minutes) plus a 60 s inactivity
  limit; `startup_timeout` also bounds replica set initiation.

[Unreleased]: https://github.com/josepdcs/memongo-rs/compare/v0.6.0...HEAD
[0.6.0]: https://github.com/josepdcs/memongo-rs/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/josepdcs/memongo-rs/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/josepdcs/memongo-rs/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/josepdcs/memongo-rs/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/josepdcs/memongo-rs/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/josepdcs/memongo-rs/releases/tag/v0.1.0

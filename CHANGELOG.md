# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project
adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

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

[Unreleased]: https://github.com/josepdcs/memongo-rs/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/josepdcs/memongo-rs/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/josepdcs/memongo-rs/releases/tag/v0.1.0

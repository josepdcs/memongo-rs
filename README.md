# memongo (Rust)

Rust port of [josepdcs/memongo](https://github.com/josepdcs/memongo): spins up a real, ephemeral MongoDB server for tests (downloads and caches the `mongod` binary, picks a free port, cleans up on drop).

```rust
let server = memongo::start("4.0.5")?;
let uri = server.uri_with_random_db(); // mongodb://localhost:PORT/<random>
// ... connect your client; server stops and data is removed on drop
```

Options (`memongo::Options`) mirror the Go version: `should_use_replica`, `port`, `cache_path`, `mongo_version`, `download_url`, `mongod_bin`, `logger`, `log_level`, `startup_timeout`, `auth`.
Environment variables: `MEMONGO_MONGOD_BIN`, `MEMONGO_CACHE_PATH`, `MEMONGO_DOWNLOAD_URL`, `MEMONGO_MONGOD_PORT`, plus `XDG_CACHE_HOME`.

The API is synchronous. Unix only (like the original).

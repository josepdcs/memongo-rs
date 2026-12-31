//! Spin up a **real, ephemeral MongoDB server** for tests.
//!
//! `memongo` downloads (and caches) the `mongod` binary for your platform,
//! starts it on a free port with a throwaway data directory, waits until it is
//! ready and shuts it down and deletes its data when the [`Server`] handle is
//! dropped.
//!
//! This crate is a Rust port of
//! [tryvium-travels/memongo](https://github.com/tryvium-travels/memongo).
//!
//! ```no_run
//! # fn main() -> memongo::Result<()> {
//! let server = memongo::start("8.0.4")?;
//! let uri = server.uri_with_random_db();
//! // connect your client to `uri`; the server stops when `server` is dropped
//! # Ok(())
//! # }
//! ```
//!
//! # Versions
//!
//! Ask for an exact release (`"8.0.4"`), a series (`"8.0"`, `"8"`) or
//! `"latest"`. Series and `"latest"` resolve, once per process, to the newest
//! release with a build for this OS, distro and architecture, using MongoDB's
//! download catalog (cached, and usable offline). [`Server::version`] tells
//! which release is running.
//!
//! # Sharing a server between tests
//!
//! Starting mongod once per test is the safest option but slow for large
//! suites. [`shared`] starts one server per test process instead; give each
//! test its own database with [`Server::uri_with_random_db`]:
//!
//! ```no_run
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let server = memongo::shared("8.0.4")?; // same server for every test
//! let client = mongodb::sync::Client::with_uri_str(server.uri_with_random_db())?;
//! let db = client.default_database().expect("uri has a database");
//! # Ok(())
//! # }
//! ```
//!
//! See [`Options`] for all configuration knobs (replica sets, auth, custom
//! binaries, cache location, ...) and the environment variables that
//! override them.
//!
//! # Logging
//!
//! memongo emits [`tracing`](https://docs.rs/tracing) events: its own with
//! target `memongo`, and mongod's output, at `debug` level, with target
//! `memongo::mongod`. Nothing is printed unless a subscriber (or a `log`
//! logger) is installed, e.g. with `tracing-subscriber`:
//!
//! ```
//! tracing_subscriber::fmt()
//!     .with_env_filter("memongo=info")
//!     .init();
//! ```
//!
//! The events of a server, including those of memongo's own threads, go to
//! the subscriber of the thread that starts it.
//!
//! # Async
//!
//! The API is synchronous, and safe to call from async tests. Enable the
//! `tokio` feature for awaitable versions that do not block the runtime:
// The async items only exist with the `tokio` feature: link to them only then.
#![cfg_attr(
    feature = "tokio",
    doc = "[`start_async`], [`start_with_options_async`] and [`Options::start_async`]."
)]
#![cfg_attr(
    not(feature = "tokio"),
    doc = "`start_async`, `start_with_options_async` and `Options::start_async`."
)]
//!
//! ```toml
//! memongo = { version = "0.6", features = ["tokio"] }
//! ```
//!
//! Linux, macOS and Windows (x86_64, MongoDB 4.4 or newer) are supported.
#![warn(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod cluster;
mod error;
mod fixtures;
pub mod mongobin;
#[cfg_attr(windows, path = "monitor_windows.rs")]
mod monitor;
mod options;
mod process;
mod random;
mod scram;
mod server;
mod shared;
mod trace;
mod wire;

pub use error::{Error, Result};
pub use options::Options;
pub use random::{DB_NAME_CHARS, DB_NAME_LEN, random_database};
pub use server::{Server, start, start_with_options};
#[cfg(feature = "tokio")]
pub use server::{start_async, start_with_options_async};
pub use shared::{shared, shared_with_options};
#[cfg(feature = "tokio")]
pub use shared::{shared_async, shared_with_options_async};

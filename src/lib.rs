//! A Rust port of [memongo](https://github.com/josepdcs/memongo): spin up a
//! real, ephemeral MongoDB server for tests.
//!
//! ```no_run
//! let server = memongo::start("4.0.5").unwrap();
//! let uri = server.uri_with_random_db();
//! // connect your client to `uri`; the server stops when `server` is dropped
//! ```

mod error;
mod logger;
pub mod mongobin;
mod monitor;
mod options;
mod random;
mod server;

pub use error::{Error, Result};
pub use logger::{LogLevel, Logger};
pub use options::Options;
pub use random::{random_database, DB_NAME_CHARS, DB_NAME_LEN};
pub use server::{start, start_with_options, Server};

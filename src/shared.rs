//! Servers shared by every test in a process.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use crate::error::Result;
use crate::options::Options;
use crate::server::Server;

/// The options that define which server is shared. Logging and timeouts do
/// not change the resulting server, so they are not part of the key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Key {
    mongo_version: String,
    replica_set: bool,
    auth: bool,
    port: u16,
    cache_path: Option<PathBuf>,
    download_url: Option<String>,
    mongod_bin: Option<PathBuf>,
}

impl From<&Options> for Key {
    fn from(o: &Options) -> Self {
        Key {
            mongo_version: o.mongo_version.clone(),
            replica_set: o.replica_set,
            auth: o.auth,
            port: o.port,
            cache_path: o.cache_path.clone(),
            download_url: o.download_url.clone(),
            mongod_bin: o.mongod_bin.clone(),
        }
    }
}

type Slot = Arc<Mutex<Option<&'static Server>>>;

static SHARED: LazyLock<Mutex<HashMap<Key, Slot>>> = LazyLock::new(Default::default);

/// Returns a server for MongoDB `version` (e.g. `"8.0.4"`) shared by every
/// caller in this process, starting it on first use.
///
/// Starting mongod once per test process instead of once per test makes
/// large suites much faster. Give each test its own database to keep them
/// isolated:
///
/// ```no_run
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let server = memongo::shared("8.0.4")?;
/// let client = mongodb::sync::Client::with_uri_str(server.uri_with_random_db())?;
/// let db = client.default_database().expect("uri has a database");
/// # Ok(())
/// # }
/// ```
///
/// The server is never dropped: when the process exits, a watcher process
/// stops mongod and removes its data directory (within about a second).
///
/// With `cargo test`, the tests of each test binary share one server; with
/// `cargo nextest`, each test runs in its own process and gets its own.
pub fn shared(version: &str) -> Result<&'static Server> {
    Options::new(version).start_shared()
}

/// Like [`shared`], but accepts options.
///
/// Callers passing the same configuration (version, replica set, auth,
/// port, binary source and cache path) share a server; a different
/// configuration gets its own shared server. The logger and timeouts of
/// the first caller that starts a server are used for it.
///
/// Concurrent callers wait for the first one to start the server. If
/// startup fails, the error is returned and the next call tries again.
pub fn shared_with_options(opts: Options) -> Result<&'static Server> {
    let slot = SHARED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(Key::from(&opts))
        .or_default()
        .clone();

    // Only this configuration's slot stays locked while starting, so other
    // configurations can start concurrently.
    let mut server = slot.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(s) = *server {
        return Ok(s);
    }
    let started: &'static Server = Box::leak(Box::new(opts.start()?));
    *server = Some(started);
    Ok(started)
}

/// Async version of [`shared`].
#[cfg(feature = "tokio")]
#[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
pub async fn shared_async(version: &str) -> Result<&'static Server> {
    Options::new(version).start_shared_async().await
}

/// Async version of [`shared_with_options`]: waiting for and starting the
/// server happen on a dedicated thread, without blocking the runtime.
#[cfg(feature = "tokio")]
#[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
pub async fn shared_with_options_async(opts: Options) -> Result<&'static Server> {
    use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("memongo-shared".into())
        .spawn(move || {
            // A `&'static Server` needs no cleanup if it is never received.
            let _ = tx.send(catch_unwind(AssertUnwindSafe(|| shared_with_options(opts))));
        })?;
    match rx.await {
        Ok(Ok(result)) => result,
        Ok(Err(panic)) => resume_unwind(panic),
        Err(_) => Err(crate::Error::Startup(
            "the memongo startup thread ended without a result".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_ignores_logging_and_timeouts() {
        use crate::LogLevel;
        use std::time::Duration;

        let a = Options::new("8.0.4").replica_set(true);
        let b = a
            .clone()
            .log_level(LogLevel::Silent)
            .startup_timeout(Duration::from_secs(99))
            .download_timeout(Duration::from_secs(99));
        assert_eq!(Key::from(&a), Key::from(&b));
        assert_ne!(Key::from(&a), Key::from(&a.clone().replica_set(false)));
        assert_ne!(
            Key::from(&a),
            Key::from(&Options::new("7.0.14").replica_set(true))
        );
        assert_ne!(Key::from(&a), Key::from(&a.clone().mongod_bin("/x")));
    }
}

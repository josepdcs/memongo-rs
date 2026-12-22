//! Servers shared by every test in a process.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Condvar, LazyLock, Mutex, MutexGuard, PoisonError};
use std::thread;

use crate::error::{Error, Result};
use crate::options::{self, Options};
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

impl Key {
    /// Resolves the environment variables `Options` falls back to, so that
    /// e.g. the default port with `MEMONGO_MONGOD_PORT=27017` and an explicit
    /// `.port(27017)` share a server. Port 0 still means "any free port"; the
    /// caller that starts the server picks it.
    fn new(o: &Options, env: impl Fn(&str) -> Option<String>) -> Key {
        let mongod_bin = o
            .mongod_bin
            .clone()
            .or_else(|| env("MEMONGO_MONGOD_BIN").map(PathBuf::from));
        // The download source and cache only matter without a local binary.
        let (download_url, cache_path) = if mongod_bin.is_some() {
            (None, None)
        } else {
            (
                o.download_url
                    .clone()
                    .filter(|u| !u.is_empty())
                    .or_else(|| env("MEMONGO_DOWNLOAD_URL")),
                o.cache_path
                    .clone()
                    .or_else(|| env("MEMONGO_CACHE_PATH").map(PathBuf::from)),
            )
        };
        let port = match o.port {
            0 => env("MEMONGO_MONGOD_PORT")
                .and_then(|p| p.parse().ok())
                .unwrap_or(0),
            p => p,
        };
        Key {
            mongo_version: o.mongo_version.clone(),
            replica_set: o.replica_set,
            auth: o.auth,
            port,
            cache_path,
            download_url,
            mongod_bin,
        }
    }
}

enum Phase {
    Idle,
    Starting,
    Ready(&'static Server),
    Failed(Error),
}

struct State {
    /// Incremented by every start attempt.
    attempt: u64,
    phase: Phase,
}

/// What a caller does next, decided while holding the slot lock.
enum Next {
    Return(Result<&'static Server>),
    /// Wait for the given in-flight attempt.
    Wait(u64),
    /// This caller runs the new attempt (`State::attempt`).
    Start,
}

/// One shared server (or the attempt to start it) for one configuration.
struct Slot {
    state: Mutex<State>,
    changed: Condvar,
    #[cfg(feature = "tokio")]
    notify: tokio::sync::Notify,
}

impl Slot {
    fn new() -> Self {
        Slot {
            state: Mutex::new(State {
                attempt: 0,
                phase: Phase::Idle,
            }),
            changed: Condvar::new(),
            #[cfg(feature = "tokio")]
            notify: tokio::sync::Notify::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `waited_for` is the attempt this caller has been waiting for, if any:
    /// if it failed, its error is returned rather than starting yet another
    /// attempt. Callers arriving after a failure retry.
    fn next(state: &mut State, waited_for: Option<u64>, opts: &Options) -> Next {
        match &state.phase {
            Phase::Ready(server) if server.is_running() => return Next::Return(Ok(server)),
            Phase::Ready(_) => opts
                .get_logger()
                .warn("the shared mongod exited unexpectedly; starting a new one"),
            Phase::Starting => return Next::Wait(state.attempt),
            Phase::Failed(e) if waited_for == Some(state.attempt) => {
                return Next::Return(Err(e.duplicate()));
            }
            Phase::Idle | Phase::Failed(_) => {}
        }
        state.attempt += 1;
        state.phase = Phase::Starting;
        Next::Start
    }

    /// Publishes the outcome of the current attempt and wakes all waiters.
    fn finish(&self, result: &Result<&'static Server>) {
        self.lock().phase = match result {
            Ok(server) => Phase::Ready(server),
            Err(e) => Phase::Failed(e.duplicate()),
        };
        self.changed.notify_all();
        #[cfg(feature = "tokio")]
        self.notify.notify_waiters();
    }

    /// Starts the server. A shared server is never dropped: the watcher stops
    /// mongod and removes its data when the process exits.
    fn run_attempt(&self, opts: Options) -> Result<&'static Server> {
        // Waiters must not wait forever if startup panics.
        struct OnPanic<'a>(&'a Slot);
        impl Drop for OnPanic<'_> {
            fn drop(&mut self) {
                if thread::panicking() {
                    self.0.finish(&Err(Error::Startup(
                        "starting the shared mongod panicked".into(),
                    )));
                }
            }
        }
        let _on_panic = OnPanic(self);
        let result = opts.start().map(|server| &*Box::leak(Box::new(server)));
        self.finish(&result);
        result
    }
}

static SLOTS: LazyLock<Mutex<HashMap<Key, &'static Slot>>> = LazyLock::new(Default::default);

fn slot_for(opts: &Options) -> &'static Slot {
    SLOTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(Key::new(opts, options::env))
        .or_insert_with(|| Box::leak(Box::new(Slot::new())))
}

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
/// port, binary source and cache path, including the environment variables
/// they default to) share a server; a different configuration gets its own
/// shared server. The logger and timeouts of the caller that starts a server
/// are used for it.
///
/// Concurrent callers wait for the in-flight start and all get its result,
/// error included; a call made after a failure tries again. If mongod exits
/// unexpectedly, the next call starts a new server.
pub fn shared_with_options(opts: Options) -> Result<&'static Server> {
    let slot = slot_for(&opts);
    let mut waited_for = None;
    let mut state = slot.lock();
    loop {
        match Slot::next(&mut state, waited_for, &opts) {
            Next::Return(result) => return result,
            Next::Wait(attempt) => {
                waited_for = Some(attempt);
                state = slot
                    .changed
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            Next::Start => {
                drop(state);
                return slot.run_attempt(opts);
            }
        }
    }
}

/// Async version of [`shared`].
#[cfg(feature = "tokio")]
#[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
pub async fn shared_async(version: &str) -> Result<&'static Server> {
    Options::new(version).start_shared_async().await
}

/// Async version of [`shared_with_options`].
///
/// A cached server is returned right away. Otherwise the caller awaits the
/// in-flight start, or starts mongod on a single dedicated thread, without
/// blocking the async runtime.
#[cfg(feature = "tokio")]
#[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
pub async fn shared_with_options_async(opts: Options) -> Result<&'static Server> {
    let slot = slot_for(&opts);
    let mut waited_for = None;
    loop {
        let mut notified = std::pin::pin!(slot.notify.notified());
        {
            let mut state = slot.lock();
            match Slot::next(&mut state, waited_for, &opts) {
                Next::Return(result) => return result,
                Next::Wait(attempt) => waited_for = Some(attempt),
                Next::Start => {
                    waited_for = Some(state.attempt);
                    let o = opts.clone();
                    let spawned = thread::Builder::new()
                        .name("memongo-shared".into())
                        // The thread publishes the outcome even if this
                        // future is dropped meanwhile.
                        .spawn(move || slot.run_attempt(o).map(|_| ()));
                    if let Err(e) = spawned {
                        drop(state);
                        slot.finish(&Err(e.into()));
                        continue;
                    }
                }
            }
            // Register before releasing the lock so no wake-up is missed.
            notified.as_mut().enable();
        }
        notified.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::LogLevel;
    use std::time::Duration;

    fn no_env(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn key_ignores_logging_and_timeouts() {
        let a = Options::new("8.0.4").replica_set(true);
        let b = a
            .clone()
            .log_level(LogLevel::Silent)
            .startup_timeout(Duration::from_secs(99))
            .download_timeout(Duration::from_secs(99));
        let key = |o: &Options| Key::new(o, no_env);
        assert_eq!(key(&a), key(&b));
        assert_ne!(key(&a), key(&a.clone().replica_set(false)));
        assert_ne!(key(&a), key(&Options::new("7.0.14").replica_set(true)));
        assert_ne!(key(&a), key(&a.clone().mongod_bin("/x")));
    }

    #[test]
    fn key_resolves_environment_defaults() {
        let env = |name: &str| match name {
            "MEMONGO_MONGOD_PORT" => Some("27017".to_string()),
            "MEMONGO_MONGOD_BIN" => Some("/usr/bin/mongod".to_string()),
            _ => None,
        };
        let key = |o: Options| Key::new(&o, env);
        assert_eq!(
            key(Options::new("8.0.4")),
            key(Options::new("8.0.4")
                .port(27017)
                .mongod_bin("/usr/bin/mongod"))
        );
        // Download settings are irrelevant once a local binary is used.
        assert_eq!(
            key(Options::new("8.0.4")),
            key(Options::new("8.0.4")
                .cache_path("/c")
                .download_url("https://x/m.tgz"))
        );
        assert_ne!(
            key(Options::new("8.0.4")),
            key(Options::new("8.0.4").port(1))
        );
        // Without the env var, port 0 stays "any free port".
        assert_eq!(Key::new(&Options::new("8.0.4"), no_env).port, 0);
    }
}

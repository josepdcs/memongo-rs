//! Servers shared by every test in a process.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Condvar, LazyLock, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::Duration;

use crate::error::{Error, Result};
use crate::options::{self, Options};
use crate::server::Server;
use crate::trace::TARGET;
#[cfg(feature = "tokio")]
use crate::trace::with_dispatcher;
use tracing::warn;

/// The options that define which server is shared, after resolving the
/// environment variables and defaults they fall back to (see
/// [`Options::resolve`]): e.g. the default port with
/// `MEMONGO_MONGOD_PORT=27017` and an explicit `.port(27017)` share a server.
/// Timeouts do not change the resulting server, so they are not
/// part of the key. Port 0 still means "any free port"; the caller that
/// starts the server picks it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Key {
    mongo_version: String,
    replica_set: bool,
    members: u32,
    shards: u32,
    /// `None` with a single member, which it does not affect.
    election_timeout: Option<Duration>,
    auth: bool,
    extra_args: Vec<String>,
    storage_engine: Option<String>,
    root_user: Option<(String, String)>,
    port: u16,
    cache_path: Option<PathBuf>,
    download_url: Option<String>,
    download_mirror: Option<String>,
    mongod_bin: Option<PathBuf>,
    fixtures: Option<PathBuf>,
}

impl Key {
    fn new(o: &Options, env: &dyn Fn(&str) -> Option<String>) -> Key {
        let mut r = o.clone();
        // A resolution error (e.g. no version) is reported when starting;
        // key by whatever could be resolved. Partial versions ("8.0") are
        // keyed as given: resolving them may need the network.
        let _ = r.resolve(env, options::Versions::Keep);
        // The download source and cache only matter without a local binary.
        let local = r.mongod_bin.is_some();
        // A download URL already includes the mirror; partial versions have
        // no URL yet.
        let members = r.members();
        let election_timeout = (members > 1).then(|| r.effective_election_timeout());
        let mirror = r
            .download_mirror
            .filter(|_| !local && r.download_url.is_none());
        Key {
            mongo_version: r.mongo_version,
            replica_set: r.replica_set,
            members,
            shards: r.shards,
            election_timeout,
            auth: r.auth,
            extra_args: r.extra_args,
            storage_engine: r.storage_engine,
            root_user: r.root_user,
            port: r.port,
            cache_path: r.cache_path.filter(|_| !local),
            download_url: r.download_url.filter(|_| !local),
            download_mirror: mirror,
            mongod_bin: r.mongod_bin,
            fixtures: r.fixtures,
        }
    }
}

type Outcome = Result<&'static Server>;

fn duplicate(outcome: &Outcome) -> Outcome {
    match outcome {
        Ok(server) => Ok(*server),
        Err(e) => Err(e.duplicate()),
    }
}

/// One attempt to start a shared server. Its waiters hold on to it, so a
/// later attempt can never change the outcome they receive.
struct Attempt {
    outcome: Mutex<Option<Outcome>>,
    done: Condvar,
    #[cfg(feature = "tokio")]
    notify: tokio::sync::Notify,
}

impl Attempt {
    fn new() -> Arc<Self> {
        Arc::new(Attempt {
            outcome: Mutex::new(None),
            done: Condvar::new(),
            #[cfg(feature = "tokio")]
            notify: tokio::sync::Notify::new(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Option<Outcome>> {
        self.outcome.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn complete(&self, outcome: &Outcome) {
        *self.lock() = Some(duplicate(outcome));
        self.done.notify_all();
        #[cfg(feature = "tokio")]
        self.notify.notify_waiters();
    }

    fn wait(&self) -> Outcome {
        let mut outcome = self.lock();
        loop {
            if let Some(o) = &*outcome {
                return duplicate(o);
            }
            outcome = self
                .done
                .wait(outcome)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    #[cfg(feature = "tokio")]
    async fn wait_async(&self) -> Outcome {
        loop {
            let mut notified = std::pin::pin!(self.notify.notified());
            {
                let outcome = self.lock();
                if let Some(o) = &*outcome {
                    return duplicate(o);
                }
                // Register before releasing the lock so no wake-up is missed.
                notified.as_mut().enable();
            }
            notified.await;
        }
    }
}

enum Phase {
    Idle,
    Starting(Arc<Attempt>),
    Ready(&'static Server),
    /// The last attempt failed; the next caller retries.
    Failed,
}

/// What a caller does next.
enum Next {
    Return(&'static Server),
    Wait(Arc<Attempt>),
    /// Run `attempt`, first releasing a shared server that exited.
    Start {
        attempt: Arc<Attempt>,
        crashed: Option<&'static Server>,
    },
}

/// The shared server (or the attempt to start it) for one configuration.
/// Its lock is only held to decide what to do, never while running user
/// code (a subscriber) or blocking.
struct Slot {
    phase: Mutex<Phase>,
}

impl Slot {
    fn phase(&self) -> MutexGuard<'_, Phase> {
        self.phase.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn next(&self) -> Next {
        loop {
            let ready = {
                let mut phase = self.phase();
                match &*phase {
                    Phase::Ready(server) => *server,
                    Phase::Starting(attempt) => return Next::Wait(attempt.clone()),
                    Phase::Idle | Phase::Failed => return self.begin(&mut phase, None),
                }
            };
            // Checked without the lock: it can block, releasing the files of
            // a mongod that exited.
            if ready.is_running() {
                return Next::Return(ready);
            }
            let mut phase = self.phase();
            // Unless another caller got here first, replace it.
            if matches!(&*phase, Phase::Ready(s) if std::ptr::eq(*s, ready)) {
                return self.begin(&mut phase, Some(ready));
            }
        }
    }

    fn begin(&self, phase: &mut Phase, crashed: Option<&'static Server>) -> Next {
        let attempt = Attempt::new();
        *phase = Phase::Starting(attempt.clone());
        Next::Start { attempt, crashed }
    }

    /// Publishes the outcome: first to the slot, so that later callers see
    /// it, then to the attempt's waiters.
    fn finish(&self, attempt: &Attempt, outcome: &Outcome) {
        *self.phase() = match outcome {
            Ok(server) => Phase::Ready(server),
            Err(_) => Phase::Failed,
        };
        attempt.complete(outcome);
    }

    /// Runs `attempt` with `start` (see [`Starter`]). A shared server is
    /// never dropped: the watcher stops mongod and removes its data when the
    /// process exits.
    fn run(
        &self,
        attempt: &Attempt,
        crashed: Option<&'static Server>,
        opts: Options,
        start: Starter,
    ) -> Outcome {
        // Waiters must not wait forever if startup panics.
        struct OnPanic<'a>(&'a Slot, &'a Attempt);
        impl Drop for OnPanic<'_> {
            fn drop(&mut self) {
                if thread::panicking() {
                    let err = Error::Startup("starting the shared mongod panicked".into());
                    self.0.finish(self.1, &Err(err));
                }
            }
        }
        let on_panic = OnPanic(self, attempt);

        let crashed_pid = crashed.and_then(Server::pid);
        // Stop its watcher and remove its files (if `is_running` has not done
        // so already); the `&'static` reference itself stays valid.
        if let Some(old) = crashed {
            // It exited already: nothing to wait for.
            old.shutdown(std::time::Duration::ZERO);
        }
        let outcome = start(opts).map(|server| &*Box::leak(Box::new(server)));
        self.finish(attempt, &outcome);
        // Published: a panic from here on (e.g. in a subscriber) must not
        // overwrite the outcome.
        std::mem::forget(on_panic);

        if crashed.is_some() {
            let what = crashed_pid.map_or_else(
                || "the shared mongod".into(),
                |p| format!("the shared mongod (pid {p})"),
            );
            match &outcome {
                Ok(_) => warn!(target: TARGET, "{what} exited unexpectedly and was replaced"),
                Err(e) => warn!(
                    target: TARGET,
                    "{what} exited unexpectedly and starting a replacement failed: {e}"
                ),
            }
        }
        outcome
    }
}

/// Starts the server: [`start_with_options`](crate::start_with_options) for
/// synchronous callers, which may be on an async runtime's thread, or
/// directly on the dedicated startup thread of async callers.
type Starter = fn(Options) -> Result<Server>;

static SLOTS: LazyLock<Mutex<HashMap<Key, &'static Slot>>> = LazyLock::new(Default::default);

/// Makes a relative fixtures path absolute, so that both the key and the
/// startup refer to the directory it names now, even if the current directory
/// changes.
fn with_absolute_fixtures(mut opts: Options) -> Options {
    if let Some(dir) = &mut opts.fixtures
        && let Ok(absolute) = std::path::absolute(&*dir)
    {
        *dir = absolute;
    }
    opts
}

fn slot_for(opts: &Options) -> &'static Slot {
    // Resolving the key may read files: do it before taking the global lock.
    let key = Key::new(opts, &options::env);
    SLOTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(key)
        .or_insert_with(|| {
            Box::leak(Box::new(Slot {
                phase: Mutex::new(Phase::Idle),
            }))
        })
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
/// stops mongod (`SIGTERM`, then `SIGKILL` after
/// [`Options::shutdown_timeout`]) and removes its data directory.
///
/// With `cargo test`, the tests of each test binary share one server; with
/// `cargo nextest`, each test runs in its own process and gets its own.
pub fn shared(version: &str) -> Result<&'static Server> {
    Options::new(version).start_shared()
}

/// Like [`shared`], but accepts options.
///
/// Callers passing the same configuration (version, topology, auth,
/// port, binary source (including the download mirror), cache and fixtures
/// paths, including the environment variables
/// they default to) share a server; a different configuration gets its own
/// shared server. The timeouts of the caller that starts a server are used
/// for it, and mongod's output goes to that caller's `tracing` subscriber.
///
/// Concurrent callers wait for the in-flight start and all get its result,
/// error included; a call made after a failure tries again. If mongod exits
/// unexpectedly, the next call starts a new server.
pub fn shared_with_options(opts: Options) -> Result<&'static Server> {
    let opts = with_absolute_fixtures(opts);
    let slot = slot_for(&opts);
    match slot.next() {
        Next::Return(server) => Ok(server),
        Next::Wait(attempt) => attempt.wait(),
        Next::Start { attempt, crashed } => {
            slot.run(&attempt, crashed, opts, crate::start_with_options)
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
    let opts = with_absolute_fixtures(opts);
    let slot = slot_for(&opts);
    match slot.next() {
        Next::Return(server) => Ok(server),
        Next::Wait(attempt) => attempt.wait_async().await,
        Next::Start { attempt, crashed } => {
            let running = attempt.clone();
            // The thread publishes the outcome even if this future is
            // dropped meanwhile.
            let spawned = thread::Builder::new()
                .name("memongo-shared".into())
                // Already off the runtime: start mongod on this very thread.
                .spawn(with_dispatcher(move || {
                    let start = crate::server::start_blocking;
                    slot.run(&running, crashed, opts, start).map(|_| ())
                }));
            if let Err(e) = spawned {
                slot.finish(&attempt, &Err(e.into()));
            }
            attempt.wait_async().await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn key_with(env: &[(&str, &str)], o: &Options) -> Key {
        let env: Vec<(String, String)> = env
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Key::new(o, &move |name| {
            env.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone())
        })
    }

    #[test]
    fn shared_fixture_paths_are_absolute() {
        let opts = with_absolute_fixtures(Options::new("8.0.4").fixtures("data"));
        let expected = std::env::current_dir().unwrap().join("data");
        assert_eq!(opts.fixtures, Some(expected));
    }

    #[test]
    fn concurrent_waiters_share_one_failed_attempt() {
        let slot = Slot {
            phase: Mutex::new(Phase::Idle),
        };
        let Next::Start { attempt, .. } = slot.next() else {
            panic!("expected to start an attempt")
        };
        // Eight callers join the in-flight attempt...
        let waiters: Vec<_> = (0..8)
            .map(|_| match slot.next() {
                Next::Wait(a) => {
                    assert!(Arc::ptr_eq(&a, &attempt));
                    thread::spawn(move || a.wait().map(|_| ()))
                }
                _ => panic!("expected to wait for the in-flight attempt"),
            })
            .collect();
        slot.finish(&attempt, &Err(Error::Startup("boom".into())));
        // ...and all get its error, without starting attempts of their own.
        for w in waiters {
            let err = w.join().unwrap().unwrap_err();
            assert_eq!(err.to_string(), "mongod startup failed: boom");
        }
        // A caller arriving after the failure retries.
        assert!(matches!(slot.next(), Next::Start { .. }));
    }

    #[test]
    fn waiters_get_the_outcome_of_the_attempt_they_waited_for() {
        let slot = Slot {
            phase: Mutex::new(Phase::Idle),
        };
        let Next::Start { attempt: a, .. } = slot.next() else {
            panic!("expected to start attempt A")
        };
        let Next::Wait(waited) = slot.next() else {
            panic!("expected to wait for attempt A")
        };
        assert!(Arc::ptr_eq(&a, &waited));

        // A fails, and a fresh caller starts B before the waiter wakes up.
        slot.finish(&a, &Err(Error::Startup("attempt A".into())));
        let Next::Start { attempt: b, .. } = slot.next() else {
            panic!("expected a fresh caller to retry with attempt B")
        };
        slot.finish(&b, &Err(Error::Startup("attempt B".into())));

        let err = waited.wait().unwrap_err();
        assert_eq!(err.to_string(), "mongod startup failed: attempt A");
    }

    #[test]
    fn key_includes_election_timeouts_of_multi_member_sets_only() {
        let key = |o: Options| key_with(&[], &o);
        let single = Options::new("8.0.4").mongod_bin("/m");
        let slow = Duration::from_secs(5);
        assert_eq!(
            key(single.clone()),
            key(single.clone().election_timeout(slow))
        );
        let set = single.replica_set_members(3);
        assert_ne!(key(set.clone()), key(set.clone().election_timeout(slow)));
        let default = Duration::from_secs(2);
        assert_eq!(key(set.clone()), key(set.election_timeout(default)));
    }

    #[test]
    fn key_ignores_timeouts() {
        let a = Options::new("8.0.4").replica_set(true).mongod_bin("/m");
        let b = a
            .clone()
            .startup_timeout(Duration::from_secs(99))
            .download_timeout(Duration::from_secs(99));
        let key = |o: &Options| key_with(&[], o);
        assert_eq!(key(&a), key(&b));
        assert_ne!(key(&a), key(&a.clone().replica_set(false)));
        assert_ne!(key(&a), key(&a.clone().mongo_version("7.0.14")));
        assert_ne!(key(&a), key(&a.clone().mongod_bin("/x")));
        assert_ne!(key(&a), key(&a.clone().port(1)));
    }

    #[test]
    fn key_resolves_environment_variables() {
        let env = [
            ("MEMONGO_MONGOD_PORT", "27017"),
            ("MEMONGO_MONGOD_BIN", "/usr/bin/mongod"),
        ];
        assert_eq!(
            key_with(&env, &Options::new("8.0.4")),
            key_with(
                &env,
                &Options::new("8.0.4")
                    .port(27017)
                    .mongod_bin("/usr/bin/mongod")
            )
        );
        // Download settings are irrelevant once a local binary is used.
        assert_eq!(
            key_with(&env, &Options::new("8.0.4")),
            key_with(
                &env,
                &Options::new("8.0.4")
                    .cache_path("/c")
                    .download_url("https://x/m.tgz")
            )
        );
        // Without the env var, port 0 stays "any free port".
        assert_eq!(
            key_with(&[], &Options::new("8.0.4").mongod_bin("/m")).port,
            0
        );

        let url = [("MEMONGO_DOWNLOAD_URL", "https://x/m.tgz")];
        assert_eq!(
            key_with(&url, &Options::new("8.0.4").cache_path("/c")),
            key_with(
                &url,
                &Options::new("8.0.4")
                    .cache_path("/c")
                    .download_url("https://x/m.tgz")
            )
        );
    }

    #[test]
    fn key_keeps_partial_versions_without_network_access() {
        // Resolving "8.0" may need MongoDB's catalog: keyed as given instead.
        let key = key_with(&[("XDG_CACHE_HOME", "/cache")], &Options::new("8.0"));
        assert_eq!(key.mongo_version, "8.0");
        assert_eq!(key.download_url, None);
        let mirrored = |m| key_with(&[], &Options::new("8.0").download_mirror(m));
        assert_ne!(mirrored("https://a.example"), mirrored("https://b.example"));
        assert_ne!(
            key_with(&[], &Options::new("8.0").cache_path("/c")),
            key_with(&[], &Options::new("latest").cache_path("/c"))
        );
    }

    #[test]
    fn key_resolves_default_cache_and_download_url() {
        let env = [("XDG_CACHE_HOME", "/cache")];
        let o = Options::new("8.0.4").download_url("https://x/m.tgz");
        assert_eq!(
            key_with(&env, &o),
            key_with(&env, &o.clone().cache_path("/cache/memongo"))
        );
        let home = [("HOME", "/home/u")];
        let default_cache = match std::env::consts::OS {
            "macos" => "/home/u/Library/Caches/memongo",
            "windows" => "/home/u/AppData/Local/memongo",
            _ => "/home/u/.cache/memongo",
        };
        let home = if cfg!(windows) {
            [("USERPROFILE", "/home/u")]
        } else {
            home
        };
        assert_eq!(
            key_with(&home, &o),
            key_with(&home, &o.clone().cache_path(default_cache))
        );

        // The URL derived from the version, where this system is supported.
        if let Ok(spec) = crate::mongobin::make_download_spec("8.0.4") {
            let o = Options::new("8.0.4").cache_path("/c");
            assert_eq!(
                key_with(&[], &o),
                key_with(&[], &o.clone().download_url(spec.download_url()))
            );
        }
    }
}

use std::collections::VecDeque;
use std::fmt;
use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Sender};
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use bson::doc;
use regex::Regex;
use rustix::process::{Pid, Signal, WaitId, WaitIdOptions, kill_process, waitid};
use tracing::field::Empty;
use tracing::{Span, debug, info, info_span, warn};

use crate::error::{Error, Result};
use crate::fixtures;
use crate::monitor;
use crate::options::{Options, Redacted};
use crate::random::random_database;
use crate::trace::{MONGOD_TARGET, TARGET, with_dispatcher};
use crate::wire::{CommandError, Connection};

const REPLICA_SET_NAME: &str = "rs0";
const AUTH_NEEDS_ROOT_USER: &str = "loading fixtures with auth needs Options::root_user";
const PORT_ATTEMPTS: usize = 3;
const STARTUP_OUTPUT_LINES: usize = 20;
/// Longest grace period between SIGTERM and SIGKILL when a server is dropped.
const DROP_GRACE: Duration = Duration::from_millis(500);

/// A running MongoDB server. The server is stopped and its data removed when
/// the value is dropped, or earlier by calling [`Server::stop`].
#[derive(Debug)]
#[must_use = "the server is stopped as soon as the `Server` is dropped"]
pub struct Server {
    /// Behind a mutex so that a shared `&'static Server` can check and
    /// release its processes and files without being dropped.
    procs: Mutex<Processes>,
    port: u16,
    replica_set: Option<String>,
    version: Option<String>,
    credentials: Option<Credentials>,
    /// Whether mongod was started with `--auth`.
    auth: bool,
    shutdown_timeout: Duration,
}

/// The root user's name and password; the latter is kept out of `Debug`.
struct Credentials(String, String);

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Credentials")
            .field(&self.0)
            .field(&Redacted)
            .finish()
    }
}

/// What [`Server::shutdown`] has to stop or remove.
#[derive(Debug, Default)]
struct Processes {
    child: Option<Child>,
    watcher: Option<Child>,
    /// The watcher cleans up when this pipe is closed, i.e. when this
    /// process exits; see [`monitor::run_monitor`].
    watcher_pipe: Option<ChildStdin>,
    db_dir: Option<PathBuf>,
    keyfile: Option<PathBuf>,
}

/// Runs a MongoDB server of the given version (e.g. `"8.0.4"`) with default
/// options.
///
/// The `mongod` binary is downloaded and cached on first use.
pub fn start(version: &str) -> Result<Server> {
    Options::new(version).start()
}

/// Async version of [`start`]: awaits instead of blocking the calling thread.
///
/// ```no_run
/// # async fn f() -> memongo::Result<()> {
/// let server = memongo::start_async("8.0.4").await?;
/// # Ok(())
/// # }
/// ```
#[cfg(feature = "tokio")]
#[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
pub async fn start_async(version: &str) -> Result<Server> {
    Options::new(version).start_async().await
}

// ephemeralForTest was removed in MongoDB 7.0.
fn wiredtiger_only(version: &str) -> bool {
    version
        .split('.')
        .next()
        .and_then(|m| m.parse::<u32>().ok())
        .is_none_or(|m| m >= 7)
}

/// Like [`start`], but accepts options.
///
/// This call blocks while downloading and starting mongod. It may be called
/// from inside an async runtime (e.g. a `#[tokio::test]`): the blocking work
/// runs on a dedicated thread. With the `tokio` feature,
#[cfg_attr(feature = "tokio", doc = "[`start_with_options_async`]")]
#[cfg_attr(not(feature = "tokio"), doc = "`start_with_options_async`")]
/// avoids blocking the caller altogether.
pub fn start_with_options(opts: Options) -> Result<Server> {
    // The download and the replica set setup use blocking clients that would
    // panic if run on a thread driving an async runtime.
    let start = thread::Builder::new()
        .name("memongo-start".into())
        .spawn(with_dispatcher(move || start_blocking(opts)))?;
    match start.join() {
        Ok(r) => r,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

/// Async version of [`start_with_options`].
///
/// Downloading and starting mongod run on a dedicated thread while the
/// returned future awaits the result, so the async runtime keeps making
/// progress. It works on any runtime flavor (and does not need a tokio
/// runtime at all).
///
/// If the future is dropped before completing, startup still finishes in the
/// background and the server is then stopped and cleaned up.
#[cfg(feature = "tokio")]
#[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
pub async fn start_with_options_async(opts: Options) -> Result<Server> {
    use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

    let (tx, rx) = tokio::sync::oneshot::channel();
    thread::Builder::new()
        .name("memongo-start".into())
        .spawn(with_dispatcher(move || {
            let result = catch_unwind(AssertUnwindSafe(|| start_blocking(opts)));
            // If the receiver is gone, stop the server right here: we are
            // already off the async runtime.
            if let Err(mut undelivered) = tx.send(Delivery(Some(result))) {
                drop(undelivered.0.take());
            }
        }))?;
    match rx.await.map(|mut d| d.0.take()) {
        Ok(Some(Ok(result))) => result,
        Ok(Some(Err(panic))) => resume_unwind(panic),
        Ok(None) | Err(_) => Err(Error::Startup(
            "the memongo startup thread ended without a result".into(),
        )),
    }
}

/// The startup result sent to an async caller. If the caller's future is
/// cancelled after the result was sent but before it was received, the
/// receiver drops it on the async runtime's thread: stop the server on a
/// separate thread then, since [`Server::stop`] blocks.
#[cfg(feature = "tokio")]
struct Delivery(Option<thread::Result<Result<Server>>>);

#[cfg(feature = "tokio")]
impl Drop for Delivery {
    fn drop(&mut self) {
        if let Some(Ok(Ok(server))) = self.0.take() {
            // If spawning fails, the closure, and with it the server, is
            // dropped right here instead.
            let _ = thread::Builder::new()
                .name("memongo-cleanup".into())
                .spawn(with_dispatcher(move || drop(server)));
        }
    }
}

/// Like `thread::spawn`, but names the thread: unnamed threads would show
/// up under their parent's name in debuggers and `/proc`.
fn spawn_named<T: Send + 'static>(
    name: &str,
    f: impl FnOnce() -> T + Send + 'static,
) -> thread::JoinHandle<T> {
    thread::Builder::new()
        .name(name.into())
        .spawn(with_dispatcher(f))
        .expect("failed to spawn thread")
}

/// Downloads and starts mongod on the calling thread, which must not be
/// driving an async runtime (see [`start_with_options`]).
pub(crate) fn start_blocking(mut opts: Options) -> Result<Server> {
    let span = info_span!(
        target: TARGET,
        "memongo_start",
        port = Empty,
        version = Empty,
        replica_set = opts.replica_set,
    );
    let _entered = span.enter();

    // Read before anything else (even resolving the version, which may need
    // the network), so that mistakes are reported early.
    if opts.fixtures.is_some() && (opts.auth && opts.root_user.is_none()) {
        return Err(Error::Fixture(AUTH_NEEDS_ROOT_USER.into()));
    }
    let fixtures = opts
        .fixtures
        .as_deref()
        .map(fixtures::read_databases)
        .transpose()?;

    let auto_port = opts.fill_defaults()?;
    span.record("port", opts.port);
    let exact = crate::mongobin::catalog::is_exact(&opts.mongo_version);
    if exact {
        span.record("version", opts.mongo_version.as_str());
    }
    info!(target: TARGET, "Starting MongoDB with options {opts:?}");

    let bin_path = opts.get_or_download_bin_path()?;
    debug!(target: TARGET, "Using binary {}", bin_path.display());

    // Everything after acquiring the binary shares the startup budget:
    // version detection, every launch attempt and replica set setup.
    let deadline = Instant::now() + opts.startup_timeout;

    // Unknown, or partial (`"8.0"`) with a local binary or custom URL. A
    // partial version is dropped first: if detection fails, the
    // unknown-version fallback (wiredTiger) applies, not the series' engine.
    if !exact {
        opts.mongo_version.clear();
        match detect_version(&bin_path, deadline) {
            Some(v) => {
                span.record("version", v.as_str());
                debug!(target: TARGET, "Detected mongod version {v}");
                opts.mongo_version = v;
            }
            None => warn!(
                target: TARGET,
                "could not detect the version of {}; assuming MongoDB 7.0+",
                bin_path.display()
            ),
        }
    }

    let mut attempt = 1;
    loop {
        match launch(&opts, &bin_path, deadline) {
            Err(Error::Startup(msg))
                if auto_port && is_addr_in_use(&msg) && attempt < PORT_ATTEMPTS =>
            {
                attempt += 1;
                opts.port = crate::options::get_free_port().map_err(Error::FreePort)?;
                span.record("port", opts.port);
                warn!(
                    target: TARGET,
                    "port was taken before mongod could bind it; retrying on port {}",
                    opts.port
                );
            }
            r => {
                let server = r?;
                if let Some(fixtures) = &fixtures {
                    fixtures::load(server.port, server.credentials(), fixtures)?;
                }
                return Ok(server);
            }
        }
    }
}

/// Runs `mongod --version` and extracts `x.y.z` from `db version vx.y.z`,
/// giving up at `deadline`.
fn detect_version(bin: &Path, deadline: Instant) -> Option<String> {
    let mut child = spawn(
        Command::new(bin)
            .arg("--version")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null()),
    )
    .ok()?;

    // Read on a helper thread: stdout may stay open after the process exits
    // (e.g. a wrapper script leaving a background child behind).
    let mut stdout = child.stdout.take()?;
    let (tx, rx) = mpsc::channel();
    spawn_named("memongo-version", move || {
        let mut out = String::new();
        let _ = tx.send(stdout.read_to_string(&mut out).map(|_| out));
    });
    let out = rx.recv_timeout(deadline.saturating_duration_since(Instant::now()));

    // Reap the process; kill it if it is still running (no-op otherwise).
    let _ = child.kill();
    let _ = child.wait();
    parse_version_output(&out.ok()?.ok()?)
}

/// Spawns `cmd`, retrying briefly on `ETXTBSY`. A freshly written binary
/// (e.g. just downloaded) can be briefly "busy" when another thread forks
/// while its write handle is still open: the forked child holds a copy of
/// the handle until it execs.
fn spawn(cmd: &mut Command) -> std::io::Result<Child> {
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match cmd.spawn() {
            Err(e)
                if e.kind() == std::io::ErrorKind::ExecutableFileBusy
                    && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(10));
            }
            r => return r,
        }
    }
}

fn parse_version_output(out: &str) -> Option<String> {
    static VERSION: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"db version v(\d+\.\d+\.\d+)").expect("valid regex"));
    VERSION.captures(out).map(|c| c[1].to_string())
}

fn is_addr_in_use(msg: &str) -> bool {
    msg.starts_with(ADDR_IN_USE)
}

fn launch(opts: &Options, bin_path: &Path, deadline: Instant) -> Result<Server> {
    // Even the ephemeralForTest engine needs a dbpath.
    let db_dir = tempfile::Builder::new()
        .prefix("memongo-")
        .tempdir()?
        .keep();

    let mut engine = "ephemeralForTest";
    let mut args: Vec<String> = vec![
        "--dbpath".into(),
        db_dir.to_string_lossy().into_owned(),
        "--port".into(),
        opts.port.to_string(),
    ];
    if opts.replica_set {
        engine = "wiredTiger";
        args.extend(["--replSet".into(), REPLICA_SET_NAME.into()]);
    } else if wiredtiger_only(&opts.mongo_version) {
        engine = "wiredTiger";
    }
    if engine == "wiredTiger" {
        args.extend(["--bind_ip".into(), "localhost".into()]);
    }

    let mut keyfile = None;
    if let Some(e) = &opts.storage_engine {
        engine = e;
    }
    if opts.auth || opts.root_user.is_some() {
        args.push("--auth".into());
        // A keyfile is required when auth and a replica set are combined
        if opts.replica_set {
            // Ephemeral test database: a fixed key is fine here. For real
            // deployments follow MongoDB's keyfile documentation.
            let path = db_dir.with_extension("keyfile");
            if let Err(e) = write_keyfile(&path) {
                let _ = fs::remove_dir_all(&db_dir);
                return Err(e.into());
            }
            args.extend(["--keyFile".into(), path.to_string_lossy().into_owned()]);
            keyfile = Some(path);
        }
    }
    args.extend(["--storageEngine".into(), engine.into()]);
    args.extend(opts.extra_args.iter().cloned());

    debug!(target: TARGET, "Starting mongod with args {args:?}");
    let child = spawn(
        Command::new(bin_path)
            .args(&args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
    );

    // From here on, dropping `server` stops mongod and removes its files.
    let mut server = Server {
        procs: Mutex::new(Processes {
            db_dir: Some(db_dir),
            keyfile,
            ..Default::default()
        }),
        port: opts.port,
        replica_set: None,
        credentials: None,
        auth: opts.auth || opts.root_user.is_some(),
        shutdown_timeout: opts.shutdown_timeout,
        version: crate::mongobin::catalog::is_exact(&opts.mongo_version)
            .then(|| opts.mongo_version.clone()),
    };
    let procs = server
        .procs
        .get_mut()
        .unwrap_or_else(PoisonError::into_inner);
    let child = procs.child.insert(
        child.map_err(|e| Error::Startup(format!("error running {}: {e}", bin_path.display())))?,
    );

    // Install the watcher first, before running any other code (a subscriber
    // can block): it kills mongod and removes its files if this process
    // dies, so mongod isn't reparented under init and no data is left behind.
    let mut cleanup: Vec<&Path> = procs.db_dir.iter().map(PathBuf::as_path).collect();
    cleanup.extend(procs.keyfile.as_deref());
    let (watcher, pipe) = monitor::run_monitor(child.id(), opts.shutdown_timeout, &cleanup)?;
    procs.watcher = Some(watcher);
    procs.watcher_pipe = Some(pipe);

    let (tx, rx) = mpsc::channel();
    // Not a child of the startup span: the readers live as long as mongod.
    let output_span = info_span!(target: MONGOD_TARGET, parent: None, "mongod", port = opts.port);
    spawn_stdout_handler(child.stdout.take().expect("piped"), output_span.clone(), tx);
    spawn_stderr_handler(child.stderr.take().expect("piped"), output_span);
    debug!(target: TARGET, "Started mongod and its watcher; waiting for its port number");
    let startup = Instant::now();

    server.port = match rx.recv_timeout(deadline.saturating_duration_since(startup)) {
        Ok(Startup::Port(p)) => p,
        Ok(Startup::Failed(msg)) => return Err(Error::Startup(msg)),
        Err(_) => return Err(Error::StartupTimeout),
    };

    debug!(
        target: TARGET,
        "mongod started up and reported a port number after {:?}",
        startup.elapsed()
    );

    if opts.replica_set {
        init_replica_set(server.port, deadline)?;
        server.replica_set = Some(REPLICA_SET_NAME.into());
        debug!(target: TARGET, "Started mongo replica");
    }
    if let Some((user, password)) = &opts.root_user {
        create_root_user(server.port, user, password, deadline)?;
        server.credentials = Some(Credentials(user.clone(), password.clone()));
        debug!(target: TARGET, "Created root user");
    }
    Ok(server)
}

fn write_keyfile(path: &Path) -> std::io::Result<()> {
    fs::write(path, b"insecurekeyfile")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // mongod rejects keyfiles readable by group/others
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

/// Creates the root user through the localhost exception, giving up at
/// `deadline`.
fn create_root_user(port: u16, user: &str, password: &str, deadline: Instant) -> Result<()> {
    let fail = |what: &str, e: CommandError| match e {
        CommandError::Timeout => {
            warn!(target: TARGET, "timed out creating the root user");
            Error::StartupTimeout
        }
        e => Error::CreateUser(format!("{what}: {e}")),
    };
    Connection::open(port, deadline)
        .map_err(|e| fail("connecting to localhost database", e))?
        .run(
            "admin",
            doc! {
                "createUser": user,
                "pwd": password,
                "roles": [{ "role": "root", "db": "admin" }],
            },
        )
        .map_err(|e| fail("running createUser", e))?;
    Ok(())
}

/// Initiates a single-node replica set and waits until the node is a
/// writable primary, giving up at `deadline`.
fn init_replica_set(port: u16, deadline: Instant) -> Result<()> {
    let fail = |what: &str, e: CommandError| {
        warn!(target: TARGET, "error while {what}: {e}");
        match e {
            CommandError::Timeout => Error::StartupTimeout,
            e => Error::Replica(format!("{what}: {e}")),
        }
    };
    let connect = || {
        Connection::open(port, deadline).map_err(|e| fail("connecting to localhost database", e))
    };
    let mut admin = connect()?;
    admin
        .run("admin", doc! { "ping": 1 })
        .map_err(|e| fail("pinging localhost database", e))?;
    // Name the member `localhost` explicitly: mongod would otherwise use the
    // machine's hostname, which may not resolve or may point at an address
    // mongod is not bound to, breaking replica set discovery in clients.
    let config = doc! {
        "_id": REPLICA_SET_NAME,
        "members": [{ "_id": 0, "host": format!("localhost:{port}") }],
    };
    admin
        .run("admin", doc! { "replSetInitiate": config })
        .map_err(|e| fail("initiating replica set", e))?;

    loop {
        match is_writable_primary(&mut admin) {
            Ok(true) => return Ok(()),
            Ok(false) => {}
            // mongod 4.0 may close connections when its state changes.
            Err(CommandError::Io(_)) => admin = connect()?,
            Err(e) => return Err(fail("waiting for the replica set primary", e)),
        }
        thread::sleep(Duration::from_millis(50));
    }
}

/// Uses `hello`, falling back to the legacy `isMaster` on servers that lack
/// it (e.g. 4.4.0 and 4.4.1; `hello` was backported only to later patches).
fn is_writable_primary(admin: &mut Connection) -> std::result::Result<bool, CommandError> {
    const COMMAND_NOT_FOUND: i32 = 59;
    match admin.run("admin", doc! { "hello": 1 }) {
        Ok(reply) => Ok(reply.get_bool("isWritablePrimary").unwrap_or(false)),
        Err(CommandError::Server {
            code: COMMAND_NOT_FOUND,
            ..
        }) => {
            let reply = admin.run("admin", doc! { "isMaster": 1 })?;
            Ok(reply.get_bool("ismaster").unwrap_or(false))
        }
        Err(e) => Err(e),
    }
}

/// Encodes everything but RFC 3986 unreserved characters, `%` included.
fn percent_encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(b).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

impl Server {
    /// The port the server is listening on.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// A `mongodb://` URI to connect to, e.g. `mongodb://localhost:27017`.
    pub fn uri(&self) -> String {
        format!("mongodb://localhost:{}", self.port)
    }

    /// The `(username, password)` of the root user created with
    /// [`Options::root_user`], if any.
    pub fn credentials(&self) -> Option<(&str, &str)> {
        self.credentials
            .as_ref()
            .map(|Credentials(u, p)| (u.as_str(), p.as_str()))
    }

    /// Like [`uri`](Self::uri), with the root user's (percent-encoded)
    /// credentials and `authSource=admin`, e.g.
    /// `mongodb://user:pass@localhost:27017/?authSource=admin`. Without a
    /// root user it is the same as [`uri`](Self::uri).
    pub fn uri_with_credentials(&self) -> String {
        let Some((user, password)) = self.credentials() else {
            return self.uri();
        };
        format!(
            "mongodb://{}:{}@localhost:{}/?authSource=admin",
            percent_encode(user),
            percent_encode(password),
            self.port
        )
    }

    /// A `mongodb://` URI with a random database name, e.g.
    /// `mongodb://localhost:1234/somerandomname`.
    pub fn uri_with_random_db(&self) -> String {
        format!("mongodb://localhost:{}/{}", self.port, random_database())
    }

    /// The exact MongoDB version running, e.g. `"8.0.4"`: the requested
    /// one, the release a partial version (`"8.0"`, `"latest"`) resolved to,
    /// or the version detected from a local binary. `None` if it could not
    /// be detected.
    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    /// Inserts test data into `database`, one collection per
    /// `<collection>.json` or `<collection>.bson` file of `dir`.
    ///
    /// `.json` files hold [Extended JSON]: an array of documents, or one
    /// document after another, as `mongoexport` writes them. `.bson` files are
    /// `mongodump`'s, named as their metadata file says; indexes are not
    /// restored, and `--oplog` is not replayed. Other
    /// files, and `system.*` collections, are ignored. All files are read
    /// before anything is inserted; inserting over existing `_id`s fails.
    ///
    /// Works with [`shared`](crate::shared) servers too: give each test its own
    /// database.
    ///
    /// ```no_run
    /// # fn main() -> memongo::Result<()> {
    /// let server = memongo::shared("8.0")?;
    /// let database = memongo::random_database();
    /// server.load_fixtures(&database, "tests/fixtures/shop")?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// This call blocks; in async code, consider
    /// [`Options::fixtures`](crate::Options::fixtures), which loads them as
    /// part of startup.
    ///
    /// # Errors
    ///
    /// [`Error::Fixture`] if a file cannot be read or parsed, a document is
    /// rejected, mongod is not running, or it runs with `--auth` and has no
    /// [`root_user`](crate::Options::root_user).
    ///
    /// [Extended JSON]: https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/
    pub fn load_fixtures(&self, database: &str, dir: impl AsRef<Path>) -> Result<()> {
        let fixtures = fixtures::read_database(database, dir.as_ref())?;
        if !self.is_running() {
            return Err(Error::Fixture("mongod is not running".into()));
        }
        if self.auth && self.credentials.is_none() {
            return Err(Error::Fixture(AUTH_NEEDS_ROOT_USER.into()));
        }
        fixtures::load(self.port, self.credentials(), &fixtures)
    }

    /// The replica set name (`"rs0"`) if the server runs as a replica set.
    pub fn replica_set(&self) -> Option<&str> {
        self.replica_set.as_deref()
    }

    /// Whether mongod is still running: `false` once [`stop`](Self::stop)
    /// was called or if mongod exited on its own (e.g. it crashed). In the
    /// latter case its data directory is removed right away.
    pub fn is_running(&self) -> bool {
        let mut procs = self.procs();
        let Some(child) = procs.child.as_mut() else {
            return false;
        };
        if matches!(child.try_wait(), Ok(None)) {
            return true;
        }
        // mongod exited and `try_wait` reaped it, so its PID may be reused:
        // disarm the watcher, which would otherwise kill that PID when this
        // process exits, and release everything else.
        let dead = std::mem::take(&mut *procs);
        drop(procs);
        release(dead, Duration::ZERO);
        false
    }

    /// The OS process id of `mongod`, or `None` once stopped.
    pub fn pid(&self) -> Option<u32> {
        self.procs().child.as_ref().map(Child::id)
    }

    /// Stops the mongo server and removes its data. Safe to call repeatedly.
    ///
    /// mongod gets `SIGTERM` and is killed with `SIGKILL` if it is still
    /// running after [`Options::shutdown_timeout`]. Dropping the server does
    /// the same, but waits 500 ms at most.
    pub fn stop(&mut self) {
        self.shutdown(self.shutdown_timeout);
    }

    fn procs(&self) -> MutexGuard<'_, Processes> {
        self.procs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// [`stop`](Self::stop) through a shared reference, for shared servers
    /// that are never dropped.
    pub(crate) fn shutdown(&self, grace: Duration) {
        // Take everything and release the lock before running the subscriber
        // (user code) and blocking on the processes.
        let procs = std::mem::take(&mut *self.procs());
        if let Some(c) = &procs.child {
            debug!(target: TARGET, port = self.port, "Stopping mongod (pid {})", c.id());
        }
        release(procs, grace);
    }
}

/// Sends SIGTERM to `child` and waits up to `grace` for it to exit, without
/// reaping it: its PID stays reserved, so the watcher can remain armed in case
/// this process dies meanwhile. Returns `false` if it is still running.
fn terminate(child: &Child, grace: Duration) -> bool {
    let pid = Pid::from_child(child);
    let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
    // An error means there is no such child left to wait for.
    let exited = || !matches!(waitid(WaitId::Pid(pid), options), Ok(None));
    if exited() {
        return true;
    }
    if kill_process(pid, Signal::TERM).is_err() {
        return false;
    }
    let start = Instant::now();
    while start.elapsed() < grace {
        if exited() {
            return true;
        }
        thread::sleep(Duration::from_millis(10));
    }
    exited()
}

/// Stops mongod and the watcher and removes the files. mongod is given `grace`
/// to exit after SIGTERM before being killed (no SIGTERM if zero). The watcher
/// is stopped before mongod is reaped: after that its PID may be reused, and
/// the watcher must not be left able to signal it.
fn release(procs: Processes, grace: Duration) {
    let Processes {
        child,
        watcher,
        watcher_pipe,
        db_dir,
        keyfile,
    } = procs;
    let kill = |name: &str, p: &mut Child| {
        if let Err(e) = p.kill() {
            warn!(target: TARGET, "error stopping {name} process: {e}");
        }
    };
    let mut child = child;
    if let Some(c) = &mut child {
        if !grace.is_zero() && !terminate(c, grace) {
            debug!(target: TARGET, "mongod still running {grace:?} after SIGTERM; killing it");
        }
        // No-op if it already exited. Does not reap.
        kill("mongod", c);
    }
    // Always reap, even if kill failed because it already exited.
    if let Some(mut w) = watcher {
        kill("watcher", &mut w);
        let _ = w.wait();
    }
    if let Some(mut c) = child {
        let _ = c.wait();
    }
    // Closing the pipe would trigger the watcher, which is gone by now.
    drop(watcher_pipe);
    if let Some(dir) = db_dir
        && let Err(e) = fs::remove_dir_all(dir)
    {
        warn!(target: TARGET, "error removing data directory: {e}");
    }
    if let Some(k) = keyfile {
        let _ = fs::remove_file(k);
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.shutdown(self.shutdown_timeout.min(DROP_GRACE));
    }
}

enum Startup {
    Port(u16),
    Failed(String),
}

const ADDR_IN_USE: &str = "address in use";

// Cribbed from mongodb-memory-server's MongoInstance.ts
struct StartupPatterns {
    ready: Regex,
    in_use: Regex,
    already_running: Regex,
    permission_denied: Regex,
    data_dir_not_found: Regex,
    shutting_down: Regex,
}

impl StartupPatterns {
    fn new() -> Self {
        let re = |s| Regex::new(s).expect("valid regex");
        StartupPatterns {
            ready: re(r"waiting for connections.*port\D*(\d+)"),
            in_use: re("addr(ess)? already in use"),
            already_running: re("mongod (instance )?already running"),
            permission_denied: re("mongod permission denied"),
            data_dir_not_found: re("data directory .*? not found"),
            shutting_down: re("shutting down with code"),
        }
    }

    /// Classifies a lowercased line; `None` if it says nothing about startup.
    fn classify(&self, line: &str) -> Option<Startup> {
        let fail = |m: &str| Some(Startup::Failed(m.to_string()));
        if let Some(c) = self.ready.captures(line) {
            return Some(match c[1].parse() {
                Ok(p) => Startup::Port(p),
                Err(_) => {
                    Startup::Failed(format!("could not parse port from mongod log line: {line}"))
                }
            });
        }
        if self.in_use.is_match(line) {
            fail(ADDR_IN_USE)
        } else if self.already_running.is_match(line) {
            fail("already running")
        } else if self.permission_denied.is_match(line) {
            fail("permission denied")
        } else if self.data_dir_not_found.is_match(line) {
            fail("data directory not found")
        } else if self.shutting_down.is_match(line) {
            fail("server shut down")
        } else {
            None
        }
    }
}

/// Relays mongod's stdout to `tracing` and reports exactly one startup
/// message (port or failure) on `tx`. Failures include mongod's last output
/// lines to ease diagnosis.
fn spawn_stdout_handler(stdout: impl Read + Send + 'static, span: Span, tx: Sender<Startup>) {
    spawn_named("memongo-stdout", move || {
        let _entered = span.enter();
        let patterns = StartupPatterns::new();
        let mut recent = VecDeque::with_capacity(STARTUP_OUTPUT_LINES);
        let mut sent = false;
        let with_output = |msg: String, recent: &VecDeque<String>| {
            let lines: Vec<&str> = recent.iter().map(String::as_str).collect();
            Startup::Failed(format!("{msg}; last mongod output:\n{}", lines.join("\n")))
        };
        let read = for_each_line(stdout, |line| {
            debug!(target: MONGOD_TARGET, stream = "stdout", "{line}");
            if sent {
                return;
            }
            if recent.len() == STARTUP_OUTPUT_LINES {
                recent.pop_front();
            }
            let msg = patterns.classify(&line.to_lowercase());
            recent.push_back(line);
            if let Some(msg) = msg {
                let msg = match msg {
                    Startup::Failed(m) => with_output(m, &recent),
                    port => port,
                };
                // Receiver may be gone after a timeout; that's fine.
                let _ = tx.send(msg);
                sent = true;
                recent.clear();
            }
        });
        if let Err(e) = read {
            warn!(target: TARGET, "reading mongod stdout failed: {e}");
        }
        if !sent {
            let _ = tx.send(with_output(
                "mongod exited before startup completed".into(),
                &recent,
            ));
        }
    });
}

fn spawn_stderr_handler(stderr: impl Read + Send + 'static, span: Span) {
    spawn_named("memongo-stderr", move || {
        let _entered = span.enter();
        let read = for_each_line(
            stderr,
            |line| debug!(target: MONGOD_TARGET, stream = "stderr", "{line}"),
        );
        if let Err(e) = read {
            warn!(target: TARGET, "reading mongod stderr failed: {e}");
        }
    });
}

/// Calls `f` with every line of `r` until EOF. Invalid UTF-8 is replaced
/// rather than ending the stream, so mongod's output keeps being relayed.
fn for_each_line(r: impl Read, mut f: impl FnMut(String)) -> std::io::Result<()> {
    let mut r = BufReader::new(r);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        if r.read_until(b'\n', &mut buf)? == 0 {
            return Ok(());
        }
        while matches!(buf.last(), Some(b'\n' | b'\r')) {
            buf.pop();
        }
        f(String::from_utf8_lossy(&buf).into_owned());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn classify(line: &str) -> Option<Startup> {
        StartupPatterns::new().classify(&line.to_lowercase())
    }

    #[test]
    fn parses_mongod_version_output() {
        let out = "db version v7.0.14\nBuild Info: {\n    \"version\": \"7.0.14\"\n}";
        assert_eq!(parse_version_output(out).as_deref(), Some("7.0.14"));
        assert_eq!(
            parse_version_output("db version v3.6.23\ngit version: x").as_deref(),
            Some("3.6.23")
        );
        assert_eq!(parse_version_output("nope"), None);
    }

    #[test]
    fn wiredtiger_for_7_and_newer() {
        assert!(wiredtiger_only(""));
        assert!(!wiredtiger_only("6.0.4"));
        assert!(wiredtiger_only("7.0.14"));
        assert!(wiredtiger_only("8.2.0"));
        assert!(wiredtiger_only("10.0.0"));
    }

    #[test]
    fn detects_ready_port_in_json_and_legacy_logs() {
        let json = r#"{"msg":"Waiting for connections","attr":{"port":27017,"ssl":"off"}}"#;
        assert!(matches!(classify(json), Some(Startup::Port(27017))));
        let legacy = "[initandlisten] waiting for connections on port 31337";
        assert!(matches!(classify(legacy), Some(Startup::Port(31337))));
    }

    #[test]
    fn detects_startup_failures() {
        for (line, want) in [
            ("addr already in use", "address in use"),
            (
                r#"{"msg":"error listening on socket","attr":{"error":"address already in use"}}"#,
                "address in use",
            ),
            ("mongod already running", "already running"),
            ("mongod permission denied", "permission denied"),
            ("data directory /x not found", "data directory not found"),
            ("shutting down with code:48", "server shut down"),
        ] {
            match classify(line) {
                Some(Startup::Failed(m)) => assert_eq!(m, want, "{line}"),
                _ => panic!("expected failure for {line}"),
            }
        }
        assert!(classify("something unrelated").is_none());
    }

    #[test]
    fn initiates_a_replica_set_falling_back_to_is_master() {
        // Like MongoDB 4.4.0: no `hello`, and primary only after a while.
        let polls = std::sync::atomic::AtomicUsize::new(0);
        let (port, received) = crate::wire::tests::fake_server(move |c| {
            Some(if c.contains_key("hello") {
                doc! { "ok": 0.0, "code": 59, "errmsg": "no such command" }
            } else if c.contains_key("isMaster") {
                let n = polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                doc! { "ok": 1.0, "ismaster": n > 0 }
            } else {
                doc! { "ok": 1.0 }
            })
        });
        init_replica_set(port, Instant::now() + Duration::from_secs(5)).unwrap();
        let commands: Vec<String> = received
            .lock()
            .unwrap()
            .iter()
            .filter_map(|c| c.keys().next().cloned())
            .collect();
        assert_eq!(
            commands,
            [
                "ping",
                "replSetInitiate",
                "hello",
                "isMaster",
                "hello",
                "isMaster"
            ]
        );
    }

    #[cfg(unix)]
    mod with_fake_mongod {
        use super::super::*;
        use std::os::unix::fs::PermissionsExt;
        use std::time::Duration;

        fn fake_mongod(script: &str) -> (tempfile::TempDir, PathBuf) {
            let dir = tempfile::tempdir().unwrap();
            let p = dir.path().join("mongod");
            fs::write(
                &p,
                format!(
                    "#!/bin/sh\n[ \"$1\" = --version ] && {{ echo 'db version v6.0.4'; exit 0; }}\n{script}\n"
                ),
            )
            .unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            (dir, p)
        }

        fn opts(bin: PathBuf) -> Options {
            Options::default()
                .mongod_bin(bin)
                .startup_timeout(Duration::from_secs(3))
        }

        #[test]
        fn starts_and_stops() {
            let (_d, bin) =
                fake_mongod(r#"echo 'waiting for connections on port 4242'; exec sleep 30"#);
            let mut s = start_with_options(opts(bin)).unwrap();
            assert_eq!(s.port(), 4242);
            assert_eq!(s.uri(), "mongodb://localhost:4242");
            assert!(
                s.uri_with_random_db()
                    .starts_with("mongodb://localhost:4242/")
            );
            let dir = s.procs().db_dir.clone().unwrap();
            assert!(dir.exists());
            s.stop();
            assert!(!dir.exists());
            s.stop(); // idempotent
        }

        #[test]
        fn reports_startup_failure() {
            let (_d, bin) = fake_mongod("echo 'addr already in use'; exec sleep 30");
            let err = start_with_options(opts(bin)).unwrap_err();
            assert!(err.to_string().contains("address in use"), "{err}");
        }

        #[test]
        fn reports_early_exit() {
            let (_d, bin) = fake_mongod("exit 1");
            let err = start_with_options(opts(bin)).unwrap_err();
            assert!(err.to_string().contains("exited before startup"), "{err}");
        }

        fn fake_args_mongod(dir: &Path, version_output: &str) -> PathBuf {
            let p = dir.join("mongod");
            fs::write(
                &p,
                format!(
                    "#!/bin/sh\n[ \"$1\" = --version ] && {{ echo '{version_output}'; exit 0; }}\n\
                     echo \"$@\" > {args}\necho 'waiting for connections on port 4141'\nexec sleep 30\n",
                    args = dir.join("args").display()
                ),
            )
            .unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        }

        #[test]
        fn storage_engine_follows_detected_version() {
            for (out, engine, version) in [
                ("db version v6.0.4", "ephemeralForTest", Some("6.0.4")),
                ("db version v7.0.14", "wiredTiger", Some("7.0.14")),
                ("garbage", "wiredTiger", None),
            ] {
                let dir = tempfile::tempdir().unwrap();
                let bin = fake_args_mongod(dir.path(), out);
                let s = start_with_options(opts(bin)).unwrap();
                let args = fs::read_to_string(dir.path().join("args")).unwrap();
                assert!(
                    args.contains(&format!("--storageEngine {engine}")),
                    "{out}: {args}"
                );
                assert_eq!(s.version(), version);
                drop(s);
            }
        }

        #[test]
        fn extra_args_and_storage_engine_reach_mongod() {
            let dir = tempfile::tempdir().unwrap();
            let bin = fake_args_mongod(dir.path(), "db version v7.0.14");
            let o = opts(bin).storage_engine("inMemory").extra_args([
                "--notablescan",
                "--setParameter",
                "enableTestCommands=1",
            ]);
            let _s = start_with_options(o).unwrap();
            let args = fs::read_to_string(dir.path().join("args")).unwrap();
            assert!(args.contains("--storageEngine inMemory"), "{args}");
            assert!(
                args.trim_end()
                    .ends_with("--notablescan --setParameter enableTestCommands=1"),
                "{args}"
            );
        }

        #[test]
        fn credentials_uri_is_encoded() {
            let mut s = start_with_options(opts(fake_args_mongod(
                tempfile::tempdir().unwrap().keep().as_path(),
                "db version v7.0.14",
            )))
            .unwrap();
            assert_eq!(s.uri_with_credentials(), s.uri());
            s.credentials = Some(Credentials("ad min".into(), "p@ss/w:rd".into()));
            assert!(!format!("{s:?}").contains("p@ss"));
            assert_eq!(s.credentials(), Some(("ad min", "p@ss/w:rd")));
            let uri = s.uri_with_credentials();
            assert_eq!(
                uri,
                format!(
                    "mongodb://ad%20min:p%40ss%2Fw%3Ard@localhost:{}/?authSource=admin",
                    s.port()
                )
            );
        }

        #[test]
        fn credentials_uri_round_trips_through_the_driver() {
            let dir = tempfile::tempdir().unwrap();
            let bin = fake_args_mongod(dir.path(), "db version v7.0.14");
            let mut s = start_with_options(opts(bin)).unwrap();
            let (user, password) = ("u%41 +&ñ", "p%40ss%!$'()*,;=?#[]@:/");
            s.credentials = Some(Credentials(user.into(), password.into()));
            let parsed = mongodb::options::ClientOptions::parse(s.uri_with_credentials())
                .run()
                .unwrap()
                .credential
                .unwrap();
            assert_eq!(parsed.username.as_deref(), Some(user));
            assert_eq!(parsed.password.as_deref(), Some(password));
        }

        #[test]
        fn undetectable_partial_version_falls_back_to_wiredtiger() {
            // "6.0" alone would select ephemeralForTest, which 7.0+ lacks.
            let dir = tempfile::tempdir().unwrap();
            let bin = fake_args_mongod(dir.path(), "garbage");
            let s = start_with_options(opts(bin).mongo_version("6.0")).unwrap();
            let args = fs::read_to_string(dir.path().join("args")).unwrap();
            assert!(args.contains("--storageEngine wiredTiger"), "{args}");
            assert_eq!(s.version(), None);
        }

        #[test]
        fn partial_version_with_a_local_binary_is_detected() {
            // No catalog lookup for a local binary: its actual version wins.
            for partial in ["6.0", "6", "latest"] {
                let dir = tempfile::tempdir().unwrap();
                let bin = fake_args_mongod(dir.path(), "db version v6.0.4");
                let s = start_with_options(opts(bin).mongo_version(partial)).unwrap();
                assert_eq!(s.version(), Some("6.0.4"), "{partial}");
                let args = fs::read_to_string(dir.path().join("args")).unwrap();
                assert!(args.contains("--storageEngine ephemeralForTest"), "{args}");
            }
        }

        #[test]
        fn explicit_version_skips_detection() {
            let dir = tempfile::tempdir().unwrap();
            let bin = fake_args_mongod(dir.path(), "db version v7.0.14");
            let mut o = opts(bin);
            o.mongo_version = "6.0.4".into();
            let _s = start_with_options(o).unwrap();
            let args = fs::read_to_string(dir.path().join("args")).unwrap();
            assert!(args.contains("--storageEngine ephemeralForTest"), "{args}");
        }

        #[test]
        fn failure_includes_mongod_output() {
            let (_d, bin) =
                fake_mongod("echo 'boom: bad option'; echo 'shutting down with code:2'");
            let err = start_with_options(opts(bin)).unwrap_err().to_string();
            assert!(err.contains("server shut down"), "{err}");
            assert!(err.contains("boom: bad option"), "{err}");
        }

        #[test]
        fn missing_binary_is_reported_with_path() {
            let err = start_with_options(opts("/nonexistent/mongod".into()))
                .unwrap_err()
                .to_string();
            assert!(err.contains("/nonexistent/mongod"), "{err}");
        }

        #[test]
        fn is_running_tracks_mongod_exit_and_stop() {
            let (_d, bin) =
                fake_mongod("echo 'waiting for connections on port 4141'; sleep 0.3; exit 0");
            let s = start_with_options(opts(bin)).unwrap();
            assert!(s.is_running());
            let (watcher_pid, db_dir) = {
                let p = s.procs();
                (p.watcher.as_ref().unwrap().id(), p.db_dir.clone().unwrap())
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            while s.is_running() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(20));
            }
            assert!(!s.is_running(), "exit was not detected");
            // Detecting the exit reaps mongod, so its PID may be reused: the
            // watcher must be gone (it would kill that PID at process exit),
            // and the data directory released.
            let alive = |pid: u32| {
                Command::new("kill")
                    .args(["-0", &pid.to_string()])
                    .stderr(Stdio::null())
                    .status()
                    .unwrap()
                    .success()
            };
            assert!(!alive(watcher_pid), "watcher still armed");
            assert!(!db_dir.exists());
            assert_eq!(s.pid(), None);

            let (_d, bin) =
                fake_mongod("echo 'waiting for connections on port 4142'; exec sleep 30");
            let mut s = start_with_options(opts(bin)).unwrap();
            assert!(s.is_running());
            s.stop();
            assert!(!s.is_running());
        }

        #[test]
        fn exposes_pid_until_stopped() {
            let (_d, bin) =
                fake_mongod("echo 'waiting for connections on port 4040'; exec sleep 30");
            let mut s = start_with_options(opts(bin)).unwrap();
            assert!(s.pid().is_some());
            assert!(s.replica_set().is_none());
            s.stop();
            assert!(s.pid().is_none());
        }

        fn raw_script(dir: &Path, body: &str) -> PathBuf {
            let p = dir.join("mongod");
            fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        }

        #[test]
        fn version_probe_shares_startup_budget() {
            for body in [
                // Stalls on --version
                "exec sleep 30",
                // Exits, but a background child keeps stdout open
                "[ \"$1\" = --version ] && { sleep 30 & echo 'db version v7.0.14'; exit 0; }\nexec sleep 30",
            ] {
                let dir = tempfile::tempdir().unwrap();
                let mut o = opts(raw_script(dir.path(), body));
                o.startup_timeout = Duration::from_millis(500);
                let start = Instant::now();
                let r = start_with_options(o);
                assert!(matches!(r, Err(Error::StartupTimeout)), "{body}: {r:?}");
                assert!(
                    start.elapsed() < Duration::from_secs(3),
                    "{body}: {:?}",
                    start.elapsed()
                );
            }
        }

        /// A fake mongod running `trap` before reporting it is ready.
        fn trapping_mongod(trap: &str) -> (tempfile::TempDir, PathBuf) {
            fake_mongod(&format!(
                "{trap}\necho 'waiting for connections on port 4141'\nwhile :; do sleep 0.05; done"
            ))
        }

        #[test]
        fn stop_and_drop_let_mongod_handle_sigterm() {
            for stop in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let marker = dir.path().join("terminated");
                let (_d, bin) =
                    trapping_mongod(&format!("trap 'echo > {}; exit 0' TERM", marker.display()));
                let mut s = start_with_options(opts(bin)).unwrap();
                let start = Instant::now();
                if stop {
                    s.stop();
                    // Well within the grace period: it was not waited out.
                    assert!(start.elapsed() < Duration::from_secs(3));
                }
                drop(s);
                assert!(marker.exists(), "stop: {stop}");
            }
        }

        #[test]
        fn kills_mongod_ignoring_sigterm_after_grace_period() {
            let short = Duration::from_millis(200);
            let long = Duration::from_secs(30);
            // (shutdown_timeout, stop() instead of drop, expected wait)
            for (timeout, stop, grace) in [
                (short, true, short),
                (short, false, short),
                (long, false, DROP_GRACE),
            ] {
                let (_d, bin) = trapping_mongod("trap '' TERM");
                let mut s = start_with_options(opts(bin).shutdown_timeout(timeout)).unwrap();
                let pid = Pid::from_raw(s.pid().unwrap() as i32).unwrap();
                let start = Instant::now();
                if stop {
                    s.stop();
                }
                drop(s);
                let elapsed = start.elapsed();
                assert!(
                    elapsed >= grace && elapsed < grace + Duration::from_secs(2),
                    "{timeout:?}, stop: {stop}: {elapsed:?}"
                );
                // Killed and reaped.
                assert!(rustix::process::test_kill_process(pid).is_err());
            }
        }

        #[test]
        fn times_out() {
            let (_d, bin) = fake_mongod("exec sleep 30");
            let mut o = opts(bin);
            o.startup_timeout = Duration::from_millis(500);
            assert!(matches!(start_with_options(o), Err(Error::StartupTimeout)));
        }
    }
}
